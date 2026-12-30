"""Run a staged charging profile with a local, simulation-scoped control endpoint."""

import argparse
import asyncio
import logging
import math
import socket
import traceback
from datetime import UTC, datetime
from enum import StrEnum
from uuid import UUID, uuid4

import httpx
import uvicorn
import websockets
from ocpp.exceptions import (
    OCPPError,
    PropertyConstraintViolationError,
    UnknownCallErrorCodeError,
    ValidationError,
)
from ocpp.v16 import ChargePoint, call, call_result
from ocpp.v16.enums import (
    AuthorizationStatus,
    ChargePointErrorCode,
    ChargePointStatus,
    RegistrationStatus,
)
from websockets.exceptions import ConnectionClosed
from websockets.typing import Subprotocol

from app.sessions.models import SessionObservation
from app.simulator import (
    DEFAULT_DIAGNOSIS_SECONDS,
    SLOWDOWN_INTERVAL_SECONDS,
    SLOWDOWN_METER_VALUES_WH,
    send_reading,
    slowdown_is_sufficient,
)
from app.simulator_control import RunControl, Stage, create_control_app
from app.stations.models import StationObservation
from common.logging import configure_logging, log_event

logger: logging.Logger = logging.getLogger("ev.staged_simulator")
EVIDENCE_TIMEOUT_SECONDS: float = 8
CONTROL_RESULT_SECONDS: float = 10
STOP_RESPONSE_TIMEOUT_SECONDS: float = 10
RECOVERY_METER_VALUES_WH: tuple[int, int] = (10_007, 10_019)
RECOVERY_MIN_RATE_RATIO: float = 0.75
READING_RESPONSE_TIMEOUT_SECONDS: float = 10
STABLE_METER_VALUES_WH: tuple[int, int, int] = (10_000, 10_006, 10_012)
STABLE_MIN_RATE_RATIO: float = 0.75
STABLE_MAX_RATE_RATIO: float = 1.25
SPARSE_METER_VALUES_WH: tuple[int, ...] = (10_000,)


class Profile(StrEnum):
    """Supported simulator profiles."""

    SLOWDOWN = "slowdown"
    STABLE = "stable"
    SPARSE = "sparse"


def rates_are_stable(readings: list[tuple[datetime, int]]) -> bool:
    """Compare two positive-duration delivery intervals using device timestamps."""
    if len(readings) != 3:
        return False
    first_at: datetime
    first_wh: int
    second_at: datetime
    second_wh: int
    third_at: datetime
    third_wh: int
    first_at, first_wh = readings[0]
    second_at, second_wh = readings[1]
    third_at, third_wh = readings[2]
    first_seconds: float = (second_at - first_at).total_seconds()
    second_seconds: float = (third_at - second_at).total_seconds()
    first_energy: int = second_wh - first_wh
    second_energy: int = third_wh - second_wh
    if first_seconds <= 0 or second_seconds <= 0 or first_energy <= 0 or second_energy < 0:
        return False
    first_rate: float = first_energy / first_seconds
    second_rate: float = second_energy / second_seconds
    return STABLE_MIN_RATE_RATIO * first_rate <= second_rate <= STABLE_MAX_RATE_RATIO * first_rate


def recovery_is_sufficient(readings: list[tuple[datetime, int]]) -> bool:
    """Compare the recovery interval with the initial interval using device times."""
    if len(readings) != 5:
        return False
    (first_at, first_wh), (second_at, second_wh) = readings[:2]
    (recovery_start_at, recovery_start_wh), (recovery_end_at, recovery_end_wh) = readings[-2:]
    initial_seconds = (second_at - first_at).total_seconds()
    recovery_seconds = (recovery_end_at - recovery_start_at).total_seconds()
    initial_energy = second_wh - first_wh
    recovery_energy = recovery_end_wh - recovery_start_wh
    return (
        initial_seconds > 0
        and recovery_seconds > 0
        and initial_energy > 0
        and recovery_energy >= 0
        and recovery_energy / recovery_seconds
        >= RECOVERY_MIN_RATE_RATIO * initial_energy / initial_seconds
    )


async def advance_to_recovery(
    charger: ChargePoint,
    reader: asyncio.Task[None],
    client: httpx.AsyncClient,
    control: RunControl,
    transaction_id: int,
    readings: list[tuple[datetime, int]],
) -> bool:
    """Send and verify each recovery reading without repeating an uncertain request."""
    for index, energy_wh in enumerate(RECOVERY_METER_VALUES_WH):
        if index:
            await asyncio.sleep(SLOWDOWN_INTERVAL_SECONDS)
        observed_at = datetime.now(UTC)
        try:
            await asyncio.wait_for(
                send_reading(
                    charger=charger,
                    connector=control.connector_id,
                    transaction_id=transaction_id,
                    energy_wh=energy_wh,
                    observed_at=observed_at.isoformat(),
                ),
                timeout=READING_RESPONSE_TIMEOUT_SECONDS,
            )
        except PropertyConstraintViolationError:
            control.transition(
                expected=Stage.ADVANCING,
                target=Stage.FAILED,
                failure_detail="recovery reading rejected",
            )
            return False
        except (
            TimeoutError,
            OSError,
            ConnectionClosed,
            OCPPError,
            ValidationError,
            UnknownCallErrorCodeError,
            RuntimeError,
        ) as exc:
            log_event(
                logger,
                logging.WARNING,
                "simulator.reading_response_unconfirmed",
                reason=type(exc).__name__,
            )
        except Exception:
            control.transition(expected=Stage.ADVANCING, target=Stage.ADVANCE_OUTCOME_UNKNOWN)
            raise
        readings.append((observed_at, energy_wh))
        if not await wait_for_session(client, control, transaction_id, readings):
            control.transition(expected=Stage.ADVANCING, target=Stage.ADVANCE_OUTCOME_UNKNOWN)
            return False
    if not recovery_is_sufficient(readings):
        control.transition(
            expected=Stage.ADVANCING,
            target=Stage.FAILED,
            failure_detail="recovery rate did not meet threshold",
        )
        return False
    if reader.done():
        control.transition(
            expected=Stage.ADVANCING,
            target=Stage.FAILED,
            failure_detail="charger disconnected before recovery readiness",
        )
        return False
    control.transition(expected=Stage.ADVANCING, target=Stage.RECOVERY_READY)
    return True


async def station_matches(
    client: httpx.AsyncClient, station_id: UUID, ocpp_identity: str, connector: int
) -> None:
    """Check that the requested control identity refers to the intended charger."""
    response = await client.get(f"/stations/{station_id}")
    response.raise_for_status()
    station = StationObservation.model_validate_json(response.content)
    if (
        station.id != station_id
        or station.ocpp_identity != ocpp_identity
        or connector not in {item.connector_id for item in station.connectors}
    ):
        raise ValueError("station identity or connector does not match registration")


async def wait_for_session(
    client: httpx.AsyncClient,
    control: RunControl,
    transaction_id: int,
    readings: list[tuple[datetime, int]],
    stopped_at: datetime | None = None,
    meter_stop_wh: int | None = None,
) -> bool:
    """Poll the gateway for the exact session evidence within a bounded interval."""
    deadline = asyncio.get_running_loop().time() + EVIDENCE_TIMEOUT_SECONDS
    while asyncio.get_running_loop().time() < deadline:
        try:
            response = await client.get(f"/sessions/{transaction_id}")
            response.raise_for_status()
            session = SessionObservation.model_validate_json(response.content)
            recorded = [(item.observed_at, item.energy_wh) for item in session.readings]
            matches = (
                session.station_id == control.station_id
                and session.connector_id == control.connector_id
                and session.transaction_id == transaction_id
                and recorded == readings
            )
            if stopped_at is None:
                matches = matches and session.state == "active" and session.stopped_at is None
            else:
                matches = (
                    matches
                    and session.state == "completed"
                    and session.stopped_at == stopped_at
                    and meter_stop_wh is not None
                    and session.meter_stop_wh == meter_stop_wh
                )
            if matches:
                return True
        except (httpx.HTTPError, ValueError):
            pass
        await asyncio.sleep(0.2)
    return False


async def finish_session(
    charger: ChargePoint,
    client: httpx.AsyncClient,
    control: RunControl,
    transaction_id: int,
    readings: list[tuple[datetime, int]],
    meter_stop_wh: int,
    reason: str | None = None,
) -> None:
    """Send a stop and reconcile its outcome against the recorded session."""
    stopped_at = datetime.now(UTC)
    rejected = False
    try:
        response = await asyncio.wait_for(
            charger.call(
                call.StopTransaction(
                    transaction_id=transaction_id,
                    meter_stop=meter_stop_wh,
                    timestamp=stopped_at.isoformat(),
                    reason=reason,
                ),
                suppress=False,
            ),
            timeout=STOP_RESPONSE_TIMEOUT_SECONDS,
        )
        if not isinstance(response, call_result.StopTransaction):
            log_event(
                logger,
                logging.WARNING,
                "simulator.stop_response_unconfirmed",
                reason="invalid_response",
            )
    except PropertyConstraintViolationError:
        rejected = True
    except (
        TimeoutError,
        OSError,
        ConnectionClosed,
        OCPPError,
        ValidationError,
        UnknownCallErrorCodeError,
    ) as exc:
        log_event(
            logger,
            logging.WARNING,
            "simulator.stop_response_unconfirmed",
            reason=type(exc).__name__,
        )
    finally:
        if await wait_for_session(
            client, control, transaction_id, readings, stopped_at, meter_stop_wh
        ):
            target = Stage.FAILED_WITH_STOP if control.view().failure_detail else Stage.FINISHED
            control.transition(expected=Stage.FINISHING, target=target)
        elif rejected:
            control.transition(
                expected=Stage.FINISHING, target=Stage.STOP_FAILED, failure_detail="stop rejected"
            )
        else:
            control.transition(expected=Stage.FINISHING, target=Stage.OUTCOME_UNKNOWN)


async def run_profile(
    control: RunControl,
    client: httpx.AsyncClient,
    url: str,
    ocpp_identity: str,
    id_tag: str,
    diagnosis_seconds: float,
    profile: Profile = Profile.SLOWDOWN,
) -> None:
    """Create and hold a queryable profile, then attempt and verify a stop."""
    try:
        await station_matches(client, control.station_id, ocpp_identity, control.connector_id)
        async with websockets.connect(
            uri=f"{url.rstrip('/')}/{ocpp_identity}", subprotocols=[Subprotocol("ocpp1.6")]
        ) as connection:
            charger = ChargePoint(id=ocpp_identity, connection=connection)
            reader: asyncio.Task[None] = asyncio.create_task(charger.start())
            try:
                boot = await charger.call(
                    call.BootNotification(
                        charge_point_vendor="Demo", charge_point_model="Simulator"
                    ),
                    suppress=False,
                )
                if (
                    not isinstance(boot, call_result.BootNotification)
                    or boot.status != RegistrationStatus.accepted.value
                ):
                    raise RuntimeError("boot was not accepted")
                await charger.call(
                    call.StatusNotification(
                        connector_id=control.connector_id,
                        error_code=ChargePointErrorCode.no_error,
                        status=ChargePointStatus.available,
                    ),
                    suppress=False,
                )
                authorization = await charger.call(call.Authorize(id_tag=id_tag), suppress=False)
                if (
                    not isinstance(authorization, call_result.Authorize)
                    or authorization.id_tag_info["status"] != AuthorizationStatus.accepted.value
                ):
                    raise RuntimeError("charging identifier was not authorized")
                try:
                    start = await charger.call(
                        call.StartTransaction(
                            connector_id=control.connector_id,
                            id_tag=id_tag,
                            meter_start=SLOWDOWN_METER_VALUES_WH[0],
                            timestamp=datetime.now(UTC).isoformat(),
                        ),
                        suppress=False,
                    )
                except PropertyConstraintViolationError:
                    control.transition(
                        expected=Stage.STARTING,
                        target=Stage.FAILED,
                        failure_detail="session start rejected",
                    )
                    return
                except Exception:
                    control.transition(expected=Stage.STARTING, target=Stage.START_OUTCOME_UNKNOWN)
                    return
                if not isinstance(start, call_result.StartTransaction):
                    control.transition(expected=Stage.STARTING, target=Stage.START_OUTCOME_UNKNOWN)
                    return
                transaction_id: int = start.transaction_id
                control.bind_session(
                    station_id=control.station_id,
                    connector_id=control.connector_id,
                    transaction_id=transaction_id,
                )
                if start.id_tag_info["status"] != AuthorizationStatus.accepted.value:
                    control.transition(
                        expected=Stage.STARTING,
                        target=Stage.FAILED,
                        failure_detail="transaction was not authorized",
                    )
                    control.request_finish(request_id=uuid4())
                    await finish_session(
                        charger=charger,
                        client=client,
                        control=control,
                        transaction_id=transaction_id,
                        readings=[],
                        meter_stop_wh=SLOWDOWN_METER_VALUES_WH[0],
                        reason="DeAuthorized",
                    )
                    return
                readings: list[tuple[datetime, int]] = []
                values: tuple[int, ...]
                if profile == Profile.SPARSE:
                    values = SPARSE_METER_VALUES_WH
                elif profile == Profile.STABLE:
                    values = STABLE_METER_VALUES_WH
                else:
                    values = SLOWDOWN_METER_VALUES_WH
                for index, energy_wh in enumerate(values):
                    if index:
                        await asyncio.sleep(SLOWDOWN_INTERVAL_SECONDS)
                    observed_at = datetime.now(UTC)
                    await send_reading(
                        charger=charger,
                        connector=control.connector_id,
                        transaction_id=transaction_id,
                        energy_wh=energy_wh,
                        observed_at=observed_at.isoformat(),
                    )
                    readings.append((observed_at, energy_wh))
                valid: bool = True
                if profile == Profile.STABLE:
                    valid = rates_are_stable(readings)
                elif profile == Profile.SLOWDOWN:
                    valid = slowdown_is_sufficient(readings)
                if not valid:
                    control.transition(
                        expected=Stage.STARTING,
                        target=Stage.FAILED,
                        failure_detail="profile rate did not meet criterion",
                    )
                    return
                if not await wait_for_session(client, control, transaction_id, readings):
                    raise RuntimeError("session readings were not observed before the deadline")
                if reader.done():
                    raise RuntimeError("charger disconnected before readiness")
                control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)
                print(f"Diagnosis ready: transaction {transaction_id}", flush=True)
                deadline = asyncio.get_running_loop().time() + diagnosis_seconds
                while control.view().stage in {
                    Stage.INITIAL_READY,
                    Stage.RECOVERY_READY,
                    Stage.ADVANCING,
                }:
                    if control.view().stage == Stage.ADVANCING:
                        if not await advance_to_recovery(
                            charger, reader, client, control, transaction_id, readings
                        ):
                            return
                        deadline = asyncio.get_running_loop().time() + diagnosis_seconds
                        continue
                    if reader.done():
                        raise RuntimeError("charger disconnected during diagnosis")
                    if asyncio.get_running_loop().time() >= deadline:
                        try:
                            control.request_finish(request_id=uuid4())
                        except ValueError:
                            if control.view().stage not in {Stage.ADVANCING, Stage.FINISHING}:
                                raise
                        continue
                    await asyncio.sleep(0.1)
                if control.view().stage != Stage.FINISHING:
                    raise RuntimeError("run ended before a stop was requested")
                await finish_session(
                    charger=charger,
                    client=client,
                    control=control,
                    transaction_id=transaction_id,
                    readings=readings,
                    meter_stop_wh=readings[-1][1],
                )
            finally:
                reader.cancel()
                await asyncio.gather(reader, return_exceptions=True)
    except Exception as exc:
        stage = control.view().stage
        frames: list[traceback.FrameSummary] = traceback.extract_tb(exc.__traceback__)
        log_event(
            logger,
            logging.ERROR,
            "simulator.unexpected_error",
            run_id=str(control.run_id),
            station_id=str(control.station_id),
            connector_id=control.connector_id,
            stage=stage.value,
            exception_type=type(exc).__name__,
            traceback="\n".join(
                f"{frame.filename}:{frame.lineno} in {frame.name}" for frame in frames
            ),
        )
        if stage in {Stage.STARTING, Stage.INITIAL_READY, Stage.RECOVERY_READY}:
            control.transition(
                expected=stage, target=Stage.FAILED, failure_detail="simulation failed"
            )
        else:
            raise


async def run(
    station_id: UUID,
    connector: int,
    ocpp_identity: str,
    id_tag: str,
    url: str,
    gateway_url: str,
    control_host: str,
    control_port: int,
    diagnosis_seconds: float,
    profile: Profile = Profile.SLOWDOWN,
) -> None:
    """Serve control requests for one bounded simulator run."""
    control = RunControl(run_id=uuid4(), station_id=station_id, connector_id=connector)
    app = create_control_app(
        control, advance_enabled=profile == Profile.SLOWDOWN, finish_after_failure=False
    )
    control_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    control_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    control_socket.bind((control_host, control_port))
    control_socket.listen(128)
    control_socket.setblocking(False)
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning", lifespan="off"))
    server_task = asyncio.create_task(server.serve(sockets=[control_socket]))
    try:
        while not server.started:
            if server_task.done():
                await server_task
                raise RuntimeError("control endpoint did not start")
            await asyncio.sleep(0.05)
        print(f"Run ID: {control.run_id}", flush=True)
        print(f"Control port: {control_port}", flush=True)
        try:
            async with httpx.AsyncClient(base_url=gateway_url, timeout=2) as client:
                await run_profile(
                    control, client, url, ocpp_identity, id_tag, diagnosis_seconds, profile
                )
        finally:
            print(f"Run state: {control.view().stage.value}", flush=True)
            await asyncio.sleep(CONTROL_RESULT_SECONDS)
    finally:
        server.should_exit = True
        await server_task
        control_socket.close()
    if control.view().stage != Stage.FINISHED:
        raise RuntimeError(f"run ended in state {control.view().stage.value}")


def main() -> None:
    """Parse a staged profile's control and charger settings."""
    configure_logging()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--station-id", type=UUID, required=True)
    parser.add_argument("--ocpp-identity", required=True)
    parser.add_argument("--connector", type=int, default=1)
    parser.add_argument("--id-tag", default="DEMO")
    parser.add_argument("--profile", type=Profile, choices=list(Profile), default=Profile.SLOWDOWN)
    parser.add_argument("--url", default="ws://app:8000/ocpp")
    parser.add_argument("--gateway-url", default="http://app:8000")
    parser.add_argument("--control-host", default="0.0.0.0")
    parser.add_argument("--control-port", type=int, default=8003)
    parser.add_argument("--diagnosis-seconds", type=float, default=DEFAULT_DIAGNOSIS_SECONDS)
    args = parser.parse_args()
    if args.connector <= 0 or not 1 <= args.control_port <= 65535:
        parser.error("connector and control port must be positive and the port at most 65535")
    if not math.isfinite(args.diagnosis_seconds) or args.diagnosis_seconds <= 0:
        parser.error("diagnosis window must be positive and finite")
    asyncio.run(
        run(
            station_id=args.station_id,
            connector=args.connector,
            ocpp_identity=args.ocpp_identity,
            id_tag=args.id_tag,
            url=args.url,
            gateway_url=args.gateway_url,
            control_host=args.control_host,
            control_port=args.control_port,
            diagnosis_seconds=args.diagnosis_seconds,
            profile=args.profile,
        )
    )


if __name__ == "__main__":
    main()
