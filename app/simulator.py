"""Simulates an OCPP 1.6 charger that starts up and reports an available connector."""

import argparse
import asyncio
import math
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import websockets
from ocpp.v16 import ChargePoint, call, call_result
from ocpp.v16.enums import (
    AuthorizationStatus,
    ChargePointErrorCode,
    ChargePointStatus,
    RegistrationStatus,
)
from websockets.exceptions import InvalidStatusCode
from websockets.legacy.client import WebSocketClientProtocol
from websockets.typing import Subprotocol

SLOWDOWN_METER_VALUES_WH: tuple[int, int, int] = (10_000, 10_006, 10_007)
SLOWDOWN_INTERVAL_SECONDS: float = 3
SLOWDOWN_MAX_RATE_RATIO: float = 0.5
DEFAULT_INVESTIGATION_SECONDS: float = 120


async def run(
    url: str,
    ocpp_identity: str,
    connector: int,
    hold: float,
    session: bool,
    disconnect_after_start: bool = False,
    reconnect_after_offline: bool = False,
    offline_seconds: float = 2,
    id_tag: str = "DEMO",
    slowdown: bool = False,
    investigation_seconds: float = DEFAULT_INVESTIGATION_SECONDS,
) -> None:
    """Connect a simulated charger and optionally run a session or investigation."""
    if slowdown and (not session or disconnect_after_start or reconnect_after_offline):
        raise ValueError("slowdown requires a session and cannot be combined with other modes")
    if slowdown and (not math.isfinite(investigation_seconds) or investigation_seconds <= 0):
        raise ValueError("investigation window must be a positive finite number of seconds")
    offline_transaction_id: int | None = None
    async with websockets.connect(
        uri=f"{url.rstrip('/')}/{ocpp_identity}", subprotocols=[Subprotocol("ocpp1.6")]
    ) as socket:
        # The OCPP reader must run concurrently to match responses to outgoing calls.
        charger: ChargePoint = ChargePoint(id=ocpp_identity, connection=socket)
        reader: asyncio.Task[None] = asyncio.create_task(coro=charger.start())
        try:
            boot: object = await charger.call(
                payload=call.BootNotification(
                    charge_point_vendor="Demo", charge_point_model="Simulator"
                ),
                suppress=False,
            )
            # The external library is untyped; validate the expected response shape.
            if not isinstance(boot, call_result.BootNotification):
                raise RuntimeError("charger did not receive a valid boot response")
            print(f"Boot: {boot.status}", flush=True)
            if boot.status != RegistrationStatus.accepted.value:
                return
            await charger.call(
                payload=call.StatusNotification(
                    connector_id=connector,
                    error_code=ChargePointErrorCode.no_error,
                    status=ChargePointStatus.available,
                ),
                suppress=False,
            )
            print("Connector status: Available", flush=True)
            if session:
                authorization: object = await charger.call(
                    payload=call.Authorize(id_tag=id_tag), suppress=False
                )
                if not isinstance(authorization, call_result.Authorize):
                    raise RuntimeError("charger did not receive a valid authorization response")
                if authorization.id_tag_info["status"] != AuthorizationStatus.accepted.value:
                    raise RuntimeError("charging identifier was not authorized")
                timestamp: str = datetime.now(UTC).isoformat()
                start: object = await charger.call(
                    payload=call.StartTransaction(
                        connector_id=connector,
                        id_tag=id_tag,
                        meter_start=10_000,
                        timestamp=timestamp,
                    ),
                    suppress=False,
                )
                if not isinstance(start, call_result.StartTransaction):
                    raise RuntimeError("charger did not receive a valid start response")
                transaction_id: int = start.transaction_id
                if start.id_tag_info["status"] != AuthorizationStatus.accepted.value:
                    stopped: object = await charger.call(
                        payload=call.StopTransaction(
                            transaction_id=transaction_id,
                            meter_stop=10_000,
                            timestamp=datetime.now(UTC).isoformat(),
                            reason="DeAuthorized",
                        ),
                        suppress=False,
                    )
                    if not isinstance(stopped, call_result.StopTransaction):
                        raise RuntimeError("charger did not receive a valid stop response")
                    raise RuntimeError("transaction was deauthorized after starting")
                if disconnect_after_start:
                    print(f"Started transaction: {transaction_id}; disconnecting", flush=True)
                    return
                if reconnect_after_offline:
                    offline_transaction_id = transaction_id
                elif slowdown:
                    print(f"Started transaction: {transaction_id}", flush=True)
                    await run_slowdown(
                        charger=charger,
                        reader=reader,
                        connector=connector,
                        transaction_id=transaction_id,
                        investigation_seconds=investigation_seconds,
                    )
                else:
                    await send_completion(
                        charger=charger, connector=connector, transaction_id=transaction_id
                    )
            if offline_transaction_id is None:
                await asyncio.sleep(delay=hold)
        finally:
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)

    if offline_transaction_id is not None:
        print(f"Offline transaction: {offline_transaction_id}; disconnected", flush=True)
        await asyncio.sleep(delay=offline_seconds / 2)
        reading_at: str = datetime.now(UTC).isoformat()
        await asyncio.sleep(delay=offline_seconds / 2)
        stopped_at: str = datetime.now(UTC).isoformat()
        print(f"Offline transaction: {offline_transaction_id}; readings buffered", flush=True)
        async with reconnect(url=url, ocpp_identity=ocpp_identity) as socket:
            charger = ChargePoint(id=ocpp_identity, connection=socket)
            reader = asyncio.create_task(coro=charger.start())
            try:
                boot = await charger.call(
                    payload=call.BootNotification(
                        charge_point_vendor="Demo", charge_point_model="Simulator"
                    ),
                    suppress=False,
                )
                if (
                    not isinstance(boot, call_result.BootNotification)
                    or boot.status != RegistrationStatus.accepted.value
                ):
                    raise RuntimeError("charger did not receive an accepted boot response")
                await send_completion(
                    charger=charger,
                    connector=connector,
                    transaction_id=offline_transaction_id,
                    reading_at=reading_at,
                    stopped_at=stopped_at,
                )
                await asyncio.sleep(delay=hold)
            finally:
                reader.cancel()
                await asyncio.gather(reader, return_exceptions=True)


@asynccontextmanager
async def reconnect(
    url: str, ocpp_identity: str, attempts: int = 10, delay: float = 0.25
) -> AsyncIterator[WebSocketClientProtocol]:
    """Retry rejected handshakes briefly while the previous connection is released."""
    socket: WebSocketClientProtocol
    for attempt in range(attempts):
        try:
            socket = await websockets.connect(
                uri=f"{url.rstrip('/')}/{ocpp_identity}", subprotocols=[Subprotocol("ocpp1.6")]
            )
            break
        except InvalidStatusCode as exc:
            if exc.status_code != 403 or attempt == attempts - 1:
                raise
            await asyncio.sleep(delay=delay)
    else:
        raise ValueError("at least one reconnect attempt is required")
    try:
        yield socket
    finally:
        await socket.close()


async def send_completion(
    charger: ChargePoint,
    connector: int,
    transaction_id: int,
    reading_at: str | None = None,
    stopped_at: str | None = None,
) -> None:
    """Send one reading followed by the final stop and require valid responses."""
    await send_reading(
        charger=charger,
        connector=connector,
        transaction_id=transaction_id,
        energy_wh=12_000,
        observed_at=reading_at or datetime.now(UTC).isoformat(),
    )
    await send_stop(
        charger=charger,
        transaction_id=transaction_id,
        meter_stop_wh=13_500,
        stopped_at=stopped_at or datetime.now(UTC).isoformat(),
    )


async def send_reading(
    charger: ChargePoint, connector: int, transaction_id: int, energy_wh: int, observed_at: str
) -> None:
    """Send one cumulative imported-energy reading and require its acknowledgement."""
    reading: object = await charger.call(
        payload=call.MeterValues(
            connector_id=connector,
            transaction_id=transaction_id,
            meter_value=[
                {
                    "timestamp": observed_at,
                    "sampled_value": [
                        {
                            "value": str(energy_wh),
                            "measurand": "Energy.Active.Import.Register",
                            "unit": "Wh",
                        }
                    ],
                }
            ],
        ),
        suppress=False,
    )
    if not isinstance(reading, call_result.MeterValues):
        raise RuntimeError("charger did not receive a valid meter response")


async def send_stop(
    charger: ChargePoint, transaction_id: int, meter_stop_wh: int, stopped_at: str
) -> None:
    """Report a final meter value and require a valid stop response."""
    stop: object = await charger.call(
        payload=call.StopTransaction(
            transaction_id=transaction_id,
            meter_stop=meter_stop_wh,
            timestamp=stopped_at,
        ),
        suppress=False,
    )
    if not isinstance(stop, call_result.StopTransaction):
        raise RuntimeError("charger did not receive a valid stop response")
    print(f"Completed transaction: {transaction_id}", flush=True)


def slowdown_is_sufficient(readings: list[tuple[datetime, int]]) -> bool:
    """Compare average rates using the timestamps and values sent by the charger."""
    if len(readings) != 3:
        return False
    (first_at, first_wh), (second_at, second_wh), (third_at, third_wh) = readings
    first_seconds: float = (second_at - first_at).total_seconds()
    second_seconds: float = (third_at - second_at).total_seconds()
    first_delta: int = second_wh - first_wh
    second_delta: int = third_wh - second_wh
    if first_seconds <= 0 or second_seconds <= 0 or first_delta <= 0 or second_delta < 0:
        return False
    return second_delta / second_seconds <= SLOWDOWN_MAX_RATE_RATIO * first_delta / first_seconds


async def run_slowdown(
    charger: ChargePoint,
    reader: asyncio.Task[None],
    connector: int,
    transaction_id: int,
    investigation_seconds: float,
) -> None:
    """Send a slowdown profile, hold the connection, then report a stop."""
    readings: list[tuple[datetime, int]] = []
    for index, energy_wh in enumerate(SLOWDOWN_METER_VALUES_WH):
        if index:
            await asyncio.sleep(delay=SLOWDOWN_INTERVAL_SECONDS)
        observed_at: datetime = datetime.now(UTC)
        await send_reading(
            charger=charger,
            connector=connector,
            transaction_id=transaction_id,
            energy_wh=energy_wh,
            observed_at=observed_at.isoformat(),
        )
        readings.append((observed_at, energy_wh))
    if not slowdown_is_sufficient(readings=readings):
        raise RuntimeError("slowdown setup failed: actual reading intervals did not meet threshold")
    if reader.done():
        raise RuntimeError("charger disconnected before the investigation window")
    print(f"Investigation ready: transaction {transaction_id}", flush=True)
    completed, _ = await asyncio.wait({reader}, timeout=investigation_seconds)
    if completed:
        await reader
        raise RuntimeError("charger disconnected during the investigation window")
    await send_stop(
        charger=charger,
        transaction_id=transaction_id,
        meter_stop_wh=readings[-1][1],
        stopped_at=datetime.now(UTC).isoformat(),
    )


def main() -> None:
    """Parse simulator options and run the asynchronous charger."""
    parser: argparse.ArgumentParser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="ws://app:8000/ocpp")
    parser.add_argument("--ocpp-identity", default="demo-1")
    parser.add_argument("--connector", type=int, default=1)
    parser.add_argument("--id-tag", default="DEMO", help="Simulated charging identifier.")
    parser.add_argument("--hold", type=float, default=30)
    parser.add_argument("--session", action="store_true", help="Run a charging session.")
    parser.add_argument(
        "--disconnect-after-start",
        action="store_true",
        help="With --session, disconnect after an accepted start without stopping it.",
    )
    parser.add_argument(
        "--reconnect-after-offline",
        action="store_true",
        help="With --session, buffer a reading and stop while disconnected, then report them.",
    )
    parser.add_argument(
        "--offline-seconds", type=float, default=2, help="Seconds to wait before reconnecting."
    )
    parser.add_argument(
        "--slowdown", action="store_true", help="With --session, run a slowdown investigation."
    )
    parser.add_argument(
        "--investigation-seconds",
        type=float,
        default=DEFAULT_INVESTIGATION_SECONDS,
        help="Connected slowdown investigation window in seconds (default: 120).",
    )
    args: argparse.Namespace = parser.parse_args()
    if args.disconnect_after_start and not args.session:
        parser.error("--disconnect-after-start requires --session")
    if args.reconnect_after_offline and not args.session:
        parser.error("--reconnect-after-offline requires --session")
    if args.disconnect_after_start and args.reconnect_after_offline:
        parser.error("disconnect and reconnect modes cannot be combined")
    if args.slowdown and (
        not args.session or args.disconnect_after_start or args.reconnect_after_offline
    ):
        parser.error("--slowdown requires --session and cannot be combined with disconnect modes")
    if args.slowdown and (
        not math.isfinite(args.investigation_seconds) or args.investigation_seconds <= 0
    ):
        parser.error("--investigation-seconds must be positive and finite")
    if args.offline_seconds <= 0:
        parser.error("--offline-seconds must be positive")
    asyncio.run(
        main=run(
            url=args.url,
            ocpp_identity=args.ocpp_identity,
            connector=args.connector,
            hold=args.hold,
            session=args.session,
            disconnect_after_start=args.disconnect_after_start,
            reconnect_after_offline=args.reconnect_after_offline,
            offline_seconds=args.offline_seconds,
            id_tag=args.id_tag,
            slowdown=args.slowdown,
            investigation_seconds=args.investigation_seconds,
        )
    )


if __name__ == "__main__":
    main()
