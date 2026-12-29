"""Exercise staged simulator decisions and uncertain stop outcomes end to end."""

import asyncio
import json
import subprocess
import sys
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import httpx
import pytest
import websockets
from ocpp.exceptions import PropertyConstraintViolationError
from ocpp.v16 import ChargePoint
from websockets.legacy.server import WebSocketServerProtocol
from websockets.typing import Subprotocol

from app import staged_simulator
from app.simulator_control import RunControl, Stage, create_control_app
from tests.test_end_to_end import free_port, start_server, stop_server


@pytest.fixture
def staged_services(isolated_database: str) -> Iterator[tuple[str, str, str, UUID]]:
    """Start isolated session and gateway services with a registered charger."""
    gateway_port, session_port = free_port(), free_port()
    base = f"http://127.0.0.1:{gateway_port}"
    session_url = f"http://127.0.0.1:{session_port}"
    identity = f"staged-failure-{uuid4().hex}"
    service = start_server(port=session_port, module="session_service.main:app")
    gateway: subprocess.Popen[bytes] | None = None
    try:
        gateway = start_server(port=gateway_port, session_url=session_url)
        registration = httpx.post(
            f"{base}/stations", json={"ocpp_identity": identity, "connectors": [1]}
        )
        assert registration.status_code == 201, registration.text
        yield base, session_url, identity, UUID(registration.json()["id"])
    finally:
        if gateway is not None:
            stop_server(gateway)
        stop_server(service)


def test_staged_start_rejection_is_not_unknown(
    staged_services: tuple[str, str, str, UUID],
) -> None:
    """An occupied connector causes a definite start rejection without another session."""
    base, session_url, identity, station_id = staged_services
    existing = httpx.post(
        f"{session_url}/sessions",
        json={
            "station_id": str(station_id),
            "connector_id": 1,
            "started_at": datetime.now(UTC).isoformat(),
            "meter_start_wh": 10000,
            "id_tag": "DEMO",
        },
    )
    assert existing.status_code == 201, existing.text
    control = RunControl(run_id=uuid4(), station_id=station_id, connector_id=1)

    async def exercise() -> None:
        """Run the real charger against the occupied connector."""
        async with httpx.AsyncClient(base_url=base, timeout=2) as client:
            await staged_simulator.run_profile(
                control, client, base.replace("http://", "ws://") + "/ocpp", identity, "DEMO", 1
            )

    asyncio.run(asyncio.wait_for(exercise(), timeout=20))
    assert control.view().stage == Stage.FAILED
    assert control.view().failure_detail == "session start rejected"
    assert control.view().transaction_id is None
    sessions = httpx.get(f"{base}/stations/{station_id}/sessions?state=active")
    assert sessions.status_code == 200 and len(sessions.json()) == 1
    assert sessions.json()[0]["transaction_id"] == existing.json()["transaction_id"]


def test_stable_profile_does_not_become_ready_when_rates_do_not_match(
    staged_services: tuple[str, str, str, UUID], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed comparison cannot be presented as stable evidence."""
    base, _, identity, station_id = staged_services
    control = RunControl(run_id=uuid4(), station_id=station_id, connector_id=1)
    monkeypatch.setattr(staged_simulator, "SLOWDOWN_INTERVAL_SECONDS", 0.2)
    monkeypatch.setattr(staged_simulator, "rates_are_stable", lambda readings: False)

    async def exercise() -> None:
        """Run the stable profile against the gateway and session service."""
        async with httpx.AsyncClient(base_url=base, timeout=2) as client:
            await staged_simulator.run_profile(
                control,
                client,
                base.replace("http://", "ws://") + "/ocpp",
                identity,
                "DEMO",
                1,
                staged_simulator.Profile.STABLE,
            )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=create_control_app(control)),
            base_url="http://control",
        ) as client:
            response = await client.get(f"/runs/{control.run_id}")
            assert response.status_code == 200
            assert response.json()["failure_detail"] == "profile rate did not meet criterion"

    asyncio.run(asyncio.wait_for(exercise(), timeout=20))
    view = control.view()
    assert view.stage == Stage.FAILED
    session = httpx.get(f"{base}/sessions/{view.transaction_id}")
    assert session.status_code == 200 and session.json()["state"] == "active"
    assert [item["energy_wh"] for item in session.json()["readings"]] == [10000, 10006, 10012]


def test_sparse_profile_waits_for_queryable_reading(
    staged_services: tuple[str, str, str, UUID], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Do not mark sparse evidence ready when the session query is unavailable."""
    base, _, identity, station_id = staged_services
    control = RunControl(run_id=uuid4(), station_id=station_id, connector_id=1)
    evidence = AsyncMock(return_value=False)
    monkeypatch.setattr(staged_simulator, "wait_for_session", evidence)

    async def exercise() -> None:
        """Run the sparse profile with an unavailable evidence query."""
        async with httpx.AsyncClient(base_url=base, timeout=2) as client:
            await staged_simulator.run_profile(
                control,
                client,
                base.replace("http://", "ws://") + "/ocpp",
                identity,
                "DEMO",
                1,
                staged_simulator.Profile.SPARSE,
            )

    asyncio.run(asyncio.wait_for(exercise(), timeout=20))
    view = control.view()
    assert view.stage == Stage.FAILED
    evidence.assert_awaited_once()
    session = httpx.get(f"{base}/sessions/{view.transaction_id}")
    assert session.status_code == 200 and session.json()["state"] == "active"
    assert [item["energy_wh"] for item in session.json()["readings"]] == [10000]


def test_staged_deauthorized_start_sends_stop(
    staged_services: tuple[str, str, str, UUID],
) -> None:
    """A tag disabled after authorization results in a recorded deauthorized stop."""
    base, _, identity, station_id = staged_services
    proxy_port = free_port()
    gateway_ws = base.replace("http://", "ws://") + f"/ocpp/{identity}"
    control = RunControl(run_id=uuid4(), station_id=station_id, connector_id=1)
    stops: list[dict[str, Any]] = []

    async def proxy(charger: WebSocketServerProtocol) -> None:
        """Disable the tag immediately before forwarding the start transaction."""
        async with websockets.connect(
            gateway_ws, subprotocols=[Subprotocol("ocpp1.6")]
        ) as upstream:
            async for raw in charger:
                message: list[Any] = json.loads(raw)
                if message[2] == "StartTransaction":
                    async with httpx.AsyncClient(base_url=base) as client:
                        result = await client.put(
                            "/charging-tags",
                            json={"id_tag": "DEMO", "active": False, "expected_version": 1},
                        )
                        assert result.status_code == 200, result.text
                if message[2] == "StopTransaction":
                    stops.append(message[3])
                await upstream.send(raw)
                await charger.send(await upstream.recv())

    async def exercise() -> None:
        """Run the charger through the decision-changing proxy."""
        async with websockets.serve(
            proxy, "127.0.0.1", proxy_port, subprotocols=[Subprotocol("ocpp1.6")]
        ):
            async with httpx.AsyncClient(base_url=base, timeout=2) as client:
                await staged_simulator.run_profile(
                    control, client, f"ws://127.0.0.1:{proxy_port}", identity, "DEMO", 1
                )

    asyncio.run(asyncio.wait_for(exercise(), timeout=20))
    assert len(stops) == 1 and stops[0]["reason"] == "DeAuthorized"
    assert stops[0]["meterStop"] == 10000
    view = control.view()
    assert view.stage == Stage.FAILED_WITH_STOP
    assert view.failure_detail == "transaction was not authorized"
    session = httpx.get(f"{base}/sessions/{view.transaction_id}")
    assert session.status_code == 200
    assert session.json()["authorization_status"] == "invalid"
    assert session.json()["state"] == "completed" and session.json()["readings"] == []


def test_staged_lost_stop_response_is_reconciled(
    staged_services: tuple[str, str, str, UUID], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A committed stop is confirmed by query even when its OCPP response is lost."""
    base, _, identity, station_id = staged_services
    proxy_port = free_port()
    gateway_ws = base.replace("http://", "ws://") + f"/ocpp/{identity}"
    control = RunControl(run_id=uuid4(), station_id=station_id, connector_id=1)
    stops: list[dict[str, Any]] = []
    monkeypatch.setattr(staged_simulator, "SLOWDOWN_INTERVAL_SECONDS", 1)
    monkeypatch.setattr(staged_simulator, "STOP_RESPONSE_TIMEOUT_SECONDS", 1)

    async def proxy(charger: WebSocketServerProtocol) -> None:
        """Forward the stop, then close without forwarding its successful response."""
        async with websockets.connect(
            gateway_ws, subprotocols=[Subprotocol("ocpp1.6")]
        ) as upstream:
            async for raw in charger:
                message: list[Any] = json.loads(raw)
                await upstream.send(raw)
                response = await upstream.recv()
                if message[2] == "StopTransaction":
                    stops.append(message[3])
                    assert json.loads(response)[0] == 3
                    await charger.close()
                    return
                await charger.send(response)

    async def exercise() -> None:
        """Request a finish once the real session evidence is ready."""
        async with websockets.serve(
            proxy, "127.0.0.1", proxy_port, subprotocols=[Subprotocol("ocpp1.6")]
        ):
            async with httpx.AsyncClient(base_url=base, timeout=2) as client:
                task = asyncio.create_task(
                    staged_simulator.run_profile(
                        control, client, f"ws://127.0.0.1:{proxy_port}", identity, "DEMO", 20
                    )
                )
                try:
                    async with asyncio.timeout(15):
                        while control.view().stage != Stage.INITIAL_READY:
                            if task.done():
                                await task
                                raise AssertionError(f"run ended early: {control.view()}")
                            await asyncio.sleep(0.05)
                    control.request_finish(request_id=uuid4())
                    await asyncio.wait_for(task, timeout=15)
                finally:
                    if not task.done():
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(exercise())
    assert len(stops) == 1
    view = control.view()
    assert view.stage == Stage.FINISHED
    session = httpx.get(f"{base}/sessions/{view.transaction_id}")
    assert session.status_code == 200
    assert session.json()["state"] == "completed" and session.json()["meter_stop_wh"] == 10007


def test_lost_stop_response_with_unavailable_query_remains_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A lost stop response and unavailable session query cannot confirm completion."""

    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    control.bind_session(station_id=control.station_id, connector_id=1, transaction_id=42)
    control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)
    request_id = uuid4()
    control.request_finish(request_id=request_id)
    charger = Mock(spec=ChargePoint)
    charger.call = AsyncMock(side_effect=TimeoutError())
    monkeypatch.setattr(staged_simulator, "EVIDENCE_TIMEOUT_SECONDS", 0.05)

    def unavailable(request: httpx.Request) -> httpx.Response:
        """Make the session query fail independently of the stop."""
        return httpx.Response(status_code=503, request=request)

    async def exercise() -> None:
        """Attempt the stop and bounded evidence query."""
        async with httpx.AsyncClient(
            base_url="http://gateway", transport=httpx.MockTransport(unavailable)
        ) as client:
            await staged_simulator.finish_session(
                charger=charger,
                client=client,
                control=control,
                transaction_id=42,
                readings=[],
                meter_stop_wh=10000,
            )

    asyncio.run(exercise())
    assert control.view().stage == Stage.OUTCOME_UNKNOWN
    assert control.request_finish(request_id=request_id).stage == Stage.OUTCOME_UNKNOWN
    charger.call.assert_awaited_once()


def test_confirmed_cleanup_does_not_mark_failed_scenario_successful() -> None:
    """A recorded stop does not erase an earlier scenario failure."""
    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    control.bind_session(station_id=control.station_id, connector_id=1, transaction_id=42)
    control.transition(
        expected=Stage.STARTING, target=Stage.FAILED, failure_detail="transaction not authorized"
    )
    control.request_finish(request_id=uuid4())
    with pytest.raises(ValueError, match="failed scenario"):
        control.transition(expected=Stage.FINISHING, target=Stage.FINISHED)
    view = control.transition(expected=Stage.FINISHING, target=Stage.FAILED_WITH_STOP)
    assert view.failure_detail == "transaction not authorized"


def test_rejected_automatic_stop_preserves_both_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the scenario failure and rejected stop visible in the control response."""
    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    control.bind_session(station_id=control.station_id, connector_id=1, transaction_id=42)
    control.transition(
        expected=Stage.STARTING,
        target=Stage.FAILED,
        failure_detail="transaction was not authorized",
    )
    control.request_finish(request_id=uuid4())
    charger = Mock(spec=ChargePoint)
    charger.call = AsyncMock(side_effect=PropertyConstraintViolationError())
    monkeypatch.setattr(staged_simulator, "wait_for_session", AsyncMock(return_value=False))

    async def exercise() -> None:
        """Attempt the automatic stop and inspect the resulting control state."""
        async with httpx.AsyncClient(base_url="http://gateway") as client:
            await staged_simulator.finish_session(
                charger=charger,
                client=client,
                control=control,
                transaction_id=42,
                readings=[],
                meter_stop_wh=10000,
                reason="DeAuthorized",
            )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=create_control_app(control)),
            base_url="http://control",
        ) as client:
            response = await client.get(f"/runs/{control.run_id}")
            assert response.status_code == 200
            view = response.json()
            assert view["stage"] == "stop_failed"
            assert view["failure_detail"] == "transaction was not authorized"
            assert view["stop_failure_detail"] == "stop rejected"

    asyncio.run(exercise())
    charger.call.assert_awaited_once()


def test_unexpected_stop_error_is_raised_after_reconciliation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unexpected error remains visible without assuming the stop failed."""

    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    control.bind_session(station_id=control.station_id, connector_id=1, transaction_id=42)
    control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)
    control.request_finish(request_id=uuid4())
    charger = Mock(spec=ChargePoint)
    charger.call = AsyncMock(side_effect=RuntimeError("unexpected error"))
    evidence = AsyncMock(return_value=False)
    monkeypatch.setattr(staged_simulator, "wait_for_session", evidence)

    async def exercise() -> None:
        """Attempt a stop that raises an unexpected error."""
        async with httpx.AsyncClient(base_url="http://gateway") as client:
            await staged_simulator.finish_session(
                charger=charger,
                client=client,
                control=control,
                transaction_id=42,
                readings=[],
                meter_stop_wh=10000,
            )

    with pytest.raises(RuntimeError, match="unexpected error"):
        asyncio.run(exercise())
    evidence.assert_awaited_once()
    assert control.view().stage == Stage.OUTCOME_UNKNOWN


def test_disconnect_after_recovery_is_visible_through_control_api(
    staged_services: tuple[str, str, str, UUID], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Expose a failed run when the charger disconnects after recovery readiness."""
    base, _, identity, station_id = staged_services
    proxy_port, control_port = free_port(), free_port()
    run_id = uuid4()
    monkeypatch.setattr(staged_simulator, "uuid4", lambda: run_id)
    monkeypatch.setattr(staged_simulator, "SLOWDOWN_INTERVAL_SECONDS", 0.5)
    monkeypatch.setattr(staged_simulator, "CONTROL_RESULT_SECONDS", 2)

    async def exercise() -> None:
        """Run the simulator through a proxy that disconnects on demand."""
        disconnect = asyncio.Event()

        async def proxy(charger: WebSocketServerProtocol) -> None:
            """Forward OCPP traffic until the test closes the connection."""
            async with websockets.connect(
                base.replace("http://", "ws://") + f"/ocpp/{identity}",
                subprotocols=[Subprotocol("ocpp1.6")],
            ) as upstream:

                async def close_on_request() -> None:
                    """Close the charger connection when recovery is ready."""
                    await disconnect.wait()
                    await charger.close()

                closer = asyncio.create_task(close_on_request())
                try:
                    async for raw in charger:
                        await upstream.send(raw)
                        await charger.send(await upstream.recv())
                finally:
                    closer.cancel()
                    await asyncio.gather(closer, return_exceptions=True)

        async with websockets.serve(
            proxy, "127.0.0.1", proxy_port, subprotocols=[Subprotocol("ocpp1.6")]
        ):
            task = asyncio.create_task(
                staged_simulator.run(
                    station_id,
                    1,
                    identity,
                    "DEMO",
                    f"ws://127.0.0.1:{proxy_port}",
                    base,
                    "127.0.0.1",
                    control_port,
                    20,
                )
            )
            path = f"http://127.0.0.1:{control_port}/runs/{run_id}"
            try:
                async with httpx.AsyncClient() as client:
                    async with asyncio.timeout(20):
                        while True:
                            try:
                                response = await client.get(path)
                                if response.json()["stage"] == "initial_ready":
                                    break
                            except httpx.ConnectError:
                                pass
                            assert not task.done()
                            await asyncio.sleep(0.05)
                        response = await client.post(
                            f"{path}/advance", json={"request_id": str(uuid4())}
                        )
                        assert response.status_code == 202
                        while (await client.get(path)).json()["stage"] != "recovery_ready":
                            assert not task.done()
                            await asyncio.sleep(0.05)
                        disconnect.set()
                        while True:
                            view = (await client.get(path)).json()
                            if view["stage"] == "failed":
                                break
                            assert not task.done()
                            await asyncio.sleep(0.05)
                        assert view["failure_detail"] == "simulation failed"
                        finish = await client.post(
                            f"{path}/finish", json={"request_id": str(uuid4())}
                        )
                        assert finish.status_code == 409
                        after_finish = (await client.get(path)).json()
                        assert after_finish["stage"] == "failed"
                        assert after_finish["finish_request_id"] is None
                        assert (
                            await client.get(f"{base}/sessions/{view['transaction_id']}")
                        ).json()["state"] == "active"
                with pytest.raises(RuntimeError, match="state failed"):
                    await task
            finally:
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)

    asyncio.run(exercise())


def test_restart_does_not_restore_interrupted_run(
    staged_services: tuple[str, str, str, UUID],
) -> None:
    """An accepted advance cannot be retried after the simulator process is killed."""
    base, _, identity, station_id = staged_services
    control_port: int = free_port()
    control_base: str = f"http://127.0.0.1:{control_port}"

    async def exercise() -> None:
        """Interrupt a running process and start another on the same control port."""
        processes: list[asyncio.subprocess.Process] = []

        async def start() -> tuple[asyncio.subprocess.Process, str]:
            """Start a simulator and read its generated run ID."""
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "app.staged_simulator",
                "--station-id",
                str(station_id),
                "--ocpp-identity",
                identity,
                "--url",
                base.replace("http://", "ws://") + "/ocpp",
                "--gateway-url",
                base,
                "--control-host",
                "127.0.0.1",
                "--control-port",
                str(control_port),
                "--diagnosis-seconds",
                "60",
                "--profile",
                "slowdown",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            processes.append(process)
            assert process.stdout is not None
            async with asyncio.timeout(20):
                while line := await process.stdout.readline():
                    text: str = line.decode()
                    if text.startswith("Run ID: "):
                        return process, text.removeprefix("Run ID: ").strip()
            raise AssertionError("simulator exited without a run ID")

        try:
            async with httpx.AsyncClient(timeout=2) as client:
                first, first_run_id = await start()
                first_path: str = f"{control_base}/runs/{first_run_id}"
                async with asyncio.timeout(20):
                    while True:
                        view = (await client.get(first_path)).json()
                        if view["stage"] == "initial_ready":
                            break
                        assert view["stage"] == "starting", view
                        await asyncio.sleep(0.05)
                transaction_id: int = view["transaction_id"]
                initial_session = await client.get(f"{base}/sessions/{transaction_id}")
                assert initial_session.status_code == 200, initial_session.text
                initial_readings: list[dict[str, Any]] = initial_session.json()["readings"]
                assert len(initial_readings) == 3
                request_id: str = str(uuid4())
                advance = await client.post(
                    f"{first_path}/advance", json={"request_id": request_id}
                )
                assert advance.status_code == 202, advance.text
                assert advance.json()["stage"] == "advancing"
                assert advance.json()["advance_request_id"] == request_id
                first.kill()
                await first.wait()
                with pytest.raises(httpx.ConnectError):
                    await client.get(first_path)
                async with asyncio.timeout(20):
                    while True:
                        station = await client.get(f"{base}/stations/{station_id}")
                        assert station.status_code == 200, station.text
                        if station.json()["connection_state"] == "disconnected":
                            break
                        await asyncio.sleep(0.05)
                session = await client.get(f"{base}/sessions/{transaction_id}")
                assert session.status_code == 200 and session.json()["state"] == "active"
                assert session.json()["readings"][: len(initial_readings)] == initial_readings

                _, second_run_id = await start()
                assert second_run_id != first_run_id
                assert (await client.get(first_path)).status_code == 404
                assert (
                    await client.post(f"{first_path}/advance", json={"request_id": request_id})
                ).status_code == 404
                second_path: str = f"{control_base}/runs/{second_run_id}"
                async with asyncio.timeout(20):
                    while True:
                        view = (await client.get(second_path)).json()
                        if view["stage"] == "failed":
                            break
                        assert view["stage"] == "starting", view
                        await asyncio.sleep(0.05)
                assert view["failure_detail"] == "session start rejected"
                assert view["transaction_id"] is None
                original = await client.get(f"{base}/sessions/{transaction_id}")
                assert original.status_code == 200 and original.json()["state"] == "active"
                assert original.json()["readings"][: len(initial_readings)] == initial_readings
        finally:
            for process in processes:
                if process.returncode is None:
                    process.kill()
                    await process.wait()

    asyncio.run(exercise())


def test_unexpected_advance_error_keeps_unknown_result_available(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the control API available before propagating an unexpected advance error."""
    run_id, station_id = uuid4(), uuid4()
    control_port = free_port()
    monkeypatch.setattr(staged_simulator, "uuid4", lambda: run_id)
    monkeypatch.setattr(staged_simulator, "CONTROL_RESULT_SECONDS", 2)
    monkeypatch.setattr(
        staged_simulator, "send_reading", AsyncMock(side_effect=TypeError("unexpected"))
    )

    async def scenario(control: RunControl, client: httpx.AsyncClient, *args: object) -> None:
        """Reach advancement and inject an unexpected reading failure."""
        control.bind_session(station_id, 1, 42)
        control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)
        while control.view().stage != Stage.ADVANCING:
            await asyncio.sleep(0.01)
        reader = asyncio.create_task(asyncio.sleep(30))
        try:
            await staged_simulator.advance_to_recovery(
                Mock(spec=ChargePoint), reader, client, control, 42, []
            )
        finally:
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)

    monkeypatch.setattr(staged_simulator, "run_profile", scenario)

    async def exercise() -> None:
        """Read the unknown outcome through the real control endpoint."""
        task = asyncio.create_task(
            staged_simulator.run(
                station_id,
                1,
                "station",
                "DEMO",
                "ws://unused",
                "http://unused",
                "127.0.0.1",
                control_port,
                20,
            )
        )
        path = f"http://127.0.0.1:{control_port}/runs/{run_id}"
        try:
            async with httpx.AsyncClient() as client:
                async with asyncio.timeout(10):
                    while True:
                        try:
                            if (await client.get(path)).json()["stage"] == "initial_ready":
                                break
                        except httpx.ConnectError:
                            pass
                        assert not task.done()
                        await asyncio.sleep(0.05)
                    request_id = str(uuid4())
                    assert (
                        await client.post(f"{path}/advance", json={"request_id": request_id})
                    ).status_code == 202
                    while True:
                        view = (await client.get(path)).json()
                        if view["stage"] == "advance_outcome_unknown":
                            break
                        assert not task.done()
                        await asyncio.sleep(0.05)
                    assert view["advance_request_id"] == request_id
            with pytest.raises(TypeError, match="unexpected"):
                await task
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(exercise())
