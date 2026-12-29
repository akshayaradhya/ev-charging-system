"""Exercise the staged slowdown control endpoint against the gateway and session API."""

import asyncio
import os
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import httpx
import pytest

from app import staged_simulator
from app.simulator_control import RunControl, Stage
from tests.test_end_to_end import free_port, start_server, stop_server


@pytest.mark.parametrize(
    ("finish_requested", "advance_requested", "profile"),
    [
        (True, False, "slowdown"),
        (False, False, "slowdown"),
        (True, True, "slowdown"),
        (True, False, "stable"),
        (True, False, "sparse"),
    ],
)
def test_staged_profile_finishes_after_request_or_timeout(
    isolated_database: str, finish_requested: bool, advance_requested: bool, profile: str
) -> None:
    """Expose queryable evidence while connected, then verify the recorded stop."""
    gateway_port, session_port, control_port = free_port(), free_port(), free_port()
    base = f"http://127.0.0.1:{gateway_port}"
    control_base = f"http://127.0.0.1:{control_port}"
    identity = f"staged-{uuid4().hex}"
    service = start_server(port=session_port, module="session_service.main:app")
    gateway: subprocess.Popen[bytes] | None = None
    simulator: subprocess.Popen[bytes] | None = None
    try:
        gateway = start_server(port=gateway_port, session_url=f"http://127.0.0.1:{session_port}")
        registered = httpx.post(
            f"{base}/stations", json={"ocpp_identity": identity, "connectors": [1]}
        )
        assert registered.status_code == 201, registered.text
        station_id: str = registered.json()["id"]
        with tempfile.TemporaryFile() as output:
            simulator = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "app.staged_simulator",
                    "--station-id",
                    station_id,
                    "--ocpp-identity",
                    identity,
                    "--url",
                    f"ws://127.0.0.1:{gateway_port}/ocpp",
                    "--gateway-url",
                    base,
                    "--control-host",
                    "127.0.0.1",
                    "--control-port",
                    str(control_port),
                    "--diagnosis-seconds",
                    "15",
                    "--profile",
                    profile,
                ],
                stdout=output,
                stderr=subprocess.STDOUT,
            )
            deadline = time.monotonic() + 45
            run_id: str | None = None
            while time.monotonic() < deadline:
                log = os.pread(output.fileno(), 65536, 0).decode()
                for line in log.splitlines():
                    if line.startswith("Run ID: "):
                        run_id = line.removeprefix("Run ID: ").strip()
                if run_id is not None:
                    break
                assert simulator.poll() is None, log
                time.sleep(0.1)
            assert run_id is not None, log
            path = f"{control_base}/runs/{run_id}"
            deadline = time.monotonic() + 45
            view: dict[str, Any] = {}
            while time.monotonic() < deadline:
                response = httpx.get(path)
                assert response.status_code == 200, response.text
                view = response.json()
                if view["stage"] == "initial_ready":
                    break
                assert view["stage"] == "starting", view
                assert simulator.poll() is None, os.pread(output.fileno(), 65536, 0).decode()
                time.sleep(0.1)
            assert view["stage"] == "initial_ready", view
            assert view["station_id"] == station_id and view["connector_id"] == 1
            transaction_id: int = view["transaction_id"]
            session_response = httpx.get(f"{base}/sessions/{transaction_id}")
            assert session_response.status_code == 200, session_response.text
            session = session_response.json()
            assert session["state"] == "active"
            assert "profile" not in session
            if profile == "sparse":
                expected_readings = [10000]
            else:
                expected_readings = [10000, 10006, 10012 if profile == "stable" else 10007]
            assert [reading["energy_wh"] for reading in session["readings"]] == expected_readings
            observed = [
                datetime.fromisoformat(reading["observed_at"]) for reading in session["readings"]
            ]
            first: float = 0
            if profile != "sparse":
                first = (observed[1] - observed[0]).total_seconds()
                second = (observed[2] - observed[1]).total_seconds()
                assert first > 0 and second > 0
                if profile == "stable":
                    assert 0.75 * 6 / first <= 6 / second <= 1.25 * 6 / first
                    assert 6 / second > 0.5 * 6 / first
                else:
                    assert 1 / second <= 0.5 * 6 / first
            if profile in {"stable", "sparse"}:
                assert (
                    httpx.post(f"{path}/advance", json={"request_id": str(uuid4())}).status_code
                    == 409
                )
            station = httpx.get(f"{base}/stations/{station_id}")
            assert station.status_code == 200 and station.json()["connection_state"] == "connected"
            assert "profile" not in station.json()
            final_meter = expected_readings[-1]
            if advance_requested:

                def request_advance(request_id: str) -> httpx.Response:
                    """Send one controller's advance request to the running simulator."""
                    return httpx.post(f"{path}/advance", json={"request_id": request_id})

                request_ids: list[str] = [str(uuid4()), str(uuid4())]
                with ThreadPoolExecutor(max_workers=2) as executor:
                    responses: list[httpx.Response] = list(
                        executor.map(request_advance, request_ids)
                    )
                assert sorted(response.status_code for response in responses) == [202, 409]
                advance = next(response for response in responses if response.status_code == 202)
                advance_id: str = advance.json()["advance_request_id"]
                assert advance_id in request_ids
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    view = httpx.get(path).json()
                    if view["stage"] == "recovery_ready":
                        break
                    assert view["stage"] == "advancing", view
                    time.sleep(0.1)
                assert view["stage"] == "recovery_ready", view
                retry = httpx.post(f"{path}/advance", json={"request_id": advance_id})
                assert retry.status_code == 202 and retry.json()["stage"] == "recovery_ready"
                assert (
                    httpx.post(f"{path}/advance", json={"request_id": str(uuid4())}).status_code
                    == 409
                )
                session = httpx.get(f"{base}/sessions/{transaction_id}").json()
                assert session["state"] == "active"
                assert [reading["energy_wh"] for reading in session["readings"]] == [
                    10000,
                    10006,
                    10007,
                    10007,
                    10019,
                ]
                observed = [
                    datetime.fromisoformat(item["observed_at"]) for item in session["readings"]
                ]
                recovery = (observed[4] - observed[3]).total_seconds()
                assert recovery > 0 and 12 / recovery >= 0.75 * 6 / first
                final_meter = 10019
            if finish_requested:
                finish_id = str(uuid4())
                finish = httpx.post(f"{path}/finish", json={"request_id": finish_id})
                assert finish.status_code == 202
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                response = httpx.get(path)
                assert response.status_code == 200, response.text
                view = response.json()
                if view["stage"] == "finished":
                    break
                assert view["stage"] in {"initial_ready", "recovery_ready", "finishing"}, view
                time.sleep(0.1)
            assert view["stage"] == "finished", view
            if finish_requested:
                retry = httpx.post(f"{path}/finish", json={"request_id": finish_id})
                assert retry.status_code == 202 and retry.json()["stage"] == "finished"
            completed = httpx.get(f"{base}/sessions/{transaction_id}")
            assert completed.status_code == 200, completed.text
            assert completed.json()["state"] == "completed"
            assert completed.json()["meter_stop_wh"] == final_meter
            assert simulator.wait(timeout=20) == 0, os.pread(output.fileno(), 65536, 0).decode()
    finally:
        if simulator is not None and simulator.poll() is None:
            simulator.kill()
            simulator.wait(timeout=10)
        if gateway is not None:
            stop_server(gateway)
        stop_server(service)


def test_successive_runs_keep_session_evidence_separate(isolated_database: str) -> None:
    """Two runs on one connector retain their own completed session and readings."""
    gateway_port, session_port = free_port(), free_port()
    base: str = f"http://127.0.0.1:{gateway_port}"
    identity: str = f"repeat-{uuid4().hex}"
    service = start_server(port=session_port, module="session_service.main:app")
    gateway: subprocess.Popen[bytes] | None = None
    simulator: subprocess.Popen[bytes] | None = None
    sessions: list[dict[str, Any]] = []
    run_ids: list[str] = []
    try:
        gateway = start_server(port=gateway_port, session_url=f"http://127.0.0.1:{session_port}")
        registered = httpx.post(
            f"{base}/stations", json={"ocpp_identity": identity, "connectors": [1]}
        )
        assert registered.status_code == 201, registered.text
        station_id: str = registered.json()["id"]
        for _ in range(2):
            control_port: int = free_port()
            with tempfile.TemporaryFile() as output:
                simulator = subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        "app.staged_simulator",
                        "--station-id",
                        station_id,
                        "--ocpp-identity",
                        identity,
                        "--url",
                        f"ws://127.0.0.1:{gateway_port}/ocpp",
                        "--gateway-url",
                        base,
                        "--control-host",
                        "127.0.0.1",
                        "--control-port",
                        str(control_port),
                        "--diagnosis-seconds",
                        "30",
                        "--profile",
                        "sparse",
                    ],
                    stdout=output,
                    stderr=subprocess.STDOUT,
                )
                deadline: float = time.monotonic() + 45
                run_id: str | None = None
                while time.monotonic() < deadline:
                    log: str = os.pread(output.fileno(), 65536, 0).decode()
                    for line in log.splitlines():
                        if line.startswith("Run ID: "):
                            run_id = line.removeprefix("Run ID: ").strip()
                    if run_id is not None:
                        break
                    assert simulator.poll() is None, log
                    time.sleep(0.1)
                assert run_id is not None, log
                run_ids.append(run_id)
                path: str = f"http://127.0.0.1:{control_port}/runs/{run_id}"
                view: dict[str, Any] = {}
                while time.monotonic() < deadline:
                    response = httpx.get(path)
                    assert response.status_code == 200, response.text
                    view = response.json()
                    if view["stage"] == "initial_ready":
                        break
                    assert view["stage"] == "starting", view
                    assert simulator.poll() is None, os.pread(output.fileno(), 65536, 0).decode()
                    time.sleep(0.1)
                assert view["stage"] == "initial_ready", view
                transaction_id: int = view["transaction_id"]
                finish = httpx.post(f"{path}/finish", json={"request_id": str(uuid4())})
                assert finish.status_code == 202, finish.text
                while time.monotonic() < deadline:
                    view = httpx.get(path).json()
                    if view["stage"] == "finished":
                        break
                    assert view["stage"] == "finishing", view
                    time.sleep(0.1)
                assert view["stage"] == "finished", view
                response = httpx.get(f"{base}/sessions/{transaction_id}")
                assert response.status_code == 200, response.text
                session: dict[str, Any] = response.json()
                assert session["state"] == "completed"
                assert session["station_id"] == station_id and session["connector_id"] == 1
                assert [reading["energy_wh"] for reading in session["readings"]] == [10000]
                sessions.append(session)
                assert simulator.wait(timeout=20) == 0, os.pread(output.fileno(), 65536, 0).decode()
                with pytest.raises(httpx.ConnectError):
                    httpx.get(path)
        assert run_ids[0] != run_ids[1]
        assert sessions[0]["transaction_id"] != sessions[1]["transaction_id"]
        assert (
            sessions[0]["readings"][0]["observed_at"] != sessions[1]["readings"][0]["observed_at"]
        )
        first = httpx.get(f"{base}/sessions/{sessions[0]['transaction_id']}")
        assert first.status_code == 200 and first.json() == sessions[0]
    finally:
        if simulator is not None and simulator.poll() is None:
            simulator.kill()
            simulator.wait(timeout=10)
        if gateway is not None:
            stop_server(gateway)
        stop_server(service)


def test_missing_session_evidence_does_not_become_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed gateway query cannot establish that the session is queryable."""

    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    control.bind_session(station_id=control.station_id, connector_id=1, transaction_id=42)
    monkeypatch.setattr(staged_simulator, "EVIDENCE_TIMEOUT_SECONDS", 0.05)

    def unavailable(request: httpx.Request) -> httpx.Response:
        """Reject the session query at the gateway boundary."""
        return httpx.Response(status_code=503, request=request)

    async def check() -> bool:
        """Attempt to retrieve the evidence from an unavailable gateway."""
        async with httpx.AsyncClient(
            base_url="http://gateway", transport=httpx.MockTransport(unavailable)
        ) as client:
            return await staged_simulator.wait_for_session(
                client, control, 42, [(datetime.now(UTC), 10000)]
            )

    assert asyncio.run(check()) is False
    assert control.view().stage == Stage.STARTING
