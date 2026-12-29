"""Verify staged scenario details stay out of operational responses."""

import asyncio
import os
import subprocess
import sys
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest

from app.simulator_control import RunControl, Stage
from app.staged_simulator import run_profile
from common.broker import QUEUE, connect_broker, declare_queue
from migrations.runner import migrate
from tests.test_end_to_end import free_port, start_server, stop_server


def test_staged_evidence_exposes_operational_facts(
    isolated_database: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Query real station, session and projected activity while a staged run progresses."""
    migrate(service="activity")
    broker: Any = connect_broker()
    try:
        channel: Any = broker.channel()
        declare_queue(channel=channel)
        channel.queue_purge(queue=QUEUE)
    finally:
        broker.close()
    gateway_port, session_port, activity_port = free_port(), free_port(), free_port()
    base: str = f"http://127.0.0.1:{gateway_port}"
    identity: str = f"evidence-{uuid4().hex}"
    monkeypatch.setenv("ACTIVITY_SERVICE_URL", f"http://127.0.0.1:{activity_port}")
    session_service = start_server(port=session_port, module="session_service.main:app")
    activity_service: subprocess.Popen[bytes] | None = None
    gateway: subprocess.Popen[bytes] | None = None
    processes: list[subprocess.Popen[bytes]] = []
    try:
        activity_service = start_server(port=activity_port, module="activity_service.main:app")
        gateway = start_server(port=gateway_port, session_url=f"http://127.0.0.1:{session_port}")
        for module in (
            "session_service.publisher",
            "app.stations.publisher",
            "activity_service.consumer",
        ):
            processes.append(
                subprocess.Popen(
                    [sys.executable, "-m", module],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    env=os.environ.copy(),
                )
            )
        registration = httpx.post(
            f"{base}/stations", json={"ocpp_identity": identity, "connectors": [1]}
        )
        assert registration.status_code == 201, registration.text
        station_id = UUID(registration.json()["id"])
        control = RunControl(run_id=uuid4(), station_id=station_id, connector_id=1)

        async def exercise() -> None:
            """Inspect operational responses at the initial, recovery and completed stages."""
            async with httpx.AsyncClient(base_url=base, timeout=2) as client:
                task = asyncio.create_task(
                    run_profile(
                        control,
                        client,
                        f"ws://127.0.0.1:{gateway_port}/ocpp",
                        identity,
                        "DEMO",
                        60,
                    )
                )

                async def wait_for_activity(url: str, expected: set[str]) -> list[dict[str, Any]]:
                    """Wait for source events to arrive in the asynchronous projection."""
                    async with asyncio.timeout(25):
                        while True:
                            assert all(process.poll() is None for process in processes)
                            response = await client.get(url)
                            assert response.status_code == 200, response.text
                            entries: list[dict[str, Any]] = response.json()
                            if expected <= {entry["event_type"] for entry in entries}:
                                return entries
                            await asyncio.sleep(0.1)

                def check_activity(entries: list[dict[str, Any]]) -> None:
                    """Check the event fields and values visible to an operational reader."""
                    for entry in entries:
                        assert set(entry) == {
                            "event_id",
                            "event_type",
                            "source",
                            "session_id",
                            "transaction_id",
                            "station_id",
                            "connector_id",
                            "occurred_at",
                            "recorded_at",
                            "energy_wh",
                            "authorization_status",
                            "status",
                            "error_code",
                            "device_timestamp",
                        }
                        assert entry["station_id"] == str(station_id)
                        assert entry["event_type"] in {
                            "station.connected",
                            "station.disconnected",
                            "connector.status_reported",
                            "session.started",
                            "session.completed",
                        }
                        assert entry["source"] in {"station-gateway", "session-service"}
                        assert entry["authorization_status"] in {None, "accepted"}
                        assert entry["status"] in {None, "Available"}
                        assert entry["error_code"] in {None, "NoError"}

                async def check_both_activity_endpoints(
                    expected: set[str],
                ) -> list[list[dict[str, Any]]]:
                    """Inspect the gateway and activity service responses independently."""
                    path: str = f"/stations/{station_id}/activity"
                    urls: tuple[str, str] = (path, f"http://127.0.0.1:{activity_port}{path}")
                    views: list[list[dict[str, Any]]] = []
                    for url in urls:
                        entries = await wait_for_activity(url, expected)
                        check_activity(entries)
                        views.append(entries)
                    return views

                try:
                    async with asyncio.timeout(25):
                        while control.view().stage != Stage.INITIAL_READY:
                            if task.done():
                                await task
                                raise AssertionError(f"run ended early: {control.view()}")
                            await asyncio.sleep(0.05)
                    transaction_id = control.view().transaction_id
                    assert transaction_id is not None
                    station = await client.get(f"/stations/{station_id}")
                    assert station.status_code == 200, station.text
                    station_view: dict[str, Any] = station.json()
                    assert set(station_view) == {
                        "id",
                        "ocpp_identity",
                        "boot_at",
                        "connection_state",
                        "connection_observed_at",
                        "connectors",
                    }
                    assert station_view["ocpp_identity"] == identity
                    assert station_view["connection_state"] == "connected"
                    assert len(station_view["connectors"]) == 1
                    assert set(station_view["connectors"][0]) == {
                        "connector_id",
                        "status",
                        "error_code",
                        "device_timestamp",
                        "received_at",
                    }
                    assert station_view["connectors"][0]["status"] == "Available"
                    session = await client.get(f"/sessions/{transaction_id}")
                    assert session.status_code == 200, session.text
                    session_view: dict[str, Any] = session.json()
                    assert set(session_view) == {
                        "id",
                        "transaction_id",
                        "station_id",
                        "connector_id",
                        "state",
                        "authorization_status",
                        "started_at",
                        "meter_start_wh",
                        "stopped_at",
                        "meter_stop_wh",
                        "energy_wh",
                        "readings",
                    }
                    assert session_view["state"] == "active"
                    assert session_view["authorization_status"] == "accepted"
                    assert [reading["energy_wh"] for reading in session_view["readings"]] == [
                        10000,
                        10006,
                        10007,
                    ]
                    assert all(
                        set(reading) == {"observed_at", "received_at", "energy_wh"}
                        for reading in session_view["readings"]
                    )
                    await check_both_activity_endpoints(
                        {"station.connected", "connector.status_reported", "session.started"}
                    )
                    control.request_advance(request_id=uuid4())
                    async with asyncio.timeout(25):
                        while control.view().stage != Stage.RECOVERY_READY:
                            if task.done():
                                await task
                                raise AssertionError(f"run ended early: {control.view()}")
                            await asyncio.sleep(0.05)
                    recovered_station = await client.get(f"/stations/{station_id}")
                    assert recovered_station.status_code == 200, recovered_station.text
                    assert recovered_station.json() == station_view
                    recovered = await client.get(f"/sessions/{transaction_id}")
                    assert recovered.status_code == 200, recovered.text
                    recovered_view: dict[str, Any] = recovered.json()
                    assert set(recovered_view) == set(session_view)
                    assert recovered_view["state"] == "active"
                    assert recovered_view["authorization_status"] == "accepted"
                    assert [reading["energy_wh"] for reading in recovered_view["readings"]] == [
                        10000,
                        10006,
                        10007,
                        10007,
                        10019,
                    ]
                    assert all(
                        set(reading) == {"observed_at", "received_at", "energy_wh"}
                        for reading in recovered_view["readings"]
                    )
                    await check_both_activity_endpoints(
                        {"station.connected", "connector.status_reported", "session.started"}
                    )
                    control.request_finish(request_id=uuid4())
                    await asyncio.wait_for(task, timeout=20)
                    assert control.view().stage == Stage.FINISHED
                    completed = await client.get(f"/sessions/{transaction_id}")
                    assert completed.status_code == 200, completed.text
                    completed_view: dict[str, Any] = completed.json()
                    assert set(completed_view) == set(session_view)
                    assert completed_view["state"] == "completed"
                    assert completed_view["readings"] == recovered_view["readings"]
                    for entries in await check_both_activity_endpoints(
                        {"session.started", "session.completed"}
                    ):
                        assert {
                            entry["event_type"]
                            for entry in entries
                            if entry["transaction_id"] == transaction_id
                        } == {"session.started", "session.completed"}
                finally:
                    if not task.done():
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)

        asyncio.run(exercise())
    finally:
        for process in processes:
            process.terminate()
        for process in processes:
            process.wait(timeout=10)
        if gateway is not None:
            stop_server(gateway)
        if activity_service is not None:
            stop_server(activity_service)
        stop_server(session_service)
