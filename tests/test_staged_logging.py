"""Verify safe diagnostics for unexpected staged simulator failures."""

import asyncio
import io
import json
import logging
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi.testclient import TestClient

from app import staged_simulator
from app.simulator_control import RunControl, Stage, create_control_app
from common.logging import EventFormatter


@pytest.mark.parametrize(
    "stage",
    [
        Stage.STARTING,
        Stage.START_OUTCOME_UNKNOWN,
        Stage.ADVANCE_OUTCOME_UNKNOWN,
        Stage.OUTCOME_UNKNOWN,
    ],
)
def test_unexpected_failure_logs_safe_traceback_and_preserves_outcome(
    monkeypatch: pytest.MonkeyPatch, stage: Stage
) -> None:
    """Log the failure location without exposing its message or changing unknown outcomes."""
    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    secret: str = "credential-and-raw-payload"

    async def fail_station_check(
        client: httpx.AsyncClient, station_id: UUID, ocpp_identity: str, connector: int
    ) -> None:
        """Inject an unexpected error after setting the stage under test."""
        if stage == Stage.START_OUTCOME_UNKNOWN:
            control.transition(expected=Stage.STARTING, target=stage)
        elif stage in {Stage.ADVANCE_OUTCOME_UNKNOWN, Stage.OUTCOME_UNKNOWN}:
            control.bind_session(station_id=station_id, connector_id=connector, transaction_id=42)
            control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)
            if stage == Stage.ADVANCE_OUTCOME_UNKNOWN:
                control.request_advance(request_id=uuid4())
                control.transition(expected=Stage.ADVANCING, target=stage)
            else:
                control.request_finish(request_id=uuid4())
                control.transition(expected=Stage.FINISHING, target=stage)
        raise RuntimeError(secret)

    monkeypatch.setattr(staged_simulator, "station_matches", fail_station_check)
    output: io.StringIO = io.StringIO()
    handler: logging.StreamHandler[io.StringIO] = logging.StreamHandler(stream=output)
    handler.setFormatter(EventFormatter())
    logger: logging.Logger = staged_simulator.logger
    original_level: int = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.ERROR)

    async def exercise() -> None:
        """Execute the staged run with the injected exception."""
        async with httpx.AsyncClient(base_url="http://gateway") as client:
            await staged_simulator.run_profile(control, client, "ws://gateway", "demo", "DEMO", 1)

    try:
        if stage == Stage.STARTING:
            asyncio.run(exercise())
        else:
            with pytest.raises(RuntimeError, match=secret):
                asyncio.run(exercise())
    finally:
        logger.removeHandler(handler)
        logger.setLevel(original_level)

    records: list[dict[str, Any]] = [json.loads(line) for line in output.getvalue().splitlines()]
    assert len(records) == 1
    event = records[0]
    assert event["event"] == "simulator.unexpected_error"
    assert event["run_id"] == str(control.run_id)
    assert event["station_id"] == str(control.station_id)
    assert event["connector_id"] == control.connector_id
    assert event["stage"] == stage.value
    assert event["exception_type"] == "RuntimeError"
    assert "run_profile" in event["traceback"] and "fail_station_check" in event["traceback"]
    assert secret not in output.getvalue()
    with TestClient(create_control_app(control=control, finish_after_failure=False)) as client:
        response = client.get(f"/runs/{control.run_id}")
        assert response.status_code == 200
        assert response.json()["stage"] == ("failed" if stage == Stage.STARTING else stage.value)
        assert response.json()["failure_detail"] == (
            "simulation failed" if stage == Stage.STARTING else None
        )
        assert secret not in response.text
