"""Verify recovery comparisons and uncertain reading outcomes."""

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest
from ocpp.v16 import ChargePoint

from app import staged_simulator
from app.simulator_control import RunControl, Stage


@pytest.mark.parametrize(
    ("offsets", "values", "expected"),
    [
        ((0, 4, 8, 20, 24), (10000, 10008, 10009, 10009, 10015), True),
        ((0, 4, 8, 20, 24), (10000, 10008, 10009, 10009, 10014), False),
        ((0, 0, 8, 20, 24), (10000, 10008, 10009, 10009, 10015), False),
        ((0, 4, 8, 20, 20), (10000, 10008, 10009, 10009, 10015), False),
        ((0, 4, 8, 20, 24), (10000, 10000, 10001, 10001, 10007), False),
        ((0, 4, 8, 20, 24), (10000, 10008, 10009, 10009, 10008), False),
    ],
)
def test_recovery_uses_actual_intervals(
    offsets: tuple[int, ...], values: tuple[int, ...], expected: bool
) -> None:
    """Require valid intervals and the documented threshold, independent of wait time."""
    start = datetime(2026, 1, 1, tzinfo=UTC)
    readings = [
        (start + timedelta(seconds=offset), value)
        for offset, value in zip(offsets, values, strict=True)
    ]
    assert staged_simulator.recovery_is_sufficient(readings) is expected


def test_unconfirmed_recovery_reading_is_not_repeated(monkeypatch: pytest.MonkeyPatch) -> None:
    """Do not send another reading when the first outcome cannot be verified."""
    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    control.bind_session(control.station_id, 1, 42)
    control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)
    request_id = uuid4()
    control.request_advance(request_id=request_id)
    send = AsyncMock(side_effect=TimeoutError())
    query = AsyncMock(return_value=False)
    monkeypatch.setattr(staged_simulator, "send_reading", send)
    monkeypatch.setattr(staged_simulator, "wait_for_session", query)

    async def exercise() -> bool:
        """Attempt advancement with an unavailable evidence query."""
        reader = asyncio.create_task(asyncio.sleep(30))
        try:
            async with httpx.AsyncClient(base_url="http://gateway") as client:
                return await staged_simulator.advance_to_recovery(
                    Mock(spec=ChargePoint), reader, client, control, 42, []
                )
        finally:
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)

    assert asyncio.run(exercise()) is False
    assert control.view().stage == Stage.ADVANCE_OUTCOME_UNKNOWN
    assert control.request_advance(request_id).stage == Stage.ADVANCE_OUTCOME_UNKNOWN
    send.assert_awaited_once()


def test_lost_recovery_response_is_reconciled_before_next_reading(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Continue after the session query confirms the reading with a lost response."""
    control = RunControl(run_id=uuid4(), station_id=uuid4(), connector_id=1)
    control.bind_session(control.station_id, 1, 42)
    control.transition(expected=Stage.STARTING, target=Stage.INITIAL_READY)
    control.request_advance(request_id=uuid4())
    send = AsyncMock(side_effect=[TimeoutError(), None])
    query = AsyncMock(return_value=True)
    monkeypatch.setattr(staged_simulator, "send_reading", send)
    monkeypatch.setattr(staged_simulator, "wait_for_session", query)
    monkeypatch.setattr(staged_simulator, "SLOWDOWN_INTERVAL_SECONDS", 0.01)
    now = datetime.now(UTC)
    readings = [
        (now - timedelta(seconds=6), 10000),
        (now - timedelta(seconds=3), 10006),
        (now, 10007),
    ]

    async def exercise() -> bool:
        """Advance after a lost acknowledgement with a successful evidence query."""
        reader = asyncio.create_task(asyncio.sleep(30))
        try:
            async with httpx.AsyncClient(base_url="http://gateway") as client:
                return await staged_simulator.advance_to_recovery(
                    Mock(spec=ChargePoint), reader, client, control, 42, readings
                )
        finally:
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)

    assert asyncio.run(exercise()) is True
    assert control.view().stage == Stage.RECOVERY_READY
    assert send.await_count == 2 and query.await_count == 2
