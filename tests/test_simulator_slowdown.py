"""Verify slowdown profile validation and setup failures."""

import asyncio
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock

import pytest
from ocpp.v16 import ChargePoint

from app import simulator


@pytest.mark.parametrize(
    ("seconds", "values", "expected"),
    [
        ((0, 3, 6), (10_000, 10_006, 10_007), True),
        ((0, 3, 6), (10_000, 10_006, 10_009), True),
        ((0, 3, 6), (10_000, 10_006, 10_010), False),
        ((0, 0, 3), (10_000, 10_006, 10_007), False),
        ((0, 3, 3), (10_000, 10_006, 10_007), False),
        ((0, 3, 6), (10_000, 10_000, 10_001), False),
        ((0, 3, 6), (10_000, 10_006, 10_005), False),
        ((0, 12, 15), (10_000, 10_006, 10_007), False),
    ],
)
def test_slowdown_uses_actual_intervals(
    seconds: tuple[int, int, int], values: tuple[int, int, int], expected: bool
) -> None:
    """Compare rates using elapsed time and reject invalid reading sequences."""
    start: datetime = datetime(2026, 1, 1, tzinfo=UTC)
    readings: list[tuple[datetime, int]] = [
        (start + timedelta(seconds=offset), energy_wh)
        for offset, energy_wh in zip(seconds, values, strict=True)
    ]
    assert simulator.slowdown_is_sufficient(readings=readings) is expected


@pytest.mark.parametrize(
    "arguments",
    [
        ["--slowdown"],
        ["--session", "--slowdown", "--disconnect-after-start"],
        ["--session", "--slowdown", "--reconnect-after-offline"],
        ["--session", "--slowdown", "--investigation-seconds", "0"],
        ["--session", "--slowdown", "--investigation-seconds", "nan"],
        ["--session", "--slowdown", "--investigation-seconds", "inf"],
    ],
)
def test_invalid_slowdown_options_are_rejected(arguments: list[str]) -> None:
    """Reject incompatible modes and invalid windows before connecting."""
    result: subprocess.CompletedProcess[str] = subprocess.run(
        args=[sys.executable, "-m", "app.simulator", *arguments],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 2
    assert "error:" in result.stderr


def test_failed_setup_never_announces_readiness(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A profile that misses its threshold is not presented as ready or stopped."""
    reading: AsyncMock = AsyncMock()
    stop: AsyncMock = AsyncMock()
    monkeypatch.setattr(simulator, "send_reading", reading)
    monkeypatch.setattr(simulator, "send_stop", stop)
    monkeypatch.setattr(simulator, "slowdown_is_sufficient", Mock(return_value=False))
    monkeypatch.setattr(simulator, "SLOWDOWN_INTERVAL_SECONDS", 0)

    async def exercise() -> None:
        """Run the failed setup with a live reader task."""
        reader: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(30))
        try:
            with pytest.raises(RuntimeError, match="slowdown setup failed"):
                await simulator.run_slowdown(
                    charger=Mock(spec=ChargePoint),
                    reader=reader,
                    connector=1,
                    transaction_id=1,
                    investigation_seconds=1,
                )
        finally:
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)

    asyncio.run(main=exercise())
    assert reading.await_count == 3
    stop.assert_not_awaited()
    assert "Investigation ready" not in capsys.readouterr().out


@pytest.mark.parametrize("reader_times_out", [False, True])
def test_connection_loss_does_not_send_a_stop(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], reader_times_out: bool
) -> None:
    """Stop only after the window expires with the connection still running."""
    reading = AsyncMock()
    stop = AsyncMock()
    monkeypatch.setattr(simulator, "send_reading", reading)
    monkeypatch.setattr(simulator, "send_stop", stop)
    monkeypatch.setattr(simulator, "slowdown_is_sufficient", Mock(return_value=True))
    monkeypatch.setattr(simulator, "SLOWDOWN_INTERVAL_SECONDS", 0)

    async def exercise() -> None:
        """End the connection after setup, including a reader timeout error."""
        disconnected: asyncio.Event = asyncio.Event()

        async def send(**kwargs: object) -> None:
            """Schedule the disconnect after the final reading is acknowledged."""
            if reading.await_count == 3:
                asyncio.get_running_loop().call_soon(disconnected.set)

        async def read() -> None:
            """Finish or fail the reader when the connection is lost."""
            await disconnected.wait()
            if reader_times_out:
                raise TimeoutError("reader timed out")

        reading.side_effect = send
        reader: asyncio.Task[None] = asyncio.create_task(read())
        try:
            error: type[Exception] = TimeoutError if reader_times_out else RuntimeError
            with pytest.raises(error):
                await simulator.run_slowdown(
                    charger=Mock(spec=ChargePoint),
                    reader=reader,
                    connector=1,
                    transaction_id=1,
                    investigation_seconds=1,
                )
        finally:
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)

    asyncio.run(main=exercise())
    assert "Investigation ready: transaction 1" in capsys.readouterr().out
    stop.assert_not_awaited()
