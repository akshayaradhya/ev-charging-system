"""Verify the stable profile's rate comparison."""

from datetime import UTC, datetime, timedelta

import pytest

from app.staged_simulator import rates_are_stable


@pytest.mark.parametrize(
    ("offsets", "values", "expected"),
    [
        ((0, 4, 8), (10000, 10008, 10014), True),
        ((0, 4, 8), (10000, 10008, 10018), True),
        ((0, 4, 8), (10000, 10008, 10013), False),
        ((0, 4, 8), (10000, 10008, 10019), False),
        ((0, 4, 12), (10000, 10008, 10016), False),
        ((0, 0, 4), (10000, 10008, 10016), False),
        ((0, 4, 4), (10000, 10008, 10016), False),
        ((0, 4, 8), (10000, 10000, 10008), False),
        ((0, 4, 8), (10000, 10008, 10007), False),
    ],
)
def test_stable_profile_uses_actual_intervals(
    offsets: tuple[int, ...], values: tuple[int, ...], expected: bool
) -> None:
    """Check range boundaries and reject invalid or unsuitable intervals."""
    start = datetime(2026, 1, 1, tzinfo=UTC)
    readings = [
        (start + timedelta(seconds=offset), value)
        for offset, value in zip(offsets, values, strict=True)
    ]
    assert rates_are_stable(readings) is expected


def test_stable_profile_requires_three_readings() -> None:
    """Insufficient readings do not establish comparable intervals."""
    assert not rates_are_stable([(datetime.now(UTC), 10000)])
