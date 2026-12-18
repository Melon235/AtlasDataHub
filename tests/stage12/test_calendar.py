from datetime import UTC, datetime
from typing import Any

import pytest
from pydantic import ValidationError

from services.control_plane.schemas.subscriptions import Schedule
from services.control_plane.services.calendar_slots import slots


@pytest.mark.parametrize(
    "payload",
    [
        {"frequency": "DAILY"},
        {"frequency": "DAILY", "minute_of_day": True},
        {"frequency": "DAILY", "minute_of_day": 1440},
        {"frequency": "DAILY", "minute_of_day": 0, "day": 1},
        {"frequency": "PUBLISHED", "minute_of_day": 0},
        {"frequency": "PUBLISHED", "recipient": "other"},
        {"frequency": "WEEKLY", "minute_of_day": 5, "day": 8},
        {"frequency": "MONTHLY", "minute_of_day": 60, "day": 32},
        {"frequency": "MONTHLY", "minute_of_day": 60, "day": 1, "timezone": "unknown"},
    ],
)
def test_calendar_requires_consistent_input(payload: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        Schedule.model_validate(payload)


def test_month_end_clamps_leap_day_without_drift_and_uses_exact_boundaries() -> None:
    schedule = Schedule(frequency="MONTHLY", day=31, minute_of_day=480)
    leap = datetime(2028, 2, 29, tzinfo=UTC)
    previous, following = slots(schedule, leap)
    assert previous == leap
    assert following == datetime(2028, 3, 31, tzinfo=UTC)
    assert slots(schedule, datetime(2027, 3, 1, tzinfo=UTC))[0] == datetime(2027, 2, 28, tzinfo=UTC)


def test_first_fold_and_gap_shift_produce_one_slot_per_local_day() -> None:
    schedule = Schedule(frequency="DAILY", minute_of_day=90, timezone="America/New_York")
    # At the second 01:30 the first occurrence has already satisfied the slot.
    previous, following = slots(schedule, datetime(2026, 11, 1, 6, 30, tzinfo=UTC))
    assert previous == datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
    assert following == datetime(2026, 11, 2, 6, 30, tzinfo=UTC)
    gap = schedule.model_copy(update={"minute_of_day": 150})
    previous, following = slots(gap, datetime(2026, 3, 8, 7, 30, tzinfo=UTC))
    assert previous == datetime(2026, 3, 8, 7, 30, tzinfo=UTC)
    assert following == datetime(2026, 3, 9, 6, 30, tzinfo=UTC)


def test_iso_weekday_year_boundary_and_invalid_clock() -> None:
    schedule = Schedule(frequency="WEEKLY", day=1, minute_of_day=0)
    assert slots(schedule, datetime(2027, 1, 1, tzinfo=UTC)) == (
        datetime(2026, 12, 27, 16, tzinfo=UTC),
        datetime(2027, 1, 3, 16, tzinfo=UTC),
    )
    with pytest.raises(ValueError):
        slots(schedule, datetime(2027, 1, 1))
    with pytest.raises(ValueError):
        slots(Schedule(frequency="PUBLISHED"), datetime.now(UTC))
