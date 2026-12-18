"""Resolve a local reporting schedule around a database timestamp in bounded time."""

from calendar import monthrange
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from services.control_plane.schemas.subscriptions import Schedule


def _matches(schedule: Schedule, value: date) -> bool:
    if schedule.frequency == "DAILY":
        return True
    if schedule.frequency == "WEEKLY":
        return value.isoweekday() == schedule.day
    if schedule.frequency == "MONTHLY" and schedule.day is not None:
        return value.day == min(schedule.day, monthrange(value.year, value.month)[1])
    raise ValueError("No calendar slot for an event subscription")


def slots(schedule: Schedule, now: datetime) -> tuple[datetime, datetime]:
    """Return the last and next UTC slots. Use the first fold and advance through DST gaps."""
    if now.tzinfo is None or schedule.minute_of_day is None:
        raise ValueError("An aware clock and a calendar schedule are required")
    zone = ZoneInfo(schedule.timezone)
    current = now.astimezone(UTC)
    today = current.astimezone(zone).date()
    local_time = time(*divmod(schedule.minute_of_day, 60))

    def seek(step: int) -> datetime:
        for distance in range(32):
            day = today + timedelta(days=distance * step)
            if _matches(schedule, day):
                instant = datetime.combine(day, local_time, zone).astimezone(UTC)
                if (instant > current) == (step == 1):
                    return instant
        raise ValueError("Schedule outside supported interval")

    return seek(-1), seek(1)
