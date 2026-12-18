"""Trusted session fixtures and bounded worker draining for reporting tests."""

from datetime import timedelta

from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.subscriptions import Alarm, Schedule
from services.control_plane.services.jobs import JobService
from services.control_plane.services.report_schedule import SubscriptionScheduler
from services.control_plane.services.transactions import Factory
from tests.unit.test_dual_mcp_clients import MINTER

INSTANT = Schedule(frequency="PUBLISHED")
DAILY = Schedule(frequency="DAILY", minute_of_day=480)


def issue(factory: Factory, p: Principal) -> str:
    return "Bearer " + SharedSessions(factory, lambda: MINTER).issue(p).access_token


def overdue(factory: Factory, ref: str) -> None:
    with factory() as tx:
        row = tx.records.get(Alarm, ref)
        tx.records.save(row.advance(ready_at=tx.records.now() - timedelta(days=5)))
        tx.commit()


def drain(factory: Factory) -> None:
    scheduler = SubscriptionScheduler(factory)
    jobs = JobService(factory)
    for _ in range(256):
        scheduled = scheduler.tick()
        if not jobs.tick() and not scheduled:
            return
    raise AssertionError("Unbounded worker loop")
