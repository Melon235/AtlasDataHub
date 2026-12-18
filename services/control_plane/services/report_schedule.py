"""Publication fence, bounded keyset fan-out and coalescing calendar dispatch."""

from datetime import datetime

from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.reports import Edition, Report
from services.control_plane.schemas.subscriptions import (
    Alarm,
    Delivery,
    Fanout,
    ReportSeries,
    Subscription,
)
from services.control_plane.services.calendar_slots import slots
from services.control_plane.services.jobs import enqueue
from services.control_plane.services.transactions import Factory, atomic

PAGE_SIZE = 32


def series_key(report: Report) -> str:
    month = report.month
    return "/".join((report.tenant, month.domain_id, month.region, month.metric_code))


def _audience(series: str) -> dict[str, str]:
    return {"series": series, "state": "ACTIVE", "frequency": "PUBLISHED"}


def published(tx: Tx, report: Report, edition: Edition) -> None:
    """Called inside all three publication transactions, including historical corrections."""
    if edition.report_id != report.record_id or report.current_id != edition.record_id:
        raise PersistenceError("Invalid series update")
    key = series_key(report)
    feed = tx.records.find(ReportSeries, key)
    if not feed:
        tx.records.add(
            ReportSeries(
                record_id=key, latest_report=report.record_id, latest_period=report.month.period
            )
        )
        return
    if report.month.period >= feed.latest_period:
        next_feed = feed.advance(latest_report=report.record_id, latest_period=report.month.period)
    else:
        next_feed = feed.advance()
    tx.records.save(next_feed)
    if tx.records.page(Subscription, _audience(key), limit=1):
        tx.records.add(
            Fanout(
                record_id=edition.record_id,
                series=key,
                sequence=next_feed.version,
                ready_at=tx.records.now(),
            )
        )


def reset_alarm(tx: Tx, sub: Subscription) -> None:
    alarm = tx.records.find(Alarm, sub.record_id)
    running = sub.state == "ACTIVE" and sub.frequency != "PUBLISHED"
    due = slots(sub.schedule, sub.changed_at)[1] if running else sub.changed_at
    if alarm:
        tx.records.save(
            alarm.advance(state="WAITING" if running else "STOPPED", ready_at=due, last_job="")
        )
    else:
        tx.records.add(
            Alarm(record_id=sub.record_id, state="WAITING" if running else "STOPPED", ready_at=due)
        )


def _queue(tx: Tx, sub: Subscription, edition: Edition, at: datetime, slot: str) -> str:
    job = enqueue(
        tx,
        "REPORT_DELIVERY",
        sub.tenant,
        sub.owner,
        sub.domain_id,
        sub.record_id,
        sub.version,
        nonce=slot,
    )
    tx.records.add(
        Delivery(
            record_id=job.record_id,
            subscription_id=sub.record_id,
            authority_version=sub.authority_version,
            edition_id=edition.record_id,
            slot=slot,
            scheduled_at=at,
        )
    )
    return job.record_id


class SubscriptionScheduler:
    def __init__(self, factory: Factory) -> None:
        self.factory = factory

    def fan_out(self) -> bool:
        def dispatch(tx: Tx) -> bool:
            page = tx.records.take_due(Fanout)
            if not page:
                return False
            edition = tx.records.get(Edition, page.record_id)
            rows = tx.records.page(
                Subscription, _audience(page.series), after=page.cursor, limit=PAGE_SIZE + 1
            )
            total = page.queued
            batch = rows[:PAGE_SIZE]
            for sub in batch:
                if sub.start_after < page.sequence:
                    _queue(tx, sub, edition, edition.published_at, "edition/" + edition.record_id)
                    total += 1
            more = len(rows) > PAGE_SIZE
            tx.records.save(
                page.advance(
                    state="WAITING" if more else "DONE",
                    cursor=batch[-1].record_id if batch else page.cursor,
                    queued=total,
                    ready_at=tx.records.now(),
                )
            )
            return True

        return atomic(self.factory, dispatch)

    def schedule_one(self) -> bool:
        def dispatch(tx: Tx) -> bool:
            alarm = tx.records.take_due(Alarm)
            if not alarm:
                return False
            sub = tx.records.get(Subscription, alarm.record_id)
            if sub.state != "ACTIVE" or sub.frequency == "PUBLISHED":
                raise PersistenceError("Unexpected active calendar")
            feed = tx.records.get(ReportSeries, sub.series)
            report = tx.records.get(Report, feed.latest_report)
            edition = tx.records.get(Edition, report.current_id)
            previous, following = slots(sub.schedule, tx.records.now())
            if previous < alarm.ready_at or series_key(report) != sub.series:
                raise PersistenceError("Invalid calendar or report reference")
            job = _queue(tx, sub, edition, previous, "calendar/" + previous.isoformat())
            tx.records.save(alarm.advance(ready_at=following, last_job=job))
            return True

        return atomic(self.factory, dispatch)

    def tick(self) -> bool:
        # Give each queue a turn even during a publication burst.
        dispatched = self.fan_out()
        return self.schedule_one() or dispatched
