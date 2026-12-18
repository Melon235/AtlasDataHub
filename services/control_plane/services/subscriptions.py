"""Self-service subscriptions and access to specific, immutable report deliveries."""

from collections.abc import Callable
from typing import TypeVar

from services.control_plane.repositories.errors import (
    EntityConflictError,
    EntityNotFoundError,
    MissingDomainEpochError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.jobs import Job, Notice
from services.control_plane.schemas.reports import Edition, Report
from services.control_plane.schemas.subscriptions import (
    Alarm,
    ChangeSubscription,
    DeliveredReport,
    Delivery,
    ReportSeries,
    Schedule,
    Subscription,
    SubscriptionView,
)
from services.control_plane.schemas.workflow import CommandResult
from services.control_plane.services.capacity import Capacity
from services.control_plane.services.commands import command, tenant
from services.control_plane.services.delegation import delegate, resolve
from services.control_plane.services.errors import (
    AuthorizationDeniedError,
    ReportBlocked,
    ScopeValidationError,
)
from services.control_plane.services.jobs import JobRejected, _notify
from services.control_plane.services.report_admission import ReportAdmission, enter
from services.control_plane.services.report_schedule import reset_alarm, series_key
from services.control_plane.services.report_sources import (
    StaleReport,
    fence_scope,
    guarded,
    report_scope,
)
from services.control_plane.services.transactions import Factory, account_key, audit, identity

T = TypeVar("T")


def _owner(p: Principal, sub: Subscription) -> None:
    if sub.tenant != tenant(p) or sub.owner != account_key(p):
        raise AuthorizationDeniedError


def _target(
    tx: Tx, p: Principal, sub: Subscription, item: Delivery, *, sending: bool
) -> tuple[Report, Edition]:
    _owner(p, sub)
    if item.subscription_id != sub.record_id or item.authority_version != sub.authority_version:
        raise AuthorizationDeniedError
    base = tx.records.get(Edition, item.edition_id)
    report = tx.records.shared(Report, base.report_id)
    if series_key(report) != sub.series or report.domain_id != sub.domain_id:
        raise AuthorizationDeniedError
    if sending and report.current_id != item.edition_id:
        raise StaleReport
    _, edition, live = report_scope(tx, p, report.record_id, item.edition_id)
    fence_scope(tx, report, live)
    return report, edition


def deliver(tx: Tx, job: Job) -> str:
    try:
        sub = tx.records.shared(Subscription, job.subject)
        if (
            sub.version != job.subject_version
            or sub.state != "ACTIVE"
            or sub.owner != job.owner
            or sub.tenant != job.tenant
            or sub.domain_id != job.domain_id
        ):
            raise JobRejected("STALE_INPUT")
        item = tx.records.get(Delivery, job.record_id)
        enter(tx, identity("report-delivery", item.edition_id))
        if (
            sub.frequency != "PUBLISHED"
            and tx.records.shared(Alarm, sub.record_id).last_job != job.record_id
        ):
            raise JobRejected("STALE_INPUT")
        caller = resolve(tx, sub.owner, sub.tenant, sub.authority_version)
        _target(tx, caller, sub, item, sending=True)
        audit(
            tx,
            caller,
            "report_delivered",
            (job.domain_id,),
            trace=identity("delivered", job.record_id),
        )
        return _notify(tx, job)
    except ReportBlocked:
        raise
    except (
        AuthorizationDeniedError,
        ScopeValidationError,
        EntityNotFoundError,
        MissingDomainEpochError,
    ):
        raise JobRejected("PERMISSION_CHANGED") from None
    except StaleReport:
        raise JobRejected("STALE_INPUT") from None


def suspend(tx: Tx, job: Job) -> None:
    sub = tx.records.find(Subscription, job.subject)
    if (
        sub
        and sub.version == job.subject_version
        and sub.state == "ACTIVE"
        and sub.owner == job.owner
        and sub.tenant == job.tenant
    ):
        paused = sub.advance(state="SUSPENDED", changed_at=tx.records.now())
        tx.records.save(paused)
        reset_alarm(tx, paused)


def _view(tx: Tx, sub: Subscription, authority: int) -> SubscriptionView:
    alarm = tx.records.get(Alarm, sub.record_id)
    invalid = sub.authority_version != authority and sub.state == "ACTIVE"
    return SubscriptionView(
        record_id=sub.record_id,
        version=sub.version,
        anchor=sub.anchor,
        state="SUSPENDED" if invalid else sub.state,
        schedule=sub.schedule,
        next_at=alarm.ready_at if alarm.state == "WAITING" and not invalid else None,
        changed_at=sub.changed_at,
    )


class SubscriptionService:
    def __init__(self, factory: Factory) -> None:
        self.factory = factory
        self.capacity = Capacity(4)
        self.registration = ReportAdmission(factory)

    def _run(self, operation: Callable[[Tx], T]) -> T:
        with self.capacity.admit():
            return guarded(self.factory, operation)

    def create(self, p: Principal, ref: str, key: str, schedule: Schedule) -> CommandResult:
        def write(tx: Tx) -> CommandResult:
            revision = delegate(tx, p)
            report, _, live = report_scope(tx, p, ref)
            feed = tx.records.shared(ReportSeries, series_key(report))
            owner = account_key(p)

            def apply(_: str) -> Subscription:
                record_id = identity("subscription", owner, feed.record_id)
                old = tx.records.find(Subscription, record_id)
                if old:
                    _owner(p, old)
                    if old.state != "CANCELLED":
                        raise EntityConflictError
                    sub = old.advance(
                        anchor=ref,
                        state="ACTIVE",
                        authority_version=revision,
                        start_after=feed.version,
                        schedule=schedule,
                        frequency=schedule.frequency,
                        changed_at=tx.records.now(),
                    )
                    tx.records.save(sub)
                else:
                    sub = Subscription(
                        record_id=record_id,
                        tenant=tenant(p),
                        owner=owner,
                        domain_id=report.domain_id,
                        anchor=ref,
                        series=feed.record_id,
                        start_after=feed.version,
                        authority_version=revision,
                        schedule=schedule,
                        frequency=schedule.frequency,
                        changed_at=tx.records.now(),
                    )
                    tx.records.add(sub)
                reset_alarm(tx, sub)
                return sub

            result = command(
                tx,
                p,
                "subscribe_report",
                key,
                (ref, schedule.model_dump()),
                (report.domain_id,),
                apply,
            )
            fence_scope(tx, report, live)
            return result

        return self.registration.run(identity("subscribe", tenant(p), ref), write)

    def change(self, p: Principal, ref: str, key: str, body: ChangeSubscription) -> CommandResult:
        def write(tx: Tx) -> CommandResult:
            revision = delegate(tx, p)
            sub = tx.records.get(Subscription, ref)
            _owner(p, sub)
            activate = body.action in ("RESCHEDULE", "RESUME")
            if activate:
                report, _, live = report_scope(tx, p, sub.anchor)
                if series_key(report) != sub.series:
                    raise AuthorizationDeniedError
                fence_scope(tx, report, live)

            def apply(_: str) -> Subscription:
                if sub.version != body.expected_version or sub.state == "CANCELLED":
                    raise EntityConflictError
                if activate:
                    active = sub.state == "ACTIVE" and sub.authority_version == revision
                    if active != (body.action == "RESCHEDULE"):
                        raise EntityConflictError
                    feed = tx.records.shared(ReportSeries, sub.series)
                    schedule = body.schedule or sub.schedule
                    updated = sub.advance(
                        state="ACTIVE",
                        schedule=schedule,
                        frequency=schedule.frequency,
                        authority_version=revision,
                        start_after=feed.version,
                        changed_at=tx.records.now(),
                    )
                else:
                    if body.action == "PAUSE" and sub.state != "ACTIVE":
                        raise EntityConflictError
                    updated = sub.advance(
                        state="PAUSED" if body.action == "PAUSE" else "CANCELLED",
                        changed_at=tx.records.now(),
                    )
                tx.records.save(updated)
                reset_alarm(tx, updated)
                return updated

            return command(
                tx, p, "change_subscription", key, (ref, body.model_dump()), (sub.domain_id,), apply
            )

        return self._run(write)

    def mine(self, p: Principal, domain: str, after: str = "") -> tuple[SubscriptionView, ...]:
        def read(tx: Tx) -> tuple[SubscriptionView, ...]:
            revision = delegate(tx, p)
            if domain not in p.authorized_domains or not tx.domains.get_by_id(domain).is_active:
                raise AuthorizationDeniedError
            tx.domains.get_domain_epochs((domain,))
            rows = tx.records.page(
                Subscription,
                {"tenant": tenant(p), "owner": account_key(p), "domain_id": domain},
                after=after,
            )
            return tuple(_view(tx, row, revision) for row in rows)

        return self._run(read)

    def _open(self, tx: Tx, p: Principal, ref: str) -> DeliveredReport:
        notice = tx.records.get(Notice, ref)
        if (
            notice.kind != "REPORT_DELIVERY"
            or notice.owner != account_key(p)
            or notice.tenant != tenant(p)
        ):
            raise AuthorizationDeniedError
        sub = tx.records.shared(Subscription, notice.subject)
        if notice.domain_id != sub.domain_id or delegate(tx, p) != sub.authority_version:
            raise AuthorizationDeniedError
        item = tx.records.get(Delivery, ref)
        report, edition = _target(tx, p, sub, item, sending=False)
        return DeliveredReport(
            record_id=ref,
            subscription_id=sub.record_id,
            scheduled_at=item.scheduled_at,
            delivered_at=notice.created_at,
            acknowledged=item.acknowledged,
            month=report.month,
            edition=edition,
            is_current=edition.record_id == report.current_id,
        )

    def open_delivery(self, p: Principal, ref: str) -> DeliveredReport:
        def read(tx: Tx) -> DeliveredReport:
            result = self._open(tx, p, ref)
            audit(tx, p, "report_delivery_open", (result.month.domain_id,))
            return result

        return self._run(read)

    def acknowledge(self, p: Principal, ref: str, key: str) -> CommandResult:
        def write(tx: Tx) -> CommandResult:
            result = self._open(tx, p, ref)

            def apply(_: str) -> Delivery:
                item = tx.records.get(Delivery, ref)
                if not item.acknowledged:
                    item = item.advance(acknowledged=True)
                    tx.records.save(item)
                return item

            return command(tx, p, "ack_delivery", key, ref, (result.month.domain_id,), apply)

        return self._run(write)
