"""Transactional task dispatch. Replayable operations remain inside the control database."""

from collections.abc import Callable
from datetime import datetime, timedelta
from enum import Enum
from uuid import uuid4

from services.control_plane.repositories.errors import (
    EntityConflictError,
    EntityNotFoundError,
    MissingDomainEpochError,
    PersistenceError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import (
    AuditTraceRecord,
    ClearanceLevel,
    Principal,
    PrincipalType,
    QualityStatus,
)
from services.control_plane.schemas.jobs import (
    CheckQuality,
    ControlJob,
    Effect,
    Failure,
    Job,
    JobKind,
    JobState,
    JobView,
    Notice,
    Outbox,
    QualityReview,
    WorkerLane,
    assigned_lane,
)
from services.control_plane.schemas.workflow import AccessCase, CommandResult
from services.control_plane.services.commands import command, tenant
from services.control_plane.services.errors import AuthorizationDeniedError, ReportBlocked
from services.control_plane.services.transactions import (
    Factory,
    account_key,
    atomic,
    audit,
    identity,
)


class LeaseLost(EntityConflictError):
    pass


class JobRejected(Exception):
    def __init__(self, code: Failure) -> None:
        self.code = code
        super().__init__(code)


def event_id(
    kind: JobKind, org: str, owner: str, domain: str, subject: str, version: int, nonce: str = ""
) -> str:
    return identity(org, kind, owner, domain, subject, version, nonce)


def enqueue(
    tx: ControlPlaneUnitOfWork,
    kind: JobKind,
    org: str,
    owner: str,
    domain: str,
    subject: str,
    version: int,
    *,
    when: datetime | None = None,
    nonce: str = "",
) -> Job:
    event = event_id(kind, org, owner, domain, subject, version, nonce)
    existing = tx.records.find(Job, event)
    if existing:
        return existing
    now = tx.records.now()
    job = Job(
        record_id=event,
        tenant=org,
        owner=owner,
        domain_id=domain,
        kind=kind,
        subject=subject,
        subject_version=version,
        created_at=now,
        ready_at=when or now,
    )
    tx.records.add(Outbox(record_id=event, ready_at=now, lane=assigned_lane(kind)))
    tx.records.add(job)
    return job


def access_event(tx: ControlPlaneUnitOfWork, row: AccessCase) -> None:
    if row.version == 1:
        enqueue(
            tx,
            "ACCESS_EXPIRE",
            row.tenant,
            row.applicant_key,
            row.domain_id,
            row.record_id,
            1,
            when=row.expires_at,
        )
    else:
        enqueue(
            tx,
            "ACCESS_CHANGED",
            row.tenant,
            row.applicant_key,
            row.domain_id,
            row.record_id,
            row.version,
        )


def _log(tx: ControlPlaneUnitOfWork, job: Job, action: str) -> None:
    actor = Principal(
        principal_id="async-worker",
        subject="async-worker",
        principal_type=PrincipalType.INTERNAL_SERVICE,
        authorized_domains=(job.domain_id,),
        clearance=ClearanceLevel.PUBLIC_INTERNAL,
    )
    audit(
        tx,
        actor,
        action,
        (job.domain_id,),
        job.state,
        trace=identity(job.record_id, job.version, action),
    )


def _scope(tx: ControlPlaneUnitOfWork, p: Principal, domain: str) -> None:
    if domain not in p.authorized_domains or not tx.domains.get_by_id(domain).is_active:
        raise AuthorizationDeniedError
    tx.domains.get_domain_epochs((domain,))


def _quality_scope(tx: ControlPlaneUnitOfWork, p: Principal, asset_id: str) -> str:
    asset = tx.data_assets.get_by_id(asset_id)
    if (
        not asset.is_active
        or not p.clearance.allows(asset.classification)
        or not {"data_steward", "admin"}.intersection(p.roles)
    ):
        raise AuthorizationDeniedError
    _scope(tx, p, asset.domain_id)
    return asset.domain_id


def _authorize(tx: ControlPlaneUnitOfWork, p: Principal, job: Job) -> None:
    if job.tenant != tenant(p) or (job.owner != account_key(p) and "platform-admin" not in p.roles):
        raise AuthorizationDeniedError
    _scope(tx, p, job.domain_id)
    if job.kind == "QUALITY_CHECK" and _quality_scope(tx, p, job.subject) != job.domain_id:
        raise AuthorizationDeniedError


def _view(job: Job) -> JobView:
    return JobView.model_validate(job.model_dump(include=set(JobView.model_fields)))


def _current(tx: ControlPlaneUnitOfWork, lease: Job) -> Job:
    row = tx.records.get(Job, lease.record_id)
    if (
        row.state != "RUNNING"
        or not row.worker
        or row.worker != lease.worker
        or row.fence != lease.fence
        or row.ready_at <= tx.records.now()
    ):
        raise LeaseLost
    return row


def _notify(tx: ControlPlaneUnitOfWork, job: Job) -> str:
    # The job fence and the inbox primary key already guard this insert. A
    # separate read of an absent key creates predicate conflicts across recipients.
    tx.records.add(
        Notice(
            record_id=job.record_id,
            owner=job.owner,
            tenant=job.tenant,
            domain_id=job.domain_id,
            kind=job.kind,
            subject=job.subject,
            subject_version=job.subject_version,
            created_at=tx.records.now(),
        )
    )
    return job.record_id


def _builtin(tx: ControlPlaneUnitOfWork, job: Job) -> str:
    if job.kind == "REPORT_DELIVERY":
        from services.control_plane.services.subscriptions import deliver

        return deliver(tx, job)
    if job.kind == "REPORT_RECOMPUTE":
        from services.control_plane.services.report_work import recompute

        return recompute(tx, job)
    if job.kind == "REPORT_NOTICE":
        from services.control_plane.schemas.reports import Submission, Ticket
        from services.control_plane.services.report_work import subscriber_id

        ticket = tx.records.get(Ticket, job.subject)
        if (
            ticket.version != job.subject_version
            or ticket.domain_id != job.domain_id
            or ticket.tenant != job.tenant
            or not tx.records.find(Submission, subscriber_id(job.subject, job.owner))
        ):
            raise JobRejected("STALE_INPUT")
        return _notify(tx, job)
    if job.kind == "QUALITY_CHECK":
        asset = tx.data_assets.get_by_id(job.subject)
        if not asset.is_active or asset.domain_id != job.domain_id:
            raise JobRejected("STALE_INPUT")
        try:
            snapshot = tx.asset_quality_snapshots.get_latest_for_asset(asset.asset_id)
        except EntityNotFoundError:
            raise JobRejected("NO_QUALITY_SNAPSHOT") from None
        if snapshot.domain_id != job.domain_id:
            raise JobRejected("STALE_INPUT")
        review = tx.records.get(QualityReview, job.record_id)
        threshold = review.request
        if threshold.asset_id != job.subject or review.result != "PENDING":
            raise JobRejected("STALE_INPUT")
        checks = {
            "ROW_COUNT": snapshot.row_count < threshold.minimum_rows,
            "NULL_RATE": snapshot.null_rate > threshold.maximum_null_rate,
            "FRESHNESS": snapshot.freshness_lag_seconds > threshold.maximum_lag_seconds,
            "MASKING": not snapshot.masking_verified,
            "UPSTREAM": snapshot.quality_status != QualityStatus.PASS,
        }
        findings = tuple(code for code, failed in checks.items() if failed)
        tx.records.save(
            review.advance(
                result="FLAGGED" if findings else "PASS",
                findings=findings,
                snapshot_id=snapshot.snapshot_id,
            )
        )
        return snapshot.snapshot_id
    if job.kind in ("ACCESS_CHANGED", "ACCESS_EXPIRE"):
        row = tx.records.get(AccessCase, job.subject)
        if (
            row.tenant != job.tenant
            or row.applicant_key != job.owner
            or row.domain_id != job.domain_id
            or row.version < job.subject_version
        ):
            raise JobRejected("STALE_INPUT")
        if job.kind == "ACCESS_CHANGED":
            return _notify(tx, job)
        if row.state in ("MANAGER", "OWNER", "COMPLIANCE", "ACTIVE"):
            if row.expires_at > tx.records.now():
                raise JobRejected("TRANSIENT")
            expired = row.advance(state="EXPIRED")
            tx.records.save(expired)
            if row.state == "ACTIVE":
                tx.domains.bump_domain_epoch(row.domain_id)
            access_event(tx, expired)
        return row.record_id
    raise JobRejected("INVALID_RESULT")


class Continuation(Enum):
    NEXT_PAGE = "NEXT_PAGE"


EffectWriter = Callable[[ControlPlaneUnitOfWork, Job], str | Continuation]


class JobService:
    def __init__(
        self,
        factory: Factory,
        *,
        lease_seconds: float = 30,
        max_attempts: int = 4,
        export_only: bool = False,
        lane: WorkerLane = "all",
    ) -> None:
        if not 0 < lease_seconds <= 300 or not 1 <= max_attempts <= 10:
            raise ValueError("Invalid job bounds")
        self.factory = factory
        self.lease = timedelta(seconds=lease_seconds)
        self.max_attempts = max_attempts
        if lane not in ("critical", "notifications", "exports", "all") or (
            export_only and lane != "all"
        ):
            raise ValueError("Invalid worker lane")
        self.lane: WorkerLane = "exports" if export_only else lane

    def check_quality(self, p: Principal, key: str, body: CheckQuality) -> CommandResult:
        def write(tx: ControlPlaneUnitOfWork) -> CommandResult:
            domain = _quality_scope(tx, p, body.asset_id)

            def create(ref: str) -> Job:
                job = enqueue(
                    tx,
                    "QUALITY_CHECK",
                    tenant(p),
                    account_key(p),
                    domain,
                    body.asset_id,
                    1,
                    nonce=ref,
                )
                tx.records.add(QualityReview(record_id=job.record_id, request=body))
                return job

            return command(tx, p, "quality_check", key, body.model_dump(), (domain,), create)

        return atomic(self.factory, write)

    def quality_result(self, p: Principal, ref: str) -> QualityReview:
        with self.factory() as tx:
            tx.set_read_only()
            row = tx.records.get(Job, ref)
            _authorize(tx, p, row)
            if row.kind != "QUALITY_CHECK" or row.state != "SUCCEEDED":
                raise EntityConflictError
            return tx.records.get(QualityReview, ref)

    def list_jobs(
        self, p: Principal, domain: str, state: JobState, after: str = ""
    ) -> tuple[JobView, ...]:
        with self.factory() as tx:
            tx.set_read_only()
            _scope(tx, p, domain)
            filters = {"tenant": tenant(p), "domain_id": domain, "state": state}
            if "platform-admin" not in p.roles:
                filters["owner"] = account_key(p)
            rows = tx.records.page(Job, filters, after=after)
            for row in rows:
                _authorize(tx, p, row)
            return tuple(_view(row) for row in rows)

    def get(self, p: Principal, ref: str) -> JobView:
        with self.factory() as tx:
            tx.set_read_only()
            row = tx.records.get(Job, ref)
            _authorize(tx, p, row)
            return _view(row)

    def inbox(self, p: Principal, domain: str, after: str = "") -> tuple[Notice, ...]:
        with self.factory() as tx:
            tx.set_read_only()
            _scope(tx, p, domain)
            items = tx.records.page(
                Notice,
                {"owner": account_key(p), "domain_id": domain, "tenant": tenant(p)},
                after=after,
            )
            return tuple(items)

    def control(self, p: Principal, ref: str, key: str, body: ControlJob) -> CommandResult:
        def write(tx: ControlPlaneUnitOfWork) -> CommandResult:
            row = tx.records.get(Job, ref)
            _authorize(tx, p, row)
            if row.kind == "REPORT_EXPORT":
                # Export cancellation must also invalidate the file and arrange cleanup.
                raise AuthorizationDeniedError
            if row.kind != "QUALITY_CHECK" and "platform-admin" not in p.roles:
                raise AuthorizationDeniedError
            if body.action == "RECONCILE" and "platform-admin" not in p.roles:
                raise AuthorizationDeniedError

            def mutate(_: str) -> Job:
                if row.version != body.expected_version:
                    raise EntityConflictError
                if body.action == "CANCEL":
                    if row.kind != "QUALITY_CHECK" or row.state not in (
                        "PENDING",
                        "RUNNING",
                        "RETRY",
                        "READY",
                    ):
                        raise EntityConflictError
                    new = row.advance(state="CANCELLED", worker="")
                else:
                    if (body.action == "REDRIVE" and row.state != "FAILED") or (
                        body.action == "RECONCILE" and row.state != "UNKNOWN"
                    ):
                        raise EntityConflictError
                    receipt = tx.records.find(Effect, ref)
                    if receipt:
                        new = row.advance(
                            state="SUCCEEDED", result_id=receipt.result_id, failure="NONE"
                        )
                    else:
                        # All builtins and registered effects publish in this same database.
                        new = row.advance(
                            state="READY", failure="NONE", attempts=0, ready_at=tx.records.now()
                        )
                tx.records.save(new)
                return new

            return command(
                tx, p, "job_control", key, (ref, body.model_dump()), (row.domain_id,), mutate
            )

        return atomic(self.factory, write)

    def relay(self) -> bool:
        def write(tx: ControlPlaneUnitOfWork) -> bool:
            tx.set_queue_claim()
            queued = False
            if self.lane in ("all", "notifications"):
                from services.control_plane.services.report_work import dispatch_notices

                queued = dispatch_notices(tx)
            event = tx.records.take_due(Outbox, lane=self.lane)
            if event is None:
                return queued
            row = tx.records.get(Job, event.record_id)
            if assigned_lane(row.kind) != event.lane:
                raise PersistenceError("Job and outbox disagree on routing")
            if row.state == "PENDING":
                row = row.advance(state="READY")
                tx.records.save(row)
                _log(tx, row, "job_dispatched")
            tx.records.save(event.advance(state="SENT"))
            return True

        return atomic(self.factory, write)

    def claim(self, *, exports: bool = False) -> Job | None:
        def write(tx: ControlPlaneUnitOfWork) -> Job | None:
            tx.set_queue_claim()
            if exports and self.lane not in ("all", "exports"):
                raise ValueError("Cannot change worker lane")
            row = tx.records.take_due(Job, lane="exports" if exports else self.lane)
            if row is None:
                return None
            if row.attempts >= self.max_attempts:
                dead = row.advance(state="FAILED", failure="LEASE_EXHAUSTED", worker="")
                tx.records.save(dead)
                if dead.kind == "REPORT_EXPORT":
                    from services.control_plane.services.export_retention import stop_failed

                    stop_failed(tx, dead)
                _log(tx, dead, "job_exhausted")
                return None
            job = row.advance(
                state="RUNNING",
                attempts=row.attempts + 1,
                recoveries=row.recoveries + int(row.state == "RUNNING"),
                fence=row.fence + 1,
                worker=uuid4().hex,
                ready_at=tx.records.now() + self.lease,
            )
            tx.records.save(job)
            _log(tx, job, "job_claim")
            return job

        return atomic(self.factory, write)

    def renew(self, lease: Job) -> Job:
        def write(tx: ControlPlaneUnitOfWork) -> Job:
            job = _current(tx, lease).advance(ready_at=tx.records.now() + self.lease)
            tx.records.save(job)
            return job

        return atomic(self.factory, write)

    def complete(self, lease: Job, effect: EffectWriter = _builtin) -> Job:
        def write(tx: ControlPlaneUnitOfWork) -> Job:
            row = _current(tx, lease)
            try:
                if not tx.domains.get_by_id(row.domain_id).is_active:
                    raise JobRejected("PERMISSION_CHANGED")
                tx.domains.get_domain_epochs((row.domain_id,))
            except (EntityNotFoundError, MissingDomainEpochError):
                raise JobRejected("PERMISSION_CHANGED") from None
            result = effect(tx, row)
            # The same conditional transition fences business writes and the result receipt.
            _current(tx, lease)
            if isinstance(result, Continuation):
                if row.kind != "REPORT_EXPORT":
                    raise JobRejected("INVALID_RESULT")
                # The page and cursor are durable before another worker can take over.
                # Reset retries for the next page, never the monotonic lease fence.
                ready = row.advance(
                    state="READY", attempts=0, worker="", failure="NONE", ready_at=tx.records.now()
                )
                tx.records.save(ready)
                _log(tx, ready, "job_checkpoint")
                return ready
            tx.records.add(
                Effect(
                    record_id=row.record_id,
                    fence=row.fence,
                    result_id=result,
                    completed_at=tx.records.now(),
                )
            )
            done = row.advance(state="SUCCEEDED", failure="NONE", result_id=result, worker="")
            tx.records.save(done)
            _log(tx, done, "job_complete")
            return done

        try:
            if lease.kind == "REPORT_DELIVERY":
                from services.control_plane.services.capacity import CapacityExceeded
                from services.control_plane.services.report_admission import retry_busy

                try:
                    return retry_busy(lambda: atomic(self.factory, write))
                except CapacityExceeded:
                    raise JobRejected("TRANSIENT") from None
            return atomic(self.factory, write)
        except ReportBlocked as exc:
            # Roll back the attempted effect. The denial and blocked job must
            # become durable together, so a crash cannot redeliver a known denial.
            return self.fail(lease, "TERMINAL_BLOCK", decision=exc.record)

    def fail(self, lease: Job, reason: Failure, *, decision: AuditTraceRecord | None = None) -> Job:
        if reason == "NONE":
            raise ValueError("A failure reason is required")

        def write(tx: ControlPlaneUnitOfWork) -> Job:
            if decision:
                tx.audit_traces.append(decision)
            row = _current(tx, lease)
            state: JobState
            if reason == "UNKNOWN_OUTCOME":
                state = "UNKNOWN"
            elif reason in (
                "TERMINAL_BLOCK",
                "STALE_INPUT",
                "PERMISSION_CHANGED",
                "INVALID_RESULT",
            ):
                state = "BLOCKED"
            elif row.attempts >= self.max_attempts:
                state = "FAILED"
            else:
                state = "RETRY"
            updated = row.advance(
                state=state,
                worker="",
                failure=reason,
                ready_at=tx.records.now() + timedelta(seconds=2 ** (row.attempts - 1)),
            )
            tx.records.save(updated)
            if row.kind == "REPORT_RECOMPUTE" and state == "BLOCKED":
                from services.control_plane.services.report_work import stale

                stale(tx, row)
            if row.kind == "REPORT_DELIVERY" and reason in ("PERMISSION_CHANGED", "TERMINAL_BLOCK"):
                from services.control_plane.services.subscriptions import suspend

                suspend(tx, row)
            if row.kind == "REPORT_EXPORT" and state in ("BLOCKED", "FAILED"):
                from services.control_plane.services.export_retention import stop_failed

                stop_failed(tx, updated)
            _log(tx, updated, "job_failed")
            return updated

        try:
            return atomic(self.factory, write)
        except LeaseLost:
            if decision is not None:
                record = decision
                atomic(self.factory, lambda tx: tx.audit_traces.append(record))
            raise

    def tick(self) -> bool:
        if self.lane == "exports":
            raise ValueError("Use the isolated export worker")
        sent = self.relay()
        job = self.claim()
        if job is None:
            return sent
        try:
            self.complete(job)
        except JobRejected as exc:
            self.fail(job, exc.code)
        return True
