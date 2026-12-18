"""Only deterministic arithmetic over immutable, already governed facts runs in the worker."""

from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import QualityStatus
from services.control_plane.schemas.jobs import Job
from services.control_plane.schemas.reports import Candidate, Edition, Report, Submission, Ticket
from services.control_plane.services.jobs import JobRejected, enqueue
from services.control_plane.services.transactions import identity


def subscriber_id(ticket: str, owner: str) -> str:
    return identity(ticket, owner)


def notify_subscribers(tx: ControlPlaneUnitOfWork, ticket: Ticket) -> None:
    after = ""
    while True:
        page = tx.records.page(Submission, {"ticket_id": ticket.record_id}, after=after, limit=100)
        for sub in page:
            enqueue(
                tx,
                "REPORT_NOTICE",
                ticket.tenant,
                sub.owner,
                ticket.domain_id,
                ticket.record_id,
                ticket.version,
            )
        if len(page) < 100:
            break
        after = page[-1].record_id


def stale(tx: ControlPlaneUnitOfWork, job: Job) -> None:
    row = tx.records.get(Ticket, job.subject)
    if row.job_id == job.record_id and row.state == "QUEUED" and row.version == job.subject_version:
        final = row.advance(state="STALE", merge_key="")
        tx.records.save(final)
        notify_subscribers(tx, final)


def recompute(tx: ControlPlaneUnitOfWork, job: Job) -> str:
    row = tx.records.get(Ticket, job.subject)
    report = tx.records.get(Report, row.report_id)
    base = tx.records.get(Edition, row.edition_id)
    if (
        row.tenant != job.tenant
        or row.domain_id != job.domain_id
        or row.reviewer != job.owner
        or row.job_id != job.record_id
        or row.state != "QUEUED"
        or row.version != job.subject_version
        or not row.proof
        or row.recommendation != "DEDUCT_REFUND"
        or row.handler == row.reviewer
        or base.report_id != report.record_id
        or report.current_id != base.record_id
        or base.basis != "GROSS"
    ):
        raise JobRejected("STALE_INPUT")
    metric = tx.semantic_metrics.get_by_code(job.domain_id, report.month.metric_code)
    snapshot = tx.asset_quality_snapshots.get_latest_for_asset(base.source.asset_id)
    if (
        not metric.is_active
        or identity(metric.model_dump(mode="json")) != base.source.metric_digest
        or snapshot.snapshot_id != base.source.batch_id
        or snapshot.quality_status != QualityStatus.PASS
        or not snapshot.masking_verified
    ):
        raise JobRejected("STALE_INPUT")
    amount = base.totals.gross - base.totals.refund
    if amount != base.totals.net or amount >= base.amount_cents:
        raise JobRejected("INVALID_RESULT")
    candidate = Candidate(
        record_id=job.record_id,
        ticket_id=row.record_id,
        edition_id=base.record_id,
        amount_cents=amount,
        computed_at=tx.records.now(),
    )
    tx.records.add(candidate)
    tx.records.save(row.advance(state="READY"))
    return candidate.record_id
