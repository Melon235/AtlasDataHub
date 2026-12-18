"""Revoke visibility before deleting ciphertext. Cleanup is independent of decryption keys."""

from typing import Literal

from services.control_plane.repositories.errors import EntityConflictError, PersistenceError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.repositories.records import PURGE_BATCH
from services.control_plane.schemas.exports import Export, Retention
from services.control_plane.schemas.jobs import Job
from services.control_plane.services.transactions import Factory, atomic


def invalidate(tx: Tx, row: Export, state: Literal["CANCELLED", "EXPIRED"]) -> Export:
    if row.state not in ("QUEUED", "WRITING", "VERIFYING", "READY"):
        raise EntityConflictError
    job = tx.records.get(Job, row.job_id)
    if job.subject != row.record_id or job.kind != "REPORT_EXPORT":
        raise PersistenceError("Invalid export job")
    if job.state in ("PENDING", "READY", "RETRY", "RUNNING"):
        tx.records.save(job.advance(state="CANCELLED", worker=""))
    stopped = row.advance(state=state, dedup="", sha256="")
    tx.records.save(stopped)
    if state == "CANCELLED":
        retention = tx.records.get(Retention, row.record_id)
        tx.records.save(retention.advance(ready_at=tx.records.now()))
    return stopped


def stop_failed(tx: Tx, job: Job) -> None:
    row = tx.records.get(Export, job.subject)
    if (
        row.job_id != job.record_id
        or row.owner != job.owner
        or row.tenant != job.tenant
        or row.state not in ("QUEUED", "WRITING", "VERIFYING")
    ):
        raise EntityConflictError
    state = "BLOCKED" if job.state == "BLOCKED" else "FAILED"
    if row.expires_at <= tx.records.now():
        state = "EXPIRED"
    tx.records.save(row.advance(state=state, dedup=""))
    retention = tx.records.get(Retention, row.record_id)
    tx.records.save(retention.advance(ready_at=tx.records.now()))


def purge_expired(factory: Factory) -> bool:
    def clean(tx: Tx) -> bool:
        timer = tx.records.take_due(Retention)
        if not timer:
            return False
        row = tx.records.get(Export, timer.record_id)
        now = tx.records.now()
        if timer.owner != row.owner or timer.tenant != row.tenant:
            raise PersistenceError("Invalid retention owner")
        if row.state in ("QUEUED", "WRITING", "VERIFYING", "READY"):
            if row.expires_at > now:
                raise PersistenceError("Premature retention alarm")
            invalidate(tx, row, "EXPIRED")
        count = tx.records.purge_parts(row.record_id)
        tx.records.save(
            timer.advance(state="PURGED" if count < PURGE_BATCH else "HELD", ready_at=now)
        )
        return True

    return atomic(factory, clean)
