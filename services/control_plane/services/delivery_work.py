"""One short serializable transaction owns a delivery cursor and its ledger changes."""

from services.control_plane.repositories.errors import (
    EntityNotFoundError,
    IdempotencyConflictError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import AuditTraceRecord
from services.control_plane.schemas.deliveries import Delivery, DeliveryPart, Failure, PostedPart
from services.control_plane.services.delegation import resolve
from services.control_plane.services.deliveries import (
    _check_scope,
    issuer,
    part_key,
    posted_key,
    uploader,
)
from services.control_plane.services.delivery_digest import fold, stamp
from services.control_plane.services.errors import (
    AuthorizationDeniedError,
    ReportBlocked,
    ScopeValidationError,
)
from services.control_plane.services.finance_access import access, active, role
from services.control_plane.services.finance_ledger import post
from services.control_plane.services.report_admission import enter, retry_busy
from services.control_plane.services.report_sources import StaleReport
from services.control_plane.services.transactions import Factory, atomic, audit


class _Rejected(Exception):
    def __init__(
        self, row: Delivery, reason: Failure, record: AuditTraceRecord | None = None
    ) -> None:
        self.record = record
        self.row = row
        self.reason = reason


def _block(tx: Tx, row: Delivery, failure: Failure) -> None:
    tx.records.save(row.advance(state="BLOCKED", failure=failure))


def _apply(tx: Tx, row: Delivery) -> None:
    ordinal = row.processed + 1
    part = tx.records.get(DeliveryPart, part_key(row.record_id, ordinal))
    d = row.declaration
    owner = resolve(tx, row.owner, row.tenant, row.authority)
    sender = resolve(tx, part.sender, row.tenant, part.authority)
    role(owner, {issuer(d.source)})
    role(sender, {uploader(d.source)})
    book, scope = access(tx, sender, row.book_id)
    _, approval = access(tx, owner, row.book_id)
    active(book, row)
    if (
        book.state != "OPEN"
        or row.state != "READY"
        or part.delivery_id != row.record_id
        or part.ordinal != ordinal
        or part.sender == row.owner
        or part.stamp() != stamp(ordinal, part.batch)
    ):
        raise ScopeValidationError
    _check_scope(book, part.batch, d)
    prefix, totals = fold(
        [part.stamp()], processed=row.processed, prefix=row.prefix, posted=row.posted
    )
    complete = ordinal == d.parts
    if complete and (prefix, totals) != (d.digest, d.expected):
        raise ScopeValidationError
    scope.confirm(tx)
    approval.confirm(tx)
    changed = post(tx, sender, book, part.batch, require_new=True)
    now = tx.records.now()
    tx.records.add(
        PostedPart(
            record_id=posted_key(row.book_id, d.source, ordinal),
            book_id=row.book_id,
            source=d.source,
            ordinal=ordinal,
            delivery_id=row.record_id,
            part_id=part.record_id,
            book_version=changed.version,
            prefix=prefix,
            posted_at=now,
        )
    )
    tx.records.save(
        row.advance(
            processed=ordinal,
            posted=totals,
            prefix=prefix,
            ready_at=now,
            state="POSTED" if complete else "READY",
        )
    )
    audit(tx, sender, "delivery_post", (book.domain_id,))


class DeliveryWorker:
    def __init__(self, factory: Factory) -> None:
        self.factory = factory

    def _step(self, tx: Tx) -> bool:
        row = tx.records.take_due(Delivery)
        if row is None:
            return False
        enter(tx, row.book_id)
        try:
            _apply(tx, row)
        except ReportBlocked as blocked:
            # Exit the retryable business operation. Even if recording the
            # denial conflicts, only the audit and cursor CAS may be retried.
            raise _Rejected(row, "POLICY", blocked.record) from None
        except (AuthorizationDeniedError, StaleReport, EntityNotFoundError):
            raise _Rejected(row, "AUTHORITY") from None
        except IdempotencyConflictError:
            raise _Rejected(row, "CONFLICT") from None
        except ScopeValidationError:
            raise _Rejected(row, "INVALID_PART") from None
        return True

    def tick(self) -> bool:
        try:
            return retry_busy(lambda: atomic(self.factory, self._step))
        except _Rejected as exc:
            # Roll back the *entire* part before parking. A successor or an
            # operator may already have moved this cursor; never overwrite it.
            row, reason, record = exc.row, exc.reason, exc.record

            def park(tx: Tx) -> None:
                if record is not None:
                    tx.audit_traces.append(record)
                current = tx.records.get(Delivery, row.record_id)
                if current == row:
                    _block(tx, row, reason)

            atomic(self.factory, park)
            return True
