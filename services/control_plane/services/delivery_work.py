"""One short serializable transaction owns a delivery cursor and its ledger changes."""

from time import monotonic
from typing import Literal

from services.control_plane.repositories.errors import (
    EntityNotFoundError,
    IdempotencyConflictError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import AuditTraceRecord, Principal
from services.control_plane.schemas.deliveries import (
    ControlTotals,
    Delivery,
    DeliveryPart,
    Failure,
    PostedPart,
)
from services.control_plane.schemas.finance import Book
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
from services.control_plane.services.report_admission import try_enter
from services.control_plane.services.report_sources import StaleReport
from services.control_plane.services.transactions import Factory, atomic, audit, identity


class _Rejected(Exception):
    def __init__(
        self, row: Delivery, reason: Failure, record: AuditTraceRecord | None = None
    ) -> None:
        self.record = record
        self.row = row
        self.reason = reason


def _block(tx: Tx, row: Delivery, failure: Failure) -> None:
    tx.records.save(row.advance(state="BLOCKED", failure=failure))


class _Split(Exception):
    """A later part failed. Roll back before processing the first part alone."""


def _post_one(
    tx: Tx,
    row: Delivery,
    part: DeliveryPart,
    ordinal: int,
    book: Book,
    sender: Principal,
    prefix: str,
    totals: ControlTotals,
) -> tuple[Book, str, ControlTotals]:
    d = row.declaration
    if (
        part.delivery_id != row.record_id
        or part.ordinal != ordinal
        or part.record_id != part_key(row.record_id, ordinal)
        or part.sender == row.owner
        or part.stamp() != stamp(ordinal, part.batch)
    ):
        raise ScopeValidationError
    _check_scope(book, part.batch, d)
    digest, after = fold([part.stamp()], processed=ordinal - 1, prefix=prefix, posted=totals)
    if ordinal == d.parts and (digest, after) != (d.digest, d.expected):
        raise ScopeValidationError
    changed = post(tx, sender, book, part.batch, require_new=True)
    tx.records.add(
        PostedPart(
            record_id=posted_key(row.book_id, d.source, ordinal),
            book_id=row.book_id,
            source=d.source,
            ordinal=ordinal,
            delivery_id=row.record_id,
            part_id=part.record_id,
            book_version=changed.version,
            prefix=digest,
            posted_at=tx.records.now(),
        )
    )
    audit(tx, sender, "delivery_post", (book.domain_id,))
    return changed, digest, after


def _apply(tx: Tx, row: Delivery, limit: int) -> None:
    deadline = monotonic() + 0.4
    d = row.declaration
    keys = [
        part_key(row.record_id, i)
        for i in range(row.processed + 1, min(row.processed + limit, d.parts) + 1)
    ]
    parts = tx.records.lookup(DeliveryPart, keys)
    if len(parts) != len(keys):
        raise ScopeValidationError
    first = parts[keys[0]]
    owner = resolve(tx, row.owner, row.tenant, row.authority)
    sender = resolve(tx, first.sender, row.tenant, first.authority)
    role(owner, {issuer(d.source)})
    role(sender, {uploader(d.source)})
    book, scope = access(tx, sender, row.book_id)
    _, approval = access(tx, owner, row.book_id)
    active(book, row)
    if book.state != "OPEN" or row.state != "READY":
        raise ScopeValidationError
    processed, prefix, totals = row.processed, row.prefix, row.posted
    for key in keys:
        part = parts[key]
        if (part.sender, part.authority) != (first.sender, first.authority):
            break
        if processed > row.processed and monotonic() >= deadline:
            break
        try:
            book, prefix, totals = _post_one(
                tx, row, part, processed + 1, book, sender, prefix, totals
            )
        except (IdempotencyConflictError, ScopeValidationError):
            if processed > row.processed:
                raise _Split from None
            raise
        processed += 1
    # All parts share the same book, source, actors, authority versions and
    # database snapshot. Check the publication fences again before commit.
    scope.confirm(tx)
    approval.confirm(tx)
    tx.records.save(
        row.advance(
            processed=processed,
            posted=totals,
            prefix=prefix,
            ready_at=tx.records.now(),
            state="POSTED" if processed == d.parts else "READY",
        )
    )


class DeliveryWorker:
    def __init__(
        self,
        factory: Factory,
        *,
        max_parts: int = 4,
        admission: Literal["tenant", "book"] = "tenant",
    ) -> None:
        if type(max_parts) is not int or not 1 <= max_parts <= 4:
            raise ValueError("Expected 1..4 settlement parts per transaction")
        if admission not in ("tenant", "book"):
            raise ValueError("Invalid settlement admission")
        self.factory = factory
        self.max_parts = max_parts
        self.admission = admission

    def _step(self, tx: Tx, limit: int, candidates: dict[str, tuple[str, str]]) -> bool:
        busy: set[str] = set()
        for book, (tenant, uid) in candidates.items():
            if self.admission == "tenant":
                if tenant in busy:
                    continue
                if not try_enter(tx, identity("settlement-admission", tenant)):
                    busy.add(tenant)
                    continue
            if try_enter(tx, book):
                row = tx.records.get(Delivery, uid)
                if (
                    row.state != "READY"
                    or row.tenant != tenant
                    or row.book_id != book
                    or row.ready_at > tx.records.now()
                ):
                    return False
                break
        else:
            return False
        try:
            _apply(tx, row, limit)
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
        # Scheduling hints carry no authority. A fresh transaction acquires
        # the same book gate as close, reads the live cursor by primary key and
        # rechecks eligibility. Never hold queue-wide reads across posting.
        candidates: dict[str, tuple[str, str]] = {}
        with self.factory() as schedule:
            schedule.set_read_only()
            for tenant, book, uid in schedule.records.delivery_candidates():
                candidates.setdefault(book, (tenant, uid))
        if not candidates:
            return False

        def run(limit: int) -> bool:
            return atomic(self.factory, lambda tx: self._step(tx, limit, candidates))

        try:
            try:
                return run(self.max_parts)
            except _Split:
                return run(1)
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
