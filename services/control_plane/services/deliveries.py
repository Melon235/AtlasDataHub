"""Independent month-end declaration, out-of-order intake and human compensation."""

from collections.abc import Callable

from services.control_plane.repositories.errors import EntityConflictError, IdempotencyConflictError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import FrozenContractModel, Principal
from services.control_plane.schemas.deliveries import (
    MAX_PARTS,
    ControlTotals,
    Declaration,
    Delivery,
    DeliveryPage,
    DeliveryPart,
    PostedPart,
    Suspension,
)
from services.control_plane.schemas.finance import Book, SettlementBatch, Source
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.reports import VersionCheck
from services.control_plane.schemas.workflow import CommandResult
from services.control_plane.services.commands import command
from services.control_plane.services.delegation import delegate
from services.control_plane.services.delivery_digest import EMPTY, fold, period_end, stamp
from services.control_plane.services.errors import AuthorizationDeniedError, ScopeValidationError
from services.control_plane.services.finance_access import (
    MAKER,
    READERS,
    access,
    active,
    check_binding,
    head_of,
    role,
)
from services.control_plane.services.finance_ledger import mark_operator
from services.control_plane.services.finance_math import occurrence
from services.control_plane.services.report_admission import ReportAdmission
from services.control_plane.services.report_sources import guarded
from services.control_plane.services.transactions import Factory, account_key, audit, identity

Apply = Callable[[Tx, Book, str, int], VersionedRecord]


def issuer(source: Source) -> str:
    return "settlement-manifest:" + source.lower()


def uploader(source: Source) -> str:
    return "settlement:" + source.lower()


def part_key(delivery: str, ordinal: int) -> str:
    return identity("settlement-part", delivery, ordinal)


def posted_key(book: str, source: Source, ordinal: int) -> str:
    return identity("posted", book, source, ordinal)


def _visible(tx: Tx, p: Principal, book: Book, delivery: str) -> Delivery:
    row = tx.records.get(Delivery, delivery)
    check_binding(book, row)
    source = row.declaration.source
    role(p, READERS | {issuer(source), uploader(source)})
    return row


def _pending(tx: Tx, book: Book, ref: str) -> Delivery:
    row = tx.records.shared(Delivery, ref)
    active(book, row)
    if row.state != "RECEIVING":
        raise EntityConflictError
    return row


def _check_scope(book: Book, batch: SettlementBatch, d: Declaration) -> None:
    if batch.source != d.source:
        raise AuthorizationDeniedError
    for item in batch.entries:
        month = occurrence(item)
        if (
            month < book.month.period
            or item.occurred_at > d.cutoff
            or (item.kind == "PAYMENT" and month != book.month.period)
        ):
            raise ScopeValidationError


class DeliveryService:
    def __init__(self, factory: Factory) -> None:
        self.factory = factory
        self.admission = ReportAdmission(factory)

    def _write(
        self,
        p: Principal,
        ref: str,
        key: str,
        body: FrozenContractModel,
        action: str,
        change: Apply,
        *,
        subject: str = "",
        ordinal: int = 0,
    ) -> CommandResult:
        def work(tx: Tx) -> CommandResult:
            book, scope = access(tx, p, ref)
            authority = delegate(tx, p)
            if action == "delivery_seal":
                declaration = tx.records.get(Delivery, subject)
                check_binding(book, declaration)
                role(p, {issuer(declaration.declaration.source)})
                if declaration.owner != account_key(p) or declaration.authority != authority:
                    raise AuthorizationDeniedError

            def mutate(_: str) -> VersionedRecord:
                if book.state != "OPEN" or not book.required_sources:
                    raise EntityConflictError
                return change(tx, book, account_key(p), authority)

            result = command(
                tx,
                p,
                action,
                key,
                (ref, subject, ordinal, body.model_dump(mode="json")),
                (book.domain_id,),
                mutate,
                immutable_id=part_key(subject, ordinal) if ordinal else None,
            )
            scope.confirm(tx)
            return result

        # Distinct immutable slots are independent; only seal/supersede and
        # journal changes require a book-wide admission gate.
        return self.admission.run(part_key(subject, ordinal) if ordinal else ref, work)

    def declare(self, p: Principal, ref: str, key: str, body: Declaration) -> CommandResult:
        role(p, {issuer(body.source)})

        def add(tx: Tx, book: Book, actor: str, authority: int) -> Delivery:
            now = tx.records.now()
            if actor == book.importer or body.source not in book.required_sources:
                raise AuthorizationDeniedError
            if (
                book.version != body.expected_version
                or book.edition_id != body.edition_id
                or book.month.period != body.period
                or not period_end(body.period) <= body.cutoff <= now
            ):
                raise EntityConflictError
            head = next((h for h in book.deliveries if h.source == body.source), None)
            inherited, posted, prefix = 0, ControlTotals(), EMPTY
            if head:
                prior = tx.records.get(Delivery, head.delivery_id)
                active(book, prior)
                if (
                    prior.state == "READY"
                    or body.previous != prior.record_id
                    or body.revision != prior.declaration.revision + 1
                    or body.cutoff < prior.declaration.cutoff
                    or body.parts < prior.processed
                    or not body.expected.can_extend(prior.posted, body.parts - prior.processed)
                ):
                    raise EntityConflictError
                inherited, posted, prefix = prior.processed, prior.posted, prior.prefix
                tx.records.save(prior.advance(state="SUPERSEDED"))
            elif body.previous is not None:
                raise EntityConflictError
            if body.parts == inherited and (body.digest, body.expected) != (prefix, posted):
                raise EntityConflictError
            row = Delivery(
                record_id=identity("settlement", ref, body.source, body.revision),
                book_id=ref,
                tenant=book.tenant,
                declaration=body,
                owner=actor,
                authority=authority,
                created_at=now,
                ready_at=now,
                inherited=inherited,
                processed=inherited,
                posted=posted,
                prefix=prefix,
            )
            heads = [h for h in book.deliveries if h.source != body.source] + [head_of(row)]
            tx.records.add(row)
            tx.records.save(book.advance(deliveries=tuple(sorted(heads, key=lambda h: h.source))))
            mark_operator(tx, book, actor)
            return row

        return self._write(p, ref, key, body, "delivery_declare", add)

    def accept(
        self, p: Principal, ref: str, delivery: str, ordinal: int, key: str, body: SettlementBatch
    ) -> CommandResult:
        role(p, {uploader(body.source)})
        evidence = stamp(ordinal, body)
        slot = part_key(delivery, ordinal)

        def add(tx: Tx, book: Book, actor: str, authority: int) -> DeliveryPart:
            row = _pending(tx, book, delivery)
            if row.owner == actor:
                raise AuthorizationDeniedError
            if not row.inherited < ordinal <= row.declaration.parts:
                raise ScopeValidationError
            _check_scope(book, body, row.declaration)
            part = DeliveryPart(
                record_id=slot,
                delivery_id=delivery,
                ordinal=ordinal,
                totals=evidence.totals,
                digest=evidence.digest,
                sender=actor,
                authority=authority,
                received_at=tx.records.now(),
                batch=body,
            )
            if tx.records.insert_new(part):
                return part
            previous = tx.records.get(DeliveryPart, slot)
            if (
                previous.delivery_id != row.record_id
                or previous.stamp() != evidence
                or previous.sender != actor
                or previous.authority != authority
            ):
                raise IdempotencyConflictError
            return previous

        return self._write(
            p, ref, key, body, "delivery_part", add, subject=delivery, ordinal=ordinal
        )

    def seal(
        self, p: Principal, ref: str, delivery: str, key: str, body: VersionCheck
    ) -> CommandResult:
        def finish(tx: Tx, book: Book, actor: str, authority: int) -> Delivery:
            row = _pending(tx, book, delivery)
            d = row.declaration
            role(p, {issuer(d.source)})
            if actor != row.owner or authority != row.authority:
                raise AuthorizationDeniedError
            if row.version != body.expected_version:
                raise EntityConflictError
            parts = (
                tx.records.part_index(delivery, row.processed + 1, d.parts)
                if d.parts > row.processed
                else []
            )
            if len(parts) != d.parts - row.processed or fold(
                parts, prefix=row.prefix, posted=row.posted, processed=row.processed
            ) != (d.digest, d.expected):
                raise EntityConflictError
            now = tx.records.now()
            final = row.advance(state="READY" if parts else "POSTED", sealed_at=now, ready_at=now)
            tx.records.save(final)
            tx.records.save(book.advance())
            return final

        return self._write(p, ref, key, body, "delivery_seal", finish, subject=delivery)

    def suspend(
        self, p: Principal, ref: str, delivery: str, key: str, body: Suspension
    ) -> CommandResult:
        role(p, {MAKER})

        def stop(tx: Tx, book: Book, actor: str, authority: int) -> Delivery:
            row = tx.records.get(Delivery, delivery)
            active(book, row)
            if row.version != body.expected_version or row.state not in ("RECEIVING", "READY"):
                raise EntityConflictError
            blocked = row.advance(
                state="BLOCKED", failure="SUSPENDED", suspended_by=actor, explanation=body.reason
            )
            tx.records.save(blocked)
            tx.records.save(book.advance())
            mark_operator(tx, book, actor)
            return blocked

        return self._write(p, ref, key, body, "delivery_suspend", stop, subject=delivery)

    def status(
        self, p: Principal, ref: str, delivery: str, first: int = 1, limit: int = 100
    ) -> DeliveryPage:
        if not 1 <= first <= MAX_PARTS or not 1 <= limit <= 200:
            raise ScopeValidationError

        def read(tx: Tx) -> DeliveryPage:
            book, scope = access(tx, p, ref)
            row = _visible(tx, p, book, delivery)
            through = min(row.declaration.parts, first + limit - 1)
            start = max(row.inherited + 1, first)
            stamps = tx.records.part_index(delivery, start, through) if start <= through else []
            present = {r.ordinal for r in stamps}
            missing = tuple(i for i in range(start, through + 1) if i not in present)
            audit(tx, p, "delivery_progress", (book.domain_id,))
            scope.confirm(tx)
            return DeliveryPage(
                delivery=row, first=first, through=through, missing=missing, received=tuple(stamps)
            )

        return guarded(self.factory, read)

    def receipt(self, p: Principal, ref: str, delivery: str, ordinal: int) -> PostedPart:
        def read(tx: Tx) -> PostedPart:
            book, scope = access(tx, p, ref)
            row = _visible(tx, p, book, delivery)
            if not 1 <= ordinal <= row.processed:
                raise EntityConflictError
            result = tx.records.get(PostedPart, posted_key(ref, row.declaration.source, ordinal))
            if (
                result.book_id != ref
                or result.source != row.declaration.source
                or result.ordinal != ordinal
                or result.book_version > book.version
                or result.part_id != part_key(result.delivery_id, ordinal)
                or (ordinal > row.inherited and result.delivery_id != delivery)
            ):
                raise EntityConflictError
            audit(tx, p, "delivery_receipt", (book.domain_id,))
            scope.confirm(tx)
            return result

        return guarded(self.factory, read)
