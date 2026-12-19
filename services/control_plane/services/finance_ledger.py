"""Page-bounded imports of protected sales and independent settlement events."""

from datetime import UTC

from services.control_plane.repositories.errors import (
    EntityConflictError,
    IdempotencyConflictError,
    PersistenceError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.exports import Export, ExportPart
from services.control_plane.schemas.finance import (
    Adjustment,
    Book,
    Carry,
    Operator,
    Payment,
    Position,
    Posting,
    SettlementBatch,
)
from services.control_plane.schemas.reports import Edition
from services.control_plane.services.errors import AuthorizationDeniedError, ScopeValidationError
from services.control_plane.services.export_csv import HEADER
from services.control_plane.services.export_files import ExportCipher, part_id
from services.control_plane.services.export_policy import ExportScope, revalidate
from services.control_plane.services.finance_math import (
    balances,
    next_month,
    occurrence,
    position_id,
    with_postings,
)
from services.control_plane.services.transactions import account_key, identity


def mark_operator(tx: Tx, book: Book, actor: str) -> None:
    tx.records.insert_new(
        Operator(record_id=identity(book.record_id, actor), book_id=book.record_id, actor=actor)
    )


def independent(tx: Tx, book: Book, actor: str) -> None:
    if (
        actor == book.importer
        or tx.records.find(Operator, identity(book.record_id, actor))
        or tx.records.page(Posting, {"destination": book.record_id, "actor": actor}, limit=1)
    ):
        raise AuthorizationDeniedError


def eligible_export(tx: Tx, p: Principal, ref: str) -> tuple[Export, ExportScope]:
    file = tx.records.shared(Export, ref)
    scope = revalidate(tx, file, p)
    if (
        file.purpose not in ("RECONCILIATION", "MONTH_CLOSE")
        or file.state != "READY"
        or file.expires_at <= tx.records.now()
        or not file.sha256
    ):
        raise EntityConflictError
    return file, scope


def parse_orders(data: bytes, book: Book, edition: Edition) -> list[Position]:
    if book.pages == 0:
        if not data.startswith(HEADER):
            raise PersistenceError("Missing sales header")
        data = data[len(HEADER) :]
    if not data.endswith(b"\r\n"):
        raise PersistenceError("Incomplete sales record")
    rows = []
    previous = book.last_order_id
    for line in data[:-2].split(b"\r\n"):
        values = line.split(b",")
        if len(values) != 5 or not all(c.isdigit() and len(c) <= 19 for c in values):
            raise PersistenceError("Invalid sales values")
        ref, gross, refund, net, reported = map(int, values)
        if (
            ref <= previous
            or gross - refund != net
            or reported != (gross if edition.basis == "GROSS" else net)
        ):
            raise PersistenceError("Inconsistent sales record")
        previous = ref
        rows.append(
            Position(
                record_id=position_id(book.record_id, ref),
                book_id=book.record_id,
                order_id=ref,
                has_sale=True,
                gross=gross,
                refunds=refund,
                difference="MISSING_SETTLEMENT",
            )
        )
    return rows


def load_page(
    tx: Tx, p: Principal, book: Book, file: Export, scope: ExportScope, cipher: ExportCipher
) -> Book:
    if book.state != "LOADING" or (file.report_id, file.edition_id, file.sha256) != (
        book.record_id,
        book.edition_id,
        book.digest,
    ):
        raise EntityConflictError
    part = tx.records.get(ExportPart, part_id(file.record_id, book.pages))
    if part.ordinal != book.pages:
        raise PersistenceError("Wrong sales part")
    batch = parse_orders(cipher.open(file, part), book, scope.edition)
    if len(batch) != part.row_count:
        raise PersistenceError("Incomplete sales page")
    for index in range(0, len(batch), 200):
        tx.records.add_many(batch[index : index + 200])
    complete = book.pages + 1 == file.parts
    result = book.advance(
        pages=book.pages + 1,
        orders=book.orders + len(batch),
        last_order_id=batch[-1].order_id,
        gross=book.gross + sum(r.gross for r in batch),
        refunds=book.refunds + sum(r.refunds for r in batch),
        unresolved=book.unresolved + len(batch),
        state="OPEN" if complete else "LOADING",
        export_id=file.record_id,
    )
    totals = scope.edition.totals
    if complete and (result.orders, result.gross, result.refunds, result.last_order_id) != (
        totals.orders,
        totals.gross,
        totals.refund,
        file.last_order_id,
    ):
        raise PersistenceError("Order import does not balance with the issued edition")
    tx.records.save(result)
    mark_operator(tx, book, account_key(p))
    scope.confirm(tx)
    if file.expires_at <= tx.records.now():
        raise EntityConflictError
    return result


def _new_entries(
    tx: Tx, book: Book, batch: SettlementBatch, *, require_new: bool
) -> dict[str, Payment]:
    by_id: dict[str, Payment] = {}
    for value in batch.entries:
        entry = value.model_copy(update={"occurred_at": value.occurred_at.astimezone(UTC)})
        key = identity(book.tenant, batch.source, entry.event_id)
        if by_id.setdefault(key, entry) != entry:
            raise IdempotencyConflictError
    # The manifest path requires every event to be new. Let the immutable
    # journal's unique constraints validate that as part of the insert. On a
    # collision, roll back the whole checkpoint. Synchronous replay still needs
    # a content comparison before treating an old entry as a successful no-op.
    if require_new:
        return by_id
    prior = tx.records.lookup(Posting, list(by_id))
    for ref, row in prior.items():
        if (
            row.book_id != book.record_id
            or row.entry != by_id.pop(ref)
            or row.source != batch.source
            or row.tenant != book.tenant
        ):
            raise IdempotencyConflictError
    return by_id


def _carry(tx: Tx, book: Book, destination: str, period: str, amount: int, count: int) -> Book:
    dest = tx.records.find(Book, destination)
    if dest and (
        dest.state == "CLOSED" or dest.tenant != book.tenant or dest.month.period != period
    ):
        raise EntityConflictError
    credit = tx.records.find(Carry, destination)
    if credit:
        if credit.source_book != book.record_id or credit.tenant != book.tenant:
            raise EntityConflictError
        tx.records.save(credit.advance(amount=credit.amount + amount, events=credit.events + count))
    else:
        tx.records.add(
            Carry(
                record_id=destination,
                tenant=book.tenant,
                source_book=book.record_id,
                period=period,
                amount=amount,
                events=count,
            )
        )
    return book.advance(late_refunds=book.late_refunds + amount)


def post(
    tx: Tx, p: Principal, book: Book, batch: SettlementBatch, *, require_new: bool = False
) -> Book:
    if book.state not in ("OPEN", "CLOSED"):
        raise EntityConflictError
    entries = _new_entries(tx, book, batch, require_new=require_new)
    if require_new and len(entries) != len(batch.entries):
        raise IdempotencyConflictError
    if not entries:
        return book
    late = book.state == "CLOSED"
    if late and (book.reopen_id or any(e.kind != "REFUND" for e in entries.values())):
        raise EntityConflictError
    now = tx.records.now()
    actor = account_key(p)
    month = next_month(book.month) if late else book.month
    destination = identity(book.tenant, month.model_dump(mode="json"))
    if not late and destination != book.record_id:
        raise PersistenceError("Incorrect book identity")
    groups: dict[str, list[Payment]] = {}
    events = []
    for key, e in entries.items():
        when = occurrence(e)
        if (
            when < book.month.period
            or e.occurred_at > now
            or (e.kind == "PAYMENT" and when != book.month.period)
        ):
            raise ScopeValidationError
        groups.setdefault(position_id(book.record_id, e.order_id), []).append(e)
        events.append(
            Posting(
                record_id=key,
                tenant=book.tenant,
                source=batch.source,
                book_id=book.record_id,
                position_id=position_id(book.record_id, e.order_id),
                destination=destination,
                period=month.period,
                entry=e,
                actor=actor,
                posted_at=now,
            )
        )
    old = tx.records.positions_for_orders(
        book.record_id, [part[0].order_id for part in groups.values()]
    )
    if not old.keys() <= groups.keys():
        raise PersistenceError("Unexpected order identity")
    changes: list[tuple[Position | None, Position]] = []
    for key, part in groups.items():
        current = old.get(key)
        if late:
            amount = sum(e.amount_cents for e in part)
            if (
                not current
                or not current.has_sale
                or current.book_id != book.record_id
                or current.order_id != part[0].order_id
                or current.late_refunds + amount
                > min(
                    current.payments - current.returned,
                    current.gross - current.refunds + current.sales_delta,
                )
            ):
                raise ScopeValidationError
            updated = current.advance(late_refunds=current.late_refunds + amount)
        else:
            if current and current.state == "PROPOSED":
                prior = tx.records.get(Adjustment, current.adjustment_id)
                tx.records.save(prior.advance(state="SUPERSEDED"))
            updated = with_postings(book.record_id, current, part)
        changes.append((current, updated))
    paid = sum(e.amount_cents for e in entries.values() if e.kind == "PAYMENT")
    refunded = sum(e.amount_cents for e in entries.values() if e.kind == "REFUND")
    if max(book.payments + paid, book.returned + refunded + book.late_refunds) > 10**16:
        raise ScopeValidationError
    if late:
        result = _carry(tx, book, destination, month.period, refunded, len(events))
    else:
        result = balances(
            book,
            changes,
            events=book.events + len(events),
            payments=book.payments + paid,
            returned=book.returned + refunded,
        )
    fresh = [row for prev, row in changes if not prev]
    updated_rows = [row for prev, row in changes if prev]
    if fresh:
        tx.records.add_many(fresh)
    if updated_rows:
        tx.records.save_many(updated_rows)
    tx.records.add_many(events)
    mark_operator(tx, book, actor)
    tx.records.save(result)
    return result
