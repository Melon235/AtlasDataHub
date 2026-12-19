"""Pure order and accounting-period calculations, always in integer CNY cents."""

from datetime import timedelta, timezone

from services.control_plane.schemas.finance import (
    Book,
    BookView,
    Carry,
    Difference,
    Payment,
    Position,
    Side,
)
from services.control_plane.schemas.reports import Month
from services.control_plane.services.errors import ScopeValidationError
from services.control_plane.services.transactions import identity


def next_month(month: Month) -> Month:
    year, number = map(int, month.period.split("-"))
    if number == 12:
        year, number = year + 1, 0
    if year > 2099:
        raise ScopeValidationError
    return Month.model_validate(month.model_dump() | {"period": f"{year:04d}-{number + 1:02d}"})


def occurrence(entry: Payment) -> str:
    return entry.occurred_at.astimezone(timezone(timedelta(hours=8))).strftime("%Y-%m")


def position_id(book_id: str, order_id: int) -> str:
    return identity("finance-order", book_id, order_id)


def classify(
    sale: bool, gross: int, refunds: int, paid: int, returned: int, count: int
) -> Difference:
    if not sale:
        return "MISSING_ORDER"
    if count == 0:
        return "MISSING_SETTLEMENT"
    if count > 1:
        return "DUPLICATE_PAYMENT"
    if returned > paid or refunds > gross:
        return "EXCESS_REFUND"
    if gross != paid:
        return "PAYMENT_AMOUNT"
    if refunds != returned:
        return "REFUND_AMOUNT"
    return "NONE"


def with_postings(book_id: str, old: Position | None, entries: list[Payment]) -> Position:
    order = entries[0].order_id
    if (old and (old.book_id != book_id or old.order_id != order)) or any(
        e.order_id != order for e in entries
    ):
        raise ScopeValidationError
    paid = old.payments if old else 0
    returned = old.returned if old else 0
    count = old.payment_count if old else 0
    sale = old.has_sale if old else False
    gross = old.gross if old else 0
    refunds = old.refunds if old else 0
    for entry in entries:
        if entry.kind == "PAYMENT":
            paid += entry.amount_cents
            count += 1
        else:
            returned += entry.amount_cents
    if max(paid, returned) > 10**16:
        raise ScopeValidationError
    issue = classify(sale, gross, refunds, paid, returned, count)
    return Position(
        record_id=position_id(book_id, order),
        version=old.version + 1 if old else 1,
        book_id=book_id,
        order_id=order,
        has_sale=sale,
        gross=gross,
        refunds=refunds,
        payments=paid,
        returned=returned,
        payment_count=count,
        difference=issue,
        state="MATCHED" if issue == "NONE" else "OPEN",
    )


def adjustment(row: Position, accept: Side) -> tuple[int, int]:
    if row.state != "OPEN" or (accept == "SETTLEMENT" and row.returned > row.payments):
        raise ScopeValidationError
    delta = (row.gross - row.refunds) - (row.payments - row.returned)
    return (0, delta) if accept == "SALES" else (-delta, 0)


def balances(book: Book, pairs: list[tuple[Position | None, Position]], **changes: object) -> Book:
    """Remove every previous contribution once, even when a late event supersedes a decision."""
    open_count, adjusted = book.unresolved, book.adjusted
    sales, cash = book.sales_delta, book.cash_delta
    for old, new in pairs:
        for sign, item in ((-1, old), (1, new)):
            if item is not None:
                open_count += sign * int(item.state in ("OPEN", "PROPOSED"))
                adjusted += sign * int(item.state == "ADJUSTED")
                sales += sign * item.sales_delta
                cash += sign * item.cash_delta
    if max(abs(sales), abs(cash)) > 10**16:
        raise ScopeValidationError
    return book.advance(
        unresolved=open_count, adjusted=adjusted, sales_delta=sales, cash_delta=cash, **changes
    )


def statement(book: Book, carry: Carry | None, current: str) -> BookView:
    amount = carry.amount if carry else 0
    total = book.gross - book.refunds + book.sales_delta - amount
    if abs(total) > 10**16:
        raise ScopeValidationError
    return BookView(
        book=book,
        current_edition=current,
        carry_cents=amount,
        carry_events=carry.events if carry else 0,
        expected_close_cents=total,
    )
