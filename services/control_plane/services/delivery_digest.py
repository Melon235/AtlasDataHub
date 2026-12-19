"""Canonical CNY part stamps and an ordered, resumable declaration digest."""

from collections.abc import Iterable
from datetime import UTC, datetime, timedelta, timezone
from hashlib import sha256

from pydantic import ValidationError

from services.control_plane.schemas.deliveries import ControlTotals, PartStamp
from services.control_plane.schemas.finance import SettlementBatch
from services.control_plane.services.errors import ScopeValidationError
from services.control_plane.services.transactions import identity

EMPTY = sha256(b"atlas-settlement-v1").hexdigest()
ZERO = ControlTotals()
CST = timezone(timedelta(hours=8))


def period_end(period: str) -> datetime:
    year, month = map(int, period.split("-"))
    return datetime(year + int(month == 12), month % 12 + 1, 1, tzinfo=CST)


def stamp(ordinal: int, batch: SettlementBatch) -> PartStamp:
    payments = returned = payment_count = refund_count = 0
    ids = set()
    events = []
    for e in batch.entries:
        if e.event_id in ids:
            raise ScopeValidationError
        ids.add(e.event_id)
        events.append(
            (
                e.event_id,
                e.order_id,
                e.kind,
                e.amount_cents,
                e.occurred_at.astimezone(UTC).isoformat(timespec="microseconds"),
            )
        )
        if e.kind == "PAYMENT":
            payment_count += 1
            payments += e.amount_cents
        else:
            refund_count += 1
            returned += e.amount_cents
    try:
        return PartStamp(
            ordinal=ordinal,
            digest=identity("settlement-v1", batch.source, ordinal, events),
            totals=ControlTotals(
                payments=payments,
                returned=returned,
                payment_count=payment_count,
                refund_count=refund_count,
            ),
        )
    except ValidationError:
        raise ScopeValidationError from None


def fold(
    parts: Iterable[PartStamp],
    *,
    prefix: str = EMPTY,
    posted: ControlTotals = ZERO,
    processed: int = 0,
) -> tuple[str, ControlTotals]:
    """A replacement starts at the end of the already journaled prefix."""
    running = bytes.fromhex(prefix)
    paid, returned, n, r = (
        posted.payments,
        posted.returned,
        posted.payment_count,
        posted.refund_count,
    )
    for index, part in enumerate(parts, processed + 1):
        if part.ordinal != index:
            raise ScopeValidationError
        running = sha256(running + bytes.fromhex(part.digest)).digest()
        sums = part.totals
        paid += sums.payments
        returned += sums.returned
        n += sums.payment_count
        r += sums.refund_count
    try:
        return running.hex(), ControlTotals(
            payments=paid, returned=returned, payment_count=n, refund_count=r
        )
    except ValidationError:
        raise ScopeValidationError from None
