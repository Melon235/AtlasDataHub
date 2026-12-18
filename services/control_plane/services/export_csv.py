"""Exact integer amounts, bounded keyset pages and reconciliation with the published edition."""

import re
from dataclasses import dataclass
from decimal import Decimal

from services.control_plane.schemas.exports import MAX_BYTES, PAGE_SIZE, PART_LIMIT, Export
from services.control_plane.schemas.reports import Edition
from services.control_plane.services.jobs import JobRejected
from services.data_mcp.executor import WarehouseQueryResult

HEADER = b"order_id,amount_cents,refund_cents,net_cents,reported_cents\r\n"


@dataclass(frozen=True)
class Page:
    data: bytes
    count: int
    last_id: int
    gross: int
    refund: int


def _money(value: object) -> int:
    # Data MCP encodes PostgreSQL NUMERIC as decimal strings. Never round binary floats.
    if type(value) not in (int, str) or not re.fullmatch(
        r"[0-9]{1,15}(?:\.[0-9]{1,2}0*)?", str(value)
    ):
        raise JobRejected("INVALID_RESULT")
    return int(Decimal(str(value)) * 100)


def render(row: Export, edition: Edition, result: WarehouseQueryResult) -> Page:
    remaining = row.total_rows - row.rows_written
    if (
        result.truncated_by_bytes
        or result.columns != ("order_id", "amount", "refund_amount")
        or remaining <= 0
        or result.row_count != min(remaining, PAGE_SIZE)
        or row.edition_id != edition.record_id
        or row.total_rows != edition.totals.orders
    ):
        raise JobRejected("INVALID_RESULT")
    data = bytearray(HEADER if not row.parts else b"")
    last = row.last_order_id
    gross = refund = 0
    for position, price, returned in result.rows:
        if type(position) is not int or not last < position <= 2**63 - 1:
            raise JobRejected("INVALID_RESULT")
        last = position
        amount = _money(price)
        adjustment = _money(returned)
        gross += amount
        refund += adjustment
        net = amount - adjustment
        reported = amount if edition.basis == "GROSS" else net
        # Every data cell is emitted from an integer, never from a caller-provided string.
        data.extend(f"{last},{amount},{adjustment},{net},{reported}\r\n".encode("ascii"))
    if len(data) > PART_LIMIT or row.size_bytes + len(data) > MAX_BYTES:
        raise JobRejected("INVALID_RESULT")
    total = row.gross_cents + gross
    returns = row.refund_cents + refund
    if total > edition.totals.gross or returns > edition.totals.refund:
        raise JobRejected("INVALID_RESULT")
    if remaining == result.row_count and (total, returns, total - returns) != (
        edition.totals.gross,
        edition.totals.refund,
        edition.totals.net,
    ):
        raise JobRejected("INVALID_RESULT")
    return Page(bytes(data), result.row_count, last, gross, refund)
