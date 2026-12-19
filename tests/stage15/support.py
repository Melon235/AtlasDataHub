"""Independent CNY settlement input and command builders for month-end tests."""

from collections.abc import Iterator
from datetime import UTC, datetime

from services.control_plane.schemas.finance import (
    BookView,
    ClosePeriod,
    Decision,
    LoadOrders,
    Payment,
    Position,
    ProposeAdjustment,
    SettlementBatch,
    Side,
    StartBook,
)
from services.control_plane.services.finance import FinanceService
from tests.stage10.fixtures import staff
from tests.stage12.support import issue
from tests.stage13.support import REQUEST, Exports

MAKER = staff("journal-loader", "report-exporter", "finance-analyst")
CONTROLLER = staff("month-controller", "report-exporter", "finance-controller")
ERP = staff("cash-import", "report-exporter", "settlement:erp")
APPROVE = Decision(expected_version=1, verdict="APPROVE", reason="银行回单与凭证复核通过")


def event(order: int, amount: int, name: str, *, refund: bool = False, month: int = 9) -> Payment:
    return Payment(
        order_id=order,
        amount_cents=amount,
        event_id=name,
        kind="REFUND" if refund else "PAYMENT",
        occurred_at=datetime(2026, month, 1, 4, tzinfo=UTC),
    )


def batch(*payments: Payment) -> SettlementBatch:
    return SettlementBatch(source="ERP", entries=payments)


def mirrored(order: int) -> tuple[Payment, Payment]:
    return event(order, 1200, f"pay-{order}"), event(order, 200, f"return-{order}", refund=True)


def remittances(total: int) -> Iterator[SettlementBatch]:
    """Opposite differences cancel at aggregate level. A settlement file is generated without reading any sales export."""
    chunk: list[Payment] = []
    for i in range(1, total + 1):
        order = 3 * (total + 1 if i == 33 else i)
        delta = (1 if i % 2 else -1) if i <= 32 else 0
        pay = 600 if i == 34 else 1200 + delta
        refund = {35: 199, 36: 201, 37: 100}.get(i, 200)
        chunk.extend(
            (event(order, pay, f"received-{i}"), event(order, refund, f"refunded-{i}", refund=True))
        )
        if len(chunk) == 200:
            yield batch(*chunk)
            chunk = []
    if chunk:
        yield batch(*chunk)
    yield batch(event(102, 600, "duplicate-payment"), event(111, 100, "refund-two", refund=True))


def sales(case: Exports, report: str | None = None, version: int = 1) -> str:
    ref = report or case.report
    issue(case.factory, MAKER)
    file = case.service.request(
        MAKER, ref, version, f"recon-{version}-{ref[:12]}", REQUEST
    ).entity_id
    case.drain()
    assert case.row(file).state == "READY"
    return file


def open_book(case: Exports, report: str | None = None) -> FinanceService:
    svc = FinanceService(case.factory, lambda: case.cipher)
    file = sales(case, report)
    row = svc.start(MAKER, "start-" + file, StartBook(export_id=file))
    for i in range(case.row(file).parts):
        row = svc.load(
            MAKER,
            row.entity_id,
            f"load-{i}-{file}",
            LoadOrders(expected_version=row.entity_version, export_id=file),
        )
    assert svc.get(CONTROLLER, row.entity_id).book.state == "OPEN"
    return svc


def confirm(view: BookView, *, expected_events: int | None = None) -> ClosePeriod:
    return ClosePeriod(
        expected_version=view.book.version,
        expected_edition=view.book.edition_id,
        expected_deliveries=tuple(h.delivery_id for h in view.book.deliveries),
        current_edition=view.current_edition,
        expected_events=view.book.events if expected_events is None else expected_events,
        expected_carry_events=view.carry_events,
        expected_cents=view.expected_close_cents,
        reason="逐项复核账面与到账净额",
    )


def adjust(svc: FinanceService, row: Position, accept: Side = "SALES") -> None:
    prop = svc.propose(
        MAKER,
        row.book_id,
        row.order_id,
        f"resolve-{row.order_id}-{row.version}",
        ProposeAdjustment(
            expected_version=row.version, accept=accept, reason="依据银行回单及订单复核差额"
        ),
    )
    svc.decide(CONTROLLER, row.book_id, prop.entity_id, "approve-" + prop.entity_id, APPROVE)
