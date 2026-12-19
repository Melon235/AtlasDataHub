"""Common access and completeness checks for book commands and delivery workers."""

import os

from services.control_plane.repositories.errors import EntityConflictError, PersistenceError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.deliveries import Delivery
from services.control_plane.schemas.finance import (
    Book,
    ClosePeriod,
    DeliveryHead,
    SettlementBatch,
    Source,
)
from services.control_plane.services.commands import tenant
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.export_policy import ExportScope, authorize_ledger

MAKER = "finance-analyst"
CONTROLLER = "finance-controller"
READERS = {MAKER, CONTROLLER}


def configured_sources() -> tuple[Source, ...]:
    """The deployment, never an upload or close request, sets the required sources."""
    match os.environ.get("ATLAS_SETTLEMENT_SOURCES", "ERP"):
        case "ERP":
            return ("ERP",)
        case "BANK":
            return ("BANK",)
        case "BANK,ERP" | "ERP,BANK":
            return ("BANK", "ERP")
        case _:
            raise ValueError("Invalid required settlement sources")


def role(p: Principal, roles: set[str]) -> None:
    tenant(p)
    if not roles.intersection(p.roles):
        raise AuthorizationDeniedError


def access(tx: Tx, p: Principal, ref: str) -> tuple[Book, ExportScope]:
    book = tx.records.get(Book, ref)
    if tenant(p) != book.tenant or book.domain_id not in p.authorized_domains:
        raise AuthorizationDeniedError
    scope = authorize_ledger(tx, p, ref, book.edition_id)
    if scope.report.month != book.month:
        raise AuthorizationDeniedError
    return book, scope


def check_binding(book: Book, row: Delivery) -> None:
    d = row.declaration
    if (
        row.book_id != book.record_id
        or row.tenant != book.tenant
        or d.period != book.month.period
        or d.edition_id != book.edition_id
        or d.source not in book.required_sources
    ):
        raise AuthorizationDeniedError


def head_of(row: Delivery) -> DeliveryHead:
    d = row.declaration
    return DeliveryHead(
        source=d.source, delivery_id=row.record_id, revision=d.revision, digest=d.digest
    )


def active(book: Book, row: Delivery) -> None:
    check_binding(book, row)
    if head_of(row) not in book.deliveries or row.state == "SUPERSEDED":
        raise EntityConflictError


def verify_delivery(tx: Tx, book: Book, body: ClosePeriod) -> None:
    if tuple(h.delivery_id for h in book.deliveries) != body.expected_deliveries or {
        h.source for h in book.deliveries
    } != set(book.required_sources):
        raise EntityConflictError
    if not book.required_sources:
        return
    paid = returned = events = 0
    for head in book.deliveries:
        row = tx.records.shared(Delivery, head.delivery_id)
        active(book, row)
        if row.state != "POSTED":
            raise EntityConflictError
        paid += row.posted.payments
        returned += row.posted.returned
        events += row.posted.events
    if (events, paid, returned) != (book.events, book.payments, book.returned):
        raise PersistenceError("Journal does not match verified source totals")


def allow_synchronous(tx: Tx, book: Book, batch: SettlementBatch) -> None:
    # Pre-migration books retain their original contract. New books admit only
    # genuinely subsequent refunds on this path, never unmanifested current cash.
    if not book.required_sources:
        return
    if book.state != "CLOSED" or batch.source not in book.required_sources:
        raise EntityConflictError
    head = next(h for h in book.deliveries if h.source == batch.source)
    row = tx.records.shared(Delivery, head.delivery_id)
    active(book, row)
    if row.state != "POSTED" or any(
        e.kind != "REFUND" or e.occurred_at <= row.declaration.cutoff for e in batch.entries
    ):
        raise EntityConflictError
