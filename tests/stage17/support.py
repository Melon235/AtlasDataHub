from collections.abc import Iterable

from services.control_plane.schemas.deliveries import Declaration, Delivery, PartStamp
from services.control_plane.schemas.finance import Book, SettlementBatch, Source
from services.control_plane.schemas.reports import VersionCheck
from services.control_plane.services.deliveries import DeliveryService
from services.control_plane.services.delivery_digest import fold, period_end, stamp
from services.control_plane.services.transactions import Factory
from tests.stage10.fixtures import staff
from tests.stage12.support import issue
from tests.stage15.support import ERP, MAKER

ISSUER = staff("cash-control", "report-exporter", "settlement-manifest:erp")
BANK_ISSUER = staff("bank-control", "report-exporter", "settlement-manifest:bank")
BANK = staff("bank-sender", "report-exporter", "settlement:bank")
SEAL = VersionCheck(expected_version=1)


def declaration(
    book: Book,
    batches: Iterable[SettlementBatch],
    *,
    source: Source = "ERP",
    previous: Delivery | None = None,
) -> Declaration:
    n = 0

    def parts() -> Iterable[PartStamp]:
        nonlocal n
        for n, batch in enumerate(batches, 1):
            assert batch.source == source
            yield stamp(n, batch)

    digest, totals = fold(parts())
    revision = previous.declaration.revision + 1 if previous else 1
    return Declaration(
        source=source,
        period=book.month.period,
        edition_id=book.edition_id,
        revision=revision,
        previous=previous.record_id if previous else None,
        reference=f"journal-{book.month.period}-{source}-{revision}",
        cutoff=period_end(book.month.period),
        parts=n,
        expected=totals,
        digest=digest,
        expected_version=book.version,
        reason="根据独立财务回单交付清单复核",
    )


def intake(factory: Factory) -> DeliveryService:
    for p in (ERP, ISSUER, MAKER):
        issue(factory, p)
    return DeliveryService(factory)


def deliver(service: DeliveryService, book: Book, *batches: SettlementBatch) -> str:
    ref = book.record_id
    plan = declaration(book, batches)
    uid = service.declare(ISSUER, ref, "plan-" + ref, plan).entity_id
    for n, batch in enumerate(batches, 1):
        service.accept(ERP, ref, uid, n, f"upload-{ref}-{n}", batch)
    service.seal(ISSUER, ref, uid, "seal-" + ref, SEAL)
    return uid
