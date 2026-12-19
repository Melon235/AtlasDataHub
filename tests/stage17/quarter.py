"""Shared workload for the synchronous and manifest-based quarter runs."""

import math
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from time import perf_counter

import psycopg

from services.control_plane.schemas.exports import Export
from services.control_plane.schemas.finance import LoadOrders, Payment, SettlementBatch, StartBook
from services.control_plane.services.export_work import ExportWorker
from services.control_plane.services.exports import ExportService
from services.control_plane.services.finance import FinanceService
from tests.stage10.fixtures import MONTH, PUBLISHER, Scenario, staff
from tests.stage12.support import issue
from tests.stage13.support import REQUEST
from tests.stage15.support import CONTROLLER, ERP, confirm, event

Log = Callable[[str], None]


def summary(samples: list[float]) -> str:
    values = sorted(samples)
    return " ".join(
        f"p{q}_ms={1000 * values[math.ceil(q * len(values) / 100) - 1]:.2f}" for q in (50, 95, 99)
    )


@dataclass(frozen=True)
class PeriodInput:
    month: int
    orders: int

    @property
    def parts(self) -> int:
        return (self.orders + 99) // 100

    def batches(self) -> Iterator[SettlementBatch]:
        # Independent generator. No read access to sales files, balances or postings.
        base = (9 - self.month) * self.orders
        for start in range(0, self.orders, 100):
            entries: list[Payment] = []
            for i in range(base + start + 1, base + min(self.orders, start + 100) + 1):
                entries.extend(
                    (
                        event(3 * i, 1200, f"received-{i}", month=self.month),
                        event(3 * i, 200, f"returned-{i}", refund=True, month=self.month),
                    )
                )
            yield SettlementBatch(source="ERP", entries=tuple(entries))

    def prepare(self, case: Scenario, svc: FinanceService, log: Log) -> str:
        supplier = staff(f"sales-loader-{self.month}", "report-exporter", "finance-analyst")
        month = MONTH.model_copy(update={"period": f"2026-0{self.month}"})
        ref = case.portal.call(
            case.service.publish, PUBLISHER, f"publish-{self.month}", month
        ).entity_id
        issue(svc.factory, supplier)
        start = perf_counter()
        file = (
            ExportService(svc.factory, svc.cipher)
            .request(supplier, ref, 1, "quarter-export", REQUEST)
            .entity_id
        )
        worker = ExportWorker(svc.factory, case.service.clients()[0], svc.cipher())
        pages = (self.orders + 999) // 1000
        for _ in range(pages + 3):
            if not case.portal.call(worker.tick):
                break
        with svc.factory() as tx:
            export = tx.records.get(Export, file)
            assert (export.state, export.parts, export.rows_written) == (
                "READY",
                pages,
                self.orders,
            )
        exported = perf_counter()
        log(f"month={self.month} export_s={exported - start:.2f} pages={pages}")
        result = svc.start(supplier, "quarter-start", StartBook(export_id=file))
        for i in range(pages):
            result = svc.load(
                supplier,
                ref,
                f"quarter-page-{i}",
                LoadOrders(expected_version=result.entity_version, export_id=file),
            )
        book = svc.get(CONTROLLER, ref).book
        assert (book.orders, book.unresolved, book.gross, book.refunds, book.state) == (
            self.orders,
            self.orders,
            1200 * self.orders,
            200 * self.orders,
            "OPEN",
        )
        log(f"month={self.month} load_s={perf_counter() - exported:.2f} orders={self.orders}")
        return ref

    def synchronous(self, svc: FinanceService, ref: str, log: Log) -> None:
        times = []
        start = perf_counter()
        for n, batch in enumerate(self.batches(), 1):
            t = perf_counter()
            assert not svc.ingest(ERP, ref, f"cash-{self.month}-{n}", batch).replayed
            times.append(perf_counter() - t)
            if n % 2000 == 0:
                log(f"month={self.month} sync_batches={n} elapsed_s={perf_counter() - start:.2f}")
        log(f"month={self.month} sync_s={perf_counter() - start:.2f} {summary(times)}")

    def finish(self, svc: FinanceService, ref: str) -> None:
        view = svc.get(CONTROLLER, ref)
        assert (
            view.book.events,
            view.book.unresolved,
            view.book.adjusted,
            view.book.payments,
            view.book.returned,
        ) == (2 * self.orders, 0, 0, 1200 * self.orders, 200 * self.orders)
        svc.close(CONTROLLER, ref, f"quarter-close-{self.month}", confirm(view))
        receipt = svc.closing(CONTROLLER, ref, 1)
        assert receipt.snapshot.book.state == "CLOSED"
        assert receipt.snapshot.expected_close_cents == 1000 * self.orders


def verify_quarter(dsn: str, orders: int) -> None:
    # Independent evidence in the disposable control DB, outside the timed write path.
    with psycopg.connect(dsn) as con:
        assert con.execute("""
            SELECT count(*), count(DISTINCT entry->>'event_id'), count(DISTINCT book_id),
                   sum((entry->>'amount_cents')::bigint) FILTER (WHERE entry->>'kind'='PAYMENT'),
                   sum((entry->>'amount_cents')::bigint) FILTER (WHERE entry->>'kind'='REFUND')
            FROM finance_postings
        """).fetchone() == (6 * orders, 6 * orders, 3, 3600 * orders, 600 * orders)
        assert con.execute("""
            SELECT count(*),count(DISTINCT order_id),sum(gross-refunds),sum(payments-returned),
                   count(*) FILTER (WHERE state<>'MATCHED' OR payment_count<>1 OR gross<>payments OR refunds<>returned)
            FROM finance_positions
        """).fetchone() == (3 * orders, 3 * orders, 3000 * orders, 3000 * orders, 0)
        assert con.execute("SELECT count(*) FROM finance_closings").fetchone() == (3,)
