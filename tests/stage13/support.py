"""Real MCP adapters on a local order fixture with non-consecutive, positive identifiers."""

import secrets
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass

from services.control_plane.schemas.contracts import ColumnMaskingRule
from services.control_plane.schemas.exports import Export, RequestExport
from services.control_plane.seed import LocalQueryDataset
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.export_work import ExportWorker
from services.control_plane.services.exports import ExportService
from services.control_plane.services.transactions import Factory
from tests.stage10.fixtures import Scenario, scenario, staff
from tests.stage12.support import issue
from tests.unit.test_repositories_uow import audit

FINANCE = staff("reconciliation", "report-exporter")
REQUEST = RequestExport(purpose="RECONCILIATION")


class Orders(LocalQueryDataset):
    def __init__(self, count: int) -> None:
        self.count = count
        self.reads = 0

    def _populate(self, db: sqlite3.Connection) -> None:
        self.reads += 1
        db.execute("ATTACH DATABASE ':memory:' AS derived")
        db.execute(
            "CREATE TABLE derived.orders(order_id INTEGER, amount numeric,refund_amount numeric,region text,report_month text)"
        )
        db.executemany(
            "INSERT INTO derived.orders VALUES(?,?,?,?,?)",
            ((n * 3, 12, 2, "east", "2026-09") for n in range(1, self.count + 1)),
        )
        db.executemany(
            "INSERT INTO derived.orders VALUES(?,?,?,?,?)",
            [(1, 111, 3, "west", "2026-09"), (2, 222, 4, "east", "2026-08")],
        )


@dataclass
class Exports:
    core: Scenario
    service: ExportService
    cipher: ExportCipher
    auth: str
    report: str
    orders: Orders

    @property
    def factory(self) -> Factory:
        return self.service.factory

    def submit(self) -> str:
        return self.service.request(FINANCE, self.report, 1, "closing-a", REQUEST).entity_id

    def row(self, ref: str) -> Export:
        with self.factory() as tx:
            return tx.records.get(Export, ref)

    def worker(self) -> ExportWorker:
        return ExportWorker(self.factory, self.core.service.clients()[0], self.cipher)

    def tick(self) -> bool:
        return self.core.portal.call(self.worker().tick)

    def drain(self) -> None:
        for _ in range(20):
            if not self.tick():
                return
        raise AssertionError("Export did not finish")


@contextmanager
def exports(
    count: int = 2003, *, key: bytes | None = None, hide_key: bool = False
) -> Iterator[Exports]:
    driver = Orders(count)
    with scenario(warehouse=driver) as case:
        f = case.service.factory
        with f() as tx:
            asset = tx.data_assets.get_by_id("orders")
            id_column = ColumnMaskingRule(column_name="order_id", data_type="bigint")
            tx.data_assets.upsert(
                asset.model_copy(update={"schema_columns": (*asset.schema_columns, id_column)}),
                audit=audit("order_key"),
            )
            if hide_key:
                grant = tx.rbac_policies.get_by_id("east")
                tx.rbac_policies.upsert(
                    grant.model_copy(update={"denied_columns": ("order_id",)}),
                    audit=audit("hide_order_key"),
                )
            tx.commit()
        auth = issue(f, FINANCE)
        cipher = ExportCipher(key or secrets.token_bytes(32))
        yield Exports(case, ExportService(f, lambda: cipher), cipher, auth, case.publish(), driver)
