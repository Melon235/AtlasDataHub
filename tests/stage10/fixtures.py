"""A real Data MCP app and a contract-checked Stage 13 local knowledge fixture."""

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass

import httpx
from anyio.from_thread import BlockingPortal
from fastapi.testclient import TestClient

from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.schemas.contracts import (
    ColumnMaskingRule,
    McpTargetAudience,
    Principal,
    SearchDomainDocsRequest,
)
from services.control_plane.schemas.reports import (
    DisputeInput,
    Month,
    Proposal,
    Review,
    VersionCheck,
)
from services.control_plane.seed import LocalQueryDataset
from services.control_plane.services.reports import ReportService
from services.control_plane.services.transactions import Factory
from services.data_mcp.executor import WarehouseReadOnlyExecutor
from services.data_mcp.server import create_data_mcp_app
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from tests.stage8.test_access import person
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_dual_mcp_clients import DATA, MINTER, RAG, evidence, frame, rag_payload
from tests.unit.test_repositories_uow import asset, audit, binding, domain, metric, policy, snapshot

MONTH = Month(domain_id="sales", region="east", period="2026-09", metric_code="revenue")
INPUT = DisputeInput(
    reason_code="REFUND_NOT_DEDUCTED", detail="Private order note", evidence_ref="voucher_3"
)
PROPOSE = Proposal(expected_version=2, recommendation="DEDUCT_REFUND", reason="核对当月退款")
CLAIM = VersionCheck(expected_version=1)
RELEASE = VersionCheck(expected_version=5)


def staff(name: str, *roles: str) -> Principal:
    return person(name, "east-reader", *roles)


PUBLISHER = staff("publisher", "report-publisher")
REVIEWER = staff("reviewer", "report-reviewer")
HANDLER = staff("agent", "report-handler")
EMPLOYEE = staff("employee")


class MonthlySales(LocalQueryDataset):
    def __init__(self) -> None:
        self.reads = 0

    def _populate(self, db: sqlite3.Connection) -> None:
        self.reads += 1
        db.execute("ATTACH DATABASE ':memory:' AS derived")
        db.execute(
            "CREATE TABLE derived.orders(amount numeric,refund_amount numeric,region text,report_month text)"
        )
        db.executemany(
            "INSERT INTO derived.orders VALUES(?,?,?,?)",
            [
                (120, 12, "east", "2026-09"),
                (80, 8, "east", "2026-09"),
                (150, 20, "east", "2026-08"),
                (300, 40, "west", "2026-09"),
            ],
        )


class Document:
    def __init__(self) -> None:
        self.item = evidence() | {
            "content": "现行公式：SUM(amount - refund_amount)",
            "content_hash": "d" * 64,
        }
        self.calls = 0

    def __call__(self, req: httpx.Request) -> httpx.Response:
        ctx = MINTER.verify_internal_mcp_token(
            req.headers["authorization"], expected_audience=McpTargetAudience.RAG_MCP
        )
        rpc = json.loads(req.content)
        assert rpc["params"]["name"] == "search_domain_docs"
        body = SearchDomainDocsRequest.model_validate(rpc["params"]["arguments"])
        assert body.trace_correlation.mcp_session_id == "mcp_" + ctx.trace_id
        assert (
            body.document_version_constraints
            and body.document_version_constraints.document_id == "doc"
        )
        self.calls += 1
        payload = rag_payload() | {"trace_id": ctx.trace_id, "evidence_items": [self.item]}
        return httpx.Response(200, json=frame(rpc["id"], payload))


def setup_policy(factory: Factory, table: str = "derived.orders", *, local: bool = True) -> None:
    asset_id = table.split(".")[-1]
    with factory() as tx:
        if local:
            tx.domains.create(domain())
            rules = tuple(
                ColumnMaskingRule(column_name=n, data_type=t)
                for n, t in (
                    ("region", "text"),
                    ("report_month", "text"),
                    ("amount", "numeric"),
                    ("refund_amount", "numeric"),
                )
            )
            tx.data_assets.create(asset().model_copy(update={"schema_columns": rules}))
            tx.asset_bindings.create(binding().model_copy(update={"masking_pushed_down": True}))
        tx.semantic_metrics.create(
            metric().model_copy(update={"target_derived_table": table, "unit": "CNY"}),
            audit=audit("metric_report"),
        )
        for region in ("east", "west"):
            tx.rbac_policies.create(
                policy().model_copy(
                    update={
                        "policy_id": region,
                        "principal_match": f"role:{region}-reader",
                        "row_filter_sql": f"region = '{region}'",
                        "allowed_assets": (asset_id,),
                        "denied_columns": (),
                    }
                ),
                audit=audit(region),
            )
        if local:
            tx.asset_quality_snapshots.append(snapshot())
        tx.commit()


@dataclass
class Scenario:
    service: ReportService
    docs: Document
    portal: BlockingPortal

    def publish(self) -> str:
        return self.portal.call(self.service.publish, PUBLISHER, "publish-key", MONTH).entity_id

    def prepare(self, report: str) -> str:
        ref = self.service.dispute(EMPLOYEE, report, 1, "submit-key", INPUT).entity_id
        self.service.handle(HANDLER, ref, "claim-key", CLAIM)
        self.service.handle(HANDLER, ref, "propose-key", PROPOSE)
        return ref

    def decision(self, ref: str) -> Review:
        observed = self.portal.call(self.service.evidence, REVIEWER, ref)
        return Review(
            expected_version=3,
            verdict="APPROVE",
            reason="根据现行制度扣除退款",
            evidence_digest=observed.digest,
        )

    def accept(self, ref: str) -> None:
        self.portal.call(self.service.decide, REVIEWER, ref, "review-key", self.decision(ref))

    def release(self, ref: str) -> None:
        self.portal.call(self.service.decide, PUBLISHER, ref, "release-key", RELEASE)


@contextmanager
def scenario(
    factory: Factory | None = None, warehouse: WarehouseReadOnlyExecutor | None = None
) -> Iterator[Scenario]:
    if factory is None:
        store = InMemoryControlPlaneStore()

        def memory() -> InMemoryControlPlaneUnitOfWork:
            return InMemoryControlPlaneUnitOfWork(store)

        factory = memory
        setup_policy(factory)
    docs = Document()
    app = create_data_mcp_app(
        AUTH, uow_factory=factory, warehouse_executor=warehouse or MonthlySales()
    )
    with TestClient(app) as host:
        assert host.portal
        data = DataMcpClient(DATA, MINTER, transport=httpx.ASGITransport(app=app))
        rag = AtlasRagMcpClient(RAG, MINTER, transport=httpx.MockTransport(docs))
        try:
            yield Scenario(ReportService(factory, lambda: (data, rag)), docs, host.portal)
        finally:
            host.portal.call(data.aclose)
            host.portal.call(rag.aclose)
