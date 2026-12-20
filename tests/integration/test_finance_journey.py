"""Follow an approved report through close, carry-forward and revocation."""

import asyncio
import hashlib
import json
import os
import secrets
from collections.abc import Callable
from decimal import Decimal
from time import perf_counter
from typing import Any
from uuid import uuid4

import httpx
import pytest

from services.assistant.llm_adapter import OpenAiCompatibleLlmConfig, OpenAiCompatibleSynthesizer
from services.assistant.service import AssistantOrchestrationService
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.database import ControlPool, control_uow
from services.control_plane.main import create_control_plane_app
from services.control_plane.schemas.contracts import ClearanceLevel, Principal
from services.control_plane.services.delivery_work import DeliveryWorker
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.export_work import ExportWorker
from services.control_plane.services.jobs import JobService
from services.control_plane.services.report_schedule import SubscriptionScheduler
from services.control_plane.services.reports import ReportService
from services.data_mcp.executor import WarehouseReadOnlyExecutor
from services.data_mcp.server import create_data_mcp_app
from services.data_mcp.shared_cache import RedisConnection, RedisSqlCache
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.fanout import DualMcpFanOutCoordinator
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_monthly_reporting import publish_data
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.stage5a.test_assistant import _lifespan
from tests.stage8.test_access import COMPLIANCE, MANAGER, person
from tests.stage10.fixtures import (
    CLAIM,
    HANDLER,
    INPUT,
    MONTH,
    PROPOSE,
    PUBLISHER,
    RELEASE,
    REVIEWER,
    Document,
)
from tests.stage11.test_quota import ADMIN
from tests.stage18.permissions import settlement_dsn as settlement_dsn
from tests.stage19.close import ACTORS, Journey
from tests.stage19.journal import SalesMonth
from tests.stage19.reconcile import check_effects
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_dual_mcp_clients import DATA, MINTER, RAG
from tests.unit.test_repositories_uow import audit, policy


def drain() -> None:
    worker = JobService(control_uow)
    scheduler = SubscriptionScheduler(control_uow)
    for _ in range(20):
        scheduled = scheduler.tick()
        if not worker.tick() and not scheduled:
            return
    raise AssertionError("Unexpected workflow backlog")


@pytest.mark.integration
def test_finance_journey(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    settlement_dsn: str,
    isolated: tuple[str, str],
    pytestconfig: pytest.Config,
) -> None:
    monkeypatch.setenv("ATLAS_EXPORT_KEY_HEX", secrets.token_hex(32))
    monkeypatch.setenv("ATLAS_SETTLEMENT_SOURCES", "ERP,BANK")
    sales = SalesMonth(int(os.environ.get("ATLAS_TEST_JOURNEY_ORDERS", "2")))
    parts = int(os.environ.get("ATLAS_TEST_JOURNEY_PARTS", "4"))
    reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")

    def log(line: str) -> None:
        if reporter:
            reporter.write_line("journey " + line)

    start = perf_counter()
    warehouse = publish_data(resource, pipeline, env, orders=sales.orders)
    pool = ControlPool(settlement_dsn, size=1)
    pool.open()
    try:
        worker = DeliveryWorker(pool.uow, max_parts=parts)
        log(f"orders={sales.orders} actors={8 + len(ACTORS)} worker_max_parts={parts}")
        asyncio.run(_reconcile(warehouse, pipeline, env, sales, worker, log))
        end = perf_counter()
        check_effects(isolated[0], sales)
        log(
            f"receipts={2 * sales.parts} late_events=1 independently_checked_s={perf_counter() - end:.3f}"
        )
        log(
            f"verified_orders={sales.orders} verified_events={sales.orders * 2} total_s={end - start:.3f}"
        )
    finally:
        pool.close()


async def _reconcile(
    warehouse: WarehouseReadOnlyExecutor,
    pipeline: Pipeline,
    env: dict[str, str],
    sales: SalesMonth,
    consumer: DeliveryWorker,
    log: Callable[[str], None],
) -> None:
    owner = person("asset_manager", "asset-owner:" + pipeline.asset.asset_id)
    employee = person("finance_reconciliation", "report-exporter", "finance-analyst")
    with control_uow() as tx:
        template = policy().model_copy(
            update={
                "policy_id": "temporary_refunds",
                "principal_match": "requestable:east",
                "max_clearance": ClearanceLevel.CONFIDENTIAL,
                "allowed_assets": (pipeline.asset.asset_id,),
                "row_filter_sql": "region = 'east'",
                "denied_columns": (),
            }
        )
        tx.rbac_policies.create(template, audit=audit("create_template"))
        tx.commit()
    sessions = SharedSessions(control_uow, lambda: MINTER)
    actors = [employee, MANAGER, owner, COMPLIANCE, ADMIN, HANDLER, PUBLISHER, REVIEWER, *ACTORS]
    assert len({p.principal_id for p in actors}) == len(actors) == 13
    auth = {
        p.principal_id: {"Authorization": "Bearer " + sessions.issue(p).access_token}
        for p in actors
    }
    url = "redis://" + env["REDIS_HOST"] + ":" + env["REDIS_PORT"]
    cache = RedisSqlCache(RedisConnection(url), secrets.token_bytes(32), "billing_" + uuid4().hex)
    app = create_data_mcp_app(
        AUTH, uow_factory=control_uow, warehouse_executor=warehouse, sql_cache=cache
    )
    cfg = OpenAiCompatibleLlmConfig(
        enabled=True, endpoint_url="http://127.0.0.1/completions", model="local-test"
    )
    calls = []

    def provider(req: httpx.Request) -> httpx.Response:
        calls.append(req.headers["X-Client-Request-Id"])
        answer = json.dumps({"answer_markdown": "请复核退款口径，依据 L1。", "web_invoked": False})
        return httpx.Response(
            200, json={"usage": {"total_tokens": 67}, "choices": [{"message": {"content": answer}}]}
        )

    async with (
        _lifespan(app),
        DataMcpClient(DATA, MINTER, transport=httpx.ASGITransport(app=app)) as data,
        AtlasRagMcpClient(RAG, MINTER, transport=httpx.MockTransport(Document())) as rag,
    ):
        assistant = AssistantOrchestrationService(
            DualMcpFanOutCoordinator(data, rag),
            data,
            control_uow,
            OpenAiCompatibleSynthesizer(cfg, transport=httpx.MockTransport(provider)),
        )
        reports = ReportService(control_uow, lambda: (data, rag))
        api = create_control_plane_app(
            AUTH,
            control_uow,
            shared_sessions=True,
            assistant_service=assistant,
            report_service=reports,
            llm_config=cfg,
        )
        async with (
            _lifespan(api),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=api), base_url="http://local/api/v1/"
            ) as client,
        ):

            async def write(
                p: Principal, path: str, body: dict[str, Any], code: int = 200
            ) -> dict[str, Any]:
                resp = await client.post(
                    path, headers=auth[p.principal_id] | {"Idempotency-Key": uuid4().hex}, json=body
                )
                assert resp.status_code == code
                payload: dict[str, Any] = resp.json()
                return payload

            async def read(path: str, code: int = 200, p: Principal = employee) -> Any:
                resp = await client.get(path, headers=auth[p.principal_id])
                assert resp.status_code == code
                return resp.json()

            await write(
                ADMIN,
                "ai/quota",
                {
                    "expected_version": 0,
                    "limits": {"user_tokens": 100000, "department_tokens": 200000},
                },
            )
            report = (
                "reports/" + (await write(PUBLISHER, "reports", MONTH.model_dump()))["entity_id"]
            )
            await read(report, 403)
            purpose = {"purpose": "RECONCILIATION"}
            await write(employee, report + "/versions/1/exports", purpose, 403)
            grant = (
                "access/requests/"
                + (
                    await write(
                        employee,
                        "access/requests",
                        {
                            "policy_id": template.policy_id,
                            "duration_seconds": 3600,
                            "reason": "核对华东退货冲减",
                        },
                    )
                )["entity_id"]
            )
            for version, approver in enumerate((MANAGER, owner, COMPLIANCE), 1):
                await write(
                    approver,
                    grant + "/decisions",
                    {"expected_version": version, "action": "APPROVE", "reason": "核对范围及用途"},
                )
            assert (await read(grant))["state"] == "ACTIVE"
            assert (await read(report))["amount_cents"] == sales.gross
            log(f"approvals=3 grant=ACTIVE before_cents={sales.gross}")
            await write(employee, report + "/subscriptions", {"frequency": "PUBLISHED"})
            ask = {
                "question": "九月销售额和制度口径",
                "metric_domain_id": "sales",
                "metric_code": "revenue",
                "sql_override": f"SELECT SUM(amount) AS value FROM {pipeline.live} WHERE report_month = '2026-09'",
            }
            result = await write(employee, "assistant/query", ask)
            assert (
                result["status"] == "OK"
                and Decimal(str(result["sql_panel"]["rows"][0][0])) * 100 == sales.gross
            )
            assert result["conflict_alerts"] and not result["web_invoked"] and len(calls) == 1
            assert (await read("ai/usage"))["user_spent"] == 67
            ticket = (
                "disputes/"
                + (await write(employee, report + "/versions/1/disputes", INPUT.model_dump()))[
                    "entity_id"
                ]
            )
            await write(HANDLER, ticket + "/claim", CLAIM.model_dump())
            await write(HANDLER, ticket + "/proposal", PROPOSE.model_dump())
            proof = await read(ticket + "/evidence", p=REVIEWER)
            await write(
                REVIEWER,
                ticket + "/decisions",
                {
                    "expected_version": 3,
                    "verdict": "APPROVE",
                    "reason": "退款应扣除",
                    "evidence_digest": proof["digest"],
                },
            )
            await asyncio.to_thread(drain)
            assert (await read(ticket))["state"] == "READY"
            assert (await read(report))["amount_cents"] == sales.gross
            await write(PUBLISHER, ticket + "/release", RELEASE.model_dump())
            await asyncio.to_thread(drain)
            assert (await read(ticket))["state"] == "RESOLVED"
            assert (await read(report))["amount_cents"] == sales.net
            assert (await read(report + "/versions/1"))["amount_cents"] == sales.gross
            log(f"ticket=RESOLVED versions=2 corrected_cents={sales.net}")
            assert (
                sum(n["kind"] == "REPORT_NOTICE" for n in await read("notices?domain=sales")) == 1
            )
            (delivery,) = [
                n for n in await read("notices?domain=sales") if n["kind"] == "REPORT_DELIVERY"
            ]
            notice = "report-deliveries/" + delivery["record_id"]
            assert (await read(notice))["edition"]["amount_cents"] == sales.net
            await write(employee, notice + "/ack", {})
            assert (await read(notice))["acknowledged"]
            export = await write(employee, report + "/versions/2/exports", purpose, 202)
            file = "exports/" + export["entity_id"] + "/file"
            worker = ExportWorker(control_uow, data, ExportCipher.from_env(AUTH))
            for _ in range(sales.pages + 1):
                assert await worker.tick()
            response = await client.get(file, headers=auth[employee.principal_id])
            assert response.status_code == 200
            assert hashlib.sha256(response.content).hexdigest() == sales.export_hash()
            assert response.content.count(b"\r\n") == sales.orders + 1
            log(f"acknowledged=1 exported={sales.orders} file_verified=1")
            book, manifest = await Journey(client, auth, employee, consumer, sales, log).run(
                export["entity_id"]
            )
            assert book.endswith(report.split("/")[-1])
            protected = (
                book,
                book + "/closings/1",
                book + "/orders/1",
                book + "/postings?order_id=2",
                manifest,
                manifest + "/parts/1/receipt",
            )
            for route in protected:
                await read(route)
            journal = await read(book + "/postings?order_id=2")
            assert len(journal) == 3
            (late,) = [r for r in journal if r["entry"]["event_id"] == "late-bank-return"]
            assert late["period"] == "2026-10" and late["entry"]["amount_cents"] == 50
            await write(
                owner,
                grant + "/decisions",
                {"expected_version": 4, "action": "REVOKE", "reason": "核对完成"},
            )
            await read(report + "/versions/1", 403)
            await read(notice, 403)
            await read(file, 403)
            denied = await client.get(
                file, headers=auth[employee.principal_id] | {"Range": "bytes=0-20"}
            )
            assert denied.status_code == 403 and "content-range" not in denied.headers
            await read(report, 403)
            for route in protected:
                await read(route, 403)
            assert (await write(employee, "assistant/query", ask))["status"] == "DENIED"
            log("revoke=OK reports=403 files=403 ledger=403 receipt=403 model_calls=1")
            assert len(calls) == 1 and (await read("ai/usage"))["user_spent"] == 67
