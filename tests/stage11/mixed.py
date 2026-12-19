"""Two API processes, each with its own data server lifespan and database pools."""

import asyncio
import json
import multiprocessing
import os
import re
import secrets
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from decimal import Decimal
from functools import partial
from threading import Barrier
from time import perf_counter
from uuid import uuid4

import httpx
import psycopg

from benchmarks.business_load import Burst, Observation, PoolProbe
from services.assistant.llm_adapter import OpenAiCompatibleLlmConfig, OpenAiCompatibleSynthesizer
from services.assistant.service import AssistantOrchestrationService
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.database import ControlPool
from services.control_plane.main import create_control_plane_app
from services.control_plane.services.reports import ReportService
from services.data_mcp.catalog import verify_publications
from services.data_mcp.executor import PostgresWarehouseReadOnlyExecutor, WarehouseConnection
from services.data_mcp.server import create_data_mcp_app
from services.data_mcp.shared_cache import RedisConnection, RedisSqlCache
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.fanout import DualMcpFanOutCoordinator
from tests.stage5a.test_assistant import _lifespan
from tests.stage10.fixtures import Document, staff
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_dual_mcp_clients import DATA, MINTER, RAG

WAVES = (10, 20, 50, 100)
_gate: Barrier


@dataclass(frozen=True, repr=False)
class Plan:
    report: str
    table: str
    namespace: str
    key: bytes


def _safe_reason(value: object) -> str:
    if isinstance(value, str) and re.fullmatch("[A-Z_]{2,56}", value):
        return value
    return "UNEXPECTED_RESULT"


def _init(gate: Barrier) -> None:
    global _gate
    _gate = gate


async def _lifetimes(plan: Plan, slot: int, api: ControlPool, mcp: ControlPool) -> list[Burst]:
    reports_pool, sql_pool = PoolProbe(api.uow), PoolProbe(mcp.uow)
    sessions = SharedSessions(api.uow, lambda: MINTER)
    reads = 0
    calls = 0

    def connect() -> WarehouseConnection:
        nonlocal reads
        client = psycopg.connect(
            os.environ["ATLAS_INTEGRATION_WAREHOUSE_RO_DSN"], connect_timeout=5
        )
        reads += 1
        return client

    warehouse = PostgresWarehouseReadOnlyExecutor(
        connect, verify_publications=partial(verify_publications, sql_pool.uow)
    )
    url = (
        "redis://"
        + os.environ["ATLAS_INTEGRATION_REDIS_HOST"]
        + ":"
        + os.environ["ATLAS_INTEGRATION_REDIS_PORT"]
    )
    cache = RedisSqlCache(RedisConnection(url), plan.key, plan.namespace)
    data_app = create_data_mcp_app(
        AUTH, uow_factory=sql_pool.uow, warehouse_executor=warehouse, sql_cache=cache
    )
    cfg = OpenAiCompatibleLlmConfig(
        enabled=True, endpoint_url="http://127.0.0.1/completions", model="local-test"
    )

    async def provider(req: httpx.Request) -> httpx.Response:
        nonlocal calls
        assert req.headers["X-Client-Request-Id"]
        calls += 1
        await asyncio.sleep(0.08)
        response = json.dumps({"answer_markdown": "请按制度 L1 核对。", "web_invoked": False})
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": response}}], "usage": {"total_tokens": 37}},
        )

    results = []
    async with (
        _lifespan(data_app),
        DataMcpClient(DATA, MINTER, transport=httpx.ASGITransport(app=data_app)) as data,
        AtlasRagMcpClient(RAG, MINTER, transport=httpx.MockTransport(Document())) as rag,
    ):
        model = OpenAiCompatibleSynthesizer(cfg, transport=httpx.MockTransport(provider))
        assistant = AssistantOrchestrationService(
            DualMcpFanOutCoordinator(data, rag), data, reports_pool.uow, model
        )
        reports = ReportService(reports_pool.uow, lambda: (data, rag))
        app = create_control_plane_app(
            AUTH,
            reports_pool.uow,
            shared_sessions=True,
            assistant_service=assistant,
            report_service=reports,
            llm_config=cfg,
        )
        async with (
            _lifespan(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://local/api/v1/"
            ) as client,
        ):

            async def run(index: int, token: str) -> Observation:
                headers = {"Authorization": "Bearer " + token}
                if index % 5:
                    start = perf_counter()
                    response = await client.get(f"reports/{plan.report}", headers=headers)
                    ms = round(1000 * (perf_counter() - start))
                    body = response.json()
                    ok = (
                        response.status_code == 200
                        and body.get("amount_cents") == 20000
                        and body.get("sequence") == 1
                    )
                    return Observation(
                        "report",
                        response.status_code,
                        ms,
                        ok,
                        _safe_reason(body.get("reason_code")),
                    )
                period, expected = ("2026-09", 200) if index % 2 else ("2026-08", 150)
                # Alternate both time windows across both processes.
                if index // 10 % 2:
                    period, expected = ("2026-08", 150) if expected == 200 else ("2026-09", 200)
                payload = {
                    "question": "本期销售额",
                    "metric_code": "revenue",
                    "metric_domain_id": "sales",
                    "sql_override": f"SELECT SUM(amount) AS value FROM {plan.table} WHERE report_month = '{period}'",
                }
                start = perf_counter()
                response = await client.post("assistant/query", json=payload, headers=headers)
                ms = round(1000 * (perf_counter() - start))
                body = response.json()
                panel = body.get("sql_panel") or {}
                ok = (
                    response.status_code == 200
                    and body.get("status") == "OK"
                    and body.get("synthesizer_mode") == "api"
                    and Decimal(str(panel["rows"][0][0])) == expected
                )
                return Observation(
                    "query",
                    response.status_code,
                    ms,
                    ok,
                    _safe_reason(
                        body.get("reason_code") or body.get("boundary_notice") or body.get("status")
                    ),
                )

            for n in WAVES:
                tokens = [
                    (i, sessions.issue(staff(f"mix_{n}_{i}")).access_token)
                    for i in range(slot, n, 2)
                ]
                reads = calls = reports_pool.peak = sql_pool.peak = 0
                reports_pool.conflicts = sql_pool.conflicts = 0
                before = reports.readers.wait_seconds_total
                _gate.wait()
                start = perf_counter()
                rows = await asyncio.gather(*(run(i, t) for i, t in tokens))
                end = perf_counter()
                results.append(
                    Burst(
                        os.getpid(),
                        start,
                        end,
                        tuple(rows),
                        reports_pool.peak,
                        sql_pool.peak,
                        reads,
                        calls,
                        round(1000 * (reports.readers.wait_seconds_total - before)),
                        reports_pool.conflicts + sql_pool.conflicts,
                    )
                )
                _gate.wait()
    return results


def _process(plan: Plan, slot: int) -> list[Burst]:
    # Hold the original 100-request, 80/20 burst constant across two child processes.
    # The separate capacity suite exercises tighter admission limits and reports 429s.
    os.environ.update(
        ATLAS_HTTP_INFLIGHT=str(max(WAVES) // 2), ATLAS_QUERY_INFLIGHT=str(max(WAVES) // 10)
    )
    dsn = os.environ["CONTROL_PLANE_POSTGRES_DSN"]
    api, mcp = ControlPool(dsn), ControlPool(dsn)
    api.open()
    mcp.open()
    try:
        return asyncio.run(_lifetimes(plan, slot, api, mcp))
    except BaseException:
        _gate.abort()
        raise
    finally:
        mcp.close()
        api.close()


def run_bursts(report: str, table: str) -> list[list[Burst]]:
    plan = Plan(report, table, "mix_" + uuid4().hex, secrets.token_bytes(32))
    ctx = multiprocessing.get_context("spawn")
    gate = ctx.Barrier(2, timeout=45)
    with ProcessPoolExecutor(2, mp_context=ctx, initializer=_init, initargs=(gate,)) as pool:
        parts = list(pool.map(_process, (plan, plan), (0, 1), timeout=150))
    return [list(wave) for wave in zip(*parts, strict=True)]
