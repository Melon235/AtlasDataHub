"""Offline document drift, breaker races and structured cancellation at both MCP boundaries."""

import asyncio
import json
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from time import monotonic
from typing import Any

import httpx
import pytest
import sqlglot
from fastapi.testclient import TestClient
from pydantic import ValidationError

from scripts.check_import_boundaries import check_repository
from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    LocalEvidenceItem,
    SearchDomainDocsResponse,
)
from services.control_plane.services import conflict_detector
from services.control_plane.services.conflict_detector import (
    detect_metric_conflicts,
    evaluate_metric_evidence,
)
from services.control_plane.services.errors import AuthorizationDeniedError
from services.data_mcp.server import create_data_mcp_app
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.fanout import (
    BranchCircuitBreaker,
    DualMcpFanOutConfig,
    DualMcpFanOutCoordinator,
    DualMcpFanOutRequest,
    DualMcpFanOutResult,
)
from services.mcp_clients.transport import McpTimeoutError
from tests.unit.test_data_mcp_concurrency import Harness
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_dual_mcp_clients import (
    ALICE,
    DATA,
    MINTER,
    RAG,
    TRACE,
    RagPeer,
    evidence,
    frame,
    rag_payload,
)
from tests.unit.test_repositories_uow import audit, metric

STAMP = datetime(2026, 12, 7, 12, tzinfo=timezone(timedelta(hours=8)))


def item(content: str, **changes: Any) -> LocalEvidenceItem:
    return LocalEvidenceItem.model_validate(evidence() | {"content": content} | changes)


@pytest.mark.parametrize(
    "changes",
    [
        {"document_id": "other"},
        {"domain_id": "hr"},
        {"revision_id": "r1", "content_hash": "12345678"},
    ],
)
def test_fast_path_skips_formula_parse(
    monkeypatch: pytest.MonkeyPatch, changes: dict[str, str]
) -> None:
    def forbidden(src: str) -> None:
        pytest.fail("Phase 1 should short-circuit before parsing")

    monkeypatch.setattr(conflict_detector, "_formula", forbidden)
    assert (
        evaluate_metric_evidence(metric(), item("SUM(amount)", **changes), trace_id=TRACE) is None
    )


@pytest.mark.parametrize(
    ("db", "unit", "doc", "severity"),
    [
        ("sum(amount)", "CNY", "规范 `revenue` 的公式：`(( SUM((AMOUNT)) ))`", "LOW"),
        ("sum(amount)", None, "```sql\n SELECT Sum(AMOUNT) \n```", "LOW"),
        ("sum(amount)", None, "Formula: SUM(amount - refund_amount)", "CRITICAL"),
        ("sum(amount)", None, "公式：`SUM(amount)` - refund_amount", "CRITICAL"),
        ("sum(amount)", None, "Formula: `SUM(amount)`\n - refund_amount", "CRITICAL"),
        ("sum(amount)", None, "Formula: `SUM(amount)`\nLifecycle: `retired`", "CRITICAL"),
        ("sum(amount)", "CNY", "Formula: SUM(amount)\nCurrency changed from CNY to USD", "MEDIUM"),
        ("sum(amount - (0 - refund))", None, "SQL: sum(amount - (0 - refund))\n扣除退款", "HIGH"),
        (
            "sum(amount - refund + refund)",
            None,
            "SQL: sum(amount - refund + refund)\n扣除退款",
            "HIGH",
        ),
        ("sum(amount)", None, "```sql\nSUM(amount)", "MEDIUM"),
        ("sum(amount)", None, "使用 AVG(amount)。", "CRITICAL"),
        ("sum(amount)", None, "COUNT(DISTINCT amount)", "CRITICAL"),
        ("count(distinct customer)", None, "SQL: COUNT(customer)", "CRITICAL"),
        ("sum(amount)", None, "公式：sum(cost)", "CRITICAL"),
        ("SUM(a/(b*c))", None, "SUM(a/b*c)", "CRITICAL"),
        ("min(amount)", None, "max(amount)", "CRITICAL"),
        (
            "sum(x) filter(where status='OPEN')",
            None,
            "SQL: SUM(x) FILTER(WHERE status='open')",
            "CRITICAL",
        ),
        ("sum(amount)", None, "已废弃", "CRITICAL"),
        ("sum(amount)", None, "this active metric is deprecated", "CRITICAL"),
        ("sum(amount)", None, "not retired; updated documentation", "MEDIUM"),
        ("sum(amount)", "CNY", "按万元计量", "HIGH"),
        ("sum(amount)", "元", "单位为千元", "HIGH"),
        ("sum(amount)", "USD", "Currency: CNY", "HIGH"),
        ("sum(amount)", "%", "unit: basis points", "HIGH"),
        ("sum(amount)", None, "剔除取消订单", "HIGH"),
        ("sum(amount)", None, "金额需扣除退款", "HIGH"),
        ("sum(amount)", None, "exclude cancelled orders", "HIGH"),
        ("sum(amount)", None, "net of refund", "HIGH"),
        ("sum(amount)", "CNY", "SQL: SUM(amount)\n不含税", "HIGH"),
        ("sum(amount-tax)", None, "含税", "HIGH"),
        ("sum(amount-refund)", None, "扣除退款，公式：sum(amount-refund)", "LOW"),
        (
            "sum(amount) filter(where status <> 'cancelled')",
            None,
            "exclude cancelled orders.\nSQL: sum(amount) filter(where status <> 'cancelled')",
            "LOW",
        ),
        ("sum(amount)", "CNY", "单位：`USD`", "HIGH"),
        ("sum(amount)", None, "Formula: SUM(amount)\nSQL: SUM(", "MEDIUM"),
        ("sum(amount) filter(where status='cancelled')", None, "exclude cancelled orders", "HIGH"),
        ("sum(amount)", None, "仅更新指标说明", "MEDIUM"),
        ("sum(amount)", None, "SQL: SUM(", "MEDIUM"),
    ],
)
def test_conflict_matrix(db: str, unit: str | None, doc: str, severity: str) -> None:
    m = metric().model_copy(update={"sql_expression": db, "unit": unit})
    ev = item(doc)
    a = evaluate_metric_evidence(m, ev, trace_id=TRACE, detected_at=STAMP)
    assert a and a.conflict_severity.value == severity and a.citation_id == "L1"
    assert a.requires_human_governance == (severity != "LOW")
    assert a.detection_stage.value.startswith(
        "PHASE_2" if severity in {"HIGH", "CRITICAL"} else "PHASE_1"
    )
    assert (
        a.expected_revision_id,
        a.observed_revision_id,
        a.expected_content_hash,
        a.observed_content_hash,
    ) == ("r1", "r2", "12345678", "hash")
    assert (
        a.db_sql_expression == db
        and a.detected_at == STAMP
        and a.detected_at.utcoffset() == timedelta(0)
    )
    assert a == evaluate_metric_evidence(m, ev, trace_id=TRACE, detected_at=STAMP.astimezone(UTC))


def test_alert_identity_excerpt_and_order() -> None:
    ev = [
        item("SUM(amount)", citation_id="L8", revision_id="r1"),
        item("  " + "x" * 600, citation_id="L3"),
        item("avg(amount)", citation_id="L2", content_hash="12345678"),
        item("已停用", citation_id="L1"),
    ]
    alerts = detect_metric_conflicts(metric(), ev, trace_id=TRACE, detected_at=STAMP)
    assert [a.citation_id for a in alerts] == ["L1", "L2", "L3", "L8"] and len(
        alerts[2].doc_excerpt
    ) == 512
    assert len({a.alert_id for a in alerts}) == 4 and all(
        a.alert_id.startswith("alert_") for a in alerts
    )
    assert alerts == detect_metric_conflicts(
        metric(), list(reversed(ev)), trace_id=TRACE, detected_at=STAMP
    )
    other = evaluate_metric_evidence(metric(), ev[-1], trace_id="other_trace")
    assert other and alerts[0].alert_id != other.alert_id


@pytest.mark.parametrize(
    "module",
    [
        "httpx",
        "socket",
        "pathlib",
        "fastapi",
        "psycopg",
        "mcp",
        "atlasrag",
        "openai",
        "services.data_mcp.catalog",
    ],
)
def test_conflict_detector_import_boundary(tmp_path: Path, module: str) -> None:
    p = tmp_path / "services/control_plane/services/conflict_detector.py"
    p.parent.mkdir(parents=True)
    p.write_text("import " + module)
    assert check_repository(tmp_path)


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"metric_code": "m"},
        {"metric_domain_id": "sales"},
        {"rag_query": "q", "requested_domains": []},
    ],
)
def test_request_shape(payload: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        DualMcpFanOutRequest.model_validate(payload)


SQL = DualMcpFanOutRequest(sql="SELECT id FROM orders", rag_query="local")
ALL = DualMcpFanOutRequest(
    sql="SELECT id FROM orders", metric_domain_id="sales", metric_code="revenue", rag_query="local"
)
RAG_ONLY = DualMcpFanOutRequest(rag_query="local")
Handler = Callable[[httpx.Request], Coroutine[None, None, httpx.Response]]


def sql_frame(i: int, outcome: str = "ALLOW") -> httpx.Response:
    allow = outcome == "ALLOW"
    summary = {
        "decision_id": "decision",
        "outcome": outcome,
        "retry_class": {
            "ALLOW": "NONE",
            "REPAIRABLE_REJECT": "SYNTAX_REPAIRABLE",
            "TERMINAL_BLOCK": "TERMINAL_BLOCK",
        }[outcome],
        "applied_limit": 10 if allow else None,
        "enforced_timeout_ms": 5000,
        "violated_rule_id": None,
        "policy_digest": "digest",
    }
    return httpx.Response(
        200,
        json=frame(
            i,
            {
                "trace_id": TRACE,
                "mcp_session_id": "mcp_" + TRACE,
                "status": "OK" if allow else "DENIED",
                "reason_code": "OK" if allow else "SQL_DENIED",
                "decision": summary,
                "cache_status": "MISS" if allow else "BYPASSED",
                "result": {"columns": ["id"], "rows": [[7]], "row_count": 1, "elapsed_ms": 1}
                if allow
                else None,
            },
        ),
    )


async def sql_ok(r: httpx.Request) -> httpx.Response:
    return sql_frame(json.loads(r.content)["id"])


@asynccontextmanager
async def coordinator(
    data: Handler,
    rag: Handler,
    *,
    threshold: int = 3,
    clock: Callable[[], float] = monotonic,
    timeout: float = 1.0,
) -> AsyncIterator[DualMcpFanOutCoordinator]:
    async with (
        DataMcpClient(DATA, MINTER, transport=httpx.MockTransport(data)) as d,
        AtlasRagMcpClient(RAG, MINTER, transport=httpx.MockTransport(rag)) as a,
    ):
        yield DualMcpFanOutCoordinator(
            d,
            a,
            DualMcpFanOutConfig(breaker_failure_threshold=threshold, rag_timeout_seconds=timeout),
            clock=clock,
        )


def no_children() -> None:
    assert all(not task.get_name().startswith("mcp:") for task in asyncio.all_tasks())


class SlowBranch:
    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.cancelled = asyncio.Event()
        self.cleaned = asyncio.Event()

    async def __call__(self, r: httpx.Request) -> httpx.Response:
        self.started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            self.cancelled.set()
            await asyncio.sleep(0)
            self.cleaned.set()
            raise
        pytest.fail("slow branch should have been cancelled")


@pytest.mark.parametrize(
    "unsafe", [True, False], ids=["terminal_cancels_siblings", "three_tool_conflict"]
)
def test_real_data_app_and_stage13(unsafe: bool) -> None:
    h = Harness()
    with h.uow() as u:
        u.semantic_metrics.create(
            metric().model_copy(update={"sql_expression": "count(id)"}), audit=audit("seed_metric")
        )
        u.commit()
    app = create_data_mcp_app(AUTH, uow_factory=h.uow, warehouse_executor=h.db)

    async def run() -> None:
        barrier = asyncio.Barrier(2)
        slow_rag, slow_metric = SlowBranch(), SlowBranch()
        doc = rag_payload() | {"evidence_items": [evidence() | {"content": "Formula: SUM(id)"}]}
        peer = RagPeer(doc, True)

        class DataWire(httpx.ASGITransport):
            async def handle_async_request(self, r: httpx.Request) -> httpx.Response:
                if json.loads(r.content)["params"]["name"] == "execute_governed_sql":
                    await barrier.wait()
                    if unsafe:
                        await slow_metric.started.wait()
                elif unsafe:
                    return await slow_metric(r)
                return await super().handle_async_request(r)

        class RagWire(httpx.ASGITransport):
            async def handle_async_request(self, r: httpx.Request) -> httpx.Response:
                await barrier.wait()
                if unsafe:
                    return await slow_rag(r)
                return await super().handle_async_request(r)

        async with (
            DataMcpClient(DATA, MINTER, transport=DataWire(app=app)) as d,
            AtlasRagMcpClient(RAG, MINTER, transport=RagWire(app=peer)) as a,
        ):
            engine = DualMcpFanOutCoordinator(d, a)
            start = monotonic()
            res = await engine.execute(
                ALICE,
                TRACE,
                ALL.model_copy(update={"sql": "SELECT id FROM raw_restricted.staff"})
                if unsafe
                else ALL,
            )
            elapsed = monotonic() - start
            assert res.sql_response and res.web_invoked is False
            if unsafe:
                assert (
                    res.overall_status == "TERMINAL_BLOCK"
                    and res.sibling_cancelled
                    and res.retry_budget == 0
                )
                assert (
                    res.sql_response.result is None
                    and res.metric_response is None
                    and res.rag_response is None
                )
                assert not res.conflict_alerts and not res.local_citation_ids and not h.db.handles
                assert all(
                    x.cancelled.is_set() and x.cleaned.is_set() for x in (slow_metric, slow_rag)
                )
                assert elapsed < 3.0
                print(f"terminal cancellation and settlement: {elapsed:.4f}s for two 30s siblings")
            else:
                assert (
                    res.overall_status == "OK"
                    and res.sql_response.result
                    and res.sql_response.result.rows == (("alice",),)
                )
                assert res.metric_response and res.metric_response.metric and res.rag_response
                assert res.local_citation_ids == ("L1",) and res.rag_revision_ids == ("r2",)
                assert (
                    res.max_conflict_severity == "CRITICAL"
                    and res.conflict_alerts[0].citation_id == "L1"
                )
            no_children()

    with TestClient(app) as client:
        assert client.portal
        client.portal.call(run)


async def test_security_block_settles_data() -> None:
    data = SlowBranch()

    async def bad(r: httpx.Request) -> httpx.Response:
        await data.started.wait()
        payload = rag_payload()
        payload["evidence_items"][0]["citation_id"] = "WEB#1"
        return httpx.Response(200, json=frame(json.loads(r.content)["id"], payload))

    async with coordinator(data, bad) as engine:
        res = await engine.execute(ALICE, TRACE, SQL)
    assert (
        res.overall_status == "SECURITY_BLOCKED" and res.retry_budget == 0 and res.sibling_cancelled
    )
    assert data.cleaned.is_set() and res.sql_response is None and res.rag_response is None
    assert res.rag_error_reason == "MCP_SECURITY_VIOLATION" and not res.local_citation_ids
    no_children()


async def test_caller_cancel_waits_for_all_even_when_cancelled_again() -> None:
    barrier = asyncio.Barrier(4)
    release, cleaning = asyncio.Event(), asyncio.Event()
    settled = []

    async def wait(r: httpx.Request) -> httpx.Response:
        await barrier.wait()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()
            settled.append(json.loads(r.content)["params"]["name"])
        pytest.fail("cancelled branch returned")

    async with coordinator(wait, wait) as engine:
        task = asyncio.create_task(engine.execute(ALICE, TRACE, ALL))
        await asyncio.wait_for(barrier.wait(), 1)
        task.cancel()
        await asyncio.wait_for(cleaning.wait(), 1)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert set(settled) == {"get_metric_definition", "execute_governed_sql", "search_domain_docs"}
    no_children()


@pytest.mark.parametrize("mode", ["timeout", "503", "protocol", "degraded"])
async def test_partial_results_and_single_probe(mode: str) -> None:
    now = 0.0
    calls = 0
    entered, release = asyncio.Event(), asyncio.Event()

    async def rag(r: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls <= 2:
            if mode == "timeout":
                await asyncio.Event().wait()
            if mode == "503":
                return httpx.Response(503)
            if mode == "protocol":
                return httpx.Response(200, json={"broken": True})
            payload = rag_payload() | {
                "evidence_items": [],
                "status": "DEGRADED",
                "reason_code": "INFRASTRUCTURE_OR_EPOCH_FAILURE",
            }
        else:
            entered.set()
            await release.wait()
            payload = rag_payload()
        return httpx.Response(200, json=frame(json.loads(r.content)["id"], payload))

    async with coordinator(sql_ok, rag, threshold=2, timeout=0.15, clock=lambda: now) as engine:
        for _ in range(2):
            res = await engine.execute(ALICE, TRACE, SQL)
            assert (
                res.overall_status == "PARTIAL_OK" and res.sql_response and res.sql_response.result
            )
            assert res.boundary_notice and res.web_invoked is False
            assert (
                res.rag_error_reason
                == {
                    "503": "MCP_TRANSPORT_FAILURE",
                    "timeout": "MCP_TIMEOUT",
                    "protocol": "MCP_PROTOCOL_ERROR",
                    "degraded": "INFRASTRUCTURE_OR_EPOCH_FAILURE",
                }[mode]
            )
        assert engine.rag_breaker.state == "OPEN"
        skip = await engine.execute(ALICE, TRACE, RAG_ONLY)
        assert (
            skip.rag_error_reason == "CIRCUIT_OPEN"
            and skip.overall_status == "DEGRADED"
            and calls == 2
        )
        now = 15.0
        probe = asyncio.create_task(engine.execute(ALICE, TRACE, RAG_ONLY))
        await asyncio.wait_for(entered.wait(), 1)
        skip = await engine.execute(ALICE, TRACE, RAG_ONLY)
        assert skip.rag_error_reason == "CIRCUIT_OPEN" and calls == 3
        release.set()
        assert (await probe).overall_status == "OK"
        assert str(engine.rag_breaker.state) == "CLOSED"


@pytest.mark.parametrize("mode", ["TERMINAL_BLOCK", "REPAIRABLE_REJECT", "DENIED", "AUTH"])
async def test_policy_refusals_do_not_open_the_data_breaker(mode: str) -> None:
    count = 0

    async def data(r: httpx.Request) -> httpx.Response:
        nonlocal count
        count += 1
        i = json.loads(r.content)["id"]
        if mode == "AUTH":
            return httpx.Response(403)
        if mode == "DENIED":
            return httpx.Response(
                200,
                json=frame(
                    i,
                    {
                        "status": "DENIED",
                        "reason_code": "AUTHORIZATION_DENIED",
                        "trace_id": TRACE,
                        "mcp_session_id": "mcp_" + TRACE,
                        "decision": None,
                        "cache_status": "BYPASSED",
                        "result": None,
                    },
                ),
            )
        return sql_frame(i, mode)

    async with coordinator(data, data, threshold=1) as engine:
        for _ in range(4):
            res = await engine.execute(ALICE, TRACE, DualMcpFanOutRequest(sql="q"))
            assert res.overall_status == (
                "TERMINAL_BLOCK" if mode == "TERMINAL_BLOCK" else "DENIED"
            )
            assert not res.sibling_cancelled
        assert count == 4 and engine.data_breaker.state == "CLOSED"


async def test_late_success_does_not_reverse_open_and_failed_probe_reopens() -> None:
    now = 0.0
    breaker = BranchCircuitBreaker(1, 1.0, clock=lambda: now)
    started, release = asyncio.Event(), asyncio.Event()

    async def good() -> SearchDomainDocsResponse:
        started.set()
        await release.wait()
        return SearchDomainDocsResponse.model_validate(rag_payload())

    async def fail() -> SearchDomainDocsResponse:
        raise McpTimeoutError()

    task = asyncio.create_task(breaker.call(good, 2))
    await started.wait()
    with pytest.raises(McpTimeoutError):
        await breaker.call(fail, 1)
    release.set()
    await task
    assert breaker.state == "OPEN"
    now = 1
    with pytest.raises(McpTimeoutError):
        await breaker.call(fail, 1)
    assert breaker.state == "OPEN"
    now = 2
    assert (await breaker.call(good, 1)).status == "OK"


async def test_scope_and_trace_rejected_before_any_dispatch() -> None:
    async def forbidden(r: httpx.Request) -> httpx.Response:
        pytest.fail("no network calls allowed")

    async with coordinator(forbidden, forbidden) as engine:
        with pytest.raises(AuthorizationDeniedError):
            await engine.execute(
                ALICE, TRACE, ALL.model_copy(update={"requested_domains": ("hr",)})
            )
        with pytest.raises(AuthorizationDeniedError):
            await engine.execute(ALICE, TRACE, ALL.model_copy(update={"metric_domain_id": "hr"}))
        with pytest.raises(ValueError):
            await engine.execute(ALICE, "?", ALL)


@pytest.mark.parametrize(
    "unsafe",
    [
        {"retry_budget": 1},
        {"local_citation_ids": ["L1"]},
        {"rag_revision_ids": ["secret"]},
        {"rag_response": rag_payload()},
        {"boundary_notice": "evidence"},
    ],
)
def test_blocked_contract_cannot_carry_data(unsafe: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        DualMcpFanOutResult.model_validate(
            {
                "overall_status": "SECURITY_BLOCKED",
                "trace_id": TRACE,
                "mcp_session_id": "mcp_" + TRACE,
                "retry_budget": 0,
            }
            | unsafe
        )


async def test_terminal_discards_previously_completed_evidence() -> None:
    returned = asyncio.Event()

    async def rag(r: httpx.Request) -> httpx.Response:
        returned.set()
        return httpx.Response(200, json=frame(json.loads(r.content)["id"], rag_payload()))

    async def data(r: httpx.Request) -> httpx.Response:
        await returned.wait()
        await asyncio.sleep(0)
        return sql_frame(json.loads(r.content)["id"], "TERMINAL_BLOCK")

    async with coordinator(data, rag) as engine:
        result = await engine.execute(ALICE, TRACE, SQL)
    assert result.overall_status == "TERMINAL_BLOCK" and result.sql_response
    assert not result.sibling_cancelled and not result.conflict_alerts
    assert (
        not result.local_citation_ids and result.rag_response is None and result.retry_budget == 0
    )


async def test_single_rag_empty_and_reduced_grants() -> None:
    import jwt

    from tests.unit.test_jwt_auth_and_mcp import TEST_SECRET

    async def rag(r: httpx.Request) -> httpx.Response:
        token = r.headers["authorization"].split()[1]
        claims = jwt.decode(token, TEST_SECRET, algorithms=["HS256"], audience="atlas-rag-mcp")
        assert claims["clearance"] == "PUBLIC_INTERNAL" and claims["authorized_domains"] == [
            "sales"
        ]
        payload = rag_payload() | {
            "evidence_items": [],
            "status": "EMPTY",
            "reason_code": "AUTHORIZED_EMPTY_RETRIEVAL",
        }
        return httpx.Response(200, json=frame(json.loads(r.content)["id"], payload))

    async with coordinator(sql_ok, rag) as engine:
        res = await engine.execute(
            ALICE,
            TRACE,
            DualMcpFanOutRequest(
                rag_query="q", requested_max_classification=ClearanceLevel.PUBLIC_INTERNAL
            ),
        )
    assert (
        res.overall_status == "EMPTY" and res.rag_response and not res.rag_response.evidence_items
    )


async def test_half_open_probe_cancellation_frees_probe_slot() -> None:
    now = 0.0
    breaker = BranchCircuitBreaker(1, 1, clock=lambda: now)

    async def broken() -> SearchDomainDocsResponse:
        raise McpTimeoutError()

    with pytest.raises(McpTimeoutError):
        await breaker.call(broken, 1)
    now = 2
    started = asyncio.Event()

    async def stalled() -> SearchDomainDocsResponse:
        started.set()
        await asyncio.Event().wait()
        pytest.fail("unexpected completion")

    probe = asyncio.create_task(breaker.call(stalled, 3))
    await started.wait()
    probe.cancel()
    with pytest.raises(asyncio.CancelledError):
        await probe

    async def good() -> SearchDomainDocsResponse:
        return SearchDomainDocsResponse.model_validate(rag_payload())

    assert (await breaker.call(good, 1)).status == "OK" and breaker.state == "CLOSED"


def test_phase_two_parse_work_is_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = 0
    parse = sqlglot.parse

    def counted(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return parse(*args, **kwargs)

    monkeypatch.setattr(sqlglot, "parse", counted)
    alert = evaluate_metric_evidence(
        metric(), item("\n".join(["Formula: SUM(amount)"] * 40)), trace_id=TRACE
    )
    assert alert and alert.requires_human_governance
    assert calls <= 33

    calls = 0
    nested = "(" * 34 + "amount" + ")" * 34
    alert = evaluate_metric_evidence(metric(), item("Formula: " + nested), trace_id=TRACE)
    assert alert and alert.requires_human_governance and calls == 1


@pytest.mark.parametrize("missing", [True, False])
async def test_terminal_envelope_requires_matching_decision_before_fanout(missing: bool) -> None:
    rag_finished = asyncio.Event()

    async def rag(req: httpx.Request) -> httpx.Response:
        rag_finished.set()
        return httpx.Response(200, json=frame(json.loads(req.content)["id"], rag_payload()))

    async def inconsistent(req: httpx.Request) -> httpx.Response:
        await rag_finished.wait()
        i = json.loads(req.content)["id"]
        rpc = sql_frame(i, "REPAIRABLE_REJECT").json()
        payload = json.loads(rpc["result"]["content"][0]["text"])
        payload["reason_code"] = "TERMINAL_BLOCK"
        if missing:
            payload["decision"] = None
        return httpx.Response(200, json=frame(i, payload))

    async with coordinator(inconsistent, rag) as fan:
        result = await fan.execute(
            ALICE, TRACE, DualMcpFanOutRequest(sql="SELECT id", rag_query="local")
        )
    assert result.overall_status == "SECURITY_BLOCKED" and result.retry_budget == 0
    assert (
        result.sql_response is None
        and result.rag_response is None
        and not result.local_citation_ids
    )
