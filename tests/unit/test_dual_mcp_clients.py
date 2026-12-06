"""Exercise both clients at the wire boundary without opening a network socket."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import jwt
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from starlette.datastructures import Headers as HeadersLike
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.types import Receive, Scope, Send

from scripts.check_import_boundaries import check_repository
from services.control_plane.auth.jwt_auth import (
    InternalMcpAudienceLiteral,
    InternalMcpTokenBundle,
    JwtAuthService,
)
from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    DocumentVersionConstraints,
    McpTargetAudience,
    Principal,
    SearchDomainDocsFilters,
    SearchDomainDocsRequest,
)
from services.control_plane.services.errors import AuthorizationDeniedError
from services.data_mcp.server import create_data_mcp_app
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.transport import (
    McpAuthenticationError,
    McpEndpointConfig,
    McpProtocolError,
    McpSecurityViolationError,
    McpTimeoutError,
    McpTransportError,
    StreamableHttpMcpTransport,
)
from tests.unit.test_data_mcp_concurrency import Harness
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_jwt_auth_and_mcp import TEST_SECRET
from tests.unit.test_repositories_uow import audit, metric

TRACE = "trace_client_001"
ALICE = Principal(
    principal_id="alice",
    subject="alice",
    authorized_domains=("sales",),
    roles=("analyst",),
    clearance=ClearanceLevel.INTERNAL,
)
DATA = McpEndpointConfig(
    endpoint_url="http://localhost:8101/mcp", target_audience=McpTargetAudience.DATA_MCP
)
RAG = McpEndpointConfig(
    endpoint_url="http://rag.local/mcp",
    target_audience=McpTargetAudience.RAG_MCP,
    allowed_hosts=("rag.local",),
)
MINTER = JwtAuthService(AUTH)


def verify_headers(
    headers: httpx.Headers | HeadersLike, audience: McpTargetAudience
) -> dict[str, Any]:
    claims = jwt.decode(
        headers["authorization"].split(" ")[1],
        TEST_SECRET,
        algorithms=["HS256"],
        issuer=AUTH.issuer,
        audience=audience.value,
    )
    assert 0 < claims["exp"] - claims["iat"] <= 300
    assert claims["mcp_session_id"] == headers["mcp-session-id"] == f"mcp_{claims['trace_id']}"
    assert claims["token_use"] == "internal_mcp" and claims["principal_id"] == "alice"
    assert headers["accept"] == "application/json, text/event-stream"
    assert headers["content-type"] == "application/json"
    return claims


def frame(i: int, payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": i,
        "jsonrpc": "2.0",
        "result": {
            "isError": False,
            "structuredContent": payload,
            "content": [{"type": "text", "text": json.dumps(payload)}],
        },
    }


def test_six_real_data_tools() -> None:
    h = Harness()
    with h.uow() as u:
        b = u.asset_bindings.get_by_id("orders")
        u.asset_bindings.upsert(
            b.model_copy(update={"raw_source_ref": "derived.staff"}), audit=audit("seed_binding")
        )
        u.semantic_metrics.create(
            metric().model_copy(update={"sql_expression": "count(id)"}), audit=audit("seed_metric")
        )
        u.commit()
    app = create_data_mcp_app(AUTH, uow_factory=h.uow, warehouse_executor=h.db)
    ids: list[int] = []
    tokens: set[str] = set()

    class Checked(httpx.ASGITransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            claims = verify_headers(request.headers, McpTargetAudience.DATA_MCP)
            tokens.add(claims["jti"])
            ids.append(json.loads(request.content)["id"])
            return await super().handle_async_request(request)

    async def exercise() -> None:
        async with DataMcpClient(DATA, MINTER, transport=Checked(app=app)) as client:
            scope = await client.inspect_authorized_scope(ALICE, TRACE)
            assert scope.principal_id == ALICE.principal_id and scope.authorized_domains == (
                "sales",
            )
            assets = await client.list_authorized_assets(ALICE, TRACE, query="orders", limit=1)
            assert assets.assets and assets.assets[0].asset_id == "orders"
            schema = await client.describe_asset_schema(ALICE, TRACE, asset_id="orders")
            assert (
                schema.bindings and schema.bindings[0].derived_warehouse_table == "derived.orders"
            )
            m = await client.get_metric_definition(
                ALICE, TRACE, domain_id="sales", metric_code="revenue"
            )
            assert (
                m.metric
                and m.metric.governing_doc_revision_id == metric().governing_doc_revision_id
            )
            allowed = await client.execute_governed_sql(ALICE, TRACE, sql="SELECT id FROM orders")
            assert (
                allowed.decision
                and allowed.decision.outcome == "ALLOW"
                and allowed.result
                and allowed.result.rows == (("alice",),)
            )
            denied = await client.execute_governed_sql(
                ALICE, "denied_client_001", sql="SELECT id FROM orders; SELECT 1"
            )
            assert (
                denied.decision
                and denied.decision.outcome == "TERMINAL_BLOCK"
                and denied.decision.retry_class == "TERMINAL_BLOCK"
            )
            assert denied.status == "DENIED" and denied.result is None and len(h.db.handles) == 1
            lineage = await client.get_asset_lineage(ALICE, TRACE, asset_id="orders")
            assert lineage.lineage and lineage.lineage.redacted_node_count >= 1
            assert all(
                name not in lineage.model_dump_json()
                for name in ("staff", '"hr"', "raw_restricted")
            )
            missing = await client.describe_asset_schema(ALICE, TRACE, asset_id="missing")
            assert missing.status == "DENIED" and missing.asset is None

    # The portal owns FastMCP's lifespan and the async client's loop.
    with TestClient(app) as host:
        assert host.portal
        host.portal.call(exercise)
    assert ids == list(range(1, 9)) and len(tokens) == 8


def evidence() -> dict[str, Any]:
    return dict(
        citation_id="L1",
        document_id="doc",
        document_version="v2",
        revision_id="r2",
        chunk_id="c1",
        context_id="c",
        domain_id="sales",
        classification="INTERNAL",
        file_name="local.md",
        relative_source_path="sales/local.md",
        evidence_type="TEXT_PARENT",
        section_path=["Intro"],
        content="本地资料",
        content_hash="hash",
        ranking_metadata={"rank": 1},
        source_anchor=None,
    )


def rag_payload() -> dict[str, Any]:
    return {
        "status": "OK",
        "reason_code": "AUTHORIZED_LOCAL_EVIDENCE",
        "trace_id": TRACE,
        "cache_status": "MISS",
        "web_invoked": False,
        "evidence_items": [
            evidence(),
            evidence()
            | {"citation_id": "L2", "evidence_type": "TABLE", "source_anchor": {"row": 1}},
        ],
    }


class RagPeer:
    def __init__(self, payload: dict[str, Any], sse: bool = False) -> None:
        self.payload = payload
        self.sse = sse
        self.calls: list[dict[str, Any]] = []

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        req = Request(scope, receive)
        verify_headers(req.headers, McpTargetAudience.RAG_MCP)
        rpc = await req.json()
        assert (
            rpc["jsonrpc"] == "2.0"
            and rpc["method"] == "tools/call"
            and rpc["params"]["name"] == "search_domain_docs"
        )
        args = rpc["params"]["arguments"]
        SearchDomainDocsRequest.model_validate(args)
        self.calls.append(args)
        response = frame(rpc["id"], self.payload)
        outgoing: Response
        if self.sse:
            outgoing = Response(
                ': keepalive\r\n\r\ndata: {"jsonrpc":"2.0","id":999,"result":{}}\r\n\r\nevent: message\r\ndata: '
                + json.dumps(response)
                + "\r\n\r\n",
                media_type="text/event-stream",
            )
        else:
            outgoing = JSONResponse(response)
        await outgoing(scope, receive, send)


@pytest.mark.parametrize("sse", [True, False])
@pytest.mark.parametrize(
    ("status", "reason"),
    [
        ("OK", "AUTHORIZED_LOCAL_EVIDENCE"),
        ("EMPTY", "AUTHORIZED_EMPTY_RETRIEVAL"),
        ("DENIED", "AUTHORIZATION_DENIED"),
        ("DEGRADED", "INFRASTRUCTURE_OR_EPOCH_FAILURE"),
    ],
)
async def test_stage13_wire(sse: bool, status: str, reason: str) -> None:
    payload = rag_payload() | {"status": status, "reason_code": reason}
    if status != "OK":
        payload["evidence_items"] = []
    peer = RagPeer(payload, sse)
    async with AtlasRagMcpClient(RAG, MINTER, transport=httpx.ASGITransport(app=peer)) as client:
        res = await client.search_domain_docs(
            principal=ALICE,
            trace_id=TRACE,
            query="revenue",
            requested_domains=["sales", "sales"],
            requested_max_classification=ClearanceLevel.RESTRICTED,
            max_evidence=2,
            document_version_constraints=DocumentVersionConstraints(
                document_id="doc", revision_id="r2"
            ),
            filters=SearchDomainDocsFilters(source_type="MD"),
            bypass_cache=True,
        )
    assert (
        res.status == status
        and res.web_invoked is False
        and len(res.evidence_items) == (2 if status == "OK" else 0)
    )
    assert peer.calls == [
        {
            "query": "revenue",
            "requested_domains": ["sales"],
            "requested_max_classification": "INTERNAL",
            "max_evidence": 2,
            "document_version_constraints": {"document_id": "doc", "revision_id": "r2"},
            "filters": {"source_type": "MD"},
            "bypass_cache": True,
            "trace_correlation": {"correlation_id": TRACE, "mcp_session_id": "mcp_" + TRACE},
        }
    ]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("web_invoked", True),
        ("trace_id", "other_trace"),
        ("citation_id", "WEB#1"),
        ("source_anchor", {"page": 1}),
        ("domain_id", "hr"),
        ("classification", "CONFIDENTIAL"),
        ("citation_id", "L2"),
        ("document_id", "other"),
        ("document_version", "v1"),
        ("revision_id", "r1"),
        ("content", "\ud800"),
        ("unexpected", 1),
        ("count_limit", 1),
        ("status", "DENIED"),
    ],
)
async def test_unsafe_rag_evidence_rejected(field: str, value: Any) -> None:
    payload = rag_payload()
    if field in {"web_invoked", "status", "trace_id"}:
        payload[field] = value
    elif field != "count_limit":
        payload["evidence_items"][0][field] = value
    # Mock the wire bytes directly so escaped lone surrogates reach contract validation.
    wire = httpx.MockTransport(
        lambda r: httpx.Response(
            200, content=json.dumps(frame(1, payload)), headers={"content-type": "application/json"}
        )
    )
    async with AtlasRagMcpClient(RAG, MINTER, transport=wire) as client:
        with pytest.raises(McpSecurityViolationError, match="^MCP_SECURITY_VIOLATION$"):
            await client.search_domain_docs(
                principal=ALICE,
                trace_id=TRACE,
                query="q",
                max_evidence=1 if field == "count_limit" else 5,
                document_version_constraints=DocumentVersionConstraints(
                    document_id="doc", document_version="v2", revision_id="r2"
                ),
            )


def no_http(r: httpx.Request) -> httpx.Response:
    pytest.fail("request crossed preflight boundary")


@pytest.mark.parametrize("domains", [[], ["hr"]])
async def test_scope_denied_before_send(domains: list[str]) -> None:
    wire = httpx.MockTransport(no_http)
    async with (
        AtlasRagMcpClient(RAG, MINTER, transport=wire) as rag,
        DataMcpClient(DATA, MINTER, transport=wire) as data,
    ):
        with pytest.raises(AuthorizationDeniedError):
            await rag.search_domain_docs(
                principal=ALICE, trace_id=TRACE, query="q", requested_domains=domains
            )
        with pytest.raises(AuthorizationDeniedError):
            await data.list_authorized_assets(ALICE, TRACE, requested_domains=domains)
        with pytest.raises(AuthorizationDeniedError):
            await data.get_asset_lineage(ALICE, TRACE, asset_id="a", requested_domains=domains)
        with pytest.raises(AuthorizationDeniedError):
            await data.execute_governed_sql(
                ALICE, TRACE, sql="select id", requested_domains=domains
            )
        with pytest.raises(AuthorizationDeniedError):
            await data.get_metric_definition(ALICE, TRACE, domain_id="hr", metric_code="m")


@pytest.mark.parametrize(
    "change",
    [
        {"endpoint_url": "https://user:pass@rag.local/mcp"},
        {"endpoint_url": "http://@rag.local"},
        {"endpoint_url": "http://rag.local/#"},
        {"endpoint_url": "http://rag.local/\nfoo"},
        {"endpoint_url": "file:///foo"},
        {"endpoint_url": "http:///foo"},
        {"endpoint_url": "https://rag.local.other/mcp"},
        {"allowed_hosts": []},
        {"target_audience": "atlas-control-plane"},
        {"token_ttl_seconds": 301},
        {"timeout_seconds": 31},
    ],
)
def test_invalid_endpoint(change: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        McpEndpointConfig.model_validate(RAG.model_dump() | change)


def test_client_audiences() -> None:
    with pytest.raises(ValueError):
        DataMcpClient(RAG, MINTER)
    with pytest.raises(ValueError):
        AtlasRagMcpClient(DATA, MINTER)


async def call(t: StreamableHttpMcpTransport, name: str = "probe") -> dict[str, Any]:
    return await t.call_tool(
        principal=ALICE,
        trace_id=TRACE,
        tool_name=name,
        arguments={},
        allowed_tools=frozenset({"probe"}),
    )


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        (401, "UNAUTHENTICATED"),
        (403, "AUTHORIZATION_DENIED"),
        (302, "MCP_TRANSPORT_FAILURE"),
        (500, "MCP_TRANSPORT_FAILURE"),
    ],
)
async def test_http_failure_never_forwards_credentials(code: int, expected: str) -> None:
    hosts = []

    def handler(r: httpx.Request) -> httpx.Response:
        hosts.append(r.url.host)
        return httpx.Response(
            code, headers={"location": "https://other.local"}, text="private driver detail"
        )

    async with StreamableHttpMcpTransport(RAG, MINTER, transport=httpx.MockTransport(handler)) as t:
        with pytest.raises(
            McpAuthenticationError if code in (401, 403) else McpTransportError,
            match=f"^{expected}$",
        ):
            await call(t)
    assert hosts == ["rag.local"]


@pytest.mark.parametrize(
    "case",
    [
        "mismatch",
        "isError",
        "id",
        "bool_id",
        "error",
        "invalid_json",
        "wrong_media",
        "oversize",
        "sse_no_id",
        "duplicate_key",
    ],
)
async def test_bad_frames(case: str) -> None:
    f = frame(1, {"ok": True})
    content_type = "application/json"
    if case == "mismatch":
        f["result"]["structuredContent"]["ok"] = 1
    elif case == "isError":
        f["result"]["isError"] = True
    elif case in {"id", "bool_id"}:
        f["id"] = True if case == "bool_id" else 2
    elif case == "error":
        f["error"] = {"message": "secret"}
    body = json.dumps(f)
    if case == "wrong_media":
        content_type = "text/html"
    elif case == "oversize":
        body = " " * 1025
    elif case == "sse_no_id":
        content_type = "text/event-stream"
        body = 'data: {"id":99}\n\n'
    elif case == "invalid_json":
        body = "{"
    elif case == "duplicate_key":
        body = '{"id":4,' + body[1:]
    config = RAG.model_copy(update={"max_response_bytes": 1024})
    wire = httpx.MockTransport(
        lambda r: httpx.Response(200, content=body, headers={"content-type": content_type})
    )
    async with StreamableHttpMcpTransport(config, MINTER, transport=wire) as t:
        with pytest.raises(McpProtocolError, match="^MCP_PROTOCOL_ERROR$"):
            await call(t)


async def test_transport_timeout_connection_and_allowlist() -> None:
    def timeout(r: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("private")

    def failed(r: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("private")

    for handler, error in [(timeout, McpTimeoutError), (failed, McpTransportError)]:
        async with StreamableHttpMcpTransport(
            RAG, MINTER, transport=httpx.MockTransport(handler)
        ) as t:
            with pytest.raises(error):
                await call(t)
    async with StreamableHttpMcpTransport(RAG, MINTER, transport=httpx.MockTransport(no_http)) as t:
        with pytest.raises(McpSecurityViolationError):
            await call(t, "unauthorized")


@pytest.mark.parametrize("field", ["target_audience", "expires_in", "mcp_session_id", "trace_id"])
async def test_inconsistent_bundle_never_sent(field: str) -> None:
    class BadMinter:
        def mint_internal_mcp_token(
            self,
            *,
            principal: Principal,
            target_audience: InternalMcpAudienceLiteral,
            trace_id: str,
            ttl_seconds: int | None = None,
        ) -> InternalMcpTokenBundle:
            original = MINTER.mint_internal_mcp_token(
                principal=principal,
                target_audience=target_audience,
                trace_id=trace_id,
                ttl_seconds=ttl_seconds,
            )
            return original.model_copy(
                update={
                    field: {
                        "target_audience": McpTargetAudience.DATA_MCP,
                        "expires_in": 301,
                        "mcp_session_id": "mcp_some_other",
                        "trace_id": "some_other",
                    }[field]
                }
            )

    async with StreamableHttpMcpTransport(
        RAG, BadMinter(), transport=httpx.MockTransport(no_http)
    ) as t:
        with pytest.raises(McpSecurityViolationError):
            await call(t)


@pytest.mark.parametrize(
    "statement",
    [
        "from services.warehouse import shadow_swap",
        "from .. import warehouse",
        "import atlasrag",
        "import searxng",
    ],
)
def test_architecture(tmp_path: Path, statement: str) -> None:
    path = tmp_path / "services/mcp_clients/bad.py"
    path.parent.mkdir(parents=True)
    path.write_text(statement)
    assert check_repository(tmp_path)


@pytest.mark.parametrize(
    "case",
    [
        "trace",
        "session",
        "identity",
        "scope",
        "asset_domain",
        "column_clearance",
        "wrong_asset",
        "wrong_metric",
        "redaction",
        "foreign_node",
        "visible_summary",
        "visible_metadata",
        "terminal_rows",
        "terminal_retry",
        "denied_rows",
    ],
)
async def test_data_response_cannot_broaden_or_substitute(case: str) -> None:
    common = {
        "status": "OK",
        "reason_code": "OK",
        "trace_id": TRACE,
        "mcp_session_id": "mcp_" + TRACE,
    }
    projected = {
        "asset_id": "orders",
        "asset_type": "DERIVED_TABLE",
        "asset_name": "Orders",
        "domain_id": "sales",
        "classification": "INTERNAL",
        "schema_columns": [],
    }
    payload: dict[str, Any] = dict(common)
    if case in {"trace", "session", "identity", "scope"}:
        payload.pop("reason_code")
        payload.update(
            audience="atlas-data-mcp",
            principal_id="alice",
            authorized_domains=["sales"],
            clearance="INTERNAL",
        )
        field, value = {
            "trace": ("trace_id", "other_trace"),
            "session": ("mcp_session_id", "mcp_other_trace"),
            "identity": ("principal_id", "another"),
            "scope": ("authorized_domains", ["sales", "hr"]),
        }[case]
        payload[field] = value
    elif case in {"asset_domain", "column_clearance"}:
        payload["assets"] = [
            projected
            | (
                {"domain_id": "hr"}
                if case == "asset_domain"
                else {
                    "schema_columns": [
                        {
                            "column_name": "salary",
                            "data_type": "int",
                            "masking_strategy": "NONE",
                            "classification": "RESTRICTED",
                        }
                    ]
                }
            )
        ]
    elif case == "wrong_asset":
        payload.update(asset=projected | {"asset_id": "other"}, bindings=[])
    elif case == "wrong_metric":
        payload["metric"] = metric().model_dump(mode="json") | {"metric_code": "other"}
    elif case in {"redaction", "foreign_node", "visible_metadata", "visible_summary"}:
        root = {
            "node_id": "orders",
            "display_name": "orders",
            "domain_id": "sales",
            "classification": "INTERNAL",
            "node_type": "DERIVED_TABLE",
            "is_redacted": False,
        }
        child = root | {
            "node_id": "private_staff",
            "domain_id": "hr",
            "is_redacted": case == "redaction",
        }
        edges = []
        if case.startswith("visible_"):
            child.update(domain_id="sales", node_id="local_child")
            if case == "visible_summary":
                edges.append(
                    dict(
                        source_node_id="orders",
                        target_node_id="local_child",
                        edge_type="DERIVED_FROM",
                        transformation_summary="private annotation",
                    )
                )
            else:
                child["metadata"] = {"internal": "private annotation"}
        payload["lineage"] = {
            "root_asset_id": "orders",
            "nodes": [root, child],
            "edges": edges,
            "redacted_node_count": int(case == "redaction"),
        }
    else:
        decision = {
            "decision_id": "decision",
            "outcome": "TERMINAL_BLOCK",
            "retry_class": "TERMINAL_BLOCK",
            "applied_limit": None,
            "violated_rule_id": "SEC-01",
            "enforced_timeout_ms": 5000,
            "policy_digest": "digest",
        }
        payload.update(status="DENIED", decision=decision, cache_status="BYPASSED", result=None)
        if case == "terminal_retry":
            decision["retry_class"] = "SYNTAX_REPAIRABLE"
        else:
            payload["result"] = {
                "rows": [[1]],
                "columns": ["id"],
                "row_count": 1,
                "elapsed_ms": 1.0,
            }
            if case == "denied_rows":
                decision.update(outcome="ALLOW", retry_class="NONE", applied_limit=10)
    wire = httpx.MockTransport(lambda r: httpx.Response(200, json=frame(1, payload)))
    async with DataMcpClient(DATA, MINTER, transport=wire) as client:
        with pytest.raises(McpSecurityViolationError):
            if "principal_id" in payload:
                await client.inspect_authorized_scope(ALICE, TRACE)
            elif "assets" in payload:
                await client.list_authorized_assets(ALICE, TRACE)
            elif "asset" in payload:
                await client.describe_asset_schema(ALICE, TRACE, asset_id="orders")
            elif "metric" in payload:
                await client.get_metric_definition(
                    ALICE, TRACE, domain_id="sales", metric_code="revenue"
                )
            elif "lineage" in payload:
                await client.get_asset_lineage(ALICE, TRACE, asset_id="orders")
            else:
                await client.execute_governed_sql(ALICE, TRACE, sql="SELECT id FROM orders")


@pytest.mark.parametrize("oversize", [True, False])
async def test_bounded_stream_closes_without_waiting_for_eof(oversize: bool) -> None:
    class Stream(httpx.AsyncByteStream):
        closed = False

        async def __aiter__(self) -> AsyncIterator[bytes]:
            if oversize:
                yield b":" + b"x" * 1024
            else:
                yield b"event: message\r\ndata:\r\n\r"
                yield b"\n: keepalive\nevent: message\ndata: "
                for char in json.dumps(frame(1, {"source": "local"})).encode():
                    yield bytes([char])
                yield b"\n\n"
            pytest.fail("client consumed past the response boundary")

        async def aclose(self) -> None:
            self.closed = True

    stream = Stream()
    wire = httpx.MockTransport(
        lambda r: httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=stream)
    )
    async with StreamableHttpMcpTransport(
        RAG.model_copy(update={"max_response_bytes": 1024}), MINTER, transport=wire
    ) as t:
        if oversize:
            with pytest.raises(McpProtocolError):
                await call(t)
        else:
            assert await call(t) == {"source": "local"}
    assert stream.closed


async def test_peer_cookie_state_never_accumulates() -> None:
    def reply(req: httpx.Request) -> httpx.Response:
        i = json.loads(req.content)["id"]
        assert "cookie" not in req.headers
        return httpx.Response(
            200, json=frame(i, {"ok": True}), headers={"set-cookie": f"peer_{i}=stub; Path=/"}
        )

    async with StreamableHttpMcpTransport(RAG, MINTER, transport=httpx.MockTransport(reply)) as t:
        for _ in range(3):
            assert await call(t) == {"ok": True}
        assert not list(t._client.cookies.jar)


@pytest.mark.parametrize("status", [200, 403])
async def test_transport_settles_stream_close_before_propagating_cancel(status: int) -> None:
    closing, release, closed = asyncio.Event(), asyncio.Event(), asyncio.Event()

    class Stream(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield json.dumps(frame(1, {"ok": True})).encode()

        async def aclose(self) -> None:
            closing.set()
            await release.wait()
            closed.set()

    transport = httpx.MockTransport(
        lambda r: httpx.Response(
            status, stream=Stream(), headers={"content-type": "application/json"}
        )
    )
    async with StreamableHttpMcpTransport(RAG, MINTER, transport=transport) as t:
        task = asyncio.create_task(call(t))
        async with asyncio.timeout(2):
            await closing.wait()
            for _ in range(2):
                task.cancel()
                await asyncio.sleep(0)
                assert not task.done()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert closed.is_set()
