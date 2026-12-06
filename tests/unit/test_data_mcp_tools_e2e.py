"""Tool contracts at the authenticated FastMCP Streamable HTTP boundary."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from contextlib import contextmanager
from threading import Event
from typing import Any

import pytest
from fastapi.testclient import TestClient
from httpx2 import ASGITransport, AsyncClient, Response
from starlette.types import ASGIApp

from services.control_plane.auth.jwt_auth import JwtAuthConfig
from services.control_plane.main import create_control_plane_app
from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    ColumnMaskingRule,
    CompiledSqlDecision,
    MaskingStrategy,
)
from services.data_mcp.executor import CancelHandle, WarehouseQueryResult
from services.data_mcp.server import create_data_mcp_app
from tests.unit.test_data_mcp_concurrency import Driver, Harness
from tests.unit.test_jwt_auth_and_mcp import TEST_SECRET
from tests.unit.test_repositories_uow import audit, metric

AUTH = JwtAuthConfig(signing_secret=TEST_SECRET, demo_mode_enabled=True)
SQL = "execute_governed_sql"
LIST = "list_authorized_assets"
DESCRIBE = "describe_asset_schema"
METRIC = "get_metric_definition"
SCOPE = "inspect_authorized_scope"
DECISION_FIELDS = {
    "decision_id",
    "outcome",
    "retry_class",
    "violated_rule_id",
    "applied_limit",
    "enforced_timeout_ms",
    "policy_digest",
}


class Rpc:
    def __init__(self, cp: TestClient, mcp: TestClient) -> None:
        self.cp = cp
        self.mcp = mcp
        self.user = self.issue_user()

    def issue_user(self, **overrides: Any) -> str:
        r = self.cp.post(
            "/api/auth/demo-token",
            json={
                "principal_id": "alice",
                "authorized_domains": ["sales"],
                "roles": ["analyst"],
                **overrides,
            },
        )
        assert r.status_code == 200
        return str(r.json()["access_token"])

    def token(
        self,
        trace: str = "trace_tools",
        *,
        user: str | None = None,
        audience: str = "atlas-data-mcp",
    ) -> str:
        r = self.cp.post(
            "/api/auth/internal-mcp-token",
            headers={"Authorization": f"Bearer {user or self.user}"},
            json={"target_audience": audience, "trace_id": trace, "ttl_seconds": 120},
        )
        assert r.status_code == 200
        return str(r.json()["access_token"])

    def post(self, method: str, token: str | None, params: dict[str, Any]) -> Response:
        headers = {"Accept": "application/json, text/event-stream"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        return self.mcp.post(
            "/mcp",
            headers=headers,
            json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
        )

    def call(self, name: str, token: str, **arguments: Any) -> dict[str, Any]:
        r = self.post("tools/call", token, {"name": name, "arguments": arguments})
        assert r.status_code == 200
        envelope = r.json()["result"]
        assert envelope["isError"] is False
        data: dict[str, Any] = json.loads(envelope["content"][0]["text"])
        if "structuredContent" in envelope:
            assert data == envelope["structuredContent"]
        return data


@contextmanager
def clients(app: ASGIApp) -> Iterator[Rpc]:
    with (
        TestClient(create_control_plane_app(AUTH)) as cp,
        TestClient(app, base_url="http://localhost:8101") as mcp,
    ):
        yield Rpc(cp, mcp)


@pytest.fixture
def harness() -> Harness:
    h = Harness()
    with h.uow() as u:
        asset = u.data_assets.get_by_id("orders")
        hidden = ColumnMaskingRule(
            column_name="removed_field",
            data_type="text",
            masking_strategy=MaskingStrategy.DROP_COLUMN,
        )
        first = asset.schema_columns[0].model_copy(
            update={"derived_column_expr": "raw_restricted.private_key"}
        )
        amount = ColumnMaskingRule(column_name="amount", data_type="numeric")
        u.data_assets.upsert(
            asset.model_copy(
                update={"schema_columns": (first, *asset.schema_columns[1:], hidden, amount)}
            ),
            audit=audit("columns"),
        )
        for key, level in (
            ("unlisted", ClearanceLevel.INTERNAL),
            ("secret", ClearanceLevel.RESTRICTED),
        ):
            u.data_assets.create(
                asset.model_copy(
                    update={"asset_id": key, "asset_name": key, "classification": level}
                )
            )
        binding = u.asset_bindings.get_by_id("orders")
        u.asset_bindings.upsert(
            binding.model_copy(update={"raw_source_ref": "raw_restricted.private_key"}),
            audit=audit("binding"),
        )
        for key, table, masked in [
            ("not_masked", "derived.not_masked", False),
            ("bad_target", "raw_restricted.not_derived", True),
        ]:
            u.asset_bindings.create(
                binding.model_copy(
                    update={
                        "binding_id": key,
                        "derived_warehouse_table": table,
                        "masking_pushed_down": masked,
                    }
                )
            )
        u.semantic_metrics.create(metric(), audit=audit("metric"))
        u.semantic_metrics.create(
            metric().model_copy(
                update={
                    "metric_id": "m2",
                    "metric_code": "private",
                    "classification": ClearanceLevel.RESTRICTED,
                }
            ),
            audit=audit("privmetric"),
        )
        u.commit()
    return h


@pytest.fixture
def rpc(harness: Harness) -> Iterator[Rpc]:
    with clients(
        create_data_mcp_app(
            AUTH,
            uow_factory=harness.uow,
            warehouse_executor=harness.db,
            sql_cache=harness.cache,
            execution_config=harness.engine.config,
        )
    ) as transport:
        yield transport


def test_tools_list_is_exact_and_identity_is_not_a_tool_argument(rpc: Rpc) -> None:
    token = rpc.token()
    initialized = rpc.post(
        "initialize",
        token,
        {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "unit", "version": "1"},
        },
    )
    assert initialized.status_code == 200
    tools = rpc.post("tools/list", token, {}).json()["result"]["tools"]
    assert {tool["name"] for tool in tools} == {
        SQL,
        LIST,
        DESCRIBE,
        METRIC,
        SCOPE,
        "get_asset_lineage",
    }
    for tool in tools:
        assert not {
            "principal",
            "principal_id",
            "roles",
            "clearance",
            "trace_id",
            "mcp_session_id",
        }.intersection(tool["inputSchema"]["properties"])
        assert all(term not in tool["name"] for term in ("external", "web", "searxng"))


def test_list_and_schema_projection(rpc: Rpc) -> None:
    token = rpc.token()
    data = rpc.call(LIST, token)
    assert data["status"] == "OK" and {a["asset_id"] for a in data["assets"]} == {
        "orders",
        "regions",
    }
    selected = rpc.call(LIST, token, query="ORDER", limit=1)["assets"]
    assert len(selected) == 1
    described = rpc.call(DESCRIBE, token, asset_id="orders")
    assert selected == [described["asset"]]
    assert [c["column_name"] for c in selected[0]["schema_columns"]] == ["id", "status", "amount"]
    assert described["bindings"] == [
        {"derived_warehouse_table": "derived.orders", "masking_pushed_down": True}
    ]
    text = json.dumps([data, described])
    assert all(
        term not in text
        for term in (
            "raw_restricted",
            "raw_source_ref",
            "derived_column_expr",
            "email",
            "salary",
            "removed_field",
            "not_masked",
        )
    )
    assert rpc.call(LIST, token, query="absent")["assets"] == []
    for domains in ([], ["hr"], ["sales", "hr"]):
        denied = rpc.call(LIST, token, requested_domains=domains)
        assert (denied["status"], denied["reason_code"]) == ("DENIED", "AUTHORIZATION_DENIED")
    none = rpc.token(user=rpc.issue_user(roles=["unmatched"]))
    assert rpc.call(LIST, none)["reason_code"] == "AUTHORIZATION_DENIED"


def test_unknown_foreign_over_clearance_and_no_grant_are_indistinguishable(rpc: Rpc) -> None:
    token = rpc.token()
    missing = rpc.call(DESCRIBE, token, asset_id="missing")
    assert missing["status"] == "DENIED" and missing["reason_code"] == "AUTHORIZATION_DENIED"
    for asset in ("staff", "secret", "unlisted"):
        assert rpc.call(DESCRIBE, token, asset_id=asset) == missing


def test_metric_contract_and_uniform_denial(rpc: Rpc) -> None:
    token = rpc.token()
    data = rpc.call(METRIC, token, domain_id="sales", metric_code="revenue")
    assert data["status"] == "OK" and data["metric"] == metric().model_dump(mode="json")
    assert data["metric"]["citation_anchor_id"] == "L1"
    missing = rpc.call(METRIC, token, domain_id="sales", metric_code="absent")
    assert missing["reason_code"] == "AUTHORIZATION_DENIED"
    for domain_id, code in (("hr", "revenue"), ("sales", "private")):
        assert rpc.call(METRIC, token, domain_id=domain_id, metric_code=code) == missing


def test_governed_sql_cache_audit_epoch_and_revocation(rpc: Rpc, harness: Harness) -> None:
    for n, status in enumerate(("MISS", "HIT", "BYPASSED", "MISS")):
        trace = f"trace_exec_{n}"
        if n == 3:
            harness.revoke("epoch")
        data = rpc.call(SQL, rpc.token(trace), sql="SELECT id FROM orders", bypass_cache=(n == 2))
        assert (data["status"], data["cache_status"], data["trace_id"], data["mcp_session_id"]) == (
            "OK",
            status,
            trace,
            "mcp_" + trace,
        )
        assert set(data["decision"]) == DECISION_FIELDS
        assert data["decision"]["outcome"] == "ALLOW" and "compiled_sql" not in json.dumps(data)
        assert data["result"] == {
            "columns": ["owner"],
            "rows": [["alice"]],
            "row_count": 1,
            "truncated_by_bytes": False,
            "elapsed_ms": 1.0,
        }
        if n == 1:
            assert len(harness.db.handles) == 1
        with harness.uow() as u:
            record = u.audit_traces.get_by_trace_id(trace)
            assert record.sql_decision_outcome == "ALLOW" and record.principal_id == "alice"
    assert len(harness.db.handles) == 3
    harness.revoke("policy")
    denied = rpc.call(SQL, rpc.token("trace_after_revoke"), sql="SELECT id FROM orders")
    assert (
        denied["status"] == "DENIED" and denied["result"] is None and len(harness.db.handles) == 3
    )


@pytest.mark.parametrize(
    ("query", "rule"),
    [
        ("SELECT id FROM orders; SELECT id FROM regions", "SEC-01"),
        ("SELECT id FROM pg_catalog.tables", "SEC-03"),
        ("SELECT id FROM derived.staff", "SEC-05"),
        ("SELECT email FROM orders", "SEC-08"),
        ("SELECT id FROM raw_restricted.orders", "SEC-09"),
    ],
)
def test_blocked_sql_has_only_a_decision_and_durable_audit(
    rpc: Rpc, harness: Harness, query: str, rule: str
) -> None:
    data = rpc.call(SQL, rpc.token(), sql=query)
    d = data["decision"]
    assert (data["status"], data["cache_status"], data["result"]) == ("DENIED", "BYPASSED", None)
    assert (d["outcome"], d["retry_class"], d["violated_rule_id"]) == (
        "TERMINAL_BLOCK",
        "TERMINAL_BLOCK",
        rule,
    )
    assert set(d) == DECISION_FIELDS
    with harness.uow() as u:
        record = u.audit_traces.get_by_trace_id("trace_tools")
        assert (
            record.sql_decision_outcome == d["outcome"] and record.retry_class == d["retry_class"]
        )
        assert not record.web_invoked and record.mcp_session_id == data["mcp_session_id"]
    assert not harness.db.handles and harness.cache.writes == harness.cache.reads == 0


def test_auth_middleware_precedes_sql_tool(rpc: Rpc, harness: Harness) -> None:
    for token, status, reason in (
        (None, 401, "UNAUTHENTICATED"),
        (rpc.user, 403, "AUTHORIZATION_DENIED"),
        (rpc.token(audience="atlas-rag-mcp"), 403, "AUTHORIZATION_DENIED"),
    ):
        resp = rpc.post(
            "tools/call", token, {"name": SQL, "arguments": {"sql": "SELECT id FROM orders"}}
        )
        assert resp.status_code == status and resp.json()["reason_code"] == reason
    assert not harness.db.handles
    with harness.uow() as u:
        assert not u.audit_traces.list_recent(principal_id="alice")


def test_unconfigured_resources_are_lazy_and_redacted(
    monkeypatch: pytest.MonkeyPatch, harness: Harness
) -> None:
    for key in ("CONTROL_PLANE_POSTGRES_DSN", "WAREHOUSE_RO_POSTGRES_DSN"):
        monkeypatch.delenv(key, raising=False)
    for factory, reason in (
        (None, "PERSISTENCE_UNCONFIGURED"),
        (harness.uow, "WAREHOUSE_UNCONFIGURED"),
    ):
        with clients(create_data_mcp_app(AUTH, uow_factory=factory)) as client:
            assert client.mcp.get("/healthz").status_code == 200
            token = client.token()
            assert client.call(SCOPE, token)["status"] == "OK"
            listed = client.call(LIST, token)
            assert listed["reason_code"] == ("OK" if factory else "PERSISTENCE_UNCONFIGURED")
            data = client.call(SQL, token, sql="SELECT id FROM orders")
            assert (data["status"], data["reason_code"], data["result"]) == ("ERROR", reason, None)
            assert "Traceback" not in json.dumps(data)


def test_missing_epoch_and_sql_scope_do_not_reach_warehouse(rpc: Rpc, harness: Harness) -> None:
    token = rpc.token(user=rpc.issue_user(authorized_domains=["sales", "missing"]))
    for tool, args in (
        (LIST, {}),
        (DESCRIBE, {"asset_id": "orders"}),
        (METRIC, {"domain_id": "missing", "metric_code": "m"}),
        (SQL, {"sql": "SELECT id FROM orders"}),
    ):
        data = rpc.call(tool, token, **args)
        assert (data["status"], data["reason_code"]) == ("ERROR", "INFRASTRUCTURE_OR_EPOCH_FAILURE")
    for scope in ([], ["hr"]):
        data = rpc.call(SQL, rpc.token(), sql="SELECT id FROM orders", requested_domains=scope)
        assert (data["status"], data["reason_code"], data["result"]) == (
            "DENIED",
            "AUTHORIZATION_DENIED",
            None,
        )
    assert not harness.db.handles


def test_lifespan_waits_for_inflight_warehouse_cleanup(harness: Harness) -> None:
    started, interrupted, closed = Event(), Event(), Event()

    class PendingRead:
        async def execute(
            self,
            *,
            decision: CompiledSqlDecision,
            max_payload_bytes: int,
            cancel_handle: CancelHandle,
        ) -> WarehouseQueryResult:
            cancel_handle.register(interrupted.set)
            started.set()
            try:
                await asyncio.Future[None]()
            finally:
                await asyncio.sleep(0)
                closed.set()
            raise AssertionError("unreachable")

    app = create_data_mcp_app(AUTH, uow_factory=harness.uow, warehouse_executor=PendingRead())

    async def send_sql(token: str) -> Response:
        # Give the HTTP request its own client. TestClient owns the ASGI lifespan
        # and may close its own sync transport while the server is shutting down.
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://localhost:8101"
        ) as client:
            return await client.post(
                "/mcp",
                headers={
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/json, text/event-stream",
                },
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": SQL, "arguments": {"sql": "SELECT id FROM orders"}},
                },
            )

    with clients(app) as rpc:
        assert rpc.mcp.portal is not None
        call = rpc.mcp.portal.start_task_soon(send_sql, rpc.token("trace_shutdown"))
        assert started.wait(3)
    assert interrupted.is_set() and closed.is_set()
    response = call.result(timeout=2)
    if response.status_code == 200:
        result = json.loads(response.json()["result"]["content"][0]["text"])
        assert result["reason_code"] == "QUERY_CANCELLED" and result["result"] is None
    else:
        # The stateless MCP session may close the JSON-RPC channel during teardown.
        assert response.status_code == 500 and "error" in response.json()


def test_policy_cap_and_ambiguous_binding_are_hidden(rpc: Rpc, harness: Harness) -> None:
    with harness.uow() as u:
        origin = u.asset_bindings.get_by_id("staff")
        u.asset_bindings.create(
            origin.model_copy(
                update={"binding_id": "ambiguous", "derived_warehouse_table": "orders"}
            )
        )
        u.commit()
    token = rpc.token(user=rpc.issue_user(clearance="RESTRICTED"))
    description = rpc.call(DESCRIBE, token, asset_id="orders")
    assert description["bindings"] == []
    assert [c["column_name"] for c in description["asset"]["schema_columns"]] == [
        "id",
        "status",
        "amount",
    ]


def test_real_executor_lazily_opens_and_closes_default_warehouse_dsn(
    monkeypatch: pytest.MonkeyPatch, harness: Harness
) -> None:
    driver = Driver(((42,),))
    connects = []

    def connect(dsn: str, *, autocommit: bool, connect_timeout: int) -> Driver:
        connects.append((dsn, autocommit, connect_timeout))
        return driver

    monkeypatch.setattr("services.data_mcp.server.psycopg.connect", connect)
    monkeypatch.delenv("WAREHOUSE_RO_POSTGRES_DSN", raising=False)
    with clients(create_data_mcp_app(AUTH, uow_factory=harness.uow)) as rpc:
        token = rpc.token("trace_driver")
        assert rpc.call(SCOPE, token)["status"] == "OK" and not connects
        monkeypatch.setenv("WAREHOUSE_RO_POSTGRES_DSN", "dbname=warehouse")
        result = rpc.call(SQL, token, sql="SELECT id FROM orders")
        assert result["status"] == "OK" and result["result"]["rows"] == [[42]]
        assert connects == [("dbname=warehouse", False, 5)] and driver.closed == 1
        assert driver.commands[0] == "SET TRANSACTION READ ONLY"
        assert driver.commands[-1] != "SELECT id FROM orders"


def test_wrong_control_plane_database_closed_without_query(monkeypatch: pytest.MonkeyPatch) -> None:
    class WrongDatabase:
        dbname = "warehouse"

        def __init__(self) -> None:
            self.info = self
            self.closed = False

        def close(self) -> None:
            self.closed = True

    conn = WrongDatabase()
    monkeypatch.setenv("CONTROL_PLANE_POSTGRES_DSN", "dbname=warehouse")
    monkeypatch.setattr("services.data_mcp.server.psycopg.connect", lambda *args, **kwargs: conn)
    with clients(create_data_mcp_app(AUTH)) as rpc:
        result = rpc.call(LIST, rpc.token())
    assert result["status"] == "ERROR" and result["reason_code"] == "PERSISTENCE_FAILURE"
    assert conn.closed


@pytest.mark.parametrize("registered", ["ORDERS", '"derived" . "orders"', "Derived.Orders"])
def test_competing_physical_spelling_rechecks_cached_read(
    rpc: Rpc, harness: Harness, registered: str
) -> None:
    assert rpc.call(SQL, rpc.token("trace_before"), sql="SELECT id FROM orders")["status"] == "OK"
    with harness.uow() as u:
        competitor = u.asset_bindings.get_by_id("staff").model_copy(
            update={"binding_id": "other_owner", "derived_warehouse_table": registered}
        )
        u.asset_bindings.create(competitor)
        u.commit()
    token = rpc.token("trace_collision")
    assert rpc.call(DESCRIBE, token, asset_id="orders")["bindings"] == []
    blocked = rpc.call(SQL, token, sql="SELECT id FROM orders")
    assert (blocked["status"], blocked["decision"]["retry_class"], blocked["result"]) == (
        "DENIED",
        "TERMINAL_BLOCK",
        None,
    )
    assert len(harness.db.handles) == 1


@pytest.mark.parametrize(
    "restriction",
    ["no_grant", "denied_column", "high_column", "unregistered_column", "cap", "foreign_target"],
)
def test_metric_requires_same_snapshot_target_and_formula_grants(
    rpc: Rpc, harness: Harness, restriction: str
) -> None:
    token = rpc.token(user=rpc.issue_user(clearance="RESTRICTED"))
    assert rpc.call(METRIC, token, domain_id="sales", metric_code="revenue")["status"] == "OK"
    with harness.uow() as u:
        registered = u.semantic_metrics.get_by_code("sales", "revenue")
        if restriction == "no_grant":
            policy = u.rbac_policies.get_by_id("orders")
            u.rbac_policies.upsert(
                policy.model_copy(update={"is_active": False}), audit=audit("revoke_metric")
            )
        else:
            changes: dict[str, dict[str, Any]] = {
                "denied_column": {"sql_expression": "count(email)"},
                "high_column": {"sql_expression": "count(salary)"},
                "unregistered_column": {"sql_expression": "sum(unregistered_field)"},
                "cap": {"classification": ClearanceLevel.RESTRICTED},
                "foreign_target": {"target_derived_table": "derived.staff"},
            }
            change = changes[restriction]
            u.semantic_metrics.upsert(
                registered.model_copy(update=change), audit=audit("restrict_metric")
            )
        u.commit()
    missing = rpc.call(METRIC, token, domain_id="sales", metric_code="missing")
    assert missing["reason_code"] == "AUTHORIZATION_DENIED"
    assert rpc.call(METRIC, token, domain_id="sales", metric_code="revenue") == missing


def test_column_deny_spelling_applies_to_both_catalog_and_query(rpc: Rpc, harness: Harness) -> None:
    with harness.uow() as u:
        p = u.rbac_policies.get_by_id("orders")
        u.rbac_policies.upsert(
            p.model_copy(update={"denied_columns": ("EMAIL",)}), audit=audit("column_deny")
        )
        u.commit()
    token = rpc.token()
    assert "email" not in json.dumps(rpc.call(DESCRIBE, token, asset_id="orders"))
    blocked = rpc.call(SQL, token, sql="SELECT email FROM orders")
    assert (blocked["decision"]["violated_rule_id"], blocked["result"]) == ("SEC-08", None)
    assert not harness.db.handles
