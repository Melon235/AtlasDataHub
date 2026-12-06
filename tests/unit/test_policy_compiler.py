"""Offline PostgreSQL AST decisions over a sealed catalog snapshot."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import sqlglot
from pydantic import ValidationError
from sqlglot import exp

from scripts.check_import_boundaries import check_repository
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AssetType,
    ClearanceLevel,
    ColumnMaskingRule,
    DataAssetSpec,
    Principal,
    RbacPolicySpec,
    RetryClass,
    SqlDecisionOutcome,
)
from services.data_mcp import policy_compiler
from services.data_mcp.policy_compiler import (
    PolicyCompilationContext,
    PolicyCompiler,
    build_sql_decision_audit,
    compute_canonical_sql_hash,
    compute_policy_digest,
)


def snapshot(**updates: Any) -> PolicyCompilationContext:
    assets = {}
    bindings = {}
    for name, domain in (("orders", "sales"), ("regions", "sales"), ("staff", "hr")):
        cols = [ColumnMaskingRule(column_name=c, data_type="text") for c in ("id", "status")]
        if name == "orders":
            cols.extend(
                [
                    ColumnMaskingRule(column_name="email", data_type="text"),
                    ColumnMaskingRule(
                        column_name="salary",
                        data_type="int",
                        classification=ClearanceLevel.RESTRICTED,
                    ),
                ]
            )
        assets[name] = DataAssetSpec(
            asset_id=name,
            domain_id=domain,
            asset_name=name,
            asset_type=AssetType.DERIVED_TABLE,
            schema_columns=tuple(cols),
        )
        key = f"derived.{name}"
        bindings[key] = (
            AssetBindingSpec(
                binding_id=name, asset_id=name, domain_id=domain, derived_warehouse_table=key
            ),
        )
    policies = tuple(
        RbacPolicySpec(
            policy_id=name,
            principal_match="role:analyst",
            domain_id="sales",
            allowed_assets=(name,),
            max_clearance=ClearanceLevel.INTERNAL,
            denied_columns=("email",) if name == "orders" else (),
            row_filter_sql="status = 'paid'" if name == "orders" else None,
        )
        for name in ("orders", "regions")
    )
    data = dict(
        principal=Principal(
            principal_id="alice",
            subject="alice",
            roles=("analyst",),
            authorized_domains=("sales",),
            clearance=ClearanceLevel.INTERNAL,
        ),
        effective_domains=("sales",),
        domain_epochs={"sales": 4},
        trace_id="trace_001",
        policies=policies,
        assets_by_id=assets,
        bindings_by_derived_table=bindings,
    )
    return PolicyCompilationContext.model_validate(data | updates)


@pytest.mark.parametrize(
    ("query", "rule"),
    [
        ("SELECT 1; SELECT 2", "01"),
        ("SELECT 1;;", "01"),
        ("UPDATE orders SET id=2", "02"),
        ("DROP TABLE orders", "02"),
        ("WITH d AS (DELETE FROM orders RETURNING *) SELECT * FROM d", "02"),
        ("SELECT id FROM pg_catalog.foo", "03"),
        ("SELECT * FROM pg_roles", "03"),
        ("SELECT id FROM information_schema.tables", "03"),
        ("SELECT id FROM pg_temp.t", "03"),
        ("SELECT 1", "05"),
        ("SELECT * FROM unknown", "05"),
        ("SELECT id FROM derived.staff", "05"),
        ("SELECT id FROM orders UNION SELECT id FROM derived.staff", "06"),
        ("SELECT id FROM orders WHERE id IN (SELECT id FROM derived.staff)", "06"),
        ("WITH x AS (SELECT id FROM derived.staff) SELECT id FROM x", "06"),
        ("SELECT o.id FROM orders o JOIN derived.staff s ON s.id=o.id", "06"),
        ("WITH orders AS (SELECT id FROM regions) SELECT id FROM orders", "07"),
        ("WITH RECURSIVE x AS (SELECT id FROM regions) SELECT id FROM x", "07"),
        ("WITH x AS (SELECT id FROM regions),x AS (SELECT id FROM regions) SELECT id FROM x", "07"),
        ("WITH pg_roles AS (SELECT id FROM regions) SELECT id FROM pg_roles", "07"),
        ("SELECT * FROM orders", "08"),
        ("SELECT o.* FROM orders o", "08"),
        ("SELECT email FROM orders", "08"),
        ("SELECT salary FROM orders", "08"),
        ("SELECT id FROM orders WHERE email='a'", "08"),
        ("SELECT id FROM orders WHERE salary>1", "08"),
        ("SELECT id FROM orders GROUP BY id HAVING MAX(salary)>1", "08"),
        ("SELECT id FROM orders ORDER BY email", "08"),
        ("SELECT o.id FROM orders o JOIN regions r ON r.id=o.email", "08"),
        ("SELECT id FROM raw_restricted.orders", "09"),
        ("SELECT id FROM orders LIMIT -1", "11"),
        ("SELECT id FROM orders LIMIT 1+2", "11"),
        ("SELECT id FROM orders LIMIT 0", "11"),
        ("SELECT id FROM orders LIMIT ALL", "11"),
        ("SELECT $$hello$$ FROM regions", "12"),
        ("SELECT $tag$abc$tag$ FROM regions", "12"),
        ("SELECT /*+ hint */ id FROM regions", "12"),
        ("SELECT id INTO tmp FROM orders", "13"),
        ("SELECT * FROM regions FOR UPDATE", "13"),
        ("SELECT id FROM regions FOR SHARE", "13"),
        ("SELECT id FROM regions FOR KEY SHARE", "13"),
        ("SELECT id FROM regions FOR NO KEY UPDATE", "13"),
        ("", "17"),
        ("   ", "17"),
        ("/* comment */", "17"),
        ("SELECT\x00", "17"),
        ("SELECT\x01", "17"),
        ("x" * 16385, "17"),
        ("SELECT ( FROM pg_roles", "18"),
    ],
)
def test_terminal(query: str, rule: str) -> None:
    decision = PolicyCompiler.compile(query, snapshot())
    assert decision.violated_rule_id == f"SEC-{rule}"
    assert decision.outcome == SqlDecisionOutcome.TERMINAL_BLOCK
    assert decision.retry_class == RetryClass.TERMINAL_BLOCK
    assert decision.compiled_sql is None and not decision.referenced_tables


@pytest.mark.parametrize(
    "function",
    [
        "pg_sleep(1)",
        "dblink_connect('x')",
        "current_setting('x')",
        "pg_read_file('x')",
        "lo_import('x')",
        "pg_advisory_lock(1)",
        "inet_server_addr()",
        "version()",
        "current_database()",
        "current_user",
        "session_user",
        "other.custom_fn(id)",
    ],
)
def test_function_filter(function: str) -> None:
    result = PolicyCompiler.compile(f"SELECT {function} FROM regions", snapshot())
    assert (result.violated_rule_id, result.compiled_sql) == ("SEC-04", None)


@pytest.mark.parametrize(
    ("query", "tables"),
    [
        ("SELECT /* normal comment */ id FROM orders", ("derived.orders",)),
        ("SELECT COUNT(*) FROM orders", ("derived.orders",)),
        ("SELECT id FROM regions; -- trailing comment", ("derived.regions",)),
        ("(SELECT id FROM regions)", ("derived.regions",)),
        ("SELECT (SELECT MAX(id) FROM regions) FROM orders", ("derived.orders", "derived.regions")),
        (
            "SELECT id FROM orders INTERSECT SELECT id FROM regions",
            ("derived.orders", "derived.regions"),
        ),
        (
            "SELECT id FROM orders EXCEPT SELECT id FROM regions",
            ("derived.orders", "derived.regions"),
        ),
        ("SELECT * FROM derived.regions", ("derived.regions",)),
        ("SELECT r.* FROM regions r", ("derived.regions",)),
        ("WITH x AS (SELECT id FROM orders) SELECT * FROM x", ("derived.orders",)),
        ("SELECT id AS sales_id FROM orders ORDER BY sales_id", ("derived.orders",)),
        (
            "SELECT id FROM orders UNION ALL SELECT id FROM regions",
            ("derived.orders", "derived.regions"),
        ),
        (
            "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM regions r WHERE r.id=o.id)",
            ("derived.orders", "derived.regions"),
        ),
    ],
)
def test_allowed(query: str, tables: tuple[str, ...]) -> None:
    decision = PolicyCompiler.compile(query, snapshot(), decision_id="decision1")
    assert decision.outcome == SqlDecisionOutcome.ALLOW, decision
    assert decision.retry_class == RetryClass.NONE
    assert decision.decision_id == "decision1" and decision.referenced_tables == tables
    assert decision.compiled_sql and "comment" not in decision.compiled_sql
    tree = sqlglot.parse_one(decision.compiled_sql, read="postgres")
    assert all(isinstance(star.parent, exp.Count) for star in tree.find_all(exp.Star))
    if "r.*" in query or query == "SELECT * FROM derived.regions":
        assert isinstance(tree, exp.Select)
        assert tree.named_selects == ["id", "status"]
    assert tree.args["limit"].expression.name == "1000"


@pytest.mark.parametrize(
    ("query", "retry"),
    [
        ("SELECT ( FROM regions", RetryClass.SYNTAX_REPAIRABLE),
        ("SELECT typo FROM regions", RetryClass.SCHEMA_MISMATCH_REPAIRABLE),
        ("SELECT r.typo FROM regions r", RetryClass.SCHEMA_MISMATCH_REPAIRABLE),
    ],
)
def test_repair(query: str, retry: RetryClass) -> None:
    result = PolicyCompiler.compile(query, snapshot())
    assert result.retry_class == retry
    assert result.outcome == SqlDecisionOutcome.REPAIRABLE_REJECT and result.compiled_sql is None


def test_rls_before_join_and_outer_disjunction() -> None:
    ctx = snapshot()
    additional = ctx.policies[0].model_copy(
        update={"policy_id": "another", "row_filter_sql": "id = 1 OR id = 2"}
    )
    ctx = snapshot(policies=(*ctx.policies, additional))
    result = PolicyCompiler.compile(
        "SELECT o.id FROM orders o LEFT JOIN orders p ON p.id=o.id WHERE o.status = 'paid' OR 1=1 LIMIT 999999",
        ctx,
    )
    assert result.compiled_sql and result.applied_limit == 1000
    tree = sqlglot.parse_one(result.compiled_sql, read="postgres")
    assert isinstance(tree.args["where"].this, exp.Or)
    wrappers = list(tree.find_all(exp.Subquery))
    assert len(wrappers) == 2
    for wrapper in wrappers:
        assert wrapper.this.named_selects == ["id", "status"]
        predicate = wrapper.this.args["where"].this
        assert isinstance(predicate, exp.And) and predicate.find(exp.Or)
        assert {lit.name for lit in predicate.find_all(exp.Literal)} == {"1", "2", "paid"}
        assert wrapper.this.args["offset"].expression.name == "0"


@pytest.mark.parametrize(
    "predicate",
    ["id IN (SELECT id FROM regions)", "pg_sleep(1)", "id=1; SELECT 2", "other.id=2", "typo=1"],
)
def test_invalid_rls(predicate: str) -> None:
    p = snapshot().policies[0].model_copy(update={"row_filter_sql": predicate})
    result = PolicyCompiler.compile("SELECT id FROM orders", snapshot(policies=(p,)))
    assert (result.violated_rule_id, result.retry_class) == ("SEC-10", RetryClass.TERMINAL_BLOCK)


@pytest.mark.parametrize(
    "variant",
    ["ambiguous", "mask", "inactive", "no-policy", "mismatch", "over-clearance", "empty-schema"],
)
def test_incomplete_metadata(variant: str) -> None:
    ctx = snapshot()
    key = "derived.regions"
    binding = ctx.bindings_by_derived_table[key][0]
    asset = ctx.assets_by_id["regions"]
    updates: dict[str, Any] = {}
    rule = "SEC-05"
    if variant == "ambiguous":
        updates["bindings_by_derived_table"] = {
            key: (binding, binding.model_copy(update={"asset_id": "orders"}))
        }
    if variant == "mask":
        updates["bindings_by_derived_table"] = {
            key: (binding.model_copy(update={"masking_pushed_down": False}),)
        }
        rule = "SEC-09"
    if variant == "inactive":
        updates["assets_by_id"] = {"regions": asset.model_copy(update={"is_active": False})}
    if variant == "no-policy":
        updates["policies"] = ()
    if variant == "mismatch":
        updates["bindings_by_derived_table"] = {
            key: (binding.model_copy(update={"domain_id": "hr"}),)
        }
    if variant == "over-clearance":
        updates["assets_by_id"] = {
            "regions": asset.model_copy(update={"classification": ClearanceLevel.RESTRICTED})
        }
    if variant == "empty-schema":
        updates["assets_by_id"] = {"regions": asset.model_copy(update={"schema_columns": ()})}
        rule = "SEC-08"
    result = PolicyCompiler.compile("SELECT * FROM regions", snapshot(**updates))
    assert (result.violated_rule_id, result.compiled_sql) == (rule, None)


def test_snapshot_scope_digest_and_hash() -> None:
    invalid: tuple[dict[str, Any], ...] = (
        {"effective_domains": ()},
        {"effective_domains": ("hr",)},
        {"domain_epochs": {}},
        {"domain_epochs": {"sales": 0}},
    )
    for update in invalid:
        with pytest.raises(ValidationError):
            snapshot(**update)
    ctx = snapshot()
    with pytest.raises(ValidationError):
        ctx.model_copy(update={"domain_epochs": {}})
    with pytest.raises(TypeError):
        ctx.domain_epochs["sales"] = 8
    assert PolicyCompilationContext.model_validate_json(ctx.model_dump_json()) == ctx
    digest = compute_policy_digest(ctx)
    assert digest == compute_policy_digest(
        snapshot(policies=tuple(reversed(ctx.policies)), trace_id="other")
    )
    assert digest != compute_policy_digest(snapshot(domain_epochs={"sales": 5}))
    assert digest != compute_policy_digest(snapshot(policies=()))
    a, b = (
        PolicyCompiler.compile(query, ctx)
        for query in ("select id from regions limit 2", "SELECT id FROM regions /*x*/ LIMIT 2")
    )
    assert a.applied_limit == 2 and a.compiled_sql and b.compiled_sql
    assert compute_canonical_sql_hash(a.compiled_sql) == compute_canonical_sql_hash(b.compiled_sql)


def test_roundtrip_rejects_changed_projection(monkeypatch: pytest.MonkeyPatch) -> None:
    render = policy_compiler._sql

    def changed(tree: exp.Expression) -> str:
        return render(tree).replace('AS "id"', 'AS "changed"', 1)

    monkeypatch.setattr(policy_compiler, "_sql", changed)
    result = PolicyCompiler.compile("SELECT id FROM regions", snapshot())
    assert (result.violated_rule_id, result.retry_class, result.compiled_sql) == (
        "SEC-19",
        RetryClass.TERMINAL_BLOCK,
        None,
    )


@pytest.mark.parametrize("module", ["psycopg", "httpx", "pathlib", "socket", "mcp"])
def test_compiler_import_boundary(tmp_path: Path, module: str) -> None:
    file = tmp_path / "services/data_mcp/policy_compiler.py"
    file.parent.mkdir(parents=True)
    file.write_text(f"import {module}\n")
    assert any(module in v.message for v in check_repository(tmp_path))


@pytest.mark.parametrize("subject", ["alice", "analyst", "role:analyst"])
def test_matching_subject_and_intersection_of_policy_grants(subject: str) -> None:
    ctx = snapshot()
    policy = ctx.policies[1].model_copy(update={"principal_match": subject})
    extra = policy.model_copy(update={"policy_id": "second", "denied_columns": ("status",)})
    foreign = policy.model_copy(update={"principal_match": "nobody", "denied_columns": ("id",)})
    inactive = foreign.model_copy(update={"principal_match": subject, "is_active": False})
    ctx = snapshot(policies=(extra, policy, foreign, inactive))
    assert PolicyCompiler.compile("SELECT id FROM regions", ctx).compiled_sql
    assert PolicyCompiler.compile("SELECT status FROM regions", ctx).violated_rule_id == "SEC-08"
    assert (
        PolicyCompiler.compile(
            "SELECT id FROM regions", snapshot(policies=(inactive, foreign))
        ).violated_rule_id
        == "SEC-05"
    )


def test_column_policy_cap_even_when_principal_can_read_restricted() -> None:
    ctx = snapshot()
    principal = ctx.principal.model_copy(update={"clearance": ClearanceLevel.RESTRICTED})
    result = PolicyCompiler.compile("SELECT salary FROM orders", snapshot(principal=principal))
    assert result.violated_rule_id == "SEC-08" and result.compiled_sql is None


def test_count_with_undeclared_columns_and_schema_pinning() -> None:
    ctx = snapshot()
    binding = ctx.bindings_by_derived_table["derived.regions"][0].model_copy(
        update={"derived_warehouse_table": "regions"}
    )
    ctx = snapshot(
        bindings_by_derived_table={"regions": (binding,)},
        assets_by_id={
            "regions": ctx.assets_by_id["regions"].model_copy(update={"schema_columns": ()})
        },
    )
    for name in ("regions", "derived.regions"):
        result = PolicyCompiler.compile(f"SELECT count(*) FROM {name}", ctx)
        assert result.referenced_tables == ("derived.regions",) and result.compiled_sql
        tree = sqlglot.parse_one(result.compiled_sql, read="postgres")
        assert [(table.db, table.name) for table in tree.find_all(exp.Table)] == [
            ("derived", "regions")
        ]
    assert PolicyCompiler.compile("SELECT * FROM regions", ctx).violated_rule_id == "SEC-08"


@pytest.mark.parametrize(
    ("query", "outcome"),
    [
        ("SELECT id FROM regions", SqlDecisionOutcome.ALLOW),
        ("SELECT typo FROM regions", SqlDecisionOutcome.REPAIRABLE_REJECT),
        ("SELECT id FROM raw_restricted.orders", SqlDecisionOutcome.TERMINAL_BLOCK),
    ],
)
def test_decision_audit_for_each_outcome(query: str, outcome: SqlDecisionOutcome) -> None:
    ctx = snapshot()
    d = PolicyCompiler.compile(query, ctx)
    now = datetime(2026, 12, 6, tzinfo=UTC)
    audit = build_sql_decision_audit(d, ctx, created_at=now)
    assert audit.sql_decision_outcome == outcome and audit.retry_class == d.retry_class
    assert audit.principal_id == ctx.principal.principal_id and audit.trace_id == ctx.trace_id
    assert audit.mcp_session_id == f"mcp_{ctx.trace_id}" and not audit.web_invoked
    assert audit.created_at == now and query not in audit.model_dump_json()
    with pytest.raises(ValueError):
        build_sql_decision_audit(d, snapshot(trace_id="trace_002"), created_at=now)


def test_projection_growth_is_checked_before_optimizer(monkeypatch: pytest.MonkeyPatch) -> None:
    # Model normal expressions with a tiny budget. No large AST is allocated.
    tree = sqlglot.parse_one(
        "SELECT id + 1 AS first_value, first_value AS second_value FROM regions"
    )
    assert isinstance(tree, exp.Select)
    exact = policy_compiler._projection_cost(tree, 64, {})
    assert exact > sum(1 for projection in tree.selects for _ in projection.walk())
    with pytest.raises(policy_compiler._Reject) as rejected:
        policy_compiler._projection_cost(tree, exact - 1, {})
    assert rejected.value.rule == "SEC-17"

    def unexpected(*args: Any, **kwargs: Any) -> None:
        pytest.fail("optimizer received a projection wider than the configured bound")

    monkeypatch.setattr(policy_compiler, "_MAX_TARGET_COLUMNS", 1)
    monkeypatch.setattr(policy_compiler, "qualify", unexpected)
    decision = PolicyCompiler.compile("SELECT * FROM regions", snapshot())
    assert decision.violated_rule_id == "SEC-17"
    assert decision.retry_class == RetryClass.TERMINAL_BLOCK and decision.compiled_sql is None
