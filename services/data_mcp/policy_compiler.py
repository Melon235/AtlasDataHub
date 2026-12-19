"""Pure PostgreSQL authorization and rewriting over a single governance snapshot."""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType
from typing import Annotated, Any, Self

import sqlglot
from pydantic import (
    Field,
    SerializerFunctionWrapHandler,
    StrictInt,
    field_serializer,
    model_validator,
)
from sqlglot import ErrorLevel, exp
from sqlglot.errors import OptimizeError, SqlglotError, TokenError
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, traverse_scope
from sqlglot.schema import MappingSchema
from sqlglot.tokenizer_core import TokenType

from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AuditTraceRecord,
    ClearanceLevel,
    CompiledSqlDecision,
    DataAssetSpec,
    DomainSlug,
    FrozenContractModel,
    MaskingStrategy,
    McpTraceCorrelation,
    NonBlankStr,
    Principal,
    RbacPolicySpec,
    RetryClass,
    SemanticMetricSpec,
    SqlDecisionOutcome,
)
from services.control_plane.schemas.physical_names import collision_key


class PolicyCompilationContext(FrozenContractModel):
    principal: Principal
    trace_id: NonBlankStr
    effective_domains: tuple[DomainSlug, ...]
    domain_epochs: dict[str, Annotated[StrictInt, Field(ge=1)]]
    assets_by_id: dict[str, DataAssetSpec]
    bindings_by_derived_table: dict[str, tuple[AssetBindingSpec, ...]]
    policies: tuple[RbacPolicySpec, ...]
    max_limit: int = Field(default=1000, ge=1, le=10000)
    max_sql_length: int = Field(default=16384, ge=64, le=65536)
    enforced_timeout_ms: int = Field(default=5000, ge=100, le=5000)

    @model_validator(mode="after")
    def _seal_snapshot(self) -> Self:
        domains = self.principal.resolve_effective_domains(self.effective_domains)
        if not self.domain_epochs.keys() >= set(domains):
            raise ValueError("Missing effective domain epoch")
        object.__setattr__(self, "effective_domains", domains)
        bindings: dict[str, list[AssetBindingSpec]] = {}
        for name, entries in self.bindings_by_derived_table.items():
            bindings.setdefault(collision_key(name), []).extend(entries)
        object.__setattr__(
            self, "bindings_by_derived_table", {k: tuple(v) for k, v in bindings.items()}
        )
        for field in ("domain_epochs", "assets_by_id", "bindings_by_derived_table"):
            object.__setattr__(self, field, MappingProxyType(dict(getattr(self, field))))
        return self

    def model_copy(self, *, update: Mapping[str, Any] | None = None, deep: bool = False) -> Self:
        # Pydantic's default update skips validators and could install a mutable scope.
        return type(self).model_validate(self.model_dump() | dict(update or {}))

    @field_serializer("domain_epochs", "assets_by_id", "bindings_by_derived_table", mode="wrap")
    def _serialize_index(self, value: Any, handler: SerializerFunctionWrapHandler) -> Any:
        return handler(dict(value))


def _matching(context: PolicyCompilationContext) -> tuple[RbacPolicySpec, ...]:
    p = context.principal
    subjects = {p.principal_id, *p.roles, *(f"role:{role}" for role in p.roles)}
    return tuple(
        policy
        for policy in context.policies
        if policy.is_active
        and not policy.principal_match.startswith("requestable:")
        and policy.principal_match in subjects
        and policy.domain_id in context.effective_domains
    )


def _json(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def compute_policy_digest(context: PolicyCompilationContext) -> str:
    policies = []
    for policy in _matching(context):
        item = policy.model_dump(mode="json")
        for field in ("denied_columns", "allowed_assets"):
            item[field] = sorted(set(item[field]))
        policies.append(item)
    return _sha(
        _json(
            {
                "principal_id": context.principal.principal_id,
                "tenant_id": context.principal.tenant_id,
                "roles": sorted(context.principal.roles),
                "clearance": context.principal.clearance,
                "domain_epochs": {d: context.domain_epochs[d] for d in context.effective_domains},
                "policies": sorted(policies, key=_json),
            }
        )
    )


def compute_canonical_sql_hash(compiled_sql: str) -> str:
    """Hash the exact canonical PostgreSQL text emitted by an ALLOW decision."""
    return _sha(compiled_sql)


def build_sql_decision_audit(
    decision: CompiledSqlDecision, context: PolicyCompilationContext, *, created_at: datetime
) -> AuditTraceRecord:
    """Build the SEC-20 append payload; persistence and the clock belong to the caller."""
    if (
        decision.trace_id != context.trace_id
        or decision.principal_id != context.principal.principal_id
        or decision.policy_digest != compute_policy_digest(context)
    ):
        raise ValueError("SQL decision does not belong to this authorization context")
    return AuditTraceRecord(
        trace_id=decision.trace_id,
        principal_id=decision.principal_id,
        mcp_session_id=McpTraceCorrelation.from_trace_id(decision.trace_id).mcp_session_id,
        action="compile_warehouse_sql",
        effective_domains=context.effective_domains,
        sql_decision_outcome=decision.outcome,
        retry_class=decision.retry_class,
        status_code=decision.outcome.value,
        created_at=created_at,
    )


class _Reject(Exception):
    def __init__(self, rule: str, retry: RetryClass = RetryClass.TERMINAL_BLOCK):
        self.rule = rule
        self.retry = retry


_QUERY = (exp.Select, exp.Union, exp.Intersect, exp.Except, exp.Subquery)
_IDENTIFIER = re.compile(r"[a-z_][a-z_0-9]{0,62}\Z")
_WRITE = re.compile(
    r"\b(insert|update|delete|drop|alter|create|truncate|copy|grant|revoke|set|call|do|explain|merge|into|vacuum|analyze|lock|show|reset|commit|rollback|begin|execute|prepare|listen|notify|load|discard|refresh|reindex|cluster)\b",
    re.I,
)
_RISK = re.compile(
    r";|\b(pg_\w*|information_schema|raw_restricted|staging_derived|dblink\w*|lo_\w+|current_\w+|session_user|set_config|query_to_\w+|table_to_\w+|version|inet_server_addr)\b",
    re.I,
)
_DOLLAR = re.compile(r"\$(?:[^\W\d]\w*)?\$")
# Positive grammar: sqlglot also recognizes commands and expressions from other dialects.
_SCALARS = frozenset(
    """
    column identifier literal boolean null paren and or not eq neq gt gte lt lte is in
    between like ilike add sub mul div mod neg case if coalesce lower upper length abs round
""".split()
)
_QUERY_NODES = _SCALARS.union(
    """
    select union intersect except subquery with cte from join where group having order ordered
    limit offset distinct alias table tablealias star count sum avg min max exists tuple
""".split()
)


def _sql(tree: exp.Expression) -> str:
    return tree.sql(dialect="postgres", comments=False, unsupported_level=ErrorLevel.RAISE)


def _one(text: str, maximum: int) -> exp.Expression:
    if len(text) > maximum or not text.strip() or not text.isprintable():
        raise _Reject("SEC-17")
    if _DOLLAR.search(text) or re.search(r"/\*[!+]|sqlglot\s*\.", text, re.I):
        raise _Reject("SEC-12")
    try:
        tokens = sqlglot.Dialect.get_or_raise("postgres").tokenize(text)
        if not tokens:
            raise _Reject("SEC-17")
        if any(t.token_type == TokenType.SEMICOLON for t in tokens[:-1]):
            raise _Reject("SEC-01")
        if tokens[-1].token_type == TokenType.SEMICOLON:
            text = text[: tokens[-1].start]
        parsed = sqlglot.parse(text, read="postgres")
    except SqlglotError as exc:
        if isinstance(exc, TokenError) and "/*" in text:
            raise _Reject("SEC-12") from exc
        if _WRITE.search(text) or _RISK.search(text):
            raise _Reject("SEC-18") from exc
        raise _Reject("SEC-18", RetryClass.SYNTAX_REPAIRABLE) from exc
    if len(parsed) != 1 or parsed[0] is None:
        raise _Reject("SEC-01")
    return parsed[0]


def _shape(tree: exp.Expression, text: str) -> None:
    if tree.find(exp.Into, exp.Lock):
        raise _Reject("SEC-13")
    if tree.find(exp.DML, exp.DDL) or _WRITE.match(text.lstrip()):
        raise _Reject("SEC-02")
    if not isinstance(tree, _QUERY) or tree.find(exp.Command):
        if isinstance(tree, (exp.Command, exp.Alias, exp.Column)) and not (
            _WRITE.search(text) or _RISK.search(text)
        ):
            raise _Reject("SEC-18", RetryClass.SYNTAX_REPAIRABLE)
        raise _Reject("SEC-02")
    for n in tree.walk():
        if isinstance(n, exp.Table):
            if isinstance(n.this, exp.Func):
                raise _Reject("SEC-04")
            if n.db in {"raw_restricted", "staging_derived"}:
                raise _Reject("SEC-09")
            if n.db.startswith("pg_") or n.db == "information_schema" or n.name.startswith("pg_"):
                raise _Reject("SEC-03")
            if any(v for k, v in n.args.items() if k not in {"this", "db", "alias"}):
                raise _Reject("SEC-05")
            if not isinstance(n.this, exp.Identifier) or n.catalog:
                raise _Reject("SEC-05")
        if isinstance(n, exp.Dot) or isinstance(n, exp.Func) and n.key not in _QUERY_NODES:
            raise _Reject("SEC-04")
        if n.key not in _QUERY_NODES:
            raise _Reject("SEC-18")
        # No positional column renaming, implicit join keys, or dialect modifiers.
        if isinstance(n, exp.TableAlias) and n.args.get("columns"):
            raise _Reject("SEC-08")
        if isinstance(n, exp.Join) and (n.args.get("using") or n.args.get("method")):
            raise _Reject("SEC-08")
        if isinstance(n, exp.Column) and (n.db or n.catalog):
            raise _Reject("SEC-08")
        if isinstance(n, exp.Identifier) and len(n.name.encode()) > 63:
            raise _Reject("SEC-18")
        if isinstance(n, exp.Star) and any(n.args.values()):
            raise _Reject("SEC-08")
        if (
            isinstance(n, exp.Literal)
            and not n.is_string
            and len(n.name) > 1000
            and not isinstance(n.parent, exp.Limit)
        ):
            raise _Reject("SEC-17")
        if isinstance(n, exp.Offset) and not (
            isinstance(n.expression, exp.Literal)
            and n.expression.is_int
            and n.expression.name.isdecimal()
        ):
            raise _Reject("SEC-11")
        if isinstance(n, exp.Limit):
            _limit_value(n)


def _limit_value(limit: exp.Expression) -> int:
    value = limit.expression
    if (
        not isinstance(value, exp.Literal)
        or value.is_string
        or not re.fullmatch("[0-9]+", value.name)
    ):
        raise _Reject("SEC-11")
    digits = value.name.lstrip("0")
    if not digits:
        raise _Reject("SEC-11")
    # Any longer integer exceeds the greatest configurable platform limit (10000).
    return int(digits) if len(digits) <= 5 else 10001


@dataclass(frozen=True)
class _Access:
    table: str
    columns: tuple[str, ...]
    denied: frozenset[str]
    predicate: exp.Expression | None
    clearance: ClearanceLevel
    order_keys_visible: bool


def _row_filter(text: str, columns: tuple[str, ...], maximum: int) -> exp.Expression:
    try:
        _one(text, maximum)
        expr = normalize_identifiers(sqlglot.parse_one(text, read="postgres"), dialect="postgres")
        if any(n.key not in _SCALARS for n in expr.walk()):
            raise _Reject("SEC-10")
        root = expr
        while isinstance(root, exp.Paren):
            root = root.this
        if not isinstance(root, (exp.Predicate, exp.Connector, exp.Not, exp.Boolean, exp.Column)):
            raise _Reject("SEC-10")
        for col in expr.find_all(exp.Column):
            if len(col.parts) != 1 or col.name not in columns:
                raise _Reject("SEC-10")
        return expr
    except (_Reject, SqlglotError) as exc:
        raise _Reject("SEC-10") from exc


def asset_policies(
    context: PolicyCompilationContext, asset: DataAssetSpec
) -> tuple[RbacPolicySpec, ...]:
    """Effective grants for catalog projections and physical reads in the same snapshot."""
    if (
        not asset.is_active
        or asset.domain_id not in context.effective_domains
        or not context.principal.clearance.allows(asset.classification)
    ):
        return ()
    return tuple(
        sorted(
            (
                p
                for p in _matching(context)
                if p.domain_id == asset.domain_id
                and asset.asset_id in p.allowed_assets
                and p.max_clearance.allows(asset.classification)
            ),
            key=lambda p: (p.policy_id, p.row_filter_sql or ""),
        )
    )


def denied_asset_columns(
    principal: Principal, asset: DataAssetSpec, policies: tuple[RbacPolicySpec, ...]
) -> frozenset[str]:
    denied = {collision_key(name) for p in policies for name in p.denied_columns}
    for c in asset.schema_columns:
        if (
            collision_key(c.column_name) in denied
            or not principal.clearance.allows(c.classification)
            or any(not p.max_clearance.allows(c.classification) for p in policies)
            or c.masking_strategy == MaskingStrategy.DROP_COLUMN
        ):
            denied.add(c.column_name)
    return frozenset(denied)


def _access(table: exp.Table, context: PolicyCompilationContext, nested: bool) -> _Access:
    rule = "SEC-06" if nested else "SEC-05"
    key = f"{table.db}.{table.name}"
    if not table.db:
        matches = [k for k in context.bindings_by_derived_table if k.split(".")[-1] == table.name]
        if len(matches) != 1:
            raise _Reject(rule)
        key = matches[0]
    else:
        candidates = [
            k
            for k in (key, table.name)
            if k in context.bindings_by_derived_table and (k == key or table.db == "derived")
        ]
        if len(candidates) != 1:
            raise _Reject(rule)
        key = candidates[0]
    # Unqualified catalog entries belong to the managed derived schema, independent
    # of the executor's search_path. Always emit a schema-qualified physical name.
    physical_name = key if "." in key else f"derived.{key}"
    parts = physical_name.split(".")
    if len(parts) != 2 or not all(_IDENTIFIER.fullmatch(p) for p in parts):
        raise _Reject(rule)
    if parts[0] in {"raw_restricted", "staging_derived"}:
        raise _Reject("SEC-09")
    if parts[0].startswith("pg_") or parts[0] == "information_schema" or parts[1].startswith("pg_"):
        raise _Reject("SEC-03")
    bindings = context.bindings_by_derived_table.get(key, ())
    if len(bindings) != 1 or bindings[0].derived_warehouse_table != key:
        raise _Reject(rule)
    binding = bindings[0]
    if not binding.masking_pushed_down:
        raise _Reject("SEC-09")
    asset = context.assets_by_id.get(binding.asset_id)
    if asset is None or binding.asset_id != asset.asset_id or binding.domain_id != asset.domain_id:
        raise _Reject(rule)
    policies = asset_policies(context, asset)
    if not policies:
        raise _Reject(rule)
    columns = tuple(c.column_name for c in asset.schema_columns)
    if len(set(columns)) != len(columns) or not all(_IDENTIFIER.fullmatch(c) for c in columns):
        raise _Reject("SEC-08")
    denied = denied_asset_columns(context.principal, asset, policies)
    filters = [
        _row_filter(p.row_filter_sql, columns, context.max_sql_length)
        for p in policies
        if p.row_filter_sql is not None
    ]
    visible = {
        r.column_name: r.data_type
        for r in asset.schema_columns
        if not r.is_sensitive
        and r.masking_strategy == MaskingStrategy.NONE
        and r.column_name not in denied
    }
    return _Access(
        physical_name,
        columns,
        frozenset(denied),
        exp.and_(*filters) if filters else None,
        min((p.max_clearance for p in policies), key=lambda c: c.rank),
        {"order_id": "bigint", "region": "text", "report_month": "text"}.items() <= visible.items(),
    )


def metric_expression_permitted(metric: SemanticMetricSpec, ctx: PolicyCompilationContext) -> bool:
    """Release a stored formula only if all its inputs are readable on its target."""
    parts = metric.target_derived_table.split(".")
    if len(parts) not in (1, 2) or not all(_IDENTIFIER.fullmatch(p) for p in parts):
        return False
    table = exp.table_(parts[-1], db=parts[0] if len(parts) == 2 else "derived")
    try:
        grant = _access(table, ctx, nested=False)
        if not grant.clearance.allows(metric.classification):
            return False
        # The caller receives the original formula, including comments. Admit a
        # single comment-free scalar/aggregate over the target's visible columns.
        text = metric.sql_expression
        if ";" in text or "/*" in text or "--" in text:
            return False
        expression = normalize_identifiers(_one(text, ctx.max_sql_length), dialect="postgres")
        for node in expression.walk():
            if node.key not in _SCALARS | {"count", "sum", "avg", "min", "max", "distinct", "star"}:
                return False
            if isinstance(node, exp.Star) and not isinstance(node.parent, exp.Count):
                return False
            if isinstance(node, exp.Column) and (
                node.name not in grant.columns
                or node.name in grant.denied
                or node.table not in ("", table.name)
                or node.db
                or node.catalog
            ):
                return False
        return True
    except (_Reject, SqlglotError, RecursionError):
        return False


def _sources(tree: exp.Expression) -> list[tuple[Scope, exp.Table]]:
    physical = []
    seen = set()
    for scope in traverse_scope(tree):
        for node, source in scope.selected_sources.values():
            if isinstance(node, exp.Table):
                seen.add(id(node))
                if isinstance(source, exp.Table):
                    physical.append((scope, node))
                elif node.db:
                    raise _Reject("SEC-06")
    if any(id(t) not in seen for t in tree.find_all(exp.Table)):
        raise _Reject("SEC-06")
    return physical


# PostgreSQL's maximum number of columns in a result set.
_MAX_TARGET_COLUMNS = 1664


def _projection_cost(select: exp.Select, budget: int, nested: dict[int, int]) -> int:
    # sqlglot can inline an earlier projection and copy it again in GROUP BY.
    # Count copies before qualify(), using the already measured nested scopes.
    aliases: dict[str, int] = {}
    positions: list[int] = []

    def cost(expr: exp.Expression) -> int:
        size = 0
        for node in expr.walk(prune=lambda n: id(n) in nested):
            size += nested.get(id(node), 1)
            if isinstance(node, exp.Column) and not node.table:
                size += aliases.get(node.name, 0)
        return size

    used = 0
    for projection in select.selects:
        size = cost(projection)
        used += size
        if used > budget:
            raise _Reject("SEC-17")
        if projection.alias:
            aliases[projection.alias] = size
        positions.append(size)
    for key in ("group", "where", "having"):
        clause = select.args.get(key)
        if clause:
            used += cost(clause)
            if key == "group":
                for item in clause.expressions:
                    if isinstance(item, exp.Literal) and item.is_int:
                        position = int(item.name)
                        if 1 <= position <= len(positions):
                            used += positions[position - 1]
    if used > budget:
        raise _Reject("SEC-17")
    return used


def _stars(tree: exp.Expression, accesses: dict[int, _Access], projection_budget: int) -> None:
    widths: dict[Scope, int] = {}
    costs: dict[int, int] = {}
    for scope in traverse_scope(tree):
        if scope.union_scopes:
            widths[scope] = widths[scope.union_scopes[0]]
            costs[id(scope.expression)] = sum(costs[id(s.expression)] for s in scope.union_scopes)
            continue
        cost = (
            _projection_cost(scope.expression, projection_budget, costs)
            if isinstance(scope.expression, exp.Select)
            else 0
        )
        width = len(scope.expression.selects)
        for star in scope.find_all(exp.Star):  # type: ignore[no-untyped-call]  # sqlglot Scope
            parent = star.parent
            if isinstance(parent, exp.Count) and parent.this is star:
                continue
            projection = parent if isinstance(parent, exp.Column) else star
            if (
                not isinstance(scope.expression, exp.Select)
                or projection.parent is not scope.expression
                or projection not in scope.expression.selects
            ):
                raise _Reject("SEC-08")
            name = projection.table if isinstance(projection, exp.Column) else ""
            sources = scope.selected_sources
            if name and name not in sources:
                raise _Reject("SEC-08")
            width -= 1  # Replace this star with its sources' output widths.
            for alias, (node, source) in sources.items():
                if name and alias != name:
                    continue
                if isinstance(source, Scope):
                    width += widths[source]
                else:
                    access = accesses[id(node)]
                    if access.denied or not access.columns:
                        raise _Reject("SEC-08")
                    width += len(access.columns)
        if width > _MAX_TARGET_COLUMNS or cost + width > projection_budget:
            raise _Reject("SEC-17")
        widths[scope] = width
        costs[id(scope.expression)] = cost + width
        projection_budget -= cost + width


def order_page(table: str, region: str, month: str, after: int, limit: int) -> exp.Select:
    if (
        not re.fullmatch(r"derived\.[a-z][a-z0-9_]{0,62}", table)
        or not re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", region)
        or not re.fullmatch(r"20[0-9]{2}-(0[1-9]|1[0-2])", month)
        or type(after) is not int
        or not 0 <= after <= 2**63 - 1
        or type(limit) is not int
        or not 1 <= limit <= 1000
    ):
        raise ValueError("Invalid order window")
    return (
        exp.select(*(exp.column(c) for c in ("order_id", "amount", "refund_amount")))
        .from_(exp.table_(table.split(".")[1], db="derived"))
        .where(
            exp.column("region").eq(region),
            exp.column("report_month").eq(month),
            exp.column("order_id") > after,
        )
        .order_by(exp.Ordered(this=exp.column("order_id"), desc=False, nulls_first=False))
        .limit(limit)
    )


def _exact_window(tree: exp.Expression) -> exp.Select | None:
    """Rebuild from literals and require equality of the entire unqualified AST."""
    where = tree.args.get("where")
    outer = tree.args.get("limit")
    if (
        not isinstance(tree, exp.Select)
        or not isinstance(where, exp.Where)
        or not isinstance(outer, exp.Limit)
    ):
        return None
    if not isinstance(where.this, exp.And) or not isinstance(outer.expression, exp.Literal):
        return None
    if not isinstance(where.this.left, exp.And):
        return None
    parts = (where.this.left.left, where.this.left.right, where.this.right)
    if not all(
        isinstance(t, (exp.EQ, exp.GT)) and isinstance(t.expression, exp.Literal) for t in parts
    ):
        return None
    table = tree.find(exp.Table)
    if table is None:
        return None
    region, month, start = (t.expression.name for t in parts)
    size = outer.expression.name
    if not re.fullmatch("[0-9]{1,19}", start) or not re.fullmatch("[0-9]{1,4}", size):
        return None
    try:
        window = order_page(f"{table.db}.{table.name}", region, month, int(start), int(size))
    except ValueError:
        return None
    if window != tree or window.sql(dialect="postgres") != tree.sql(dialect="postgres"):
        return None
    return window


def _project(table: exp.Table, access: _Access, window: exp.Select | None) -> None:
    db, name = access.table.split(".")
    base = exp.table_(name, db=db, quoted=True)
    alias = table.args.get("alias") or exp.TableAlias(this=table.this.copy())
    allowed: list[exp.Expression] = [
        exp.column(c, quoted=True) for c in access.columns if c not in access.denied
    ]
    # COUNT(*) still needs one row per surviving base row when no column is readable.
    select = exp.select(*(allowed or [exp.Literal.number(1)])).from_(base)
    if access.predicate is not None:
        select = select.where(access.predicate)
        if window is not None:
            # Preserve the barrier and the outer query. Only duplicate our own
            # canonical, literal-only page after all column checks have passed.
            select = select.where(window.args["where"].this)
            select.set("order", window.args["order"].copy())
            select.set("limit", window.args["limit"].copy())
        select = select.offset(0)
    table.replace(exp.Subquery(this=select, alias=alias.copy()))


def _cte_names(tree: exp.Expression, context: PolicyCompilationContext) -> None:
    reserved = {key.split(".")[-1] for key in context.bindings_by_derived_table}
    for clause in tree.find_all(exp.With):
        names = [cte.alias for cte in clause.expressions]
        if (
            clause.args.get("recursive")
            or len(set(names)) != len(names)
            or any(n.startswith("pg_") or n in reserved for n in names)
        ):
            raise _Reject("SEC-07")


def _authorize(tree: exp.Expression, context: PolicyCompilationContext) -> Counter[str]:
    physical = _sources(tree)
    if not physical:
        raise _Reject("SEC-05")
    accesses: dict[int, _Access] = {}
    schema = MappingSchema(dialect="postgres")
    for scope, table in physical:
        access = _access(table, context, scope.parent is not None or len(physical) > 1)
        accesses[id(table)] = access
        table.set("db", exp.to_identifier(access.table.split(".")[0]))
        schema.add_table(table, dict.fromkeys(access.columns, "UNKNOWN"))
    window = None
    if (
        len(physical) == 1
        and "report-exporter" in context.principal.roles
        and accesses[id(physical[0][1])].order_keys_visible
    ):
        window = _exact_window(tree)
        if window is not None and _limit_value(window.args["limit"]) > context.max_limit:
            window = None
    _stars(tree, accesses, context.max_sql_length)
    # Classify forbidden references before the resolver can stop at an unrelated typo.
    for scope in traverse_scope(tree):
        for column in scope.columns:
            owner: Scope | None = scope
            while owner:
                for alias, (node, _) in owner.selected_sources.items():
                    grant = accesses.get(id(node))
                    if (
                        grant
                        and (not column.table or column.table == alias)
                        and column.name in grant.denied
                    ):
                        raise _Reject("SEC-08")
                if not column.table or column.table in owner.selected_sources:
                    break
                owner = owner.parent
    try:
        qualify(tree, dialect="postgres", schema=schema, infer_schema=False)
    except OptimizeError as exc:
        raise _Reject("SEC-08", RetryClass.SCHEMA_MISMATCH_REPAIRABLE) from exc
    # Verify every resolved source, including references to correlated outer scopes.
    for scope in traverse_scope(tree):
        for column in scope.columns:
            owner = scope
            while owner and column.table not in owner.selected_sources:
                owner = owner.parent
            if owner is None:
                raise _Reject("SEC-08", RetryClass.SCHEMA_MISMATCH_REPAIRABLE)
            node, source = owner.selected_sources[column.table]
            grant = accesses.get(id(node))
            if grant and column.name in grant.denied:
                raise _Reject("SEC-08")
            if grant:
                available = grant.columns
            elif isinstance(source, Scope) and isinstance(source.expression, exp.Query):
                available = tuple(source.expression.named_selects)
            else:
                raise _Reject("SEC-06")
            if column.name not in available:
                raise _Reject("SEC-08", RetryClass.SCHEMA_MISMATCH_REPAIRABLE)
    for _, table in physical:
        _project(table, accesses[id(table)], window)
    # Qualify represents a scalar projection alias on Subquery; the PostgreSQL parser
    # represents the same syntax as Alias(Subquery). Compare like ASTs on the second pass.
    for select in tree.find_all(exp.Select):
        for item in select.expressions:
            if isinstance(item, exp.Subquery) and item.alias:
                alias = item.args["alias"].this
                item.set("alias", None)
                item.replace(exp.Alias(this=item.copy(), alias=alias))
    return Counter(a.table for a in accesses.values())


def _compile(raw_sql: str, ctx: PolicyCompilationContext) -> tuple[str, tuple[str, ...], int]:
    tree = normalize_identifiers(_one(raw_sql, ctx.max_sql_length), dialect="postgres")
    _cte_names(tree, ctx)
    _shape(tree, raw_sql)
    allowed = _authorize(tree, ctx)
    outer = tree.args.get("limit")
    bound = min(ctx.max_limit, _limit_value(outer)) if outer else ctx.max_limit
    tree.set("limit", exp.Limit(expression=exp.Literal.number(bound)))
    try:
        sql = _sql(tree)
        checked = sqlglot.parse(sql, read="postgres")
        if len(checked) != 1 or checked[0] is None:
            raise _Reject("SEC-19")
        result = checked[0]
        _shape(result, sql)
        actual = Counter(f"{t.db}.{t.name}" for _, t in _sources(result))
        if (
            actual != allowed
            or result != tree
            or not result.args.get("limit")
            or _limit_value(result.args["limit"]) != bound
            or any(not isinstance(s.parent, exp.Count) for s in result.find_all(exp.Star))
        ):
            raise _Reject("SEC-19")
    except (_Reject, SqlglotError, RecursionError) as exc:
        raise _Reject("SEC-19") from exc
    return sql, tuple(sorted(allowed)), bound


class PolicyCompiler:
    @staticmethod
    def single_table_target(raw_sql: str) -> str | None:
        """An optional catalog lookup hint. This never authorizes or rewrites a statement."""
        if len(raw_sql) > 16384:
            return None
        try:
            tree = normalize_identifiers(_one(raw_sql, 16384), dialect="postgres")
            if not isinstance(tree, exp.Select) or tree.find(exp.CTE, exp.Subquery, exp.Join):
                return None
            tables = list(tree.find_all(exp.Table))
            if len(tables) == 1 and not tables[0].catalog and tables[0].db == "derived":
                name = tables[0].name
                if re.fullmatch("[a-z][a-z0-9_]{0,62}", name):
                    return "derived." + name
        except (_Reject, SqlglotError, RecursionError):
            # The normal compiler below produces the sole decision and audit.
            return None
        return None

    @staticmethod
    def compile(
        raw_sql: str, context: PolicyCompilationContext, *, decision_id: str | None = None
    ) -> CompiledSqlDecision:
        digest = compute_policy_digest(context)
        retry = RetryClass.NONE
        rule = None
        sql = None
        tables: tuple[str, ...] = ()
        limit = None
        try:
            sql, tables, limit = _compile(raw_sql, context)
        except _Reject as exc:
            rule, retry = exc.rule, exc.retry
        except (SqlglotError, RecursionError):
            rule, retry = "SEC-18", RetryClass.TERMINAL_BLOCK
        outcome = (
            SqlDecisionOutcome.ALLOW
            if retry == RetryClass.NONE
            else SqlDecisionOutcome.TERMINAL_BLOCK
            if retry == RetryClass.TERMINAL_BLOCK
            else SqlDecisionOutcome.REPAIRABLE_REJECT
        )
        return CompiledSqlDecision(
            decision_id=decision_id
            or _sha(
                _json([context.trace_id, digest, len(raw_sql), raw_sql[: context.max_sql_length]])
            ),
            principal_id=context.principal.principal_id,
            trace_id=context.trace_id,
            outcome=outcome,
            reason_code=outcome.value,
            violated_rule_id=rule,
            retry_class=retry,
            compiled_sql=sql,
            referenced_tables=tables,
            applied_limit=limit,
            enforced_timeout_ms=context.enforced_timeout_ms,
            policy_digest=digest,
        )
