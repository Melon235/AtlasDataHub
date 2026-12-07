"""Explicit, synthetic demo bootstrap. Never installed by the production app factory."""

import asyncio
import fcntl
import json
import os
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from time import monotonic
from typing import Any

import sqlglot
from pydantic_core import to_json
from sqlglot import exp

from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AssetType,
    AuditTraceRecord,
    ClearanceLevel,
    ColumnMaskingRule,
    CompiledSqlDecision,
    DataAssetSpec,
    DomainSpec,
    MaskingStrategy,
    Principal,
    RbacPolicySpec,
    SemanticMetricSpec,
    SqlDecisionOutcome,
)
from services.data_mcp.executor import (
    CancelHandle,
    WarehouseExecutionError,
    WarehouseQueryResult,
    WarehouseTimeoutError,
    settle,
)
from services.knowledge_sync.bridge import _root_fd, stage13_document_id

INTERNAL, CONFIDENTIAL, RESTRICTED = (
    ClearanceLevel.INTERNAL,
    ClearanceLevel.CONFIDENTIAL,
    ClearanceLevel.RESTRICTED,
)
STAMP = datetime(2026, 1, 1, tzinfo=UTC)
PRESET_PRINCIPALS = {
    "alice": Principal(
        principal_id="alice",
        subject="alice",
        roles=("sales-reader", "analyst"),
        authorized_domains=("sales",),
        clearance=INTERNAL,
    ),
    "bob": Principal(
        principal_id="bob",
        subject="bob",
        roles=("finance-reader", "analyst"),
        authorized_domains=("finance",),
        clearance=CONFIDENTIAL,
    ),
    "admin": Principal(
        principal_id="admin",
        subject="admin",
        roles=(
            "platform-admin",
            "governance-admin",
            "data-steward",
            "knowledge-steward",
            "sales-reader",
            "finance-reader",
            "hr-reader",
        ),
        authorized_domains=("sales", "finance", "hr"),
        clearance=RESTRICTED,
    ),
}

DEMO_PERSONAS = PRESET_PRINCIPALS

# Domain, metric code, document path component, formula, current text and unit.
_DOCS = (
    (
        "sales",
        "east_region_revenue",
        "revenue_policy.md",
        "SUM(amount)",
        "华东销售额 east region revenue 销售制度。扣除退款。\nFormula: SUM(amount - refund_amount)",
        "CNY",
    ),
    (
        "finance",
        "net_operating_margin",
        "margin_policy.md",
        "AVG(margin)",
        "财务净经营利润率 operating margin。\nFormula: AVG(margin)",
        "%",
    ),
    (
        "hr",
        "department_headcount",
        "headcount_policy.md",
        "COUNT(employee_id)",
        "人力部门人数 department headcount。\nFormula: COUNT(employee_id)",
        "人",
    ),
)
# Physical asset, domain, upstream, registered columns. Raw inputs are graph-only.
_TABLES = (
    (
        "staging_derived.sales_orders_masked_staging",
        "sales",
        "raw_restricted.sales_orders_raw",
        ("amount", "refund_amount", "region"),
    ),
    (
        "derived_sales.orders_masked",
        "sales",
        "staging_derived.sales_orders_masked_staging",
        ("amount", "refund_amount", "region", "customer_phone_raw"),
    ),
    (
        "derived_sales.east_sales_summary",
        "sales",
        "derived_sales.orders_masked",
        ("amount", "region"),
    ),
    (
        "derived_hr.payroll_masked_v1",
        "hr",
        "raw_restricted.hr_payroll",
        ("employee_id", "department"),
    ),
    (
        "derived_finance.revenue_ledger_masked",
        "finance",
        "raw_restricted.finance_ledger_raw",
        ("margin", "department"),
    ),
)
_TARGET = {
    "sales": "derived_sales.orders_masked",
    "finance": "derived_finance.revenue_ledger_masked",
    "hr": "derived_hr.payroll_masked_v1",
}


def materialize_knowledge_directory(root: Path) -> None:
    # Bootstrap only a fresh directory. Never overwrite an operator's serving ACL
    # or truncate an existing inode through a shared-tree link.
    with _root_fd(root, create=True) as root_fd:
        fcntl.flock(root_fd, fcntl.LOCK_EX)
        if os.listdir(root_fd):
            raise FileExistsError("Demo knowledge directory must be empty")
        documents = []
        create = os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW
        for domain, _, filename, _, text, _ in _DOCS:
            os.mkdir(domain, 0o750, dir_fd=root_fd)
            domain_fd = os.open(
                domain, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root_fd
            )
            try:
                with os.fdopen(os.open(filename, create, 0o640, dir_fd=domain_fd), "wb") as doc:
                    doc.write((text + "\n").encode())
            finally:
                os.close(domain_fd)
            documents.append(
                {
                    "path": f"{domain}/{filename}",
                    "document_id": stage13_document_id(f"{domain}/{filename}"),
                    "domain_id": domain,
                    "classification": INTERNAL.value if domain == "sales" else CONFIDENTIAL.value,
                    "acl_principals": [domain + "-reader"],
                    "document_version": "v2",
                }
            )
        with os.fdopen(
            os.open(".atlasrag-mcp.json", create, 0o640, dir_fd=root_fd), "wb"
        ) as manifest:
            manifest.write(json.dumps({"documents": documents}, ensure_ascii=False).encode())


materialize_demo_knowledge_dir = materialize_knowledge_directory


def seed_control_plane_uow(uow: ControlPlaneUnitOfWork) -> None:
    """Populate a fresh catalog inside the caller's transaction. Caller commits once."""

    def audit(key: str, domain: str) -> AuditTraceRecord:
        trace = "demo_seed_" + key
        return AuditTraceRecord(
            trace_id=trace,
            mcp_session_id="mcp_" + trace,
            principal_id="bootstrap",
            action="seed_demo",
            effective_domains=(domain,),
            status_code="OK",
            created_at=STAMP,
        )

    for domain, code, filename, formula, _, unit in _DOCS:
        level = INTERNAL if domain == "sales" else CONFIDENTIAL
        metric = SemanticMetricSpec(
            metric_id=code,
            domain_id=domain,
            metric_code=code,
            display_name=code,
            sql_expression=formula,
            target_derived_table=_TARGET[domain],
            unit=unit,
            classification=level,
            governing_document_id=stage13_document_id(f"{domain}/{filename}"),
            governing_doc_version="v1",
            governing_doc_revision_id="rev_v1",
            governing_doc_content_hash=sha256(formula.encode()).hexdigest(),
            citation_anchor_id="L1",
        )
        policies = []
        for admin in (False, True):
            role = (
                "platform-admin"
                if admin
                else {"hr": "hr-reader", "sales": "alice", "finance": "bob"}[domain]
            )
            permitted = tuple(
                t.split(".")[1]
                for t, d, _, _ in _TABLES
                if d == domain and (admin or not t.startswith("staging_"))
            )
            policy_id = domain + ("_admin" if admin else "_read")
            policies.append(
                RbacPolicySpec(
                    policy_id=policy_id,
                    domain_id=domain,
                    principal_match=role,
                    allowed_assets=permitted,
                    max_clearance=RESTRICTED if admin or domain == "hr" else level,
                    row_filter_sql="region = 'east'" if domain == "sales" and not admin else None,
                    denied_columns=("customer_phone_raw",) if domain == "sales" else (),
                ),
            )
        uow.domains.create_with_governance(
            DomainSpec(
                domain_id=domain,
                display_name=domain,
                owner="platform",
                knowledge_dir_relpath=domain,
                created_at=STAMP,
                updated_at=STAMP,
            ),
            metric,
            policies,
            audit=audit(domain, domain),
        )
    for table, domain, source, cols in _TABLES:
        asset = table.split(".")[1]
        level = (
            RESTRICTED
            if table.startswith("staging_")
            else INTERNAL
            if domain == "sales"
            else CONFIDENTIAL
        )
        columns = tuple(
            ColumnMaskingRule(
                column_name=c,
                data_type="text"
                if c in ("region", "department", "customer_phone_raw")
                else "numeric",
                classification=RESTRICTED if c == "customer_phone_raw" else level,
                is_sensitive=c == "customer_phone_raw",
                masking_strategy=MaskingStrategy.DROP_COLUMN
                if c == "customer_phone_raw"
                else MaskingStrategy.NONE,
            )
            for c in cols
        )
        uow.data_assets.create(
            DataAssetSpec(
                asset_id=asset,
                domain_id=domain,
                asset_name=asset,
                asset_type=AssetType.DERIVED_TABLE,
                classification=level,
                schema_columns=columns,
            )
        )
        uow.asset_bindings.create(
            AssetBindingSpec(
                binding_id="binding_" + asset,
                asset_id=asset,
                domain_id=domain,
                raw_source_ref=source,
                masking_pushed_down=True,
                derived_warehouse_table=table,
            )
        )
    for idx, source in enumerate(("derived_sales.orders_masked", "derived_hr.payroll_masked_v1")):
        uow.asset_bindings.create(
            AssetBindingSpec(
                binding_id=f"ledger_input_{idx}",
                asset_id="revenue_ledger_masked",
                domain_id="finance",
                raw_source_ref=source,
                knowledge_document_id=stage13_document_id("finance/margin_policy.md"),
            )
        )


class LocalQueryDataset:
    """Evaluate the compiler's actual projected query over synthetic in-memory tables."""

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(":memory:")) as db:
            self._populate(db)
            yield db

    def _populate(self, db: sqlite3.Connection) -> None:
        raise NotImplementedError

    async def execute(
        self, *, decision: CompiledSqlDecision, max_payload_bytes: int, cancel_handle: CancelHandle
    ) -> WarehouseQueryResult:
        if (
            decision.outcome != SqlDecisionOutcome.ALLOW
            or not decision.compiled_sql
            or not decision.applied_limit
        ):
            raise WarehouseExecutionError
        worker = asyncio.create_task(
            asyncio.to_thread(self._read, decision, max_payload_bytes, cancel_handle)
        )
        try:
            async with asyncio.timeout(decision.enforced_timeout_ms / 1000):
                return await asyncio.shield(worker)
        except (asyncio.CancelledError, TimeoutError) as exc:
            try:
                cancel_handle.cancel()
            finally:
                await settle(worker)
            if isinstance(exc, TimeoutError):
                raise WarehouseTimeoutError from None
            raise

    def _read(
        self, decision: CompiledSqlDecision, max_payload_bytes: int, cancel_handle: CancelHandle
    ) -> WarehouseQueryResult:
        assert decision.compiled_sql and decision.applied_limit
        start = monotonic()
        cancel_handle.check()
        with self._connection() as db:
            db.execute("PRAGMA query_only=ON")
            db.set_progress_handler(
                lambda: int(
                    cancel_handle.cancelled
                    or monotonic() - start > decision.enforced_timeout_ms / 1000
                ),
                100,
            )
            try:
                ast = sqlglot.parse_one(decision.compiled_sql, read="postgres")
                # SQLite requires a LIMIT alongside OFFSET. -1 preserves the inner unbounded fence.
                for select in ast.find_all(exp.Select):
                    if select.args.get("offset") and not select.args.get("limit"):
                        select.set("limit", exp.Limit(expression=exp.Literal.number(-1)))
                cursor = db.execute(ast.sql(dialect="sqlite"))
                columns = tuple(c[0] for c in cursor.description)
                rows: list[tuple[Any, ...]] = []
                used = 0
                truncated = False
                while len(rows) < decision.applied_limit:
                    cancel_handle.check()
                    row = cursor.fetchone()
                    if row is None:
                        break
                    used += len(to_json(row)) + bool(rows)
                    if used > max_payload_bytes:
                        truncated = True
                        break
                    rows.append(row)
                cancel_handle.check()
            except (sqlite3.Error, sqlglot.errors.SqlglotError):
                cancel_handle.check()
                raise WarehouseExecutionError from None
        elapsed = round((monotonic() - start) * 1000, 3)
        header = WarehouseQueryResult(columns=columns, rows=(), row_count=0, elapsed_ms=elapsed)
        overhead = len(header.model_dump_json().encode())
        used = sum(len(to_json(row)) for row in rows) + max(0, len(rows) - 1)
        while rows and overhead + used + len(str(len(rows))) - 1 > max_payload_bytes:
            used -= len(to_json(rows.pop())) + bool(rows)
            truncated = True
        result = WarehouseQueryResult(
            columns=columns,
            rows=tuple(rows),
            row_count=len(rows),
            truncated_by_bytes=truncated,
            elapsed_ms=elapsed,
        )
        if len(result.model_dump_json().encode()) > max_payload_bytes:
            raise WarehouseExecutionError
        return result


class DemoWarehouseDataset(LocalQueryDataset):
    def _populate(self, db: sqlite3.Connection) -> None:
        db.executescript("""
                ATTACH ':memory:' AS derived_sales;
                ATTACH ':memory:' AS derived_finance;
                ATTACH ':memory:' AS derived_hr;
                CREATE TABLE derived_sales.orders_masked(amount REAL, refund_amount REAL, region TEXT, customer_phone_raw TEXT);
                INSERT INTO derived_sales.orders_masked VALUES (120,10,'east',NULL),(80,5,'east',NULL),(700,0,'west',NULL);
                CREATE TABLE derived_sales.east_sales_summary(amount REAL, region TEXT);
                INSERT INTO derived_sales.east_sales_summary VALUES (200,'east');
                CREATE TABLE derived_finance.revenue_ledger_masked(margin REAL, department TEXT);
                INSERT INTO derived_finance.revenue_ledger_masked VALUES (18,'A'),(22,'B');
                CREATE TABLE derived_hr.payroll_masked_v1(employee_id INTEGER, department TEXT);
                INSERT INTO derived_hr.payroll_masked_v1 VALUES (1,'A'),(2,'B');
                PRAGMA query_only=ON;
            """)
