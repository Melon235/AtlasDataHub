"""A process-local catalog and read-only analytical view over governed live generations."""

import sqlite3
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from threading import RLock
from uuid import uuid4

from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AuditTraceRecord,
    ClearanceLevel,
    ColumnMaskingRule,
    DomainSpec,
    MaskingStrategy,
    RbacPolicySpec,
    SemanticMetricSpec,
)
from services.control_plane.seed import LocalQueryDataset, materialize_knowledge_directory
from services.control_plane.services.shadow_swap_service import (
    ShadowSwapRequest,
    staging_quality_seal,
)
from services.knowledge_sync.bridge import stage13_document_id
from services.orchestrator.catalog import PIPELINES, Pipeline
from services.orchestrator.masking import Row, apply_masking_rules
from services.orchestrator.warehouse_materializer import InMemoryStagingMaterializer
from services.warehouse.shadow_swap import InMemoryWarehouseShadowSwapper
from services.workbench.contracts import PreparedBatch


class WorkbenchWarehouse(InMemoryWarehouseShadowSwapper, LocalQueryDataset):
    def _populate(self, db: sqlite3.Connection) -> None:
        db.execute("ATTACH ':memory:' AS derived")
        # One generation snapshot across all tables. Only registered live names enter SQL.
        with self._writer:
            for p in PIPELINES:
                columns, rows = self.read_live_table(p.live)
                if columns != tuple(c.column_name for c in p.asset.schema_columns):
                    raise ValueError("INVALID_LIVE_SCHEMA")
                db.execute(f"CREATE TABLE {p.live} ({', '.join(columns)})")
                db.executemany(
                    f"INSERT INTO {p.live} VALUES ({','.join('?' for _ in columns)})", rows
                )
            db.execute(
                "CREATE TABLE derived.east_sales_summary AS SELECT SUM(amount) AS amount,region FROM derived.sales_orders_masked WHERE region='east' GROUP BY region"
            )


class WorkbenchRuntime:
    def __init__(self, root: Path, *, hash_salt: str) -> None:
        self.store = InMemoryControlPlaneStore()
        self.warehouse = WorkbenchWarehouse()
        self.lock = RLock()
        materialize_knowledge_directory(root)
        self.pipelines = {p.domain: p for p in PIPELINES}
        base = self.pipelines["sales"]
        self.pipelines["sales"] = Pipeline(
            base.domain,
            base.raw,
            base.staging,
            base.live,
            base.asset.model_copy(
                update={
                    "schema_columns": (
                        *base.asset.schema_columns,
                        ColumnMaskingRule(
                            column_name="customer_phone_raw",
                            data_type="text",
                            is_sensitive=True,
                            classification=ClearanceLevel.RESTRICTED,
                            masking_strategy=MaskingStrategy.DROP_COLUMN,
                        ),
                    )
                }
            ),
        )
        self.salt = hash_salt
        self.batches: dict[str, list[Row]] = {
            base.raw: [
                dict(
                    customer_phone_hash="15800000001",
                    customer_phone_raw="15800000001",
                    region="east",
                    amount=180,
                    refund_amount=12,
                ),
                dict(
                    customer_phone_hash="15800000002",
                    customer_phone_raw="15800000002",
                    region="east",
                    amount=140,
                    refund_amount=8,
                ),
                dict(
                    customer_phone_hash="15800000003",
                    customer_phone_raw="15800000003",
                    region="west",
                    amount=700,
                    refund_amount=2,
                ),
            ],
            PIPELINES[1].raw: [
                dict(account_owner_masked="财务账户持有人", margin=m, department="运营")
                for m in (18, 22)
            ],
            PIPELINES[2].raw: [
                dict(employee_id_hash="EMP-1001", salary_band=19300, department="运营")
            ],
        }
        with self.uow() as u:
            self._seed(u)
            u.commit()

    def uow(self) -> InMemoryControlPlaneUnitOfWork:
        return InMemoryControlPlaneUnitOfWork(self.store)

    def _seed(self, u: InMemoryControlPlaneUnitOfWork) -> None:
        now = datetime.now(UTC)
        for domain, p in self.pipelines.items():
            code, formula, filename, unit = {
                "sales": ("east_region_revenue", "SUM(amount)", "revenue_policy.md", "CNY"),
                "finance": ("net_operating_margin", "AVG(margin)", "margin_policy.md", "%"),
                "hr": (
                    "department_headcount",
                    "COUNT(employee_id_hash)",
                    "headcount_policy.md",
                    "人",
                ),
            }[domain]
            level = p.asset.classification
            metric = SemanticMetricSpec(
                metric_id=code,
                metric_code=code,
                domain_id=domain,
                display_name=code,
                unit=unit,
                classification=level,
                sql_expression=formula,
                target_derived_table=p.live,
                governing_document_id=stage13_document_id(f"{domain}/{filename}"),
                governing_doc_version="v1",
                governing_doc_revision_id="rev_v1",
                governing_doc_content_hash=sha256(formula.encode()).hexdigest(),
                citation_anchor_id="L1",
            )
            allowed = (
                (p.asset.asset_id, "east_sales_summary")
                if domain == "sales"
                else (p.asset.asset_id,)
            )
            grants: tuple[tuple[str, str | None], ...] = (
                (
                    ("sales-east", "region = 'east'"),
                    ("sales-west", "region = 'west'"),
                    ("admin", None),
                )
                if domain == "sales"
                else ((domain + "-reader", None),)
            )
            policies = [
                RbacPolicySpec(
                    policy_id=f"{domain}_{role}",
                    principal_match=role,
                    domain_id=domain,
                    allowed_assets=allowed,
                    max_clearance=level,
                    row_filter_sql=predicate,
                    denied_columns=("customer_phone_raw",) if domain == "sales" else (),
                )
                for role, predicate in grants
            ]
            trace = "baseline_" + domain
            u.domains.create_with_governance(
                DomainSpec(
                    domain_id=domain,
                    display_name=domain,
                    owner="platform",
                    knowledge_dir_relpath=domain,
                    created_at=now,
                    updated_at=now,
                ),
                metric,
                policies,
                audit=AuditTraceRecord(
                    trace_id=trace,
                    mcp_session_id="mcp_" + trace,
                    principal_id="platform",
                    action="initialize_catalog",
                    effective_domains=(domain,),
                    status_code="OK",
                    created_at=now,
                ),
            )
            u.data_assets.create(p.asset)
            u.asset_bindings.create(
                AssetBindingSpec(
                    binding_id=p.asset.asset_id + "_binding",
                    asset_id=p.asset.asset_id,
                    domain_id=domain,
                    raw_source_ref=p.staging if domain == "sales" else p.raw,
                    derived_warehouse_table=p.live,
                )
            )
            batch = [dict(r) for r in self.batches[p.raw]]
            if domain == "sales":
                batch[0]["amount"], batch[1]["amount"] = 120, 80
            rows = apply_masking_rules(batch, p.asset.schema_columns, hash_salt=self.salt)
            self.warehouse.put_live_table(p.live, tuple(rows[0]), [tuple(r.values()) for r in rows])
        sales = self.pipelines["sales"]
        for aid, table, source, level in (
            ("sales_orders_masked_staging", sales.staging, sales.raw, ClearanceLevel.RESTRICTED),
            (
                "east_sales_summary",
                "derived.east_sales_summary",
                sales.live,
                ClearanceLevel.INTERNAL,
            ),
        ):
            u.data_assets.create(
                sales.asset.model_copy(
                    update={
                        "asset_id": aid,
                        "asset_name": aid,
                        "classification": level,
                        "schema_columns": tuple(
                            c
                            for c in sales.asset.schema_columns
                            if c.column_name in {"amount", "region"}
                        ),
                    }
                )
            )
            u.asset_bindings.create(
                AssetBindingSpec(
                    binding_id=aid + "_binding",
                    asset_id=aid,
                    domain_id="sales",
                    raw_source_ref=source,
                    derived_warehouse_table=table,
                )
            )
        ledger = self.pipelines["finance"]
        for domain in ("sales", "hr"):
            u.asset_bindings.create(
                AssetBindingSpec(
                    binding_id="ledger_input_" + domain,
                    asset_id=ledger.asset.asset_id,
                    domain_id="finance",
                    raw_source_ref=self.pipelines[domain].live,
                    knowledge_document_id=stage13_document_id("finance/margin_policy.md"),
                )
            )

    def prepare_staging_batch(self, domain_id: str, *, verified: bool) -> PreparedBatch:
        p = self.pipelines[domain_id]
        with self.lock, self.uow() as u:
            u.set_read_only()
            asset = u.data_assets.get_by_id(p.asset.asset_id)
            if asset != p.asset or not u.domains.get_by_id(domain_id).is_active:
                from services.control_plane.services.errors import AuthorizationDeniedError

                raise AuthorizationDeniedError
            now = datetime.now(UTC)
            materializer = InMemoryStagingMaterializer(
                self.warehouse, self.batches, hash_salt=self.salt, source_time=now
            )
            materializer.materialize(p, bypass=not verified)
            with materializer.inspect(p) as check:
                request = ShadowSwapRequest(
                    asset_id=asset.asset_id,
                    domain_id=domain_id,
                    binding_id=asset.asset_id + "_binding",
                    raw_source_ref=p.staging if domain_id == "sales" else p.raw,
                    staging_table=p.staging,
                    target_derived_table=p.live,
                    quality_snapshot=check.report.to_snapshot(
                        asset_id=asset.asset_id,
                        domain_id=domain_id,
                        snapshot_id=uuid4().hex,
                        checked_at=now,
                    ),
                )
                if verified and check.report.quality_status == "PASS":
                    check.stamp_quality_seal(p.staging, staging_quality_seal(asset, request))
                return PreparedBatch(report=check.report, swap_request=request)
