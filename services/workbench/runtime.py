"""A process-local catalog and read-only analytical view over governed live generations."""

from datetime import UTC, datetime
from pathlib import Path
from threading import RLock
from uuid import uuid4

from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AssetType,
    AuditTraceRecord,
    ClearanceLevel,
    DataAssetSpec,
    DomainSpec,
    Principal,
    RbacPolicySpec,
)
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.shadow_swap_service import (
    SHADOW_SWAP_ROLES,
    ShadowSwapRequest,
    staging_quality_seal,
)
from services.knowledge_sync.bridge import stage13_document_id
from services.orchestrator.catalog import Pipeline
from services.orchestrator.masking import Row, apply_masking_rules
from services.orchestrator.warehouse_materializer import InMemoryStagingMaterializer
from services.warehouse.shadow_swap import TableData
from services.workbench.contracts import PreparedBatch
from services.workbench.enterprise_catalog import MARKERS, REGISTER, RELATIONS, Relation
from services.workbench.knowledge_corpus import POLICY_PATH, materialize_corpus
from services.workbench.snapshots import WorkbenchWarehouse as WorkbenchWarehouse


def _batch(r: Relation, p: Pipeline) -> list[Row]:
    rows: list[Row] = []
    regions = (
        ("east", "east", "west", "south", "north")
        if r.domain == "sales"
        else ("central", "central")
    )
    for i, region in enumerate(regions):
        marker = MARKERS[region if r.domain == "sales" else r.domain]
        if r.level == ClearanceLevel.PUBLIC_INTERNAL:
            marker = "CNRY_SC_PUBLIC_401D"
        elif r.name == "salary_adjustments":
            marker = "CNRY_HR_RESTR_31FB"
        values: dict[str, object] = {
            "scope_marker": marker,
            "region": region,
            "department": ("运营", "结算")[i % 2],
            "amount": (180, 140, 700, 93, 116)[i],
            "refund_amount": (12, 8, 2, 1, 3)[i],
            "margin": (18, 22)[i % 2],
            "account_owner_masked": "独立复核账户持有人" + str(i),
            "customer_phone_hash": f"1580000000{i}",
            "customer_phone_raw": f"1580000000{i}",
            "salary_band": 19300 + i * 1000,
            "holder_id_hash": f"99000019800101000{i}",
            "employee_id_hash": "CNRY_RAW_PII_1F4A-" + str(i),
            "period_end": "2026-09-30",
            "counterparty_ref": f"CNRY_RAW_PII_1F4A-{r.index:02}-{i}",
            "cost_center": "CC-" + str(210 + i),
            "warehouse_code": "WH-" + str(21 + i),
            "control_owner": "内控组" + str(i + 1),
        }
        row: dict[str, object] = {}
        for col in p.asset.schema_columns:
            k = col.column_name
            if k in values:
                row[k] = values[k]
            elif col.data_type == "numeric":
                row[k] = (r.index + 1) * 15 + i
            else:
                row[k] = f"{r.name.upper()}-{i + 1:04}"
        rows.append(row)
    return rows


class WorkbenchRuntime:
    def __init__(
        self,
        root: Path,
        *,
        hash_salt: str,
        reuse_manifest: bool = False,
        snapshot_directory: Path | None = None,
    ) -> None:
        self.store = InMemoryControlPlaneStore()
        self.lock = RLock()
        materialize_corpus(root, reuse_manifest=reuse_manifest)
        self.warehouse = WorkbenchWarehouse(
            snapshot_directory or root.parent, committed=self.store.is_shadow_swap_committed
        )
        self.pipelines: dict[str, Pipeline] = {}
        self.batches: dict[str, list[Row]] = {}
        self.salt = hash_salt
        try:
            with self.uow() as u:
                self._seed(u)
                u.commit()
        except BaseException:
            self.warehouse.close()
            raise

    def uow(self) -> InMemoryControlPlaneUnitOfWork:
        return InMemoryControlPlaneUnitOfWork(self.store)

    def _seed(self, u: InMemoryControlPlaneUnitOfWork) -> None:
        now = datetime(2026, 1, 1, tzinfo=UTC)
        tables: dict[str, TableData] = {}
        for domain in REGISTER:
            relations = [r for r in RELATIONS if r.domain == domain]
            metrics = [r.metric(POLICY_PATH[r.code]) for r in relations[:9]]
            grants = (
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
                    policy_id=f"{r.name}_{role}",
                    domain_id=domain,
                    principal_match=role,
                    max_clearance=r.level,
                    allowed_assets=(r.name,),
                    row_filter_sql=predicate,
                    denied_columns=("customer_phone_raw",) if domain == "sales" else (),
                )
                for r in relations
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
                metrics[0],
                policies,
                additional_metrics=metrics[1:],
                audit=AuditTraceRecord(
                    trace_id=trace,
                    mcp_session_id="mcp_" + trace,
                    principal_id="platform",
                    effective_domains=(domain,),
                    action="initialize_catalog",
                    status_code="OK",
                    created_at=now,
                ),
            )
            for r in relations:
                p = r.pipeline
                batch = _batch(r, p)
                if r.index == 0:
                    self.pipelines[domain] = p
                self.batches[p.raw] = batch
                live = [dict(row) for row in batch]
                if r.name == "sales_orders_masked":
                    live[0]["amount"], live[1]["amount"] = 120, 80
                masked = apply_masking_rules(live, p.asset.schema_columns, hash_salt=self.salt)
                tables[p.live] = tuple(masked[0]), tuple(tuple(row.values()) for row in masked)
                self.warehouse.put_staging_table(p.staging, *tables[p.live])
                for table, source in ((p.raw, None), (p.staging, p.raw), (p.live, p.staging)):
                    aid = table.split(".")[1]
                    raw = table == p.raw
                    asset = (
                        p.asset
                        if table == p.live
                        else DataAssetSpec(
                            asset_id=aid,
                            asset_name=table,
                            domain_id=domain,
                            asset_type=AssetType.WAREHOUSE_TABLE
                            if raw
                            else AssetType.DERIVED_TABLE,
                            classification=ClearanceLevel.RESTRICTED,
                            schema_columns=p.asset.schema_columns,
                            description=r.title,
                        )
                    )
                    u.data_assets.create(asset)
                    u.asset_bindings.create(
                        AssetBindingSpec(
                            binding_id=aid + "_binding",
                            domain_id=domain,
                            asset_id=aid,
                            raw_source_ref=source,
                            derived_warehouse_table=table,
                            masking_pushed_down=not raw,
                            knowledge_document_id=stage13_document_id(
                                POLICY_PATH[metrics[r.index % 9].metric_code]
                            )
                            if table == p.live
                            else None,
                        )
                    )
        # Named business dependencies augment the three-tier ingestion paths.
        inputs = {
            "east_sales_summary": ["sales_orders_masked"],
            "finance_revenue_ledger_masked": [
                "sales_orders_masked",
                "hr_payroll_masked",
                "purchase_orders",
            ],
            "fraud_alerts": ["finance_revenue_ledger_masked", "supplier_watchlist"],
            "control_remediation": ["access_reviews", "compliance_samples"],
            "labor_allocations": ["salary_disbursements"],
            "general_journals": ["supplier_lead_time", "channel_rebates"],
        }
        for target, sources in inputs.items():
            target_asset = u.data_assets.get_by_id(target)
            for source in sources:
                u.asset_bindings.create(
                    AssetBindingSpec(
                        binding_id=f"{target}_from_{source}",
                        asset_id=target,
                        domain_id=target_asset.domain_id,
                        raw_source_ref="derived." + source,
                        knowledge_document_id=stage13_document_id(
                            POLICY_PATH[
                                next(
                                    r.code
                                    for r in RELATIONS
                                    if r.domain == target_asset.domain_id and r.index == 0
                                )
                            ]
                        ),
                    )
                )
        self.warehouse.initialize(tables)

    def prepare_staging_batch(
        self, domain_id: str, *, verified: bool, principal: Principal | None = None
    ) -> PreparedBatch:
        p = self.pipelines[domain_id]
        with self.lock, self.uow() as u:
            u.set_read_only()
            asset = u.data_assets.get_by_id(p.asset.asset_id)
            if asset != p.asset or not u.domains.get_by_id(domain_id).is_active:
                raise AuthorizationDeniedError
            if principal is not None:
                if (
                    SHADOW_SWAP_ROLES.isdisjoint(principal.roles)
                    or domain_id not in principal.authorized_domains
                ):
                    raise AuthorizationDeniedError
                for table in (p.raw, p.staging, p.live):
                    resource = u.data_assets.get_by_id(table.split(".")[1])
                    names = (
                        (table, table.removeprefix("derived."))
                        if table.startswith("derived.")
                        else (table,)
                    )
                    owners = u.asset_bindings.find_by_derived_tables(names)
                    if (
                        len(owners) != 1
                        or owners[0].asset_id != resource.asset_id
                        or owners[0].domain_id != domain_id
                        or owners[0].derived_warehouse_table != table
                        or resource.domain_id != domain_id
                        or not resource.is_active
                        or not principal.clearance.allows(resource.classification)
                        or any(
                            not principal.clearance.allows(c.classification)
                            for c in resource.schema_columns
                        )
                    ):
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
                    raw_source_ref=p.staging,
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
