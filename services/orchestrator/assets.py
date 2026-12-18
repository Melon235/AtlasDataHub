from datetime import UTC, datetime
from hashlib import sha256

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetChecksDefinition,
    AssetCheckSeverity,
    AssetExecutionContext,
    AssetsDefinition,
    Config,
    MaterializeResult,
    asset,
    asset_check,
)

from services.control_plane.schemas.contracts import QualityStatus
from services.control_plane.services.knowledge_sync_service import KnowledgeDocumentIngestRequest
from services.control_plane.services.shadow_swap_service import (
    ShadowSwapRequest,
    staging_quality_seal,
)
from services.knowledge_sync.bridge import stage13_document_id
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource, configured_pipelines


class StagingConfig(Config):
    bypass_masking_for_gate_test: bool = False


def _domain_assets(p: Pipeline) -> tuple[tuple[AssetsDefinition, ...], AssetChecksDefinition]:
    stem = {"sales": "sales_orders", "finance": "finance_ledger", "hr": "hr_payroll"}[p.domain]
    group = p.domain + "_domain"
    required = {"governance"}

    @asset(
        name="raw_" + stem,
        group_name=group,
        required_resource_keys=required,
        description="核验受限源批次，仅记录行数。",
    )
    def raw(context: AssetExecutionContext) -> MaterializeResult[None]:
        resource: WarehouseMaterializerResource = context.resources.governance
        return MaterializeResult(metadata={"row_count": resource.materializer.source_count(p)})

    @asset(
        name="staging_" + stem + "_masked",
        group_name=group,
        required_resource_keys=required,
        deps=[raw],
        description="写时脱敏物化至隔离暂存区。",
    )
    def stage(context: AssetExecutionContext, config: StagingConfig) -> MaterializeResult[None]:
        resource: WarehouseMaterializerResource = context.resources.governance
        resource.materializer.materialize(p, bypass=config.bypass_masking_for_gate_test)
        return MaterializeResult(metadata={"staging_table": p.staging})

    @asset_check(
        asset=stage,
        name="check_" + stem + "_masking_and_quality",
        blocking=True,
        required_resource_keys=required,
        description="核验整批数据与当前治理列契约，合格后由表所有者签章。",
    )
    def gate(context: AssetCheckExecutionContext) -> AssetCheckResult:
        resource: WarehouseMaterializerResource = context.resources.governance
        with resource.control.uow() as u:
            u.set_read_only()
            registered = u.data_assets.get_by_id(p.asset.asset_id)
            if (
                registered.domain_id != p.domain
                or not registered.is_active
                or registered.schema_columns != p.asset.schema_columns
                or not u.domains.get_by_id(p.domain).is_active
            ):
                raise ValueError("ASSET_CONTRACT_CHANGED")
        with resource.materializer.inspect(p) as inspection:
            report = inspection.report
            stamp = datetime.now(UTC)
            sid = sha256(f"{context.run.run_id}/{p.domain}".encode()).hexdigest()
            snap = report.to_snapshot(
                asset_id=p.asset.asset_id, domain_id=p.domain, snapshot_id=sid, checked_at=stamp
            )
            request = ShadowSwapRequest(
                domain_id=p.domain,
                asset_id=p.asset.asset_id,
                binding_id=p.asset.asset_id + "_binding",
                staging_table=p.staging,
                target_derived_table=p.live,
                raw_source_ref=p.raw,
                quality_snapshot=snap,
            )
            passed = report.quality_status == QualityStatus.PASS
            if passed:
                inspection.stamp_quality_seal(p.staging, staging_quality_seal(registered, request))
        resource.requests[context.run.run_id, p.domain] = request
        return AssetCheckResult(
            passed=passed,
            severity=AssetCheckSeverity.ERROR,
            metadata=report.model_dump(mode="json"),
        )

    @asset(
        name="derived_" + stem + "_published",
        group_name=group,
        required_resource_keys=required,
        deps=[stage],
        description="通过治理服务发布已签章资产并推进域纪元。",
    )
    def publish(context: AssetExecutionContext) -> MaterializeResult[None]:
        resource: WarehouseMaterializerResource = context.resources.governance
        request = resource.requests[context.run.run_id, p.domain]
        r = resource.control.swap.execute_swap(
            resource.control.principal, request, "publish_" + request.quality_snapshot.snapshot_id
        ).entity
        return MaterializeResult(
            metadata={
                "swap_token": r.swap_token,
                "previous_domain_epoch": r.previous_domain_epoch,
                "new_domain_epoch": r.new_domain_epoch,
                "target_derived_table": r.target_derived_table,
                "retired_table": r.retired_table,
                "row_count": r.quality_snapshot.row_count,
            }
        )

    return (raw, stage, publish), gate


DOMAINS = [_domain_assets(p) for p in configured_pipelines()]


@asset(
    group_name="knowledge_governance",
    required_resource_keys={"governance"},
    description="入湖销售治理制度并同步本地知识目录。",
)
def knowledge_policy_documents_synced(context: AssetExecutionContext) -> MaterializeResult[None]:
    resource: WarehouseMaterializerResource = context.resources.governance
    path = "sales/publication_policy.md"
    request = KnowledgeDocumentIngestRequest(
        domain_id="sales",
        asset_id="sales_publication_policy",
        binding_id="sales_publication_policy_file",
        document_id=stage13_document_id(path),
        document_version="v1",
        relative_file_name="publication_policy.md",
        content_text="销售订单发布制度：敏感字段须通过写时脱敏与治理质量门禁。",
    )
    r = resource.control.knowledge.ingest_document(
        resource.control.principal, request, "knowledge_" + context.run.run_id
    ).entity
    return MaterializeResult(
        metadata={
            "sync_id": r.sync_receipt.sync_id,
            "observed_revision_id": r.sync_receipt.observed_revision_id,
            "observed_content_hash": r.sync_receipt.observed_content_hash,
            "new_domain_epoch": r.new_domain_epoch,
        }
    )
