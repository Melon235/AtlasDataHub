from pathlib import Path

import pytest
from dagster import Definitions, materialize

from services.control_plane.services.shadow_swap_service import QualityGateFailedError
from services.knowledge_sync.bridge import InMemoryAtlasRagSyncRunner
from services.orchestrator.assets import DOMAINS, knowledge_policy_documents_synced
from services.orchestrator.catalog import PIPELINES
from services.orchestrator.definitions import defs
from services.orchestrator.resources import create_runtime
from services.orchestrator.warehouse_materializer import InMemoryStagingMaterializer


def test_asset_graph() -> None:
    Definitions.validate_loadable(defs)
    assert (
        len(set(defs.resolve_implicit_global_asset_job_def().asset_layer.executable_asset_keys))
        == 10
    )
    for spec in defs.resolve_all_asset_specs():
        assert not any(
            t in str((spec.description, spec.group_name, spec.metadata)).lower()
            for t in ("demo", "演示")
        )
    for _, check in DOMAINS:
        for cs in check.check_specs:
            assert cs.blocking and not any(
                t in str(cs.description).lower() for t in ("demo", "演示")
            )
    for name in (
        "sales_governed_publish_job",
        "hr_governed_publish_job",
        "finance_governed_publish_job",
        "all_domains_governed_publish_job",
        "knowledge_governance_sync_job",
    ):
        assert not any(
            t in str(defs.resolve_job_def(name).description).lower() for t in ("demo", "演示")
        )


def test_three_governed_releases(tmp_path: Path) -> None:
    rt = create_runtime(tmp_path)
    mat = rt.materializer
    assert isinstance(mat, InMemoryStagingMaterializer)
    previous = {p.live: mat.warehouse.read_live_table(p.live) for p in PIPELINES}
    assets = [a for domain, _ in DOMAINS for a in domain]
    result = materialize([*assets, *(check for _, check in DOMAINS)], resources={"governance": rt})
    assert result.success and len(result.get_asset_check_evaluations()) == 3
    with rt.control.uow() as u:
        for p in PIPELINES:
            req = rt.requests[result.run_id, p.domain]
            assert u.domains.get_by_id(p.domain).domain_epoch == 2
            assert (
                u.audit_traces.get_by_trace_id("publish_" + req.quality_snapshot.snapshot_id).action
                == "shadow_table_swap"
            )
            cols, rows = mat.warehouse.read_live_table(p.live)
            assert rows and (cols, rows) != previous[p.live]
            for idx, r in enumerate(p.asset.schema_columns):
                if r.is_sensitive:
                    assert rows[0][idx] != mat.batches[p.raw][0][cols[idx]]


def test_blocking_check_keeps_live_generation(tmp_path: Path) -> None:
    rt = create_runtime(tmp_path)
    mat = rt.materializer
    assert isinstance(mat, InMemoryStagingMaterializer)
    p = PIPELINES[0]
    old = mat.warehouse.read_live_table(p.live)
    assets, check = DOMAINS[0]
    run = materialize(
        [*assets, check],
        resources={"governance": rt},
        run_config={
            "ops": {assets[1].node_def.name: {"config": {"bypass_masking_for_gate_test": True}}}
        },
        raise_on_error=False,
    )
    assert not run.success and not run.get_asset_check_evaluations()[0].passed
    assert not any(m.asset_key == assets[2].key for m in run.get_asset_materialization_events())
    req = rt.requests[run.run_id, p.domain]
    with pytest.raises(QualityGateFailedError, match="MASKING_NOT_VERIFIED"):
        rt.control.swap.execute_swap(rt.control.principal, req, "blocked_release")
    forged = req.model_copy(
        update={
            "quality_snapshot": req.quality_snapshot.model_copy(
                update={
                    "masking_verified": True,
                    "quality_status": req.quality_snapshot.quality_status.PASS,
                }
            )
        }
    )
    with pytest.raises(QualityGateFailedError, match="MASKING_NOT_VERIFIED"):
        rt.control.swap.execute_swap(rt.control.principal, forged, "missing_stage_seal")
    assert mat.warehouse.read_live_table(p.live) == old
    with rt.control.uow() as u:
        assert u.domains.get_by_id(p.domain).domain_epoch == 1


def test_knowledge_asset(tmp_path: Path) -> None:
    rt = create_runtime(tmp_path, runner=InMemoryAtlasRagSyncRunner())
    run = materialize([knowledge_policy_documents_synced], resources={"governance": rt})
    assert run.success and (tmp_path / "sales/publication_policy.md").is_file()
    with rt.control.uow() as u:
        assert u.domains.get_by_id("sales").domain_epoch == 2
        assert u.audit_traces.get_by_trace_id("knowledge_" + run.run_id).rag_revision_ids
