"""Unit tests for Stage 0B frozen Pydantic v2 contracts and Stage 13 interop schemas."""

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AssetQualitySnapshot,
    AssetType,
    AuditTraceRecord,
    ClearanceLevel,
    ColumnMaskingRule,
    CompiledSqlDecision,
    ConflictDetectionStage,
    ConflictSeverity,
    DataAssetSpec,
    DomainSpec,
    EvidenceRankingMetadata,
    LineageEdge,
    LineageEdgeType,
    LineageNode,
    LineageNodeType,
    LineageSubgraph,
    LocalEvidenceItem,
    MaskingStrategy,
    McpTraceCorrelation,
    MetricConflictAlert,
    Principal,
    QualityStatus,
    RetryClass,
    SearchDomainDocsRequest,
    SearchDomainDocsResponse,
    SemanticMetricSpec,
    SqlDecisionOutcome,
    has_phase1_doc_drift,
)


def test_principal_immutability_deduplication_and_scope_resolution() -> None:
    # Verify JSON/dict list coercion & deduplication
    principal = Principal.model_validate(
        {
            "principal_id": "user_01",
            "subject": "alice@atlas.local",
            "roles": ["analyst", "analyst"],
            "authorized_domains": ["finance", "sales", "finance"],
            "clearance": ClearanceLevel.CONFIDENTIAL,
        }
    )
    assert principal.roles == ("analyst",)
    assert principal.authorized_domains == ("finance", "sales")

    # Frozen immutability check
    with pytest.raises(ValidationError):
        principal.principal_id = "tampered"

    # Extra fields forbidden
    with pytest.raises(ValidationError):
        Principal.model_validate(
            {
                "principal_id": "user_01",
                "subject": "alice@atlas.local",
                "authorized_domains": ["finance"],
                "clearance": "INTERNAL",
                "unexpected_field": True,
            }
        )

    # Clearance ceiling helper (Stage 13 §5.1)
    assert principal.clearance.cap_at(ClearanceLevel.RESTRICTED) == ClearanceLevel.CONFIDENTIAL
    assert principal.clearance.cap_at(ClearanceLevel.INTERNAL) == ClearanceLevel.INTERNAL
    assert principal.clearance.cap_at(None) == ClearanceLevel.CONFIDENTIAL

    # Effective domain resolution (Fail-Closed on [] and unauthorized domain)
    assert principal.resolve_effective_domains(None) == ("finance", "sales")
    assert principal.resolve_effective_domains(["sales", "sales"]) == ("sales",)
    with pytest.raises(ValueError, match="Fail-Closed"):
        principal.resolve_effective_domains([])
    with pytest.raises(ValueError, match="Fail-Closed"):
        principal.resolve_effective_domains(["finance", "hr_secret"])


def test_surrogate_and_nan_rejection_on_frozen_models() -> None:
    with pytest.raises(ValidationError):
        Principal(
            principal_id="bad_\ud800_surrogate",
            subject="alice@atlas.local",
            authorized_domains=("finance",),
            clearance=ClearanceLevel.INTERNAL,
        )

    with pytest.raises(ValidationError):
        AssetQualitySnapshot(
            snapshot_id="snap_1",
            asset_id="asset_1",
            domain_id="finance",
            quality_status=QualityStatus.PASS,
            row_count=10,
            null_rate=float("nan"),
            freshness_lag_seconds=5,
            masking_verified=True,
            checked_at=datetime.now(UTC),
        )


def test_sensitive_column_requires_pushdown_masking_strategy() -> None:
    with pytest.raises(ValidationError, match="masking_strategy"):
        ColumnMaskingRule(
            column_name="id_card_no",
            data_type="TEXT",
            is_sensitive=True,
            classification=ClearanceLevel.RESTRICTED,
            masking_strategy=MaskingStrategy.NONE,
        )

    valid_rule = ColumnMaskingRule(
        column_name="id_card_no",
        data_type="TEXT",
        is_sensitive=True,
        classification=ClearanceLevel.RESTRICTED,
        masking_strategy=MaskingStrategy.PGCRYPTO_HMAC,
        derived_column_expr="encode(hmac(id_card_no, :key, 'sha256'), 'hex')",
    )
    asset = DataAssetSpec(
        asset_id="ast_orders",
        domain_id="finance",
        asset_name="derived_orders",
        asset_type=AssetType.DERIVED_TABLE,
        schema_columns=(valid_rule,),
    )
    binding = AssetBindingSpec(
        binding_id="bind_01",
        asset_id=asset.asset_id,
        domain_id="finance",
        raw_source_ref="raw_restricted.orders",
        derived_warehouse_table="derived.orders_masked",
        masking_pushed_down=True,
    )
    assert binding.masking_pushed_down is True


def test_semantic_metric_and_conflict_alert_enforce_adr003_local_citations() -> None:
    now = datetime.now(UTC)
    domain = DomainSpec(
        domain_id="finance",
        display_name="Finance Domain",
        owner="cfo_office",
        domain_epoch=3,
        knowledge_dir_relpath="domains/finance",
        created_at=now,
        updated_at=now,
    )
    assert domain.domain_epoch == 3

    metric = SemanticMetricSpec(
        metric_id="met_gmv",
        domain_id="finance",
        metric_code="net_gmv",
        display_name="Net GMV",
        sql_expression="SUM(gross_amount - refund_amount)",
        target_derived_table="derived.orders_masked",
        governing_document_id="doc_fin_001",
        governing_doc_version="2026.4",
        governing_doc_revision_id="rev_abc12345",
        governing_doc_content_hash="sha256_9988776655443322",
        citation_anchor_id="L1",
    )
    assert metric.governing_doc_content_hash == "sha256_9988776655443322"

    # ADR-003: WEB# citations are strictly forbidden
    with pytest.raises(ValidationError, match="ADR-003"):
        SemanticMetricSpec(
            metric_id="met_bad",
            domain_id="finance",
            metric_code="bad_metric",
            display_name="Bad",
            sql_expression="SUM(amount)",
            target_derived_table="derived.orders_masked",
            governing_document_id="doc_fin_001",
            governing_doc_version="1.0",
            governing_doc_revision_id="rev_1",
            governing_doc_content_hash="sha256_11223344",
            citation_anchor_id="WEB1",
        )

    matching_evidence = LocalEvidenceItem(
        citation_id="L1",
        document_id="doc_fin_001",
        document_version="2026.4",
        revision_id="rev_abc12345",
        chunk_id="chk_01",
        context_id="ctx_parent_01",
        domain_id="finance",
        classification=ClearanceLevel.INTERNAL,
        file_name="finance_handbook.md",
        relative_source_path="domains/finance/finance_handbook.md",
        evidence_type="TEXT_PARENT",
        section_path=("Metrics", "Net GMV"),
        source_anchor=None,
        content="Net GMV equals gross_amount minus refund_amount.",
        content_hash="sha256_9988776655443322",
        ranking_metadata=EvidenceRankingMetadata(rank=1, rerank_score=0.92),
    )
    assert has_phase1_doc_drift(metric, matching_evidence) is False

    drifted_evidence = matching_evidence.model_copy(
        update={
            "revision_id": "rev_new_9999",
            "content_hash": "sha256_updated_formula",
            "content": "Net GMV excludes tax_amount in addition to refund_amount.",
        }
    )
    assert has_phase1_doc_drift(metric, drifted_evidence) is True

    alert = MetricConflictAlert(
        alert_id="alt_001",
        trace_id="trace_conflict_01",
        domain_id="finance",
        metric_id=metric.metric_id,
        metric_code=metric.metric_code,
        conflict_severity=ConflictSeverity.HIGH,
        detection_stage=ConflictDetectionStage.PHASE_2_FORMULA_SEMANTIC_MISMATCH,
        expected_revision_id=metric.governing_doc_revision_id,
        observed_revision_id=drifted_evidence.revision_id,
        expected_content_hash=metric.governing_doc_content_hash,
        observed_content_hash=drifted_evidence.content_hash,
        db_sql_expression=metric.sql_expression,
        doc_excerpt=drifted_evidence.content,
        citation_id="L1",
        conflict_summary="Document v2026.4 rev_new_9999 deducts tax_amount, missing in SQL.",
        detected_at=now,
    )
    assert alert.conflict_severity == ConflictSeverity.HIGH


def test_compiled_sql_decision_retry_class_invariants() -> None:
    blocked = CompiledSqlDecision(
        decision_id="dec_01",
        trace_id="trc_00000001",
        principal_id="user_01",
        outcome=SqlDecisionOutcome.TERMINAL_BLOCK,
        retry_class=RetryClass.TERMINAL_BLOCK,
        reason_code="SEC_MULTI_STATEMENT",
        violated_rule_id="SEC-01",
        compiled_sql=None,
        policy_digest="pol_sha256_abc",
    )
    assert blocked.retry_class == RetryClass.TERMINAL_BLOCK

    # TERMINAL_BLOCK must never allow repairable retry_class or compiled_sql
    with pytest.raises(ValidationError, match="TERMINAL_BLOCK"):
        CompiledSqlDecision(
            decision_id="dec_bad_retry",
            trace_id="trc_00000001",
            principal_id="user_01",
            outcome=SqlDecisionOutcome.TERMINAL_BLOCK,
            retry_class=RetryClass.SYNTAX_REPAIRABLE,
            reason_code="SEC_DDL_FORBIDDEN",
            violated_rule_id="SEC-02",
            compiled_sql=None,
            policy_digest="pol_sha256_abc",
        )

    with pytest.raises(ValidationError, match="compiled_sql"):
        CompiledSqlDecision(
            decision_id="dec_bad_sql",
            trace_id="trc_00000001",
            principal_id="user_01",
            outcome=SqlDecisionOutcome.TERMINAL_BLOCK,
            retry_class=RetryClass.TERMINAL_BLOCK,
            reason_code="SEC_UNAUTHORIZED_TABLE",
            violated_rule_id="SEC-05",
            compiled_sql="SELECT 1",
            policy_digest="pol_sha256_abc",
        )

    allowed = CompiledSqlDecision(
        decision_id="dec_allow",
        trace_id="trc_00000002",
        principal_id="user_01",
        outcome=SqlDecisionOutcome.ALLOW,
        retry_class=RetryClass.NONE,
        reason_code="POLICY_ALLOW",
        compiled_sql="SELECT order_id FROM derived.orders_masked LIMIT 100",
        referenced_tables=("derived.orders_masked",),
        applied_limit=100,
        enforced_timeout_ms=5000,
        policy_digest="pol_sha256_abc",
    )
    assert allowed.applied_limit == 100


def test_lineage_redaction_strips_sensitive_identifiers() -> None:
    with pytest.raises(ValidationError, match="qualified_name"):
        LineageNode(
            node_id="node_raw_1",
            node_type=LineageNodeType.RAW_SOURCE,
            domain_id="hr",
            display_name="[REDACTED UPSTREAM]",
            classification=ClearanceLevel.RESTRICTED,
            is_redacted=True,
            qualified_name="raw_restricted.hr_salaries",
        )

    redacted_upstream = LineageNode(
        node_id="node_raw_1",
        node_type=LineageNodeType.RAW_SOURCE,
        domain_id="hr",
        display_name="[REDACTED UPSTREAM]",
        classification=ClearanceLevel.RESTRICTED,
        is_redacted=True,
    )
    visible_derived = LineageNode(
        node_id="node_derived_1",
        node_type=LineageNodeType.DERIVED_TABLE,
        domain_id="finance",
        display_name="Department Headcount Cost Summary",
        classification=ClearanceLevel.INTERNAL,
        is_redacted=False,
        qualified_name="derived.dept_cost_summary",
    )
    subgraph = LineageSubgraph(
        root_asset_id="node_derived_1",
        nodes=(redacted_upstream, visible_derived),
        edges=(
            LineageEdge(
                source_node_id="node_raw_1",
                target_node_id="node_derived_1",
                edge_type=LineageEdgeType.MASKED_INTO,
            ),
        ),
        redacted_node_count=1,
    )
    assert subgraph.redacted_node_count == 1


def test_stage13_search_domain_docs_contracts_and_audit_trace() -> None:
    correlation = McpTraceCorrelation.from_trace_id("trace_20261203_xyz")
    assert correlation.mcp_session_id == "mcp_trace_20261203_xyz"

    # S13-AC-04: Explicit empty requested_domains=[] rejected
    with pytest.raises(ValidationError, match="S13-AC-04"):
        SearchDomainDocsRequest.model_validate(
            {
                "query": "What is Net GMV?",
                "requested_domains": [],
                "trace_correlation": correlation,
            }
        )

    valid_req = SearchDomainDocsRequest(
        query="What is Net GMV?",
        requested_domains=("finance", "finance"),
        requested_max_classification=ClearanceLevel.INTERNAL,
        trace_correlation=correlation,
    )
    assert valid_req.requested_domains == ("finance",)

    # S13-AC-29: TEXT_PARENT must never fabricate source_anchor
    with pytest.raises(ValidationError, match="S13-AC-29"):
        LocalEvidenceItem(
            citation_id="L1",
            document_id="doc_1",
            document_version="1.0",
            revision_id="rev_1",
            chunk_id="chk_1",
            context_id="ctx_1",
            domain_id="finance",
            classification=ClearanceLevel.INTERNAL,
            file_name="policy.pdf",
            relative_source_path="domains/finance/policy.pdf",
            evidence_type="TEXT_PARENT",
            section_path=("Section 1",),
            source_anchor={"page": 3},
            content="Sample text",
            content_hash="hash_12345678",
            ranking_metadata=EvidenceRankingMetadata(rank=1),
        )

    denied_resp = SearchDomainDocsResponse(
        status="DENIED",
        reason_code="AUTHORIZATION_DENIED",
        trace_id="trace_20261203_xyz",
        cache_status="BYPASSED",
        evidence_items=(),
    )
    assert denied_resp.web_invoked is False

    audit = AuditTraceRecord(
        trace_id="trace_20261203_xyz",
        principal_id="user_01",
        mcp_session_id=correlation.mcp_session_id,
        action="search_domain_docs",
        requested_domains=("finance",),
        effective_domains=("finance",),
        rag_revision_ids=("rev_1",),
        local_citation_ids=("L1",),
        status_code="OK",
        created_at=datetime.now(UTC),
    )
    assert audit.web_invoked is False
