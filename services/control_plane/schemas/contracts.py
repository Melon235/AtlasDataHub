"""Canonical Pydantic v2 frozen contracts (v1.1/v1.2) aligned with AtlasRAG Stage 13 & ADR-003.

NOTE: Dual-repo boundary invariant — this module MUST NEVER import `atlasrag` or any I/O SDK.
"""

import re
from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated, Any, Literal

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    model_validator,
)

_DOMAIN_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
_LOCAL_CITATION_RE = re.compile(r"^L[1-9][0-9]*$")
_MCP_SESSION_ID_RE = re.compile(r"^mcp_[A-Za-z0-9_-]{8,96}$")
_TRACE_ID_SAFE_RE = re.compile(r"^[A-Za-z0-9_-]{8,96}$")
_RULE_ID_RE = re.compile(r"^(SEC-(0[1-9]|1[0-9]|20)|AUTH-0[1-4])$")


_SURROGATES = re.compile(r"[\ud800-\udfff]")


def _validate_unicode_scalar_text(text: str) -> str:
    # Validate even ASCII identifiers for NUL. Only non-ASCII text can contain
    # a surrogate. Both checks run in C instead of iterating through every ID.
    if "\x00" in text:
        raise ValueError("NUL bytes are forbidden in contract strings")
    if not text.isascii() and _SURROGATES.search(text):
        raise ValueError("UTF-16 surrogate characters are forbidden in contract strings")
    return text


def _validate_structure_recursively(value: object, visited: set[int] | None = None) -> None:
    if isinstance(value, str):
        _validate_unicode_scalar_text(value)
        return
    if visited is None:
        visited = set()
    if isinstance(value, BaseModel):
        obj_id = id(value)
        if obj_id in visited:
            return
        visited.add(obj_id)
        for field_val in vars(value).values():
            _validate_structure_recursively(field_val, visited)
        return
    if isinstance(value, Mapping):
        obj_id = id(value)
        if obj_id in visited:
            return
        visited.add(obj_id)
        for k, v in value.items():
            _validate_structure_recursively(k, visited)
            _validate_structure_recursively(v, visited)
        return
    if isinstance(value, (list, tuple, set, frozenset)):
        obj_id = id(value)
        if obj_id in visited:
            return
        visited.add(obj_id)
        for item in value:
            _validate_structure_recursively(item, visited)


def _ensure_non_blank(value: str) -> str:
    _validate_unicode_scalar_text(value)
    if not value or not value.strip():
        raise ValueError("string value must not be empty or whitespace-only")
    return value


def _ensure_domain_slug(value: str) -> str:
    _validate_unicode_scalar_text(value)
    if not _DOMAIN_SLUG_RE.fullmatch(value):
        raise ValueError(f"invalid domain_id '{value}'; expected pattern {_DOMAIN_SLUG_RE.pattern}")
    return value


def _ensure_local_citation(value: str) -> str:
    _validate_unicode_scalar_text(value)
    if value.upper().startswith("WEB"):
        raise ValueError(
            f"external web citation '{value}' is forbidden by ADR-003 local-only boundary"
        )
    if not _LOCAL_CITATION_RE.fullmatch(value):
        raise ValueError(
            f"invalid citation_id '{value}'; expected local citation pattern ^L[1-9][0-9]*$"
        )
    return value


def _ensure_mcp_session_id(value: str) -> str:
    _validate_unicode_scalar_text(value)
    if not _MCP_SESSION_ID_RE.fullmatch(value):
        raise ValueError(
            f"invalid mcp_session_id '{value}'; expected pattern {_MCP_SESSION_ID_RE.pattern}"
        )
    return value


def _ensure_ordered_sequence(value: object) -> object:
    if not isinstance(value, (list, tuple)):
        raise ValueError("collection input must be an ordered list or tuple")
    return value


def _ensure_strict_float(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("numeric field must be an int or float (bool/str coercion forbidden)")
    return float(value)


NonBlankStr = Annotated[str, AfterValidator(_ensure_non_blank)]
DomainSlug = Annotated[str, AfterValidator(_ensure_domain_slug)]
LocalCitationId = Annotated[str, AfterValidator(_ensure_local_citation)]
McpSessionId = Annotated[str, AfterValidator(_ensure_mcp_session_id)]
StrictFloat = Annotated[float, BeforeValidator(_ensure_strict_float)]


class FrozenContractModel(BaseModel):
    """Strict immutable base model for all AtlasDataHub contracts."""

    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
        allow_inf_nan=False,
        revalidate_instances="always",
    )

    @model_validator(mode="before")
    @classmethod
    def _reject_invalid_unicode_recursively(cls, value: object) -> object:
        _validate_structure_recursively(value)
        return value


class ClearanceLevel(StrEnum):
    """Enterprise data & document classification ceiling (aligned with AtlasRAG Stage 13)."""

    PUBLIC_INTERNAL = "PUBLIC_INTERNAL"
    INTERNAL = "INTERNAL"
    CONFIDENTIAL = "CONFIDENTIAL"
    RESTRICTED = "RESTRICTED"

    @property
    def rank(self) -> int:
        order: dict[ClearanceLevel, int] = {
            ClearanceLevel.PUBLIC_INTERNAL: 0,
            ClearanceLevel.INTERNAL: 1,
            ClearanceLevel.CONFIDENTIAL: 2,
            ClearanceLevel.RESTRICTED: 3,
        }
        return order[self]

    def cap_at(self, requested: "ClearanceLevel | None") -> "ClearanceLevel":
        """Compute min(self, requested) per Stage 13 §5.1 clearance ceiling rule."""
        if requested is None:
            return self
        return self if self.rank <= requested.rank else requested

    def allows(self, asset_classification: "ClearanceLevel") -> bool:
        """Return True iff caller clearance >= target asset classification."""
        return self.rank >= asset_classification.rank


class PrincipalType(StrEnum):
    """Authenticated caller category."""

    HUMAN_USER = "HUMAN_USER"
    INTERNAL_SERVICE = "INTERNAL_SERVICE"
    PIPELINE_WORKER = "PIPELINE_WORKER"


class AssetType(StrEnum):
    """Governed asset kind in Control Plane catalog."""

    WAREHOUSE_TABLE = "WAREHOUSE_TABLE"
    DERIVED_TABLE = "DERIVED_TABLE"
    KNOWLEDGE_DOC = "KNOWLEDGE_DOC"
    METRIC_VIEW = "METRIC_VIEW"


class MaskingStrategy(StrEnum):
    """Write-time derived-table pushdown masking strategy (SEC-09)."""

    NONE = "NONE"
    PGCRYPTO_HMAC = "PGCRYPTO_HMAC"
    HASH_SHA256 = "HASH_SHA256"
    PARTIAL_MASK = "PARTIAL_MASK"
    GENERALIZE = "GENERALIZE"
    REDACT_NULL = "REDACT_NULL"
    DROP_COLUMN = "DROP_COLUMN"


class SqlDecisionOutcome(StrEnum):
    """PolicyCompiler high-level adjudication outcome."""

    ALLOW = "ALLOW"
    REPAIRABLE_REJECT = "REPAIRABLE_REJECT"
    TERMINAL_BLOCK = "TERMINAL_BLOCK"


class RetryClass(StrEnum):
    """Orchestrator retry classification — TERMINAL_BLOCK forbids any LLM retry (SEC-16)."""

    NONE = "NONE"
    SYNTAX_REPAIRABLE = "SYNTAX_REPAIRABLE"
    SCHEMA_MISMATCH_REPAIRABLE = "SCHEMA_MISMATCH_REPAIRABLE"
    TERMINAL_BLOCK = "TERMINAL_BLOCK"


class LineageNodeType(StrEnum):
    """Node category in permission-aware lineage DAG."""

    RAW_SOURCE = "RAW_SOURCE"
    DERIVED_TABLE = "DERIVED_TABLE"
    COLUMN = "COLUMN"
    SEMANTIC_METRIC = "SEMANTIC_METRIC"
    KNOWLEDGE_DOC = "KNOWLEDGE_DOC"
    PIPELINE_JOB = "PIPELINE_JOB"


class LineageEdgeType(StrEnum):
    """Directed relationship in lineage DAG."""

    DERIVED_FROM = "DERIVED_FROM"
    MASKED_INTO = "MASKED_INTO"
    GOVERNED_BY_DOC = "GOVERNED_BY_DOC"
    COMPUTES_METRIC = "COMPUTES_METRIC"
    CONSUMED_BY = "CONSUMED_BY"


class ConflictSeverity(StrEnum):
    """Severity tier for two-phase DB-Doc metric conflict detection."""

    NONE = "NONE"
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class ConflictDetectionStage(StrEnum):
    """Stage of two-phase DB-Doc metric conflict detection."""

    PHASE_1_REVISION_HASH_DRIFT = "PHASE_1_REVISION_HASH_DRIFT"
    PHASE_2_FORMULA_SEMANTIC_MISMATCH = "PHASE_2_FORMULA_SEMANTIC_MISMATCH"


class QualityStatus(StrEnum):
    """Data asset health snapshot status."""

    PASS = "PASS"
    WARN = "WARN"
    FAIL = "FAIL"
    UNKNOWN = "UNKNOWN"


class McpTargetAudience(StrEnum):
    """Pinned JWT audiences preventing cross-service token confusion (AUTH-02)."""

    CONTROL_PLANE = "atlas-control-plane"
    DATA_MCP = "atlas-data-mcp"
    RAG_MCP = "atlas-rag-mcp"


def _dedupe_preserving_order(items: tuple[str, ...]) -> tuple[str, ...]:
    seen: set[str] = set()
    result: list[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            result.append(item)
    return tuple(result)


class Principal(FrozenContractModel):
    """Verified zero-trust caller identity and authorization ceiling."""

    principal_id: NonBlankStr
    subject: NonBlankStr
    roles: Annotated[tuple[NonBlankStr, ...], BeforeValidator(_ensure_ordered_sequence)] = ()
    authorized_domains: Annotated[tuple[DomainSlug, ...], BeforeValidator(_ensure_ordered_sequence)]
    clearance: ClearanceLevel
    principal_type: PrincipalType = PrincipalType.HUMAN_USER
    tenant_id: NonBlankStr | None = None

    @model_validator(mode="after")
    def _normalize_and_validate_grants(self) -> "Principal":
        deduped_domains = _dedupe_preserving_order(self.authorized_domains)
        deduped_roles = _dedupe_preserving_order(self.roles)
        if deduped_domains != self.authorized_domains:
            object.__setattr__(self, "authorized_domains", deduped_domains)
        if deduped_roles != self.roles:
            object.__setattr__(self, "roles", deduped_roles)
        return self

    def resolve_effective_domains(
        self, requested_domains: tuple[str, ...] | list[str] | None
    ) -> tuple[str, ...]:
        """Resolve effective domain scope with strict Fail-Closed semantics (Stage 13 §5.1).

        Raises ValueError on empty authorized_domains, explicit empty requested_domains,
        or any unauthorized domain request.
        """
        if not self.authorized_domains:
            raise ValueError("Principal has no authorized_domains (Fail-Closed DENIED)")
        if requested_domains is None:
            return self.authorized_domains
        if len(requested_domains) == 0:
            raise ValueError("Explicit empty requested_domains=[] is forbidden (Fail-Closed)")
        normalized = _dedupe_preserving_order(
            tuple(_ensure_domain_slug(d) for d in requested_domains)
        )
        authorized_set = set(self.authorized_domains)
        unauthorized = [d for d in normalized if d not in authorized_set]
        if unauthorized:
            raise ValueError("Requested domains exceed Principal grants (Fail-Closed DENIED)")
        return normalized


class DomainSpec(FrozenContractModel):
    """Governed business domain metadata and monotonic cache-invalidation epoch."""

    domain_id: DomainSlug
    display_name: NonBlankStr
    owner: NonBlankStr
    default_classification: ClearanceLevel = ClearanceLevel.INTERNAL
    domain_epoch: int = Field(default=1, ge=1)
    knowledge_dir_relpath: NonBlankStr
    is_active: bool = True
    created_at: AwareDatetime
    updated_at: AwareDatetime


class ColumnMaskingRule(FrozenContractModel):
    """Column-level sensitivity and write-time masking specification."""

    column_name: NonBlankStr
    data_type: NonBlankStr
    is_sensitive: bool = False
    classification: ClearanceLevel = ClearanceLevel.INTERNAL
    masking_strategy: MaskingStrategy = MaskingStrategy.NONE
    derived_column_expr: NonBlankStr | None = None

    @model_validator(mode="after")
    def _enforce_sensitive_masking(self) -> "ColumnMaskingRule":
        if self.is_sensitive and self.masking_strategy == MaskingStrategy.NONE:
            raise ValueError(
                f"sensitive column '{self.column_name}' must declare a non-NONE masking_strategy"
            )
        return self


class DataAssetSpec(FrozenContractModel):
    """Structured or unstructured data asset registered in Control Plane."""

    asset_id: NonBlankStr
    domain_id: DomainSlug
    asset_name: NonBlankStr
    asset_type: AssetType
    classification: ClearanceLevel = ClearanceLevel.INTERNAL
    schema_columns: Annotated[
        tuple[ColumnMaskingRule, ...], BeforeValidator(_ensure_ordered_sequence)
    ] = ()
    description: str = ""
    is_active: bool = True


class AssetBindingSpec(FrozenContractModel):
    """Physical binding linking raw sources, masked derived tables, and local docs."""

    binding_id: NonBlankStr
    asset_id: NonBlankStr
    domain_id: DomainSlug
    raw_source_ref: NonBlankStr | None = None
    derived_warehouse_table: NonBlankStr | None = None
    knowledge_document_id: NonBlankStr | None = None
    knowledge_revision_id: NonBlankStr | None = None
    masking_pushed_down: bool = True

    @model_validator(mode="after")
    def _require_at_least_one_target(self) -> "AssetBindingSpec":
        if self.derived_warehouse_table is None and self.knowledge_document_id is None:
            raise ValueError(
                "AssetBindingSpec must bind at least derived_warehouse_table or "
                "knowledge_document_id"
            )
        return self


class RbacPolicySpec(FrozenContractModel):
    """Domain and asset RBAC policy rule evaluated by PolicyCompiler."""

    policy_id: NonBlankStr
    principal_match: NonBlankStr
    domain_id: DomainSlug
    max_clearance: ClearanceLevel
    allowed_assets: Annotated[tuple[NonBlankStr, ...], BeforeValidator(_ensure_ordered_sequence)]
    denied_columns: Annotated[
        tuple[NonBlankStr, ...], BeforeValidator(_ensure_ordered_sequence)
    ] = ()
    row_filter_sql: NonBlankStr | None = None
    is_active: bool = True


class SemanticMetricSpec(FrozenContractModel):
    """Canonical business metric linking SQL formula with local governing doc snapshot."""

    metric_id: NonBlankStr
    domain_id: DomainSlug
    metric_code: NonBlankStr
    display_name: NonBlankStr
    sql_expression: NonBlankStr
    target_derived_table: NonBlankStr
    unit: NonBlankStr | None = None
    classification: ClearanceLevel = ClearanceLevel.INTERNAL
    governing_document_id: NonBlankStr
    governing_doc_version: NonBlankStr
    governing_doc_revision_id: NonBlankStr
    governing_doc_content_hash: NonBlankStr = Field(min_length=8, max_length=128)
    citation_anchor_id: LocalCitationId | None = None
    is_active: bool = True


class CompiledSqlDecision(FrozenContractModel):
    """Immutable output of PolicyCompiler gating all warehouse_ro executions."""

    decision_id: NonBlankStr
    trace_id: NonBlankStr
    principal_id: NonBlankStr
    outcome: SqlDecisionOutcome
    retry_class: RetryClass
    reason_code: NonBlankStr
    violated_rule_id: str | None = None
    compiled_sql: NonBlankStr | None = None
    referenced_tables: Annotated[
        tuple[NonBlankStr, ...], BeforeValidator(_ensure_ordered_sequence)
    ] = ()
    applied_limit: int | None = Field(default=None, ge=1, le=10000)
    enforced_timeout_ms: int = Field(default=5000, ge=100, le=5000)
    policy_digest: NonBlankStr

    @model_validator(mode="after")
    def _validate_decision_state_machine(self) -> "CompiledSqlDecision":
        if self.violated_rule_id is not None and not _RULE_ID_RE.fullmatch(self.violated_rule_id):
            raise ValueError(
                f"invalid violated_rule_id '{self.violated_rule_id}'; expected SEC-01..20 or "
                "AUTH-01..04"
            )
        if self.outcome == SqlDecisionOutcome.TERMINAL_BLOCK:
            if self.retry_class != RetryClass.TERMINAL_BLOCK:
                raise ValueError(
                    "TERMINAL_BLOCK outcome must pair with RetryClass.TERMINAL_BLOCK (0 retries)"
                )
            if self.compiled_sql is not None:
                raise ValueError("TERMINAL_BLOCK decision must never emit compiled_sql")
        elif self.outcome == SqlDecisionOutcome.ALLOW:
            if self.retry_class != RetryClass.NONE:
                raise ValueError("ALLOW outcome must pair with RetryClass.NONE")
            if self.compiled_sql is None:
                raise ValueError("ALLOW outcome must provide non-empty compiled_sql")
            if self.applied_limit is None:
                raise ValueError("ALLOW outcome must enforce an explicit applied_limit (SEC-11)")
        elif self.outcome == SqlDecisionOutcome.REPAIRABLE_REJECT:
            if self.retry_class not in {
                RetryClass.SYNTAX_REPAIRABLE,
                RetryClass.SCHEMA_MISMATCH_REPAIRABLE,
            }:
                raise ValueError(
                    "REPAIRABLE_REJECT outcome requires SYNTAX_REPAIRABLE or "
                    "SCHEMA_MISMATCH_REPAIRABLE retry_class"
                )
            if self.compiled_sql is not None:
                raise ValueError("REPAIRABLE_REJECT decision must not emit compiled_sql")
        return self


class LineageNode(FrozenContractModel):
    """Node in permission-filtered data & knowledge lineage graph."""

    node_id: NonBlankStr
    node_type: LineageNodeType
    domain_id: DomainSlug
    display_name: NonBlankStr
    classification: ClearanceLevel = ClearanceLevel.INTERNAL
    is_redacted: bool = False
    qualified_name: NonBlankStr | None = None
    metadata: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _enforce_redaction_sanitization(self) -> "LineageNode":
        if self.is_redacted:
            if self.qualified_name is not None:
                raise ValueError("redacted LineageNode must strip qualified_name (None)")
            if self.metadata:
                raise ValueError("redacted LineageNode must strip metadata to empty dict")
        return self


class LineageEdge(FrozenContractModel):
    """Directed edge in lineage graph."""

    source_node_id: NonBlankStr
    target_node_id: NonBlankStr
    edge_type: LineageEdgeType
    transformation_summary: str | None = None

    @model_validator(mode="after")
    def _forbid_self_loop(self) -> "LineageEdge":
        if self.source_node_id == self.target_node_id:
            raise ValueError("LineageEdge cannot form a self-loop on the same node_id")
        return self


class LineageSubgraph(FrozenContractModel):
    """Bounded DAG lineage projection returned to callers."""

    root_asset_id: NonBlankStr
    nodes: Annotated[tuple[LineageNode, ...], BeforeValidator(_ensure_ordered_sequence)]
    edges: Annotated[tuple[LineageEdge, ...], BeforeValidator(_ensure_ordered_sequence)] = ()
    redacted_node_count: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def _verify_node_references_and_redaction_count(self) -> "LineageSubgraph":
        node_ids = {node.node_id for node in self.nodes}
        for edge in self.edges:
            if edge.source_node_id not in node_ids or edge.target_node_id not in node_ids:
                raise ValueError("LineageEdge endpoints must exist in LineageSubgraph.nodes")
        actual_redacted = sum(1 for node in self.nodes if node.is_redacted)
        if self.redacted_node_count != actual_redacted:
            raise ValueError(
                f"redacted_node_count ({self.redacted_node_count}) does not match "
                f"actual redacted nodes ({actual_redacted})"
            )
        return self


class MetricConflictAlert(FrozenContractModel):
    """Two-phase DB-Doc metric definition discrepancy alert."""

    alert_id: NonBlankStr
    trace_id: NonBlankStr
    domain_id: DomainSlug
    metric_id: NonBlankStr
    metric_code: NonBlankStr
    conflict_severity: ConflictSeverity
    detection_stage: ConflictDetectionStage
    expected_revision_id: NonBlankStr
    observed_revision_id: NonBlankStr
    expected_content_hash: NonBlankStr
    observed_content_hash: NonBlankStr
    db_sql_expression: NonBlankStr
    doc_excerpt: NonBlankStr
    citation_id: LocalCitationId
    conflict_summary: NonBlankStr
    requires_human_governance: bool = True
    detected_at: AwareDatetime


class AssetQualitySnapshot(FrozenContractModel):
    """Periodic data quality and pushdown-masking verification snapshot."""

    snapshot_id: NonBlankStr
    asset_id: NonBlankStr
    domain_id: DomainSlug
    quality_status: QualityStatus
    row_count: int = Field(ge=0)
    null_rate: StrictFloat = Field(ge=0.0, le=1.0)
    freshness_lag_seconds: int = Field(ge=0)
    masking_verified: bool
    checked_at: AwareDatetime


class AuditTraceRecord(FrozenContractModel):
    """End-to-end immutable audit record enforcing ADR-003 local-only provenance."""

    trace_id: NonBlankStr
    principal_id: NonBlankStr
    mcp_session_id: McpSessionId
    action: NonBlankStr
    requested_domains: Annotated[
        tuple[DomainSlug, ...], BeforeValidator(_ensure_ordered_sequence)
    ] = ()
    effective_domains: Annotated[
        tuple[DomainSlug, ...], BeforeValidator(_ensure_ordered_sequence)
    ] = ()
    sql_decision_outcome: SqlDecisionOutcome | None = None
    retry_class: RetryClass = RetryClass.NONE
    rag_revision_ids: Annotated[
        tuple[NonBlankStr, ...], BeforeValidator(_ensure_ordered_sequence)
    ] = ()
    local_citation_ids: Annotated[
        tuple[LocalCitationId, ...], BeforeValidator(_ensure_ordered_sequence)
    ] = ()
    web_invoked: Literal[False] = False
    conflict_severity: ConflictSeverity = ConflictSeverity.NONE
    status_code: NonBlankStr
    created_at: AwareDatetime


# =============================================================================
# AtlasRAG Stage 13 `search_domain_docs` Wire-Compatible Client Contracts
# =============================================================================


class McpTraceCorrelation(FrozenContractModel):
    """Trace correlation payload binding `mcp_{trace_id}` session namespace."""

    correlation_id: NonBlankStr = Field(min_length=1, max_length=128)
    mcp_session_id: McpSessionId

    @classmethod
    def from_trace_id(cls, trace_id: str) -> "McpTraceCorrelation":
        _validate_unicode_scalar_text(trace_id)
        if not _TRACE_ID_SAFE_RE.fullmatch(trace_id):
            raise ValueError(
                f"trace_id '{trace_id}' must match {_TRACE_ID_SAFE_RE.pattern} to derive "
                "mcp_session_id"
            )
        return cls(correlation_id=trace_id, mcp_session_id=f"mcp_{trace_id}")


class DocumentVersionConstraints(FrozenContractModel):
    """Optional logical document / revision pinning (never relaxes ACL)."""

    document_id: NonBlankStr | None = None
    document_version: NonBlankStr | None = None
    revision_id: NonBlankStr | None = None


class SearchDomainDocsFilters(FrozenContractModel):
    """Optional non-security metadata narrowing filters."""

    file_name: NonBlankStr | None = Field(default=None, max_length=255)
    source_type: Literal["PDF", "DOCX", "XLSX", "MD", "TXT"] | None = None
    sheet_name: NonBlankStr | None = Field(default=None, max_length=128)


class SearchDomainDocsRequest(FrozenContractModel):
    """Client contract for AtlasRAG Stage 13 `search_domain_docs` (§5.1)."""

    query: NonBlankStr = Field(min_length=1, max_length=4096)
    requested_domains: (
        Annotated[tuple[DomainSlug, ...], BeforeValidator(_ensure_ordered_sequence)] | None
    ) = None
    requested_max_classification: ClearanceLevel | None = None
    max_evidence: int = Field(default=5, ge=1, le=5)
    document_version_constraints: DocumentVersionConstraints | None = None
    filters: SearchDomainDocsFilters | None = None
    bypass_cache: bool = False
    trace_correlation: McpTraceCorrelation

    @model_validator(mode="after")
    def _reject_explicit_empty_domains(self) -> "SearchDomainDocsRequest":
        if self.requested_domains is not None:
            if len(self.requested_domains) == 0:
                raise ValueError(
                    "requested_domains=[] is forbidden by S13-AC-04 (Fail-Closed); "
                    "pass None to request all authorized domains"
                )
            if len(self.requested_domains) > 32:
                raise ValueError("requested_domains exceeds maxItems=32")
            deduped = _dedupe_preserving_order(self.requested_domains)
            if deduped != self.requested_domains:
                object.__setattr__(self, "requested_domains", deduped)
        return self


class EvidenceRankingMetadata(FrozenContractModel):
    """Hybrid Dense + BM25 + RRF + BGE reranking score provenance."""

    rank: int = Field(ge=1)
    dense_score: StrictFloat | None = None
    bm25_score: StrictFloat | None = None
    fusion_score: StrictFloat | None = None
    rerank_score: StrictFloat | None = None


class LocalEvidenceItem(FrozenContractModel):
    """Canonical local evidence chunk delivered by AtlasRAG Stage 13 (§5.2)."""

    citation_id: LocalCitationId
    document_id: NonBlankStr
    asset_id: NonBlankStr | None = None
    document_version: NonBlankStr
    revision_id: NonBlankStr
    chunk_id: NonBlankStr
    context_id: NonBlankStr
    domain_id: DomainSlug
    classification: ClearanceLevel
    file_name: NonBlankStr
    relative_source_path: NonBlankStr
    evidence_type: Literal["TEXT_PARENT", "TABLE"]
    section_path: Annotated[tuple[str, ...], BeforeValidator(_ensure_ordered_sequence)]
    source_anchor: dict[str, Any] | None = None
    content: NonBlankStr = Field(max_length=16384)
    content_hash: NonBlankStr
    ranking_metadata: EvidenceRankingMetadata

    @model_validator(mode="after")
    def _enforce_honest_text_parent_anchor(self) -> "LocalEvidenceItem":
        if self.evidence_type == "TEXT_PARENT" and self.source_anchor is not None:
            raise ValueError(
                "TEXT_PARENT must keep source_anchor=None (fabricating anchors violates S13-AC-29)"
            )
        return self


SearchDomainDocsStatus = Literal["OK", "EMPTY", "DENIED", "DEGRADED"]
SearchDomainDocsReasonCode = Literal[
    "AUTHORIZED_LOCAL_EVIDENCE",
    "AUTHORIZED_EMPTY_RETRIEVAL",
    "INSUFFICIENT_LOCAL_EVIDENCE",
    "AMBIGUOUS_LOCAL_EVIDENCE",
    "UNAUTHENTICATED",
    "AUTHORIZATION_DENIED",
    "INVALID_SCOPE_OR_VERSION",
    "RUNTIME_BLOCKED_OR_NOT_READY",
    "INFRASTRUCTURE_OR_EPOCH_FAILURE",
]


class SearchDomainDocsResponse(FrozenContractModel):
    """Structured response envelope from AtlasRAG Stage 13 `search_domain_docs` (§5.2)."""

    status: SearchDomainDocsStatus
    reason_code: SearchDomainDocsReasonCode
    trace_id: NonBlankStr
    cache_status: Literal["HIT", "MISS", "BYPASSED"]
    web_invoked: Literal[False] = False
    boundary_notice: str | None = None
    evidence_items: Annotated[
        tuple[LocalEvidenceItem, ...], BeforeValidator(_ensure_ordered_sequence)
    ] = ()

    @model_validator(mode="after")
    def _validate_status_and_items_consistency(self) -> "SearchDomainDocsResponse":
        if len(self.evidence_items) > 5:
            raise ValueError("evidence_items exceeds maxItems=5")
        if self.status == "OK":
            if self.reason_code != "AUTHORIZED_LOCAL_EVIDENCE" or len(self.evidence_items) == 0:
                raise ValueError(
                    "status=OK requires reason_code=AUTHORIZED_LOCAL_EVIDENCE and >=1 evidence_items"
                )
        elif len(self.evidence_items) > 0:
            raise ValueError(f"status={self.status} must return empty evidence_items=()")
        return self


def has_phase1_doc_drift(metric: SemanticMetricSpec, evidence: LocalEvidenceItem) -> bool:
    """Phase 1 fast check for two-phase DB-Doc conflict detection.

    Returns True when either `revision_id` or `content_hash` diverges from the
    governing document snapshot pinned on `SemanticMetricSpec`.
    """
    return (
        metric.governing_doc_revision_id != evidence.revision_id
        or metric.governing_doc_content_hash != evidence.content_hash
    )
