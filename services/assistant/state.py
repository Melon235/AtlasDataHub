"""Serializable assistant contracts. Runtime ports live in graph closures."""

from typing import Annotated, Any, Literal, Protocol, Self, TypedDict

from pydantic import Field, model_validator

from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    ConflictSeverity,
    DomainSlug,
    FrozenContractModel,
    LineageSubgraph,
    LocalEvidenceItem,
    McpSessionId,
    McpTraceCorrelation,
    MetricConflictAlert,
    NonBlankStr,
    RetryClass,
    SemanticMetricSpec,
    SqlDecisionOutcome,
)

Status = Literal[
    "OK", "PARTIAL_OK", "EMPTY", "DENIED", "DEGRADED", "TERMINAL_BLOCK", "SECURITY_BLOCKED"
]
Identifier = Annotated[NonBlankStr, Field(max_length=128)]


class AssistantQueryRequest(FrozenContractModel):
    question: NonBlankStr = Field(max_length=4096)
    requested_domains: tuple[DomainSlug, ...] | None = Field(default=None, max_length=64)
    requested_max_clearance: ClearanceLevel | None = None
    sql_override: NonBlankStr | None = Field(default=None, max_length=16384)
    metric_domain_id: DomainSlug | None = None
    metric_code: Identifier | None = None
    include_lineage_asset_id: Identifier | None = None
    bypass_cache: bool = False
    max_evidence: int = Field(default=5, ge=1, le=5, strict=True)
    max_retry_attempts: int = Field(default=1, ge=0, le=1, strict=True)


class AssistantPlan(FrozenContractModel):
    llm_planner_used: bool = False
    rag_query: NonBlankStr
    governing_document_id: str | None = None
    domains: tuple[DomainSlug, ...]
    metric_domain_id: DomainSlug | None = None
    metric_code: str | None = None
    sql: str | None = None
    asset_id: str | None = None
    lineage_asset_id: str | None = None


class AssistantSqlPanel(FrozenContractModel):
    submitted_sql: str | None = None
    rewritten_sql: str | None = None
    compiled_sql: str | None = Field(default=None, exclude_if=lambda value: value is None)
    target_table: str | None = None
    decision_outcome: SqlDecisionOutcome | None = None
    retry_class: RetryClass = RetryClass.NONE
    reason_code: str
    columns: tuple[str, ...] = ()
    rows: tuple[tuple[Any, ...], ...] = ()
    row_count: int = Field(default=0, ge=0)
    truncated: bool = False
    cache_hit: bool = False
    applied_limit: int | None = None


class AssistantRagPanel(FrozenContractModel):
    rag_evidence: tuple[LocalEvidenceItem, ...] = ()


class AssistantExecutionOutput(AssistantRagPanel):
    status: Status
    sibling_cancelled: bool = False
    sql_panel: AssistantSqlPanel | None = None
    metric_definition: SemanticMetricSpec | None = None
    conflict_alerts: tuple[MetricConflictAlert, ...] = ()
    max_conflict_severity: ConflictSeverity = ConflictSeverity.NONE
    lineage_summary: LineageSubgraph | None = None
    boundary_notice: str | None = None

    @property
    def blocked(self) -> bool:
        return self.status in ("TERMINAL_BLOCK", "SECURITY_BLOCKED") or bool(
            self.sql_panel
            and (
                self.sql_panel.retry_class == RetryClass.TERMINAL_BLOCK
                or self.sql_panel.decision_outcome == SqlDecisionOutcome.TERMINAL_BLOCK
            )
        )

    def sealed(self) -> "AssistantExecutionOutput":
        status: Status = (
            "SECURITY_BLOCKED" if self.status == "SECURITY_BLOCKED" else "TERMINAL_BLOCK"
        )
        panel = (
            None
            if status == "SECURITY_BLOCKED"
            else AssistantSqlPanel(
                decision_outcome=SqlDecisionOutcome.TERMINAL_BLOCK,
                retry_class=RetryClass.TERMINAL_BLOCK,
                reason_code="TERMINAL_BLOCK",
            )
        )
        return AssistantExecutionOutput(
            status=status, sql_panel=panel, sibling_cancelled=self.sibling_cancelled
        )


class AssistantQueryResponse(AssistantExecutionOutput):
    trace_id: NonBlankStr
    mcp_session_id: McpSessionId
    web_invoked: Literal[False] = False
    answer_markdown: NonBlankStr
    synthesizer_mode: Literal["local", "intranet", "api"]
    synthesizer_model: str | None = None
    llm_planner_used: bool = False
    attempts: int = Field(ge=0, le=2)
    retry_budget: int = Field(ge=0, le=1)
    graph_trace: tuple[str, ...]

    @model_validator(mode="after")
    def _check(self) -> Self:
        if McpTraceCorrelation.from_trace_id(self.trace_id).mcp_session_id != self.mcp_session_id:
            raise ValueError("invalid assistant session")
        if (self.blocked or self.status == "DENIED") and (
            self.synthesizer_model is not None
            or self.llm_planner_used
            or self.synthesizer_mode != "local"
        ):
            raise ValueError("invalid restricted model metadata")
        if self.blocked and (
            self.status not in ("TERMINAL_BLOCK", "SECURITY_BLOCKED")
            or self.synthesizer_mode != "local"
            or self.retry_budget != 0
            or self.sql_panel != self.sealed().sql_panel
            or self.metric_definition
            or self.rag_evidence
            or self.conflict_alerts
            or self.lineage_summary
            or self.boundary_notice
            or self.max_conflict_severity != ConflictSeverity.NONE
        ):
            raise ValueError("invalid blocked publication")
        return self


class AssistantGraphState(TypedDict, total=False):
    trace_id: str
    principal: dict[str, Any]
    request: dict[str, Any]
    plan: dict[str, Any]
    execution: dict[str, Any]
    response: dict[str, Any]
    graph_trace: list[str]
    attempts: int
    retry_budget: int


class AssistantToolPort(Protocol):
    async def prepare(self, plan: AssistantPlan) -> AssistantPlan: ...
    async def execute(self, plan: AssistantPlan, attempt: int) -> AssistantExecutionOutput: ...
    async def schema(self, plan: AssistantPlan) -> tuple[str, tuple[str, ...]] | None: ...
    async def lineage(self, asset_id: str) -> LineageSubgraph: ...
