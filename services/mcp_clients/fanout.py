"""Concurrent local MCP calls with bounded branch lifetimes and typed outcomes."""

import asyncio
import math
from collections.abc import Awaitable, Callable
from threading import Lock
from time import monotonic
from typing import Literal, Self

from pydantic import Field, model_validator

from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    ConflictSeverity,
    DocumentVersionConstraints,
    DomainSlug,
    FrozenContractModel,
    LocalCitationId,
    McpSessionId,
    McpTraceCorrelation,
    MetricConflictAlert,
    NonBlankStr,
    Principal,
    RetryClass,
    SearchDomainDocsFilters,
    SearchDomainDocsResponse,
    SqlDecisionOutcome,
    StrictFloat,
)
from services.control_plane.services.conflict_detector import detect_metric_conflicts
from services.control_plane.services.errors import AuthorizationDeniedError
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import (
    DataMcpClient,
    DataMcpMetricDefinitionResponse,
    DataMcpSqlExecutionResponse,
)
from services.mcp_clients.transport import (
    McpAuthenticationError,
    McpProtocolError,
    McpSecurityViolationError,
    McpTimeoutError,
    McpTransportError,
    effective_domains,
)

_Response = DataMcpSqlExecutionResponse | DataMcpMetricDefinitionResponse | SearchDomainDocsResponse
_Overall = Literal[
    "OK", "PARTIAL_OK", "EMPTY", "DENIED", "DEGRADED", "TERMINAL_BLOCK", "SECURITY_BLOCKED"
]


class _CircuitOpen(Exception):
    pass


class BranchCircuitBreaker:
    """Generation tickets prevent stale concurrent completions from closing a new circuit."""

    def __init__(
        self,
        failure_threshold: int = 3,
        cooldown_seconds: float = 15.0,
        *,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        if (
            type(failure_threshold) is not int
            or failure_threshold < 1
            or not math.isfinite(cooldown_seconds)
            or cooldown_seconds <= 0
        ):
            raise ValueError("invalid circuit breaker configuration")
        self._threshold = failure_threshold
        self._cooldown = cooldown_seconds
        self._clock = clock
        self._lock = Lock()
        self._generation = 0
        self._failures = 0
        self._probe = False
        self._retry_at: float | None = None

    @property
    def state(self) -> Literal["CLOSED", "OPEN", "HALF_OPEN"]:
        with self._lock:
            if self._retry_at is None:
                return "CLOSED"
            return "HALF_OPEN" if self._clock() >= self._retry_at else "OPEN"

    def _acquire(self) -> int:
        with self._lock:
            if self._retry_at is not None:
                if self._clock() < self._retry_at or self._probe:
                    raise _CircuitOpen()
                self._probe = True
            return self._generation

    def _complete(self, generation: int, healthy: bool | None) -> None:
        with self._lock:
            if generation != self._generation:
                return
            self._probe = False
            if healthy is None:  # An interrupted half-open probe frees the single probe slot.
                return
            if healthy:
                self._failures = 0
                self._retry_at = None
                return
            self._failures += 1
            if self._failures >= self._threshold or self._retry_at is not None:
                self._retry_at = self._clock() + self._cooldown
                self._generation += 1

    async def call(
        self, operation: Callable[[], Awaitable[_Response]], timeout: float
    ) -> _Response:
        generation = self._acquire()
        healthy: bool | None = None
        try:
            async with asyncio.timeout(timeout):
                response = await operation()
            healthy = response.status != "DEGRADED"
            return response
        except TimeoutError:
            healthy = False
            raise McpTimeoutError() from None
        except (McpTimeoutError, McpTransportError, McpProtocolError):
            healthy = False
            raise
        except McpAuthenticationError:
            healthy = True  # The service answered, so connectivity is healthy.
            raise
        finally:
            self._complete(generation, healthy)


class DualMcpFanOutConfig(FrozenContractModel):
    data_timeout_seconds: StrictFloat = Field(default=5.0, gt=0, le=30)
    rag_timeout_seconds: StrictFloat = Field(default=5.0, gt=0, le=30)
    breaker_failure_threshold: int = Field(default=3, ge=1, strict=True)
    breaker_cooldown_seconds: StrictFloat = Field(default=15.0, gt=0)


class DualMcpFanOutRequest(FrozenContractModel):
    sql: NonBlankStr | None = None
    metric_domain_id: DomainSlug | None = None
    metric_code: NonBlankStr | None = None
    rag_query: NonBlankStr | None = None
    requested_domains: tuple[DomainSlug, ...] | None = Field(default=None, min_length=1)
    requested_max_classification: ClearanceLevel | None = None
    max_evidence: int = Field(default=5, ge=1, le=5)
    document_version_constraints: DocumentVersionConstraints | None = None
    filters: SearchDomainDocsFilters | None = None
    bypass_cache: bool = False

    @model_validator(mode="after")
    def _branches(self) -> Self:
        if (self.metric_domain_id is None) != (self.metric_code is None):
            raise ValueError("metric domain and code must be supplied together")
        if not (self.sql or self.metric_code or self.rag_query):
            raise ValueError("at least one branch is required")
        return self


def _terminal(response: DataMcpSqlExecutionResponse | None) -> bool:
    return bool(
        response
        and response.decision
        and (
            response.decision.outcome == SqlDecisionOutcome.TERMINAL_BLOCK
            or response.decision.retry_class == RetryClass.TERMINAL_BLOCK
        )
    )


class DualMcpFanOutResult(FrozenContractModel):
    trace_id: NonBlankStr
    mcp_session_id: McpSessionId
    overall_status: _Overall
    retry_budget: int = Field(ge=0)
    sibling_cancelled: bool = False
    web_invoked: Literal[False] = False
    sql_response: DataMcpSqlExecutionResponse | None = None
    metric_response: DataMcpMetricDefinitionResponse | None = None
    rag_response: SearchDomainDocsResponse | None = None
    data_error_reason: str | None = None
    rag_error_reason: str | None = None
    conflict_alerts: tuple[MetricConflictAlert, ...] = ()
    max_conflict_severity: ConflictSeverity = ConflictSeverity.NONE
    local_citation_ids: tuple[LocalCitationId, ...] = ()
    rag_revision_ids: tuple[NonBlankStr, ...] = ()
    boundary_notice: str | None = None

    @model_validator(mode="after")
    def _seal(self) -> Self:
        if self.mcp_session_id != McpTraceCorrelation.from_trace_id(self.trace_id).mcp_session_id:
            raise ValueError("inconsistent MCP session")
        if _terminal(self.sql_response) != (self.overall_status == "TERMINAL_BLOCK"):
            raise ValueError("inconsistent terminal decision")
        if self.overall_status in {"TERMINAL_BLOCK", "SECURITY_BLOCKED"} and (
            self.retry_budget
            or self.metric_response
            or self.rag_response
            or self.conflict_alerts
            or self.local_citation_ids
            or self.rag_revision_ids
            or self.max_conflict_severity != ConflictSeverity.NONE
            or self.boundary_notice
            or (
                self.sql_response
                and (
                    self.overall_status == "SECURITY_BLOCKED"
                    or self.sql_response.result is not None
                )
            )
        ):
            raise ValueError("blocked outcome may not publish business data or retry")
        return self


async def _settle(tasks: set[asyncio.Task[_Response]]) -> None:
    for task in tasks:
        if not task.done():
            task.cancel()
    joined = asyncio.gather(*tasks, return_exceptions=True)
    cancelled = False
    while not joined.done():
        try:
            await asyncio.shield(joined)
        except asyncio.CancelledError:
            cancelled = True
    if cancelled:
        raise asyncio.CancelledError()


class DualMcpFanOutCoordinator:
    def __init__(
        self,
        data_client: DataMcpClient,
        rag_client: AtlasRagMcpClient,
        config: DualMcpFanOutConfig | None = None,
        *,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        self._data = data_client
        self._rag = rag_client
        self.config = config or DualMcpFanOutConfig()
        self.data_breaker = BranchCircuitBreaker(
            self.config.breaker_failure_threshold, self.config.breaker_cooldown_seconds, clock=clock
        )
        self.rag_breaker = BranchCircuitBreaker(
            self.config.breaker_failure_threshold, self.config.breaker_cooldown_seconds, clock=clock
        )

    async def execute(
        self,
        principal: Principal,
        trace_id: str,
        request: DualMcpFanOutRequest,
        *,
        sql_trace_id: str | None = None,
    ) -> DualMcpFanOutResult:
        correlation = McpTraceCorrelation.from_trace_id(trace_id)
        domains = effective_domains(principal, request.requested_domains)
        if request.metric_domain_id and request.metric_domain_id not in domains:
            raise AuthorizationDeniedError()
        scoped = principal.model_copy(
            update={
                "authorized_domains": domains,
                "clearance": principal.clearance.cap_at(request.requested_max_classification),
            }
        )
        tasks: dict[asyncio.Task[_Response], str] = {}
        sql: DataMcpSqlExecutionResponse | None = None
        metric: DataMcpMetricDefinitionResponse | None = None
        rag: SearchDomainDocsResponse | None = None
        errors: dict[str, str] = {}
        statuses: list[str] = []
        dt, rt = self.config.data_timeout_seconds, self.config.rag_timeout_seconds

        def launch(
            name: str,
            breaker: BranchCircuitBreaker,
            timeout: float,
            fn: Callable[[], Awaitable[_Response]],
        ) -> None:
            tasks[asyncio.create_task(breaker.call(fn, timeout), name=f"mcp:{name}:{trace_id}")] = (
                name
            )

        try:
            if request.sql is not None:
                query = request.sql
                launch(
                    "sql",
                    self.data_breaker,
                    dt,
                    lambda: self._data.execute_governed_sql(
                        scoped,
                        sql_trace_id or trace_id,
                        sql=query,
                        requested_domains=domains,
                        bypass_cache=request.bypass_cache,
                        timeout_seconds=dt,
                    ),
                )
            if request.metric_domain_id is not None and request.metric_code is not None:
                domain, code = request.metric_domain_id, request.metric_code
                launch(
                    "metric",
                    self.data_breaker,
                    dt,
                    lambda: self._data.get_metric_definition(
                        scoped, trace_id, domain_id=domain, metric_code=code
                    ),
                )
            if request.rag_query is not None:
                question = request.rag_query
                launch(
                    "rag",
                    self.rag_breaker,
                    rt,
                    lambda: self._rag.search_domain_docs(
                        principal=scoped,
                        trace_id=trace_id,
                        query=question,
                        requested_domains=domains,
                        requested_max_classification=request.requested_max_classification,
                        max_evidence=request.max_evidence,
                        document_version_constraints=request.document_version_constraints,
                        filters=request.filters,
                        bypass_cache=request.bypass_cache,
                        timeout_seconds=rt,
                    ),
                )
            pending = set(tasks)
            while pending:
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                security = False
                for task in done:
                    name = tasks[task]
                    try:
                        response = task.result()
                    except McpSecurityViolationError as exc:
                        errors[name] = exc.reason_code
                        security = True
                        continue
                    except McpAuthenticationError as denied:
                        errors[name] = denied.reason_code
                        statuses.append("DENIED")
                        continue
                    except (
                        McpTimeoutError,
                        McpProtocolError,
                        McpTransportError,
                        _CircuitOpen,
                    ) as failure:
                        errors[name] = (
                            "CIRCUIT_OPEN"
                            if isinstance(failure, _CircuitOpen)
                            else failure.reason_code
                        )
                        statuses.append("DEGRADED")
                        continue
                    statuses.append(response.status)
                    if response.status in {"DENIED", "ERROR", "DEGRADED"}:
                        errors[name] = response.reason_code
                    if isinstance(response, DataMcpSqlExecutionResponse):
                        sql = response
                    elif isinstance(response, DataMcpMetricDefinitionResponse):
                        metric = response
                    else:
                        rag = response
                if security or _terminal(sql):
                    return DualMcpFanOutResult(
                        trace_id=trace_id,
                        mcp_session_id=correlation.mcp_session_id,
                        overall_status="SECURITY_BLOCKED" if security else "TERMINAL_BLOCK",
                        retry_budget=0,
                        sibling_cancelled=any(not t.done() for t in pending),
                        sql_response=None if security else sql,
                        data_error_reason="MCP_SECURITY_VIOLATION"
                        if any(
                            errors.get(branch) == "MCP_SECURITY_VIOLATION"
                            for branch in ("sql", "metric")
                        )
                        else None,
                        rag_error_reason="MCP_SECURITY_VIOLATION"
                        if errors.get("rag") == "MCP_SECURITY_VIOLATION"
                        else None,
                    )
        finally:
            await _settle(set(tasks))

        overall: _Overall
        if "OK" in statuses:
            overall = "PARTIAL_OK" if errors else "OK"
        elif "DEGRADED" in statuses or "ERROR" in statuses:
            overall = "DEGRADED"
        elif "DENIED" in statuses:
            overall = "DENIED"
        else:
            overall = "EMPTY"
        items = rag.evidence_items if rag is not None and rag.status == "OK" else ()
        alerts = (
            detect_metric_conflicts(metric.metric, items, trace_id=trace_id)
            if metric and metric.metric
            else ()
        )
        return DualMcpFanOutResult(
            trace_id=trace_id,
            mcp_session_id=correlation.mcp_session_id,
            overall_status=overall,
            retry_budget=int(
                bool(
                    sql
                    and sql.decision
                    and sql.decision.outcome == SqlDecisionOutcome.REPAIRABLE_REJECT
                )
            ),
            sql_response=sql,
            metric_response=metric,
            rag_response=rag,
            conflict_alerts=alerts,
            max_conflict_severity=alerts[0].conflict_severity if alerts else ConflictSeverity.NONE,
            local_citation_ids=tuple(item.citation_id for item in items),
            rag_revision_ids=tuple(dict.fromkeys(item.revision_id for item in items)),
            data_error_reason=errors.get("sql") or errors.get("metric"),
            rag_error_reason=errors.get("rag"),
            boundary_notice="Local document evidence unavailable for this request."
            if "rag" in errors
            else None,
        )
