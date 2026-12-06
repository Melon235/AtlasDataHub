"""AtlasRAG Stage 13 local evidence client."""

from pydantic import ValidationError

from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    DocumentVersionConstraints,
    McpTargetAudience,
    McpTraceCorrelation,
    Principal,
    SearchDomainDocsFilters,
    SearchDomainDocsRequest,
    SearchDomainDocsResponse,
)
from services.mcp_clients.transport import (
    InternalToolClient,
    McpSecurityViolationError,
    effective_domains,
)


class AtlasRagMcpClient(InternalToolClient):
    audience = McpTargetAudience.RAG_MCP
    tools = frozenset({"search_domain_docs"})

    async def search_domain_docs(
        self,
        *,
        principal: Principal,
        trace_id: str,
        query: str,
        requested_domains: tuple[str, ...] | list[str] | None = None,
        requested_max_classification: ClearanceLevel | None = None,
        max_evidence: int = 5,
        document_version_constraints: DocumentVersionConstraints | None = None,
        filters: SearchDomainDocsFilters | None = None,
        bypass_cache: bool = False,
        timeout_seconds: float | None = None,
    ) -> SearchDomainDocsResponse:
        domains = effective_domains(principal, requested_domains)
        clearance = principal.clearance.cap_at(requested_max_classification)
        request = SearchDomainDocsRequest(
            query=query,
            requested_domains=domains if requested_domains is not None else None,
            requested_max_classification=clearance,
            max_evidence=max_evidence,
            document_version_constraints=document_version_constraints,
            filters=filters,
            bypass_cache=bypass_cache,
            trace_correlation=McpTraceCorrelation.from_trace_id(trace_id),
        )
        payload = await self._transport.call_tool(
            principal=principal,
            trace_id=trace_id,
            tool_name="search_domain_docs",
            arguments=request.model_dump(mode="json", exclude_none=True),
            allowed_tools=self.tools,
            timeout_seconds=timeout_seconds,
        )
        try:
            response = SearchDomainDocsResponse.model_validate(payload)
        except (ValidationError, RecursionError):
            raise McpSecurityViolationError() from None
        items = response.evidence_items
        if (
            payload.get("web_invoked") is not False
            or response.trace_id != trace_id
            or len(items) > request.max_evidence
            or len({item.citation_id for item in items}) != len(items)
        ):
            raise McpSecurityViolationError()
        pins = (
            document_version_constraints.model_dump(exclude_none=True)
            if document_version_constraints
            else {}
        )
        for item in items:
            if (
                item.domain_id not in domains
                or not clearance.allows(item.classification)
                or (any(getattr(item, name) != value for name, value in pins.items()))
            ):
                raise McpSecurityViolationError()
        return response
