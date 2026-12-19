"""Authenticated versioned control plane routes."""

from collections.abc import Callable
from typing import Annotated, TypeVar

from fastapi import APIRouter, Depends, Header, Query, Request, Response
from starlette.concurrency import run_in_threadpool

from services.assistant.metering import BillingSession
from services.assistant.service import AssistantOrchestrationService
from services.assistant.state import AssistantQueryRequest, AssistantQueryResponse
from services.control_plane.api.bounded import BoundedBodyRoute
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AssetQualitySnapshot,
    AuditTraceRecord,
    ClearanceLevel,
    DataAssetSpec,
    DomainSlug,
    DomainSpec,
    LineageSubgraph,
    Principal,
    RbacPolicySpec,
    SemanticMetricSpec,
)
from services.control_plane.services.governance_service import (
    GOVERNANCE_WRITE_ROLES,
    AuthorizationDeniedError,
    ControlPlaneGovernanceService,
    ScopeValidationError,
    WriteResult,
)
from services.control_plane.services.knowledge_sync_service import (
    KNOWLEDGE_INGEST_ROLES,
    MAX_BYTES,
    KnowledgeDocumentIngestRequest,
    KnowledgeIngestResult,
    KnowledgeSyncService,
)
from services.control_plane.services.lineage_service import LineageDirection, LineageImpactReport
from services.control_plane.services.shadow_swap_service import (
    SHADOW_SWAP_ROLES,
    ShadowSwapResult,
    ShadowSwapService,
)

T = TypeVar("T")
# JSON may escape a single ASCII text byte as six bytes. Allow envelope overhead.
_INGEST_WIRE_LIMIT = 6 * MAX_BYTES + 65536


def _write_response(response: Response, result: WriteResult[T]) -> WriteResult[T]:
    response.headers["X-Idempotent-Replay"] = "true" if result.idempotent_replay else "false"
    return result


def governance_router(
    require_principal: Callable[[str | None], Principal],
    get_service: Callable[[], ControlPlaneGovernanceService],
    get_swap_service: Callable[[], ShadowSwapService],
    get_knowledge_service: Callable[[], KnowledgeSyncService],
    get_assistant_service: Callable[[], AssistantOrchestrationService],
    *,
    recheck_session_on_publish: bool = False,
    billing: Callable[[str | None, Principal], BillingSession] | None = None,
) -> APIRouter:
    router = APIRouter(prefix="/api/v1")

    def scoped_principal(
        principal: Annotated[Principal, Depends(require_principal)],
        requested_domains: Annotated[list[str] | None, Query()] = None,
        requested_max_clearance: ClearanceLevel | None = None,
    ) -> Principal:
        try:
            domains = principal.resolve_effective_domains(requested_domains)
        except ValueError as exc:
            raise AuthorizationDeniedError from exc
        return principal.model_copy(
            update={
                "authorized_domains": domains,
                "clearance": principal.clearance.cap_at(requested_max_clearance),
            }
        )

    Caller = Annotated[Principal, Depends(scoped_principal)]

    def write_principal(principal: Caller) -> Principal:
        if GOVERNANCE_WRITE_ROLES.isdisjoint(principal.roles):
            raise AuthorizationDeniedError
        return principal

    Writer = Annotated[Principal, Depends(write_principal)]
    Service = Annotated[ControlPlaneGovernanceService, Depends(get_service)]
    Trace = Annotated[str | None, Header(alias="X-Trace-Id")]

    async def assistant_query(
        request: Request,
        principal: Annotated[Principal, Depends(require_principal)],
        payload: AssistantQueryRequest,
        requested_domains: Annotated[list[DomainSlug] | None, Query()] = None,
        requested_max_clearance: ClearanceLevel | None = None,
        trace: Trace = None,
    ) -> AssistantQueryResponse:
        try:
            scoped = scoped_principal(principal, requested_domains, requested_max_clearance)
        except AuthorizationDeniedError:
            await get_assistant_service().record_denied_scope(
                principal, trace, tuple(requested_domains or ())
            )
            raise
        assistant = get_assistant_service()
        if billing is None:
            result = await assistant.query(scoped, payload, trace)
        else:
            session = billing(request.headers.get("authorization"), principal)
            result = await assistant.query(scoped, payload, trace, billing=session)
        if recheck_session_on_publish:
            await run_in_threadpool(require_principal, request.headers.get("authorization"))
        # An HTTP 200 may represent a degraded answer. Publish bounded metadata only.
        panel = result.sql_panel
        if panel is None:
            sql_result = "missing" if payload.sql_override is not None else "none"
        elif not panel.rows:
            sql_result = "empty"
        else:
            sql_result = "cached" if panel.cache_hit else "rows"
        request.scope["atlas.query_status"] = result.status
        request.scope["atlas.query_sql"] = sql_result
        return result

    def ingest_writer(principal: Caller) -> Principal:
        if KNOWLEDGE_INGEST_ROLES.isdisjoint(principal.roles):
            raise AuthorizationDeniedError
        return principal

    class AssistantRoute(BoundedBodyRoute):
        def authorize_body(self, req: Request) -> None:
            require_principal(req.headers.get("authorization"))

    router.add_api_route(
        "/assistant/query", assistant_query, methods=["POST"], route_class_override=AssistantRoute
    )

    class IngestRoute(BoundedBodyRoute):
        wire_limit = _INGEST_WIRE_LIMIT
        overflow_reason = "INGEST_BODY_TOO_LARGE"

        def authorize_body(self, req: Request) -> None:
            ingest_writer(require_principal(req.headers.get("authorization")))

    def ingest(
        principal: Annotated[Principal, Depends(ingest_writer)],
        payload: KnowledgeDocumentIngestRequest,
        response: Response,
        service: Annotated[KnowledgeSyncService, Depends(get_knowledge_service)],
        trace: Trace = None,
    ) -> WriteResult[KnowledgeIngestResult]:
        return _write_response(response, service.ingest_document(principal, payload, trace))

    router.add_api_route(
        "/knowledge/ingest", ingest, methods=["POST"], route_class_override=IngestRoute
    )

    def swap_writer(principal: Caller) -> Principal:
        if SHADOW_SWAP_ROLES.isdisjoint(principal.roles):
            raise AuthorizationDeniedError
        return principal

    SwapWriter = Annotated[Principal, Depends(swap_writer)]
    SwapService = Annotated[ShadowSwapService, Depends(get_swap_service)]

    @router.get("/lineage/{asset_id}")
    def lineage(
        principal: Caller,
        service: Service,
        asset_id: str,
        direction: LineageDirection = LineageDirection.BOTH,
        max_depth: int = 3,
        trace: Trace = None,
    ) -> LineageSubgraph:
        return service.get_asset_lineage(
            principal, asset_id, trace_id=trace, direction=direction, max_depth=max_depth
        )

    @router.get("/lineage/{asset_id}/impact")
    def impact(
        principal: Caller, service: Service, asset_id: str, max_depth: int = 3, trace: Trace = None
    ) -> LineageImpactReport:
        return service.get_asset_lineage_impact(
            principal, asset_id, trace_id=trace, max_depth=max_depth
        )

    class SwapRoute(BoundedBodyRoute):
        overflow_reason = "GOVERNANCE_BODY_TOO_LARGE"

        def authorize_body(self, req: Request) -> None:
            swap_writer(require_principal(req.headers.get("authorization")))

    def swap(
        response: Response,
        principal: SwapWriter,
        service: SwapService,
        payload: dict[str, object],
        trace: Trace = None,
    ) -> WriteResult[ShadowSwapResult]:
        return _write_response(response, service.execute_swap(principal, payload, trace))

    router.add_api_route("/swaps/shadow", swap, methods=["POST"], route_class_override=SwapRoute)

    @router.get("/domains")
    def domains(principal: Caller, service: Service, active_only: bool = True) -> list[DomainSpec]:
        return service.list_domains(principal, active_only)

    @router.get("/domains/epochs")
    def epochs(principal: Caller, service: Service) -> dict[str, int]:
        return service.get_domain_epochs(principal)

    @router.get("/assets")
    def assets(
        principal: Caller, service: Service, active_only: bool = True
    ) -> list[DataAssetSpec]:
        return service.list_assets(principal, active_only=active_only)

    @router.get("/assets/search")
    def search(principal: Caller, service: Service, q: str, limit: int = 20) -> list[DataAssetSpec]:
        return service.search_catalog(principal, q, limit=limit)

    @router.get("/assets/{asset_id}")
    def get_asset(principal: Caller, service: Service, asset_id: str) -> DataAssetSpec:
        return service.get_asset(principal, asset_id)

    @router.get("/bindings")
    def bindings(
        principal: Caller, service: Service, asset_id: str | None = None
    ) -> list[AssetBindingSpec]:
        return service.list_bindings(principal, asset_id)

    @router.get("/metrics")
    def metrics(principal: Caller, service: Service) -> list[SemanticMetricSpec]:
        return service.list_metrics(principal)

    @router.get("/metrics/{domain_id}/{metric_code}")
    def metric(
        principal: Caller, service: Service, domain_id: str, metric_code: str
    ) -> SemanticMetricSpec:
        return service.get_metric_by_code(principal, domain_id, metric_code)

    @router.get("/policies")
    def policies(
        principal: Caller, service: Service, active_only: bool = True
    ) -> list[RbacPolicySpec]:
        return service.list_policies(principal, active_only=active_only)

    @router.get("/quality/{asset_id}")
    def snapshots(
        principal: Caller, service: Service, asset_id: str, limit: int = 20
    ) -> list[AssetQualitySnapshot]:
        return service.list_quality_snapshots(principal, asset_id, limit)

    @router.get("/quality/{asset_id}/latest")
    def latest(principal: Caller, service: Service, asset_id: str) -> AssetQualitySnapshot:
        return service.get_latest_quality_snapshot(principal, asset_id)

    @router.get("/audit")
    def audits(principal: Caller, service: Service, limit: int = 50) -> list[AuditTraceRecord]:
        return service.list_audit_traces(principal, limit)

    @router.get("/audit/{trace_id}")
    def get_audit(principal: Caller, service: Service, trace_id: str) -> AuditTraceRecord:
        return service.get_audit_trace(principal, trace_id)

    class GovernanceWriteRoute(BoundedBodyRoute):
        overflow_reason = "GOVERNANCE_BODY_TOO_LARGE"

        def authorize_body(self, req: Request) -> None:
            write_principal(require_principal(req.headers.get("authorization")))

    router.route_class = GovernanceWriteRoute

    @router.post("/quality")
    def append(
        response: Response,
        principal: Writer,
        service: Service,
        item: AssetQualitySnapshot,
        trace: Trace = None,
    ) -> WriteResult[AssetQualitySnapshot]:
        return _write_response(response, service.append_quality_snapshot(principal, item, trace))

    @router.put("/domains/{domain_id}")
    def put_domain(
        response: Response,
        principal: Writer,
        service: Service,
        domain_id: str,
        item: DomainSpec,
        trace: Trace = None,
    ) -> WriteResult[DomainSpec]:
        if domain_id != item.domain_id:
            raise ScopeValidationError
        return _write_response(response, service.upsert_domain(principal, item, trace))

    @router.put("/assets/{asset_id}")
    def put_asset(
        response: Response,
        principal: Writer,
        service: Service,
        asset_id: str,
        item: DataAssetSpec,
        trace: Trace = None,
    ) -> WriteResult[DataAssetSpec]:
        if asset_id != item.asset_id:
            raise ScopeValidationError
        return _write_response(response, service.upsert_asset(principal, item, trace))

    @router.put("/bindings/{binding_id}")
    def put_binding(
        response: Response,
        principal: Writer,
        service: Service,
        binding_id: str,
        item: AssetBindingSpec,
        trace: Trace = None,
    ) -> WriteResult[AssetBindingSpec]:
        if binding_id != item.binding_id:
            raise ScopeValidationError
        return _write_response(response, service.upsert_binding(principal, item, trace))

    @router.put("/metrics/{metric_id}")
    def put_metric(
        response: Response,
        principal: Writer,
        service: Service,
        metric_id: str,
        item: SemanticMetricSpec,
        trace: Trace = None,
    ) -> WriteResult[SemanticMetricSpec]:
        if metric_id != item.metric_id:
            raise ScopeValidationError
        return _write_response(response, service.upsert_metric(principal, item, trace))

    @router.put("/policies/{policy_id}")
    def put_policy(
        response: Response,
        principal: Writer,
        service: Service,
        policy_id: str,
        item: RbacPolicySpec,
        trace: Trace = None,
    ) -> WriteResult[RbacPolicySpec]:
        if policy_id != item.policy_id:
            raise ScopeValidationError
        return _write_response(response, service.upsert_policy(principal, item, trace))

    return router
