"""AtlasDataHub Control Plane FastAPI skeleton (`/healthz`, `/api/auth/demo-token`, internal JWT)."""

import os
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractContextManager, asynccontextmanager
from pathlib import Path
from typing import Annotated, Literal

import psycopg
from fastapi import Depends, FastAPI, Request, Response
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from services.assistant.llm_adapter import (
    OpenAiCompatibleLlmConfig,
    OpenAiCompatibleQueryPlanner,
    OpenAiCompatibleSynthesizer,
    load_llm_config_from_env,
)
from services.assistant.metering import BillingSession
from services.assistant.service import AssistantOrchestrationService, AssistantUnconfiguredError
from services.control_plane import observability
from services.control_plane.api.admission import Admission, limits
from services.control_plane.api.business import access_router
from services.control_plane.api.deliveries import delivery_router
from services.control_plane.api.exports import export_router
from services.control_plane.api.finance import finance_router
from services.control_plane.api.jobs import jobs_router
from services.control_plane.api.quota import quota_router
from services.control_plane.api.reports import report_router
from services.control_plane.api.subscriptions import subscription_router
from services.control_plane.api.v1 import governance_router
from services.control_plane.auth.jwt_auth import (
    DemoTokenRequest,
    InternalMcpTokenBundle,
    InternalMcpTokenRequest,
    JwtAuthConfig,
    JwtAuthError,
    JwtAuthService,
    TokenResponse,
    build_require_principal_dependency,
)
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.database import ControlPool, control_uow
from services.control_plane.repositories.errors import (
    EntityConflictError,
    EntityNotFoundError,
    IdempotencyConflictError,
    MissingDomainEpochError,
    PersistenceError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import (
    FrozenContractModel,
    McpTargetAudience,
    Principal,
)
from services.control_plane.services.capacity import CapacityExceeded
from services.control_plane.services.export_download import ExportGone
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.exports import ExportCapacityExceeded
from services.control_plane.services.finance import FinanceService
from services.control_plane.services.governance_service import (
    AuthorizationDeniedError,
    ControlPlaneGovernanceService,
    PersistenceNotConfiguredError,
    ScopeValidationError,
)
from services.control_plane.services.knowledge_sync_service import (
    AtlasRagSyncRunner,
    KnowledgeDirectoryWriter,
    KnowledgeSyncError,
    KnowledgeSyncService,
)
from services.control_plane.services.lineage_service import LineageCycleError, LineageGraphService
from services.control_plane.services.quota import QuotaDenied, QuotaService
from services.control_plane.services.report_rules import RuleService
from services.control_plane.services.reports import ReportService
from services.control_plane.services.shadow_swap_service import (
    QualityGateFailedError,
    ShadowSwapError,
    ShadowSwapService,
    WarehouseShadowSwapper,
)
from services.knowledge_sync.bridge import LocalSharedKnowledgeWriter, SubprocessAtlasRagSyncRunner
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.fanout import DualMcpFanOutCoordinator
from services.mcp_clients.transport import McpEndpointConfig
from services.warehouse.shadow_swap import PostgresWarehouseShadowSwapper, WarehouseWriterConnection
from services.workbench.accounts import AccountDirectory
from services.workbench.contracts import WorkbenchConfig, WorkbenchStagingController


class HealthzResponse(FrozenContractModel):
    """Control Plane readiness & ADR-003 boundary status."""

    status: Literal["ok"] = "ok"
    service: Literal["atlas-control-plane"] = "atlas-control-plane"
    version: str = "0.1.0"
    adr003_local_only: Literal[True] = True


def create_control_plane_app(
    auth_config: JwtAuthConfig | None = None,
    uow_factory: Callable[[], AbstractContextManager[ControlPlaneUnitOfWork]] | None = None,
    *,
    workbench_enabled: bool = False,
    shared_sessions: bool = False,
    workbench_accounts: AccountDirectory | None = None,
    workbench_config: WorkbenchConfig | None = None,
    workbench_stager: WorkbenchStagingController | None = None,
    assistant_service: AssistantOrchestrationService | None = None,
    report_service: ReportService | None = None,
    llm_config: OpenAiCompatibleLlmConfig | None = None,
    rag_auth_config: JwtAuthConfig | None = None,
    shadow_swapper: WarehouseShadowSwapper | None = None,
    knowledge_writer: KnowledgeDirectoryWriter | None = None,
    atlasrag_sync_runner: AtlasRagSyncRunner | None = None,
    lineage_redaction_secret: bytes | None = None,
) -> FastAPI:
    """Create the Control Plane FastAPI application with Fail-Closed JWT auth."""
    clients: tuple[DataMcpClient, AtlasRagMcpClient] | None = None
    runtime = assistant_service
    pool = (
        ControlPool(os.environ["CONTROL_PLANE_POSTGRES_DSN"])
        if shared_sessions and uow_factory is None and os.environ.get("CONTROL_PLANE_POSTGRES_DSN")
        else None
    )
    model_config = llm_config or load_llm_config_from_env()

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        nonlocal runtime, clients
        if pool:
            pool.open()
        try:
            yield
        finally:
            if monitor:
                monitor.provider.shutdown()
            if pool:
                pool.close()
            for client in clients or ():
                await client.aclose()
            clients = None
            runtime = assistant_service

    application = FastAPI(
        lifespan=lifespan,
        title="AtlasDataHub Control Plane",
        version="0.1.0",
        docs_url=None,
        redoc_url=None,
    )

    def _resolve_auth_service() -> JwtAuthService:
        if workbench_enabled and (
            auth_config is None or auth_config.signing_secret == os.environ.get("ATLAS_JWT_SECRET")
        ):
            raise PersistenceNotConfiguredError
        effective_config = auth_config if auth_config is not None else JwtAuthConfig.from_env()
        effective_config.require_separate_key(lineage_redaction_secret)
        if rag_auth_config is not None:
            effective_config.require_separate_key(rag_auth_config.signing_secret.encode())
        return JwtAuthService(effective_config)

    local = (workbench_config or WorkbenchConfig()) if workbench_enabled else None
    if local and local.rag_mcp_url:
        if auth_config is None or rag_auth_config is None:
            raise PersistenceNotConfiguredError
        auth_config.require_separate_key(rag_auth_config.signing_secret.encode())

    def unconfigured() -> AbstractContextManager[ControlPlaneUnitOfWork]:
        raise PersistenceNotConfiguredError

    if shared_sessions and local:
        raise ValueError("Shared API and process-local workbench require separate hosts")
    factory = uow_factory or (pool.uow if pool else unconfigured if local else control_uow)
    if shared_sessions:
        application.add_middleware(Admission, bounds=limits())
    monitor = (
        observability.install(
            application,
            factory,
            secrets=(
                auth_config.signing_secret if auth_config else "",
                rag_auth_config.signing_secret if rag_auth_config else "",
                *(
                    os.environ.get(name, "")
                    for name in (
                        "ATLAS_JWT_SECRET",
                        "ATLAS_EXPORT_KEY_HEX",
                        "ATLAS_SQL_CACHE_KEY",
                        "ATLAS_LLM_API_KEY",
                        "WAREHOUSE_MASKING_KEY",
                    )
                ),
            ),
        )
        if shared_sessions
        else None
    )
    accounts = (workbench_accounts or AccountDirectory()) if local else None
    require_principal = build_require_principal_dependency(
        _resolve_auth_service, accounts.is_revoked if accounts else None
    )

    def billing(authorization: str | None, caller: Principal) -> BillingSession:
        return BillingSession(
            quota, lambda tx: sessions.verify_for_dispatch(tx, authorization, caller)
        )

    if shared_sessions:
        quota = QuotaService(factory)
        sessions = SharedSessions(factory, _resolve_auth_service)
        application.include_router(sessions.router())
        require_principal = sessions.require
        application.include_router(access_router(require_principal, factory))
        application.include_router(delivery_router(require_principal, factory))
        application.include_router(jobs_router(require_principal, factory))
        application.include_router(subscription_router(require_principal, factory))
        application.include_router(
            export_router(sessions, factory, lambda: ExportCipher.from_env(auth_config))
        )
        application.include_router(quota_router(require_principal, quota))

    metadata_headers = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"}

    @application.exception_handler(JwtAuthError)
    async def _handle_jwt_auth_error(_request: Request, exc: JwtAuthError) -> JSONResponse:
        headers = {"WWW-Authenticate": "Bearer"} if exc.status_code == 401 else None
        if _request.url.path == "/api/v1/assistant/runtime":
            headers = (headers or {}) | metadata_headers
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "status": "DENIED",
                "reason_code": exc.reason_code.value,
                "detail": exc.detail,
            },
            headers=headers,
        )

    runtime_metadata: dict[str, object] = {
        "rag_mode": "shared_runtime"
        if (local.rag_mcp_url if local else os.environ.get("ATLASRAG_MCP_URL"))
        else "local_directory",
        "llm_enabled": model_config.enabled,
        "llm_model": model_config.model if model_config.enabled else None,
        "llm_planner_enabled": model_config.enabled and model_config.planner_enabled,
    }

    @application.get("/api/v1/assistant/runtime")
    def assistant_runtime(
        response: Response,
        principal: Annotated[Principal, Depends(require_principal)],
    ) -> dict[str, object]:
        response.headers.update(metadata_headers)
        return runtime_metadata

    @application.get("/healthz", response_model=HealthzResponse)
    async def healthz() -> HealthzResponse:
        return HealthzResponse()

    if not local and not shared_sessions:

        @application.post("/api/auth/demo-token", response_model=TokenResponse)
        async def issue_demo_token(
            payload: DemoTokenRequest | None = None,
        ) -> TokenResponse:
            service = _resolve_auth_service()
            effective_payload = payload if payload is not None else DemoTokenRequest()
            return service.issue_demo_token(effective_payload)

    @application.get("/api/auth/me", response_model=Principal)
    async def get_authenticated_principal(
        principal: Annotated[Principal, Depends(require_principal)],
    ) -> Principal:
        return principal

    if local or shared_sessions:

        @application.post("/api/auth/internal-mcp-token")
        def internal_token_unavailable(
            principal: Annotated[Principal, Depends(require_principal)],
        ) -> None:
            # Only the server-owned fanout is a downstream credential recipient.
            raise AuthorizationDeniedError
    else:

        @application.post("/api/auth/internal-mcp-token", response_model=InternalMcpTokenBundle)
        async def issue_internal_mcp_token(
            request_body: InternalMcpTokenRequest,
            principal: Annotated[Principal, Depends(require_principal)],
        ) -> InternalMcpTokenBundle:
            service = (
                JwtAuthService(rag_auth_config)
                if rag_auth_config is not None
                and request_body.target_audience == McpTargetAudience.RAG_MCP
                else _resolve_auth_service()
            )
            return service.mint_internal_mcp_token(
                principal=principal,
                target_audience=request_body.target_audience,
                trace_id=request_body.trace_id,
                ttl_seconds=request_body.ttl_seconds,
            )

    if local and accounts:
        from services.workbench.router import workbench_router

        application.include_router(
            workbench_router(
                local,
                workbench_stager,
                _resolve_auth_service,
                require_principal,
                accounts,
                factory,
                runtime_metadata,
            )
        )

    service = ControlPlaneGovernanceService(
        factory, lineage_service=LineageGraphService(redaction_secret=lineage_redaction_secret)
    )

    def swap_service() -> ShadowSwapService:
        if shadow_swapper is not None:
            return ShadowSwapService(factory, shadow_swapper)
        if local:
            raise PersistenceNotConfiguredError
        dsn = os.environ.get("WAREHOUSE_WRITER_POSTGRES_DSN", "").strip()
        if not dsn:
            raise PersistenceNotConfiguredError

        def writer_connection() -> WarehouseWriterConnection:
            return psycopg.connect(dsn, autocommit=False, connect_timeout=5)

        return ShadowSwapService(factory, PostgresWarehouseShadowSwapper(writer_connection))

    def knowledge_service() -> KnowledgeSyncService:
        writer, runner = knowledge_writer, atlasrag_sync_runner
        if writer is None or runner is None:
            if local:
                raise PersistenceNotConfiguredError
            root = os.environ.get("SHARED_KNOWLEDGE_ROOT", "").strip()
            if not root:
                raise PersistenceNotConfiguredError
            if writer is None:
                writer = LocalSharedKnowledgeWriter(Path(root))
            if runner is None:
                runner = SubprocessAtlasRagSyncRunner(
                    Path(root), os.environ.get("ATLASRAG_SYNC_EXECUTABLE", "atlasrag")
                )
        return KnowledgeSyncService(factory, writer, runner)

    def get_clients() -> tuple[DataMcpClient, AtlasRagMcpClient]:
        nonlocal clients
        if clients is None:
            try:
                data_config = McpEndpointConfig(
                    endpoint_url=f"http://127.0.0.1:{local.data_port}/mcp"
                    if local
                    else os.environ.get("DATA_MCP_URL", ""),
                    target_audience=McpTargetAudience.DATA_MCP,
                )
                rag_config = McpEndpointConfig(
                    endpoint_url=(local.rag_mcp_url or f"http://127.0.0.1:{local.rag_port}/mcp")
                    if local
                    else os.environ.get("ATLASRAG_MCP_URL", ""),
                    target_audience=McpTargetAudience.RAG_MCP,
                )
            except ValueError:
                raise AssistantUnconfiguredError from None
            auth = _resolve_auth_service()
            data = DataMcpClient(data_config, auth, show_local_query_plan=local is not None)
            rag = AtlasRagMcpClient(
                rag_config, JwtAuthService(rag_auth_config) if rag_auth_config else auth
            )
            clients = (data, rag)
        return clients

    if shared_sessions:
        reports = report_service or ReportService(factory, get_clients)
        application.include_router(report_router(require_principal, reports))
        application.include_router(
            finance_router(
                require_principal,
                FinanceService(factory, lambda: ExportCipher.from_env(auth_config)),
                RuleService(factory, reports.clients),
            )
        )

    def get_assistant() -> AssistantOrchestrationService:
        nonlocal runtime
        if runtime is None:
            data, rag = get_clients()
            runtime = AssistantOrchestrationService(
                DualMcpFanOutCoordinator(data, rag),
                data,
                factory,
                OpenAiCompatibleSynthesizer(model_config) if model_config.enabled else None,
                OpenAiCompatibleQueryPlanner(model_config)
                if model_config.enabled and model_config.planner_enabled
                else None,
            )
        return runtime

    application.include_router(
        governance_router(
            require_principal,
            lambda: service,
            swap_service,
            knowledge_service,
            get_assistant,
            recheck_session_on_publish=local is not None or shared_sessions,
            billing=billing if shared_sessions else None,
        )
    )

    @application.exception_handler(KnowledgeSyncError)
    async def knowledge_error(_request: Request, exc: KnowledgeSyncError) -> JSONResponse:
        status = {"INVALID_KNOWLEDGE_PATH": 422, "ATLASRAG_SYNC_TIMEOUT": 504}.get(
            exc.reason_code, 503
        )
        return JSONResponse(
            status_code=status, content={"status": "DENIED", "reason_code": exc.reason_code}
        )

    @application.exception_handler(QuotaDenied)
    async def quota_error(_request: Request, exc: QuotaDenied) -> JSONResponse:
        status = 503 if exc.code in {"UNCONFIGURED", "DISABLED", "POLICY_CHANGED"} else 429
        headers = {"Cache-Control": "no-store"}
        if exc.code in {"QUEUE_FULL", "QUEUE_TIMEOUT", "BUSY"}:
            headers["Retry-After"] = "1"
        return JSONResponse(
            status_code=status,
            headers=headers,
            content={"status": "DENIED", "reason_code": "AI_" + exc.code},
        )

    @application.exception_handler(CapacityExceeded)
    async def overloaded(_request: Request, exc: CapacityExceeded) -> JSONResponse:
        return JSONResponse(
            status_code=429,
            headers={"Retry-After": "1"},
            content={"status": "DENIED", "reason_code": "REPORT_QUEUE_FULL"},
        )

    error_codes = {
        ExportCapacityExceeded: (429, "EXPORT_CAPACITY_EXCEEDED"),
        ExportGone: (410, "EXPORT_GONE"),
        AssistantUnconfiguredError: (503, "ASSISTANT_UNCONFIGURED"),
        AuthorizationDeniedError: (403, "AUTHORIZATION_DENIED"),
        ScopeValidationError: (400, "INVALID_SCOPE"),
        EntityNotFoundError: (404, "ENTITY_NOT_FOUND"),
        LineageCycleError: (409, "LINEAGE_CYCLE_DETECTED"),
        IdempotencyConflictError: (409, "IDEMPOTENCY_CONFLICT"),
        EntityConflictError: (409, "ENTITY_CONFLICT"),
        MissingDomainEpochError: (503, "INFRASTRUCTURE_OR_EPOCH_FAILURE"),
        PersistenceNotConfiguredError: (503, "PERSISTENCE_UNCONFIGURED"),
        PersistenceError: (503, "PERSISTENCE_FAILURE"),
    }

    async def governance_error(_request: Request, exc: Exception) -> JSONResponse:
        status, code = next(value for cls, value in error_codes.items() if isinstance(exc, cls))
        return JSONResponse(status_code=status, content={"status": "DENIED", "reason_code": code})

    for cls in error_codes:
        application.add_exception_handler(cls, governance_error)

    @application.exception_handler(QualityGateFailedError)
    async def quality_error(_request: Request, exc: QualityGateFailedError) -> JSONResponse:
        return JSONResponse(
            status_code=422, content={"status": "DENIED", "reason_code": exc.reason_code}
        )

    @application.exception_handler(ShadowSwapError)
    async def swap_error(_request: Request, exc: ShadowSwapError) -> JSONResponse:
        status = 409 if exc.reason_code in ("STAGING_TABLE_MISSING", "SWAP_LOCK_TIMEOUT") else 503
        return JSONResponse(
            status_code=status, content={"status": "DENIED", "reason_code": exc.reason_code}
        )

    @application.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, exc: RequestValidationError) -> JSONResponse:
        if request.url.path.startswith(
            ("/api/v1/", "/api/workbench/", "/api/auth/login", "/api/auth/logout")
        ):
            return JSONResponse(
                status_code=422, content={"status": "DENIED", "reason_code": "INVALID_REQUEST"}
            )
        return await request_validation_exception_handler(request, exc)

    return application


_mode = os.getenv("ATLAS_SHARED_SESSIONS", "0")
if _mode not in {"0", "1"}:
    raise ValueError("ATLAS_SHARED_SESSIONS must be 0 or 1")
app = create_control_plane_app(shared_sessions=_mode == "1")
