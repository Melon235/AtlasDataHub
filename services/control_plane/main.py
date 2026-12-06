"""AtlasDataHub Control Plane FastAPI skeleton (`/healthz`, `/api/auth/demo-token`, internal JWT)."""

import os
from collections.abc import Callable, Iterator
from contextlib import ExitStack
from functools import cache
from typing import Annotated, Literal

import psycopg
from fastapi import Depends, FastAPI, Request
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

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
from services.control_plane.repositories.errors import (
    EntityConflictError,
    EntityNotFoundError,
    MissingDomainEpochError,
    PersistenceError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.repositories.uow import PostgresControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import FrozenContractModel, Principal
from services.control_plane.services.governance_service import (
    AuthorizationDeniedError,
    ControlPlaneGovernanceService,
    PersistenceNotConfiguredError,
    ScopeValidationError,
)


class HealthzResponse(FrozenContractModel):
    """Control Plane readiness & ADR-003 boundary status."""

    status: Literal["ok"] = "ok"
    service: Literal["atlas-control-plane"] = "atlas-control-plane"
    version: str = "0.1.0"
    adr003_local_only: Literal[True] = True


def create_control_plane_app(
    auth_config: JwtAuthConfig | None = None,
    uow_factory: Callable[[], ControlPlaneUnitOfWork] | None = None,
) -> FastAPI:
    """Create the Control Plane FastAPI application with Fail-Closed JWT auth."""
    application = FastAPI(
        title="AtlasDataHub Control Plane",
        version="0.1.0",
        docs_url=None,
        redoc_url=None,
    )

    def _resolve_auth_service() -> JwtAuthService:
        effective_config = auth_config if auth_config is not None else JwtAuthConfig.from_env()
        return JwtAuthService(effective_config)

    require_principal = build_require_principal_dependency(_resolve_auth_service)

    @application.exception_handler(JwtAuthError)
    async def _handle_jwt_auth_error(_request: Request, exc: JwtAuthError) -> JSONResponse:
        headers = {"WWW-Authenticate": "Bearer"} if exc.status_code == 401 else None
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "status": "DENIED",
                "reason_code": exc.reason_code.value,
                "detail": exc.detail,
            },
            headers=headers,
        )

    @application.get("/healthz", response_model=HealthzResponse)
    async def healthz() -> HealthzResponse:
        return HealthzResponse()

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

    @application.post("/api/auth/internal-mcp-token", response_model=InternalMcpTokenBundle)
    async def issue_internal_mcp_token(
        request_body: InternalMcpTokenRequest,
        principal: Annotated[Principal, Depends(require_principal)],
    ) -> InternalMcpTokenBundle:
        service = _resolve_auth_service()
        return service.mint_internal_mcp_token(
            principal=principal,
            target_audience=request_body.target_audience,
            trace_id=request_body.trace_id,
            ttl_seconds=request_body.ttl_seconds,
        )

    def governance_service() -> Iterator[ControlPlaneGovernanceService]:
        with ExitStack() as resources:

            @cache
            def connection() -> psycopg.Connection[tuple[object, ...]]:
                dsn = os.environ.get("CONTROL_PLANE_POSTGRES_DSN")
                if not dsn or not dsn.strip():
                    raise PersistenceNotConfiguredError
                try:
                    conn = psycopg.connect(dsn, autocommit=False)
                except psycopg.Error as exc:
                    raise PersistenceError from exc
                resources.callback(conn.close)
                return conn

            def connect() -> ControlPlaneUnitOfWork:
                return PostgresControlPlaneUnitOfWork(connection())

            yield ControlPlaneGovernanceService(connect if uow_factory is None else uow_factory)

    application.include_router(governance_router(require_principal, governance_service))
    error_codes = {
        AuthorizationDeniedError: (403, "AUTHORIZATION_DENIED"),
        ScopeValidationError: (400, "INVALID_SCOPE"),
        EntityNotFoundError: (404, "ENTITY_NOT_FOUND"),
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

    @application.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, exc: RequestValidationError) -> JSONResponse:
        if request.url.path.startswith("/api/v1/"):
            return JSONResponse(
                status_code=422, content={"status": "DENIED", "reason_code": "INVALID_REQUEST"}
            )
        return await request_validation_exception_handler(request, exc)

    return application


app = create_control_plane_app()
