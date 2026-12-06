"""AtlasDataHub `data_mcp` FastMCP Streamable HTTP server with internal JWT middleware.

Strictly enforces zero-trust service-to-service authentication (`aud="atlas-data-mcp"`,
`token_use="internal_mcp"`) before any MCP protocol payload reaches tool execution.
"""

import json
from collections.abc import Callable
from contextvars import ContextVar
from typing import Any

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from starlette.types import ASGIApp, Receive, Scope, Send

from services.control_plane.auth.jwt_auth import (
    AuthErrorReason,
    JwtAuthConfig,
    JwtAuthError,
    JwtAuthService,
    VerifiedMcpCallContext,
)
from services.control_plane.schemas.contracts import McpTargetAudience

_verified_mcp_context_var: ContextVar[VerifiedMcpCallContext | None] = ContextVar(
    "atlas_data_mcp_verified_context",
    default=None,
)


def get_verified_mcp_context() -> VerifiedMcpCallContext:
    """Return the verified caller context for the active MCP request or Fail-Closed."""
    ctx = _verified_mcp_context_var.get()
    if ctx is None:
        raise RuntimeError(
            "Fail-Closed: MCP tool invoked without VerifiedMcpCallContext in ContextVar"
        )
    return ctx


class InternalMcpAuthMiddleware:
    """Pure ASGI middleware verifying internal Control-Plane-issued JWTs on `/mcp`."""

    def __init__(
        self,
        app: ASGIApp,
        *,
        auth_service_resolver: Callable[[], JwtAuthService],
        exempt_paths: frozenset[str] = frozenset({"/healthz"}),
    ) -> None:
        self._app = app
        self._resolve_auth_service = auth_service_resolver
        self._exempt_paths = exempt_paths

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        path = str(scope.get("path", ""))
        method = str(scope.get("method", "GET")).upper()
        if method == "GET" and path == "/healthz":
            await _send_json_payload(
                send,
                status_code=200,
                body={
                    "status": "ok",
                    "service": "atlas-data-mcp",
                    "transport": "streamable-http",
                    "audience": McpTargetAudience.DATA_MCP.value,
                },
            )
            return

        authorization = _extract_authorization_header(scope)
        try:
            auth_service = self._resolve_auth_service()
            verified_ctx = auth_service.verify_internal_mcp_token(
                authorization,
                expected_audience=McpTargetAudience.DATA_MCP,
            )
        except JwtAuthError as exc:
            await _send_json_denial(
                send,
                status_code=exc.status_code,
                reason_code=exc.reason_code,
                detail=exc.detail,
            )
            return

        token = _verified_mcp_context_var.set(verified_ctx)
        try:
            await self._app(scope, receive, send)
        finally:
            _verified_mcp_context_var.reset(token)


def _extract_authorization_header(scope: Scope) -> str | None:
    raw_headers: list[tuple[bytes, bytes]] = list(scope.get("headers", []))
    matches: list[str] = []
    for name, value in raw_headers:
        if name.lower() == b"authorization":
            try:
                matches.append(value.decode("latin-1"))
            except UnicodeDecodeError:
                return ""
    if len(matches) == 0:
        return None
    if len(matches) > 1:
        # Reject duplicate Authorization header smuggling attempts (Fail-Closed)
        return ""
    return matches[0]


async def _send_json_payload(
    send: Send,
    *,
    status_code: int,
    body: dict[str, object],
    extra_headers: list[tuple[bytes, bytes]] | None = None,
) -> None:
    payload = json.dumps(body).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(payload)).encode("ascii")),
    ]
    if extra_headers:
        headers.extend(extra_headers)
    await send(
        {
            "type": "http.response.start",
            "status": status_code,
            "headers": headers,
        }
    )
    await send(
        {
            "type": "http.response.body",
            "body": payload,
        }
    )


async def _send_json_denial(
    send: Send,
    *,
    status_code: int,
    reason_code: AuthErrorReason,
    detail: str,
) -> None:
    extra = [(b"www-authenticate", b"Bearer")] if status_code == 401 else None
    await _send_json_payload(
        send,
        status_code=status_code,
        body={
            "status": "DENIED",
            "reason_code": reason_code.value,
            "detail": detail,
        },
        extra_headers=extra,
    )


def build_fastmcp_server() -> FastMCP:
    """Create the FastMCP server instance with DNS-rebinding protection and skeleton tools."""
    mcp_server = FastMCP(
        name="atlas-data-mcp",
        instructions=(
            "AtlasDataHub governed structured warehouse MCP surface. "
            "All SQL execution must route through PolicyCompiler and warehouse_ro."
        ),
        stateless_http=True,
        json_response=True,
        streamable_http_path="/mcp",
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=[
                "127.0.0.1:*",
                "localhost:*",
                "[::1]:*",
                "data-mcp:*",
                "data-mcp",
            ],
            allowed_origins=[
                "http://127.0.0.1:*",
                "http://localhost:*",
                "http://[::1]:*",
            ],
        ),
    )

    @mcp_server.tool(
        name="inspect_authorized_scope",
        description=(
            "Stage 0B zero-trust verification tool returning the caller's verified "
            "Principal grants, clearance ceiling, and bound mcp_{trace_id} session."
        ),
    )
    async def inspect_authorized_scope() -> dict[str, Any]:
        ctx = get_verified_mcp_context()
        return {
            "status": "OK",
            "audience": ctx.audience.value,
            "principal_id": ctx.principal.principal_id,
            "authorized_domains": list(ctx.principal.authorized_domains),
            "clearance": ctx.principal.clearance.value,
            "trace_id": ctx.trace_id,
            "mcp_session_id": ctx.mcp_session_id,
        }

    return mcp_server


def create_data_mcp_app(auth_config: JwtAuthConfig | None = None) -> ASGIApp:
    """Build the Streamable HTTP ASGI app wrapped with Fail-Closed internal JWT verification."""
    mcp_server = build_fastmcp_server()
    streamable_app = mcp_server.streamable_http_app()

    def _resolve_auth_service() -> JwtAuthService:
        effective_config = auth_config if auth_config is not None else JwtAuthConfig.from_env()
        return JwtAuthService(effective_config)

    return InternalMcpAuthMiddleware(
        streamable_app,
        auth_service_resolver=_resolve_auth_service,
    )


app = create_data_mcp_app()
