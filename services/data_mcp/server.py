"""AtlasDataHub `data_mcp` FastMCP Streamable HTTP server with internal JWT middleware.

Strictly enforces zero-trust service-to-service authentication (`aud="atlas-data-mcp"`,
`token_use="internal_mcp"`) before any MCP protocol payload reaches tool execution.
"""

import asyncio
import json
import os
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager, closing, contextmanager
from contextvars import ContextVar
from functools import partial
from typing import Any

import psycopg
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from starlette.applications import Starlette
from starlette.types import ASGIApp, Receive, Scope, Send

from services.control_plane.auth.jwt_auth import (
    AuthErrorReason,
    JwtAuthConfig,
    JwtAuthError,
    JwtAuthService,
    VerifiedMcpCallContext,
)
from services.control_plane.repositories.errors import (
    EntityNotFoundError,
    MissingDomainEpochError,
    PersistenceError,
    PersistenceNotConfiguredError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.repositories.uow import PostgresControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import McpTargetAudience
from services.control_plane.services.governance_service import (
    AuthorizationDeniedError,
    ScopeValidationError,
)
from services.control_plane.services.lineage_service import LineageCycleError, LineageGraphService
from services.data_mcp import catalog
from services.data_mcp.cache import SqlCacheBackend
from services.data_mcp.execution import (
    ExecutionEngineConfig,
    GovernedSqlExecutionEngine,
    GovernedSqlOutcome,
    SqlAuthorizationDeniedError,
)
from services.data_mcp.executor import (
    PostgresWarehouseReadOnlyExecutor,
    QueryCancelledError,
    WarehouseConnection,
    WarehouseExecutionError,
    WarehouseReadOnlyExecutor,
)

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


@contextmanager
def _control_uow() -> Iterator[ControlPlaneUnitOfWork]:
    dsn = os.environ.get("CONTROL_PLANE_POSTGRES_DSN", "").strip()
    if not dsn:
        raise PersistenceNotConfiguredError()
    try:
        with closing(psycopg.connect(dsn, autocommit=False, connect_timeout=5)) as conn:
            if conn.info.dbname != "control_plane":
                raise PersistenceError()
            with PostgresControlPlaneUnitOfWork(conn) as uow:
                yield uow
    except psycopg.Error:
        raise PersistenceError() from None


class _WarehouseUnconfigured(WarehouseExecutionError):
    reason_code = "WAREHOUSE_UNCONFIGURED"


def _warehouse_dsn() -> str:
    dsn = os.environ.get("WAREHOUSE_RO_POSTGRES_DSN", "").strip()
    if not dsn:
        raise _WarehouseUnconfigured()
    return dsn


def _warehouse_connection() -> WarehouseConnection:
    return psycopg.connect(_warehouse_dsn(), autocommit=False, connect_timeout=5)


_DECISION_FIELDS = {
    "decision_id",
    "outcome",
    "retry_class",
    "violated_rule_id",
    "applied_limit",
    "enforced_timeout_ms",
    "policy_digest",
}


class _ToolRuntime:
    def __init__(
        self,
        uow_factory: catalog.UowFactory | None = None,
        warehouse_executor: WarehouseReadOnlyExecutor | None = None,
        sql_cache: SqlCacheBackend | None = None,
        execution_config: ExecutionEngineConfig | None = None,
        lineage_redaction_secret: bytes | None = None,
        show_local_query_plan: bool = False,
    ) -> None:
        self.uow = uow_factory if uow_factory is not None else _control_uow
        self.lineage = LineageGraphService(redaction_secret=lineage_redaction_secret)
        self.uses_warehouse_dsn = warehouse_executor is None
        self.show_local_query_plan = show_local_query_plan and not self.uses_warehouse_dsn
        executor = (
            warehouse_executor
            if warehouse_executor is not None
            else PostgresWarehouseReadOnlyExecutor(
                _warehouse_connection,
                verify_publications=partial(catalog.verify_publications, self.uow),
            )
        )
        self.engine = GovernedSqlExecutionEngine(self.uow, executor, sql_cache, execution_config)
        self.closing = False
        self.pending: set[asyncio.Task[GovernedSqlOutcome]] = set()

    async def execute(
        self, ctx: VerifiedMcpCallContext, sql: str, domains: list[str] | None, bypass: bool
    ) -> dict[str, Any]:
        if self.closing:
            raise QueryCancelledError()
        task = asyncio.create_task(
            self.engine.execute(
                raw_sql=sql,
                principal=ctx.principal,
                trace_id=ctx.trace_id,
                requested_domains=domains,
                bypass_cache=bypass,
            )
        )
        self.pending.add(task)
        try:
            outcome = await task
        except asyncio.CancelledError:
            if self.closing:
                raise QueryCancelledError() from None
            raise
        finally:
            self.pending.discard(task)
        if outcome.status == "OK" and self.uses_warehouse_dsn:
            _warehouse_dsn()  # Also fail closed on a pre-populated external cache hit.
        summary = outcome.decision.model_dump(mode="json", include=_DECISION_FIELDS)
        if self.show_local_query_plan and outcome.status == "OK" and outcome.result is not None:
            summary["compiled_sql"] = outcome.decision.compiled_sql
        return {
            "status": outcome.status,
            "reason_code": outcome.reason_code,
            "cache_status": outcome.cache_status,
            "decision": summary,
            "result": outcome.result.model_dump(mode="json")
            if outcome.status == "OK" and outcome.result is not None
            else None,
        }

    async def shutdown(self) -> None:
        self.closing = True
        self.engine.registry.cancel_all()
        # Includes requests still taking their first snapshot or committing their audit.
        pending = tuple(self.pending)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)


async def _reply(
    ctx: VerifiedMcpCallContext, operation: Awaitable[dict[str, Any]], *, execution: bool = False
) -> dict[str, Any]:
    correlation = {"trace_id": ctx.trace_id, "mcp_session_id": ctx.mcp_session_id}
    try:
        payload = await operation
        return {"status": "OK", "reason_code": "OK", **correlation, **payload}
    except (SqlAuthorizationDeniedError, AuthorizationDeniedError, EntityNotFoundError):
        status, code = "DENIED", "AUTHORIZATION_DENIED"
    except ScopeValidationError:
        status, code = "DENIED", "INVALID_SCOPE"
    except LineageCycleError:
        status, code = "ERROR", "LINEAGE_CYCLE_DETECTED"
    except MissingDomainEpochError:
        status, code = "ERROR", "INFRASTRUCTURE_OR_EPOCH_FAILURE"
    except PersistenceNotConfiguredError:
        status, code = "ERROR", "PERSISTENCE_UNCONFIGURED"
    except PersistenceError:
        status, code = "ERROR", "PERSISTENCE_FAILURE"
    except WarehouseExecutionError as exc:
        status, code = "ERROR", exc.reason_code
    except Exception:
        status, code = "ERROR", "INTERNAL_ERROR"
    fields = {"decision": None, "cache_status": "BYPASSED", "result": None} if execution else {}
    return {"status": status, "reason_code": code, **correlation, **fields}


def build_fastmcp_server(runtime: _ToolRuntime | None = None) -> FastMCP:
    """Register the authenticated local catalog and compiled-query tools."""
    resources = runtime if runtime is not None else _ToolRuntime()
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

    @mcp_server.tool()
    async def list_authorized_assets(
        requested_domains: list[str] | None = None, query: str | None = None, limit: int = 20
    ) -> dict[str, Any]:
        """List active assets and readable columns within the caller's grants."""
        ctx = get_verified_mcp_context()
        return await _reply(
            ctx,
            asyncio.to_thread(
                catalog.list_assets,
                resources.uow,
                ctx.principal,
                ctx.trace_id,
                requested_domains,
                query,
                limit,
            ),
        )

    @mcp_server.tool()
    async def describe_asset_schema(asset_id: str) -> dict[str, Any]:
        """Describe readable columns and verified derived-table bindings of an authorized asset."""
        ctx = get_verified_mcp_context()
        return await _reply(
            ctx,
            asyncio.to_thread(
                catalog.describe_asset, resources.uow, ctx.principal, ctx.trace_id, asset_id
            ),
        )

    @mcp_server.tool()
    async def get_metric_definition(domain_id: str, metric_code: str) -> dict[str, Any]:
        """Read an authorized metric definition and its local governing document reference."""
        ctx = get_verified_mcp_context()
        return await _reply(
            ctx,
            asyncio.to_thread(
                catalog.metric_definition,
                resources.uow,
                ctx.principal,
                ctx.trace_id,
                domain_id,
                metric_code,
            ),
        )

    @mcp_server.tool()
    async def get_asset_lineage(
        asset_id: str,
        direction: str = "BOTH",
        max_depth: int = 3,
        requested_domains: list[str] | None = None,
    ) -> dict[str, Any]:
        """Read a bounded lineage subgraph under the verified caller's asset grants."""
        ctx = get_verified_mcp_context()
        return await _reply(
            ctx,
            asyncio.to_thread(
                catalog.get_asset_lineage,
                resources.uow,
                resources.lineage,
                ctx.principal,
                ctx.trace_id,
                asset_id,
                direction,
                max_depth,
                requested_domains,
            ),
        )

    @mcp_server.tool()
    async def execute_governed_sql(
        sql: str, requested_domains: list[str] | None = None, bypass_cache: bool = False
    ) -> dict[str, Any]:
        """Compile, audit and execute a bounded read under the caller's current authorization."""
        ctx = get_verified_mcp_context()
        return await _reply(
            ctx, resources.execute(ctx, sql, requested_domains, bypass_cache), execution=True
        )

    return mcp_server


def create_data_mcp_app(
    auth_config: JwtAuthConfig | None = None,
    *,
    uow_factory: catalog.UowFactory | None = None,
    warehouse_executor: WarehouseReadOnlyExecutor | None = None,
    sql_cache: SqlCacheBackend | None = None,
    execution_config: ExecutionEngineConfig | None = None,
    lineage_redaction_secret: bytes | None = None,
    show_local_query_plan: bool = False,
) -> ASGIApp:
    """Build the Streamable HTTP ASGI app wrapped with Fail-Closed internal JWT verification."""
    runtime = _ToolRuntime(
        uow_factory,
        warehouse_executor,
        sql_cache,
        execution_config,
        lineage_redaction_secret,
        show_local_query_plan,
    )
    mcp_server = build_fastmcp_server(runtime)
    streamable_app = mcp_server.streamable_http_app()

    transport_lifespan = streamable_app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(app: Starlette) -> AsyncIterator[None]:
        async with transport_lifespan(app):
            try:
                yield
            finally:
                await runtime.shutdown()

    streamable_app.router.lifespan_context = lifespan

    def _resolve_auth_service() -> JwtAuthService:
        effective_config = auth_config if auth_config is not None else JwtAuthConfig.from_env()
        effective_config.require_separate_key(lineage_redaction_secret)
        return JwtAuthService(effective_config)

    return InternalMcpAuthMiddleware(
        streamable_app,
        auth_service_resolver=_resolve_auth_service,
    )


app = create_data_mcp_app()
