from collections.abc import Callable
from ipaddress import IPv6Address, ip_address
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from pydantic import Field, SecretStr, StrictBool

from services.control_plane.api.bounded import BoundedBodyRoute
from services.control_plane.auth.jwt_auth import JwtAuthService
from services.control_plane.repositories.errors import PersistenceNotConfiguredError
from services.control_plane.schemas.contracts import FrozenContractModel, Principal
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.shadow_swap_service import SHADOW_SWAP_ROLES
from services.knowledge_sync.bridge import stage13_document_id
from services.workbench.accounts import ACCOUNTS, AccountDirectory, LoginDenied, UowFactory, portals
from services.workbench.contracts import PreparedBatch, WorkbenchConfig, WorkbenchStagingController
from services.workbench.knowledge_corpus import PUBLICATIONS


class LoginRequest(FrozenContractModel):
    username: str = Field(min_length=1, max_length=80)
    password: SecretStr = Field(min_length=1, max_length=256)


class EmptyRequest(FrozenContractModel):
    pass


class StageRequest(FrozenContractModel):
    domain_id: Literal["sales", "finance", "hr", "supply_chain", "risk_compliance"]
    verified: StrictBool


HEADERS = {
    "Content-Security-Policy": "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-store",
}
STATIC = Path(__file__).with_name("static")
SCENARIOS = ("华东销售额口径与数据核验", "财务净经营利润率分析", "受限表越权 SQL 拦截验证")


def _local_origin(request: Request) -> None:
    try:
        if not request.client or len(request.headers.getlist("host")) != 1:
            raise AuthorizationDeniedError
        remote = ip_address(request.client.host)
        if isinstance(remote, IPv6Address) and remote.ipv4_mapped:
            remote = remote.ipv4_mapped
        host = urlsplit(str(request.url))
        if (
            not remote.is_loopback
            or any(
                site.lower() == "cross-site" for site in request.headers.getlist("sec-fetch-site")
            )
            or host.hostname not in {"127.0.0.1", "localhost", "::1"}
        ):
            raise AuthorizationDeniedError
        request.state.local_peer = str(remote)
        for name in ("origin", "referer"):
            for raw in request.headers.getlist(name):
                peer = urlsplit(raw)
                if (
                    (peer.scheme, peer.hostname, peer.port)
                    != (host.scheme, host.hostname, host.port)
                    or peer.username is not None
                    or peer.password is not None
                ):
                    raise AuthorizationDeniedError
    except ValueError:
        raise AuthorizationDeniedError from None


def workbench_router(
    config: WorkbenchConfig,
    stager: WorkbenchStagingController | None,
    auth: Callable[[], JwtAuthService],
    require: Callable[[str | None], Principal],
    accounts: AccountDirectory,
    factory: UowFactory,
    runtime_metadata: dict[str, object] | None = None,
) -> APIRouter:
    router = APIRouter()

    @router.get("/console", include_in_schema=False)
    @router.get("/workspace", include_in_schema=False)
    @router.get("/login", include_in_schema=False)
    @router.get("/", include_in_schema=False)
    def index() -> FileResponse:
        return FileResponse(STATIC / "index.html", media_type="text/html", headers=HEADERS)

    @router.get("/workbench/assets/{asset_name:path}", include_in_schema=False)
    def static(asset_name: str) -> FileResponse:
        types = {"app.js": "text/javascript", "app.css": "text/css"}
        if asset_name not in types:
            raise HTTPException(404, headers=HEADERS)
        return FileResponse(STATIC / asset_name, media_type=types[asset_name], headers=HEADERS)

    @router.get("/api/workbench/config")
    def settings(
        response: Response, principal: Annotated[Principal, Depends(require)]
    ) -> dict[str, object]:
        if "console" not in portals(principal):
            raise AuthorizationDeniedError
        response.headers.update(HEADERS)
        publications = [
            p
            for p in PUBLICATIONS
            if p.relation.domain in principal.authorized_domains
            and principal.clearance.allows(p.classification)
            and set(p.acl).intersection((principal.principal_id, *principal.roles))
        ]
        return {
            **(runtime_metadata or {}),
            "service": "AtlasDataHub",
            "version": "0.1.0",
            "adr003_local_only": True,
            "dagster_ui_url": f"http://127.0.0.1:{config.dagster_port}"
            if config.dagster_port
            else None,
            "control_port": config.control_port,
            "sales_document_id": stage13_document_id("sales/revenue_policy.md"),
            "policy_documents": {
                p.relation.domain: {
                    "filename": p.path.split("/")[1],
                    "document_id": stage13_document_id(p.path),
                }
                for p in publications
                if p.relation.index == 0 and not p.practice
            },
            "publications": [
                {
                    "domain": p.relation.domain,
                    "filename": p.path.split("/")[1],
                    "title": p.title,
                    "classification": p.classification.value,
                    "document_id": stage13_document_id(p.path),
                }
                for p in publications
            ],
            "assets": [
                p.relation.name for p in publications if p.relation.index == 0 and not p.practice
            ],
            "scenarios": SCENARIOS,
        }

    class LocalWrite(BoundedBodyRoute):
        wire_limit = 1024
        overflow_reason = "WORKBENCH_BODY_TOO_LARGE"

        def authorize_body(self, req: Request) -> None:
            _local_origin(req)

    class StageWrite(LocalWrite):
        def authorize_body(self, req: Request) -> None:
            super().authorize_body(req)
            if SHADOW_SWAP_ROLES.isdisjoint(require(req.headers.get("authorization")).roles):
                raise AuthorizationDeniedError

    def login(payload: LoginRequest, request: Request) -> JSONResponse:
        try:
            issued = accounts.login(
                request.state.local_peer,
                payload.username,
                payload.password.get_secret_value(),
                auth(),
                factory,
            )
        except LoginDenied as exc:
            return JSONResponse(
                {
                    "status": "DENIED",
                    "reason_code": "RATE_LIMITED" if exc.limited else "LOGIN_FAILED",
                },
                status_code=429 if exc.limited else 401,
                headers=HEADERS,
            )
        allowed = portals(issued.principal)
        return JSONResponse(
            issued.model_dump(mode="json")
            | {
                "allowed_portals": allowed,
                "default_portal": allowed[0],
                "display_name": ACCOUNTS[payload.username][0],
            },
            headers=HEADERS,
        )

    def logout(request: Request, payload: EmptyRequest | None = None) -> Response:
        accounts.logout(request.headers.get("authorization"), auth(), factory)
        return Response(status_code=204, headers=HEADERS)

    class AdminRoute(LocalWrite):
        def authorize_body(self, req: Request) -> None:
            super().authorize_body(req)
            if "console" not in portals(require(req.headers.get("authorization"))):
                raise AuthorizationDeniedError

    def list_accounts(response: Response) -> list[dict[str, object]]:
        response.headers.update(HEADERS)
        return accounts.list_accounts()

    def revoke(
        principal_id: str, request: Request, payload: EmptyRequest | None = None
    ) -> dict[str, int]:
        return {
            "min_token_iat": accounts.revoke(
                request.headers.get("authorization"), auth(), principal_id, factory
            )
        }

    def stage(
        payload: StageRequest, principal: Annotated[Principal, Depends(require)]
    ) -> PreparedBatch:
        if (
            SHADOW_SWAP_ROLES.isdisjoint(principal.roles)
            or payload.domain_id not in principal.authorized_domains
        ):
            raise AuthorizationDeniedError
        if stager is None:
            raise PersistenceNotConfiguredError
        return stager.prepare_staging_batch(
            payload.domain_id, verified=payload.verified, principal=principal
        )

    router.add_api_route(
        "/api/auth/login", login, methods=["POST"], route_class_override=LocalWrite
    )
    router.add_api_route(
        "/api/workbench/pipelines/stage", stage, methods=["POST"], route_class_override=StageWrite
    )
    router.add_api_route(
        "/api/auth/logout", logout, methods=["POST"], route_class_override=LocalWrite
    )
    router.add_api_route(
        "/api/v1/admin/accounts", list_accounts, methods=["GET"], route_class_override=AdminRoute
    )
    router.add_api_route(
        "/api/v1/admin/accounts/{principal_id}/revoke",
        revoke,
        methods=["POST"],
        route_class_override=AdminRoute,
    )
    return router
