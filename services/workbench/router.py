from collections.abc import Callable
from ipaddress import IPv6Address, ip_address
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import FileResponse
from pydantic import StrictBool

from services.control_plane.api.bounded import BoundedBodyRoute
from services.control_plane.auth.jwt_auth import JwtAuthService, TokenResponse
from services.control_plane.repositories.errors import PersistenceNotConfiguredError
from services.control_plane.schemas.contracts import ClearanceLevel, FrozenContractModel, Principal
from services.control_plane.seed import PRESET_PRINCIPALS
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.shadow_swap_service import SHADOW_SWAP_ROLES
from services.knowledge_sync.bridge import stage13_document_id
from services.workbench.contracts import PreparedBatch, WorkbenchConfig, WorkbenchStagingController


class SessionRequest(FrozenContractModel):
    profile_id: Literal["admin", "alice", "bob"]


class StageRequest(FrozenContractModel):
    domain_id: Literal["sales", "finance", "hr"]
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
) -> APIRouter:
    router = APIRouter()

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
    def settings(response: Response) -> dict[str, object]:
        response.headers.update(HEADERS)
        return {
            "service": "AtlasDataHub",
            "version": "0.1.0",
            "adr003_local_only": True,
            "dagster_ui_url": f"http://127.0.0.1:{config.dagster_port}"
            if config.dagster_port
            else None,
            "control_port": config.control_port,
            "profiles": [
                {"profile_id": k, "domains": v.authorized_domains, "clearance": v.clearance}
                for k, v in PRESET_PRINCIPALS.items()
            ],
            "sales_document_id": stage13_document_id("sales/revenue_policy.md"),
            "assets": ["sales_orders_masked", "finance_revenue_ledger_masked", "hr_payroll_masked"],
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

    def session(payload: SessionRequest, response: Response) -> TokenResponse:
        principal = PRESET_PRINCIPALS[payload.profile_id]
        if payload.profile_id == "admin":
            principal = principal.model_copy(
                update={"roles": (*principal.roles, "admin", "data_steward")}
            )
        response.headers.update(HEADERS)
        return auth().issue_user_token(principal)

    def stage(
        payload: StageRequest, principal: Annotated[Principal, Depends(require)]
    ) -> PreparedBatch:
        if (
            SHADOW_SWAP_ROLES.isdisjoint(principal.roles)
            or payload.domain_id not in principal.authorized_domains
            or not principal.clearance.allows(
                ClearanceLevel.RESTRICTED
                if payload.domain_id == "sales"
                else ClearanceLevel.CONFIDENTIAL
            )
        ):
            raise AuthorizationDeniedError
        if stager is None:
            raise PersistenceNotConfiguredError
        return stager.prepare_staging_batch(payload.domain_id, verified=payload.verified)

    router.add_api_route(
        "/api/workbench/session", session, methods=["POST"], route_class_override=LocalWrite
    )
    router.add_api_route(
        "/api/workbench/pipelines/stage", stage, methods=["POST"], route_class_override=StageWrite
    )
    return router
