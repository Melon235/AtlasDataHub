"""Bounded, shared-session APIs for staff workflows."""

from collections.abc import Callable, Coroutine
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Header, Request, Response
from starlette.concurrency import run_in_threadpool

from services.control_plane.api.bounded import BoundedBodyRoute
from services.control_plane.schemas.contracts import DomainSlug, Principal
from services.control_plane.schemas.workflow import (
    AccessCase,
    AccessDecision,
    BusinessID,
    CommandKey,
    CommandResult,
    Offer,
    RequestAccess,
)
from services.control_plane.services.access import AccessService
from services.control_plane.services.transactions import Factory

Require = Callable[[str | None], Principal]
IdempotencyKey = Annotated[CommandKey, Header(alias="Idempotency-Key")]


def staff_router(require: Require) -> APIRouter:
    class StaffRoute(BoundedBodyRoute):
        wire_limit = 64 * 1024
        overflow_reason = "WORKFLOW_BODY_TOO_LARGE"

        def authorize_body(self, req: Request) -> None:
            require(req.headers.get("authorization"))

        def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
            handle = super().get_route_handler()

            async def guarded(req: Request) -> Response:
                response = await handle(req)
                await run_in_threadpool(self.authorize_body, req)
                response.headers["Cache-Control"] = "no-store"
                return response

            return guarded

    return APIRouter(prefix="/api/v1", route_class=StaffRoute)


def access_router(require: Require, factory: Factory) -> APIRouter:
    api = staff_router(require)
    Caller = Annotated[Principal, Depends(require)]
    service = AccessService(factory)

    @api.get("/access/offers")
    def offers(p: Caller) -> tuple[Offer, ...]:
        return service.offers(p)

    @api.get("/access/inbox")
    def inbox(
        p: Caller,
        domain: DomainSlug,
        state: Literal["MANAGER", "OWNER", "COMPLIANCE"],
        after: BusinessID | None = None,
    ) -> tuple[AccessCase, ...]:
        return service.inbox(p, domain, state, after or "")

    @api.post("/access/requests")
    def submit(p: Caller, key: IdempotencyKey, body: RequestAccess) -> CommandResult:
        return service.request(p, key, body)

    @api.get("/access/requests/{ref}")
    def detail(p: Caller, ref: BusinessID) -> AccessCase:
        return service.get(p, ref)

    @api.post("/access/requests/{ref}/decisions")
    def decide(
        p: Caller, ref: BusinessID, key: IdempotencyKey, body: AccessDecision
    ) -> CommandResult:
        return service.decide(p, ref, key, body)

    return api
