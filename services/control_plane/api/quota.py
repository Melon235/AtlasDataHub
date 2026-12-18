"""Authenticated tenant administration and per-user AI usage."""

from typing import Annotated

from fastapi import APIRouter, Depends, Path

from services.control_plane.api.business import IdempotencyKey, Require, staff_router
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.quota import (
    ChangeLimits,
    ChargeView,
    DispatchView,
    QuotaPolicy,
    QuotaRevision,
    Reconcile,
    UsageSummary,
)
from services.control_plane.schemas.workflow import BusinessID, CommandResult
from services.control_plane.services.quota import QuotaService


def quota_router(require: Require, service: QuotaService) -> APIRouter:
    api = staff_router(require)
    Caller = Annotated[Principal, Depends(require)]

    @api.get("/ai/quota")
    def policy(p: Caller) -> QuotaPolicy:
        return service.policy(p)

    @api.get("/ai/quota/versions/{version}")
    def revision(p: Caller, version: Annotated[int, Path(ge=1, le=2**63 - 1)]) -> QuotaRevision:
        return service.revision(p, version)

    @api.get("/ai/dispatch")
    def dispatch(p: Caller) -> DispatchView:
        return service.dispatch(p)

    @api.post("/ai/quota")
    def configure(p: Caller, key: IdempotencyKey, body: ChangeLimits) -> CommandResult:
        return service.configure(p, key, body)

    @api.get("/ai/usage")
    def usage(p: Caller) -> UsageSummary:
        return service.usage(p)

    @api.get("/ai/charges")
    def history(p: Caller, after: BusinessID | None = None) -> tuple[ChargeView, ...]:
        return service.history(p, after=after or "")

    @api.get("/ai/unknown")
    def unknown(p: Caller, after: BusinessID | None = None) -> tuple[ChargeView, ...]:
        return service.history(p, unknown=True, after=after or "")

    @api.post("/ai/charges/{ref}/reconcile")
    def reconcile(
        p: Caller, ref: BusinessID, key: IdempotencyKey, body: Reconcile
    ) -> CommandResult:
        return service.reconcile(p, ref, key, body)

    return api
