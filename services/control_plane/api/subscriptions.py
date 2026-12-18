"""Opt-in delivery to the caller's private inbox, with no caller-selected recipient."""

from typing import Annotated

from fastapi import APIRouter, Depends

from services.control_plane.api.business import IdempotencyKey, Require, staff_router
from services.control_plane.schemas.contracts import DomainSlug, Principal
from services.control_plane.schemas.subscriptions import (
    ChangeSubscription,
    DeliveredReport,
    Schedule,
    SubscriptionView,
)
from services.control_plane.schemas.workflow import BusinessID, CommandResult
from services.control_plane.services.subscriptions import SubscriptionService
from services.control_plane.services.transactions import Factory


def subscription_router(require: Require, factory: Factory) -> APIRouter:
    api = staff_router(require)
    Caller = Annotated[Principal, Depends(require)]
    service = SubscriptionService(factory)

    @api.post("/reports/{ref}/subscriptions")
    def create(p: Caller, ref: BusinessID, key: IdempotencyKey, body: Schedule) -> CommandResult:
        return service.create(p, ref, key, body)

    @api.get("/subscriptions")
    def mine(
        p: Caller, domain: DomainSlug, after: BusinessID | None = None
    ) -> tuple[SubscriptionView, ...]:
        return service.mine(p, domain, after or "")

    @api.post("/subscriptions/{ref}/changes")
    def change(
        p: Caller, ref: BusinessID, key: IdempotencyKey, body: ChangeSubscription
    ) -> CommandResult:
        return service.change(p, ref, key, body)

    @api.get("/report-deliveries/{ref}")
    def open_delivery(p: Caller, ref: BusinessID) -> DeliveredReport:
        return service.open_delivery(p, ref)

    @api.post("/report-deliveries/{ref}/ack")
    def acknowledge(p: Caller, ref: BusinessID, key: IdempotencyKey) -> CommandResult:
        return service.acknowledge(p, ref, key)

    return api
