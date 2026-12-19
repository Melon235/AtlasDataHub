"""Source-specific declarations and bounded, resumable settlement intake."""

from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query

from services.control_plane.api.business import IdempotencyKey, Require, staff_router
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.deliveries import (
    MAX_PARTS,
    Declaration,
    DeliveryPage,
    PostedPart,
    Suspension,
)
from services.control_plane.schemas.finance import SettlementBatch
from services.control_plane.schemas.reports import VersionCheck
from services.control_plane.schemas.workflow import BusinessID, CommandResult
from services.control_plane.services.deliveries import DeliveryService
from services.control_plane.services.transactions import Factory


def delivery_router(require: Require, factory: Factory) -> APIRouter:
    api = staff_router(require)
    Caller = Annotated[Principal, Depends(require)]
    service = DeliveryService(factory)
    path = "/finance/books/{ref}/deliveries"

    @api.post(path)
    def declare(
        p: Caller, ref: BusinessID, key: IdempotencyKey, body: Declaration
    ) -> CommandResult:
        return service.declare(p, ref, key, body)

    @api.get(path + "/{delivery}")
    def progress(
        p: Caller,
        ref: BusinessID,
        delivery: BusinessID,
        first: Annotated[int, Query(ge=1, le=MAX_PARTS)] = 1,
        limit: Annotated[int, Query(ge=1, le=200)] = 100,
    ) -> DeliveryPage:
        return service.status(p, ref, delivery, first, limit)

    @api.put(path + "/{delivery}/parts/{ordinal}", status_code=202)
    def upload(
        p: Caller,
        ref: BusinessID,
        delivery: BusinessID,
        ordinal: Annotated[int, Path(ge=1, le=MAX_PARTS)],
        key: IdempotencyKey,
        body: SettlementBatch,
    ) -> CommandResult:
        return service.accept(p, ref, delivery, ordinal, key, body)

    @api.get(path + "/{delivery}/parts/{ordinal}/receipt")
    def receipt(
        p: Caller,
        ref: BusinessID,
        delivery: BusinessID,
        ordinal: Annotated[int, Path(ge=1, le=MAX_PARTS)],
    ) -> PostedPart:
        return service.receipt(p, ref, delivery, ordinal)

    @api.post(path + "/{delivery}/seal")
    def seal(
        p: Caller, ref: BusinessID, delivery: BusinessID, key: IdempotencyKey, body: VersionCheck
    ) -> CommandResult:
        return service.seal(p, ref, delivery, key, body)

    @api.post(path + "/{delivery}/suspend")
    def suspend(
        p: Caller, ref: BusinessID, delivery: BusinessID, key: IdempotencyKey, body: Suspension
    ) -> CommandResult:
        return service.suspend(p, ref, delivery, key, body)

    return api
