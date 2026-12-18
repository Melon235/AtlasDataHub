"""Shared-session staff endpoints. No endpoint accepts arbitrary SQL or a published amount."""

from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Path, Query

from services.control_plane.api.business import IdempotencyKey, Require, staff_router
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.reports import (
    DisputeInput,
    Edition,
    Month,
    Proposal,
    Review,
    ReviewEvidence,
    Submission,
    TicketView,
    VersionCheck,
)
from services.control_plane.schemas.workflow import BusinessID, CommandResult
from services.control_plane.services.reports import ReportService

Version = Annotated[int, Path(ge=1, le=2147483647)]


def report_router(require: Require, service: ReportService) -> APIRouter:
    api = staff_router(require)
    Caller = Annotated[Principal, Depends(require)]

    @api.post("/reports")
    async def publish(p: Caller, key: IdempotencyKey, body: Month) -> CommandResult:
        return await service.publish(p, key, body)

    @api.get("/reports")
    def by_month(p: Caller, month: Annotated[Month, Query()]) -> Edition:
        return service.by_month(p, month)

    @api.post("/reports/{ref}/refresh")
    async def refresh(
        p: Caller, ref: BusinessID, key: IdempotencyKey, body: VersionCheck
    ) -> CommandResult:
        return await service.refresh(p, ref, key, body)

    @api.get("/reports/{ref}")
    def current(p: Caller, ref: BusinessID) -> Edition:
        return service.read(p, ref)

    @api.get("/reports/{ref}/versions/{version}")
    def historical(p: Caller, ref: BusinessID, version: Version) -> Edition:
        return service.read(p, ref, version)

    @api.post("/reports/{ref}/versions/{version}/disputes")
    def submit(
        p: Caller, ref: BusinessID, version: Version, key: IdempotencyKey, body: DisputeInput
    ) -> CommandResult:
        return service.dispute(p, ref, version, key, body)

    @api.get("/reports/{ref}/disputes")
    def queue(
        p: Caller,
        ref: BusinessID,
        state: Literal["OPEN", "WORKING", "REVIEW", "QUEUED", "READY"],
        after: BusinessID | None = None,
    ) -> tuple[TicketView, ...]:
        return service.queue(p, ref, state, after or "")

    @api.get("/disputes/{ref}")
    def ticket(p: Caller, ref: BusinessID) -> TicketView:
        return service.ticket(p, ref)

    @api.get("/disputes/{ref}/mine")
    def private(p: Caller, ref: BusinessID) -> Submission:
        return service.mine(p, ref)

    @api.post("/disputes/{ref}/claim")
    def claim(p: Caller, ref: BusinessID, key: IdempotencyKey, body: VersionCheck) -> CommandResult:
        return service.handle(p, ref, key, body)

    @api.post("/disputes/{ref}/proposal")
    def propose(p: Caller, ref: BusinessID, key: IdempotencyKey, body: Proposal) -> CommandResult:
        return service.handle(p, ref, key, body)

    @api.get("/disputes/{ref}/evidence")
    async def evidence(p: Caller, ref: BusinessID) -> ReviewEvidence:
        return await service.evidence(p, ref)

    @api.post("/disputes/{ref}/decisions")
    async def decide(
        p: Caller, ref: BusinessID, key: IdempotencyKey, body: Review
    ) -> CommandResult:
        return await service.decide(p, ref, key, body)

    @api.post("/disputes/{ref}/release")
    async def release(
        p: Caller, ref: BusinessID, key: IdempotencyKey, body: VersionCheck
    ) -> CommandResult:
        return await service.decide(p, ref, key, body)

    return api
