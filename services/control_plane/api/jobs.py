"""Private job references. Neither the lease token nor worker internals leave this boundary."""

from typing import Annotated

from fastapi import APIRouter, Depends

from services.control_plane.api.business import IdempotencyKey, Require, staff_router
from services.control_plane.schemas.contracts import DomainSlug, Principal
from services.control_plane.schemas.jobs import (
    CheckQuality,
    ControlJob,
    JobState,
    JobView,
    Notice,
    QualityReview,
)
from services.control_plane.schemas.workflow import BusinessID, CommandResult
from services.control_plane.services.jobs import JobService
from services.control_plane.services.transactions import Factory


def jobs_router(require: Require, factory: Factory) -> APIRouter:
    api = staff_router(require)
    Caller = Annotated[Principal, Depends(require)]
    service = JobService(factory)

    @api.get("/jobs")
    def queue(
        p: Caller, domain: DomainSlug, state: JobState, after: BusinessID | None = None
    ) -> tuple[JobView, ...]:
        return service.list_jobs(p, domain, state, after or "")

    @api.post("/jobs/quality-checks", status_code=202)
    def enqueue(p: Caller, key: IdempotencyKey, body: CheckQuality) -> CommandResult:
        return service.check_quality(p, key, body)

    @api.get("/jobs/{ref}/quality")
    def quality_result(p: Caller, ref: BusinessID) -> QualityReview:
        return service.quality_result(p, ref)

    @api.get("/jobs/{ref}")
    def detail(p: Caller, ref: BusinessID) -> JobView:
        return service.get(p, ref)

    @api.post("/jobs/{ref}/actions")
    def manage(p: Caller, ref: BusinessID, key: IdempotencyKey, body: ControlJob) -> CommandResult:
        return service.control(p, ref, key, body)

    @api.get("/notices")
    def inbox(p: Caller, domain: DomainSlug, after: BusinessID | None = None) -> tuple[Notice, ...]:
        return service.inbox(p, domain, after or "")

    return api
