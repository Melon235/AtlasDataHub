"""Authenticated month-end workflows. Each command carries a staff idempotency key."""

from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query

from services.control_plane.api.business import IdempotencyKey, Require, staff_router
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.finance import (
    Adjustment,
    BookView,
    ClosePeriod,
    Closing,
    Decision,
    ItemState,
    LoadOrders,
    Position,
    Posting,
    ProposeAdjustment,
    Reopening,
    ReopenPeriod,
    SettlementBatch,
    StartBook,
)
from services.control_plane.schemas.report_rules import ProposeRule, RuleWindow
from services.control_plane.schemas.reports import Review, ReviewEvidence
from services.control_plane.schemas.workflow import BusinessID, CommandResult
from services.control_plane.services.finance import FinanceService
from services.control_plane.services.report_rules import RuleService

Order = Annotated[int, Path(ge=1, le=2**63 - 1)]
Revision = Annotated[int, Path(ge=1, le=2**31 - 1)]


def finance_router(require: Require, service: FinanceService, rules: RuleService) -> APIRouter:
    api = staff_router(require)
    Caller = Annotated[Principal, Depends(require)]

    @api.post("/reports/{ref}/rules")
    def propose_rule(
        p: Caller, ref: BusinessID, key: IdempotencyKey, body: ProposeRule
    ) -> CommandResult:
        return rules.propose(p, ref, key, body)

    @api.get("/reports/{ref}/rules")
    def list_rules(p: Caller, ref: BusinessID, after: BusinessID | None = None) -> list[RuleWindow]:
        return rules.list_for_report(p, ref, after or "")

    @api.get("/report-rules/{ref}")
    def rule(p: Caller, ref: BusinessID) -> RuleWindow:
        return rules.get(p, ref)

    @api.get("/report-rules/{ref}/evidence")
    async def evidence(p: Caller, ref: BusinessID) -> ReviewEvidence:
        return await rules.evidence(p, ref)

    @api.post("/report-rules/{ref}/decisions")
    async def review(
        p: Caller, ref: BusinessID, key: IdempotencyKey, body: Review
    ) -> CommandResult:
        return await rules.review(p, ref, key, body)

    @api.post("/finance/books")
    def start(p: Caller, key: IdempotencyKey, body: StartBook) -> CommandResult:
        return service.start(p, key, body)

    @api.get("/finance/books/{ref}")
    def balance(p: Caller, ref: BusinessID) -> BookView:
        return service.get(p, ref)

    @api.post("/finance/books/{ref}/orders")
    def load(p: Caller, ref: BusinessID, key: IdempotencyKey, body: LoadOrders) -> CommandResult:
        return service.load(p, ref, key, body)

    @api.post("/finance/books/{ref}/reset")
    def reset(p: Caller, ref: BusinessID, key: IdempotencyKey, body: LoadOrders) -> CommandResult:
        return service.reset(p, ref, key, body)

    @api.post("/finance/books/{ref}/settlements")
    def ingest(
        p: Caller, ref: BusinessID, key: IdempotencyKey, body: SettlementBatch
    ) -> CommandResult:
        return service.ingest(p, ref, key, body)

    @api.get("/finance/books/{ref}/positions")
    def positions(
        p: Caller, ref: BusinessID, state: ItemState, after: BusinessID | None = None
    ) -> list[Position]:
        return service.positions(p, ref, state, after or "")

    @api.get("/finance/books/{ref}/orders/{order_id}")
    def order(p: Caller, ref: BusinessID, order_id: Order) -> Position:
        return service.order(p, ref, order_id)

    @api.get("/finance/books/{ref}/postings")
    def postings(
        p: Caller,
        ref: BusinessID,
        after: BusinessID | None = None,
        order_id: Annotated[int | None, Query(ge=1, le=2**63 - 1)] = None,
    ) -> list[Posting]:
        return service.postings(p, ref, after or "", order_id)

    @api.post("/finance/books/{ref}/orders/{order_id}/adjustments")
    def propose(
        p: Caller, ref: BusinessID, order_id: Order, key: IdempotencyKey, body: ProposeAdjustment
    ) -> CommandResult:
        return service.propose(p, ref, order_id, key, body)

    @api.get("/finance/books/{ref}/adjustments")
    def adjustments(
        p: Caller, ref: BusinessID, after: BusinessID | None = None
    ) -> list[Adjustment]:
        return service.adjustments(p, ref, after or "")

    @api.post("/finance/books/{ref}/adjustments/{proposal}/decisions")
    def decide(
        p: Caller, ref: BusinessID, proposal: BusinessID, key: IdempotencyKey, body: Decision
    ) -> CommandResult:
        return service.decide(p, ref, proposal, key, body)

    @api.post("/finance/books/{ref}/close")
    def close(p: Caller, ref: BusinessID, key: IdempotencyKey, body: ClosePeriod) -> CommandResult:
        return service.close(p, ref, key, body)

    @api.get("/finance/books/{ref}/closings/{revision}")
    def closing(p: Caller, ref: BusinessID, revision: Revision) -> Closing:
        return service.closing(p, ref, revision)

    @api.post("/finance/books/{ref}/reopenings")
    def reopen(
        p: Caller, ref: BusinessID, key: IdempotencyKey, body: ReopenPeriod
    ) -> CommandResult:
        return service.reopen(p, ref, key, body)

    @api.get("/finance/books/{ref}/reopenings")
    def reopenings(p: Caller, ref: BusinessID, after: BusinessID | None = None) -> list[Reopening]:
        return service.reopenings(p, ref, after or "")

    @api.post("/finance/books/{ref}/reopenings/{proposal}/decisions")
    def review_reopen(
        p: Caller, ref: BusinessID, proposal: BusinessID, key: IdempotencyKey, body: Decision
    ) -> CommandResult:
        return service.review_reopen(p, ref, proposal, key, body)

    return api
