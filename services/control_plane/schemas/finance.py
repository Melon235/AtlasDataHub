"""CNY settlement contracts. Sales facts come exclusively from a governed export."""

from typing import Annotated, Literal, Self

from pydantic import AwareDatetime, Field, model_validator

from services.control_plane.schemas.contracts import DomainSlug, FrozenContractModel
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.reports import Month, VersionCheck
from services.control_plane.schemas.workflow import BusinessID, Reason

Cents = Annotated[int, Field(strict=True, ge=0, le=10**16)]
Signed = Annotated[int, Field(strict=True, ge=-(10**16), le=10**16)]
OrderKey = Annotated[int, Field(strict=True, gt=0, le=2**63 - 1)]
Period = Annotated[str, Field(pattern=r"^20[0-9]{2}-(0[1-9]|1[0-2])$")]
Source = Literal["ERP", "BANK"]
ItemState = Literal["MATCHED", "OPEN", "PROPOSED", "ADJUSTED"]
Difference = Literal[
    "NONE",
    "MISSING_SETTLEMENT",
    "MISSING_ORDER",
    "DUPLICATE_PAYMENT",
    "PAYMENT_AMOUNT",
    "REFUND_AMOUNT",
    "EXCESS_REFUND",
]
Side = Literal["SALES", "SETTLEMENT"]
Verdict = Literal["APPROVE", "REJECT"]


class StartBook(FrozenContractModel):
    export_id: BusinessID


class LoadOrders(VersionCheck):
    export_id: BusinessID


class Payment(FrozenContractModel):
    event_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,72}$")
    order_id: OrderKey
    kind: Literal["PAYMENT", "REFUND"]
    amount_cents: Cents = Field(gt=0)
    occurred_at: AwareDatetime


class SettlementBatch(FrozenContractModel):
    source: Source
    entries: tuple[Payment, ...] = Field(min_length=1, max_length=200)


class DeliveryHead(FrozenContractModel):
    source: Source
    delivery_id: BusinessID
    revision: int = Field(ge=1)
    digest: BusinessID


class Book(VersionedRecord):
    # One governed report per tenant, region, period and metric.
    table = "finance_books"
    json_fields = ("month", "required_sources", "deliveries")
    # Empty sources identify pre-migration books and historical snapshots only.
    required_sources: tuple[Source, ...] = Field(default=(), max_length=2)
    deliveries: tuple[DeliveryHead, ...] = Field(default=(), max_length=2)
    tenant: BusinessID
    domain_id: DomainSlug
    month: Month
    edition_id: BusinessID
    importer: BusinessID
    digest: BusinessID
    export_id: BusinessID
    created_at: AwareDatetime
    state: Literal["LOADING", "RESETTING", "OPEN", "CLOSED"] = "LOADING"
    pages: int = Field(ge=0, default=0)
    last_order_id: int = Field(ge=0, default=0)
    orders: int = Field(ge=0, default=0)
    gross: Cents = 0
    refunds: Cents = 0
    payments: Cents = 0
    returned: Cents = 0
    events: int = Field(ge=0, default=0)
    unresolved: int = Field(ge=0, default=0)
    adjusted: int = Field(ge=0, default=0)
    sales_delta: Signed = 0
    cash_delta: Signed = 0
    revision: int = Field(ge=0, default=0)
    closing_id: str = ""
    late_refunds: Cents = 0
    reopen_id: str = ""

    @model_validator(mode="after")
    def valid_balance(self) -> Self:
        sources = {h.source for h in self.deliveries}
        if (
            len(sources) != len(self.deliveries)
            or len(set(self.required_sources)) != len(self.required_sources)
            or not sources.issubset(self.required_sources)
            or (self.state == "CLOSED" and sources != set(self.required_sources))
        ):
            raise ValueError("Invalid delivery sources")
        if self.domain_id != self.month.domain_id or self.gross < self.refunds:
            raise ValueError("Invalid book scope or sales totals")
        if self.state == "CLOSED" and (
            not self.closing_id
            or self.unresolved
            or not self.events
            or self.gross - self.refunds + self.sales_delta
            != self.payments - self.returned + self.cash_delta
        ):
            raise ValueError("Unbalanced close")
        if self.state != "CLOSED" and (self.late_refunds or self.reopen_id):
            raise ValueError("Invalid close boundary")
        return self


class Position(VersionedRecord):
    table = "finance_positions"
    book_id: BusinessID
    order_id: OrderKey
    has_sale: bool
    gross: Cents
    refunds: Cents
    payments: Cents = 0
    returned: Cents = 0
    payment_count: int = Field(ge=0, default=0)
    late_refunds: Cents = 0
    difference: Difference
    state: ItemState = "OPEN"
    adjustment_id: str = ""
    sales_delta: Signed = 0
    cash_delta: Signed = 0

    @model_validator(mode="after")
    def coherent(self) -> Self:
        if (self.state == "MATCHED") != (self.difference == "NONE"):
            raise ValueError("Invalid match")
        if bool(self.adjustment_id) != (self.state in ("PROPOSED", "ADJUSTED")):
            raise ValueError("Missing adjustment reference")
        if self.state != "ADJUSTED" and (self.sales_delta or self.cash_delta):
            raise ValueError("Unapproved adjustment")
        if self.state in ("MATCHED", "ADJUSTED") and (
            self.gross - self.refunds + self.sales_delta
            != self.payments - self.returned + self.cash_delta
        ):
            raise ValueError("Unbalanced order")
        return self


class Operator(VersionedRecord):
    table = "finance_operators"
    book_id: BusinessID
    actor: BusinessID


class Posting(VersionedRecord):
    table = "finance_postings"
    json_fields = ("entry",)
    tenant: BusinessID
    source: Source
    book_id: BusinessID
    position_id: BusinessID
    destination: BusinessID
    period: Period
    entry: Payment
    actor: BusinessID
    posted_at: AwareDatetime


class Carry(VersionedRecord):
    """A destination bucket can exist before next month's report is published."""

    table = "finance_carry"
    tenant: BusinessID
    source_book: BusinessID
    period: Period
    amount: Cents
    events: int = Field(gt=0)


class ProposeAdjustment(VersionCheck):
    accept: Side
    reason: Reason


class Decision(VersionCheck):
    verdict: Verdict
    reason: Reason


class Adjustment(VersionedRecord):
    table = "finance_adjustments"
    json_fields = ("snapshot",)
    snapshot: Position
    book_id: BusinessID
    position_id: BusinessID
    position_version: int = Field(ge=1)
    order_id: OrderKey
    difference: Difference
    accept: Side
    sales_delta: Signed
    cash_delta: Signed
    proposer: BusinessID
    reason: Reason
    created_at: AwareDatetime
    state: Literal["PROPOSED", "APPROVED", "REJECTED", "SUPERSEDED"] = "PROPOSED"
    reviewer: str = ""
    decision: str = ""

    @model_validator(mode="after")
    def points_to_original(self) -> Self:
        row = self.snapshot
        if (
            self.position_id != row.record_id
            or self.position_version != row.version + 1
            or self.book_id != row.book_id
            or self.order_id != row.order_id
            or row.state != "OPEN"
            or self.difference != row.difference
            or self.proposer == self.reviewer
            or bool(self.reviewer) != (self.state in ("APPROVED", "REJECTED"))
        ):
            raise ValueError("Inconsistent adjustment history")
        return self


class BookView(FrozenContractModel):
    book: Book
    current_edition: BusinessID
    carry_cents: Cents
    carry_events: int
    expected_close_cents: Signed


class ClosePeriod(VersionCheck):
    expected_deliveries: tuple[BusinessID, ...] = Field(default=(), max_length=2)
    expected_edition: BusinessID
    current_edition: BusinessID
    expected_events: int = Field(ge=1, strict=True)
    expected_carry_events: int = Field(ge=0, strict=True)
    expected_cents: Signed
    reason: Reason


class Closing(VersionedRecord):
    table = "finance_closings"
    json_fields = ("snapshot",)
    book_id: BusinessID
    revision: int = Field(ge=1)
    snapshot: BookView
    actor: BusinessID
    reason: Reason
    closed_at: AwareDatetime
    previous: str
    rule_id: str


class ReopenPeriod(VersionCheck):
    reason: Reason


class Reopening(VersionedRecord):
    table = "finance_reopenings"
    book_id: BusinessID
    closing_id: BusinessID
    proposer: BusinessID
    reason: Reason
    created_at: AwareDatetime
    state: Literal["PENDING", "APPROVED", "REJECTED"] = "PENDING"
    reviewer: str = ""
    decision: str = ""
