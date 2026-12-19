"""Source declarations, immutable inbound parts and ordered posting receipts."""

from typing import Annotated, Literal, Self

from pydantic import AwareDatetime, Field, model_validator

from services.control_plane.schemas.contracts import FrozenContractModel
from services.control_plane.schemas.finance import Cents, Period, SettlementBatch, Source
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.reports import VersionCheck
from services.control_plane.schemas.workflow import BusinessID, Reason

MAX_PARTS = 20_000
Ordinal = Annotated[int, Field(strict=True, ge=1, le=MAX_PARTS)]
Count = Annotated[int, Field(strict=True, ge=0, le=MAX_PARTS * 200)]
Failure = Literal["", "SUSPENDED", "AUTHORITY", "CONFLICT", "INVALID_PART", "POLICY"]


class ControlTotals(FrozenContractModel):
    payments: Cents = 0
    returned: Cents = 0
    payment_count: Count = 0
    refund_count: Count = 0

    @property
    def events(self) -> int:
        return self.payment_count + self.refund_count

    def can_extend(self, prefix: Self, remaining_parts: int) -> bool:
        """A replacement can only append positive, bounded payments or refunds."""
        if not remaining_parts <= self.events - prefix.events <= remaining_parts * 200:
            return False
        for count, cents in (
            (self.payment_count - prefix.payment_count, self.payments - prefix.payments),
            (self.refund_count - prefix.refund_count, self.returned - prefix.returned),
        ):
            if count < 0 or cents < count or (not count and cents):
                return False
        return True

    @model_validator(mode="after")
    def valid(self) -> Self:
        for count, cents in (
            (self.payment_count, self.payments),
            (self.refund_count, self.returned),
        ):
            if bool(count) != bool(cents) or cents < count:
                raise ValueError("Inconsistent count and cents")
        return self


class Declaration(VersionCheck):
    source: Source
    period: Period
    edition_id: BusinessID
    revision: int = Field(strict=True, ge=1, le=1_000_000)
    previous: BusinessID | None = None
    reference: str = Field(pattern=r"^[A-Za-z0-9_-]{1,72}$")
    cutoff: AwareDatetime
    parts: int = Field(strict=True, ge=0, le=MAX_PARTS)
    expected: ControlTotals
    digest: BusinessID
    reason: Reason

    @model_validator(mode="after")
    def bounded(self) -> Self:
        if (self.revision == 1) != (self.previous is None):
            raise ValueError("Invalid manifest predecessor")
        if not self.parts <= self.expected.events <= self.parts * 200:
            raise ValueError("Invalid manifest size")
        return self


class Suspension(VersionCheck):
    reason: Reason


class Delivery(VersionedRecord):
    table = "finance_deliveries"
    json_fields = ("declaration", "posted")
    book_id: BusinessID
    tenant: BusinessID
    declaration: Declaration
    owner: BusinessID
    authority: int = Field(ge=1)
    ready_at: AwareDatetime
    created_at: AwareDatetime
    sealed_at: AwareDatetime | None = None
    state: Literal["RECEIVING", "READY", "BLOCKED", "POSTED", "SUPERSEDED"] = "RECEIVING"
    failure: Failure = ""
    suspended_by: BusinessID | None = None
    explanation: str = ""
    inherited: int = Field(ge=0, le=MAX_PARTS)
    processed: int = Field(ge=0, le=MAX_PARTS)
    posted: ControlTotals
    prefix: BusinessID

    @model_validator(mode="after")
    def valid(self) -> Self:
        d = self.declaration
        if not self.inherited <= self.processed <= d.parts:
            raise ValueError("Invalid posting cursor")
        if self.state in ("READY", "POSTED") and (self.sealed_at is None or self.failure):
            raise ValueError("Delivery not confirmed")
        if self.state == "POSTED" and (
            self.processed != d.parts or self.posted != d.expected or self.prefix != d.digest
        ):
            raise ValueError("Incomplete receipt")
        if self.state == "READY" and self.processed >= d.parts:
            raise ValueError("No outstanding work")
        if self.state == "BLOCKED" and not self.failure:
            raise ValueError("Missing reason")
        if self.state == "RECEIVING" and (self.sealed_at or self.processed != self.inherited):
            raise ValueError("Invalid receiving state")
        return self


class PartStamp(FrozenContractModel):
    ordinal: Ordinal
    digest: BusinessID
    totals: ControlTotals


class DeliveryPart(VersionedRecord):
    table = "finance_delivery_parts"
    json_fields = ("batch", "totals")
    delivery_id: BusinessID
    ordinal: Ordinal
    digest: BusinessID
    totals: ControlTotals
    sender: BusinessID
    authority: int = Field(ge=1)
    received_at: AwareDatetime
    batch: SettlementBatch = Field(repr=False)

    def stamp(self) -> PartStamp:
        return PartStamp(ordinal=self.ordinal, digest=self.digest, totals=self.totals)


class DeliveryPage(FrozenContractModel):
    delivery: Delivery
    first: Ordinal
    through: int = Field(ge=0, le=MAX_PARTS)
    missing: tuple[Ordinal, ...] = Field(max_length=200)
    received: tuple[PartStamp, ...] = Field(max_length=200)


class PostedPart(VersionedRecord):
    table = "finance_posted_parts"
    book_id: BusinessID
    source: Source
    ordinal: Ordinal
    delivery_id: BusinessID
    part_id: BusinessID
    book_version: int = Field(ge=1)
    prefix: BusinessID
    posted_at: AwareDatetime
