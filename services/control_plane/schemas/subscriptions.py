"""Calendar preferences, series subscriptions and internal delivery references."""

from typing import Literal, Self

from pydantic import AwareDatetime, Field, model_validator

from services.control_plane.schemas.contracts import (
    DomainSlug,
    FrozenContractModel,
    NonBlankStr,
)
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.reports import Edition, Month, VersionCheck
from services.control_plane.schemas.workflow import BusinessID

Frequency = Literal["PUBLISHED", "DAILY", "WEEKLY", "MONTHLY"]
SubscriptionState = Literal["ACTIVE", "PAUSED", "CANCELLED", "SUSPENDED"]


class Schedule(FrozenContractModel):
    frequency: Frequency
    timezone: Literal["Asia/Shanghai", "UTC", "America/New_York", "Europe/London"] = "Asia/Shanghai"
    minute_of_day: int | None = Field(default=None, ge=0, le=1439, strict=True)
    day: int | None = Field(default=None, ge=1, le=31, strict=True)

    @model_validator(mode="after")
    def check_calendar(self) -> Self:
        if (self.frequency == "PUBLISHED") != (self.minute_of_day is None):
            raise ValueError("Calendar delivery requires a local time")
        if (self.frequency in ("WEEKLY", "MONTHLY")) != (self.day is not None):
            raise ValueError("Specify a day for weekly or monthly delivery")
        if self.frequency == "WEEKLY" and self.day is not None and self.day > 7:
            raise ValueError("Use ISO weekdays")
        return self


class ChangeSubscription(VersionCheck):
    action: Literal["PAUSE", "RESUME", "RESCHEDULE", "CANCEL"]
    schedule: Schedule | None = None

    @model_validator(mode="after")
    def check_action(self) -> Self:
        if (self.action == "RESCHEDULE") != (self.schedule is not None):
            raise ValueError("Only rescheduling accepts a schedule")
        return self


class ReportSeries(VersionedRecord):
    table = "report_series"
    latest_report: BusinessID
    latest_period: str = Field(pattern="^20[0-9]{2}-(0[1-9]|1[0-2])$")


class Subscription(VersionedRecord):
    table = "report_subscriptions"
    json_fields = ("schedule",)
    owner: BusinessID
    tenant: BusinessID
    domain_id: DomainSlug
    series: NonBlankStr
    anchor: BusinessID
    authority_version: int = Field(ge=1)
    start_after: int = Field(ge=1)
    schedule: Schedule
    frequency: Frequency
    state: SubscriptionState = "ACTIVE"
    changed_at: AwareDatetime

    @model_validator(mode="after")
    def consistent(self) -> Self:
        if self.schedule.frequency != self.frequency:
            raise ValueError("Inconsistent delivery channel")
        return self


class Alarm(VersionedRecord):
    table = "subscription_alarms"
    state: Literal["WAITING", "STOPPED"]
    ready_at: AwareDatetime
    last_job: str = ""


class Fanout(VersionedRecord):
    table = "report_fanouts"
    series: NonBlankStr
    sequence: int = Field(ge=1)
    state: Literal["WAITING", "DONE"] = "WAITING"
    ready_at: AwareDatetime
    cursor: str = ""
    queued: int = Field(default=0, ge=0)


class Delivery(VersionedRecord):
    table = "report_deliveries"
    subscription_id: BusinessID
    authority_version: int = Field(ge=1)
    edition_id: BusinessID
    slot: NonBlankStr
    scheduled_at: AwareDatetime
    acknowledged: bool = False


class SubscriptionView(FrozenContractModel):
    record_id: BusinessID
    version: int
    anchor: BusinessID
    state: SubscriptionState
    schedule: Schedule
    next_at: AwareDatetime | None
    changed_at: AwareDatetime


class DeliveredReport(FrozenContractModel):
    record_id: BusinessID
    subscription_id: BusinessID
    scheduled_at: AwareDatetime
    delivered_at: AwareDatetime
    acknowledged: bool
    month: Month
    edition: Edition
    is_current: bool
