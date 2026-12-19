"""Date-bounded exceptions to the registered gross reporting basis."""

from typing import Literal, Self

from pydantic import AwareDatetime, Field, model_validator

from services.control_plane.schemas.finance import Period
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.reports import EvidenceStamp, VersionCheck
from services.control_plane.schemas.workflow import BusinessID, Reason


class RuleWindow(VersionedRecord):
    table = "report_rule_windows"
    json_fields = ("proof",)
    series: str
    report_id: BusinessID
    metric_digest: BusinessID
    asset_id: str
    supersedes: str = Field(default="", pattern="^([0-9a-f]{64})?$")
    starts: Period
    through: Period
    state: Literal["PROPOSED", "APPROVED", "REJECTED"] = "PROPOSED"
    reason: Reason
    proposer: BusinessID
    reviewer: str = ""
    decision: str = ""
    proof: EvidenceStamp | None = None
    created_at: AwareDatetime

    @model_validator(mode="after")
    def valid(self) -> Self:
        if (
            self.starts > self.through
            or (self.state == "APPROVED") != (self.proof is not None)
            or self.reviewer == self.proposer
            or bool(self.reviewer) != (self.state != "PROPOSED")
        ):
            raise ValueError("Invalid reporting rule")
        return self


class RuleSlot(VersionedRecord):
    table = "report_rule_slots"
    window_id: BusinessID


class ProposeRule(VersionCheck):
    supersedes: BusinessID | None = None
    starts: Period
    through: Period
    reason: Reason
