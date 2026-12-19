import pytest

from services.control_plane.repositories.errors import EntityConflictError
from services.control_plane.schemas.report_rules import ProposeRule
from services.control_plane.schemas.reports import Review
from services.control_plane.services.errors import AuthorizationDeniedError, ScopeValidationError
from services.control_plane.services.jobs import JobService
from services.control_plane.services.report_rules import RuleService, months
from services.control_plane.services.report_sources import StaleReport
from tests.stage10.fixtures import (
    CLAIM,
    EMPLOYEE,
    HANDLER,
    INPUT,
    MONTH,
    PROPOSE,
    PUBLISHER,
    REVIEWER,
    Scenario,
    scenario,
    staff,
)

SEPTEMBER = ProposeRule(
    expected_version=1, starts="2026-09", through="2026-09", reason="以后按实收净值考核"
)


def august(case: Scenario) -> str:
    return case.portal.call(
        case.service.publish,
        PUBLISHER,
        "august-report",
        MONTH.model_copy(update={"period": "2026-08"}),
    ).entity_id


def test_prospective_change_is_explicit_non_overlapping_and_evidence_bound() -> None:
    with scenario() as case:
        report = august(case)
        rules = RuleService(case.service.factory, case.service.clients)
        row = rules.propose(PUBLISHER, report, "finance-rule-a", SEPTEMBER)
        assert rules.propose(PUBLISHER, report, "finance-rule-a", SEPTEMBER).replayed
        same = staff("publisher", "report-reviewer")
        with pytest.raises(AuthorizationDeniedError):
            case.portal.call(rules.evidence, same, row.entity_id)
        snapshot = case.portal.call(rules.evidence, REVIEWER, row.entity_id)
        decision = Review(
            expected_version=1,
            verdict="APPROVE",
            reason="新制度扣除退款",
            evidence_digest=snapshot.digest,
        )
        with pytest.raises(AuthorizationDeniedError):
            case.portal.call(rules.review, same, row.entity_id, "invalid-review", decision)
        with pytest.raises(StaleReport):
            case.portal.call(
                rules.review,
                REVIEWER,
                row.entity_id,
                "wrong-revision",
                decision.model_copy(update={"evidence_digest": "1" * 64}),
            )
        case.portal.call(rules.review, REVIEWER, row.entity_id, "commit-review", decision)
        calls = case.docs.calls
        assert case.portal.call(
            rules.review, REVIEWER, row.entity_id, "commit-review", decision
        ).replayed
        assert case.docs.calls == calls
        overlap = rules.propose(
            PUBLISHER, report, "finance-rule-b", SEPTEMBER.model_copy(update={"through": "2026-11"})
        )
        with pytest.raises(EntityConflictError):
            case.portal.call(rules.review, REVIEWER, overlap.entity_id, "second-approval", decision)
        case.docs.item["content_hash"] = "c" * 64
        with pytest.raises(StaleReport):
            case.publish()
        case.docs.item["content_hash"] = "d" * 64
        next_ref = case.publish()
        later = case.service.read(EMPLOYEE, next_ref)
        assert later.rule_id == row.entity_id and later.proof and not later.correction_id
        assert (later.amount_cents, later.sequence, later.basis) == (18000, 1, "NET")
        assert case.service.read(EMPLOYEE, report).amount_cents == 15000
        with pytest.raises(StaleReport):
            rules.propose(PUBLISHER, report, "back-date", SEPTEMBER)
        assert rules.get(PUBLISHER, overlap.entity_id).state == "PROPOSED"
        rejected = Review(expected_version=1, verdict="REJECT", reason="审批时间段重叠")
        case.portal.call(rules.review, REVIEWER, overlap.entity_id, "dismiss-overlap", rejected)
        assert rules.get(PUBLISHER, overlap.entity_id).state == "REJECTED"
        rules.propose(
            PUBLISHER,
            report,
            "next-window",
            SEPTEMBER.model_copy(update={"starts": "2026-10", "through": "2026-11"}),
        )


def test_new_proof_can_only_amend_the_still_active_months_it_references() -> None:
    with scenario() as case:
        report = august(case)
        rules = RuleService(case.service.factory, case.service.clients)

        def approve(uid: str) -> None:
            observed = case.portal.call(rules.evidence, REVIEWER, uid)
            decision = Review(
                expected_version=1,
                verdict="APPROVE",
                reason="复核修订内容",
                evidence_digest=observed.digest,
            )
            case.portal.call(rules.review, REVIEWER, uid, "accept-" + uid, decision)

        first = rules.propose(PUBLISHER, report, "proposal-a", SEPTEMBER).entity_id
        approve(first)
        original = rules.get(REVIEWER, first)
        case.docs.item["content_hash"] = "b" * 64
        with pytest.raises(StaleReport):
            case.publish()
        updated = SEPTEMBER.model_copy(update={"supersedes": first})
        second = rules.propose(PUBLISHER, report, "amendment-a", updated).entity_id
        third = rules.propose(PUBLISHER, report, "amendment-b", updated).entity_id
        approve(second)
        with pytest.raises(EntityConflictError):
            approve(third)
        assert rules.get(REVIEWER, first) == original
        assert len(rules.list_for_report(REVIEWER, report)) == 3
        assert case.service.read(EMPLOYEE, case.publish()).rule_id == second
        with pytest.raises(StaleReport):
            rules.propose(
                PUBLISHER, report, "too-late", updated.model_copy(update={"supersedes": second})
            )


def test_single_correction_does_not_change_other_months() -> None:
    with scenario() as case:
        ref = august(case)
        ticket = case.prepare(ref)
        case.accept(ticket)
        assert JobService(case.service.factory).tick()
        case.release(ticket)
        previous = case.service.read(EMPLOYEE, ref)
        assert previous.amount_cents == 13000 and previous.correction_id and not previous.rule_id
        assert case.service.read(EMPLOYEE, case.publish()).amount_cents == 20000


def test_unchanged_amount_has_a_distinct_decision_and_frozen_notifications() -> None:
    with scenario() as case:
        svc = case.service
        report = case.publish()
        ref = svc.dispute(EMPLOYEE, report, 1, "submit-original", INPUT).entity_id
        svc.handle(HANDLER, ref, "claim-original", CLAIM)
        svc.handle(
            HANDLER,
            ref,
            "retain-original",
            PROPOSE.model_copy(update={"recommendation": "KEEP_GROSS"}),
        )
        approved = Review(expected_version=3, verdict="APPROVE", reason="复核确认本期仍按毛额展示")
        with pytest.raises(ScopeValidationError):
            case.portal.call(
                svc.decide,
                REVIEWER,
                ref,
                "cannot-deduct",
                approved.model_copy(update={"evidence_digest": "b" * 64}),
            )
        case.portal.call(svc.decide, REVIEWER, ref, "review-original", approved)
        assert svc.ticket(EMPLOYEE, ref).state == "CONFIRMED"
        assert svc.read(EMPLOYEE, report).sequence == 1
        jobs = JobService(svc.factory)
        assert jobs.tick() and not jobs.tick()
        assert len(jobs.inbox(EMPLOYEE, "sales")) == 1 and case.docs.calls == 0


def test_window_bounds_cross_the_new_year_and_reject_unbounded_slots() -> None:
    assert [m.period for m in months(MONTH, "2026-12", "2027-01")] == ["2026-12", "2027-01"]
    assert len(months(MONTH, "2026-01", "2028-12")) == 36
    with pytest.raises(ScopeValidationError):
        months(MONTH, "2026-01", "2029-01")
    with pytest.raises(ScopeValidationError):
        months(MONTH, "2026-10", "2026-09")
