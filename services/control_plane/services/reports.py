"""Immutable financial facts, personal dispute records and version-checked adjudication."""

import asyncio
from collections.abc import Callable
from typing import TypeVar

from services.control_plane.repositories.errors import EntityConflictError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.jobs import Effect, Job
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.report_rules import RuleWindow
from services.control_plane.schemas.reports import (
    Candidate,
    DisputeInput,
    Edition,
    Month,
    Proposal,
    Report,
    Review,
    ReviewEvidence,
    Submission,
    Ticket,
    TicketView,
    VersionCheck,
)
from services.control_plane.schemas.workflow import CommandResult
from services.control_plane.services.capacity import Capacity
from services.control_plane.services.commands import command, has_receipt, tenant
from services.control_plane.services.errors import AuthorizationDeniedError, ScopeValidationError
from services.control_plane.services.jobs import enqueue
from services.control_plane.services.report_gateway import (
    ReportClients,
    evidence_digest,
    fetch_evidence,
    load_facts,
)
from services.control_plane.services.report_rules import scheduled, verify_rule
from services.control_plane.services.report_schedule import published
from services.control_plane.services.report_sources import (
    Authorization,
    StaleReport,
    authorize,
    fence_scope,
    guarded,
    report_scope,
    require_current,
)
from services.control_plane.services.report_work import notify_subscribers, subscriber_id
from services.control_plane.services.transactions import Factory, account_key, audit, identity

T = TypeVar("T")
PUBLISHER = "report-publisher"
HANDLER = "report-handler"
REVIEWER = "report-reviewer"


def _role(p: Principal, role: str) -> None:
    tenant(p)
    if role not in p.roles:
        raise AuthorizationDeniedError


def _never(_: str) -> VersionedRecord:
    raise StaleReport


def _actor(tx: Tx, p: Principal, row: Ticket, role: str) -> str:
    _role(p, role)
    actor = account_key(p)
    if tx.records.find(Submission, subscriber_id(row.record_id, actor)):
        raise AuthorizationDeniedError
    if role == REVIEWER and actor == row.handler:
        raise AuthorizationDeniedError
    if role == PUBLISHER and actor in (row.handler, row.reviewer):
        raise AuthorizationDeniedError
    return actor


def _view(row: Ticket) -> TicketView:
    return TicketView.model_validate(row.model_dump(include=set(TicketView.model_fields)))


def _expect(row: Ticket, body: VersionCheck, state: str) -> None:
    if row.state != state or row.version != body.expected_version:
        raise EntityConflictError


class ReportService:
    def __init__(self, factory: Factory, clients: ReportClients) -> None:
        self.factory = factory
        self.clients = clients
        self.readers = Capacity(4)
        self.writers = Capacity(4)

    def _read(self, operation: Callable[[Tx], T]) -> T:
        with self.readers.admit():
            return guarded(self.factory, operation)

    def _write(self, operation: Callable[[Tx], T]) -> T:
        with self.writers.admit():
            return guarded(self.factory, operation)

    async def publish(self, p: Principal, key: str, month: Month) -> CommandResult:
        _role(p, PUBLISHER)
        values = month.model_dump(mode="json")
        report_id = identity(tenant(p), values)

        def prepare(tx: Tx) -> tuple[Authorization, RuleWindow | None] | CommandResult:
            grant = authorize(tx, p, month)
            if has_receipt(tx, p, "report_publish", key):
                return command(tx, p, "report_publish", key, values, (month.domain_id,), _never)
            if tx.records.find(Report, report_id):
                raise EntityConflictError
            return grant, scheduled(tx, p, month, grant)

        prepared = await asyncio.to_thread(self._write, prepare)
        if isinstance(prepared, CommandResult):
            return prepared
        initial, rule = prepared
        totals, trace = await load_facts(self.clients, p, initial)
        checked = await verify_rule(self.clients, p, initial, rule) if rule else None

        def write(tx: Tx) -> CommandResult:
            current = authorize(tx, p, month)
            if current != initial or scheduled(tx, p, month, current) != rule:
                raise StaleReport

            def create(_: str) -> Report:
                report = Report(
                    record_id=report_id,
                    tenant=tenant(p),
                    domain_id=month.domain_id,
                    month=month,
                    current_id=identity(report_id, 1),
                )
                fence_scope(tx, report, current)
                first = Edition(
                    record_id=report.current_id,
                    report_id=report_id,
                    sequence=1,
                    source=current.source,
                    totals=totals,
                    basis="NET" if rule else "GROSS",
                    rule_id=rule.record_id if rule else "",
                    proof=checked.stamp if checked else None,
                    amount_cents=totals.net if rule else totals.gross,
                    published_at=tx.records.now(),
                    published_by=account_key(p),
                    sql_trace=trace,
                )
                tx.records.add(report)
                tx.records.add(first)
                published(tx, report, first)
                return report

            return command(tx, p, "report_publish", key, values, (month.domain_id,), create)

        return await asyncio.to_thread(self._write, write)

    async def refresh(self, p: Principal, ref: str, key: str, body: VersionCheck) -> CommandResult:
        """Reissue an unchanged metric on a newly published batch, retaining approved basis."""
        _role(p, PUBLISHER)
        payload = (ref, body.model_dump())

        def prepare(tx: Tx) -> CommandResult | tuple[Authorization, Edition]:
            report, base, live = report_scope(tx, p, ref)
            if has_receipt(tx, p, "report_refresh", key):
                return command(tx, p, "report_refresh", key, payload, (report.domain_id,), _never)
            if (
                body.expected_version != report.version
                or live.source.batch_id == base.source.batch_id
                or live.source.metric_digest != base.source.metric_digest
            ):
                raise StaleReport
            return live, base

        prepared = await asyncio.to_thread(self._write, prepare)
        if isinstance(prepared, CommandResult):
            return prepared
        initial, old = prepared
        totals, trace = await load_facts(self.clients, p, initial)
        proof = old.proof
        if proof:
            current = await fetch_evidence(self.clients, p, initial.metric)
            if current.digest != evidence_digest(proof):
                raise StaleReport
            proof = current.stamp

        def write(tx: Tx) -> CommandResult:
            report, base, live = report_scope(tx, p, ref)

            def update(_: str) -> Report:
                if base != old or live != initial or report.version != body.expected_version:
                    raise StaleReport
                fence_scope(tx, report, live)
                successor = report.advance(current_id=identity(ref, report.version + 1))
                edition = Edition(
                    record_id=successor.current_id,
                    report_id=ref,
                    sequence=successor.version,
                    source=live.source,
                    totals=totals,
                    basis=base.basis,
                    amount_cents=totals.net if base.basis == "NET" else totals.gross,
                    published_at=tx.records.now(),
                    published_by=account_key(p),
                    sql_trace=trace,
                    correction_id=base.correction_id,
                    rule_id=base.rule_id,
                    proof=proof,
                )
                tx.records.add(edition)
                tx.records.save(successor)
                published(tx, successor, edition)
                _retire_siblings(tx, base)
                return successor

            return command(tx, p, "report_refresh", key, payload, (report.domain_id,), update)

        return await asyncio.to_thread(self._write, write)

    def by_month(self, p: Principal, month: Month) -> Edition:
        return self.read(p, identity(tenant(p), month.model_dump(mode="json")))

    def read(self, p: Principal, ref: str, version: int | None = None) -> Edition:
        def get(tx: Tx) -> Edition:
            report, edition, grant = report_scope(
                tx, p, ref, identity(ref, version) if version is not None else None
            )
            audit(tx, p, "report_read", (report.domain_id,))
            fence_scope(tx, report, grant)
            return edition

        return self._read(get)

    def dispute(
        self, p: Principal, ref: str, version: int, key: str, body: DisputeInput
    ) -> CommandResult:
        def write(tx: Tx) -> CommandResult:
            report, base, live = report_scope(tx, p, ref, identity(ref, version))
            owner = account_key(p)

            def submit(unique: str) -> Ticket:
                require_current(report, base, live)
                if body.reason_code == "REFUND_NOT_DEDUCTED":
                    if base.basis != "GROSS" or not base.totals.refund:
                        raise EntityConflictError
                    merge = identity(
                        base.record_id, base.source.scope, base.source.metric_id, body.reason_code
                    )
                else:
                    merge = identity(unique, owner)
                matches = tx.records.page(Ticket, {"merge_key": merge}, limit=2)
                if matches:
                    # Hold the ticket until this immutable submission commits. No late
                    # insert may fall behind a terminal fan-out cursor.
                    row = tx.records.shared(Ticket, matches[0].record_id)
                    if (
                        len(matches) != 1
                        or row.edition_id != base.record_id
                        or row.state not in ("OPEN", "WORKING", "REVIEW")
                    ):
                        raise EntityConflictError
                    if owner in (row.handler, row.reviewer):
                        raise AuthorizationDeniedError
                else:
                    row = Ticket(
                        record_id=unique,
                        report_id=ref,
                        tenant=report.tenant,
                        domain_id=report.domain_id,
                        edition_id=base.record_id,
                        reason_code=body.reason_code,
                        merge_key=merge,
                        opened_at=tx.records.now(),
                    )
                    tx.records.add(row)
                sub = Submission(
                    record_id=subscriber_id(row.record_id, owner),
                    owner=owner,
                    ticket_id=row.record_id,
                    detail=body.detail,
                    evidence_ref=body.evidence_ref,
                    submitted_at=tx.records.now(),
                )
                tx.records.add(sub)
                return row

            return command(
                tx,
                p,
                "report_dispute",
                key,
                (ref, version, body.model_dump()),
                (report.domain_id,),
                submit,
            )

        return self._write(write)

    def ticket(self, p: Principal, ref: str) -> TicketView:
        def get(tx: Tx) -> TicketView:
            row = tx.records.get(Ticket, ref)
            report_scope(tx, p, row.report_id, row.edition_id)
            if not {HANDLER, REVIEWER, PUBLISHER}.intersection(p.roles) and not tx.records.find(
                Submission, subscriber_id(ref, account_key(p))
            ):
                raise AuthorizationDeniedError
            return _view(row)

        return self._read(get)

    def mine(self, p: Principal, ref: str) -> Submission:
        def get(tx: Tx) -> Submission:
            row = tx.records.get(Ticket, ref)
            report_scope(tx, p, row.report_id, row.edition_id)
            return tx.records.get(Submission, subscriber_id(ref, account_key(p)))

        return self._read(get)

    def queue(
        self, p: Principal, report_id: str, state: str, after: str = ""
    ) -> tuple[TicketView, ...]:
        def get(tx: Tx) -> tuple[TicketView, ...]:
            if not {HANDLER, REVIEWER, PUBLISHER}.intersection(p.roles):
                raise AuthorizationDeniedError
            report, base, _ = report_scope(tx, p, report_id)
            rows = tx.records.page(
                Ticket,
                {
                    "tenant": report.tenant,
                    "report_id": report_id,
                    "state": state,
                    "edition_id": base.record_id,
                },
                after=after,
            )
            return tuple(_view(row) for row in rows)

        return self._read(get)

    def handle(
        self, p: Principal, ref: str, key: str, body: VersionCheck | Proposal
    ) -> CommandResult:
        def write(tx: Tx) -> CommandResult:
            row = tx.records.get(Ticket, ref)
            actor = _actor(tx, p, row, HANDLER)
            report, base, live = report_scope(tx, p, row.report_id, row.edition_id)

            def change(_: str) -> Ticket:
                require_current(report, base, live)
                if isinstance(body, Proposal):
                    _expect(row, body, "WORKING")
                    if row.handler != actor:
                        raise AuthorizationDeniedError
                    if (
                        body.recommendation == "DEDUCT_REFUND"
                        and row.reason_code != "REFUND_NOT_DEDUCTED"
                    ):
                        raise ScopeValidationError
                    updated = row.advance(
                        state="REVIEW",
                        recommendation=body.recommendation,
                        proposal_reason=body.reason,
                    )
                else:
                    _expect(row, body, "OPEN")
                    updated = row.advance(state="WORKING", handler=actor)
                tx.records.save(updated)
                return updated

            action = "dispute_propose" if isinstance(body, Proposal) else "dispute_claim"
            return command(
                tx, p, action, key, (ref, body.model_dump()), (report.domain_id,), change
            )

        return self._write(write)

    async def evidence(self, p: Principal, ref: str) -> ReviewEvidence:
        def inspect(tx: Tx) -> Authorization:
            row = tx.records.get(Ticket, ref)
            _actor(tx, p, row, REVIEWER)
            if row.state != "REVIEW":
                raise EntityConflictError
            report, base, live = report_scope(tx, p, row.report_id, row.edition_id)
            require_current(report, base, live)
            return live

        before = await asyncio.to_thread(self._read, inspect)
        evidence = await fetch_evidence(self.clients, p, before.metric)
        if before != await asyncio.to_thread(self._read, inspect):
            raise StaleReport
        return evidence

    async def decide(
        self, p: Principal, ref: str, key: str, body: Review | VersionCheck
    ) -> CommandResult:
        review = isinstance(body, Review)
        role = REVIEWER if review else PUBLISHER
        action = "dispute_decide" if review else "dispute_release"
        payload = (ref, body.model_dump())

        def prepare(tx: Tx) -> CommandResult | tuple[Authorization, bool]:
            row = tx.records.get(Ticket, ref)
            _actor(tx, p, row, role)
            report, base, live = report_scope(tx, p, row.report_id, row.edition_id)
            if has_receipt(tx, p, action, key):
                return command(tx, p, action, key, payload, (row.domain_id,), _never)
            require_current(report, base, live)
            _expect(row, body, "REVIEW" if review else "READY")
            needed = not isinstance(body, Review) or body.verdict == "APPROVE"
            if (
                isinstance(body, Review)
                and body.verdict == "APPROVE"
                and row.recommendation == "KEEP_GROSS"
            ):
                if base.basis != "GROSS" or body.evidence_digest is not None:
                    raise ScopeValidationError
                needed = False
            if needed and row.recommendation != "DEDUCT_REFUND":
                raise ScopeValidationError
            return live, needed

        prepared = await asyncio.to_thread(self._write, prepare)
        if isinstance(prepared, CommandResult):
            return prepared
        initial, needed = prepared
        evidence = await fetch_evidence(self.clients, p, initial.metric) if needed else None

        def write(tx: Tx) -> CommandResult:
            row = tx.records.get(Ticket, ref)
            actor = _actor(tx, p, row, role)
            report, base, live = report_scope(tx, p, row.report_id, row.edition_id)

            def apply(_: str) -> Ticket:
                require_current(report, base, live)
                if live != initial:
                    raise StaleReport
                fence_scope(tx, report, live)
                if isinstance(body, Review):
                    _expect(row, body, "REVIEW")
                    if body.verdict == "REJECT" or row.recommendation == "KEEP_GROSS":
                        updated = row.advance(
                            state="REJECTED" if body.verdict == "REJECT" else "CONFIRMED",
                            merge_key="",
                            reviewer=actor,
                            decision_reason=body.reason,
                        )
                    else:
                        if not evidence or evidence.digest != body.evidence_digest:
                            raise StaleReport
                        job = enqueue(
                            tx,
                            "REPORT_RECOMPUTE",
                            row.tenant,
                            actor,
                            row.domain_id,
                            ref,
                            row.version + 1,
                        )
                        updated = row.advance(
                            state="QUEUED",
                            reviewer=actor,
                            decision_reason=body.reason,
                            job_id=job.record_id,
                            proof=evidence.stamp,
                        )
                else:
                    _expect(row, body, "READY")
                    if (
                        not evidence
                        or not row.proof
                        or evidence_digest(row.proof) != evidence.digest
                    ):
                        raise StaleReport
                    updated = _activate(tx, report, base, row, actor)
                tx.records.save(updated)
                if updated.state in ("RESOLVED", "REJECTED", "CONFIRMED"):
                    notify_subscribers(tx, updated)
                fence_scope(tx, report, live)
                return updated

            return command(tx, p, action, key, payload, (row.domain_id,), apply)

        return await asyncio.to_thread(self._write, write)


def _activate(tx: Tx, report: Report, base: Edition, row: Ticket, publisher: str) -> Ticket:
    job = tx.records.get(Job, row.job_id)
    candidate = tx.records.get(Candidate, job.record_id)
    effect = tx.records.get(Effect, job.record_id)
    if (
        job.state != "SUCCEEDED"
        or job.fence != effect.fence
        or effect.result_id != candidate.record_id
        or candidate.edition_id != base.record_id
        or candidate.ticket_id != row.record_id
        or job.subject != row.record_id
        or job.kind != "REPORT_RECOMPUTE"
        or candidate.amount_cents != base.totals.net
        or base.basis != "GROSS"
    ):
        raise StaleReport
    next_id = identity(report.record_id, report.version + 1)
    edition = Edition(
        record_id=next_id,
        report_id=report.record_id,
        sequence=report.version + 1,
        source=base.source,
        totals=base.totals,
        basis="NET",
        amount_cents=candidate.amount_cents,
        published_at=tx.records.now(),
        published_by=publisher,
        sql_trace=base.sql_trace,
        correction_id=row.record_id,
        proof=row.proof,
    )
    tx.records.add(edition)
    successor = report.advance(current_id=next_id)
    tx.records.save(successor)
    published(tx, successor, edition)
    _retire_siblings(tx, base, row.record_id)
    return row.advance(state="RESOLVED", merge_key="", replacement_id=next_id)


def _retire_siblings(tx: Tx, base: Edition, winner: str = "") -> None:
    after = ""
    while True:
        rows = tx.records.page(
            Ticket, {"report_id": base.report_id, "edition_id": base.record_id}, after=after
        )
        for row in rows:
            if row.record_id != winner and row.state in (
                "OPEN",
                "WORKING",
                "REVIEW",
                "QUEUED",
                "READY",
            ):
                closed = row.advance(state="STALE", merge_key="")
                tx.records.save(closed)
                notify_subscribers(tx, closed)
        if len(rows) < 100:
            break
        after = rows[-1].record_id
