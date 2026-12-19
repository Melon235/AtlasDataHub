"""Versioned month-end reconciliation. All amount changes and receipts share a UoW."""

from collections.abc import Callable
from typing import TypeVar

from services.control_plane.repositories.errors import EntityConflictError, PersistenceError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import FrozenContractModel, Principal
from services.control_plane.schemas.finance import (
    Adjustment,
    Book,
    BookView,
    Carry,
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
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.reports import Report
from services.control_plane.schemas.workflow import CommandResult
from services.control_plane.services.commands import command
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.export_policy import ExportScope
from services.control_plane.services.finance_access import (
    CONTROLLER,
    MAKER,
    READERS,
    allow_synchronous,
    configured_sources,
    verify_delivery,
)
from services.control_plane.services.finance_access import (
    access as _access,
)
from services.control_plane.services.finance_access import (
    role as _role,
)
from services.control_plane.services.finance_ledger import (
    eligible_export,
    independent,
    load_page,
    mark_operator,
    post,
)
from services.control_plane.services.finance_math import (
    adjustment,
    balances,
    position_id,
    statement,
)
from services.control_plane.services.report_admission import ReportAdmission
from services.control_plane.services.report_sources import guarded
from services.control_plane.services.transactions import Factory, account_key, audit, identity

T = TypeVar("T")
Mutation = Callable[[Tx, Book, ExportScope, str, str], VersionedRecord]


def _view(tx: Tx, book: Book) -> BookView:
    carry = tx.records.find(Carry, book.record_id)
    if carry and (carry.tenant != book.tenant or carry.period != book.month.period):
        raise PersistenceError("Incorrect adjustment period")
    return statement(book, carry, tx.records.get(Report, book.record_id).current_id)


def _check(book: Book, version: int, state: str) -> None:
    if book.version != version or book.state != state:
        raise EntityConflictError


class FinanceService:
    def __init__(self, factory: Factory, cipher: Callable[[], ExportCipher]) -> None:
        self.factory = factory
        self.cipher = cipher
        self.admission = ReportAdmission(factory)
        self.required_sources = configured_sources()

    def start(self, p: Principal, key: str, body: StartBook) -> CommandResult:
        _role(p, {MAKER})

        def write(tx: Tx) -> CommandResult:
            file, scope = eligible_export(tx, p, body.export_id)
            report = scope.report

            def create(_: str) -> Book:
                row = Book(
                    record_id=report.record_id,
                    required_sources=self.required_sources,
                    tenant=report.tenant,
                    domain_id=report.domain_id,
                    edition_id=file.edition_id,
                    month=report.month,
                    importer=account_key(p),
                    digest=file.sha256,
                    export_id=body.export_id,
                    created_at=tx.records.now(),
                )
                tx.records.add(row)
                mark_operator(tx, row, row.importer)
                return row

            result = command(
                tx, p, "finance_start", key, body.model_dump(), (report.domain_id,), create
            )
            scope.confirm(tx)
            return result

        return self.admission.run(body.export_id, write)

    def _read(self, p: Principal, ref: str, action: str, fetch: Callable[[Tx, Book], T]) -> T:
        _role(p, READERS)

        def read(tx: Tx) -> T:
            book, grant = _access(tx, p, ref)
            result = fetch(tx, book)
            audit(tx, p, action, (book.domain_id,))
            grant.confirm(tx)
            return result

        return guarded(self.factory, read)

    def get(self, p: Principal, ref: str) -> BookView:
        return self._read(p, ref, "finance_balance", _view)

    def positions(
        self, p: Principal, ref: str, state: ItemState, after: str = ""
    ) -> list[Position]:
        return self._read(
            p,
            ref,
            "finance_positions",
            lambda tx, b: tx.records.page(
                Position, {"book_id": b.record_id, "state": state}, after=after
            ),
        )

    def order(self, p: Principal, ref: str, order_id: int) -> Position:
        def fetch(tx: Tx, b: Book) -> Position:
            row = tx.records.get(Position, position_id(b.record_id, order_id))
            if row.book_id != b.record_id or row.order_id != order_id:
                raise PersistenceError("Mismatched order")
            return row

        return self._read(p, ref, "finance_order", fetch)

    def postings(
        self, p: Principal, ref: str, after: str = "", order_id: int | None = None
    ) -> list[Posting]:
        filters = {"book_id": ref}
        if order_id is not None:
            filters["position_id"] = position_id(ref, order_id)
        return self._read(
            p,
            ref,
            "finance_postings",
            lambda tx, b: tx.records.page(Posting, filters, after=after),
        )

    def adjustments(self, p: Principal, ref: str, after: str = "") -> list[Adjustment]:
        return self._read(
            p,
            ref,
            "finance_adjustments",
            lambda tx, b: tx.records.page(Adjustment, {"book_id": b.record_id}, after=after),
        )

    def closing(self, p: Principal, ref: str, revision: int) -> Closing:
        return self._read(
            p,
            ref,
            "finance_history",
            lambda tx, b: tx.records.get(Closing, identity(b.record_id, revision)),
        )

    def reopenings(self, p: Principal, ref: str, after: str = "") -> list[Reopening]:
        return self._read(
            p,
            ref,
            "finance_reopenings",
            lambda tx, b: tx.records.page(Reopening, {"book_id": b.record_id}, after=after),
        )

    def _change(
        self,
        p: Principal,
        ref: str,
        key: str,
        body: FrozenContractModel,
        role: str,
        action: str,
        change: Mutation,
        subject: str = "",
    ) -> CommandResult:
        _role(p, {role})

        def write(tx: Tx) -> CommandResult:
            book, scope = _access(tx, p, ref)
            result = command(
                tx,
                p,
                action,
                key,
                (
                    ref,
                    subject,
                    body.model_dump(
                        mode="json",
                        exclude={"expected_deliveries"}
                        if isinstance(body, ClosePeriod) and not body.expected_deliveries
                        else set(),
                    ),
                ),
                (book.domain_id,),
                lambda uid: change(tx, book, scope, uid, account_key(p)),
            )
            scope.confirm(tx)
            return result

        return self.admission.run(ref, write)

    def load(self, p: Principal, ref: str, key: str, body: LoadOrders) -> CommandResult:
        def change(tx: Tx, book: Book, _: ExportScope, uid: str, actor: str) -> Book:
            _check(book, body.expected_version, "LOADING")
            file, scope = eligible_export(tx, p, body.export_id)
            return load_page(tx, p, book, file, scope, self.cipher())

        return self._change(p, ref, key, body, MAKER, "finance_load", change)

    def reset(self, p: Principal, ref: str, key: str, body: LoadOrders) -> CommandResult:
        """Discard at most one page of staging data. Never discard a posted book."""

        def change(tx: Tx, book: Book, _: ExportScope, uid: str, actor: str) -> Book:
            if (
                book.version != body.expected_version
                or book.events
                or book.deliveries
                or book.revision
                or book.state not in ("LOADING", "OPEN", "RESETTING")
            ):
                raise EntityConflictError
            file, scope = eligible_export(tx, p, body.export_id)
            if file.report_id != ref:
                raise EntityConflictError
            removed = tx.records.discard_orders(ref)
            if len(removed) != min(book.orders, 1000):
                raise PersistenceError("Unexpected staging row count")
            left = book.orders - len(removed)
            result = book.advance(
                state="RESETTING" if left else "LOADING",
                pages=0,
                last_order_id=0,
                orders=left,
                unresolved=left,
                gross=book.gross - sum(row.gross for row in removed),
                refunds=book.refunds - sum(row.refunds for row in removed),
                edition_id=book.edition_id if left else file.edition_id,
                digest=book.digest if left else file.sha256,
                export_id=book.export_id if left else file.record_id,
                importer=book.importer if left else actor,
            )
            tx.records.save(result)
            mark_operator(tx, book, actor)
            scope.confirm(tx)
            if file.expires_at <= tx.records.now():
                raise EntityConflictError
            return result

        return self._change(p, ref, key, body, MAKER, "finance_reset", change)

    def ingest(self, p: Principal, ref: str, key: str, body: SettlementBatch) -> CommandResult:
        def change(tx: Tx, book: Book, _: ExportScope, uid: str, actor: str) -> Book:
            allow_synchronous(tx, book, body)
            return post(tx, p, book, body)

        return self._change(
            p, ref, key, body, "settlement:" + body.source.lower(), "finance_ingest", change
        )

    def propose(
        self, p: Principal, ref: str, order_id: int, key: str, body: ProposeAdjustment
    ) -> CommandResult:
        def change(tx: Tx, book: Book, _: ExportScope, uid: str, actor: str) -> Adjustment:
            row = tx.records.get(Position, position_id(ref, order_id))
            if (
                book.state != "OPEN"
                or not book.events
                or row.book_id != ref
                or row.state != "OPEN"
                or row.version != body.expected_version
            ):
                raise EntityConflictError
            sales, cash = adjustment(row, body.accept)
            pending = row.advance(state="PROPOSED", adjustment_id=uid)
            decision = Adjustment(
                record_id=uid,
                snapshot=row,
                book_id=ref,
                position_id=row.record_id,
                position_version=pending.version,
                order_id=order_id,
                difference=row.difference,
                accept=body.accept,
                sales_delta=sales,
                cash_delta=cash,
                proposer=actor,
                reason=body.reason,
                created_at=tx.records.now(),
            )
            tx.records.add(decision)
            tx.records.save(pending)
            tx.records.save(book.advance())
            mark_operator(tx, book, actor)
            return decision

        return self._change(p, ref, key, body, MAKER, "finance_propose", change, str(order_id))

    def decide(
        self, p: Principal, ref: str, proposal: str, key: str, body: Decision
    ) -> CommandResult:
        def change(tx: Tx, book: Book, _: ExportScope, uid: str, actor: str) -> Adjustment:
            independent(tx, book, actor)
            item = tx.records.get(Adjustment, proposal)
            if item.book_id != ref or actor == item.proposer:
                raise AuthorizationDeniedError
            row = tx.records.get(Position, item.position_id)
            if (
                book.state != "OPEN"
                or item.state != "PROPOSED"
                or item.version != body.expected_version
                or row.version != item.position_version
                or row.state != "PROPOSED"
                or row.book_id != ref
                or row.adjustment_id != proposal
                or row.order_id != item.order_id
                or row != item.snapshot.advance(state="PROPOSED", adjustment_id=proposal)
                or (item.sales_delta, item.cash_delta) != adjustment(item.snapshot, item.accept)
            ):
                raise EntityConflictError
            approved = body.verdict == "APPROVE"
            updated = item.advance(
                state="APPROVED" if approved else "REJECTED", reviewer=actor, decision=body.reason
            )
            after = (
                row.advance(
                    state="ADJUSTED", sales_delta=item.sales_delta, cash_delta=item.cash_delta
                )
                if approved
                else row.advance(state="OPEN", adjustment_id="")
            )
            tx.records.save(updated)
            tx.records.save(after)
            tx.records.save(balances(book, [(row, after)]))
            return updated

        return self._change(p, ref, key, body, CONTROLLER, "finance_decide", change, proposal)

    def close(self, p: Principal, ref: str, key: str, body: ClosePeriod) -> CommandResult:
        def change(tx: Tx, book: Book, scope: ExportScope, uid: str, actor: str) -> Closing:
            independent(tx, book, actor)
            _check(book, body.expected_version, "OPEN")
            verify_delivery(tx, book, body)
            live = _view(tx, book)
            if (
                book.unresolved
                or book.events != body.expected_events
                or live.carry_events != body.expected_carry_events
                or body.expected_edition != book.edition_id
                or scope.report.current_id != body.current_edition
                or live.expected_close_cents != body.expected_cents
                or book.payments - book.returned + book.cash_delta - live.carry_cents
                != body.expected_cents
            ):
                raise EntityConflictError
            revision = book.revision + 1
            next_id = identity(ref, revision)
            closed = book.advance(state="CLOSED", revision=revision, closing_id=next_id)
            receipt = Closing(
                record_id=next_id,
                book_id=ref,
                revision=revision,
                snapshot=live.model_copy(update={"book": closed}),
                actor=actor,
                reason=body.reason,
                closed_at=tx.records.now(),
                previous=book.closing_id,
                rule_id=scope.edition.rule_id,
            )
            tx.records.add(receipt)
            tx.records.save(closed)
            return receipt

        return self._change(p, ref, key, body, CONTROLLER, "finance_close", change)

    def reopen(self, p: Principal, ref: str, key: str, body: ReopenPeriod) -> CommandResult:
        def change(tx: Tx, book: Book, _: ExportScope, uid: str, actor: str) -> Reopening:
            _check(book, body.expected_version, "CLOSED")
            if book.late_refunds or book.reopen_id:
                raise EntityConflictError
            request = Reopening(
                record_id=uid,
                book_id=ref,
                closing_id=book.closing_id,
                proposer=actor,
                reason=body.reason,
                created_at=tx.records.now(),
            )
            tx.records.add(request)
            tx.records.save(book.advance(reopen_id=uid))
            mark_operator(tx, book, actor)
            return request

        return self._change(p, ref, key, body, MAKER, "finance_reopen", change)

    def review_reopen(
        self, p: Principal, ref: str, proposal: str, key: str, body: Decision
    ) -> CommandResult:
        def change(tx: Tx, book: Book, _: ExportScope, uid: str, actor: str) -> Reopening:
            independent(tx, book, actor)
            request = tx.records.get(Reopening, proposal)
            if request.book_id != ref or actor == request.proposer:
                raise AuthorizationDeniedError
            if (
                book.state != "CLOSED"
                or request.version != body.expected_version
                or request.state != "PENDING"
                or request.closing_id != book.closing_id
                or book.reopen_id != proposal
                or book.late_refunds
            ):
                raise EntityConflictError
            approved = body.verdict == "APPROVE"
            result = request.advance(
                state="APPROVED" if approved else "REJECTED", reviewer=actor, decision=body.reason
            )
            tx.records.save(result)
            tx.records.save(book.advance(reopen_id="", state="OPEN" if approved else "CLOSED"))
            return result

        return self._change(
            p, ref, key, body, CONTROLLER, "finance_reopen_review", change, proposal
        )
