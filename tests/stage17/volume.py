"""Full delivery path and separately timed, equivalent declaration checks."""

from collections.abc import Iterator
from time import perf_counter
from typing import Any

import psycopg
from psycopg import sql

from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.deliveries import Declaration, DeliveryPart, PartStamp
from services.control_plane.services.deliveries import part_key
from services.control_plane.services.delivery_digest import fold
from services.control_plane.services.delivery_work import DeliveryWorker
from services.control_plane.services.finance import FinanceService
from tests.stage15.support import CONTROLLER, ERP
from tests.stage17.quarter import Log, PeriodInput, summary
from tests.stage17.support import ISSUER, SEAL, declaration, intake


def _full(tx: Tx, uid: str, count: int) -> Iterator[PartStamp]:
    # Both variants fold the exact same stored stamps. This reference loads the
    # canonical immutable records through the original bounded repository API.
    for first in range(1, count + 1, 100):
        keys = [part_key(uid, n) for n in range(first, min(first + 100, count + 1))]
        records = tx.records.lookup(DeliveryPart, keys)
        for key in keys:
            yield records[key].stamp()


def compare_index(svc: FinanceService, uid: str, plan: Declaration, log: Log) -> None:
    names = ["full", "metadata"]
    if plan.period.endswith("08"):
        names.reverse()
    for name in names:
        start = perf_counter()
        with svc.factory() as tx:
            tx.set_read_only()
            value = (
                fold(_full(tx, uid, plan.parts))
                if name == "full"
                else fold(tx.records.part_index(uid, 1, plan.parts))
            )
            assert value == (plan.digest, plan.expected)
        log(
            f"period={plan.period} seal_check={name} parts={plan.parts} seconds={perf_counter() - start:.4f}"
        )


def run_delivery(
    stream: PeriodInput, svc: FinanceService, ref: str, log: Log
) -> tuple[str, Declaration]:
    month = stream.month
    start = perf_counter()
    api = intake(svc.factory)
    plan = declaration(svc.get(CONTROLLER, ref).book, stream.batches())
    uid = api.declare(ISSUER, ref, f"manifest-{month}", plan).entity_id
    registered = perf_counter()
    log(f"month={month} expected_events={plan.expected.events} plan_s={registered - start:.2f}")
    times = []
    for n, batch in enumerate(stream.batches(), 1):
        t = perf_counter()
        receipt = api.accept(ERP, ref, uid, n, f"cash-{month}-{n}", batch)
        assert not receipt.replayed
        times.append(perf_counter() - t)
        if n % 2000 == 0:
            log(f"month={month} accepted={n} elapsed_s={perf_counter() - registered:.2f}")
    accepted = perf_counter()
    assert svc.get(CONTROLLER, ref).book.events == 0
    log(f"month={month} accepted_s={accepted - registered:.2f} {summary(times)}")
    before_seal = perf_counter()
    api.seal(ISSUER, ref, uid, f"quarter-seal-{month}", SEAL)
    sealed = perf_counter()
    log(f"month={month} seal_s={sealed - before_seal:.4f}")
    worker = DeliveryWorker(svc.factory)
    times = []
    for step in range(stream.parts + 1):
        t = perf_counter()
        if not worker.tick():
            break
        times.append(perf_counter() - t)
        if (step + 1) % 2000 == 0:
            log(f"month={month} work_commits={step + 1} elapsed_s={perf_counter() - sealed:.2f}")
    posted = perf_counter()
    final = api.status(CONTROLLER, ref, uid).delivery
    assert (final.state, final.processed, final.posted, final.prefix) == (
        "POSTED",
        stream.parts,
        plan.expected,
        plan.digest,
    )
    log(f"month={month} post_s={posted - sealed:.2f} commits={len(times)} {summary(times)}")
    return uid, plan


_VALID_EVENT = sql.SQL("""
    p.book_id=f.book_id AND b.tenant=f.tenant
    AND p.order_id BETWEEN 3 AND 3 * %s AND mod(p.order_id,3)=0
    AND (f.entry->>'order_id')::bigint=p.order_id
    AND f.period=b.month->>'period'
    AND f.period='2026-0' || (9 - (p.order_id / 3 - 1) / %s)::text
    AND (
      (f.entry->>'kind'='PAYMENT' AND (f.entry->>'amount_cents')::bigint=1200
          AND f.entry->>'event_id'='received-' || (p.order_id / 3)::text)
      OR (f.entry->>'kind'='REFUND' AND (f.entry->>'amount_cents')::bigint=200
          AND f.entry->>'event_id'='returned-' || (p.order_id / 3)::text)
    )
""")
_TABLES = sql.SQL("""
    FROM finance_postings f
    JOIN finance_positions p ON f.position_id=p.record_id
    JOIN finance_books b ON b.record_id=f.book_id
""")
_CHECK = sql.SQL("SELECT count(*),count(*) FILTER(WHERE {}) {}").format(_VALID_EVENT, _TABLES)
_REFERENCE = sql.SQL("SELECT count(*) {} WHERE {}").format(_TABLES, _VALID_EVENT)


def verify_links(dsn: str, orders: int) -> None:
    """Check every synthetic order, month, event ID and amount, outside write timing."""
    with psycopg.connect(dsn) as control:
        assert control.info.dbname == "control_plane"
        assert control.execute(_CHECK, (3 * orders, orders)).fetchone() == (6 * orders, 6 * orders)


def _operators(plan: dict[str, Any]) -> list[str]:
    label = str(plan["Node Type"]).replace(" ", "_")
    return [label] + [name for child in plan.get("Plans", []) for name in _operators(child)]


def compare_verifier(dsn: str, orders: int, log: Log) -> None:
    # The reference may choose a nested loop on freshly loaded, unanalysed
    # relations. Never run that plan during the volume test.
    if orders != 1003:
        raise ValueError("Verifier comparison requires exactly 1003 orders per period")
    with psycopg.connect(dsn) as control:
        assert control.info.dbname == "control_plane"
        control.execute("SET TRANSACTION READ ONLY")
        control.execute("SET LOCAL statement_timeout='30000ms'")
        for old in (True, False, False, True):
            query = _REFERENCE if old else _CHECK
            params = (3 * orders, orders)
            plan = control.execute(
                sql.SQL("EXPLAIN (FORMAT JSON) {}").format(query), params
            ).fetchone()
            assert plan is not None
            tick = perf_counter()
            row = control.execute(query, params).fetchone()
            elapsed = perf_counter() - tick
            assert row == ((6 * orders,) if old else (6 * orders, 6 * orders))
            nodes = _operators(plan[0][0]["Plan"])
            label = "where" if old else "filter"
            log(
                f"verifier={label} events={6 * orders} seconds={elapsed:.4f} nodes={','.join(nodes)}"
            )


def storage(dsn: str, log: Log) -> None:
    """Measure the four physical control tables after verification, including indexes and TOAST."""
    with psycopg.connect(dsn) as con:
        assert con.info.dbname == "control_plane"
        con.execute("SET TRANSACTION READ ONLY")
        row = con.execute("""
            SELECT pg_total_relation_size('finance_positions'),
                   pg_total_relation_size('finance_postings'),
                   pg_total_relation_size('finance_delivery_parts'),
                   pg_total_relation_size('finance_posted_parts')
        """).fetchone()
        assert row and min(row) > 0
        positions, postings, incoming, receipts = row
        log(
            f"positions_bytes={positions} postings_bytes={postings} "
            f"incoming_bytes={incoming} receipts_bytes={receipts}"
        )


def verify_receipts(dsn: str, parts: int) -> None:
    with psycopg.connect(dsn) as con:
        assert con.execute("""
            SELECT count(*),count(DISTINCT a.record_id),
                   count(*) FILTER(WHERE a.delivery_id=p.delivery_id AND a.ordinal=p.ordinal)
            FROM finance_delivery_parts a LEFT JOIN finance_posted_parts p ON p.part_id=a.record_id
        """).fetchone() == (parts, parts, parts)
        assert con.execute("""
            SELECT count(*) FROM finance_deliveries WHERE state='POSTED'
            AND sealed_at IS NOT NULL AND prefix=declaration->>'digest'
        """).fetchone() == (3,)
