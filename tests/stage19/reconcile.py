"""Independent assertions on the disposable control database after the HTTP case."""

import hashlib

import psycopg

from tests.stage19.journal import SalesMonth


def check_effects(dsn: str, month: SalesMonth) -> None:
    with psycopg.connect(dsn) as con:
        assert con.info.dbname == "control_plane"
        con.execute("SET TRANSACTION READ ONLY")
        # Use the business order numbers, independent of the positions' record IDs.
        # In particular, a swapped order with the right total cannot pass.
        with con.cursor(name="sales_month_check") as rows:
            rows.execute("""
                SELECT order_id, gross, refunds, payments, returned, cash_delta,
                       sales_delta, state, late_refunds, payment_count, has_sale
                FROM finance_positions ORDER BY order_id
            """)
            for (n, gross, refund), actual in zip(month.facts(), rows, strict=True):
                delta = {1: -1, 2: 1}.get(n, 0)
                assert actual == (
                    n,
                    gross,
                    refund,
                    gross,
                    refund + delta,
                    delta,
                    0,
                    "ADJUSTED" if delta else "MATCHED",
                    50 if n == 2 else 0,
                    1,
                    True,
                )
        # September contains two events per order. The replayed October refund
        # must have exactly one destination and must not change the close.
        assert con.execute("""
            SELECT count(*),count(DISTINCT f.entry->>'event_id'),
                count(*) FILTER(WHERE p.book_id=f.book_id
                    AND p.order_id=(f.entry->>'order_id')::bigint
                    AND f.period='2026-09' AND f.destination=p.book_id
                    AND ((f.source='ERP' AND f.entry->>'kind'='PAYMENT'
                        AND f.entry->>'event_id'='erp-paid-'||p.order_id::text
                        AND (f.entry->>'amount_cents')::bigint=p.gross)
                    OR (f.source='BANK' AND f.entry->>'kind'='REFUND'
                        AND f.entry->>'event_id'='bank-return-'||p.order_id::text
                        AND (f.entry->>'amount_cents')::bigint=p.returned)))
            FROM finance_postings f LEFT JOIN finance_positions p ON p.record_id=f.position_id
        """).fetchone() == (2 * month.orders + 1, 2 * month.orders + 1, 2 * month.orders)
        assert con.execute("""
            SELECT count(*),count(*) FILTER(WHERE c.period='2026-10' AND c.amount=50 AND c.events=1
                AND f.source='BANK' AND f.period=c.period AND f.entry->>'event_id'='late-bank-return'
                AND f.entry->>'order_id'='2' AND f.entry->>'kind'='REFUND'
                AND f.entry->>'amount_cents'='50')
            FROM finance_carry c LEFT JOIN finance_postings f
              ON f.destination=c.record_id AND f.book_id=c.source_book AND f.tenant=c.tenant
        """).fetchone() == (1, 1)
        assert con.execute("""
            SELECT count(*),count(*) FILTER(WHERE a.proposer<>a.reviewer
                AND a.state='APPROVED' AND a.record_id=p.adjustment_id
                AND a.order_id=p.order_id AND a.cash_delta=p.cash_delta)
            FROM finance_adjustments a LEFT JOIN finance_positions p ON p.record_id=a.position_id
        """).fetchone() == (2, 2)
        # Verify each prefix, even for intermediate receipts in a grouped commit.
        receipts = con.execute("""
            SELECT p.source, p.ordinal, d.digest, p.prefix, m.declaration->>'digest',
                   p.ordinal=d.ordinal AND p.delivery_id=d.delivery_id
                   AND p.book_id=m.book_id AND p.source=m.declaration->>'source'
                   AND m.state='POSTED' AND m.processed=(m.declaration->>'parts')::int
            FROM finance_delivery_parts d FULL JOIN finance_posted_parts p ON p.part_id=d.record_id
            LEFT JOIN finance_deliveries m ON m.record_id=d.delivery_id
            ORDER BY p.source,p.ordinal
        """).fetchall()
        assert len(receipts) == 2 * month.parts
        for i, source in enumerate(("BANK", "ERP")):
            chain = hashlib.sha256(b"atlas-settlement-v1").digest()
            for n in range(1, month.parts + 1):
                origin, order, digest, prefix, declared, linked = receipts[i * month.parts + n - 1]
                assert (origin, order, linked) == (source, n, True)
                chain = hashlib.sha256(chain + bytes.fromhex(digest)).digest()
                assert chain.hex() == prefix
                if n == month.parts:
                    assert prefix == declared
        # A correct total alone cannot establish that the reviewed edition and
        # the reconciled file were the ones frozen into the September close.
        assert con.execute("""
            SELECT c.revision, e.sequence, e.basis, e.amount_cents, x.sha256,
                   (c.snapshot->>'expected_close_cents')::bigint,
                   (c.snapshot#>>'{book,late_refunds}')::bigint, b.late_refunds,
                   c.snapshot#>>'{book,closing_id}'=c.record_id AND b.closing_id=c.record_id
                   AND c.snapshot#>>'{book,edition_id}'=e.record_id
                   AND c.snapshot->>'current_edition'=e.record_id
                   AND c.snapshot#>>'{book,export_id}'=x.record_id
                   AND c.snapshot#>>'{book,digest}'=x.sha256 AND b.digest=x.sha256
                   AND x.edition_id=e.record_id AND x.report_id=b.record_id
                   AND e.report_id=b.record_id AND e.rule_id=c.rule_id
            FROM finance_closings c LEFT JOIN finance_books b ON b.record_id=c.book_id
            LEFT JOIN report_editions e ON e.record_id=b.edition_id
            LEFT JOIN report_exports x ON x.record_id=b.export_id
        """).fetchall() == [(1, 2, "NET", month.net, month.export_hash(), month.net, 0, 50, True)]
