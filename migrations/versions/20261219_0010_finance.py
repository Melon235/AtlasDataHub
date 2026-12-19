"""Immutable settlement journal, incremental reconciliation and dated reporting rules."""

from alembic import op

revision = "20261219_0010"
down_revision = "20261219_0009"

_TERMINAL = "'OPEN','WORKING','REVIEW','QUEUED','READY','REJECTED','RESOLVED','STALE'"
_STATES = "'MISSING_SETTLEMENT','MISSING_ORDER','DUPLICATE_PAYMENT','PAYMENT_AMOUNT','REFUND_AMOUNT','EXCESS_REFUND'"
_FACTS = ("finance_postings", "finance_closings", "finance_operators")


def _ticket_states(values: str) -> None:
    op.drop_constraint("ck_ticket_state", "dispute_tickets", type_="check")
    op.create_check_constraint("ck_ticket_state", "dispute_tickets", f"state IN ({values})")


def upgrade() -> None:
    _ticket_states(_TERMINAL + ",'CONFIRMED'")
    op.execute("ALTER TABLE report_editions ADD COLUMN rule_id TEXT NOT NULL DEFAULT ''")
    op.execute("""
        CREATE TABLE report_rule_windows (
            record_id TEXT PRIMARY KEY, version BIGINT NOT NULL, series TEXT NOT NULL REFERENCES report_series(record_id),
            report_id TEXT NOT NULL REFERENCES monthly_reports(record_id), metric_digest TEXT NOT NULL, asset_id TEXT NOT NULL,
            supersedes TEXT NOT NULL, starts TEXT NOT NULL, through TEXT NOT NULL, state TEXT NOT NULL, reason TEXT NOT NULL, proposer TEXT NOT NULL,
            reviewer TEXT NOT NULL, decision TEXT NOT NULL, proof JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL,
            CHECK(starts<=through AND proposer<>reviewer AND state IN ('PROPOSED','APPROVED','REJECTED')),
            CHECK ((state='APPROVED')=(jsonb_typeof(proof)='object')),
            CHECK ((version=1 AND state='PROPOSED' AND reviewer='') OR
                   (version=2 AND state<>'PROPOSED' AND reviewer<>''))
        )
    """)
    op.execute("CREATE INDEX report_rule_anchor_idx ON report_rule_windows(report_id,record_id)")
    op.execute("""
        CREATE TRIGGER freeze_reviewed_rule BEFORE UPDATE OR DELETE ON report_rule_windows
        FOR EACH ROW WHEN (OLD.state<>'PROPOSED') EXECUTE FUNCTION deny_report_change()
    """)
    op.execute("""
        CREATE TABLE report_rule_slots (
            record_id TEXT PRIMARY KEY, version BIGINT NOT NULL CHECK(version>=1),
            window_id TEXT NOT NULL REFERENCES report_rule_windows(record_id)
        )
    """)
    op.execute("""
        CREATE TABLE finance_books (
            record_id TEXT PRIMARY KEY REFERENCES monthly_reports(record_id), version BIGINT NOT NULL CHECK(version>=1),
            tenant TEXT NOT NULL, domain_id TEXT NOT NULL REFERENCES domains(domain_id), month JSONB NOT NULL,
            edition_id TEXT NOT NULL REFERENCES report_editions(record_id), importer TEXT NOT NULL,
            digest TEXT NOT NULL, export_id TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL, state TEXT NOT NULL,
            pages BIGINT NOT NULL, last_order_id BIGINT NOT NULL, orders BIGINT NOT NULL, gross BIGINT NOT NULL,
            refunds BIGINT NOT NULL, payments BIGINT NOT NULL, returned BIGINT NOT NULL, events BIGINT NOT NULL,
            unresolved BIGINT NOT NULL, adjusted BIGINT NOT NULL, sales_delta BIGINT NOT NULL, cash_delta BIGINT NOT NULL,
            revision BIGINT NOT NULL, closing_id TEXT NOT NULL, late_refunds BIGINT NOT NULL, reopen_id TEXT NOT NULL,
            CHECK (month->>'domain_id'=domain_id AND digest ~ '^[0-9a-f]{64}$'),
            CHECK (state IN ('LOADING','RESETTING','OPEN','CLOSED') AND pages BETWEEN 0 AND 1000
                AND orders BETWEEN 0 AND 1000000 AND last_order_id>=0 AND revision>=0
                AND gross>=refunds AND refunds>=0 AND payments>=0 AND returned>=0 AND events>=0
                AND unresolved>=0 AND adjusted>=0 AND late_refunds>=0),
            CHECK (state<>'CLOSED' OR (unresolved=0 AND events>0 AND closing_id<>'' AND
                    gross-refunds+sales_delta=payments-returned+cash_delta)),
            CHECK (state='CLOSED' OR (late_refunds=0 AND reopen_id=''))
        )
    """)
    op.execute("""
        CREATE TABLE finance_operators (
            record_id TEXT PRIMARY KEY, version BIGINT NOT NULL CHECK(version=1),
            book_id TEXT NOT NULL REFERENCES finance_books(record_id),
            actor TEXT NOT NULL, UNIQUE(book_id,actor)
        )
    """)
    op.execute(f"""
        CREATE TABLE finance_positions (
            record_id TEXT PRIMARY KEY, version BIGINT NOT NULL CHECK(version>=1),
            book_id TEXT NOT NULL REFERENCES finance_books(record_id),
            order_id BIGINT NOT NULL CHECK(order_id>0), has_sale BOOLEAN NOT NULL,
            gross BIGINT NOT NULL, refunds BIGINT NOT NULL, payments BIGINT NOT NULL, returned BIGINT NOT NULL,
            payment_count BIGINT NOT NULL, late_refunds BIGINT NOT NULL, difference TEXT NOT NULL, state TEXT NOT NULL,
            adjustment_id TEXT NOT NULL, sales_delta BIGINT NOT NULL, cash_delta BIGINT NOT NULL,
            UNIQUE(book_id,order_id),
            CHECK(gross>=0 AND refunds>=0 AND payments>=0 AND returned>=0 AND payment_count>=0 AND late_refunds>=0),
            CHECK(difference IN ('NONE',{_STATES}) AND state IN ('MATCHED','OPEN','PROPOSED','ADJUSTED')),
            CHECK((difference='NONE')=(state='MATCHED') AND (adjustment_id<>'')=(state IN ('ADJUSTED','PROPOSED'))),
            CHECK(state='ADJUSTED' OR (sales_delta=0 AND cash_delta=0)),
            CHECK(state NOT IN ('MATCHED','ADJUSTED') OR gross-refunds+sales_delta=payments-returned+cash_delta)
        )
    """)
    op.execute("CREATE INDEX finance_issue_idx ON finance_positions(book_id,state,record_id)")
    op.execute("""
        CREATE TABLE finance_postings (
            record_id TEXT PRIMARY KEY, version BIGINT NOT NULL CHECK(version=1), tenant TEXT NOT NULL,
            source TEXT NOT NULL CHECK (source IN ('ERP','BANK')), book_id TEXT NOT NULL REFERENCES finance_books(record_id),
            position_id TEXT NOT NULL REFERENCES finance_positions(record_id),
            destination TEXT NOT NULL, period TEXT NOT NULL, entry JSONB NOT NULL,
            actor TEXT NOT NULL, posted_at TIMESTAMPTZ NOT NULL,
            CHECK (entry->>'kind' IN ('PAYMENT','REFUND') AND (entry->>'amount_cents')::bigint>0)
        )
    """)
    op.execute(
        "CREATE UNIQUE INDEX settlement_reference_idx ON finance_postings(tenant,source,(entry->>'event_id'))"
    )
    op.execute(
        "CREATE INDEX finance_recipient_idx ON finance_postings(destination,actor,record_id)"
    )
    op.execute("CREATE INDEX finance_payment_idx ON finance_postings(position_id,record_id)")
    op.execute("CREATE INDEX finance_journal_idx ON finance_postings(book_id,record_id)")
    op.execute("""
        CREATE TABLE finance_carry (
            record_id TEXT PRIMARY KEY, version BIGINT NOT NULL CHECK(version>=1), tenant TEXT NOT NULL,
            source_book TEXT NOT NULL UNIQUE REFERENCES finance_books(record_id),
            period TEXT NOT NULL, amount BIGINT NOT NULL CHECK(amount>0), events BIGINT NOT NULL CHECK(events>0)
        )
    """)
    op.execute(f"""
        CREATE TABLE finance_adjustments (
            record_id TEXT PRIMARY KEY, version BIGINT NOT NULL CHECK(version>=1),
            book_id TEXT NOT NULL REFERENCES finance_books(record_id),
            position_id TEXT NOT NULL REFERENCES finance_positions(record_id), position_version BIGINT NOT NULL,
            snapshot JSONB NOT NULL, order_id BIGINT NOT NULL, difference TEXT NOT NULL CHECK(difference IN ({_STATES})),
            accept TEXT NOT NULL CHECK(accept IN ('SALES','SETTLEMENT')), sales_delta BIGINT NOT NULL, cash_delta BIGINT NOT NULL,
            proposer TEXT NOT NULL, reason TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL, state TEXT NOT NULL,
            reviewer TEXT NOT NULL, decision TEXT NOT NULL, CHECK(proposer<>reviewer),
            CHECK(state IN ('PROPOSED','APPROVED','REJECTED','SUPERSEDED'))
        )
    """)
    op.execute("CREATE INDEX finance_adjustment_idx ON finance_adjustments(book_id,record_id)")
    op.execute("""
        CREATE TABLE finance_closings (
            record_id TEXT PRIMARY KEY, version BIGINT NOT NULL CHECK(version=1),
            book_id TEXT NOT NULL REFERENCES finance_books(record_id), revision BIGINT NOT NULL CHECK(revision>=1),
            snapshot JSONB NOT NULL, actor TEXT NOT NULL, reason TEXT NOT NULL, closed_at TIMESTAMPTZ NOT NULL,
            previous TEXT NOT NULL, rule_id TEXT NOT NULL, UNIQUE(book_id,revision)
        )
    """)
    op.execute("""
        CREATE TABLE finance_reopenings (
            record_id TEXT PRIMARY KEY, version BIGINT NOT NULL CHECK(version>=1),
            book_id TEXT NOT NULL REFERENCES finance_books(record_id), closing_id TEXT NOT NULL REFERENCES finance_closings(record_id),
            proposer TEXT NOT NULL, reason TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL, state TEXT NOT NULL,
            reviewer TEXT NOT NULL, decision TEXT NOT NULL, CHECK (proposer<>reviewer),
            CHECK (state IN ('PENDING','APPROVED','REJECTED'))
        )
    """)
    for table in _FACTS:
        op.execute(
            "CREATE TRIGGER keep_immutable BEFORE UPDATE OR DELETE ON "
            + table
            + " FOR EACH ROW EXECUTE FUNCTION deny_report_change()"
        )


def downgrade() -> None:
    # Never discard financial records or silently reinterpret a published rule.
    op.execute(
        "LOCK TABLE finance_books, report_rule_windows, dispute_tickets IN ACCESS EXCLUSIVE MODE"
    )
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT FROM finance_books) OR EXISTS (SELECT FROM report_rule_windows)
                OR EXISTS (SELECT FROM dispute_tickets WHERE state='CONFIRMED') THEN
                RAISE EXCEPTION 'Retain the finance schema while business records exist';
            END IF;
        END $$
    """)
    for name in (
        "finance_reopenings",
        "finance_closings",
        "finance_adjustments",
        "finance_carry",
        "finance_postings",
        "finance_positions",
        "finance_operators",
        "finance_books",
        "report_rule_slots",
        "report_rule_windows",
    ):
        op.drop_table(name)
    op.drop_column("report_editions", "rule_id")
    _ticket_states(_TERMINAL)
