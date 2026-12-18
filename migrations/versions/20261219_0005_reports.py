"""Immutable report editions, private subscriptions, active dispute keys and candidates."""

from alembic import op

revision = "20261219_0005"
down_revision = "20261219_0004"


def upgrade() -> None:
    op.execute("""
    CREATE TABLE monthly_reports (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL, tenant TEXT NOT NULL,
        domain_id TEXT NOT NULL REFERENCES domains(domain_id), month JSONB NOT NULL, current_id TEXT NOT NULL,
        CONSTRAINT ck_report_version CHECK (version>=1 AND month->>'domain_id'=domain_id),
        CONSTRAINT uq_report_month UNIQUE(tenant,month)
    )
    """)
    op.execute("""
    CREATE TABLE report_editions (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL,
        report_id TEXT NOT NULL REFERENCES monthly_reports(record_id), sequence BIGINT NOT NULL,
        source JSONB NOT NULL, totals JSONB NOT NULL, basis TEXT NOT NULL,
        amount_cents BIGINT NOT NULL, published_at TIMESTAMPTZ NOT NULL,
        published_by TEXT NOT NULL, sql_trace TEXT NOT NULL, correction_id TEXT NOT NULL, proof JSONB NOT NULL,
        CONSTRAINT uq_report_sequence UNIQUE(report_id, sequence),
        CONSTRAINT uq_report_reference UNIQUE(report_id, sequence, record_id),
        CONSTRAINT ck_edition_amount CHECK (amount_cents>=0 AND version=1 AND sequence>=1 AND basis IN ('GROSS','NET'))
    )
    """)
    op.execute("""
    ALTER TABLE monthly_reports ADD CONSTRAINT fk_current_edition
    FOREIGN KEY(record_id,version,current_id) REFERENCES report_editions(report_id,sequence,record_id)
    DEFERRABLE INITIALLY DEFERRED
    """)
    op.execute("""
    CREATE TABLE dispute_tickets (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL, tenant TEXT NOT NULL,
        domain_id TEXT NOT NULL REFERENCES domains(domain_id),
        report_id TEXT NOT NULL REFERENCES monthly_reports(record_id), edition_id TEXT NOT NULL REFERENCES report_editions(record_id),
        merge_key TEXT NOT NULL, reason_code TEXT NOT NULL, state TEXT NOT NULL, handler TEXT NOT NULL,
        reviewer TEXT NOT NULL, recommendation TEXT NOT NULL, proposal_reason TEXT NOT NULL, decision_reason TEXT NOT NULL,
        proof JSONB NOT NULL, job_id TEXT NOT NULL, replacement_id TEXT NOT NULL, opened_at TIMESTAMPTZ NOT NULL,
        CONSTRAINT ck_ticket_review CHECK (version>=1 AND (reviewer='' OR reviewer<>handler)),
        CONSTRAINT ck_ticket_state CHECK (state IN ('OPEN','WORKING','REVIEW','QUEUED','READY','REJECTED','RESOLVED','STALE'))
    )
    """)
    op.execute(
        "CREATE UNIQUE INDEX uq_active_issue ON dispute_tickets(merge_key) WHERE merge_key<>''"
    )
    op.execute("CREATE INDEX ticket_queue_idx ON dispute_tickets(tenant,report_id,state,record_id)")
    op.execute("""
    CREATE TABLE dispute_submissions (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL, ticket_id TEXT NOT NULL REFERENCES dispute_tickets(record_id),
        owner TEXT NOT NULL, detail TEXT NOT NULL, evidence_ref TEXT NOT NULL, submitted_at TIMESTAMPTZ NOT NULL,
        CONSTRAINT ck_submission_immutable CHECK (version=1),
        CONSTRAINT uq_ticket_subscriber UNIQUE(ticket_id,owner)
    )
    """)
    op.execute("CREATE INDEX submission_by_ticket_idx ON dispute_submissions(ticket_id,record_id)")
    op.execute("""
    CREATE TABLE report_candidates (
        record_id TEXT PRIMARY KEY REFERENCES async_jobs(record_id), version BIGINT NOT NULL,
        ticket_id TEXT UNIQUE NOT NULL REFERENCES dispute_tickets(record_id),
        edition_id TEXT NOT NULL REFERENCES report_editions(record_id), amount_cents BIGINT NOT NULL, computed_at TIMESTAMPTZ NOT NULL,
        CONSTRAINT ck_candidate_amount CHECK (version=1 AND amount_cents>=0)
    )
    """)
    op.execute("""
    CREATE FUNCTION deny_report_change() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'Published financial facts are immutable'; END $$
    """)
    for table in ("report_editions", "report_candidates", "dispute_submissions"):
        op.execute(
            "CREATE TRIGGER keep_immutable BEFORE UPDATE OR DELETE ON "
            + table
            + " FOR EACH ROW EXECUTE FUNCTION deny_report_change()"
        )


def downgrade() -> None:
    op.execute("ALTER TABLE monthly_reports DROP CONSTRAINT fk_current_edition")
    for table in (
        "report_candidates",
        "dispute_submissions",
        "dispute_tickets",
        "report_editions",
        "monthly_reports",
    ):
        op.execute("DROP TABLE " + table)
    op.execute("DROP FUNCTION deny_report_change()")
