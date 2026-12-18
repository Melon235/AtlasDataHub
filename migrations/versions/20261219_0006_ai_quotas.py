"""Tenant dispatch queue, daily dual-level budgets and one row per model operation."""

from alembic import op

revision = "20261219_0006"
down_revision = "20261219_0005"


_KIND = (
    "kind IN ('ACCESS_CHANGED','ACCESS_EXPIRE','QUALITY_CHECK','REPORT_RECOMPUTE','REPORT_NOTICE')"
)
# Extend the existing schema in place to keep earlier releases reproducible.
_CHECKS = (
    ("async_jobs", "ck_job_kind", _KIND),
    (
        "async_jobs",
        "ck_job_failure",
        "failure IN ('NONE','TRANSIENT','LEASE_EXHAUSTED','STALE_INPUT','TERMINAL_BLOCK','UNKNOWN_OUTCOME','NO_QUALITY_SNAPSHOT','PERMISSION_CHANGED','INVALID_RESULT')",
    ),
    (
        "quality_reviews",
        "ck_review_data",
        "jsonb_typeof(request)='object' AND jsonb_typeof(findings)='array'",
    ),
    ("inbox_notices", "ck_notice_kind", _KIND),
    ("monthly_reports", "ck_report_month", "jsonb_typeof(month)='object' AND month ? 'domain_id'"),
    (
        "report_editions",
        "ck_edition_payload",
        "jsonb_typeof(source)='object' AND jsonb_typeof(totals)='object' AND (jsonb_typeof(proof)='null' OR (jsonb_typeof(proof)='object' AND proof ? 'citation_id' AND proof->>'citation_id' ~ '^L[1-9][0-9]*$'))",
    ),
    (
        "dispute_tickets",
        "ck_ticket_kind",
        "reason_code IN ('REFUND_NOT_DEDUCTED','OTHER') AND recommendation IN ('','DEDUCT_REFUND','KEEP_GROSS')",
    ),
    (
        "dispute_tickets",
        "ck_ticket_proof",
        "jsonb_typeof(proof)='null' OR (jsonb_typeof(proof)='object' AND proof ? 'citation_id' AND proof->>'citation_id' ~ '^L[1-9][0-9]*$')",
    ),
)


def upgrade() -> None:
    for table, name, condition in _CHECKS:
        op.create_check_constraint(name, table, condition)
    op.execute("""
    CREATE TABLE ai_quota_policies (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL, limits JSONB NOT NULL,
        CONSTRAINT ck_quota_version CHECK (version>=1 AND jsonb_typeof(limits)='object')
    )
    """)
    op.execute("""
    CREATE TABLE ai_quota_revisions (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL, tenant TEXT NOT NULL REFERENCES ai_quota_policies(record_id),
        policy_version BIGINT NOT NULL, limits JSONB NOT NULL, actor TEXT NOT NULL, applied_at TIMESTAMPTZ NOT NULL,
        CONSTRAINT ck_quota_revision CHECK (version=1 AND policy_version>=1 AND jsonb_typeof(limits)='object'),
        CONSTRAINT uq_quota_revision UNIQUE(tenant,policy_version)
    )
    """)
    op.execute("""
    ALTER TABLE ai_quota_policies ADD CONSTRAINT fk_quota_revision
    FOREIGN KEY(record_id,version) REFERENCES ai_quota_revisions(tenant,policy_version)
    DEFERRABLE INITIALLY DEFERRED
    """)
    op.execute("""
    CREATE TABLE ai_dispatch_queues (
        record_id TEXT PRIMARY KEY REFERENCES ai_quota_policies(record_id),
        version BIGINT NOT NULL, waiting JSONB NOT NULL, running JSONB NOT NULL, last_department TEXT NOT NULL,
        CONSTRAINT ck_dispatch_queue CHECK (version>=1 AND jsonb_typeof(waiting)='array' AND jsonb_typeof(running)='array' AND jsonb_array_length(waiting)<=128 AND jsonb_array_length(running)<=128)
    )
    """)
    op.execute("""
    CREATE TABLE ai_usage_accounts (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL, period TEXT NOT NULL,
        level TEXT NOT NULL, held BIGINT NOT NULL, spent BIGINT NOT NULL, minute BIGINT NOT NULL, calls INT NOT NULL,
        CONSTRAINT ck_usage_level CHECK (level IN ('USER','DEPARTMENT')),
        CONSTRAINT ck_usage_counters CHECK (version>=1 AND held>=0 AND spent>=0 AND calls>=1 AND minute>=0)
    )
    """)
    op.execute("""
    CREATE TABLE ai_charges (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL,
        tenant TEXT NOT NULL REFERENCES ai_quota_policies(record_id), department TEXT NOT NULL, owner TEXT NOT NULL,
        request_id TEXT NOT NULL, user_account TEXT NOT NULL, department_account TEXT NOT NULL, phase TEXT NOT NULL, model TEXT NOT NULL,
        state TEXT NOT NULL, planned INT NOT NULL, actual BIGINT NOT NULL, policy_version BIGINT NOT NULL,
        reason TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL, ready_at TIMESTAMPTZ NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL, reconciliation TEXT NOT NULL,
        wait_ms BIGINT NOT NULL, provider_ms BIGINT NOT NULL,
        CONSTRAINT ck_charge_time CHECK (wait_ms>=0 AND provider_ms>=0),
        CONSTRAINT ck_charge_version CHECK (version>=1 AND policy_version>=1 AND planned BETWEEN 1 AND 4194304 AND actual BETWEEN 0 AND 1000000000 AND (state='SETTLED' OR actual=0)),
        CONSTRAINT fk_charge_policy FOREIGN KEY(tenant,policy_version) REFERENCES ai_quota_revisions(tenant,policy_version),
        CONSTRAINT ck_charge_reason CHECK (reason IN ('','DISABLED','USER_BUDGET','DEPARTMENT_BUDGET','USER_RATE','DEPARTMENT_RATE','QUEUE_FULL','QUEUE_TIMEOUT','POLICY_CHANGED','OVERRUN','CANCELLED','USAGE_UNCONFIRMED','LEASE_EXPIRED','RECONCILED','RECONCILED_OVERRUN')),
        CONSTRAINT uq_charge_operation UNIQUE(tenant,owner,request_id,phase),
        CONSTRAINT ck_charge_phase CHECK (phase IN ('PLAN','ANSWER')),
        CONSTRAINT ck_charge_state CHECK (state IN ('WAITING','RESERVED','SENT','SETTLED','REFUNDED','UNKNOWN','REJECTED'))
    )
    """)
    op.execute(
        "CREATE INDEX charge_deadline_idx ON ai_charges(ready_at,record_id) WHERE state IN ('WAITING','RESERVED','SENT')"
    )
    op.execute("CREATE INDEX charge_by_user_idx ON ai_charges(tenant,owner,record_id)")
    op.execute("CREATE INDEX charge_unknown_idx ON ai_charges(tenant,state,record_id)")
    op.execute("""
    CREATE FUNCTION deny_ai_history_change() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'Committed AI accounting history is immutable'; END $$
    """)
    op.execute("""
    CREATE TRIGGER keep_policy_revision BEFORE UPDATE OR DELETE ON ai_quota_revisions
    FOR EACH ROW EXECUTE FUNCTION deny_ai_history_change()
    """)
    op.execute("""
    CREATE TRIGGER keep_settled_charge BEFORE UPDATE OR DELETE ON ai_charges
    FOR EACH ROW WHEN (OLD.state IN ('SETTLED','REFUNDED','REJECTED'))
    EXECUTE FUNCTION deny_ai_history_change()
    """)


def downgrade() -> None:
    op.execute("ALTER TABLE ai_quota_policies DROP CONSTRAINT fk_quota_revision")
    for name in (
        "ai_charges",
        "ai_usage_accounts",
        "ai_dispatch_queues",
        "ai_quota_revisions",
        "ai_quota_policies",
    ):
        op.execute("DROP TABLE " + name)
    op.execute("DROP FUNCTION deny_ai_history_change()")
    for table, name, _ in reversed(_CHECKS):
        op.drop_constraint(name, table, type_="check")
