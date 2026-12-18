"""Versioned delegation, monthly feeds, delivery schedules and bounded fan-out."""

from alembic import op

revision = "20261219_0007"
down_revision = "20261219_0006"

_BASE = "'ACCESS_CHANGED','ACCESS_EXPIRE','QUALITY_CHECK','REPORT_RECOMPUTE','REPORT_NOTICE'"


def _kinds(choices: str) -> None:
    for table, name in (("async_jobs", "ck_job_kind"), ("inbox_notices", "ck_notice_kind")):
        op.drop_constraint(name, table, type_="check")
        op.create_check_constraint(name, table, f"kind IN ({choices})")


def upgrade() -> None:
    _kinds(_BASE + ",'REPORT_DELIVERY'")
    op.execute("""
    CREATE TABLE account_authorities (
        record_id TEXT PRIMARY KEY REFERENCES account_sessions(record_id),
        version BIGINT NOT NULL, principal JSONB NOT NULL, enabled BOOLEAN NOT NULL,
        CONSTRAINT ck_authority CHECK (version>=1 AND jsonb_typeof(principal)='object'
          AND principal ?& ARRAY['principal_id','authorized_domains','principal_type','roles','clearance']
          AND jsonb_typeof(principal->'authorized_domains')='array'
          AND jsonb_array_length(principal->'authorized_domains')>0)
    )
    """)
    op.execute("""
    CREATE TABLE report_series (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL,
        latest_report TEXT NOT NULL REFERENCES monthly_reports(record_id), latest_period TEXT NOT NULL,
        CONSTRAINT ck_series CHECK (version>=1 AND latest_period ~ '^20[0-9]{2}-(0[1-9]|1[0-2])$')
    )
    """)
    # The first three components have closed alphabets. The final component is the metric code.
    op.execute("""
    INSERT INTO report_series (record_id, version, latest_report, latest_period)
    SELECT DISTINCT ON (series) series, 1, record_id, period
    FROM (SELECT tenant || '/' || domain_id || '/' || (month->>'region') || '/' ||
                 (month->>'metric_code') AS series, record_id, month->>'period' AS period
          FROM monthly_reports) months
    ORDER BY series, period DESC, record_id
    """)
    op.execute("""
    CREATE TABLE report_subscriptions (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL,
        owner TEXT NOT NULL REFERENCES account_authorities(record_id), tenant TEXT NOT NULL,
        domain_id TEXT NOT NULL REFERENCES domains(domain_id),
        series TEXT NOT NULL REFERENCES report_series(record_id),
        anchor TEXT NOT NULL REFERENCES monthly_reports(record_id),
        authority_version BIGINT NOT NULL, start_after BIGINT NOT NULL,
        schedule JSONB NOT NULL, frequency TEXT NOT NULL, state TEXT NOT NULL,
        changed_at TIMESTAMPTZ NOT NULL,
        CONSTRAINT uq_subscription UNIQUE (owner,series),
        CONSTRAINT ck_subscription_version CHECK (version>=1 AND authority_version>=1 AND start_after>=1),
        CONSTRAINT ck_subscription_state CHECK (state IN ('ACTIVE','PAUSED','SUSPENDED','CANCELLED')),
        CONSTRAINT ck_subscription_schedule CHECK (
            frequency IN ('PUBLISHED','DAILY','WEEKLY','MONTHLY') AND jsonb_typeof(schedule)='object'
            AND schedule ?& ARRAY['frequency','timezone','minute_of_day','day']
            AND schedule->>'frequency'=frequency AND schedule->>'timezone' IN ('Asia/Shanghai','UTC','Europe/London','America/New_York')
            AND CASE WHEN frequency='PUBLISHED' THEN schedule->'minute_of_day'='null'::jsonb
                ELSE jsonb_typeof(schedule->'minute_of_day')='number' AND (schedule->>'minute_of_day')::int BETWEEN 0 AND 1439 END
            AND CASE WHEN frequency IN ('DAILY','PUBLISHED') THEN schedule->'day'='null'::jsonb
                ELSE jsonb_typeof(schedule->'day')='number' AND (schedule->>'day')::int BETWEEN 1 AND
                    CASE WHEN frequency='WEEKLY' THEN 7 ELSE 31 END END)
    )
    """)
    op.execute(
        "CREATE INDEX subscription_page_idx ON report_subscriptions(series,record_id) WHERE state='ACTIVE' AND frequency='PUBLISHED'"
    )
    op.execute(
        "CREATE INDEX subscription_owner_idx ON report_subscriptions(owner,domain_id,record_id)"
    )
    op.execute("""
    CREATE TABLE subscription_alarms (
        record_id TEXT PRIMARY KEY REFERENCES report_subscriptions(record_id), version BIGINT NOT NULL,
        state TEXT NOT NULL, ready_at TIMESTAMPTZ NOT NULL, last_job TEXT NOT NULL,
        CONSTRAINT ck_alarm CHECK (version>=1 AND state IN ('WAITING','STOPPED'))
    )
    """)
    op.execute(
        "CREATE INDEX subscription_due_idx ON subscription_alarms(ready_at,record_id) WHERE state='WAITING'"
    )
    op.execute("""
    CREATE TABLE report_fanouts (
        record_id TEXT PRIMARY KEY REFERENCES report_editions(record_id), version BIGINT NOT NULL,
        series TEXT NOT NULL REFERENCES report_series(record_id), sequence BIGINT NOT NULL,
        state TEXT NOT NULL, ready_at TIMESTAMPTZ NOT NULL, cursor TEXT NOT NULL, queued BIGINT NOT NULL,
        CONSTRAINT uq_fanout UNIQUE(series,sequence),
        CONSTRAINT ck_fanout CHECK (version>=1 AND sequence>=1 AND queued>=0 AND state IN ('WAITING','DONE'))
    )
    """)
    op.execute(
        "CREATE INDEX fanout_due_idx ON report_fanouts(ready_at,record_id) WHERE state='WAITING'"
    )
    op.execute("""
    CREATE TABLE report_deliveries (
        record_id TEXT PRIMARY KEY REFERENCES async_jobs(record_id), version BIGINT NOT NULL,
        subscription_id TEXT NOT NULL REFERENCES report_subscriptions(record_id),
        authority_version BIGINT NOT NULL, edition_id TEXT NOT NULL REFERENCES report_editions(record_id), slot TEXT NOT NULL,
        scheduled_at TIMESTAMPTZ NOT NULL, acknowledged BOOLEAN NOT NULL,
        CONSTRAINT uq_delivery_slot UNIQUE(subscription_id,slot),
        CONSTRAINT ck_delivery CHECK (authority_version>=1 AND ((version=1 AND NOT acknowledged) OR (version=2 AND acknowledged)))
    )
    """)


def downgrade() -> None:
    for table in (
        "report_deliveries",
        "report_fanouts",
        "subscription_alarms",
        "report_subscriptions",
        "report_series",
        "account_authorities",
    ):
        op.drop_table(table)
    for table in ("inbox_notices", "job_effects"):
        op.execute(
            f"DELETE FROM {table} WHERE record_id IN (SELECT record_id FROM async_jobs WHERE kind='REPORT_DELIVERY')"
        )
    op.execute("""
    WITH removed AS (DELETE FROM async_jobs WHERE kind='REPORT_DELIVERY' RETURNING record_id)
    DELETE FROM outbox_events WHERE record_id IN (SELECT record_id FROM removed)
    """)
    actions = "('subscribe_report','change_subscription','ack_delivery')"
    op.execute(
        f"DELETE FROM command_attempts WHERE receipt_id IN (SELECT record_id FROM command_receipts WHERE action IN {actions})"
    )
    op.execute(f"DELETE FROM command_receipts WHERE action IN {actions}")
    _kinds(_BASE)
