"""Checkpointed exports, encrypted pages and scheduled retention."""

from alembic import op

revision = "20261219_0008"
down_revision = "20261219_0007"

_PREVIOUS = "'ACCESS_CHANGED','ACCESS_EXPIRE','QUALITY_CHECK','REPORT_RECOMPUTE','REPORT_NOTICE','REPORT_DELIVERY'"


def _kinds(choices: str) -> None:
    for table, name in (("async_jobs", "ck_job_kind"), ("inbox_notices", "ck_notice_kind")):
        op.drop_constraint(name, table, type_="check")
        op.create_check_constraint(name, table, f"kind IN ({choices})")


def upgrade() -> None:
    _kinds(_PREVIOUS + ",'REPORT_EXPORT'")
    op.execute(
        "CREATE INDEX export_job_due_idx ON async_jobs(ready_at,record_id) WHERE kind='REPORT_EXPORT' AND state IN ('READY','RETRY','RUNNING')"
    )
    op.execute(
        "CREATE INDEX other_job_due_idx ON async_jobs(ready_at,record_id) WHERE kind<>'REPORT_EXPORT' AND state IN ('READY','RETRY','RUNNING')"
    )
    op.execute("""
    CREATE TABLE report_exports (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL,
        tenant TEXT NOT NULL, owner TEXT NOT NULL REFERENCES account_authorities(record_id),
        domain_id TEXT NOT NULL REFERENCES domains(domain_id),
        report_id TEXT NOT NULL REFERENCES monthly_reports(record_id),
        edition_id TEXT NOT NULL REFERENCES report_editions(record_id),
        job_id TEXT NOT NULL UNIQUE REFERENCES async_jobs(record_id), purpose TEXT NOT NULL,
        authority_version BIGINT NOT NULL, epoch BIGINT NOT NULL, policy_digest TEXT NOT NULL,
        dedup TEXT NOT NULL, key_id TEXT NOT NULL, state TEXT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL, expires_at TIMESTAMPTZ NOT NULL,
        total_rows BIGINT NOT NULL, rows_written BIGINT NOT NULL,
        size_bytes BIGINT NOT NULL, parts INT NOT NULL, last_order_id BIGINT NOT NULL,
        gross_cents BIGINT NOT NULL, refund_cents BIGINT NOT NULL, sha256 TEXT NOT NULL,
        CONSTRAINT ck_export_source CHECK (
            version>=1 AND authority_version>=1 AND epoch>=1 AND expires_at>created_at
            AND policy_digest ~ '^[0-9a-f]{64}$' AND key_id ~ '^[0-9a-f]{64}$'
            AND (dedup='' OR dedup ~ '^[0-9a-f]{64}$')),
        CONSTRAINT ck_export_purpose CHECK (purpose IN ('RECONCILIATION','MONTH_CLOSE','INTERNAL_AUDIT')),
        CONSTRAINT ck_export_progress CHECK (
            total_rows BETWEEN 1 AND 1000000 AND rows_written BETWEEN 0 AND total_rows
            AND parts=(rows_written+999)/1000 AND size_bytes BETWEEN 0 AND 100663296
            AND last_order_id>=0 AND gross_cents BETWEEN 0 AND 10000000000000000
            AND refund_cents BETWEEN 0 AND 10000000000000000
            AND ((rows_written=0)=(last_order_id=0)) AND ((rows_written=0)=(size_bytes=0))
            AND (state<>'QUEUED' OR rows_written=0)
            AND (state<>'WRITING' OR (rows_written>0 AND rows_written<total_rows AND mod(rows_written,1000)=0))),
        CONSTRAINT ck_export_state CHECK (
            state IN ('QUEUED','WRITING','VERIFYING','READY','CANCELLED','EXPIRED','BLOCKED','FAILED')
            AND ((state='READY' AND sha256 ~ '^[0-9a-f]{64}$') OR (state<>'READY' AND sha256=''))
            AND ((state IN ('QUEUED','WRITING','VERIFYING','READY'))=(dedup<>''))
            AND (state NOT IN ('READY','VERIFYING') OR (rows_written=total_rows AND size_bytes>0)))
    )
    """)
    op.execute("CREATE UNIQUE INDEX export_duplicate_idx ON report_exports(dedup) WHERE dedup<>''")
    op.execute("CREATE INDEX export_owner_idx ON report_exports(owner,domain_id,record_id)")
    op.execute("""
    CREATE TABLE export_parts (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL,
        export_id TEXT NOT NULL REFERENCES report_exports(record_id),
        ordinal INT NOT NULL, byte_start BIGINT NOT NULL, length INT NOT NULL,
        row_count INT NOT NULL, sql_trace TEXT NOT NULL, ciphertext TEXT NOT NULL,
        CONSTRAINT uq_export_position UNIQUE(export_id,byte_start),
        CONSTRAINT uq_export_ordinal UNIQUE(export_id,ordinal),
        CONSTRAINT ck_export_part CHECK (version=1 AND ordinal BETWEEN 0 AND 999
            AND byte_start>=0 AND length BETWEEN 1 AND 131072 AND byte_start+length<=100663296
            AND row_count BETWEEN 1 AND 1000 AND sql_trace ~ '^[0-9a-f]{32}$'
            AND octet_length(ciphertext) BETWEEN 40 AND 175000)
    )
    """)
    op.execute("""
    CREATE TABLE export_retention (
        record_id TEXT PRIMARY KEY REFERENCES report_exports(record_id),
        version BIGINT NOT NULL, tenant TEXT NOT NULL, owner TEXT NOT NULL,
        state TEXT NOT NULL, ready_at TIMESTAMPTZ NOT NULL,
        CONSTRAINT ck_export_retention CHECK (version>=1 AND state IN ('HELD','PURGED'))
    )
    """)
    op.execute(
        "CREATE INDEX export_expiry_idx ON export_retention(ready_at,record_id) WHERE state='HELD'"
    )
    op.execute(
        "CREATE INDEX export_tenant_capacity_idx ON export_retention(tenant,record_id) WHERE state='HELD'"
    )
    op.execute(
        "CREATE INDEX export_user_capacity_idx ON export_retention(owner,record_id) WHERE state='HELD'"
    )


def downgrade() -> None:
    for table in ("export_retention", "export_parts", "report_exports"):
        op.drop_table(table)
    for table in ("inbox_notices", "job_effects"):
        op.execute(
            f"DELETE FROM {table} WHERE record_id IN (SELECT record_id FROM async_jobs WHERE kind='REPORT_EXPORT')"
        )
    op.execute("""
    WITH removed AS (DELETE FROM async_jobs WHERE kind='REPORT_EXPORT' RETURNING record_id)
    DELETE FROM outbox_events WHERE record_id IN (SELECT record_id FROM removed)
    """)
    actions = "('request_export','cancel_export')"
    op.execute(
        f"DELETE FROM command_attempts WHERE receipt_id IN (SELECT record_id FROM command_receipts WHERE action IN {actions})"
    )
    op.execute(f"DELETE FROM command_receipts WHERE action IN {actions}")
    op.drop_index("export_job_due_idx", table_name="async_jobs")
    op.drop_index("other_job_due_idx", table_name="async_jobs")
    _kinds(_PREVIOUS)
