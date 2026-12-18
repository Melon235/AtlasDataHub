"""Transactional outbox and fenced worker leases."""

from alembic import op

revision = "20261219_0004"
down_revision = "20261219_0003"


def upgrade() -> None:
    op.execute("""
    CREATE TABLE outbox_events (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL,
        state TEXT NOT NULL, ready_at TIMESTAMPTZ NOT NULL,
        CONSTRAINT ck_event_state CHECK ((version=1 AND state='PENDING') OR (version=2 AND state='SENT'))
    )
    """)
    op.execute(
        "CREATE INDEX event_due_idx ON outbox_events(ready_at,record_id) WHERE state='PENDING'"
    )
    op.execute("""
    CREATE TABLE async_jobs (
        record_id TEXT PRIMARY KEY REFERENCES outbox_events(record_id),
        version BIGINT NOT NULL, tenant TEXT NOT NULL, owner TEXT NOT NULL,
        domain_id TEXT NOT NULL REFERENCES domains(domain_id),
        kind TEXT NOT NULL, subject TEXT NOT NULL, subject_version BIGINT NOT NULL,
        state TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL, ready_at TIMESTAMPTZ NOT NULL,
        fence BIGINT NOT NULL, attempts INT NOT NULL, failure TEXT NOT NULL,
        worker TEXT NOT NULL, result_id TEXT NOT NULL,
        CONSTRAINT ck_job_revision CHECK (version>=1 AND fence>=0 AND attempts>=0 AND subject_version>=1),
        CONSTRAINT ck_job_owner CHECK ((state='RUNNING')=(worker<>'')),
        CONSTRAINT ck_job_state CHECK (state IN ('PENDING','READY','RUNNING','RETRY','SUCCEEDED','FAILED','CANCELLED','UNKNOWN','BLOCKED'))
    )
    """)
    op.execute(
        "CREATE INDEX job_due_idx ON async_jobs(ready_at,record_id) WHERE state IN ('READY','RETRY','RUNNING')"
    )
    op.execute("CREATE INDEX job_state_idx ON async_jobs(tenant,domain_id,state,record_id)")
    op.execute("CREATE INDEX job_owner_idx ON async_jobs(owner,record_id)")
    op.execute("""
    CREATE TABLE quality_reviews (
        record_id TEXT PRIMARY KEY REFERENCES async_jobs(record_id),
        version BIGINT NOT NULL, request JSONB NOT NULL, snapshot_id TEXT NOT NULL,
        findings JSONB NOT NULL, result TEXT NOT NULL,
        CONSTRAINT ck_review_result CHECK (
            (version=1 AND result='PENDING' AND snapshot_id='') OR
            (version=2 AND result IN ('PASS','FLAGGED') AND snapshot_id<>''))
    )
    """)
    op.execute("""
    CREATE TABLE job_effects (
        record_id TEXT PRIMARY KEY REFERENCES async_jobs(record_id),
        version BIGINT NOT NULL, fence BIGINT NOT NULL, result_id TEXT NOT NULL,
        completed_at TIMESTAMPTZ NOT NULL,
        CONSTRAINT ck_effect_fence CHECK (version=1 AND fence>=1)
    )
    """)
    op.execute("""
    CREATE TABLE inbox_notices (
        record_id TEXT PRIMARY KEY REFERENCES async_jobs(record_id),
        version BIGINT NOT NULL, owner TEXT NOT NULL, tenant TEXT NOT NULL,
        domain_id TEXT NOT NULL REFERENCES domains(domain_id),
        kind TEXT NOT NULL, subject TEXT NOT NULL, subject_version BIGINT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL,
        CONSTRAINT ck_notice_version CHECK (version=1 AND subject_version>=1)
    )
    """)
    op.execute("CREATE INDEX notice_owner_idx ON inbox_notices(owner,domain_id,record_id)")


def downgrade() -> None:
    op.execute("DROP TABLE quality_reviews")
    for name in ("inbox_notices", "job_effects", "async_jobs", "outbox_events"):
        op.execute("DROP TABLE " + name)
