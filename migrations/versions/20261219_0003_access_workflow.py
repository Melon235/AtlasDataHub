"""Command deduplication and temporary access workflow."""

from alembic import op

revision = "20261219_0003"
down_revision = "20261219_0002"


def upgrade() -> None:
    op.execute("""
    CREATE TABLE command_receipts (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL,
        actor_key TEXT NOT NULL, action TEXT NOT NULL, fingerprint TEXT NOT NULL,
        entity_id TEXT NOT NULL, entity_version BIGINT NOT NULL,
        original_trace TEXT UNIQUE NOT NULL,
        created_at TIMESTAMPTZ NOT NULL,
        CONSTRAINT ck_receipt_version CHECK (version=1 AND entity_version>=1)
    )
    """)
    op.execute("""
    CREATE TABLE command_attempts (
        record_id TEXT PRIMARY KEY REFERENCES audit_traces(trace_id),
        version BIGINT NOT NULL,
        receipt_id TEXT NOT NULL REFERENCES command_receipts(record_id),
        CONSTRAINT ck_attempt_immutable CHECK (version=1)
    )
    """)
    op.execute("CREATE INDEX command_attempt_receipt_idx ON command_attempts(receipt_id,record_id)")
    op.execute("""
    CREATE TABLE access_cases (
        record_id TEXT PRIMARY KEY, version BIGINT NOT NULL, tenant TEXT NOT NULL,
        applicant_key TEXT NOT NULL, applicant TEXT NOT NULL, department TEXT NOT NULL,
        domain_id TEXT NOT NULL REFERENCES domains(domain_id),
        asset_id TEXT NOT NULL REFERENCES data_assets(asset_id),
        policy_id TEXT NOT NULL REFERENCES rbac_policies(policy_id),
        policy_snapshot TEXT NOT NULL, compliance_required BOOLEAN NOT NULL,
        reason TEXT NOT NULL, state TEXT NOT NULL,
        submitted_at TIMESTAMPTZ NOT NULL, expires_at TIMESTAMPTZ NOT NULL,
        history JSONB NOT NULL,
        CONSTRAINT ck_access_state CHECK (state IN ('MANAGER','OWNER','COMPLIANCE','ACTIVE','REJECTED','WITHDRAWN','REVOKED','EXPIRED')),
        CONSTRAINT ck_access_history CHECK (jsonb_typeof(history)='array' AND jsonb_array_length(history)<=4),
        CONSTRAINT ck_access_window CHECK (version>=1 AND expires_at>submitted_at)
    )
    """)
    op.execute(
        "CREATE INDEX access_actor_idx ON access_cases(applicant_key, state, expires_at, record_id)"
    )
    op.execute("CREATE INDEX access_queue_idx ON access_cases(tenant, domain_id, state, record_id)")
    op.execute("CREATE INDEX access_expiry_idx ON access_cases(state, expires_at)")


def downgrade() -> None:
    op.execute("DROP TABLE access_cases")
    op.execute("DROP TABLE command_attempts")
    op.execute("DROP TABLE command_receipts")
