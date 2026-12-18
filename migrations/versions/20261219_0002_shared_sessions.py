"""Shared, closed-by-default login registry."""

from alembic import op

revision = "20261219_0002"
down_revision = "20261203_0001"


def upgrade() -> None:
    op.execute("""
        CREATE TABLE account_sessions (
            record_id TEXT PRIMARY KEY,
            version BIGINT NOT NULL,
            min_token_iat BIGINT NOT NULL,
            entries JSONB NOT NULL,
            CONSTRAINT ck_sessions_revision CHECK (version >= 1 AND min_token_iat >= 0),
            CONSTRAINT ck_sessions_entries CHECK (
                jsonb_typeof(entries) = 'array' AND jsonb_array_length(entries) <= 128)
        )
    """)


def downgrade() -> None:
    op.execute("DROP TABLE account_sessions")
