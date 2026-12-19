"""Separate terminal dispute publication from per-recipient work."""

from alembic import op

revision = "20261219_0009"
down_revision = "20261219_0008"


def upgrade() -> None:
    # Keep the expression identical to the conservative ASCII binding lookup.
    op.execute(r"""
        CREATE INDEX binding_physical_name_idx ON asset_bindings (
            translate(derived_warehouse_table, E'ABCDEFGHIJKLMNOPQRSTUVWXYZ" \t\r\n\f\013', 'abcdefghijklmnopqrstuvwxyz')
        )
    """)
    op.execute("""
        CREATE TABLE dispute_fanouts (
            record_id TEXT PRIMARY KEY REFERENCES dispute_tickets(record_id),
            version BIGINT NOT NULL, ticket_version BIGINT NOT NULL,
            state TEXT NOT NULL, ready_at TIMESTAMPTZ NOT NULL,
            cursor TEXT NOT NULL, queued BIGINT NOT NULL,
            CHECK (ticket_version >= 2 AND version >= 1 AND state IN ('WAITING','DONE')),
            CHECK ((queued=0 AND version=1 AND cursor='' AND state='WAITING') OR
                   (queued>0 AND version>1 AND cursor ~ '^[0-9a-f]{64}$'))
        )
    """)
    op.execute("""
        CREATE INDEX dispute_fanout_due_idx ON dispute_fanouts(ready_at,record_id)
        WHERE state='WAITING'
    """)
    op.execute("""
        CREATE FUNCTION check_submission_open() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM 1 FROM dispute_tickets WHERE record_id=NEW.ticket_id
                AND state IN ('OPEN','WORKING','REVIEW') FOR SHARE;
            IF NOT FOUND THEN RAISE EXCEPTION 'Cannot append to a closed dispute'; END IF;
            RETURN NEW;
        END $$
    """)
    op.execute("""
        CREATE TRIGGER check_submission_open BEFORE INSERT ON dispute_submissions
        FOR EACH ROW EXECUTE FUNCTION check_submission_open()
    """)


def downgrade() -> None:
    # Never discard an unmaterialized obligation when rolling back a live database.
    op.execute("LOCK TABLE dispute_fanouts IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT FROM dispute_fanouts WHERE state='WAITING') THEN
                RAISE EXCEPTION 'Drain dispute notifications before downgrade';
            END IF;
        END $$
    """)
    op.execute("DROP TRIGGER check_submission_open ON dispute_submissions")
    op.execute("DROP FUNCTION check_submission_open()")
    op.drop_table("dispute_fanouts")
    op.drop_index("binding_physical_name_idx", table_name="asset_bindings")
