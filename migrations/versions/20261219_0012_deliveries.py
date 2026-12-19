"""Persist independent source declarations, staged parts and posting checkpoints."""

from alembic import op

revision = "20261219_0012"
down_revision = "20261219_0011"


def upgrade() -> None:
    # Existing books retain their original synchronous contract. Old binaries
    # cannot create a new ungoverned book once the defaults have been dropped.
    op.execute("""
        ALTER TABLE finance_books
            ADD COLUMN required_sources jsonb NOT NULL DEFAULT '[]',
            ADD COLUMN deliveries jsonb NOT NULL DEFAULT '[]',
            ADD CHECK (jsonb_typeof(required_sources)='array'
                AND jsonb_array_length(required_sources)<=2
                AND jsonb_typeof(deliveries)='array'
                AND jsonb_array_length(deliveries)<=jsonb_array_length(required_sources))
    """)
    op.execute("""
        ALTER TABLE finance_books ALTER COLUMN required_sources DROP DEFAULT,
            ALTER COLUMN deliveries DROP DEFAULT
    """)
    op.execute("""
        CREATE TABLE finance_deliveries (
            record_id TEXT PRIMARY KEY, version BIGINT NOT NULL CHECK(version>=1),
            book_id TEXT NOT NULL REFERENCES finance_books(record_id), tenant TEXT NOT NULL,
            declaration JSONB NOT NULL, owner TEXT NOT NULL, authority BIGINT NOT NULL CHECK(authority>0),
            ready_at TIMESTAMPTZ NOT NULL, created_at TIMESTAMPTZ NOT NULL, sealed_at TIMESTAMPTZ,
            state TEXT NOT NULL, failure TEXT NOT NULL, suspended_by TEXT, explanation TEXT NOT NULL,
            inherited INTEGER NOT NULL, processed INTEGER NOT NULL, posted JSONB NOT NULL,
            prefix TEXT NOT NULL CHECK(prefix ~ '^[a-f0-9]{64}$'),
            CHECK(declaration->>'source' IN ('ERP','BANK')),
            CHECK(state IN ('RECEIVING','READY','BLOCKED','POSTED','SUPERSEDED')),
            CHECK(inherited>=0 AND processed BETWEEN inherited AND (declaration->>'parts')::integer
                AND (declaration->>'parts')::integer BETWEEN 0 AND 20000),
            CHECK(state NOT IN ('READY','POSTED') OR (sealed_at IS NOT NULL AND failure='')),
            CHECK(state<>'POSTED' OR (processed=(declaration->>'parts')::integer
                AND posted=declaration->'expected' AND prefix=declaration->>'digest')),
            CHECK(state<>'BLOCKED' OR failure<>'')
        )
    """)
    op.execute("""
        CREATE UNIQUE INDEX finance_delivery_revision_idx ON finance_deliveries
            (book_id,(declaration->>'source'),(declaration->>'revision'))
    """)
    op.execute("""
        CREATE UNIQUE INDEX finance_active_source_idx ON finance_deliveries
            (book_id,(declaration->>'source')) WHERE state<>'SUPERSEDED'
    """)
    op.execute("""
        CREATE INDEX finance_delivery_work_idx ON finance_deliveries
            (ready_at,record_id) WHERE state='READY'
    """)
    op.execute("""
        CREATE TABLE finance_delivery_parts (
            record_id TEXT PRIMARY KEY, version BIGINT NOT NULL CHECK(version=1),
            delivery_id TEXT NOT NULL REFERENCES finance_deliveries(record_id),
            ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 1 AND 20000),
            digest TEXT NOT NULL CHECK(digest ~ '^[a-f0-9]{64}$'), totals JSONB NOT NULL,
            sender TEXT NOT NULL, authority BIGINT NOT NULL CHECK(authority>0),
            received_at TIMESTAMPTZ NOT NULL, batch JSONB NOT NULL,
            UNIQUE(delivery_id,ordinal),
            CHECK(jsonb_array_length(batch->'entries') BETWEEN 1 AND 200)
        )
    """)
    op.execute("""
        CREATE TABLE finance_posted_parts (
            record_id TEXT PRIMARY KEY, version BIGINT NOT NULL CHECK(version=1),
            book_id TEXT NOT NULL REFERENCES finance_books(record_id),
            source TEXT NOT NULL CHECK(source IN ('ERP','BANK')),
            ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 1 AND 20000),
            delivery_id TEXT NOT NULL REFERENCES finance_deliveries(record_id),
            part_id TEXT NOT NULL UNIQUE REFERENCES finance_delivery_parts(record_id),
            book_version BIGINT NOT NULL CHECK(book_version>=1),
            prefix TEXT NOT NULL CHECK(prefix ~ '^[a-f0-9]{64}$'), posted_at TIMESTAMPTZ NOT NULL,
            UNIQUE(book_id,source,ordinal)
        )
    """)
    op.execute("""
        CREATE TRIGGER preserve_settlement_sources BEFORE UPDATE OF required_sources
        ON finance_books FOR EACH ROW WHEN (OLD.required_sources IS DISTINCT FROM NEW.required_sources)
        EXECUTE FUNCTION deny_report_change()
    """)
    op.execute("""
        CREATE TRIGGER preserve_delivery_declaration BEFORE UPDATE ON finance_deliveries
        FOR EACH ROW WHEN (
            (OLD.record_id,OLD.tenant,OLD.book_id,OLD.declaration,OLD.owner,OLD.authority,
             OLD.created_at,OLD.inherited) IS DISTINCT FROM
            (NEW.record_id,NEW.tenant,NEW.book_id,NEW.declaration,NEW.owner,NEW.authority,
             NEW.created_at,NEW.inherited)
            OR NEW.version<>OLD.version+1
            OR NEW.processed<OLD.processed
            OR (OLD.sealed_at IS NOT NULL AND OLD.sealed_at IS DISTINCT FROM NEW.sealed_at)
            OR (OLD.processed=NEW.processed AND (OLD.posted,OLD.prefix) IS DISTINCT FROM (NEW.posted,NEW.prefix))
            OR (OLD.processed<>NEW.processed AND OLD.state<>'READY')
            OR OLD.state='SUPERSEDED'
            OR (OLD.state IN ('POSTED','BLOCKED') AND NEW.state<>'SUPERSEDED')
            OR (OLD.state='READY' AND NEW.state NOT IN ('BLOCKED','READY','POSTED'))
        ) EXECUTE FUNCTION deny_report_change()
    """)
    op.execute("""
        CREATE TRIGGER keep_delivery_history BEFORE DELETE ON finance_deliveries
        FOR EACH ROW EXECUTE FUNCTION deny_report_change()
    """)
    for name in ("finance_delivery_parts", "finance_posted_parts"):
        op.execute(
            "CREATE TRIGGER keep_immutable BEFORE UPDATE OR DELETE ON "
            + name
            + " FOR EACH ROW EXECUTE FUNCTION deny_report_change()"
        )


def downgrade() -> None:
    op.execute("LOCK TABLE finance_books, finance_deliveries IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT FROM finance_books WHERE required_sources<>'[]'::jsonb)
                OR EXISTS (SELECT FROM finance_deliveries) THEN
                RAISE EXCEPTION 'Retain the finance schema while delivery books exist';
            END IF;
        END $$
    """)
    for name in ("finance_posted_parts", "finance_delivery_parts", "finance_deliveries"):
        op.drop_table(name)
    op.execute("DROP TRIGGER preserve_settlement_sources ON finance_books")
    op.drop_column("finance_books", "deliveries")
    op.drop_column("finance_books", "required_sources")
