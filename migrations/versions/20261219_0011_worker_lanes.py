"""Separate dispatch and claim queues with an explicit lane and persisted lease recoveries."""

from alembic import op

revision = "20261219_0011"
down_revision = "20261219_0010"

_LANES = {
    "critical": "'ACCESS_EXPIRE','QUALITY_CHECK','REPORT_RECOMPUTE'",
    "notifications": "'ACCESS_CHANGED','REPORT_NOTICE','REPORT_DELIVERY'",
    "exports": "'REPORT_EXPORT'",
}


def upgrade() -> None:
    # Pause producers and consumers while migrating. An unknown or orphaned event blocks the upgrade.
    op.execute("LOCK TABLE outbox_events, async_jobs IN ACCESS EXCLUSIVE MODE")
    op.execute("ALTER TABLE outbox_events ADD COLUMN lane TEXT")
    for lane, kinds in _LANES.items():
        op.execute(
            f"UPDATE outbox_events o SET lane='{lane}' FROM async_jobs j "
            f"WHERE o.record_id=j.record_id AND j.kind IN ({kinds})"
        )
        op.execute(
            f"CREATE INDEX claim_{lane}_idx ON async_jobs(ready_at,record_id) "
            f"WHERE state IN ('READY','RETRY','RUNNING') AND kind IN ({kinds})"
        )
    op.execute(
        "ALTER TABLE outbox_events ALTER COLUMN lane SET NOT NULL, "
        "ADD CONSTRAINT ck_outbox_lane CHECK(lane IN ('critical','notifications','exports'))"
    )
    op.execute(
        "CREATE INDEX event_lane_idx ON outbox_events(lane,ready_at,record_id) WHERE state='PENDING'"
    )
    op.execute(
        "ALTER TABLE async_jobs ADD COLUMN recoveries BIGINT NOT NULL DEFAULT 0 CHECK(recoveries>=0 AND recoveries<=fence)"
    )
    op.execute("CREATE INDEX job_recovery_idx ON async_jobs(kind,recoveries) WHERE recoveries>0")
    op.execute(
        "CREATE INDEX job_attention_idx ON async_jobs(state,kind,ready_at) WHERE state IN ('BLOCKED','UNKNOWN','FAILED')"
    )


def downgrade() -> None:
    op.execute("LOCK TABLE outbox_events, async_jobs IN ACCESS EXCLUSIVE MODE")
    op.execute("DROP INDEX job_attention_idx")
    op.execute("DROP INDEX job_recovery_idx")
    op.execute("ALTER TABLE async_jobs DROP COLUMN recoveries")
    op.execute("DROP INDEX event_lane_idx")
    op.execute("ALTER TABLE outbox_events DROP COLUMN lane")
    for lane in _LANES:
        op.execute(f"DROP INDEX claim_{lane}_idx")
