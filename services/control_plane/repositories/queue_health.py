"""A bounded set of aggregate signals. No tenant or application identifiers leave the store."""

from collections.abc import Iterable
from datetime import datetime
from typing import Literal

from psycopg import sql
from pydantic import Field

from services.control_plane.schemas.contracts import FrozenContractModel
from services.control_plane.schemas.deliveries import Delivery
from services.control_plane.schemas.exports import Retention
from services.control_plane.schemas.jobs import KINDS, Job, Lane, Outbox, assigned_lane
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.reports import DisputeFanout
from services.control_plane.schemas.subscriptions import Alarm, Fanout

Category = Literal[
    "outbox",
    "ready",
    "retry",
    "expired",
    "blocked",
    "failed",
    "unknown",
    "fanout",
    "timer",
    "purge",
    "recoveries",
]


class QueueSample(FrozenContractModel):
    lane: Lane
    category: Category
    count: int = Field(ge=0)
    age: float = Field(ge=0, allow_inf_nan=False)


def memory_health(rows: Iterable[VersionedRecord], now: datetime) -> list[QueueSample]:
    counts: dict[tuple[Lane, Category], tuple[int, float]] = {}

    def observe(lane: Lane, category: Category, at: datetime, weight: int = 1) -> None:
        count, age = counts.get((lane, category), (0, 0.0))
        counts[lane, category] = (count + weight, max(age, (now - at).total_seconds()))

    for row in rows:
        if isinstance(row, Job):
            lane = assigned_lane(row.kind)
            if row.recoveries:
                observe(lane, "recoveries", now, row.recoveries)
            if row.state in ("FAILED", "UNKNOWN", "BLOCKED") or row.ready_at <= now:
                mapping: dict[str, Category] = {
                    "READY": "ready",
                    "RETRY": "retry",
                    "RUNNING": "expired",
                    "FAILED": "failed",
                    "UNKNOWN": "unknown",
                    "BLOCKED": "blocked",
                }
                if row.state in mapping:
                    observe(lane, mapping[row.state], row.ready_at)
        elif isinstance(row, Outbox) and row.state == "PENDING" and row.ready_at <= now:
            observe(row.lane, "outbox", row.ready_at)
        elif (
            isinstance(row, (Fanout, DisputeFanout, Alarm))
            and row.state == "WAITING"
            and row.ready_at <= now
        ):
            observe("notifications", "timer" if isinstance(row, Alarm) else "fanout", row.ready_at)
        elif isinstance(row, Retention) and row.state == "HELD" and row.ready_at <= now:
            observe("exports", "purge", row.ready_at)
    return [QueueSample(lane=k, category=c, count=n, age=t) for (k, c), (n, t) in counts.items()]


def _aggregate() -> sql.Composed:
    # Match the partial indexes for outstanding work, excluding successful history.
    routing = sql.SQL("CASE {} END").format(
        sql.SQL(" ").join(
            sql.SQL("WHEN kind IN ({}) THEN {}").format(
                sql.SQL(",").join(map(sql.Literal, kinds)), sql.Literal(lane)
            )
            for lane, kinds in KINDS.items()
        )
    )
    return sql.SQL("""
      WITH pending(lane,category,n,oldest) AS (
        SELECT lane,'outbox',count(*),min(ready_at) FROM outbox_events
          WHERE state='PENDING' AND ready_at<=statement_timestamp() GROUP BY lane
        UNION ALL
        SELECT {route},CASE WHEN state='RUNNING' THEN 'expired' ELSE lower(state) END,count(*),min(ready_at)
          FROM async_jobs WHERE (state IN ('READY','RETRY','RUNNING') AND ready_at<=statement_timestamp())
             OR state IN ('BLOCKED','UNKNOWN','FAILED') GROUP BY kind,state
        UNION ALL
        SELECT {route},'recoveries',sum(recoveries),statement_timestamp() FROM async_jobs
          WHERE recoveries>0 GROUP BY kind
        UNION ALL
        SELECT 'notifications','fanout',count(*),min(ready_at) FROM report_fanouts
          WHERE state='WAITING' AND ready_at<=statement_timestamp()
        UNION ALL
        SELECT 'notifications','fanout',count(*),min(ready_at) FROM dispute_fanouts
          WHERE state='WAITING' AND ready_at<=statement_timestamp()
        UNION ALL
        SELECT 'notifications','timer',count(*),min(ready_at) FROM subscription_alarms
          WHERE state='WAITING' AND ready_at<=statement_timestamp()
        UNION ALL
        SELECT 'exports','purge',count(*),min(ready_at) FROM export_retention
          WHERE state='HELD' AND ready_at<=statement_timestamp()
      )
      SELECT lane,category,sum(n)::bigint AS count,
             greatest(0,extract(epoch FROM statement_timestamp()-min(oldest)))::float8 AS age
        FROM pending WHERE n>0 GROUP BY lane,category
    """).format(route=routing)


QUEUE_HEALTH = _aggregate()

DeliveryState = Literal["RECEIVING", "READY", "BLOCKED"]


class DeliverySample(FrozenContractModel):
    state: DeliveryState
    count: int = Field(ge=0)
    remaining: int = Field(ge=0)
    idle: float = Field(ge=0, allow_inf_nan=False)


def memory_deliveries(rows: Iterable[VersionedRecord], now: datetime) -> list[DeliverySample]:
    counts: dict[DeliveryState, tuple[int, int, float]] = {}
    for row in rows:
        if isinstance(row, Delivery) and row.state in ("RECEIVING", "READY", "BLOCKED"):
            n, left, age = counts.get(row.state, (0, 0, 0.0))
            counts[row.state] = (
                n + 1,
                left + row.declaration.parts - row.processed,
                max(age, (now - row.ready_at).total_seconds()),
            )
    return [
        DeliverySample(state=k, count=n, remaining=left, idle=age)
        for k, (n, left, age) in counts.items()
    ]


# The declaration is tiny and does not include any event payload. Read only
# active headers, never join the potentially multi-million-row journal.
DELIVERY_HEALTH = sql.SQL("""
    SELECT state,count(*) AS count,
        sum((declaration->>'parts')::integer-processed)::bigint AS remaining,
        greatest(0,extract(epoch FROM statement_timestamp()-min(ready_at)))::float8 AS idle
    FROM finance_deliveries
    WHERE state IN ('RECEIVING','READY','BLOCKED')
    GROUP BY state
""").format()
