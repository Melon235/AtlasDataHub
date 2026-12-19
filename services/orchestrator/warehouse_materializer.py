"""Owner-only, generation-bound inspection and staging publication evidence."""

import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol
from uuid import uuid4

from psycopg import sql
from psycopg.pq import TransactionStatus

from services.control_plane.schemas.contracts import MaskingStrategy, QualityStatus
from services.control_plane.services.shadow_swap_service import (
    ShadowSwapQualityThresholds,
    table_parts,
)
from services.orchestrator.catalog import Pipeline
from services.orchestrator.masking import (
    PLAINTEXT_PATTERN,
    MaskingVerificationFinding,
    Row,
    StagingQualityReport,
    apply_masking_rules,
    build_pgcrypto_select_expressions,
    evaluate_staging_batch,
    quality_report,
)
from services.warehouse.shadow_swap import (
    InMemoryWarehouseShadowSwapper,
    TableData,
    WarehouseWriterConnection,
    _Cursor,
    _private_stage_comment,
    _relation,
    _transaction,
)


@dataclass
class Inspection:
    table: str
    report: StagingQualityReport
    _write: Callable[[str], None]
    active: bool = True

    def stamp_quality_seal(self, staging_table: str, seal: str) -> None:
        if (
            not self.active
            or staging_table != self.table
            or self.report.quality_status != QualityStatus.PASS
            or not self.report.masking_verified
            or not re.fullmatch(r"atlasdh:staged:[0-9a-f]{64}", seal)
        ):
            raise ValueError("INVALID_QUALITY_SEAL")
        self._write(seal)
        self.active = False


class StagingWarehouseMaterializer(Protocol):
    def source_count(self, p: Pipeline) -> int: ...
    def materialize(self, p: Pipeline, *, bypass: bool = False) -> None: ...
    def inspect(self, p: Pipeline) -> AbstractContextManager[Inspection]: ...


class InMemoryStagingMaterializer:
    def __init__(
        self,
        warehouse: InMemoryWarehouseShadowSwapper,
        batches: Mapping[str, Sequence[Row]],
        *,
        hash_salt: str,
        source_time: datetime,
    ) -> None:
        self.warehouse, self.batches, self.salt, self.source_time = (
            warehouse,
            batches,
            hash_salt,
            source_time,
        )
        self.generations: dict[str, TableData] = {}

    def source_count(self, p: Pipeline) -> int:
        return len(self.batches[p.raw])

    def materialize(self, p: Pipeline, *, bypass: bool = False) -> None:
        source = self.batches[p.raw]
        rules = p.asset.schema_columns
        rows = source if bypass else apply_masking_rules(source, rules, hash_salt=self.salt)
        if p.monthly_orders:
            seen: set[tuple[str, str, int]] = set()
            for row in rows:
                region, period, position = row["region"], row["report_month"], row["order_id"]
                if (
                    not isinstance(region, str)
                    or not isinstance(period, str)
                    or not re.fullmatch(r"20[0-9]{2}-(0[1-9]|1[0-2])", period)
                    or type(position) is not int
                    or not 0 < position <= 2**63 - 1
                    or (region, period, position) in seen
                ):
                    raise ValueError("INVALID_ORDER_KEY")
                seen.add((region, period, position))
        cols = tuple(
            r.column_name
            for r in rules
            if bypass or r.masking_strategy != MaskingStrategy.DROP_COLUMN
        )
        with self.warehouse.serialized(
            staging_table=p.staging, target_derived_table=p.live, trace_id="staging_write"
        ):
            self.warehouse.put_staging_table(
                p.staging, cols, [tuple(row[k] for k in cols) for row in rows]
            )
            with self.warehouse.inspect_staging(p.staging) as data:
                self.generations[p.staging] = data

    @contextmanager
    def inspect(self, p: Pipeline) -> Iterator[Inspection]:
        with self.warehouse.inspect_staging(p.staging) as data:
            if data is not self.generations.get(p.staging):
                raise ValueError("STAGING_GENERATION_CHANGED")
            cols, values = data
            report = evaluate_staging_batch(
                [dict(zip(cols, row, strict=True)) for row in values],
                p.asset.schema_columns,
                raw_rows=self.batches[p.raw],
                hash_salt=self.salt,
                freshness_lag_seconds=int((datetime.now(UTC) - self.source_time).total_seconds()),
            )
            checked = Inspection(
                p.staging,
                report,
                lambda seal: self.warehouse.put_staging_table(
                    p.staging, cols, values, quality_seal=seal
                ),
            )
            try:
                yield checked
            finally:
                checked.active = False


def _monthly_buckets() -> Iterator[sql.Composed]:
    # Hashing only partitions work. Null keys must reach the constraint too.
    for bucket in range(8):
        yield sql.SQL("(coalesce(pg_catalog.hashint8(order_id),0) & 7)={}").format(
            sql.Literal(bucket)
        )


def _monthly_mismatch(
    c: _Cursor,
    raw: sql.Identifier,
    stage: sql.Identifier,
    expr: sql.Composable,
    revealed: sql.Composable,
    copied: sql.Composable,
    possible_copy: sql.Composable,
) -> bool:
    # The candidate is already exclusively locked. Freeze the source for all
    # evidence statements in this transaction, including the final row counts.
    c.execute(sql.SQL("LOCK TABLE ONLY {} IN SHARE MODE").format(raw))

    def hit(query: sql.Composed) -> bool:
        c.execute(query)
        found = c.fetchone()
        if not found or len(found) != 1 or not isinstance(found[0], bool):
            raise ValueError("QUALITY_EVIDENCE_MISSING")
        return found[0]

    # Hashing only partitions work. Every row (even a bad null key) belongs to
    # exactly one bucket. EXCEPT ALL compares the entire row with multiplicity.
    # A multiset subset of equal cardinality is equal in both directions.
    # Only skip the substring join when even the shortest non-empty secret
    # cannot fit in the longest public scalar, across the entire publication.
    overlap = hit(sql.SQL("SELECT {}").format(possible_copy))
    for partition in _monthly_buckets():
        if hit(
            sql.SQL(
                "SELECT EXISTS ((SELECT {0} FROM ONLY {1} WHERE {3})"
                " EXCEPT ALL (SELECT * FROM ONLY {2} WHERE {3}))"
            ).format(expr, raw, stage, partition)
        ):
            return True
        if hit(
            sql.SQL("SELECT EXISTS(SELECT FROM ONLY {} WHERE {} AND ({}))").format(
                raw, partition, revealed
            )
        ):
            return True
        # Partition only the shown side. Every bucket sees all raw secrets.
        if overlap and hit(
            sql.SQL("WITH actual AS (SELECT * FROM ONLY {} WHERE {}) SELECT {}").format(
                stage, partition, copied
            )
        ):
            return True
    return False


class PostgresPgcryptoStagingMaterializer:
    def __init__(
        self, connection_factory: Callable[[], WarehouseWriterConnection], *, hash_salt: str
    ) -> None:
        if len(hash_salt.encode()) < 16:
            raise ValueError("MASKING_KEY_REQUIRED")
        self.connect, self.salt = connection_factory, hash_salt
        self.generations: dict[str, int] = {}

    @contextmanager
    def _transaction(self) -> Iterator[_Cursor]:
        with closing(self.connect()) as conn:
            if conn.autocommit or conn.info.transaction_status != TransactionStatus.IDLE:
                raise ValueError("INVALID_WAREHOUSE_TRANSACTION")
            with _transaction(conn) as c:
                yield c

    def _lock_staging(self, c: _Cursor, p: Pipeline) -> None:
        # Share the swapper's lock namespace through its control-plane commit/compensation.
        for key in sorted((p.live, p.staging)):
            c.execute(
                sql.SQL(
                    "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(%s, 0))"
                ),
                ("atlasdh:swap:" + key,),
            )

    def _check_raw(self, c: _Cursor, p: Pipeline) -> None:
        raw = sql.Identifier(*table_parts(p.raw, "raw_restricted"))
        c.execute(sql.SQL("LOCK TABLE ONLY {} IN ACCESS SHARE MODE").format(raw))
        oid = _relation(c, p.raw)
        if oid is None:
            raise ValueError("INVALID_RAW_SOURCE")
        # Custom type casts, row-security policies and non-ordinary relations can
        # execute source-owner code in the writer session. Check before loading the key.
        c.execute(
            sql.SQL("""SELECT NOT c.relrowsecurity AND NOT c.relhasrules AND NOT EXISTS (
            SELECT 1 FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0
            AND NOT a.attisdropped AND a.attname=ANY(%s) AND
            a.atttypid <> ALL(ARRAY['text','varchar','bpchar','numeric','int2','int4','int8',
            'float4','float8','timestamptz']::regtype[]))
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid
            AND a.attnum>0 AND NOT a.attisdropped AND a.attname=ANY(%s)
            AND a.atttypid <> ALL(ARRAY['text','varchar']::regtype[]))
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid
            AND a.attnum>0 AND NOT a.attisdropped AND a.attname=ANY(%s)
            AND a.atttypid <> ALL(ARRAY['numeric','int2','int4','int8','float4','float8']::regtype[]))
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid
            AND a.attnum>0 AND NOT a.attisdropped AND a.attname=ANY(%s)
            AND a.atttypid<>'int8'::regtype)
            AND NOT EXISTS (SELECT FROM pg_catalog.pg_roles owner
                WHERE owner.oid IN (c.relowner, (SELECT nspowner FROM pg_catalog.pg_namespace WHERE oid=c.relnamespace),
                      (SELECT nspowner FROM pg_catalog.pg_namespace WHERE nspname='staging_derived'))
                AND NOT (owner.rolsuper OR owner.oid=(SELECT datdba FROM pg_catalog.pg_database WHERE datname=current_database())
                         OR pg_has_role(current_user,owner.oid,'USAGE')))
            AND NOT has_schema_privilege('warehouse_ro', c.relnamespace, 'USAGE')
            AND NOT has_schema_privilege('warehouse_ro', 'staging_derived', 'USAGE')
            FROM pg_catalog.pg_class c WHERE c.oid=%s"""),
            (
                [r.column_name for r in p.asset.schema_columns] + ["source_updated_at"],
                [
                    r.column_name
                    for r in p.asset.schema_columns
                    if r.masking_strategy
                    in (MaskingStrategy.HASH_SHA256, MaskingStrategy.PGCRYPTO_HMAC)
                    or (r.masking_strategy == MaskingStrategy.NONE and r.data_type == "text")
                ],
                [
                    r.column_name
                    for r in p.asset.schema_columns
                    if r.masking_strategy == MaskingStrategy.GENERALIZE
                    or (r.masking_strategy == MaskingStrategy.NONE and r.data_type == "numeric")
                ],
                [r.column_name for r in p.asset.schema_columns if r.data_type == "bigint"],
                oid,
            ),
        )
        if c.fetchone() != (True,):
            raise ValueError("INVALID_RAW_SOURCE")

    def _load_key(self, c: _Cursor) -> None:
        # Parameter binding alone does not redact PostgreSQL statement/error logs.
        c.execute(
            sql.SQL("""SELECT current_setting('log_parameter_max_length')='0'
                  AND current_setting('log_parameter_max_length_on_error')='0'
                  AND coalesce(current_setting('pgaudit.log_parameter', true),'off')='off'
                  AND coalesce(current_setting('auto_explain.log_min_duration',true),'-1')='-1'
                  AND current_setting('debug_print_plan')='off'""")
        )
        if c.fetchone() != (True,):
            raise ValueError("UNSAFE_PARAMETER_LOGGING")
        c.execute(sql.SQL("SELECT set_config('atlasdh.masking_key',%s,true)"), (self.salt,))

    def source_count(self, p: Pipeline) -> int:
        with self._transaction() as c:
            self._check_raw(c, p)
            c.execute(
                sql.SQL("SELECT count(*) FROM ONLY {}").format(
                    sql.Identifier(*table_parts(p.raw, "raw_restricted"))
                )
            )
            row = c.fetchone()
            if row is None:
                raise ValueError("SOURCE_UNAVAILABLE")
            return int(row[0])

    def materialize(self, p: Pipeline, *, bypass: bool = False) -> None:
        if bypass:
            raise ValueError("MASKING_REQUIRED")
        raw = sql.Identifier(*table_parts(p.raw, "raw_restricted"))
        stage = sql.Identifier(*table_parts(p.staging, "staging_derived"))
        expr = sql.SQL(", ").join(
            sql.SQL(e) for e in build_pgcrypto_select_expressions(p.asset.schema_columns)
        )
        with self._transaction() as c:
            self._lock_staging(c, p)
            self._check_raw(c, p)
            existing = _relation(c, p.staging)
            if existing is not None:
                c.execute(sql.SQL("LOCK TABLE ONLY {} IN ACCESS EXCLUSIVE MODE").format(stage))
                if _relation(c, p.staging) != existing:
                    raise ValueError("STAGING_GENERATION_CHANGED")
                _private_stage_comment(c, existing)
            self._load_key(c)
            c.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(stage))
            if p.monthly_orders:
                # All masked batches must see the same source. The transaction owns
                # both the lock and the private generation until every batch succeeds.
                c.execute(sql.SQL("LOCK TABLE ONLY {} IN SHARE MODE").format(raw))
                c.execute(
                    sql.SQL("CREATE TABLE {} AS SELECT {} FROM ONLY {} WITH NO DATA").format(
                        stage, expr, raw
                    )
                )
            else:
                c.execute(
                    sql.SQL("CREATE TABLE {} AS SELECT {} FROM ONLY {}").format(stage, expr, raw)
                )
            c.execute(sql.SQL("REVOKE ALL ON TABLE {} FROM PUBLIC, warehouse_ro").format(stage))
            if p.monthly_orders:
                # Enforce the cursor contract before the quality seal and pointer swap.
                c.execute(
                    sql.SQL(
                        "ALTER TABLE {} ALTER COLUMN region SET NOT NULL, ALTER COLUMN report_month SET NOT NULL,"
                        " ALTER COLUMN order_id SET NOT NULL, ADD CONSTRAINT ck_order_key CHECK (order_id>0"
                        " AND report_month ~ '^20[0-9][0-9]-(0[1-9]|1[0-2])$')"
                    ).format(stage)
                )
                for partition in _monthly_buckets():
                    c.execute(
                        sql.SQL("INSERT INTO {} SELECT {} FROM ONLY {} WHERE {}").format(
                            stage, expr, raw, partition
                        )
                    )
                c.execute(
                    sql.SQL("CREATE UNIQUE INDEX {} ON {}(region,report_month,order_id)").format(
                        sql.Identifier("monthly_orders_" + uuid4().hex), stage
                    )
                )
                # Populate planner statistics before the new table is made visible.
                c.execute(sql.SQL("ANALYZE {}").format(stage))
            oid = _relation(c, p.staging)
            if oid is None:
                raise ValueError("STAGING_TABLE_MISSING")
            _private_stage_comment(c, oid)
        self.generations[p.staging] = oid

    @contextmanager
    def inspect(self, p: Pipeline) -> Iterator[Inspection]:
        rules = p.asset.schema_columns
        raw = sql.Identifier(*table_parts(p.raw, "raw_restricted"))
        stage = sql.Identifier(*table_parts(p.staging, "staging_derived"))
        expr = sql.SQL(", ").join(sql.SQL(e) for e in build_pgcrypto_select_expressions(rules))
        checked_cols = [
            r.column_name
            for r in rules
            if r.masking_strategy not in (MaskingStrategy.REDACT_NULL, MaskingStrategy.DROP_COLUMN)
        ]
        nulls = (
            sql.SQL("+").join(
                sql.SQL("({} IS NULL)::int").format(sql.Identifier(k)) for k in checked_cols
            )
            if checked_cols
            else sql.SQL("0")
        )
        # Compare both multisets, including duplicates. Raw values stay inside the warehouse.
        comparisons = [
            sql.SQL("({}::text IS NOT NULL AND {}::text = ({})::text)").format(
                sql.Identifier(r.column_name),
                sql.Identifier(r.column_name),
                sql.SQL(e.rsplit(" AS ", 1)[0]),
            )
            for r, e in zip(
                [r for r in rules if r.masking_strategy != MaskingStrategy.DROP_COLUMN],
                build_pgcrypto_select_expressions(rules),
                strict=True,
            )
            if r.is_sensitive
        ]
        shown_columns = []
        hidden_columns = []
        for rule in rules:
            col = sql.Identifier(rule.column_name)
            if rule.masking_strategy == MaskingStrategy.GENERALIZE:
                comparisons.append(sql.SQL("abs({}::numeric) >= 1e38").format(col))
            if rule.is_sensitive:
                hidden_columns.append(sql.SQL("({}::text)").format(col))
            if rule.masking_strategy == MaskingStrategy.NONE:
                comparisons.append(
                    # Every current phone / ID match needs at least 11 characters.
                    # All email matches require '@'. Avoid the costly expanded regex
                    # on shorter public scalars without narrowing either pattern.
                    sql.SQL(
                        "CASE WHEN length({0}::text)>=11 OR strpos({0}::text,'@')>0"
                        " THEN {0}::text ~ {1} ELSE false END"
                    ).format(col, sql.Literal(PLAINTEXT_PATTERN))
                )
                shown_columns.append(sql.SQL("({}::text)").format(col))
        # Match indexed-by-value substrings across the whole batch, without joining every
        # public row to every confidential source row.
        copied: sql.Composable = sql.SQL("false")
        possible_copy: sql.Composable = sql.SQL("false")
        if shown_columns and hidden_columns:
            longest = sql.SQL(",").join(sql.SQL("length{}").format(v) for v in shown_columns)
            shortest = sql.SQL(",").join(
                sql.SQL("NULLIF(length{},0)").format(v) for v in hidden_columns
            )
            possible_copy = sql.SQL(
                "COALESCE((SELECT max(greatest({})) FROM ONLY {}) >= "
                "(SELECT min(least({})) FROM ONLY {}),false)"
            ).format(longest, stage, shortest, raw)
            copied = sql.SQL("""EXISTS (
                WITH shown AS MATERIALIZED (SELECT DISTINCT v FROM actual
                    CROSS JOIN LATERAL (VALUES {}) AS cells(v) WHERE v IS NOT NULL),
                hidden AS MATERIALIZED (SELECT DISTINCT v FROM ONLY {}
                    CROSS JOIN LATERAL (VALUES {}) AS secrets(v) WHERE v <> ''
                    AND length(v)<=(SELECT max(length(v)) FROM shown)),
                fragments AS MATERIALIZED (
                    SELECT substr(shown.v,i,n) AS fragment FROM shown
                    JOIN (SELECT DISTINCT length(v) AS n FROM hidden) lengths ON n<=length(shown.v)
                    CROSS JOIN LATERAL generate_series(1,length(shown.v)-n+1) AS pos(i))
                SELECT FROM fragments JOIN hidden ON hidden.v=fragment)""").format(
                sql.SQL(",").join(shown_columns), raw, sql.SQL(",").join(hidden_columns)
            )
        revealed = sql.SQL(" OR ").join(comparisons) if comparisons else sql.SQL("false")
        with self._transaction() as c:
            self._lock_staging(c, p)
            self._check_raw(c, p)
            c.execute(sql.SQL("LOCK TABLE ONLY {} IN ACCESS EXCLUSIVE MODE").format(stage))
            oid = _relation(c, p.staging)
            if oid is None or oid != self.generations.get(p.staging):
                raise ValueError("STAGING_GENERATION_CHANGED")
            _private_stage_comment(c, oid)
            self._load_key(c)
            if p.monthly_orders:
                mismatch = _monthly_mismatch(c, raw, stage, expr, revealed, copied, possible_copy)
                sources = sql.SQL("WITH actual AS (SELECT * FROM ONLY {})").format(stage)
                evidence = sql.SQL("count(*)<>(SELECT count(*) FROM ONLY {}) OR {}").format(
                    raw, sql.Literal(mismatch)
                )
            else:
                sources = sql.SQL("""WITH expected AS (SELECT {} FROM ONLY {}), actual AS (SELECT * FROM ONLY {}),
                diff AS ((TABLE actual EXCEPT ALL TABLE expected) UNION ALL (TABLE expected EXCEPT ALL TABLE actual))""").format(
                    expr, raw, stage
                )
                evidence = sql.SQL(
                    "EXISTS(TABLE diff) OR EXISTS(SELECT FROM ONLY {} WHERE {}) OR {}"
                ).format(raw, revealed, copied)
            c.execute(
                sql.SQL("""{} SELECT count(*), COALESCE(sum({}),0),
            (SELECT CASE WHEN count(source_updated_at)<>count(*) OR max(source_updated_at)>statement_timestamp() THEN -1
            ELSE COALESCE(ceil(extract(epoch FROM statement_timestamp()-min(source_updated_at))),0) END FROM ONLY {}),
            {} FROM actual""").format(sources, nulls, raw, evidence)
            )
            rec = c.fetchone()
            if rec is None or len(rec) != 4:
                raise ValueError("QUALITY_EVIDENCE_MISSING")
            count = int(rec[0])
            findings = [MaskingVerificationFinding(code="MASKING_NOT_VERIFIED")] if rec[3] else []
            report = quality_report(
                count,
                int(rec[1]) / max(1, count * len(checked_cols)),
                int(rec[2]),
                findings,
                ShadowSwapQualityThresholds(),
            )

            def stamp(seal: str) -> None:
                c.execute(sql.SQL("COMMENT ON TABLE {} IS {}").format(stage, sql.Literal(seal)))

            inspection = Inspection(p.staging, report, stamp)
            try:
                yield inspection
            finally:
                inspection.active = False
