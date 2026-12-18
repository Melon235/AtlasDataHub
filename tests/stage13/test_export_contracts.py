from types import SimpleNamespace
from unittest.mock import Mock, call, patch

import psycopg
import pytest

from services.control_plane.schemas.exports import RequestExport
from services.control_plane.schemas.jobs import ControlJob, Job
from services.control_plane.schemas.reports import Edition
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.export_csv import HEADER, render
from services.control_plane.services.export_retention import purge_expired
from services.control_plane.services.exports import ExportCapacityExceeded
from services.control_plane.services.jobs import JobRejected, JobService
from services.data_mcp.executor import (
    CancelHandle,
    QueryCancelledError,
    WarehouseQueryResult,
    _cursor_rows,
)
from services.orchestrator.catalog import PIPELINES, monthly_sales
from services.orchestrator.resources import configured_pipelines
from services.orchestrator.warehouse_materializer import PostgresPgcryptoStagingMaterializer
from tests.stage5b.test_pg_staging_materializer import Connection
from tests.stage13.support import FINANCE, REQUEST, exports


def test_competing_purposes_consume_slots_but_replay_does_not() -> None:
    with exports(5) as case:
        submit = case.service.request
        first = case.submit()
        assert submit(FINANCE, case.report, 1, "another-key", REQUEST).entity_id == first
        second = submit(
            FINANCE, case.report, 1, "second-purpose", RequestExport(purpose="INTERNAL_AUDIT")
        )
        assert second.entity_id != first
        closing = RequestExport(purpose="MONTH_CLOSE")
        with pytest.raises(ExportCapacityExceeded):
            submit(FINANCE, case.report, 1, "third-purpose", closing)
        jobs = JobService(case.factory)
        body = ControlJob(
            expected_version=1, action="CANCEL", reason="Use the dedicated cancel API"
        )
        with pytest.raises(AuthorizationDeniedError):
            jobs.control(FINANCE, case.row(first).job_id, "illegal-cancel", body)
        case.service.cancel(FINANCE, first, "cancel-first")
        with pytest.raises(ExportCapacityExceeded):
            submit(FINANCE, case.report, 1, "third-purpose", closing)
        assert purge_expired(case.factory)
        assert submit(FINANCE, case.report, 1, "third-purpose", closing).entity_id != first


def test_csv_rejects_projection_drift_duplicate_ids_imprecise_amounts_and_missing_rows() -> None:
    with exports(2) as case:
        row = case.row(case.submit())
        with case.factory() as tx:
            edition = tx.records.get(Edition, row.edition_id)
        result = WarehouseQueryResult(
            columns=("order_id", "amount", "refund_amount"),
            rows=((2, "12.10", 1), (8, "11.9000", "3.00")),
            row_count=2,
            elapsed_ms=1,
        )
        assert (
            render(row, edition, result).data
            == HEADER + b"2,1210,100,1110,1210\r\n8,1190,300,890,1190\r\n"
        )
        for bad in (
            (2, "11.90", 3),
            (False, "11.90", 3),
            (2**63, "11.90", 3),
            (8, "11.901", 3),
            (8, "=11.90", 3),
            (8, "11.89", 3),
            (8, 11.9, 3),
            (8, "11.90", None),
            (8, "11.90", 2),
        ):
            with pytest.raises(JobRejected, match="INVALID_RESULT"):
                render(row, edition, result.model_copy(update={"rows": (result.rows[0], bad)}))
        for broken in (
            result.model_copy(update={"columns": ("id", "amount", "refund_amount")}),
            result.model_copy(update={"truncated_by_bytes": True}),
            result.model_copy(update={"row_count": 1, "rows": result.rows[:1]}),
        ):
            with pytest.raises(JobRejected):
                render(row, edition, broken)


def test_exact_page_count_requires_empty_tail_read_before_publication() -> None:
    with exports(1000) as case:
        ref = case.submit()
        assert case.tick()
        assert case.row(ref).state == "VERIFYING"
        # Additional data with an unchanged publication id still must not pass the tail probe.
        case.orders.count = 1001
        case.drain()
        row = case.row(ref)
        assert row.state == "BLOCKED" and row.sha256 == ""
        with case.factory() as tx:
            assert tx.records.get(Job, row.job_id).failure == "INVALID_RESULT"


def test_numeric_fetch_is_bounded_cancellable_and_never_prefetches_text() -> None:
    handle = CancelHandle()
    cursor = Mock(spec=psycopg.ServerCursor)
    cursor.description = [SimpleNamespace(type_code=psycopg.adapters.types["numeric"].oid)]
    cursor.fetchmany.side_effect = lambda size: [(1,)] * size
    assert len(list(_cursor_rows(cursor, 19, handle))) == 19
    assert cursor.fetchmany.call_args_list == [call(16), call(3)]
    reader = _cursor_rows(cursor, 8, handle)
    assert next(reader) == (1,)
    handle.cancel()
    with pytest.raises(QueryCancelledError):
        next(reader)
    cursor.reset_mock()
    cursor.description = [SimpleNamespace(type_code=psycopg.adapters.types["text"].oid)]
    cursor.fetchone.side_effect = [("first",), None]
    assert list(_cursor_rows(cursor, 20, CancelHandle())) == [("first",)]
    cursor.fetchmany.assert_not_called()


def test_monthly_contract_is_opt_in_and_rejects_incompatible_configuration() -> None:
    with patch.dict("os.environ", ATLAS_MONTHLY_ORDERS="0"):
        assert configured_pipelines() == PIPELINES
    with patch.dict("os.environ", ATLAS_MONTHLY_ORDERS="1"):
        sales, *rest = configured_pipelines()
        assert sales.monthly_orders and tuple(rest) == PIPELINES[1:]
        assert sales.asset.schema_columns[-1].column_name == "order_id"
        with pytest.raises(ValueError):
            monthly_sales(sales)
        with pytest.raises(ValueError):
            monthly_sales(PIPELINES[1])
    with patch.dict("os.environ", ATLAS_MONTHLY_ORDERS="invalid"), pytest.raises(ValueError):
        configured_pipelines()


def test_monthly_source_separates_order_keys_from_numeric_and_text_columns() -> None:
    sales = monthly_sales(PIPELINES[0])
    conn = Connection({sales.staging: 15, sales.raw: 7})
    adapter = PostgresPgcryptoStagingMaterializer(lambda: conn, hash_salt="m" * 32)
    with adapter._transaction() as cursor:
        adapter._check_raw(cursor, sales)
    check, params = next(
        (q, args) for q, args in conn.commands if q.startswith("SELECT NOT c.relrowsecurity")
    )
    assert params is not None
    _, text_columns, numeric_columns, bigint_columns, _ = params
    assert text_columns == ["customer_phone_hash", "region", "report_month"]
    assert numeric_columns == ["amount", "refund_amount"]
    assert bigint_columns == ["order_id"] and "a.atttypid<>'int8'::regtype" in check
