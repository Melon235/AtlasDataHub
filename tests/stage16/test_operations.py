"""Metrics are platform-only aggregates and spans deliberately omit user-supplied values."""

import secrets
from datetime import timedelta
from typing import get_args
from unittest.mock import create_autospec, patch

import pytest
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from services.assistant.service import AssistantOrchestrationService
from services.assistant.state import AssistantQueryResponse
from services.control_plane import observability
from services.control_plane.main import create_control_plane_app
from services.control_plane.observability import SCRAPE, queue_export
from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.repositories.records import MemoryRecords
from services.control_plane.schemas.jobs import KINDS, Job, JobKind, Outbox
from services.control_plane.services.jobs import JobService, LeaseLost
from services.instrumentation import current, measure
from tests.stage9.test_jobs import submit
from tests.stage10.fixtures import EMPLOYEE, INPUT, MONTH, PUBLISHER, REVIEWER, scenario
from tests.stage12.support import issue
from tests.stage13.support import exports
from tests.stage16.signals import Footprint, values
from tests.unit.test_data_mcp_concurrency import Harness
from tests.unit.test_data_mcp_tools_e2e import AUTH


def test_scoped_queues_never_cross_dispatch_even_with_an_older_notification() -> None:
    assert sorted(k for kinds in KINDS.values() for k in kinds) == sorted(get_args(JobKind))
    with exports(2) as case:
        ref = case.core.prepare(case.report)
        case.core.accept(ref)
        critical = JobService(case.factory, lane="critical")
        inbox = JobService(case.factory, lane="notifications")
        isolated = case.worker().jobs
        assert not inbox.relay() and not inbox.claim()
        assert critical.tick()
        case.core.release(ref)
        assert not isolated.relay()
        assert not critical.relay()
        assert inbox.relay()
        # A second job can be dispatched even while a notification is ready.
        _, qid = submit(case.factory, with_snapshot=False)
        assert not inbox.relay()
        assert critical.relay()
        quality = critical.claim()
        assert quality and quality.record_id == qid
        assert not isolated.claim(exports=True)
        with pytest.raises(ValueError):
            inbox.claim(exports=True)
        assert inbox.tick()
        assert len(inbox.inbox(EMPLOYEE, "sales")) == 1
        assert not critical.claim()


def test_export_worker_does_not_relay_non_export_events_or_allow_cross_claim() -> None:
    with exports(1) as case:
        _, qid = submit(case.factory, with_snapshot=False)
        case.submit()
        jobs = case.worker().jobs
        assert jobs.relay() and not jobs.relay()
        with case.factory() as tx:
            assert tx.records.get(Outbox, qid).state == "PENDING"
            assert tx.records.get(Job, qid).state == "PENDING"
        assert JobService(case.factory, lane="critical").tick()
        assert case.tick()


def test_inconsistent_outbox_routing_cannot_publish_an_effect() -> None:
    h = Harness()
    _, ref = submit(h.uow)
    with h.uow() as tx:
        row = tx.records.get(Outbox, ref)
        tx.records.save(row.advance(lane="notifications"))
        tx.commit()
    with pytest.raises(PersistenceError):
        JobService(h.uow, lane="notifications").relay()
    with h.uow() as tx:
        assert tx.records.get(Outbox, ref).state == "PENDING"
        assert tx.records.get(Job, ref).state == "PENDING"
    assert not JobService(h.uow, lane="critical").claim()
    with pytest.raises(ValueError):
        JobService(h.uow, lane="critical", export_only=True)


def test_metrics_show_expiration_and_only_count_committed_recovery() -> None:
    h = Harness()
    jobs, ref = submit(h.uow)
    before = queue_export(h.uow).decode()
    assert values(before, "atlas_queue_items", lane="critical", state="outbox") == [1]
    assert jobs.relay()
    first = jobs.claim()
    assert first
    with patch.object(MemoryRecords, "now", return_value=first.ready_at + timedelta(seconds=4)):
        raw = queue_export(h.uow).decode()
        assert values(raw, "atlas_queue_items", lane="critical", state="expired") == [1]
        assert values(raw, "atlas_queue_oldest_seconds", lane="critical", state="expired") == [4]
        takeover = JobService(h.uow, lane="critical").claim()
        assert takeover and takeover.record_id == ref and takeover.recoveries == 1
        with pytest.raises(LeaseLost):
            jobs.complete(first)
        jobs.complete(takeover)
        done = queue_export(h.uow).decode()
        assert values(done, "atlas_job_lease_recoveries", lane="critical") == [1]
        assert sum(values(done, "atlas_queue_items")) == 0


def test_prometheus_private_and_bounded_and_otel_uses_only_templates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token = secrets.token_hex(32)
    with scenario() as case:
        f = case.service.factory
        with TestClient(create_control_plane_app(AUTH, f, shared_sessions=True)) as disabled:
            assert disabled.get(SCRAPE).status_code == 404
        monkeypatch.setenv("ATLAS_METRICS_TOKEN", token)
        exporter = InMemorySpanExporter()
        provider = TracerProvider(shutdown_on_exit=False)
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        monkeypatch.setattr(observability, "build_provider", lambda: provider)
        app = create_control_plane_app(AUTH, f, shared_sessions=True, report_service=case.service)
        marker = "sensitive-query-annotated"

        @app.get("/api/test/{order}")
        def synthetic(order: str) -> None:
            with measure("model.queue"):
                raise ValueError(marker)

        with TestClient(app, raise_server_exceptions=False) as api:
            auth = issue(f, PUBLISHER)
            headers = {
                "Authorization": auth,
                "Idempotency-Key": "request-one",
                "X-Request-Id": marker,
            }
            scrape = {"Authorization": "Bearer " + token}
            assert api.get(SCRAPE).status_code == 401
            assert api.get(SCRAPE, headers=headers).status_code == 401
            assert api.get(SCRAPE, headers=[*scrape.items(), *scrape.items()]).status_code == 401
            result = api.post("/api/v1/reports", headers=headers, json=MONTH.model_dump())
            assert result.status_code == 200
            ref = result.json()["entity_id"]
            request_id = result.headers["X-Request-Id"]
            assert len(request_id) == 32 and int(request_id, 16) > 0
            endpoint = f"/api/v1/reports/{ref}"
            assert api.get(endpoint + "?private=" + marker, headers=headers).status_code == 200
            assert api.get(endpoint).status_code == 401
            assert api.get("/other/" + marker).status_code == 404
            assert api.get("/api/test/" + marker).status_code == 500
            ticket = case.prepare(ref)
            signed = issue(f, REVIEWER)
            assert (
                api.get(
                    "/api/v1/disputes/" + ticket + "/evidence", headers={"Authorization": signed}
                ).status_code
                == 200
            )
            response = api.get(SCRAPE, headers=scrape)
            assert response.status_code == 200 and response.headers["Cache-Control"] == "no-store"
            raw = response.text
            assert values(raw, "atlas_queue_snapshot_up") == [1]
            assert values(
                raw, "atlas_http_requests_total", route="/api/v1/reports/{ref}", status="2xx"
            ) == [1]
            assert values(raw, "atlas_http_requests_total", route="unmatched", status="4xx") == [1]
            assert values(
                raw, "atlas_http_requests_total", route="/api/test/{order}", status="incomplete"
            ) == [1]
            assert (
                values(raw, "atlas_http_inflight") == [0]
                and sum(values(raw, "atlas_operation_inflight")) == 0
            )
            assert values(
                raw, "atlas_operation_duration_seconds_count", operation="mcp.data", result="ok"
            ) == [1]
            assert values(
                raw,
                "atlas_operation_duration_seconds_count",
                operation="mcp.documents",
                result="ok",
            ) == [1]
            assert values(
                raw,
                "atlas_operation_duration_seconds_count",
                operation="model.queue",
                result="error",
            ) == [1]
            spans = exporter.get_finished_spans()
            assert any(
                s.name == "mcp.data"
                and s.context
                and s.context.trace_id == int(request_id, 16)
                and s.parent
                for s in spans
            )
            assert all(not s.events for s in spans)
            evidence = raw + "".join(s.to_json() for s in spans)
            for private in (
                marker,
                ref,
                ticket,
                auth,
                signed,
                token,
                INPUT.detail,
                "SUM(amount",
                "authorization:",
            ):
                assert private not in evidence
        assert current.get() is None


def test_http_success_distinguishes_query_degradation_from_document_answers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token = secrets.token_hex(32)
    monkeypatch.setenv("ATLAS_METRICS_TOKEN", token)
    assistant = create_autospec(AssistantOrchestrationService, instance=True)
    degraded = AssistantQueryResponse(
        status="DEGRADED",
        trace_id="watch_result",
        mcp_session_id="mcp_watch_result",
        answer_markdown="unpublished-content",
        synthesizer_mode="local",
        attempts=1,
        retry_budget=0,
        graph_trace=(),
    )
    assistant.query.side_effect = [
        degraded,
        degraded.model_copy(update={"status": "OK"}),
        degraded.model_copy(update={"status": "SECURITY_BLOCKED"}),
    ]
    with scenario() as case:
        auth = issue(case.service.factory, EMPLOYEE)
        app = create_control_plane_app(
            AUTH, case.service.factory, shared_sessions=True, assistant_service=assistant
        )
        with TestClient(app) as client:
            endpoint = "/api/v1/assistant/query"
            query = {"sql_override": "SELECT SUM(amount) FROM derived.sales"}
            for extra in (query, {}, query):
                result = client.post(
                    endpoint,
                    headers={"Authorization": auth},
                    json={"question": "private question", **extra},
                )
                assert result.status_code == 200
            raw = client.get(SCRAPE, headers={"Authorization": "Bearer " + token}).text
        assert values(raw, "atlas_http_requests_total", route=endpoint, status="2xx") == [3]
        assert values(
            raw, "atlas_query_responses_total", status="SECURITY_BLOCKED", sql_result="missing"
        ) == [1]
        assert values(
            raw, "atlas_query_responses_total", status="DEGRADED", sql_result="missing"
        ) == [1]
        assert values(raw, "atlas_query_responses_total", status="OK", sql_result="none") == [1]
        assert all(
            v not in raw
            for v in ("derived.sales", "private question", "unpublished-content", "watch_result")
        )


def test_process_aggregates_cover_each_replica_and_distinguish_unsupported_hosts() -> None:
    metric = "atlas_process_cpu_seconds_total 2\natlas_process_resident_memory_bytes 1048576\n"
    assert Footprint.total(["", ""]) is None
    with pytest.raises(AssertionError):
        Footprint.total(["", metric])
    point = Footprint.total([metric, metric])
    assert point and point.cpu == 4 and point.rss == 2
    assert (
        Footprint.summarize([point, Footprint(point.at + 10, 19, 3)])
        == "api_cores_mean=1.50 api_rss_mib=2,3"
    )


def test_no_silent_zero_when_queue_snapshot_is_unavailable() -> None:
    h = Harness()
    with patch.object(MemoryRecords, "queue_health", side_effect=PersistenceError):
        raw = queue_export(h.uow).decode()
        assert values(raw, "atlas_queue_snapshot_up") == [0]
        assert "atlas_queue_items" not in raw


@pytest.mark.parametrize("config", ["empty", "duplicate", "endpoint", "ratio"])
def test_invalid_operator_settings_raise_before_serving(
    monkeypatch: pytest.MonkeyPatch, config: str
) -> None:
    token = secrets.token_hex(32)
    monkeypatch.setenv("ATLAS_METRICS_TOKEN", token if config != "empty" else "short")
    if config == "duplicate":
        monkeypatch.setenv("ATLAS_EXPORT_KEY_HEX", token)
    if config == "endpoint":
        monkeypatch.setenv(
            "ATLAS_OTLP_TRACES_URL", "http://not-a-local-collector.invalid:4318/v1/traces"
        )
    if config == "ratio":
        monkeypatch.setenv("ATLAS_TRACE_SAMPLE_RATIO", "1.5")
    with pytest.raises(ValueError):
        create_control_plane_app(AUTH, Harness().uow, shared_sessions=True)
