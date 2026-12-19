"""Per-process Prometheus registry and optional, payload-free OpenTelemetry spans."""

import hmac
import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
from threading import Lock
from time import perf_counter
from typing import get_args

from fastapi import FastAPI, Request, Response
from opentelemetry.context import Context
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import TraceIdRatioBased
from opentelemetry.trace import SpanKind, StatusCode, format_trace_id
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest
from prometheus_client.exposition import CONTENT_TYPE_LATEST
from prometheus_client.process_collector import ProcessCollector
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from services.assistant.state import Status
from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.repositories.queue_health import Category, DeliveryState, QueueSample
from services.control_plane.schemas.jobs import KINDS
from services.control_plane.services.transactions import Factory
from services.instrumentation import Operation, current

BUCKETS = (0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0)
SCRAPE = "/internal/metrics"
_STATUSES = frozenset(get_args(Status))
_SQL_RESULTS = frozenset({"rows", "cached", "missing", "empty", "none"})
_METHODS = {"GET", "POST", "PUT", "HEAD", "PATCH", "DELETE", "OPTIONS"}


def queue_export(factory: Factory) -> bytes:
    # Build a fresh snapshot. A failed read never returns a stale backlog or false zeros.
    registry = CollectorRegistry()
    up = Gauge("atlas_queue_snapshot_up", "Control queue snapshot succeeded.", registry=registry)
    try:
        with factory() as tx:
            tx.set_read_only()
            observations = tx.records.queue_health()
            deliveries = tx.records.delivery_health()
    except PersistenceError:
        up.set(0)
        return generate_latest(registry)
    up.set(1)
    headers = Gauge(
        "atlas_settlement_declarations", "Live source declarations.", ("state",), registry=registry
    )
    remaining = Gauge(
        "atlas_settlement_pending_parts",
        "Declared but not posted, including any missing parts.",
        ("state",),
        registry=registry,
    )
    idle = Gauge(
        "atlas_settlement_oldest_seconds",
        "Time since initial declaration, seal or last posting checkpoint.",
        ("state",),
        registry=registry,
    )
    by_state = {row.state: row for row in deliveries}
    for state in get_args(DeliveryState):
        delivery = by_state.get(state)
        headers.labels(state).set(delivery.count if delivery else 0)
        remaining.labels(state).set(delivery.remaining if delivery else 0)
        idle.labels(state).set(delivery.idle if delivery else 0.0)
    size = Gauge(
        "atlas_queue_items",
        "Due items and unresolved failures.",
        ("lane", "state"),
        registry=registry,
    )
    age = Gauge(
        "atlas_queue_oldest_seconds",
        "Time since oldest due item, or last scheduled time for failures.",
        ("lane", "state"),
        registry=registry,
    )
    recovered = Gauge(
        "atlas_job_lease_recoveries",
        "Committed takeovers in retained job history.",
        ("lane",),
        registry=registry,
    )
    by_key: dict[tuple[str, str], QueueSample] = {(s.lane, s.category): s for s in observations}
    for lane in KINDS:
        for category in get_args(Category):
            point = by_key.get((lane, category))
            if category == "recoveries":
                recovered.labels(lane).set(point.count if point else 0)
            else:
                size.labels(lane, category).set(point.count if point else 0)
                age.labels(lane, category).set(point.age if point else 0.0)
    return generate_latest(registry)


class Telemetry:
    def __init__(self, provider: TracerProvider) -> None:
        self.provider = provider
        self.tracer = provider.get_tracer("atlas.control")
        self.scraping = Lock()
        registry = self.registry = CollectorRegistry()
        ProcessCollector(namespace="atlas", registry=registry)
        self.shed = Counter(
            "atlas_capacity_rejections_total",
            "Early rejections before database checkout.",
            ("reason",),
            registry=registry,
        )
        self.answers = Counter(
            "atlas_query_responses_total",
            "Completed assistant responses by business status and SQL result shape.",
            ("status", "sql_result"),
            registry=registry,
        )
        self.requests = Counter(
            "atlas_http_requests_total",
            "HTTP outcomes.",
            ("method", "route", "status"),
            registry=registry,
        )
        self.duration = Histogram(
            "atlas_http_duration_seconds",
            "Time through final response body.",
            ("method", "route"),
            buckets=BUCKETS,
            registry=registry,
        )
        self.active = Gauge("atlas_http_inflight", "Requests in progress.", registry=registry)
        self.operations = Histogram(
            "atlas_operation_duration_seconds",
            "Operation duration including waits.",
            ("operation", "result"),
            buckets=BUCKETS,
            registry=registry,
        )
        self.running = Gauge(
            "atlas_operation_inflight", "Operations in progress.", ("operation",), registry=registry
        )

    @contextmanager
    def measure(self, operation: Operation) -> Iterator[None]:
        start = perf_counter()
        result = "error"
        with (
            self.running.labels(operation).track_inprogress(),
            self.tracer.start_as_current_span(
                operation,
                record_exception=False,
                set_status_on_exception=False,
            ) as span,
        ):
            try:
                yield
                result = "ok"
            finally:
                if result == "error":
                    span.set_status(StatusCode.ERROR)
                self.operations.labels(operation, result).observe(perf_counter() - start)


class RequestMetrics:
    """Use the router's template only, including errors. Never copy client trace context or data."""

    def __init__(self, app: ASGIApp, telemetry: Telemetry) -> None:
        self.app, self.telemetry = app, telemetry

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] == SCRAPE:
            await self.app(scope, receive, send)
            return
        monitor = self.telemetry
        method = scope["method"] if scope["method"] in _METHODS else "OTHER"
        status = 500
        start = perf_counter()
        complete = False
        with (
            monitor.active.track_inprogress(),
            monitor.tracer.start_as_current_span(
                "HTTP",
                kind=SpanKind.SERVER,
                context=Context(),
                record_exception=False,
                set_status_on_exception=False,
            ) as span,
        ):
            uid = format_trace_id(span.get_span_context().trace_id)

            async def forward(message: Message) -> None:
                nonlocal status, complete
                if message["type"] == "http.response.start":
                    status = message["status"]
                    headers = [
                        (k, v)
                        for k, v in message.get("headers", ())
                        if k.lower() != b"x-request-id"
                    ]
                    message = dict(
                        message, headers=[*headers, (b"x-request-id", uid.encode("ascii"))]
                    )
                await send(message)
                if message["type"] == "http.response.body" and not message.get("more_body", False):
                    complete = True

            token = current.set(monitor)
            try:
                await self.app(scope, receive, forward)
            finally:
                current.reset(token)
                route = getattr(scope.get("route"), "path", None) or "unmatched"
                if scope.get("atlas.capacity") in (
                    "QUERY_CAPACITY",
                    "HTTP_CAPACITY",
                    "SETTLEMENT_CAPACITY",
                ):
                    monitor.shed.labels(scope["atlas.capacity"]).inc()
                    route = "admission"
                outcome = f"{status // 100}xx" if complete else "incomplete"
                if not complete or status >= 500:
                    span.set_status(StatusCode.ERROR)
                query_status = scope.get("atlas.query_status")
                query_sql = scope.get("atlas.query_sql")
                if (
                    complete
                    and 200 <= status < 300
                    and query_status in _STATUSES
                    and query_sql in _SQL_RESULTS
                ):
                    monitor.answers.labels(query_status, query_sql).inc()
                    span.set_attribute("atlas.query.status", str(query_status))
                    span.set_attribute("atlas.query.sql_result", str(query_sql))
                span.update_name(f"{method} {route}")
                span.set_attribute("http.route", route)
                span.set_attribute("http.request.method", method)
                span.set_attribute("http.response.status_code", status)
                monitor.requests.labels(method, route, outcome).inc()
                monitor.duration.labels(method, route).observe(perf_counter() - start)


def build_provider() -> TracerProvider:
    target = os.environ.get("ATLAS_OTLP_TRACES_URL", "")
    if target and not re.fullmatch(
        r"http://(?:127\.0\.0\.1|localhost|otel-collector):[1-9][0-9]{0,4}/v1/traces", target
    ):
        raise ValueError("Expected an internal trace collector")
    if target and int(target.rsplit(":", 1)[1].split("/")[0]) > 65535:
        raise ValueError("Invalid trace collector port")
    ratio = float(os.environ.get("ATLAS_TRACE_SAMPLE_RATIO", "0.05"))
    if not 0 <= ratio <= 1:
        raise ValueError("Invalid sampling probability")
    provider = TracerProvider(
        resource=Resource({"service.name": "atlas-control-plane"}),
        sampler=TraceIdRatioBased(ratio if target else 0.0),
        shutdown_on_exit=False,
    )
    if target:
        provider.add_span_processor(
            BatchSpanProcessor(
                OTLPSpanExporter(endpoint=target, timeout=2),
                max_queue_size=1024,
                max_export_batch_size=128,
                schedule_delay_millis=1000,
            )
        )
    return provider


def install(
    application: FastAPI, factory: Factory, *, secrets: tuple[str, ...]
) -> Telemetry | None:
    raw = os.environ.get("ATLAS_METRICS_TOKEN", "")
    if not raw and not os.environ.get("ATLAS_OTLP_TRACES_URL"):
        return None
    if raw and (
        not re.fullmatch("[a-fA-F0-9]{64}", raw)
        or any(
            raw.lower() == other.lower() or bytes.fromhex(raw) == other.encode()
            for other in secrets
            if other
        )
    ):
        raise ValueError("Provide a dedicated 32-byte hexadecimal metrics credential")
    monitor = Telemetry(build_provider())
    application.add_middleware(RequestMetrics, telemetry=monitor)
    if raw:
        expected = b"Bearer " + raw.encode("ascii")

        @application.get(SCRAPE, include_in_schema=False)
        def scrape(request: Request) -> Response:
            headers = {"Cache-Control": "no-store"}
            credentials = request.headers.getlist("authorization")
            if len(credentials) != 1 or not hmac.compare_digest(credentials[0].encode(), expected):
                return Response(status_code=401, headers=headers)
            if not monitor.scraping.acquire(blocking=False):
                return Response(status_code=429, headers=headers | {"Retry-After": "1"})
            try:
                body = generate_latest(monitor.registry) + queue_export(factory)
                return Response(
                    content=body, headers=headers | {"Content-Type": CONTENT_TYPE_LATEST}
                )
            finally:
                monitor.scraping.release()

    return monitor
