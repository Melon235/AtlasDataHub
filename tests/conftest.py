"""Keep host provider configuration out of the offline verification process."""

import os

import pytest


def pytest_configure(config: pytest.Config) -> None:
    # Clear these before collection imports the default ASGI application.
    # Protocol tests set their own mock transports or loopback endpoints.
    env = pytest.MonkeyPatch()
    config.add_cleanup(env.undo)
    for name in tuple(os.environ):
        if name.startswith(("ATLAS_LLM_", "ATLAS_SQL_", "OTEL_")) or name in {
            "DATA_MCP_URL",
            "ATLASRAG_MCP_URL",
            "ATLAS_SHARED_SESSIONS",
            "ATLAS_SETTLEMENT_SOURCES",
            "ATLAS_CONTROL_DB_SLOTS",
            "ATLAS_METRICS_TOKEN",
            "ATLAS_HTTP_INFLIGHT",
            "ATLAS_QUERY_INFLIGHT",
            "ATLAS_SETTLEMENT_INFLIGHT",
            "ATLAS_OTLP_TRACES_URL",
            "ATLAS_TRACE_SAMPLE_RATIO",
        }:
            env.delenv(name)


@pytest.fixture
def legacy_books(monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise the original synchronous contract of pre-0012 books only."""
    monkeypatch.setattr("services.control_plane.services.finance.configured_sources", lambda: ())
