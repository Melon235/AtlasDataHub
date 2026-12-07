from collections.abc import Sequence

import pytest
from psycopg import sql

from services.control_plane.services.shadow_swap_service import ShadowSwapError
from services.orchestrator.catalog import PIPELINES
from services.orchestrator.warehouse_materializer import PostgresPgcryptoStagingMaterializer
from tests.unit.test_shadow_swap import FakeWriter

P = PIPELINES[0]


class Connection(FakeWriter):
    mismatch = False

    def execute(
        self, query: sql.SQL | sql.Composed, params: Sequence[object] | None = None, /
    ) -> None:
        super().execute(query, params)
        if query.as_string().startswith(
            ("SELECT NOT c.relrowsecurity", "SELECT current_setting('log_parameter_max_length')")
        ):
            self.row = (True,)
        if query.as_string().startswith("SELECT pg_catalog.obj_description"):
            self.row = (None,)
        if query.as_string().startswith("WITH expected"):
            self.row = (3, 0, 6, self.mismatch)


def test_pg_generation_and_attestation() -> None:
    c = Connection({P.staging: 15, P.raw: 7})
    m = PostgresPgcryptoStagingMaterializer(lambda: c, hash_salt="k" * 32)
    m.materialize(P)
    with m.inspect(P) as gate:
        assert gate.report.row_count == 3
        with pytest.raises(ValueError):
            gate.stamp_quality_seal(P.staging, "invalid")
        gate.stamp_quality_seal(P.staging, "atlasdh:staged:" + "a" * 64)
    commands = [s for s, _ in c.commands]
    assert any(
        "public.digest" in s and '"raw_restricted"."sales_orders_raw"' in s for s in commands
    )
    assert any("REVOKE ALL" in s and "FROM PUBLIC, warehouse_ro" in s for s in commands)
    assert any(s.startswith("COMMENT ON TABLE") and "atlasdh:staged:" in s for s in commands)
    assert all("k" * 32 not in s for s in commands)
    c.mismatch = True
    with m.inspect(P) as gate:
        assert not gate.report.masking_verified
        with pytest.raises(ValueError):
            gate.stamp_quality_seal(P.staging, "atlasdh:staged:" + "b" * 64)
    c.pending[P.staging] = 16
    with pytest.raises(ValueError, match="GENERATION_CHANGED"), m.inspect(P):
        pytest.fail("replacement admitted")


@pytest.mark.parametrize(
    ("db", "user", "auto"),
    [
        ("control_plane", "writer", False),
        ("warehouse", "warehouse_ro", False),
        ("warehouse", "writer", True),
    ],
)
def test_wrong_session_never_writes(db: str, user: str, auto: bool) -> None:
    c = FakeWriter({}, database=db, user=user, auto=auto)
    adapter = PostgresPgcryptoStagingMaterializer(lambda: c, hash_salt="k" * 16)
    with pytest.raises((ValueError, ShadowSwapError)):
        adapter.materialize(P)
    assert c.closed and c.commits == 0 and not any(s.startswith("DROP") for s, _ in c.commands)
