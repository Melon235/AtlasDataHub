"""The scoped path must have the same compiler decisions as the complete catalog."""

from unittest.mock import patch

import pytest

from services.control_plane.schemas.contracts import ClearanceLevel
from services.control_plane.services.errors import AuthorizationDeniedError
from services.data_mcp.catalog import fixed_table_context, policy_context_in_transaction
from services.data_mcp.policy_compiler import PolicyCompiler
from tests.stage10.fixtures import EMPLOYEE, scenario
from tests.unit.test_repositories_uow import asset, audit, binding, domain

TABLE = "derived.orders"


@pytest.mark.parametrize("alias", ["orders", ' "DERIVED". "Orders" ', "derived.orders", None])
def test_precise_lookup_preserves_cross_domain_collision_checks(alias: str | None) -> None:
    with scenario() as case:
        report = case.publish()
        with case.service.factory() as tx:
            tx.domains.create(domain("finance"))
            tx.data_assets.create(asset("ledger", "finance"))
            tx.data_assets.create(asset("irrelevant"))
            tx.asset_bindings.create(
                binding().model_copy(
                    update={
                        "binding_id": "other",
                        "asset_id": "ledger",
                        "domain_id": "finance",
                        "derived_warehouse_table": alias or "derived.ledger",
                        "masking_pushed_down": True,
                    }
                )
            )
            tx.commit()
        with case.service.factory() as tx:
            full = policy_context_in_transaction(tx, EMPLOYEE, "same_trace", ("sales",))
            with (
                patch.object(tx.data_assets, "list_by_scope", side_effect=AssertionError),
                patch.object(tx.asset_bindings, "list_by_domains", side_effect=AssertionError),
            ):
                narrow = fixed_table_context(tx, EMPLOYEE, "same_trace", "sales", TABLE)
            assert "irrelevant" in full.assets_by_id and "irrelevant" not in narrow.assets_by_id
            assert "ledger" not in narrow.assets_by_id
            sql = "SELECT SUM(amount) FROM derived.orders"
            original = PolicyCompiler.compile(sql, full)
            scoped = PolicyCompiler.compile(sql, narrow)
            assert scoped == original
            assert bool(scoped.compiled_sql) == (alias is None)
        if alias:
            with pytest.raises(AuthorizationDeniedError):
                case.service.read(EMPLOYEE, report)
            with case.service.factory() as tx:
                assert any(
                    a.status_code == "TERMINAL_BLOCK"
                    for a in tx.audit_traces.list_recent(EMPLOYEE.principal_id)
                )
        else:
            assert case.service.read(EMPLOYEE, report).amount_cents == 20000


@pytest.mark.parametrize("change", ["inactive", "mask", "classification"])
def test_live_authority_is_checked_again_after_catalog_changes(change: str) -> None:
    with scenario() as case:
        report = case.publish()
        assert case.service.read(EMPLOYEE, report).sequence == 1
        with case.service.factory() as tx:
            if change == "mask":
                tx.asset_bindings.upsert(binding(), audit=audit("disable_mask"))
            else:
                item = tx.data_assets.get_by_id("orders")
                tx.data_assets.upsert(
                    item.model_copy(
                        update=(
                            {"is_active": False}
                            if change == "inactive"
                            else {"classification": ClearanceLevel.RESTRICTED}
                        )
                    ),
                    audit=audit("modify_asset"),
                )
            tx.commit()
        with pytest.raises(AuthorizationDeniedError):
            case.service.read(EMPLOYEE, report)


@pytest.mark.parametrize(
    ("query", "target"),
    [
        ("SELECT SUM(amount) FROM derived.orders", TABLE),
        ("select o.amount from derived.orders o where amount > 0 limit 10", TABLE),
        ("SELECT SUM(amount) FROM orders", None),
        ("SELECT amount FROM (SELECT amount FROM derived.orders) o", None),
        ("WITH totals AS (SELECT SUM(amount) FROM derived.orders) SELECT * FROM totals", None),
        ("SELECT * FROM derived.orders a JOIN derived.b b ON a.id=b.id", None),
        ("SELECT 1", None),
        ("SELECT amount FROM derived.orders; SELECT 1", None),
    ],
)
def test_hint_only_for_one_qualified_relation(query: str, target: str | None) -> None:
    assert PolicyCompiler.single_table_target(query) == target
    with scenario() as case, case.service.factory() as tx:
        full = policy_context_in_transaction(tx, EMPLOYEE, "test_hint", ("sales",), 7)
        scoped = policy_context_in_transaction(
            tx, EMPLOYEE, "test_hint", ("sales",), 7, target=target
        )
        assert PolicyCompiler.compile(query, scoped) == PolicyCompiler.compile(query, full)
