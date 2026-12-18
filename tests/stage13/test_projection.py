"""The optional order window cannot replace, weaken or widen the row-policy projection."""

import pytest

from services.control_plane.schemas.contracts import RetryClass
from services.control_plane.services.errors import AuthorizationDeniedError
from services.data_mcp.catalog import policy_context_in_transaction
from services.data_mcp.policy_compiler import PolicyCompiler, order_page
from tests.stage10.fixtures import EMPLOYEE
from tests.stage13.support import FINANCE, exports


def test_only_canonical_order_windows_are_duplicated_after_authorization() -> None:
    with exports(4) as case:
        with case.factory() as tx:
            ctx = policy_context_in_transaction(tx, FINANCE, "trace_check", ("sales",))
        query = order_page("derived.orders", "west", "2026-09", 42, 1000).sql(dialect="postgres")
        decision = PolicyCompiler.compile(query, ctx)
        assert decision.compiled_sql and decision.applied_limit == 1000
        inner, barrier, outer = decision.compiled_sql.partition("OFFSET 0")
        assert barrier and "'east'" in inner
        for part in (inner, outer):
            assert all(
                term in part for term in ("'west'", "'2026-09'", "> 42", "ORDER BY", "LIMIT 1000")
            )
        # Ordinary queries retain a single outer sort/limit, including other projections,
        # alternative orderings, smaller platform caps and principals without export rights.
        for changed, scope in (
            (query.replace("amount, refund_amount", "refund_amount, amount"), ctx),
            (query.replace("ORDER BY", "AND amount > 0 ORDER BY"), ctx),
            (query.replace("ASC", "DESC"), ctx),
            (query, ctx.model_copy(update={"principal": EMPLOYEE})),
            (query, ctx.model_copy(update={"max_limit": 5})),
        ):
            checked = PolicyCompiler.compile(changed, scope)
            assert checked.compiled_sql
            before, barrier, after = checked.compiled_sql.partition("OFFSET 0")
            assert barrier and "'east'" in before
            assert "ORDER BY" not in before and "LIMIT" not in before
            assert "ORDER BY" in after and f"LIMIT {scope.max_limit}" in after


def test_denied_detail_column_cannot_be_accessed_through_the_keyset_query() -> None:
    # Publish under exactly this grant. A later policy change would invalidate
    # the report scope before the independent detail query can be compiled.
    with exports(4, hide_key=True) as case:
        assert case.core.service.read(FINANCE, case.report).amount_cents == 4800
        with case.factory() as tx:
            ctx = policy_context_in_transaction(tx, FINANCE, "trace_scope", ("sales",))
        query = order_page("derived.orders", "east", "2026-09", 0, 1000).sql(dialect="postgres")
        decision = PolicyCompiler.compile(query, ctx)
        assert decision.retry_class == RetryClass.TERMINAL_BLOCK and decision.compiled_sql is None

        with pytest.raises(AuthorizationDeniedError):
            case.submit()
        with case.factory() as tx:
            records = tx.audit_traces.list_recent(FINANCE.principal_id)
            assert sum(r.retry_class == RetryClass.TERMINAL_BLOCK for r in records) == 1
        assert case.orders.reads == 1
