import hashlib

import pytest

from tests.stage19.journal import SalesMonth


@pytest.mark.parametrize("n", [2, 200, 201, 1000, 1003, 10003])
def test_independent_journals_keep_totals_but_require_two_reviews(n: int) -> None:
    month = SalesMonth(n)
    assert len(list(month.facts())) == n
    expected = {key: gross - refund for key, gross, refund in month.facts()}
    assert len(expected) == n and sum(expected.values()) == month.net
    assert 3 not in expected and 4 not in expected
    paid = {e.order_id: e.amount_cents for chunk in month.packets("ERP") for e in chunk.entries}
    returned = {
        e.order_id: e.amount_cents for chunk in month.packets("BANK") for e in chunk.entries
    }
    assert paid.keys() == expected.keys() == returned.keys()
    assert sum(paid.values()) == month.gross
    assert sum(paid.values()) - sum(returned.values()) == month.net
    errors = {
        k: paid[k] - returned[k] - amount
        for k, amount in expected.items()
        if paid[k] - returned[k] != amount
    }
    assert errors == {1: 1, 2: -1}
    assert sum(1 for _ in month.packets("ERP")) == month.parts
    assert sum(1 for _ in month.packets("BANK")) == month.parts


def test_two_order_report_is_an_exact_reconciliation_file() -> None:
    csv = (
        b"order_id,amount_cents,refund_cents,net_cents,reported_cents\r\n"
        b"1,12000,1200,10800,10800\r\n"
        b"2,8000,800,7200,7200\r\n"
    )
    assert SalesMonth(2).export_hash() == hashlib.sha256(csv).hexdigest()


def test_journey_size_is_bounded() -> None:
    for count in (0, 1, 100004, True):
        with pytest.raises(ValueError):
            SalesMonth(count)
