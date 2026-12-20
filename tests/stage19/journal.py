"""The two external files are generated independently from the expected business case."""

import hashlib
from collections.abc import Iterator
from dataclasses import dataclass

from services.control_plane.schemas.finance import Payment, SettlementBatch, Source
from tests.stage15.support import event


@dataclass(frozen=True)
class SalesMonth:
    orders: int

    def __post_init__(self) -> None:
        if type(self.orders) is not int or not 2 <= self.orders <= 100003:
            raise ValueError("Choose 2..100003 orders")

    @property
    def gross(self) -> int:
        return 20000 + (self.orders - 2) * 1200

    @property
    def net(self) -> int:
        return 18000 + (self.orders - 2) * 1000

    @property
    def pages(self) -> int:
        return (self.orders + 999) // 1000

    @property
    def parts(self) -> int:
        return (self.orders + 199) // 200

    def facts(self) -> Iterator[tuple[int, int, int]]:
        yield (1, 12000, 1200)
        yield (2, 8000, 800)
        for i in range(5, self.orders + 3):
            # Orders 3 and 4 are outside the active month or region.
            yield (i, 1200, 200)

    def export_hash(self) -> str:
        # Pin the contract independently of the production CSV renderer.
        expected = hashlib.sha256(
            b"order_id,amount_cents,refund_cents,net_cents,reported_cents\r\n"
        )
        for n, gross, refund in self.facts():
            net = gross - refund
            expected.update(f"{n},{gross},{refund},{net},{net}\r\n".encode())
        return expected.hexdigest()

    def packets(self, source: Source) -> Iterator[SettlementBatch]:
        values: list[Payment] = []
        for n, gross, refund in self.facts():
            if source == "BANK":
                # Offset the two refunds by 1 cent in opposite directions.
                # The aggregate remains right. Two positions must stay open.
                amount = refund + {1: -1, 2: 1}.get(n, 0)
                values.append(event(n, amount, f"bank-return-{n}", refund=True))
            else:
                values.append(event(n, gross, f"erp-paid-{n}"))
            if len(values) == 200:
                yield SettlementBatch(source=source, entries=tuple(values))
                values = []
        if values:
            yield SettlementBatch(source=source, entries=tuple(values))
