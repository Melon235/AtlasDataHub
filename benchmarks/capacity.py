"""Open-loop, fixed-arrival pressure. Include client delay, slow drains and misses."""

import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal

from benchmarks.business_load import nearest_rank

Kind = Literal["report", "query"]


@dataclass(frozen=True)
class Sample:
    kind: Kind
    result: str
    duration_ms: int
    lag_ms: int
    scheduled_second: int


@dataclass(frozen=True)
class Window:
    samples: list[Sample]
    elapsed: float
    peak: int

    def summary(self) -> str:
        fields = [f"n={len(self.samples)} wall_s={self.elapsed:.2f}"]
        for kind in ("report", "query"):
            subset = [s for s in self.samples if s.kind == kind]
            latencies = [s.duration_ms for s in subset if s.result == "ok"]
            fields.append(f"{kind}={len(latencies)}/{len(subset)}")
            if latencies:
                fields.append(
                    "ms_p50_p95_p99_max="
                    + "/".join(str(nearest_rank(latencies, p)) for p in (50, 95, 99, 100))
                )
        total = sum(s.result == "ok" for s in self.samples)
        fields.append(
            f"ok_s={total / self.elapsed:.2f} lag_p99_ms={nearest_rank([s.lag_ms for s in self.samples], 99)}"
        )
        fields.append(f"peak_pending={self.peak}")
        for kind in ("report", "query"):
            by_minute: dict[int, list[int]] = {}
            for row in self.samples:
                if row.kind == kind and row.result == "ok":
                    by_minute.setdefault(row.scheduled_second // 60, []).append(row.duration_ms)
            fields.append(
                kind
                + "_minute_p95="
                + ",".join(
                    str(nearest_rank(by_minute[i], 95)) if i in by_minute else "NA"
                    for i in range(max(s.scheduled_second for s in self.samples) // 60 + 1)
                )
            )
        failures = Counter(s.result for s in self.samples if s.result != "ok")
        return " ".join(fields) + f" failures={dict(failures)}"


async def fixed_rate(
    send: Callable[[int, Kind], Awaitable[str]], seconds: int, rate: int, *, max_pending: int = 128
) -> Window:
    if not 1 <= seconds <= 1800 or not 1 <= rate <= 500 or not 1 <= max_pending <= 1024:
        raise ValueError("Invalid arrival bounds")
    clock = asyncio.get_running_loop().time
    start = clock()
    observations: list[Sample] = []
    in_flight = peak = 0

    async def issue(i: int, kind: Kind, due: float) -> None:
        nonlocal in_flight
        sent = clock()
        try:
            result = await send(i, kind)
            observations.append(
                Sample(
                    kind,
                    result,
                    round((clock() - due) * 1000),
                    max(0, round((sent - due) * 1000)),
                    i // rate,
                )
            )
        finally:
            in_flight -= 1

    async with asyncio.TaskGroup() as tasks:
        for index in range(seconds * rate):
            due = start + index / rate
            await asyncio.sleep(max(0.0, due - clock()))
            kind: Kind = "query" if index % 5 == 0 else "report"
            if in_flight >= max_pending:
                observations.append(
                    Sample(
                        kind,
                        "client_overflow",
                        0,
                        max(0, round((clock() - due) * 1000)),
                        index // rate,
                    )
                )
                continue
            in_flight += 1
            peak = max(peak, in_flight)
            tasks.create_task(issue(index, kind, due))
        await asyncio.sleep(max(0.0, start + seconds - clock()))
    return Window(observations, clock() - start, peak)
