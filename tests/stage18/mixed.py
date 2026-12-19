"""Two producers and concurrent report/query traffic on three monthly books."""

import asyncio
import math
from bisect import bisect_right
from collections import Counter
from dataclasses import dataclass, field
from time import perf_counter

import httpx

from benchmarks.capacity import Kind, Window, fixed_rate
from services.control_plane.database import ControlPool
from services.control_plane.schemas.deliveries import Delivery
from services.control_plane.schemas.finance import Payment, SettlementBatch, Source
from services.control_plane.schemas.workflow import CommandResult
from services.control_plane.services.deliveries import DeliveryService, part_key
from services.control_plane.services.finance import FinanceService
from tests.stage15.support import CONTROLLER
from tests.stage16.signals import values
from tests.stage16.traffic import Traffic
from tests.stage17.quarter import Log, PeriodInput, summary
from tests.stage17.support import BANK_ISSUER, ISSUER, SEAL, declaration
from tests.stage18.processes import Attempts


def failure_sites(error: BaseException) -> list[str]:
    """List only exception classes and harness locations, never arguments or locals."""
    if isinstance(error, BaseExceptionGroup):
        return [site for child in error.exceptions for site in failure_sites(child)]
    frame = error.__traceback__
    site = "outside"
    while frame:
        if frame.tb_frame.f_globals.get("__name__") == __name__:
            site = f"{frame.tb_frame.f_code.co_name}:{frame.tb_lineno}"
        frame = frame.tb_next
    return [f"{site}/{type(error).__name__}"]


@dataclass(frozen=True, repr=False)
class Feed:
    uid: str
    book: str
    source: Source
    parts: list[bytes]
    issuer: str
    sender: str

    @property
    def path(self) -> str:
        return f"/api/v1/finance/books/{self.book}/deliveries/{self.uid}"


def prepare_feed(
    svc: FinanceService, ref: str, stream: PeriodInput, source: Source, issuer: str, sender: str
) -> Feed:
    # Each source owns a disjoint set of events. A refund can post before payment.
    parts = []
    entries: list[Payment] = []
    for packet in stream.batches():
        entries.extend(packet.entries[int(source == "BANK") :: 2])
        if len(entries) == 200:
            parts.append(SettlementBatch(source=source, entries=tuple(entries)))
            entries = []
    if entries:
        parts.append(SettlementBatch(source=source, entries=tuple(entries)))
    book = svc.get(CONTROLLER, ref).book
    plan = declaration(book, parts, source=source)
    principal = BANK_ISSUER if source == "BANK" else ISSUER
    uid = (
        DeliveryService(svc.factory).declare(principal, ref, f"plan-{source}-{ref}", plan).entity_id
    )
    return Feed(uid, ref, source, [b.model_dump_json().encode() for b in parts], issuer, sender)


def percentiles(values: list[float], key: str) -> dict[str, int | float]:
    ordered = sorted(values)
    return {
        f"{key}_p{q}_ms": round(1000 * ordered[math.ceil(q * len(ordered) / 100) - 1], 2)
        for q in (50, 95, 99)
    }


@dataclass
class Uploads:
    start: dict[str, float] = field(default_factory=dict)
    finish: dict[str, float] = field(default_factory=dict)
    attempts: Counter[str] = field(default_factory=Counter)
    wave: list[float] = field(default_factory=list)
    read_starts: list[float] = field(default_factory=list)
    cache_hits: int = 0
    last_seal: float = 0
    http_checkouts: float = 0
    http_aborted: float = 0
    pool_seconds: float = 0
    telemetry_rejected: float = 0
    denials: Counter[str] = field(default_factory=Counter)

    async def counters(self, traffic: Traffic, weight: int) -> None:
        for i in range(len(traffic.routes)):
            page = await traffic.scrape(i)
            self.telemetry_rejected += weight * sum(values(page, "atlas_capacity_rejections_total"))
            metric = "atlas_operation_duration_seconds_"
            self.http_checkouts += weight * sum(
                values(page, metric + "count", operation="db.checkout")
            )
            self.http_aborted += weight * sum(
                values(page, metric + "count", operation="db.transaction", result="error")
            )
            self.pool_seconds += weight * sum(values(page, metric + "sum", operation="db.checkout"))

    async def request(self, client: httpx.AsyncClient, url: str, feed: Feed, n: int) -> None:
        slot = part_key(feed.uid, n) if n else feed.uid
        op = "put" if n else "seal"
        if n:
            self.start[slot] = perf_counter()
        for _ in range(20):
            headers = {
                "Authorization": feed.sender if n else feed.issuer,
                "Content-Type": "application/json",
                "Idempotency-Key": f"mixed-{op}-{slot}",
            }
            if n:
                r = await client.put(
                    url + feed.path + f"/parts/{n}", headers=headers, content=feed.parts[n - 1]
                )
            else:
                r = await client.post(
                    url + feed.path + "/seal", headers=headers, json=SEAL.model_dump()
                )
            self.attempts[f"{op}_{r.status_code}"] += 1
            if r.status_code == 429:
                assert r.headers["Retry-After"] == "1"
                reason = r.json()["reason_code"]
                assert reason in ("HTTP_CAPACITY", "SETTLEMENT_CAPACITY")
                self.denials[reason] += 1
                await asyncio.sleep(1)
                continue
            # Input and command keys here are fixed and independently known to
            # be unique. Surface conflicts and record any bounded client retry.
            if r.status_code == 409 and r.json().get("reason_code") == "ENTITY_CONFLICT":
                await asyncio.sleep(0.1)
                continue
            assert r.status_code == (202 if n else 200), r.status_code
            receipt = CommandResult.model_validate(r.json())
            assert receipt.entity_id == slot
            if n:
                self.finish[slot] = perf_counter()
            else:
                self.last_seal = perf_counter()
            return
        raise AssertionError("Client submission budget exhausted")

    def report(
        self, events: int, attempts: list[Attempts], window: Window, log: Log
    ) -> dict[str, int | float]:
        commits = {slot: t for result in attempts for slot, t in result.confirmed.items()}
        count = sum(len(a.confirmed) for a in attempts)
        assert len(commits) == count == len(self.start) == len(self.finish)
        assert self.start.keys() == self.finish.keys() == commits.keys()
        accepted = [t - self.start[k] for k, t in self.finish.items()]
        posted = [t - self.start[k] for k, t in commits.items()]
        assert min(posted) > 0 and all(self.finish[k] <= t for k, t in commits.items())
        elapsed = max(commits.values()) - min(self.start.values())
        tx = [dt for w in attempts for dt in w.intervals]
        checkouts = [dt for w in attempts for dt in w.acquisitions]
        errors = Counter[str]()
        for worker in attempts:
            errors.update(worker.transactions)
        log(
            f"mixed events={events} parts={count} elapsed_s={elapsed:.3f} event_s={events / elapsed:.2f} "
            f"drain_s={max(commits.values()) - self.last_seal:.3f} upload_s={sum(self.wave):.3f} requests={dict(self.attempts)}"
        )
        log("mixed intake " + summary(accepted) + " final " + summary(posted))
        log(
            f"mixed worker commits={len(tx)} {summary(tx)} attempts={dict(errors)} "
            f"checkouts={len(checkouts)} pool_ms={1000 * sum(checkouts):.2f} by_process={[len(a.confirmed) for a in attempts]}"
        )
        log(
            f"mixed api checkouts={int(self.http_checkouts)} tx_aborts={int(self.http_aborted)} pool_ms={1000 * self.pool_seconds:.2f}"
        )
        # All acceptance timestamps are client observations. Each final
        # timestamp is taken by the worker after that transaction committed.
        pending = peak = 0
        for _, delta in sorted(
            [(t, 1) for t in self.finish.values()] + [(t, -1) for t in commits.values()]
        ):
            pending += delta
            peak = max(peak, pending)
        assert pending == 0
        assert self.attempts["put_202"] == count and self.attempts["seal_200"] == 6
        assert self.telemetry_rejected == sum(self.denials.values()) + sum(
            s.result == "admission" for s in window.samples
        )
        accepted_at = sorted(self.finish.values())
        committed_at = sorted(commits.values())
        assert len(self.read_starts) == len(window.samples)
        while_pending = sum(
            bisect_right(accepted_at, t) > bisect_right(committed_at, t) for t in self.read_starts
        )
        result: dict[str, int | float] = {
            "events": events,
            "parts": count,
            "elapsed_s": round(elapsed, 3),
            "events_per_s": round(events / elapsed, 2),
            "drain_s": round(max(0, max(commits.values()) - self.last_seal), 3),
            "peak_received_pending": peak,
            "worker_commits": len(tx),
            "worker_gate_attempts": sum(w.gates for w in attempts),
            "worker_gate_denials": sum(w.contended for w in attempts),
            "worker_empty_transactions": errors["empty"],
            "worker_pool_ms": round(sum(checkouts) * 1000, 2),
            "worker_min_parts": min(len(w.confirmed) for w in attempts),
            "worker_max_parts": max(len(w.confirmed) for w in attempts),
            "worker_serialization": errors["40001"],
            "worker_busy": errors["_Busy"],
            "worker_exhausted_passes": errors["exhausted"],
            "worker_checkouts": len(checkouts),
            "api_checkouts": int(self.http_checkouts),
            "api_pool_ms": round(self.pool_seconds * 1000, 2),
            "api_failed_transactions": int(self.http_aborted),
            "intake_202": self.attempts["put_202"],
            "intake_429": self.attempts["put_429"],
            "intake_409": self.attempts["put_409"],
            "seal_200": self.attempts["seal_200"],
            "seal_429": self.attempts["seal_429"],
            "seal_409": self.attempts["seal_409"],
            "settlement_capacity": self.denials["SETTLEMENT_CAPACITY"],
            "http_capacity_writes": self.denials["HTTP_CAPACITY"],
            "read_peak_pending": window.peak,
            "read_window_s": round(window.elapsed, 3),
            "read_starts_during_backlog": while_pending,
            "query_cache_hits": self.cache_hits,
            "read_rejected": sum(s.result == "admission" for s in window.samples),
            **percentiles([s.lag_ms / 1000 for s in window.samples], "read_lag"),
            **percentiles(tx, "commit"),
            **percentiles(accepted, "intake"),
            **percentiles(posted, "final"),
        }
        log("mixed reads " + window.summary())
        for kind in ("report", "query"):
            selected = [s for s in window.samples if s.kind == kind]
            durations = [s.duration_ms / 1000 for s in selected if s.result == "ok"]
            assert durations
            result[kind + "_ok"] = len(durations)
            result[kind + "_offered"] = len(selected)
            result.update(percentiles(durations, kind))
            log(f"mixed {kind} ok={len(durations)}/{len(selected)} {summary(durations)}")
        assert not (set(errors) - {"empty", "40001", "_Busy", "exhausted", "40P01"})
        result["worker_deadlocks"] = errors["40P01"]
        return result


def finished(pool: ControlPool, feeds: list[Feed]) -> bool:
    with pool.uow() as tx:
        tx.set_read_only()
        states = [tx.records.get(Delivery, feed.uid).state for feed in feeds]
        assert set(states) <= {"READY", "POSTED"}, states
        return all(s == "POSTED" for s in states)


async def exercise(
    db: ControlPool,
    feeds: list[Feed],
    load: Traffic,
    senders: int,
    seconds: int,
    rate: int,
    log: Log,
) -> tuple[Uploads, Window]:
    await load.warmup()
    observed = Uploads()
    await observed.counters(load, -1)
    warm_hits = load.cache_hits

    async def timestamped(i: int, kind: Kind) -> str:
        observed.read_starts.append(perf_counter())
        return await load.send(i, kind)

    async def wave(pair: list[Feed]) -> None:
        # Fixed round-robin routes. Each producer sends its next request once
        # the previous one has a durable receipt. Descending sequence numbers.
        pending = [(feed, i) for i in range(len(pair[0].parts), 0, -1) for feed in pair]

        async def send(offset: int) -> None:
            url = load.routes[offset % len(load.routes)]
            for feed, n in pending[offset::senders]:
                await observed.request(load.client, url, feed, n)

        start = perf_counter()
        async with asyncio.TaskGroup() as producers:
            for k in range(senders):
                producers.create_task(send(k))
        observed.wave.append(perf_counter() - start)
        for i, feed in enumerate(pair):
            await observed.request(load.client, load.routes[i % len(load.routes)], feed, 0)

    # One sealed month provides background work from the first read. The two
    # later months are arriving while both consumers and readers are active.
    try:
        await wave(feeds[:2])
        async with asyncio.TaskGroup() as group:
            reads = group.create_task(fixed_rate(timestamped, seconds, rate))
            await wave(feeds[2:4])
            await wave(feeds[4:])
            async with asyncio.timeout(1200):
                while not await asyncio.to_thread(finished, db, feeds):
                    await asyncio.sleep(0.2)
    except Exception as exc:
        log(
            f"mixed failed={','.join(failure_sites(exc))} reads={len(observed.read_starts)} "
            f"attempts={dict(observed.attempts)}"
        )
        raise
    window = reads.result()
    observed.cache_hits = load.cache_hits - warm_hits
    await observed.counters(load, 1)
    await load.validate(window, log)
    assert len(window.samples) == seconds * rate
    return observed, window
