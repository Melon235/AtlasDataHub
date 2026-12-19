"""Read bounded aggregate counters from a Prometheus text snapshot."""

from dataclasses import dataclass
from time import monotonic

from prometheus_client.parser import text_string_to_metric_families


def values(raw: str, name: str, **labels: str) -> list[float]:
    return [
        s.value
        for metric in text_string_to_metric_families(raw)
        for s in metric.samples
        if s.name == name and all(s.labels.get(k) == v for k, v in labels.items())
    ]


def operations(pages: list[str]) -> str:
    prefix = "atlas_operation_duration_seconds"
    totals: dict[str, list[float]] = {}
    for page in pages:
        for metric in text_string_to_metric_families(page):
            if metric.name != prefix:
                continue
            for sample in metric.samples:
                row = totals.setdefault(sample.labels["operation"], [0.0] * 4)
                if sample.name == prefix + "_count":
                    row[0] += sample.value
                    if sample.labels["result"] == "error":
                        row[1] += sample.value
                elif sample.name == prefix + "_bucket" and sample.labels["le"] == "1.0":
                    row[2] += sample.value
                elif sample.name == prefix + "_sum":
                    row[3] += sample.value
    counts = [
        f"{name}={int(n)}/{int(errors)}/{int(n - fast)}/{1000 * elapsed / n:.2f}"
        for name, (n, errors, fast, elapsed) in sorted(totals.items())
        if n
    ]
    return "stage16 operation=calls/errors/over_1s/mean_ms " + " ".join(counts)


@dataclass(frozen=True)
class Footprint:
    at: float
    cpu: float
    rss: float

    @classmethod
    def total(cls, pages: list[str]) -> "Footprint | None":
        # ProcessCollector emits these metrics on Linux hosts with /proc.
        cpu = [v for p in pages for v in values(p, "atlas_process_cpu_seconds_total")]
        rss = [v for p in pages for v in values(p, "atlas_process_resident_memory_bytes")]
        if not cpu and not rss:
            return None
        assert len(cpu) == len(rss) == len(pages)
        return cls(monotonic(), sum(cpu), sum(rss) / (1024 * 1024))

    @staticmethod
    def summarize(samples: list["Footprint"]) -> str:
        begin, end = samples[0], samples[-1]
        assert end.at > begin.at and end.cpu >= begin.cpu
        cores = (end.cpu - begin.cpu) / (end.at - begin.at)
        return f"api_cores_mean={cores:.2f} api_rss_mib=" + ",".join(
            str(round(s.rss)) for s in samples
        )
