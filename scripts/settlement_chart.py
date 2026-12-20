"""Render the two portfolio figures from the same per-trial measurements."""

import csv
from pathlib import Path
from statistics import median
from xml.sax.saxutils import escape

DIRECTORY = Path(__file__).resolve().parents[1] / "docs/benchmarks"
DARK, MUTED, TEAL = "#123047", "#395a73", "#087369"


def chart(english: bool) -> str:
    def label(chinese: str, translated: str) -> str:
        return translated if english else chinese

    with (DIRECTORY / "settlement-mixed.csv").open(encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    variants = {
        "reference": label("17 · 单批基线", "17 · Baseline"),
        "single": label("18 · 租户单批", "18 · Tenant single"),
        "book": label("18 · 按账本合批", "18 · Book batch"),
        "tenant": label("18 · 按租户合批", "18 · Tenant batch"),
    }
    title = label("并发上传时，流水多久能入账？", "How long until a batch reaches the ledger?")
    subtitle = label(
        "每轮 12 万笔合成流水，两个 API 进程与两个消费者。每组四轮，读请求每轮 450 次。",
        "120,000 synthetic events per run · 2 API processes · 2 workers · 4 runs · 450 reads per run",
    )
    language = label("zh-CN", "en")
    svg = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1000 622" lang="{language}" '
        'role="img" aria-labelledby="title desc" '
        'font-family="system-ui, PingFang SC, Microsoft YaHei, Noto Sans CJK SC, sans-serif">',
        f'<title id="title">{title}</title>',
        f'<desc id="desc">{subtitle}</desc>',
        '<rect width="1000" height="622" rx="16" fill="#f3f7fa"/>',
    ]

    def text(
        x: int,
        y: int,
        value: str,
        size: int = 17,
        color: str = DARK,
        *,
        right: bool = False,
        bold: bool = False,
    ) -> None:
        anchor = "end" if right else "start"
        weight = 700 if bold else 500
        svg.append(
            f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{weight}" '
            f'fill="{color}" text-anchor="{anchor}">{escape(value)}</text>'
        )

    def bar(x: int, y: int, width: float, fill: str) -> None:
        svg.append(f'<rect x="{x}" y="{y}" width="{width:.2f}" height="14" rx="3" fill="{fill}"/>')

    text(36, 34, "ATLASDATAHUB", 14, TEAL, bold=True)
    text(
        964,
        34,
        label("STAGE 17 / 18　单机合成实验", "STAGE 17 / 18   LOCAL BENCHMARK"),
        14,
        MUTED,
        right=True,
    )
    text(36, 77, title, 29, bold=True)
    text(36, 109, subtitle, 17, MUTED)
    for clients, y, h in ((6, 135, 228), (32, 380, 150)):
        svg.append(
            f'<rect x="32" y="{y}" width="936" height="{h}" rx="12" fill="#fff" stroke="#cddce6"/>'
        )
        row_top = y + 34
        text(
            52,
            row_top,
            label(f"{clients} 个上传客户端", f"{clients} upload clients"),
            18,
            bold=True,
        )
        if clients == 6:
            text(245, row_top, label("最终入账（笔/秒）", "Posted events / s"), 16, MUTED)
        else:
            text(245, row_top, label("上传限流次数 / 尝试数", "Upload 429s / attempts"), 16, MUTED)
            text(576, row_top, label("笔/秒", "Events / s"), 16, MUTED, right=True)
        text(739, row_top, label("入账 P95", "Posting p95"), 16, MUTED, right=True)
        text(946, row_top, label("读成功 / 请求", "Correct reads / total"), 16, MUTED, right=True)
        svg.append(f'<path d="M52 {y + 48}H946" stroke="#dbe4ec"/>')
        modes = list(variants) if clients == 6 else ["reference", "tenant"]
        for i, mode in enumerate(modes):
            group = [r for r in rows if r["mode"] == mode and int(r["senders"]) == clients]
            if len(group) != 4 or any(int(r["verified_events"]) != 120000 for r in group):
                raise ValueError("Incomplete trial group")
            rate = median(float(r["events_per_s"]) for r in group)
            p95 = median(float(r["final_p95_ms"]) for r in group) / 1000
            reads = sum(int(r["report_ok"]) + int(r["query_ok"]) for r in group)
            offered = sum(int(r["report_offered"]) + int(r["query_offered"]) for r in group)
            if offered != 1800 or not 0 < rate <= 2000:
                raise ValueError("Check the chart scales and labels")
            baseline = y + 81 + i * 41
            color = {"reference": "#647b8f", "tenant": TEAL}.get(mode, "#3572a6")
            text(52, baseline, variants[mode], 17, color, bold=True)
            if clients == 6:
                bar(245, baseline - 13, 225, "#e6eef4")
                bar(245, baseline - 13, 225 * rate / 2000, color)
            else:
                blocked = sum(int(r["intake_429"]) for r in group)
                attempts = blocked + sum(int(r["intake_202"]) + int(r["intake_409"]) for r in group)
                text(245, baseline, f"{blocked:,} / {attempts:,}", 18, "#87501c")
            text(576, baseline, f"{rate:,.2f}", 18, color, right=True, bold=True)
            text(739, baseline, f"{p95:.2f} s", 18, right=True)
            text(946, baseline, f"{reads:,} / {offered:,}", 18, right=True)
    text(
        36,
        566,
        label(
            "吞吐与入账 P95 取四轮中位数，读写计数为四轮合计。横条以 0 至 2,000 笔/秒为尺度。",
            "Rates and p95 are medians across runs. Counts are totals. Bar scale is 0 to 2,000 events/s.",
        ),
        16,
        MUTED,
    )
    text(
        36,
        595,
        label(
            "从首次上传计至入账提交，包含重试。读请求不重试。查询预热，制度和模型采用固定响应。",
            "Posting includes retries. Reads are not retried. Warm queries use fixed policy and model responses.",
        ),
        16,
        MUTED,
    )
    return "\n".join([svg[0], *["  " + item for item in svg[1:]], "</svg>", ""])


if __name__ == "__main__":
    for en, suffix in ((False, ""), (True, ".en")):
        (DIRECTORY / f"settlement-mixed{suffix}.svg").write_text(chart(en), encoding="utf-8")
