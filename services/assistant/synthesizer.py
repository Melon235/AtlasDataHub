"""Local, evidence-bound presentation of governed query results."""

import json
import re
from typing import Literal, NamedTuple, Protocol

from services.assistant.state import AssistantExecutionOutput


class SynthesizedAnswer(NamedTuple):
    text: str
    mode: Literal["local", "api"]
    model: str | None
    notice: str | None


class AnswerSynthesizer(Protocol):
    @property
    def mode(self) -> Literal["local", "intranet", "api"]: ...
    async def synthesize(self, output: AssistantExecutionOutput) -> str | SynthesizedAnswer: ...


def _quote(value: str) -> str:
    fence = "`" * max(3, 1 + max((len(x) for x in re.findall(r"`+", value)), default=0))
    return f"\n{fence}\n{value}\n{fence}"


class DeterministicLocalSynthesizer:
    mode: Literal["local"] = "local"

    async def synthesize(self, output: AssistantExecutionOutput) -> str:
        if output.blocked or output.status == "DENIED":
            return "当前授权不允许交付该查询结果。"
        parts = []
        panel = output.sql_panel
        if panel and panel.decision_outcome == "ALLOW" and panel.row_count:
            metric = output.metric_definition
            if (
                metric
                and panel.submitted_sql
                == f"SELECT {metric.sql_expression} AS value FROM {metric.target_derived_table}"
                and panel.row_count == 1
                and len(panel.columns) == 1
            ):
                parts.append(
                    "按已登记的数据库口径计算"
                    + _quote(
                        f"{metric.display_name} = {panel.rows[0][0]} {metric.unit or ''}".rstrip()
                    )
                )
            parts.append(f"查询返回 {panel.row_count} 行。")
            parts.append(_quote(json.dumps([panel.columns, *panel.rows[:5]], ensure_ascii=False)))
        elif panel:
            parts.append("本次 SQL 没有可交付的数据行。")
        if panel and panel.submitted_sql:
            parts.append("提交的 SQL" + _quote(panel.submitted_sql))
            if panel.rewritten_sql:
                parts.append("纠偏后的 SQL" + _quote(panel.rewritten_sql))
            if panel.target_table:
                parts.append("脱敏派生表" + _quote(panel.target_table))
            if panel.applied_limit:
                parts.append(
                    f"PolicyCompiler 已校验授权范围、适用的行过滤条件，并限制最多返回 {panel.applied_limit} 行。"
                )
        if panel and panel.truncated:
            parts.append("结果已按载荷字节上限截断。")
        for e in output.rag_evidence:
            parts.append(f"本地依据 [{e.citation_id}]" + _quote(e.content[:512]))
        for alert in output.conflict_alerts:
            parts.append(
                f"{alert.conflict_severity.value} · [{alert.citation_id}] {alert.conflict_summary}"
                + _quote(
                    f"登记公式 {alert.db_sql_expression}\n文档摘录 {alert.doc_excerpt}\n修订 {alert.expected_revision_id} → {alert.observed_revision_id}"
                )
            )
        if output.lineage_summary:
            parts.append(
                f"血缘包含 {len(output.lineage_summary.nodes)} 个节点，其中 {output.lineage_summary.redacted_node_count} 个已脱敏。"
            )
        if output.boundary_notice:
            parts.append(output.boundary_notice)
        return "\n\n".join(parts) or "当前范围内没有可交付的本地结果。"
