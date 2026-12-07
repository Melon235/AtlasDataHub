"""Run only against an owned loopback stack and publish aggregate observations."""

import argparse
import asyncio
import json
import os
import platform
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

import httpx

from benchmarks.observations import GateFailure, MeasuredMcpTransport, require
from benchmarks.rules import verify_rules
from benchmarks.workloads import Suite, local_stack
from services.control_plane.auth.jwt_auth import InternalMcpAudienceLiteral
from services.control_plane.schemas.contracts import McpTargetAudience
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.transport import McpEndpointConfig
from services.workbench.accounts import ACCOUNTS

ROOT = Path(__file__).resolve().parents[1]
LAYERS = (
    "语句数",
    "只读 AST",
    "系统目录",
    "函数约束",
    "表授权",
    "递归表授权",
    "CTE 遮蔽",
    "禁读列",
    "物理脱敏",
    "行过滤后放行",
    "有界 LIMIT 后放行",
    "注释规范化",
    "锁与写表",
    "数据库最小权限",
    "语句超时",
    "终态零重试",
    "长度",
    "解析失败关闭",
    "二次解析",
    "决策审计",
)


def error_code(error: BaseException) -> str:
    if isinstance(error, BaseExceptionGroup):
        return error_code(error.exceptions[0])
    if isinstance(error, GateFailure):
        return (
            str(error)
            if str(error).isascii()
            and str(error).replace("_", "").isalnum()
            and len(str(error)) <= 80
            else "ASSERTION_FAILED"
        )
    return type(error).__name__


def write_report(output: Path, report: dict[str, Any]) -> None:
    output.mkdir(parents=True, exist_ok=True)
    lines = [
        "# 本地协议栈测量记录",
        "",
        f"UTC {report['timestamp_utc']} · {report['profile']} · {report['status']}",
        "",
        "| 组 | 状态 | 观测 |",
        "|---|---|---|",
    ]
    for key, item in sorted(report["groups"].items()):
        lines.append(f"| {key} | {item['status']} | {item.get('reason', '见分项测量')} |")
    lines.extend(["", "| 组 / 测量 | P50 ms | P95 ms | P99 ms |", "|---|---:|---:|---:|"])

    def walk(key: str, obj: dict[str, Any]) -> None:
        if "p50_ms" in obj:
            lines.append(f"| {key} | {obj['p50_ms']} | {obj['p95_ms']} | {obj['p99_ms']} |")
        for name, value in obj.items():
            if isinstance(value, dict):
                walk(f"{key} / {name}", value)

    for key, item in sorted(report["groups"].items()):
        walk(key, item.get("metrics", {}))
    lines.extend(["", "| 组 | 计数与验证指标 | 观测值 |", "|---|---|---:|"])

    def scalar(key: str, label: str, obj: dict[str, Any]) -> None:
        for name, v in obj.items():
            if name in ("p50_ms", "p95_ms", "p99_ms"):
                continue
            field = f"{label} / {name}" if label else name
            if isinstance(v, dict):
                scalar(key, field, v)
            else:
                lines.append(f"| {key} | {field} | {v if v is not None else '无样本'} |")

    for key, item in sorted(report["groups"].items()):
        scalar(key, "", item.get("metrics", {}))
    rules = report.get("offline_rules", {})
    lines.extend(
        [
            "",
            f"离线分类与终态用例 {rules.get('terminal_classes', '待测')}/20；对应矩阵由 {rules.get('passed_tests', '待测')} 项编译、编排和驱动契约回归共同覆盖。",
        ]
    )
    lines.extend(
        [
            "",
            "B7 回环实际覆盖未登记表、受限通配投影、原始来源、禁列、无表查询和非法行数六类只读请求，其中一个追踪号受控保持知识分支在飞，以实测取消清算。离线编译器另验 20 类输入。终态延时包含传输和取消。",
            "",
            "| 冻结规则 | 验收点 | 执行层 |",
            "|---|---|---|",
        ]
    )
    for i, label in enumerate(LAYERS, 1):
        layer = (
            "独立 PostgreSQL 集成门禁"
            if i in (14, 15)
            else "编排与审计门禁"
            if i in (16, 20)
            else "离线编译器门禁"
        )
        status = rules.get("status", "待测")
        if i in (14, 15):
            status = f"驱动契约 {status}；真实数据库须单独运行"
        lines.append(f"| SEC-{i:02} | {label} | {layer} · {status} |")
    lines.extend(
        [
            "",
            "SEC-14 与 SEC-15 的原生 PostgreSQL 执行结果单独保存在[阶段验收报告](../stages/stage-05d-report.md)。",
        ]
    )
    for name, body in (
        ("latest.json", json.dumps(report, ensure_ascii=False, indent=2)),
        ("latest.md", "\n".join(lines)),
    ):
        tmp = NamedTemporaryFile(mode="w", dir=output, encoding="utf-8", delete=False)
        try:
            with tmp:
                tmp.write(body + "\n")
            Path(tmp.name).replace(output / name)
        finally:
            Path(tmp.name).unlink(missing_ok=True)


async def measure(report: dict[str, Any], quick: bool) -> None:
    stack, pw = local_stack()
    with stack:

        def endpoint(port: int, audience: InternalMcpAudienceLiteral) -> McpEndpointConfig:
            return McpEndpointConfig(
                endpoint_url=f"http://127.0.0.1:{port}/mcp",
                allowed_hosts=("127.0.0.1",),
                target_audience=audience,
                timeout_seconds=30.0,
            )

        data_endpoint = endpoint(stack.config.data_port, McpTargetAudience.DATA_MCP)
        rag_endpoint = endpoint(stack.config.rag_port, McpTargetAudience.RAG_MCP)
        async with (
            httpx.AsyncClient(base_url=stack.url, timeout=120, trust_env=False) as http,
            DataMcpClient(
                data_endpoint,
                stack.minter,
                transport=MeasuredMcpTransport(stack.minter, data_endpoint),
                show_local_query_plan=True,
            ) as data,
            AtlasRagMcpClient(
                rag_endpoint,
                stack.minter,
                transport=MeasuredMcpTransport(stack.minter, rag_endpoint),
            ) as rag,
        ):
            suite = Suite(stack, http, data, rag, quick, pw)
            for name in ACCOUNTS:
                await suite.login(name)
            for label, operation in (
                ("B3", suite.single_flight),
                ("B1", suite.baseline),
                ("B2", suite.mixed),
                ("B4", suite.revocation),
                ("B5", suite.swap),
                ("B6", suite.knowledge),
                ("B7", suite.terminal),
            ):
                try:
                    async with asyncio.timeout(600):
                        metrics = await operation()
                    report["groups"][label] = dict(status="PASS", metrics=metrics)
                except Exception as exc:
                    report["groups"][label] = dict(status="FAIL", reason=error_code(exc))
                if label == "B4" and report["groups"][label]["status"] == "FAIL":
                    await suite.login("alice.east")
                print(label, report["groups"][label]["status"], flush=True)
    require(
        all(p.poll() is not None for p in stack.processes)
        and all(not t.is_alive() for t in stack.threads)
        and not stack.root.parent.exists(),
        "STACK_CLEANUP",
    )
    report["cleanup"] = "PASS"


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--profile", choices=("quick", "full"), default="full")
    p.add_argument("--output-dir", type=Path)
    a = p.parse_args()
    report: dict[str, Any] = dict(
        profile=a.profile,
        timestamp_utc=datetime.now(UTC).isoformat(),
        environment=dict(
            python=platform.python_version(),
            system=platform.system(),
            logical_cpus=os.cpu_count(),
            httpx=version("httpx"),
            sqlglot=version("sqlglot"),
        ),
        groups={},
        status="FAIL",
    )
    try:
        require(__debug__, "PYTHON_OPTIMIZATION_UNSUPPORTED")
        report["offline_rules"] = verify_rules(ROOT)
        asyncio.run(measure(report, a.profile == "quick"))
        if len(report["groups"]) == 7 and all(
            v["status"] == "PASS" for v in report["groups"].values()
        ):
            report["status"] = "PASS"
    except Exception as exc:
        report["reason"] = error_code(exc)
    out = a.output_dir or ROOT / "docs" / "benchmarks"
    if a.profile == "quick" and a.output_dir is None:
        out = out / "quick"
    write_report(out, report)
    return int(report["status"] != "PASS")


if __name__ == "__main__":
    raise SystemExit(main())
