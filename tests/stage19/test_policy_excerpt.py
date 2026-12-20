"""Exercise the actual workbench's formula and local quote side by side."""

import subprocess
from pathlib import Path


def test_only_a_complete_matching_metric_has_a_compact_formula_preview() -> None:
    script = Path(__file__).resolve().parents[2] / "services/workbench/static/app.js"
    harness = r"""
const assert = require("node:assert/strict"), fs = require("node:fs"), vm = require("node:vm");
const make = tag => ({
    tag, children: [], content: {cloneNode: () => ({})}, addEventListener(){},
    append(...nodes) { this.children.push(...nodes); },
    replaceChildren(...nodes) { this.children = nodes; }
});
const root = make("main"), stub = make("div");
const context = {
    AbortController, window:{addEventListener(){}}, setInterval(){}, history:{replaceState(){}},
    document:{getElementById: id => id === "result" ? root : stub, createElement: make}
};
vm.runInNewContext(fs.readFileSync(process.argv[1], "utf8"), context);
const metric = "east_region_revenue";
const formula = "SUM(amount - refund_amount)";
const header = "| 指标编码 | 指标名称 | 现行公式 | 计量单位 | 执行条件 | 控制要点 | 抽检下限 | 控制说明 |";
const row = "| " + metric + " | 华东销售额 | " + formula + " | CNY | 核对 | 签收 | 5 | 归档 |";
const table = [header, "|---".repeat(8) + "|", row].join("\n");
function show(text) {
    const item = {
        metric_code: metric, doc_excerpt: text, db_sql_expression: "SUM(amount)",
        observed_revision_id: "rev_2", expected_revision_id: "rev_1", citation_id: "L2",
        conflict_severity: "CRITICAL", conflict_summary: "Check the definition."
    };
    context.renderAnswer({
        conflict_alerts: [item], graph_trace: [], rag_evidence: [], answer_markdown: "Result"
    });
    const alert = root.children.find(e => e.className.includes("alert"));
    const pair = alert.children.find(e => e.className === "twocol").children;
    assert.equal(pair[0].children[1].textContent, "SUM(amount)");
    assert.equal(pair[1].children[2].textContent, "rev_2");
    assert.ok(pair[1].children[0].textContent.includes("L2"));
    return [pair[1].children[1].textContent, alert.children.find(e => e.tag === "details")];
}
for (const text of [table, table.replaceAll("\n", "\r\n")]) {
    const [cell, disclosure] = show(text);
    assert.equal(cell, formula);
    assert.equal(disclosure.children[1].textContent, text);
}
for (const text of [
    "Plain text.", table.replace(metric, "other"), table.replace("现行公式", "历史公式"),
    table.slice(0, -1), table + "\n" + row, table.replace(formula, ""), table.replace("---", "x"),
    table.replace("归档", "执行 | 归档")
]) {
    const [excerpt, disclosure] = show(text);
    assert.equal(excerpt, text);
    assert.equal(disclosure, undefined);
}
"""
    subprocess.run(["node", "-e", harness, str(script)], check=True, timeout=5)
