"use strict";
const $ = id => document.getElementById(id);
const all = selector => [...document.querySelectorAll(selector)];
function el(tag, text, cls) {
    const node = document.createElement(tag);
    if (text != null)
        node.textContent = text;
    if (cls)
        node.className = cls;
    return node;
}
const empty = id => $(id).replaceChildren();
const pill = text => el("span", text, "badge");
function card(parent, title, cls = "") {
    const box = el("div", null, "card " + cls);
    box.append(el("h2", title));
    parent.append(box);
    return box;
}
function table(parent, headings, rows) {
    const scroll = el("div", null, "tablewrap"), t = el("table"), head = t.createTHead().insertRow();
    headings.forEach(name => head.append(el("th", name)));
    const body = t.createTBody();
    rows.forEach(values => { const row = body.insertRow(); values.forEach(v => row.append(el("td", typeof v === "object" ? JSON.stringify(v) : String(v)))); });
    scroll.append(t);
    parent.append(scroll);
}
let token = "", cfg, principal, tab = "ask", scope = new AbortController(), generation = 0, auditRows = [], epochs = {}, graphSeq = 0, askSeq = 0;
const prompts = ["华东销售额 east_region_revenue revenue_policy", "财务净经营利润率 net_operating_margin", "校验受限表访问权限"];
const policies = ["华东销售额制度更新。销售净额应扣除退款。\nFormula: SUM(amount - refund_amount)", "华东销售额制度修订。净销售额扣除退款和渠道返利。\nFormula: SUM(amount - refund_amount - channel_rebate)"];
let revision = 1;
class ApiError extends Error {
    constructor(status, code) { super("HTTP " + status + " · " + code); this.code = code; }
}
async function api(path, payload, authenticated = true) {
    const signal = scope.signal, headers = {};
    if (authenticated) {
        if (!token)
            throw Error("请先选择工作身份。");
        headers.Authorization = "Bearer " + token;
    }
    if (payload !== undefined)
        headers["Content-Type"] = "application/json";
    const r = await fetch(path, { method: payload === undefined ? "GET" : "POST", headers, body: JSON.stringify(payload), signal, cache: "no-store", redirect: "error" });
    const data = await r.json();
    signal.throwIfAborted();
    if (!r.ok)
        throw new ApiError(r.status, data.reason_code || "REQUEST_DENIED");
    return data;
}
function task(fn) {
    const who = generation;
    return Promise.resolve().then(fn).catch(e => {
        if (e.name === "AbortError" || who !== generation)
            return;
        $("error").hidden = false;
        $("error").textContent = e.message;
    });
}
async function loadEpochs() {
    const next = await api("/api/v1/domains/epochs");
    const nodes = Object.entries(next).map(([d, n]) => el("span", d + ": v" + n, "epoch" + (epochs[d] != null && epochs[d] !== n ? " changed" : "")));
    $("epochs").replaceChildren(el("small", "域纪元"), ...nodes);
    epochs = next;
}
function selectScene(i) {
    $("question").value = prompts[i];
    $("sql").value = i === 2 ? "SELECT * FROM raw_restricted.hr_payroll" : "";
    $("includeAsset").value = "";
}
async function changeProfile() {
    ++generation;
    ++askSeq;
    ++graphSeq;
    scope.abort();
    scope = new AbortController();
    token = "";
    principal = null;
    epochs = {};
    auditRows = [];
    for (const id of ["result", "graph", "nodeInfo", "release", "receipt", "events", "epochs", "asset", "scope", "error"])
        empty(id);
    $("error").hidden = true;
    $("recheck").hidden = true;
    $("run").disabled = false;
    $("document").value = policies[revision];
    const id = $("profile").value;
    selectScene(id === "bob" ? 1 : 0);
    const session = await api("/api/workbench/session", { profile_id: id }, false);
    token = session.access_token;
    principal = session.principal;
    $("scope").textContent = principal.authorized_domains.join(" / ") + " · " + principal.clearance;
    await loadEpochs();
    await display(tab);
    if (tab === "ask")
        await ask();
}
async function display(name) {
    tab = name;
    $("error").hidden = true;
    all(".page").forEach(p => p.hidden = p.id !== name);
    all("[data-tab]").forEach(b => { b.classList.toggle("current", b.dataset.tab === name); b.setAttribute("aria-current", b.dataset.tab === name ? "page" : "false"); });
    if (!token)
        return;
    if (name === "lineage")
        await loadAssets();
    if (name === "audit")
        await loadAudit();
}
function renderAnswer(r) {
    const root = $("result");
    root.replaceChildren();
    const overview = card(root, "问数结果");
    const tags = el("div", null, "pills");
    overview.append(tags);
    [r.status, "attempts " + r.attempts, "retry_budget " + r.retry_budget, "sibling_cancelled " + r.sibling_cancelled, "web_invoked " + r.web_invoked].forEach(t => tags.append(pill(t)));
    const s = r.sql_panel;
    if (s?.row_count === 1 && s.columns.length === 1)
        overview.append(el("div", String(s.rows[0][0]) + " " + (r.metric_definition?.unit || ""), "value"));
    if (r.boundary_notice)
        overview.append(el("p", r.boundary_notice));
    const trace = el("details");
    trace.append(el("summary", "执行追踪 · " + r.trace_id), el("pre", r.mcp_session_id + "\n" + r.graph_trace.join(" → ")));
    overview.append(trace);
    for (const a of r.conflict_alerts) {
        const box = card(root, a.conflict_severity + " · 指标口径冲突", "alert");
        box.append(el("p", a.conflict_summary));
        const pair = el("div", null, "twocol");
        box.append(pair);
        for (const [label, body, rev] of [["登记公式", a.db_sql_expression, a.expected_revision_id], ["制度依据 · " + a.citation_id, a.doc_excerpt, a.observed_revision_id]]) {
            const col = el("div");
            col.append(el("h3", label), el("pre", body), el("small", rev));
            pair.append(col);
        }
    }
    const answer = card(root, "结构化结论");
    const detail = el("details");
    answer.append(el("div", r.answer_markdown.split("\n")[0], "summary"));
    detail.append(el("summary", "完整回答"), el("div", r.answer_markdown, "summary"));
    answer.append(detail);
    if (s) {
        const box = card(root, "SQL 与执行结果");
        box.append(pill(s.decision_outcome || s.reason_code), pill(s.retry_class));
        if (s.applied_limit)
            box.append(pill("LIMIT " + s.applied_limit), pill(s.cache_hit ? "缓存命中" : "实时执行"));
        if (s.submitted_sql)
            box.append(el("h3", "提交 SQL"), el("pre", s.submitted_sql));
        if (s.rewritten_sql)
            box.append(el("h3", "纠偏 SQL"), el("pre", s.rewritten_sql));
        if (s.compiled_sql)
            box.append(el("h3", "治理后 SQL · 行过滤与行数上限"), el("pre", s.compiled_sql));
        if (s.target_table)
            box.append(el("p", s.target_table + " · " + s.row_count + " 行" + (s.truncated ? " · 已截断" : "")));
        if (s.columns.length)
            table(box, s.columns, s.rows);
    }
    if (r.rag_evidence.length) {
        const box = card(root, "本地制度依据");
        for (const e of r.rag_evidence)
            box.append(el("h3", e.citation_id + " · " + e.file_name), el("p", e.content), el("small", e.revision_id, "mono"));
    }
    if (r.lineage_summary)
        card(root, "权限血缘摘要").append(el("p", r.lineage_summary.nodes.length + " 个节点 · " + r.lineage_summary.redacted_node_count + " 个脱敏节点"));
}
async function ask() {
    const seq = ++askSeq;
    $("run").disabled = true;
    $("error").hidden = true;
    $("result").replaceChildren(el("p", "正在核验权限并查询本地数据与制度…", "busy"));
    try {
        const body = { question: $("question").value.trim() };
        if ($("sql").value.trim())
            body.sql_override = $("sql").value.trim();
        if ($("includeAsset").value.trim())
            body.include_lineage_asset_id = $("includeAsset").value.trim();
        const r = await api("/api/v1/assistant/query", body);
        if (seq === askSeq)
            renderAnswer(r);
    }
    catch (e) {
        if (seq === askSeq)
            empty("result");
        throw e;
    }
    finally {
        if (seq === askSeq)
            $("run").disabled = false;
    }
}
async function loadAssets() {
    const items = await api("/api/v1/assets"), old = $("asset").value;
    const opts = items.filter(a => a.asset_type === "DERIVED_TABLE").map(a => { const o = el("option", a.asset_name); o.value = a.asset_id; return o; });
    $("asset").replaceChildren(...opts);
    const preferred = old || (principal.principal_id === "admin" ? "finance_revenue_ledger_masked" : "sales_orders_masked");
    if (opts.some(o => o.value === preferred))
        $("asset").value = preferred;
    await loadGraph();
}
function svg(tag, attr = {}) {
    const n = document.createElementNS("http://www.w3.org/2000/svg", tag);
    Object.entries(attr).forEach(([k, v]) => n.setAttribute(k, String(v)));
    return n;
}
function renderGraph(g, impact) {
    const nodes = new Map(g.nodes.map(n => [n.node_id, { node: n, level: 0, degree: 0, out: [] }]));
    for (const e of g.edges) {
        nodes.get(e.source_node_id).out.push(e.target_node_id);
        nodes.get(e.target_node_id).degree++;
    }
    const queue = [...nodes.values()].filter(n => !n.degree);
    for (let i = 0; i < queue.length; i++)
        for (const id of queue[i].out) {
            const n = nodes.get(id);
            n.level = Math.max(n.level, queue[i].level + 1);
            if (!--n.degree)
                queue.push(n);
        }
    const counts = [], gap = 215;
    for (const n of nodes.values()) {
        const j = counts[n.level] || 0;
        n.x = 20 + gap * n.level;
        n.y = 28 + j * 77;
        counts[n.level] = j + 1;
    }
    const w = gap * counts.length + 18, h = Math.max(210, Math.max(...counts) * 77 + 42);
    const drawing = svg("svg", { width: w, height: h, viewBox: "0 0 " + w + " " + h, role: "group", "aria-label": "权限感知有向血缘图" });
    const defs = svg("defs"), marker = svg("marker", { id: "arrow", markerWidth: 8, markerHeight: 8, refX: 7, refY: 4, orient: "auto" });
    marker.append(svg("path", { d: "M0 0 L8 4 L0 8 Z", class: "arrow" }));
    defs.append(marker);
    drawing.append(defs);
    for (const e of g.edges) {
        const a = nodes.get(e.source_node_id), b = nodes.get(e.target_node_id), x = a.x + 174, y = a.y + 23, mid = (x + b.x) / 2;
        drawing.append(svg("path", { d: `M${x} ${y} C${mid} ${y},${mid} ${b.y + 23},${b.x - 2} ${b.y + 23}`, class: "edge", "marker-end": "url(#arrow)" }));
    }
    function inspect(n) {
        const box = $("nodeInfo");
        box.replaceChildren(el("h2", n.is_redacted ? "🔒 Redacted" : n.display_name), el("p", n.is_redacted ? "受当前身份权限保护" : n.domain_id + " · " + n.classification + " · " + n.node_type));
        if (!n.is_redacted)
            box.append(el("pre", JSON.stringify({ node_id: n.node_id, qualified_name: n.qualified_name, metadata: n.metadata }, null, 2)));
        box.append(el("h3", "根资产下游影响"), el("p", impact.impacted_asset_ids.length + " 个可见资产 · " + impact.impacted_metric_ids.length + " 个可见指标 · " + impact.redacted_downstream_count + " 个脱敏节点"));
    }
    for (const n of nodes.values()) {
        const d = n.node, k = d.is_redacted ? "Redacted" : d.node_type === "RAW_SOURCE" ? "RAW" : (d.qualified_name || d.node_id).includes("staging") ? "STAGING" : d.node_type === "SEMANTIC_METRIC" ? "METRIC" : d.node_type === "KNOWLEDGE_DOC" ? "DOC" : "DERIVED";
        const label = d.is_redacted ? "🔒 Redacted" : d.qualified_name || d.display_name;
        const group = svg("g", { transform: `translate(${n.x} ${n.y})`, class: "vertex " + (d.is_redacted ? "hidden-node" : k.toLowerCase()), tabindex: 0, role: "button", "aria-label": label });
        const title = svg("title");
        title.textContent = label;
        const kind = svg("text", { x: 9, y: 14, class: "kind" });
        kind.textContent = k;
        const text = svg("text", { x: 9, y: 34 });
        text.textContent = label.length > 21 ? label.slice(0, 20) + "…" : label;
        group.append(title, svg("rect", { width: 174, height: 46, rx: 6 }), kind, text);
        group.addEventListener("click", () => inspect(d));
        group.addEventListener("keydown", e => { if (e.key === "Enter" || e.key === " ") {
            e.preventDefault();
            inspect(d);
        } });
        drawing.append(group);
    }
    $("graph").replaceChildren(el("p", g.nodes.length + " 个节点 · " + g.edges.length + " 条依赖 · " + g.redacted_node_count + " 个脱敏节点"), drawing);
    inspect(nodes.get(g.root_asset_id).node);
}
async function loadGraph() {
    const id = $("asset").value, seq = ++graphSeq;
    empty("graph");
    empty("nodeInfo");
    if (!id)
        return;
    const base = "/api/v1/lineage/" + encodeURIComponent(id), depth = "max_depth=" + $("depth").value;
    const [g, i] = await Promise.all([api(base + "?" + depth + "&direction=" + $("direction").value), api(base + "/impact?" + depth)]);
    if (seq === graphSeq)
        renderGraph(g, i);
}
async function publish(verified) {
    const id = $("domain").value, who = generation;
    empty("release");
    $("error").hidden = true;
    const staged = await api("/api/workbench/pipelines/stage", { domain_id: id, verified });
    $("release").append(el("h3", "暂存批次体检"), el("pre", JSON.stringify(staged.report, null, 2)));
    try {
        const reply = await api("/api/v1/swaps/shadow", staged.swap_request), r = reply.entity;
        $("release").append(el("h3", "发布成功 · v" + r.previous_domain_epoch + " → v" + r.new_domain_epoch), el("pre", JSON.stringify({ swap_token: r.swap_token, target_derived_table: r.target_derived_table, retired_table: r.retired_table }, null, 2)));
    }
    catch (e) {
        if (e.name !== "AbortError")
            $("release").append(el("p", e.message, "bad"));
        throw e;
    }
    finally {
        if (who === generation && token)
            await loadEpochs();
    }
}
async function ingest() {
    $("error").hidden = true;
    const r = (await api("/api/v1/knowledge/ingest", { domain_id: "sales", asset_id: "sales_policy_asset", binding_id: "sales_policy_file", document_version: "v2", document_id: cfg.sales_document_id, relative_file_name: "revenue_policy.md", content_text: $("document").value })).entity;
    $("receipt").replaceChildren(el("h3", "知识目录同步完成"), el("pre", JSON.stringify({ sync_id: r.sync_receipt.sync_id, observed_revision_id: r.sync_receipt.observed_revision_id, observed_content_hash: r.sync_receipt.observed_content_hash, new_domain_epoch: r.new_domain_epoch }, null, 2)));
    $("recheck").hidden = false;
    await loadEpochs();
}
function showAudit() {
    const f = $("filter").value, records = auditRows.filter(r => f === "全部" || [r.status_code, r.sql_decision_outcome, r.conflict_severity].includes(f));
    empty("events");
    table($("events"), ["时间", "身份", "动作", "授权域", "状态", "重试类别", "冲突", "本地引用", "追踪 ID"], records.map(r => [new Date(r.created_at).toLocaleTimeString(), r.principal_id, r.action, r.effective_domains.join(", "), r.status_code, r.retry_class, r.conflict_severity, r.local_citation_ids.join(", "), r.trace_id]));
    if (!records.length)
        $("events").append(el("p", "当前范围内没有匹配的审计记录。"));
}
async function loadAudit() { auditRows = await api("/api/v1/audit?limit=50"); showAudit(); }
all("[data-tab]").forEach(b => b.addEventListener("click", () => task(() => display(b.dataset.tab))));
all("[data-scene]").forEach(b => b.addEventListener("click", () => { selectScene(Number(b.dataset.scene)); task(ask); }));
$("profile").addEventListener("change", () => task(changeProfile));
$("askForm").addEventListener("submit", e => { e.preventDefault(); task(ask); });
for (const id of ["asset", "depth", "direction"])
    $(id).addEventListener("change", () => task(loadGraph));
for (const [id, verified] of [["passBatch", true], ["failBatch", false]])
    $(id).addEventListener("click", () => task(() => publish(verified)));
$("revision").addEventListener("click", () => { $("document").value = policies[revision = 1 - revision]; });
$("ingest").addEventListener("submit", e => { e.preventDefault(); task(ingest); });
$("recheck").addEventListener("click", () => task(async () => { selectScene(0); await display("ask"); await ask(); }));
$("refresh").addEventListener("click", () => task(loadAudit));
$("filter").addEventListener("change", showAudit);
setInterval(() => { if (tab === "audit" && token && $("periodic").checked && !document.hidden)
    task(loadAudit); }, 10000);
task(async () => {
    cfg = await api("/api/workbench/config", undefined, false);
    $("port").textContent = ":" + cfg.control_port;
    if (cfg.dagster_ui_url)
        for (const a of all(".daglink")) {
            a.hidden = false;
            a.href = cfg.dagster_ui_url;
            a.textContent = "Dagster 编排台 (:" + new URL(a.href).port + ") ↗";
        }
    await changeProfile();
});
