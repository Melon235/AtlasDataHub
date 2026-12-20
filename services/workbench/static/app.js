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
let graphControls = new AbortController();
const prompts = ["华东销售额 east_region_revenue revenue_policy", "财务净经营利润率 net_operating_margin", "校验受限表访问权限", "部门人数 department_headcount"];
const policies = ["华东销售额制度更新。销售净额应扣除退款。\nFormula: SUM(amount - refund_amount)", "华东销售额制度修订。净销售额扣除退款和渠道返利。\nFormula: SUM(amount - refund_amount - channel_rebate)"];
let revision = 1, session, portal, catalog = [], catalogPage = 0;
const modules = { workspace: { ask: "智能问数与口径核验", lineage: "权限感知血缘图", audit: "个人审计记录" }, console: { catalog: "资产与指标目录", publish: "脱敏发布与编排门禁", knowledge: "制度文档入湖与同步", audit: "全局安全审计中心", accounts: "账号与令牌吊销管理" } };
const icons = { ask: "query", lineage: "map", audit: "shield", catalog: "ledger", publish: "stack", knowledge: "ledger", accounts: "shield" };
class ApiError extends Error {
    constructor(status, code) { super("HTTP " + status + " · " + code); this.code = code; }
}
async function api(path, payload, authenticated = true) {
    const signal = scope.signal, headers = {};
    if (authenticated) {
        if (!token)
            throw Error("请先登录。");
        headers.Authorization = "Bearer " + token;
    }
    if (payload !== undefined)
        headers["Content-Type"] = "application/json";
    const r = await fetch(path, { method: payload === undefined ? "GET" : "POST", headers, body: JSON.stringify(payload), signal, cache: "no-store", redirect: "error" });
    const data = r.status === 204 ? null : await r.json();
    signal.throwIfAborted();
    if (r.status === 401 && authenticated) {
        loginScreen("会话已失效，请重新登录。");
        throw new DOMException("Session ended", "AbortError");
    }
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
    $("question").value = i === 0 && principal.roles.includes("sales-west") ? "华西销售额 east_region_revenue revenue_policy" : prompts[i];
    $("sql").value = i === 2 ? "SELECT * FROM raw_restricted.hr_payroll" : "";
    $("includeAsset").value = "";
}
async function display(name) {
    if (!Object.hasOwn(modules[portal], name))
        return;
    tab = name;
    $("crumb").textContent = modules[portal][name];
    $("error").hidden = true;
    all(".page").forEach(p => p.hidden = p.id !== name);
    all("[data-tab]").forEach(b => { b.classList.toggle("current", b.dataset.tab === name); b.setAttribute("aria-current", b.dataset.tab === name ? "page" : "false"); });
    if (!token)
        return;
    if (name === "catalog")
        await loadCatalog();
    if (name === "accounts")
        await loadAccounts();
    if (name === "lineage")
        await loadAssets();
    if (name === "audit")
        await loadAudit();
}
// Only quote the matching cell of a complete, single-row workbench policy table.
// All interpretation and conflict decisions stay in the control plane.
function policyFormula(alert) {
    const lines = alert.doc_excerpt.trim().split(/\r?\n/).map(line => line.trim());
    if (lines.length !== 3 || lines.some(line => !line.startsWith("|") || !line.endsWith("|")))
        return null;
    const [title, separator, row] = lines.map(line => line.slice(1, -1).split("|").map(cell => cell.trim()));
    const fields = ["指标编码", "指标名称", "现行公式", "计量单位", "执行条件", "控制要点", "抽检下限", "控制说明"];
    if ([title, separator, row].some(cells => cells.length !== fields.length) ||
        fields.some((name, i) => title[i] !== name || !/^:?-{3,}:?$/.test(separator[i])) ||
        !alert.metric_code || row[0] !== alert.metric_code)
        return null;
    return row[2] || null;
}
function renderAnswer(r) {
    const root = $("result");
    root.replaceChildren();
    const overview = card(root, "问数结果");
    const tags = el("div", null, "pills");
    [r.status, "attempts " + r.attempts, "retry_budget " + r.retry_budget, "sibling_cancelled " + r.sibling_cancelled, "web_invoked " + r.web_invoked].forEach(t => tags.append(pill(t)));
    const model = r.synthesizer_mode === "api" ? "LLM API · " + r.synthesizer_model :
        r.synthesizer_mode === "intranet" ? "内网模型" : "本地规则引擎";
    const provenance = el("div", null, "pills");
    provenance.append(pill(model));
    if (r.llm_planner_used) provenance.append(pill("LLM 辅助规划"));
    overview.append(provenance);
    const s = r.sql_panel;
    if (s?.row_count === 1 && s.columns.length === 1)
        overview.append(el("div", String(s.rows[0][0]) + " " + (r.metric_definition?.unit || ""), "value"));
    if (r.boundary_notice)
        overview.append(el("p", r.boundary_notice, "boundary-notice"));
    const trace = el("details");
    trace.append(el("summary", "执行追踪 · " + r.trace_id), el("pre", r.mcp_session_id + "\n" + r.graph_trace.join(" → ")));
    trace.append(tags);
    overview.append(trace);
    for (const a of r.conflict_alerts) {
        const box = card(root, a.conflict_severity + " · 指标口径冲突", "alert");
        const summary = a.conflict_summary === "Document and registered SQL reference different columns."
            ? "制度公式与登记公式使用的字段不同，请复核后再采用本次查询金额。" : a.conflict_summary;
        box.append(el("p", summary));
        const pair = el("div", null, "twocol");
        box.append(pair);
        const formula = policyFormula(a);
        const evidence = (formula ? "制度公式 · " : "制度依据 · ") + a.citation_id;
        for (const [label, body, rev] of [["登记公式", a.db_sql_expression, a.expected_revision_id], [evidence, formula || a.doc_excerpt, a.observed_revision_id]]) {
            const col = el("div");
            col.append(el("h3", label), el("pre", body), el("small", rev));
            pair.append(col);
        }
        if (formula) {
            const original = el("details");
            original.append(el("summary", "查看制度原文摘录 · " + a.citation_id), el("pre", a.doc_excerpt));
            box.append(original);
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
        const plan = el("details");
        plan.append(el("summary", "SQL 改写与执行计划"));
        box.append(plan);
        if (s.submitted_sql)
            plan.append(el("h3", "提交 SQL"), el("pre", s.submitted_sql));
        if (s.rewritten_sql)
            plan.append(el("h3", "纠偏 SQL"), el("pre", s.rewritten_sql));
        if (s.compiled_sql)
            plan.append(el("h3", "治理后 SQL · 行过滤与行数上限"), el("pre", s.compiled_sql));
        if (s.target_table)
            box.append(el("p", s.target_table + " · " + s.row_count + " 行" + (s.truncated ? " · 已截断" : "")));
        if (s.columns.length)
            table(box, s.columns, s.rows);
    }
    if (r.rag_evidence.length) {
        const box = card(root, "本地制度依据");
        for (const e of r.rag_evidence) {
            const scores = [["Rerank","rerank_score"],["Dense","dense_score"],["BM25","bm25_score"],["RRF","fusion_score"]]
                .filter(([,key]) => Number.isFinite(e.ranking_metadata?.[key]))
                .map(([name,key]) => name + " " + e.ranking_metadata[key].toFixed(3));
            box.append(el("h3", e.citation_id + " · " + e.file_name), el("p", e.content));
            if (scores.length) box.append(el("p", scores.join(" · "), "ranking-scores"));
            box.append(el("small", [e.relative_source_path, e.revision_id, e.content_hash,
                e.source_anchor && JSON.stringify(e.source_anchor)].filter(Boolean).join(" · "), "mono"));
        }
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
    const preferred = old || (session.allowed_portals.includes("console") ? "finance_revenue_ledger_masked" : "sales_orders_masked");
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
    const drawing = svg("svg", { width: "100%", height: 440, role: "group", "aria-label": "权限感知有向血缘图" });
    const defs = svg("defs"), marker = svg("marker", { id: "arrow", markerWidth: 8, markerHeight: 8, refX: 7, refY: 4, orient: "auto" });
    marker.append(svg("path", { d: "M0 0 L8 4 L0 8 Z", class: "arrow" }));
    defs.append(marker);
    drawing.append(defs);
    const world = svg("g");
    drawing.append(world);
    for (const e of g.edges) {
        const a = nodes.get(e.source_node_id), b = nodes.get(e.target_node_id), x = a.x + 174, y = a.y + 23, mid = (x + b.x) / 2;
        world.append(svg("path", { d: `M${x} ${y} C${mid} ${y},${mid} ${b.y + 23},${b.x - 2} ${b.y + 23}`, class: "edge", "marker-end": "url(#arrow)" }));
    }
    function inspect(n) {
        const box = $("nodeInfo");
        box.hidden = false;
        for (const item of nodes.values())
            item.group?.classList.toggle("selected", item.node.node_id === n.node_id);
        const close = el("button", "关闭详情");
        close.addEventListener("click", () => { box.hidden = true; nodes.get(n.node_id).group.focus(); });
        box.replaceChildren(close, el("h2", n.is_redacted ? "🔒 Redacted" : n.display_name), el("p", n.is_redacted ? "受当前身份权限保护" : n.domain_id + " · " + n.classification + " · " + n.node_type));
        if (!n.is_redacted)
            box.append(el("pre", JSON.stringify({ node_id: n.node_id, qualified_name: n.qualified_name, metadata: n.metadata }, null, 2)));
        const reachable = new Set(), pending = [...nodes.get(n.node_id).out];
        while (pending.length) {
            const id = pending.pop();
            if (!reachable.has(id)) {
                reachable.add(id);
                pending.push(...nodes.get(id).out);
            }
        }
        const hidden = [...reachable].filter(id => nodes.get(id).node.is_redacted).length;
        box.append(el("h3", "所选节点 · 图内下游"), el("p", (reachable.size - hidden) + " 个可见节点 · " + hidden + " 个脱敏节点"));
        if (n.node_id === g.root_asset_id)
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
        group.addEventListener("keydown", e => {
            if (e.key === "Enter" || e.key === " ") {
                e.preventDefault();
                inspect(d);
            }
        });
        world.append(group);
        n.group = group;
        n.label = label;
    }
    $("graph").replaceChildren(el("p", g.nodes.length + " 个节点 · " + g.edges.length + " 条依赖 · " + g.redacted_node_count + " 个脱敏节点"), drawing);
    let scale = 1, x = 0, y = 0, drag;
    const clamp = value => Math.max(.4, Math.min(2.2, value));
    function paint() {
        world.setAttribute("transform", `translate(${x} ${y}) scale(${scale})`);
        $("zoomLevel").textContent = Math.round(scale * 100) + "%";
    }
    function fit() {
        const rect = drawing.getBoundingClientRect();
        scale = clamp(Math.min((rect.width - 24) / w, (rect.height - 24) / h, 1.2));
        x = (rect.width - w * scale) / 2;
        y = (rect.height - h * scale) / 2;
        paint();
    }
    function zoom(factor, px, py) {
        const rect = drawing.getBoundingClientRect(), next = clamp(scale * factor);
        px ??= rect.width / 2;
        py ??= rect.height / 2;
        x = px - (px - x) * next / scale;
        y = py - (py - y) * next / scale;
        scale = next;
        paint();
    }
    drawing.addEventListener("wheel", event => {
        event.preventDefault();
        const rect = drawing.getBoundingClientRect();
        zoom(Math.exp(-event.deltaY * .0015), event.clientX - rect.left, event.clientY - rect.top);
    }, { passive: false });
    drawing.addEventListener("pointerdown", e => {
        if (e.button !== 0 || e.target.closest(".vertex"))
            return;
        drawing.setPointerCapture(e.pointerId);
        drag = [e.pointerId, e.clientX - x, e.clientY - y];
    });
    drawing.addEventListener("pointermove", e => {
        if (drag && e.pointerId === drag[0]) {
            x = e.clientX - drag[1];
            y = e.clientY - drag[2];
            paint();
        }
    });
    drawing.addEventListener("lostpointercapture", () => { drag = null; });
    graphControls.abort();
    graphControls = new AbortController();
    const options = {signal: graphControls.signal};
    $("zoomIn").addEventListener("click", () => zoom(1.2), options);
    $("zoomOut").addEventListener("click", () => zoom(1 / 1.2), options);
    $("fitGraph").addEventListener("click", fit, options);
    $("findNode").value = "";
    $("findNode").addEventListener("input", () => {
        const needle = $("findNode").value.trim().toLowerCase();
        let first;
        for (const n of nodes.values()) {
            const match = Boolean(needle) && (n.label + " " + n.node.node_id).toLowerCase().includes(needle);
            n.group.classList.toggle("match", match);
            if (match && !first)
                first = n;
        }
        if (first) {
            x = drawing.clientWidth / 2 - (first.x + 87) * scale;
            y = drawing.clientHeight / 2 - (first.y + 23) * scale;
            paint();
            inspect(first.node);
        }
    }, options);
    fit();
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
function editDocument() {
    const domain = $("policyDomain").value;
    const docs = cfg.publications.filter(d => d.domain === domain);
    $("docTarget").replaceChildren(...docs.map(d => new Option(d.title + " · " + d.filename, d.filename)));
    selectDocument();
}
function selectDocument() {
    const domain = $("policyDomain").value;
    const file = $("docTarget").value;
    const binary = !/\.(md|txt)$/i.test(file);
    $("docPath").textContent = domain + "/" + file;
    $("docFile").value = "";
    $("docFile").accept = "." + file.split(".").pop();
    $("docFile").required = binary;
    $("document").disabled = binary;
    $("document").required = !binary;
    $("revision").hidden = file !== "revenue_policy.md";
    $("document").value = file === "revenue_policy.md" ? policies[revision] : "";
    empty("receipt");
    $("recheck").hidden = true;
}
async function ingest() {
    $("error").hidden = true;
    const domain = $("policyDomain").value;
    const doc = cfg.publications.find(d => d.domain === domain && d.filename === $("docTarget").value);
    const file = $("docFile").files[0], view = scope.signal;
    const content = {};
    if (file) {
        if (!file.size || file.size > 8 * 1024 * 1024 || file.name.split(".").pop().toLowerCase() !== doc.filename.split(".").pop())
            throw Error("文件格式须匹配目标制度，大小须在 1 字节至 8 MiB 之间。");
        const bytes = new Uint8Array(await file.arrayBuffer());
        view.throwIfAborted();
        const chunks = [];
        for (let i=0; i<bytes.length; i+=8192)
            chunks.push(String.fromCharCode(...bytes.subarray(i,i+8192)));
        content.content_base64 = btoa(chunks.join(""));
    } else {
        content.content_text = $("document").value;
        if (new Blob([content.content_text]).size > 8 * 1024 * 1024)
            throw Error("制度正文须在 8 MiB 以内。");
    }
    const primary = doc.filename === cfg.policy_documents[domain].filename;
    const r = (await api("/api/v1/knowledge/ingest", {
        domain_id: domain, asset_id: primary ? domain + "_policy_asset" : doc.document_id + "_asset",
        binding_id: primary ? domain + "_policy_file" : doc.document_id + "_file",
        document_version: "v2", document_id: doc.document_id, relative_file_name: doc.filename,
        classification: doc.classification, ...content
    })).entity;
    $("receipt").replaceChildren(el("h3", "知识目录同步完成"), el("pre", JSON.stringify({ sync_id: r.sync_receipt.sync_id, observed_revision_id: r.sync_receipt.observed_revision_id, observed_content_hash: r.sync_receipt.observed_content_hash, new_domain_epoch: r.new_domain_epoch }, null, 2)));
    $("recheck").hidden = false;
    await loadEpochs();
}
function showAudit() {
    const f = $("filter").value, records = auditRows.filter(r => (f === "全部" || [r.status_code, r.sql_decision_outcome, r.conflict_severity].includes(f)) && r.action.includes($("auditAction").value.trim()) && (!$("severity").value || r.conflict_severity === $("severity").value) && (portal === "console" || r.principal_id === principal.principal_id));
    empty("events");
    table($("events"), ["时间", "身份", "动作", "授权域", "状态", "重试类别", "冲突", "本地引用", "追踪 ID"], records.map(r => [new Date(r.created_at).toLocaleTimeString(), r.principal_id, r.action, r.effective_domains.join(", "), r.status_code, r.retry_class, r.conflict_severity, r.local_citation_ids.join(", "), r.trace_id]));
    if (!records.length)
        $("events").append(el("p", "当前范围内没有匹配的审计记录。"));
}
async function loadAudit() { auditRows = await api("/api/v1/audit?limit=50"); showAudit(); }
function cloneTemplate(id) { return $(id).content.cloneNode(true); }
function resetView() {
    graphControls.abort();
    ++generation;
    ++askSeq;
    ++graphSeq;
    scope.abort();
    scope = new AbortController();
    epochs = {};
    catalog = [];
    auditRows = [];
    tab = "";
}
async function logout() {
    const surrendered = token, button = $("logout");
    button.disabled = true;
    try {
        // Navigation cancels view reads. Surrendering a credential must survive navigation.
        const reply = await fetch("/api/auth/logout", {
            method: "POST", headers: {Authorization: "Bearer " + surrendered},
            cache: "no-store", redirect: "error", keepalive: true
        });
        if (reply.status !== 204 && reply.status !== 401)
            throw new ApiError(reply.status, "LOGOUT_UNCONFIRMED");
        await reply.arrayBuffer();
        if (token === surrendered)
            loginScreen();
    } finally {
        button.disabled = false;
    }
}
function loginScreen(message = "") {
    resetView();
    token = "";
    cfg = null;
    session = null;
    principal = null;
    portal = null;
    history.replaceState(null, "", "/login");
    $("app").replaceChildren(cloneTemplate("loginTemplate"));
    if (message) {
        $("error").textContent = message;
        $("error").hidden = false;
    }
    $("credentials").addEventListener("submit", e => {
        e.preventDefault();
        task(async () => {
            const button = $("signIn"), pass = $("password");
            button.disabled = true;
            try {
                const r = await api("/api/auth/login", { username: $("username").value.trim(), password: pass.value }, false);
                token = r.access_token;
                principal = r.principal;
                session = r;
                await enterPortal(r.default_portal, true);
            }
            catch (error) {
                if (error.code === "RATE_LIMITED")
                    throw Error("登录尝试过多，请在一分钟后重试。");
                if (error.code === "LOGIN_FAILED")
                    throw Error("账号或密码有误。");
                throw error;
            }
            finally {
                pass.value = "";
                button.disabled = false;
            }
        });
    });
}
async function enterPortal(requested, replace = false) {
    if (!session) { loginScreen(); return; }
    resetView();
    return task(() => mountPortal(requested, replace));
}
async function mountPortal(requested, replace) {
    portal = session.allowed_portals.includes(requested) ? requested : session.default_portal;
    history[replace || location.pathname === "/" + portal ? "replaceState" : "pushState"](null, "", "/" + portal);
    $("app").replaceChildren(cloneTemplate("shell"));
    $("pages").append(cloneTemplate(portal + "Pages"), cloneTemplate("auditPage"));
    $("portalName").textContent = portal === "console" ? "平台治理与运维控制台" : "业务分析工作台";
    $("audit").querySelector("h1").textContent = modules[portal].audit;
    $("accountRoles").textContent = principal.roles.join(" · ");
    $("accountName").textContent = session.display_name;
    $("accountScope").textContent = principal.principal_id + " · " + principal.authorized_domains.join(" / ") + " · " + principal.clearance;
    for (const [key, label] of Object.entries(modules[portal])) {
        const b = el("button", null, "nav");
        b.dataset.tab = key;
        const icon = svg("svg", { "aria-hidden": true });
        icon.append(svg("use", { href: "#i-" + icons[key] }));
        b.append(icon, el("span", label));
        b.addEventListener("click", () => task(() => display(key)));
        $("nav").append(b);
    }
    $("logout").addEventListener("click", () => task(logout));
    if (session.allowed_portals.length > 1) {
        const other = portal === "workspace" ? "console" : "workspace", b = $("switchPortal");
        b.href = "/" + other;
        b.hidden = false;
        b.textContent = other === "console" ? "进入治理控制台 ↗" : "进入业务工作台 ↗";
        b.addEventListener("click", event => { event.preventDefault(); task(() => enterPortal(other)); });
    }
    $("refresh").addEventListener("click", () => task(loadAudit));
    for (const id of ["filter", "auditAction", "severity"])
        $(id).addEventListener("input", showAudit);
    if (portal === "workspace") {
        const domains = principal.authorized_domains;
        if (principal.roles.includes("sales-west")) {
            $("ask").querySelector("[data-scene='0'] span").lastChild.textContent = "华西销售额口径与数据核验";
        }
        for (const b of all("[data-scene]")) {
            const i = Number(b.dataset.scene), domain = ["sales", "finance", null, "hr"][i];
            if (domain && !domains.includes(domain)) {
                b.remove();
                continue;
            }
            b.addEventListener("click", () => { selectScene(i); task(ask); });
        }
        $("scope").textContent = domains.join(" / ") + " · " + principal.clearance;
        $("askForm").addEventListener("submit", e => { e.preventDefault(); task(ask); });
        for (const id of ["asset", "direction", "depth"])
            $(id).addEventListener("change", () => task(loadGraph));
        selectScene(domains.includes("sales") ? 0 : domains.includes("finance") ? 1 : 3);
    }
    else {
        for (const [id, pass] of [["passBatch", true], ["failBatch", false]])
            $(id).addEventListener("click", () => task(() => publish(pass)));
        $("docTarget").addEventListener("change", selectDocument);
        $("docFile").addEventListener("change", () => { $("document").required = !$("docFile").files.length; });
        $("policyDomain").addEventListener("change", editDocument);
        $("revision").addEventListener("click", () => { $("document").value = policies[revision = 1 - revision]; });
        $("ingest").addEventListener("submit", e => { e.preventDefault(); task(ingest); });
        $("recheck").addEventListener("click", () => task(async () => { const doc = cfg.publications.find(d => d.domain === $("policyDomain").value && d.filename === $("docTarget").value); await enterPortal("workspace"); $("question").value = doc.title; $("sql").value = ""; await ask(); }));
        for (const id of ["keyword", "catalogDomain", "layer", "classification"])
            $(id).addEventListener("input", () => { catalogPage = 0; showCatalog(); });
        for (const [id, step] of [["prev", -1], ["next", 1]])
            $(id).addEventListener("click", () => { catalogPage += step; showCatalog(); });
        cfg = await api("/api/workbench/config");
        $("policyDomain").replaceChildren(...[...new Set(cfg.publications.map(doc => doc.domain))].map(domain => new Option(domain,domain)));
        editDocument();
        if (/^http:\/\/127\.0\.0\.1:\d+$/.test(cfg.dagster_ui_url)) {
            for (const a of all(".daglink")) {
                a.href = cfg.dagster_ui_url;
                a.hidden = false;
            }
        }
    }
    if (portal === "workspace") await loadEpochs();
    await display(portal === "workspace" ? "ask" : "catalog");
}
async function loadCatalog() {
    const [assets, metrics, bindings] = await Promise.all([
        api("/api/v1/assets"), api("/api/v1/metrics"), api("/api/v1/bindings"), loadEpochs()
    ]);
    const layers = new Map(bindings.filter(b => b.derived_warehouse_table).map(b => [b.asset_id,b.derived_warehouse_table.split(".")[0]]));
    catalog = [
        ...assets.map(a => [a.asset_name, a.asset_id, a.domain_id, layers.get(a.asset_id) || a.asset_type, a.classification]),
        ...metrics.map(m => [m.display_name, m.metric_code, m.domain_id, "METRIC", m.classification])
    ];
    const layer = $("layer"), prev = layer.value;
    layer.replaceChildren(new Option("全部", ""), ...[...new Set(["raw_restricted", "staging_derived", "derived", "KNOWLEDGE_DOC", "METRIC", ...catalog.map(r => r[3])])].sort().map(v => new Option(v, v)));
    layer.value = prev;
    showCatalog();
}
function showCatalog() {
    const k = $("keyword").value.trim().toLowerCase();
    const records = catalog.filter(r => r.join(" ").toLowerCase().includes(k) && ["catalogDomain", "layer", "classification"].every((id, i) => !$(id).value || $(id).value === r[i + 2]));
    const pages = Math.max(1, Math.ceil(records.length / 20));
    catalogPage = Math.max(0, Math.min(pages - 1, catalogPage));
    empty("catalogRows");
    table($("catalogRows"), ["名称", "标识符", "所属域", "分层", "密级"], records.slice(catalogPage * 20, (catalogPage + 1) * 20));
    $("pageNo").textContent = records.length + " 条 · " + (catalogPage + 1) + " / " + pages;
    $("prev").disabled = !catalogPage;
    $("next").disabled = catalogPage + 1 >= pages;
}
async function loadAccounts() {
    const users = await api("/api/v1/admin/accounts");
    empty("accountRows");
    table($("accountRows"), ["账号", "姓名 / 职责", "域与密级", "状态", "最近吊销", "操作"], users.map(u => [u.username, u.display_name, u.authorized_domains.join(" / ") + " · " + u.clearance, u.is_active ? "启用" : "停用", u.min_token_iat ? new Date(u.min_token_iat * 1000).toLocaleString() : "—", ""]));
    $("accountRows").querySelectorAll("tbody tr").forEach((row, i) => {
        const b = el("button", "吊销会话令牌", "danger");
        b.addEventListener("click", () => task(async () => {
            const id = users[i].principal_id;
            if (!window.confirm("吊销 " + id + " 已签发的全部会话？"))
                return;
            await api("/api/v1/admin/accounts/" + encodeURIComponent(id) + "/revoke", {});
            if (id === principal.principal_id) {
                loginScreen("当前会话已吊销。");
                return;
            }
            $("revokeResult").textContent = id + " 的旧令牌已失效。";
            await Promise.all([loadAccounts(), loadEpochs()]);
        }));
        row.lastChild.append(b);
    });
}
window.addEventListener("popstate", () => task(() => session ? enterPortal(location.pathname.slice(1), true) : loginScreen()));
setInterval(() => { if (token && tab === "audit" && $("periodic")?.checked && !document.hidden)
    task(loadAudit); }, 10000);
loginScreen();
