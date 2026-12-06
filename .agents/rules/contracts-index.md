# 核心契约与跨仓协议索引 (`contracts-index.md`)

本文件是 `AtlasDataHub` 内部领域模型与跨仓 MCP 交互协议的权威索引。修改任何契约字段前必须同步核对本索引与单元测试，严禁静默破坏冻结字段。

---

## 1. 契约权威源路径

| 契约模块 | 文件路径 | 职责说明 |
|---|---|---|
| 控制面与跨域核心契约 | `services/control_plane/schemas/contracts.py` | 定义 `FrozenContractModel` 基类及全部 v1.1/v1.2 冻结领域 DTO、枚举与 `AtlasRAG` Stage 13 协议镜像模型 |
| 零信任令牌与会话契约 | `services/control_plane/auth/jwt_auth.py` | 定义 `JwtAuthConfig`、`DemoTokenRequest`、`TokenResponse`、`InternalMcpTokenBundle` 与 `VerifiedMcpCallContext` |
| 控制面数据库 Schema | `migrations/versions/20261203_0001_stage0b_control_plane_init.py` | 控制面 PostgreSQL 7 张核心表的物理存储契约 |

---

## 2. 核心领域模型清单（`contracts.py`）

所有契约模型统一继承 `FrozenContractModel`（`frozen=True, extra="forbid", allow_inf_nan=False, revalidate_instances="always"`，递归拦截非法 Unicode Surrogate）：

1. **身份与授权（Identity & RBAC）**
   - `ClearanceLevel`：`PUBLIC_INTERNAL` < `INTERNAL` < `CONFIDENTIAL` < `RESTRICTED`（与 `AtlasRAG` Stage 13 密级定义严格同构，支持 `cap_at()` 密级截顶）。
   - `Principal`：`principal_id`, `subject`, `roles`, `authorized_domains`（强校验 `^[a-z0-9][a-z0-9._-]{0,63}$`）, `clearance`, `principal_type`, `tenant_id`。
   - `DomainSpec`、`ColumnMaskingRule`、`DataAssetSpec`、`AssetBindingSpec`、`RbacPolicySpec`。
2. **语义指标与两段式库-文冲突检测（Semantic Metrics & Two-Phase Conflict Detection）**
   - `SemanticMetricSpec`：绑定数仓派生表 SQL 公式（`sql_expression`, `target_derived_table`）与治理知识文档快照（`governing_document_id`, `governing_doc_version`, `governing_doc_revision_id`, **`governing_doc_content_hash`**, `citation_anchor_id`）。
   - `MetricConflictAlert`：承载两段式口径冲突检测结果：
     - **第一阶段（`PHASE_1_REVISION_HASH_DRIFT`）**：快速比对 `search_domain_docs` 返回证据的 `(revision_id, content_hash)` 与控制面登记的 `(governing_doc_revision_id, governing_doc_content_hash)` 是否一致；完全一致时零额外开销放行。
     - **第二阶段（`PHASE_2_FORMULA_SEMANTIC_MISMATCH`）**：当修订或内容哈希漂移时，进一步核验文档最新指标定义与 `db_sql_expression` 是否发生语义冲突，并按严重度输出 **`conflict_severity`**（`NONE` / `LOW` / `MEDIUM` / `HIGH` / `CRITICAL`）及本地出处 `citation_id`（`^L[1-9][0-9]*$`）。
3. **SQL 安全编译决策（SQL Security Decision）**
   - `CompiledSqlDecision`：包含 `outcome`（`ALLOW` / `REPAIRABLE_REJECT` / `TERMINAL_BLOCK`）、**`retry_class`**（`NONE` / `SYNTAX_REPAIRABLE` / `SCHEMA_MISMATCH_REPAIRABLE` / `TERMINAL_BLOCK`）、`reason_code`、`violated_rule_id`、`compiled_sql`、`referenced_tables`、`applied_limit`、`enforced_timeout_ms=5000`、`policy_digest`。
4. **权限感知血缘图（Redaction-Aware Lineage）**
   - `LineageNode` / `LineageEdge` / `LineageSubgraph`：`LineageNode` 包含 **`is_redacted: bool`**；当上游节点超出当前 `Principal` 授权范围时置 `is_redacted=True`，并强制清空 `qualified_name` 与 `metadata`，既保留拓扑连通性又严防敏感表名泄露。
5. **质量快照与全链路审计（Quality & Audit）**
   - `AssetQualitySnapshot`：记录行数、空值率、延迟秒数与 `masking_verified`。
   - `AuditTraceRecord`：绑定 `trace_id` 与 `mcp_session_id = f"mcp_{trace_id}"`，强制锁定 `web_invoked: Literal[False] = False` 且 `local_citation_ids` 仅接受 `L#`。

---

## 3. 跨仓对接 `AtlasRAG` Stage 13 MCP 协议契约

在不导入任何 `atlasrag` 包的前提下，`contracts.py` 内置与 `../AtlasRAG/docs/handover/AtlasRAG_MCP开发技术交接文档.md` 第 5 节严格对齐的客户端请求/响应契约：

- **传输层与认证**：MCP Streamable HTTP，`Authorization: Bearer <internal_jwt>`（`iss="atlas-control-plane"`, `aud="atlas-rag-mcp"`, `token_use="internal_mcp"`, `TTL <= 300s`）。
- **工具名**：仅调用 `search_domain_docs`（严禁声明或调用任何 `search_external_evidence` / 外网搜索工具）。
- **请求模型 `SearchDomainDocsRequest`**：
  - `query: str`（`1..4096`）
  - `requested_domains: tuple[str, ...] | None`（显式空列表 `[]` 在客户端与服务端均直接拒绝，对齐 `S13-AC-04`）
  - `requested_max_classification: ClearanceLevel | None`
  - `max_evidence: int = 5`（`1..5`）
  - `document_version_constraints: DocumentVersionConstraints | None`
  - `filters: SearchDomainDocsFilters | None`
  - `bypass_cache: bool = False`
  - `trace_correlation: McpTraceCorrelation`（由 `McpTraceCorrelation.from_trace_id(trace_id)` 固定生成 `mcp_session_id = f"mcp_{trace_id}"`）
- **响应模型 `SearchDomainDocsResponse`**：
  - `status`: `"OK" | "EMPTY" | "DENIED" | "DEGRADED"`
  - `reason_code`: 对齐 Stage 13 九类确定性状态码
  - `web_invoked`: `Literal[False] = False`
  - `evidence_items`: `tuple[LocalEvidenceItem, ...]`（含 `citation_id` `^L[1-9][0-9]*$`、`document_id`、`document_version`、`revision_id`、`chunk_id`、`context_id`、`content_hash`；且当 `evidence_type == "TEXT_PARENT"` 时强制校验 `source_anchor is None`，对齐 `S13-AC-29`）。
