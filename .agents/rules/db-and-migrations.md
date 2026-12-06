# 数据库隔离拓扑与 Alembic 迁移规范 (`db-and-migrations.md`)

本文件规范 `AtlasDataHub` 在共享 PostgreSQL `17.8` 实例上的四库隔离架构、角色权限红线、Alembic 迁移纪律及仓储事务边界。

---

## 1. 四库物理隔离拓扑（PostgreSQL 17.8）

由 `deploy/init-db.sql` 在容器首次初始化时统一创建并固化权限边界：

| 数据库名 | 启用扩展 | 读写主体 | 关键职责与隔离约束 |
|---|---|---|---|
| `control_plane` | `pg_trgm` | `AtlasDataHub` 控制面（Alembic 唯一纳管库） | 存储业务域、数据资产、绑定关系、语义指标、RBAC 策略、质量快照与审计追踪 7 张核心表；启用 `pg_trgm` 支撑资产/指标模糊发现 |
| `warehouse` | `pgcrypto` | 入湖管线写；`data_mcp` 仅经由 **`warehouse_ro`** 只读连接 | 承载企业结构化分析数据；`raw_restricted` 存放含敏源表，`derived`/`public` 存放经 `pgcrypto` 脱敏下沉后的派生表 |
| `dagster` | 默认 | Dagster Webserver / Daemon | 独立承载编排器运行历史、调度状态与事件日志，严禁混入业务控制面表 |
| `atlasrag` | 默认（无 `pgvector`） | `../AtlasRAG` 唯一纳管库 | 由 `AtlasRAG` 自有 Alembic 维护文档、分块、ACL 与 `domain_epochs` 权威表；`AtlasDataHub` **严禁直连读写 `atlasrag` 库** |

### `warehouse_ro` 只读角色硬约束
1. 属性必须锁定为：`NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION LOGIN`。
2. 角色级参数强制绑定：
   - `statement_timeout = '5000ms'`（慢查询硬熔断）
   - `lock_timeout = '2000ms'`
   - `default_transaction_read_only = on`（数据库内核级防写入）
3. 权限范围：仅授予 `warehouse` 库的 `CONNECT` 及脱敏分析 Schema（`public`, `derived`）的 `USAGE` + `SELECT`；显式 `REVOKE CONNECT` 于 `control_plane`、`dagster`、`atlasrag`，且对 `warehouse.raw_restricted` 零权限。

---

## 2. 控制面 7 张核心表与 Alembic 迁移纪律

### 2.1 控制面核心表清单
`migrations/` 仅管理 `control_plane` 数据库的以下 7 张基础治理表（及其后续演进）：
1. `domains`：业务域主表（含单调递增 `domain_epoch >= 1`、默认密级、共享知识子目录相对路径）。
2. `data_assets`：结构化表/派生视图/知识资产目录（含字段级脱敏元数据 `schema_columns` JSONB 与 `pg_trgm` 检索索引）。
3. `asset_bindings`：资产物理绑定表（关联 `raw_source_ref`、`derived_warehouse_table`、`knowledge_document_id`、`knowledge_revision_id` 与 `masking_pushed_down` 标记）。
4. `semantic_metrics`：受控语义指标注册表（含标准 SQL 表达式、`governing_document_id`、`governing_doc_version`、`governing_doc_revision_id`、`governing_doc_content_hash` 及本地引用锚点 `citation_anchor_id ~ '^L[1-9][0-9]*$'`）。
5. `rbac_policies`：主体/角色在各业务域下的最高密级、允许资产列表、禁读列与行级过滤表达式。
6. `asset_quality_snapshots`：资产行数、空值率、新鲜度延迟与脱敏核验状态快照。
7. `audit_traces`：全链路不可篡改安全审计表（含 `trace_id`、`mcp_session_id`、`sql_decision_outcome`、`retry_class`、`rag_revision_ids`、`local_citation_ids`、`web_invoked = false` 硬约束及 `conflict_severity`）。

### 2.2 Alembic 编写红线
1. **零业务导入**：`migrations/env.py` 与 `migrations/versions/*.py` 严禁导入 `services.control_plane.main`、`fastapi` 或运行时服务模块，确保迁移脚本在任何重构阶段均可独立执行。
2. **支持离线 `--sql` 校验**：`migrations/env.py` 必须同时支持在线连接（通过环境变量 `CONTROL_PLANE_POSTGRES_DSN` 注入）与离线 SQL 生成模式（`context.is_offline_mode()`），以便在无 Docker 单测中静态核验完整 DDL。
3. **显式约束与时区规范**：所有时间列统一使用 `TIMESTAMPTZ NOT NULL`（UTC）；所有枚举状态列、`JSONB` 结构类型（`jsonb_typeof(...)`）、引用锚点正则与非负数值范围必须在 PostgreSQL 表定义中声明显式命名 `CONSTRAINT ck_... CHECK (...)`。
4. **线性演进与安全回滚**：已合入主干的迁移版本文件严禁篡改历史；新增迁移须提供按外键依赖逆序清理的 `downgrade()` 实现，满足企业变更回滚演练要求。

---

## 3. Repository 与事务管理规范

1. 所有控制面持久化操作封装于 Repository 层，接收外部传入的事务连接/Session，**严禁在 Repository 方法内部调用 `.commit()`**。
2. 涉及域权限调整、指标口径变更或跨域资产迁移的操作，必须在同一数据库事务内原子递增对应 `domains.domain_epoch` 并写入 `audit_traces`。
