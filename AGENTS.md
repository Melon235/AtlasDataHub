# AtlasDataHub Engineering Iron Laws (AGENTS.md)

本文件为 `AtlasDataHub`（AI-Native 轻量级多域数据与知识管理中台）的最高工程行为准则。任何自动化 Agent 与开发者在编写、修改或审查代码时，必须无条件服从以下核心铁律；如遇需求冲突，必须立即停止并上报，严禁静默绕过。

## 1. 双仓物理与代码隔离铁律（Dual-Repo & ADR-003 Boundary）

1. **严禁跨仓 Python 导入**：全仓任何生产、迁移、脚本与测试代码**绝对禁止** `import atlasrag` 或跨目录直接引用 `../AtlasRAG` 源码。此规则由 `scripts/check_import_boundaries.py` 静态强制拦截。
2. **仅经由 MCP Streamable HTTP 与共享底座协同**：`AtlasDataHub` 与 `AtlasRAG` 之间仅通过携带控制面签发短效内部 JWT（`aud="atlas-rag-mcp"`, `TTL <= 300s`）的 MCP Streamable HTTP 协议通信，并共享底层基础设施（PostgreSQL `17.8`、Redis `8.2.10`、Milvus `v2.6.20`）。
3. **遵循 `AtlasRAG ADR-003` 纯本地知识边界**：
   - 彻底移除外部互联网搜索依赖与 `WEB#` 证据流，`web_invoked` 恒定为 `False`；所有知识引用标识必须严格匹配本地规范引用格式 `^L[1-9][0-9]*$`。
   - 仅对接 `AtlasRAG` Stage 13 的 `search_domain_docs` 工具，调用时固定绑定 `mcp_session_id = f"mcp_{trace_id}"`，并复用返回的 `(revision_id, content_hash)` 与控制面 `SemanticMetricSpec.(governing_doc_revision_id, governing_doc_content_hash)` 执行两段式库-文口径冲突检测。
   - 新域文档入湖唯一合规路径：写入共享知识目录 + 触发 `atlasrag sync` 运维同步流程。

## 2. Repository 模式与纯领域逻辑解耦（Pure Domain & UoW Discipline）

1. **纯契约与编排解耦**：`services/control_plane/schemas/`、编译器（`PolicyCompiler`）、血缘计算与 LangGraph 节点严禁直接编写 SQL、`psycopg`、`redis` 或 `httpx` I/O 逻辑；LangGraph `State` 严禁存放数据库连接池、HTTP 客户端或不可序列化的运行时依赖。
2. **Repository 禁 Auto-Commit**：所有持久化仓储方法严禁自行调用 `.commit()`，事务生命周期必须交由调用方 Unit of Work（UoW）统一原子提交或回滚。
3. **禁止吞错归空（Fail-Closed）**：严禁捕获 `Exception` 后静默返回 `None`、`[]` 或默认匿名权限。任何身份缺失、签名失效、策略缺失、纪元（`domain_epoch`）缺失或底层超时均须显式抛出类型化错误并 Fail-Closed 拒绝。

## 3. 禁止绕过 `PolicyCompiler` 与终态阻断铁律（SQL Security Gate）

1. **全流量受控编译**：任何发往 `warehouse` 的分析 SQL 必须先经过 `PolicyCompiler` 完成 `sqlglot` AST 解析、域/表 RBAC 鉴权、敏感字段写入派生表脱敏路由核验与有界 `LIMIT` 注入，再使用严格只读账号 `warehouse_ro`（强制 `statement_timeout='5000ms'`、`default_transaction_read_only=on`）执行。
2. **`TERMINAL_BLOCK` 绝不重试**：凡 `CompiledSqlDecision.retry_class == RetryClass.TERMINAL_BLOCK`（多语句、DDL/DML、系统目录探测、越权表/列、危险函数等），必须立即记录安全审计日志并终止当前查询分支，**重试预算强制为 `0`**，严禁回传给 LLM 尝试改写绕过。详见 `.agents/rules/sql-security.md`。

## 4. 离线 `make verify` 红线与禁提交清单（Offline Verification Gate）

1. **100% 离线验证红线**：`make verify`（含 `ruff format --check`、`ruff check`、`mypy --strict`、导入边界检查与 `pytest` 单元测试）必须在**无 Docker、无公网连接、无外部模型 API Key** 的沙箱环境中零报错全绿通过。需要真实容器的测试必须显式标记 `@pytest.mark.integration` 并与默认门禁隔离。
2. **机密与产物零入库**：严禁向 Git 提交 `.env`、真实私钥/Token、容器数据卷、模型权重、运行日志或大模型原始思维链（Chain-of-Thought）。
3. 每个 Stage 完成并通过重大漏洞复审后，运行离线 `make verify`，核对 `git status --short`、暂存内容及 `python3 scripts/check_forbidden_tracked_files.py --staged` 的结果，再提交并推送到项目的 GitHub 远端。保留远端历史，推送后核对远端分支与阶段标签指向的提交。
