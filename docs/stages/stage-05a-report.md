# Stage 5A · 多域问数引擎验收

控制面新增 `POST /api/v1/assistant/query`。沙箱已验证真实 LangGraph、控制面与 data MCP 的 ASGI 调用、三域种子和真实同步 CLI；真实双 MCP 的四个 TCP 场景保留给宿主机验收。

## 交付与边界

| 模块 | 行为 |
| --- | --- |
| `services/assistant/{state,planner,graph,synthesizer}.py` | 从已验签 Principal 收敛域和密级，规划指标、SQL、文档检索与血缘。真实异步 StateGraph 以闭包接收工具和合成器，状态帧只保存 JSON 值。默认合成器在本地展示指标值、SQL 摘要、制度依据、公式及修订差异和脱敏血缘。 |
| `services/assistant/{service,llm_adapter}.py`、`services/mcp_clients/fanout.py` | 通过 Stage 4 协调器扇出，复用兄弟任务取消和冲突判定。每次尝试使用由父 trace 和次数派生的 SQL 子 trace，避免和父问数审计争用同一追加主键。返回前在审计事务中复核域纪元。运行时关闭 LangSmith 跟踪。内网合成器须显式注入并启用，端点固定到经过校验的回环或私网 IP，请求与响应均有字节上限。 |
| `services/control_plane/{main,api/v1}.py` | 校验身份、URL 与请求体作用域、trace 和载荷上限。按应用复用双 MCP 客户端，关闭应用时回收连接；缺少 MCP 端点配置返回 `503 ASSISTANT_UNCONFIGURED`。 |
| `services/control_plane/seed.py` 与仓储 | sales、finance、hr 在调用方的一个 UoW 中初始化。新域、初始指标与策略同时发布为 epoch 1，已存在的域触发冲突。提供 Alice、Bob、Admin、跨域血缘、三个知识文档、ACL 清单和执行实际编译查询的 SQLite 合成数据集。生产应用不会自动灌入演示数据。 |
| `services/data_mcp/policy_compiler.py`、`services/knowledge_sync/bridge.py`、知识入湖服务 | staging 可以参与血缘，分析 SQL 对 staging 仍终态阻断。入湖白名单新增显式角色 `knowledge-steward` 以支持指定的 Admin 身份。Stage 13 的规范文档 ID 和 CLI 扫描视图共享同一套相对路径。 |
| `scripts/check_import_boundaries.py`、`tests/test_import_boundaries.py`、`tests/stage5a/` | 对四个纯模块实施 AST 导入白名单，覆盖逐帧序列化、API、审计、合成、真实 CLI、PG 驱动替身和跨进程联调。 |

## 问数与同步实测

- Alice 的华东销售查询得到 **200 CNY**。数据集中另有一笔西区 700；测试在数仓入口直接断言编译产物包含东区谓词、`OFFSET 0` 和 `LIMIT 1000`。ASGI 联测中的本地证据 `L1` 把 `SUM(amount)` 改为 `SUM(amount - refund_amount)`，返回 `CRITICAL` 告警。Bob 的财务指标为 20%，跨域血缘被脱敏；Admin 可看到人力与销售原始来源。
- 请求原 SQL 和发生纠偏后的 SQL 分别放在 `submitted_sql`、`rewritten_sql`。后者仅在第二次尝试时有值。策略编译摘要沿用 MCP 已公开的决定与行数上限，完整内部 RLS 表达式留在执行边界。
- 冻结契约使用 `SYNTAX_REPAIRABLE` 与 `SCHEMA_MISMATCH_REPAIRABLE` 表示可纠偏。图仅对可辨认的单表投影使用已授权 schema 纠偏一次，最多两次执行。终态阻断实测一次尝试、零重试预算、零数仓调用，兄弟分支取消结清，父审计已提交。合成期间递增 epoch 的测试也拦截了已经取得的行、引用和血缘。
- 实测相同文件在域子目录和共享根目录中的字节哈希相同，CLI 的修订号随规范相对路径而变化。对 Stage 13 路径派生的文档 ID，桥接器在目录锁内读取并验证目标文件，在私有临时目录保留完整相对路径，仅向 CLI 传入该视图的目录 FD。真实控制面入湖调用完成后，文件内容、审计修订号、epoch 1 → 2 均正确，回执的修订号和 SHA-256 与第二次独立的根路径 CLI 扫描逐项相等。清单中的 `document_version` 是发布方设定的业务版本，本例验证同一业务版本的内容更新。

## 离线验证与原生验收

执行了 `make format`、`make verify`，以及独立的 `python3 scripts/check_import_boundaries.py` 和 `python3 scripts/check_forbidden_tracked_files.py`。沙箱使用工作树外的 pytest 事件循环适配器，以 POSIX pipe 唤醒 asyncio 线程池。测试断言、TCP 监听和 CLI 子进程保持原样。

| 检查 | 结果 |
| --- | --- |
| `make format-check` / `make lint` | 80 个 Python 文件格式正确，Ruff 无违规 |
| `make typecheck` | 严格 mypy 检查 80 个文件，0 个错误 |
| 架构 / 禁入库检查 | AST 检查通过，99 个 Git 路径，0 个禁入项 |
| pytest | **674 passed，4 skipped，0 failed**，耗时 24.74 秒。625 项原有测试全部通过，新增 49 项通过，4 项仅因回环监听限制跳过 |

原生联测位于 `tests/stage5a/test_dual_repo_real_http_e2e.py`。四个 `real_dual_repo_loopback` 用例分别验证销售冲突、双端域隔离、终态审计和同一 RAG 进程的热更新。当前沙箱禁止本机 TCP 监听，原生执行的自动权限审核两次超时。已运行的 CLI 用例覆盖同步回执；运行中的 RAG 服务是否经 HTTP 返回该修订仍待宿主机实测。宿主机安装指定 Stage 13 可执行文件后直接运行 `make verify`，四项应全部执行。此次没有连接真实 PostgreSQL 或调用真实模型服务。

VERIFY_STATUS: READY_FOR_NATIVE_LOOPBACK
