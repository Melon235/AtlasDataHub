# Stage 4 总结：本地知识入湖、双 MCP 查询与口径冲突检测

控制面现可通过 `POST /api/v1/knowledge/ingest` 向共享目录发布文档、触发同步并登记已核对的修订。闭环联测从该目录读取新版净收入公式，并在一次查询中同时返回受控 SQL 数据、本地出处 L1 和需要人工治理的 CRITICAL 告警。

## 交付与模块

| 子任务 | 文件与职责 | 离线验收 |
|---|---|---|
| T4.1 | `services/mcp_clients/{transport,data_mcp_client,atlasrag_client}.py` 实现有界 Streamable HTTP、六个 data_mcp 工具和 Stage 13 本地文档查询；`tests/unit/test_dual_mcp_clients.py` 验证协议及权限 | 新增 75 项，累计 454 项 |
| T4.2 | `services/mcp_clients/fanout.py` 管理分支并发、熔断和取消；`services/control_plane/services/conflict_detector.py` 做两阶段确定性比较；`tests/unit/test_conflict_and_fanout.py` 验证短路和告警 | 新增 69 项，累计 523 项 |
| T4.3 编排 | `services/control_plane/services/knowledge_sync_service.py` 定义请求、回执与适配器 Protocol，管理身份、重放、同步哈希、事务重试和文件补偿 | 同步只在控制面事务重试循环外执行 |
| T4.3 适配 | `services/knowledge_sync/{__init__,bridge}.py` 实现 Linux 共享目录写入、受控 CLI 与内存同步器；`repositories/{protocols,governance,memory,postgres}.py` 在同一 UoW 发布资产、绑定、纪元与审计 | 内存事务与 Fake psycopg 均验证一次发布仅递增一次纪元 |
| T4.3 API 与门禁 | `services/control_plane/{api/v1,main}.py` 装配入湖端点与脱敏异常；`scripts/check_import_boundaries.py` 守卫编排层纯依赖与适配器隔离；`tests/unit/test_knowledge_sync_and_stage4_e2e.py` 验证入湖及阶段闭环 | 新增 76 项，累计 599 项 |

## 入湖协议与失败处理

1. `admin`、`data_steward`、`pipeline_worker` 经角色、有效域及密级核验后可提交文档。请求必须提供文本或严格 Base64 中的一种，解码大小为 1 字节至 10 MiB。支持 Markdown、TXT、PDF、DOCX 和 XLSX。文本拒绝 NUL，二进制文档保留合法零字节。
2. 服务检查域是否启用、域目录是否重叠、旧资产和绑定归属，以及已有文档和路径的占用关系。文件系统以目录描述符和 `O_NOFOLLOW` 逐级访问，拒绝符号链接及有其他硬链接的目标。写入在同目录执行临时文件、flush、fsync 和原子 replace。覆盖时保留旧 inode 供补偿。
3. Linux 写侧通过共享根目录的 `flock` 将并发入湖串行化，锁覆盖第二次幂等检查、文件发布、目录同步、控制面提交和补偿。同步扫描整个域目录，因此根目录锁优先保证不同服务实例间的正确性。部署文件系统须支持跨写实例的锁和原子替换，并将共享目录写权限限于可信生产者。
4. 默认适配器惰性读取 `SHARED_KNOWLEDGE_ROOT` 和 `ATLASRAG_SYNC_EXECUTABLE`，启动参数为固定的 sync 子命令、知识目录、域、trace 和 JSON 输出选项。实际目录参数使用继承的 `/proc/self/fd/N` 固定到验证过的域目录；公开回执只保留逻辑相对目录和命令名。执行使用 `shell=False`、默认 30 秒超时；CLI 成功退出后仍需提交有效的 `sync_id`、`revision_id` 和匹配的 SHA-256。超时返回 504，回执哈希不匹配返回 503。显式跳过同步时状态为 SKIPPED，修订按内容哈希派生。
5. 发布前在新的 SERIALIZABLE UoW 中复核权限与目录，原子写入 KNOWLEDGE_DOC、文档绑定、一次 epoch 增量、含 `rag_revision_ids` 的审计和幂等记录。请求版本参与指纹；权威观察修订来自同步回执。重复 trace 在当前权限下返回历史结果，并设置 `X-Idempotent-Replay: true`；异载荷或跨主体使用返回 409。历史回执中列的密级也要通过当前授权。
6. 同步失败、哈希不符或已确定的事务失败会删除新文件或恢复旧 inode。提交确认丢失时，通过新事务锁定域并查不可变审计判定结果。若控制库持续不可访问而无法确认，返回持久化失败，保留候选文件和恢复标记，等待运维核对。文件补偿仅覆盖共享目录；若独立 AtlasRAG 索引已同步成功而控制面最终回滚，索引需针对恢复后的目录另行对账同步。CLI 与控制库之间没有分布式提交协议。

## ADR-003、Stage 13 与并发实测

| 场景 | 验证结果 |
|---|---|
| MCP 身份与协议 | 两端分别验签各自 audience 的内部 JWT，TTL 不超过 300 秒，严格绑定 trace/session。Stage 13 只调用 `search_domain_docs`，验证 JSON 和 SSE、四种状态、域与密级、版本约束、本地 L 编号及文本锚点；`web_invoked` 固定为 false。 |
| 终态短路 | T4.2 专项实测，真实 data_mcp 判定终态后，两路原本各等待 30 秒的兄弟分支在约 9.1 ms 内完成取消清理，零数仓执行、零业务行、零遗留任务。该时间是一次离线观测。 |
| 并发重放 | 12 个线程、独立 writer 实例、同根目录和同一 trace，1 次首次发布、11 次重放、1 次同步，域纪元从 1 升至 2。 |
| 故障与运维边界 | 覆盖新建与覆盖两种补偿、提交前瞬态冲突、已提交但丢失确认、提交结果无法查询、路径越界、目录及文件链接、选项注入与无效 CLI 回执。默认宿主装配另经实际本地 CLI 测试替身验证，子进程读取固定目录中的真实文件字节。 |
| 入湖到口径冲突 | HTTP 入湖新文档，测试同步器从文件计算 SHA-256 `6438787ca5f4ecd187212e39c77ecdc9f408460ae17fe249769b494fdb6e549e` 并报告 `rev_v2`。模拟 Stage 13 服务重新打开该文件返回 L1。真实 data_mcp 提供 SQL 结果与指标 `net_revenue`。修订从 `rev_v1` 漂移至 `rev_v2`，公式从 `SUM(amount)` 变为 `SUM(amount - refund_amount)`，触发 `PHASE_2_FORMULA_SEMANTIC_MISMATCH / CRITICAL`。 |

## 最终验证

执行 `make format && make verify`。uv 使用冻结的离线依赖，沙箱的 asyncio 线程唤醒使用本地管道。此次验收使用真实文件系统、控制面 HTTP 和 data_mcp ASGI 应用；数仓、控制面存储、AtlasRAG CLI 与 Stage 13 服务使用离线适配器或测试替身。生产 CLI 版本和索引部署兼容性仍需在目标环境核验。

| 门禁 | 实测 |
|---|---|
| Ruff 格式与 lint | 67 个 Python 文件格式通过，lint 零错误 |
| mypy strict | 67 个源文件，0 个错误 |
| AST 导入、事务架构及禁入库检查 | 通过；检查 83 个 Git 路径，0 个禁入项 |
| pytest | **599 passed in 16.97s**，包括原有 523 项及 T4.3 新增的 76 项 |
