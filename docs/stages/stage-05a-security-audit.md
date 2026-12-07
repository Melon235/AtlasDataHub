# Stage 5A 重大安全复审

本轮按工作树相对于 `stage-04-audited` 的改动及新增文件审查，发现并修复 **0 个 Critical、11 个 High**。以下位置按修复后工作树标注。专项回归集中在 `tests/stage5a/test_stage5a_security_audit.py`，表中最后一列为该文件的回归用例名。未修改代码风格、命名或低危事项。

## 重大问题与验证

| 编号 | 修复位置 | 成立条件、影响与修复 | 回归用例 |
|---|---|---|---:|
| H1 | `services/assistant/service.py:220` | 启用内网合成时，若授权在扇出期间撤销，最终 HTTP 响应虽可被拦截，模型却已收到旧数据。现在在调用模型前另开只读事务核对有效域的激活状态与纪元。回归在扇出返回前撤权，确认模型调用次数为零，并查到拒绝审计。 | `test_revoke_before_intranet_disclosure` |
| H2 | `services/control_plane/repositories/postgres.py:236`、`services/assistant/service.py:426` | 查询最终纪元与插入审计涉及不同记录。单靠可串行化快照，撤权事务可在纪元读取后先提交，而问数事务仍提交旧快照的放行决定。现在按域名顺序对激活域取得共享行锁，持有至发布审计提交；缺行、停用或纪元变化均不能交付。内存 UoW 使用快照版本提交检查。Fake 驱动断言加锁 SQL、绑定参数、缺行拒绝与提交顺序。 | `test_publication_locks_only_live_epoch_rows_until_commit` |
| H3 | `services/assistant/service.py:154` | SQL 审计落盘失败或传输中断时，协调器可能只收到成功的兄弟分支。此时无法确认原 SQL 的安全判定。问数层现在检查每个已提交 SQL 是否收到权威决策，缺失即封闭为 `SECURITY_BLOCKED`，不发布证据、行或改写预算。单独 RAG 故障且 SQL 成功的降级路径继续由原联测验证。 | `test_sql_decision_required_before_sibling_release_and_collision_audited` |
| H4 | `services/assistant/service.py:133`、`:285`、`:376` | 重用父 trace 会派生重复的 SQL 审计键，父记录冲突也可使本次阻断事件消失。调用取消还能中断图到父审计的交接。子调用现在使用父 trace 摘要及独立随机标识；父键碰撞时保留原记录、以独立键记录安全事件并拒绝请求。取消路径记录已经观察到的阻断，否则记录取消，等待审计结算。 | `test_sql_decision_required_before_sibling_release_and_collision_audited`、`test_cancelled_assistant_settles_audit` |
| H5 | `services/control_plane/services/knowledge_sync_service.py:374`、`services/knowledge_sync/bridge.py:71` | 在线知识服务按清单的域与密级读文件。控制面原先允许将高密级内容写入清单标为低密级的路径；即使跳过 sync，服务也可重扫新内容。现在持共享目录写锁，在替换文件前核对清单中目标路径、文档 ID、域、版本及密级的唯一匹配。同一拒绝测试分别启用、关闭 sync，均验证原字节保留、同步零调用、纪元不变。 | `test_ingest_matches_live_manifest_before_install` |
| H6 | `services/control_plane/seed.py:149` | 运维显式运行演示初始化时，原写法会截断已有清单或沿共享目录链接写入其他文件。现在只初始化空目录，逐级通过目录描述符拒绝符号链接，独占创建文件。回归验证原硬链接目标完整且目录别名下没有新增内容。 | `test_seed_preserves_existing_shared_tree` |
| H7 | `services/assistant/planner.py:23`、`services/assistant/llm_adapter.py:121` | SQL 模板和模型引用识别中的相邻可选空白可使匹配代价随输入长度二次增长，长输入会占用解释器。规划器在匹配前一次剥离末尾分隔符；引用检查使用不回溯的空白匹配。测试检查传入正则的规范文本及普通查询语义。 | `test_candidate_table_handles_optional_terminator` |
| H8 | `services/control_plane/seed.py:308` | 在启用演示数仓的 HTTP 服务上，SQLite 同步执行、批量取行和反复序列化全部剩余行会阻塞共用事件循环，背压和取消无法及时运行。现在工作线程执行、逐行计量字节，取消时等待工作线程退出。测试在工作已开始时取消，确认驱动收到信号且退出后才归还调用。 | `test_demo_worker_settles_before_cancel_returns` |
| H9 | `services/assistant/llm_adapter.py:112` | 模型回复的重复 JSON 安全字段可被后值覆盖，Markdown 字符引用还能在渲染后产生未授权的出处编号。现在对两层 JSON 严格解码，并对原文及解码后可见文本分别校验本地出处。 | `test_llm_provenance_rejects_ambiguous_content` |
| H10 | `services/assistant/llm_adapter.py:109`、`services/mcp_clients/transport.py:184` | 内网推理的 HTTP 流关闭期间再次取消，可能打断资源释放。适配器接管有界读取和关闭，通过屏蔽取消的关闭任务结算响应和客户端。回归在关闭屏障上再次取消，确认流关闭完成后才向上传播取消。 | `test_llm_cancel_waits_for_stream_close` |
| H11 | `services/data_mcp/policy_compiler.py:170`、`:233` | staging 表的物理访问已有拒绝，但解析失败分支遗漏该 schema，能把受保护请求降为语法可修复，丢失终态短路及兄弟证据封闭。现在解析失败及表节点检查均覆盖 staging；回归注入解析失败，断言两个受保护 schema 均为终态且没有编译 SQL。 | `test_protected_schema_never_receives_syntax_repair_budget` |

## 五个检查面的其余结论

- **状态图和审计**。复核 state、planner、graph、synthesizer、service 及 fanout 的数据流。正常纠偏预算最多一次，终态使用清空载荷的响应。图状态按 JSON 传递，运行依赖由闭包持有。审计仅记录结构化身份、域、决策与出处元数据。
- **问数 API**。复核 v1 路由、应用装配与生命周期。解析请求体前验证身份，按声明长度和实际接收字节执行 256 KiB 限额。URL 先收缩主体，Body 再从收缩后的主体计算权限。双 MCP 地址来自宿主配置，调用方无法通过请求修改目的地。缺配置返回 503，生产装配没有导入或执行演示种子。
- **内网合成**。默认本地合成。远端模式要求显式启用和合规地址，禁止代理继承及重定向。新增地址测试覆盖 IPv4 映射地址、元数据地址、未指定地址、组播与回环；在本轮解释器接受的映射回环地址仍指向回环。
- **共享目录、仓储和既有执行层**。复核私有临时扫描视图、文件描述符与子进程传递、哈希及字节上限、目录锁与异常清理。`create_with_governance` 仅插入初始代且重复域冲突，提交由 UoW 管理。PostgreSQL 锁语句在离线驱动中验证，本轮未运行双数据库会话争用实验。
- **双仓与 ADR-003**。复核双 MCP 调用和架构门禁，未引入兄弟仓源码依赖、外部搜索或外部模型访问。规范文档身份、sync 回执和本地证据仍经既有契约验证。清单一致性检查针对使用 Stage 13 服务清单的目录；共享目录管理员变更清单仍需与发布协调。

## 验收

编排器已确认安全修复后的原生 pytest 全绿。本次收尾将终态决策与重试类别分别与各自的枚举常量比较，消除 mypy 的跨枚举比较。本轮沙箱使用 POSIX pipe 唤醒 asyncio 的测试循环，按验收约定排除这 4 条网络监听用例。真实 CLI 的无网络同步用例在本轮执行。

| 实际门禁 | 结果 |
|---|---|
| `make verify`（`PYTEST_ADDOPTS='-k "not real_dual_repo_loopback"'`） | 退出码 0 |
| `make format`、`make format-check`、`make lint`、`make typecheck` | 81 文件格式通过，Ruff 零报错，严格 mypy 零报错 |
| 独立执行 `python3 scripts/check_import_boundaries.py`、`python3 scripts/check_forbidden_tracked_files.py` | 两项通过；99 个 Git 路径，0 个禁入项 |
| 离线 pytest | 收集 700 项，696 passed，4 deselected，0 failed，26.94 秒；含本轮新增 22 项 |
| `git diff --check` | 通过 |

四条双进程 TCP 用例的原生结果由编排器提供。本轮未执行 Git 写操作或远端操作。

CRITICAL_HIGH_FOUND: 11  
VERIFY_STATUS: READY_FOR_NATIVE_LOOPBACK
