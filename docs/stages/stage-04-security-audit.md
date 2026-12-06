# Stage 4 重大漏洞专项复审

本次复审确认 0 项 Critical、11 项 High。下表给出每项成立的条件、可观察的影响、修复位置和离线回归。行号对应修复后的工作树。报告中的越权和资源耗尽指代码允许产生的后果，本次没有观测到生产泄露或中断。

## 审查范围

| 检查面 | 复核内容 |
|---|---|
| 双 MCP 与零信任 | 逐项检查 `services/mcp_clients/{transport,data_mcp_client,atlasrag_client}.py` 的 URL 解析、主机白名单、禁止重定向、代理环境隔离、Cookie、响应编码和容量、JSON/SSE 请求 ID，以及 audience、TTL、trace/session、域、密级和版本钉定。 |
| 并发扇出 | 检查 `services/mcp_clients/fanout.py` 的完成顺序、已完成兄弟结果、重复取消、代际票据、半开单探针和熔断计数；联查传输层对 HTTP 流的实际关闭时机。 |
| 口径检测 | 检查 `services/control_plane/services/conflict_detector.py` 的同域同治理文档筛选、修订号及哈希快检，以及证据文本在异步扇出返回路径上的同步解析与告警分级。 |
| 入湖与事务 | 检查 `services/control_plane/services/knowledge_sync_service.py`、`services/knowledge_sync/bridge.py`、`services/control_plane/{api/v1,main}.py` 和 `services/control_plane/repositories/{protocols,governance,postgres,memory}.py`。追踪鉴权、文件所有权、目录锁、链接处理、CLI 执行、失败恢复和单次纪元递增。 |
| 工程红线 | 复核 `scripts/check_import_boundaries.py` 的纯模块白名单、双仓隔离、客户端及同步桥的数仓写侧隔离、仓储事务门禁，并运行离线验证与禁入库检查。 |

## 发现与定向修复

以下三份测试文件位于 `tests/unit/`。表内分别简称为 **客户端**（`test_dual_mcp_clients.py`）、**扇出**（`test_conflict_and_fanout.py`）和 **入湖**（`test_knowledge_sync_and_stage4_e2e.py`）。

| 编号 / 严重度 | 触发条件与实际影响 | 修复位置与回归 |
|---|---|---|
| H01 · High | SQL 响应外层声明终态阻断，内层决策缺失或指向可修复拒绝。客户端此前接受两层矛盾，协调器只看内层，可能发布已完成的 RAG 证据，甚至给出一次重试。 | `services/mcp_clients/data_mcp_client.py:158` 校验外层拒绝码、状态及内层 outcome。回归让 RAG 先完成，两种矛盾响应均得到 `SECURITY_BLOCKED`、零预算、零业务载荷。见扇出第 711 行。 |
| H02 · High | 远端在两个可见节点之间的边描述或可见节点的任意 metadata 中附上受限转换细节，客户端先前只清查脱敏端点。即使域和密级校验正确，这些未经独立分级的字段仍会交付。 | `services/mcp_clients/data_mcp_client.py:356`、第 376 行按 data_mcp 始终执行 RBAC 投影的约定拒绝这两类字段。见客户端第 563 行的两个可见节点用例。 |
| H03 · High | HTTP 流到达 EOF 或错误状态后正在归还连接时，分支超时或调用方取消可中断异步关闭。HTTPX 已标记响应关闭，外层再次关闭无法保证底层清算，反复发生可耗尽连接池。 | `services/mcp_clients/transport.py:164`、第 185 行统一持有关闭任务，等待其完成后传播取消。成功和 403 两条路径均在关闭中连续取消两次，断言底层完成后调用方才收到取消。见客户端第 740 行。 |
| H04 · High | 共享 MCP 客户端虽然删除出站 Cookie，HTTPX 仍长期保存对端按请求设置的不同 Cookie。长期服务会积累无上限的进程状态，后续请求组包还要反复处理历史条目。 | `services/mcp_clients/transport.py:258` 在 CookieJar 接收阶段拒收所有域的 Cookie。回归使用同一客户端连续处理不同 Cookie，检查出站头及底层容器均为空。见客户端第 725 行。 |
| H05 · High | Markdown 行内公式后另有减项、公式内减项被加回，或停用声明使用行内标记时，旧逻辑可确认“等价”，将应治理的口径冲突判为 LOW。新旧单位同时出现也可能掩盖单位变更。 | `services/control_plane/services/conflict_detector.py:43`、第 126、191 行保留公式边界两侧算术、检查减项符号和文字声明；矛盾得到告警，混合单位或未闭合的等价公式需要人工复核。见扇出第 140 行的分级矩阵。 |
| H06 · High | Phase 2 在共享事件循环同步执行。原代码围栏正则在缺失结束标记时可反复回溯，且一条长度合法的证据可以触发大量独立 AST 解析。单个检索结果即可占用其他请求所依赖的事件循环。 | `services/control_plane/services/conflict_detector.py:22`、第 72、210 行消除围栏空白的歧义回溯，并对每条证据限定 32 个公式候选、每个公式 512 个 token、32 层括号。无法完整确认时保留人工复核。见扇出第 688 行，直接统计解析器调用及深层输入的提前退出。 |
| H07 · High | 入湖路由依赖 FastAPI 默认 Body 解析。未认证请求可在鉴权前让宿主完整缓冲请求，10 MiB 文档约束在 JSON 解析后才生效。 | `services/control_plane/api/v1.py:97` 在首次读取前检查 Bearer 和写角色，并同时约束声明长度及分块实际字节。传输预算为 6 × 10 MiB + 64 KiB，容纳 JSON 转义；原有文档解码上限仍为 10 MiB。见入湖第 868 行，验证 401、403、声明超限和无长度分块超限。 |
| H08 · High | 控制面启动独立同步 CLI 时继承完整环境；一旦部署注入 JWT 签名密钥、控制库或数仓写 DSN，CLI 及其依赖即获得该机密。 | `services/knowledge_sync/bridge.py:302` 显式只传操作系统查找命令所需的 PATH 和固定 LANG。见入湖第 770 行，真实本地子进程使用测试哨兵检查三类机密变量均未继承。 |
| H09 · High | CLI 的 64 KiB 限额原在退出后才检查，运行期间 stdout 可以持续写满控制面宿主的临时文件系统。 | `services/knowledge_sync/bridge.py:287` 使用 Linux 密封内存文件，内核在写入期间限制容量为 65,537 字节，最后一字节用于判断溢出。见入湖第 797 行，验证内核拒绝继续增长且同步失败。 |
| H10 · High | 域目录改名后，已绑定文件可能仍在原目录。另一域接管该目录时，原检查只查本域绑定，允许整目录同步带入他域文件；重新指定已发布绑定的路径也可能遗留失去归属记录的文件。 | `services/control_plane/services/knowledge_sync_service.py:243` 在预检和发布事务内核对全域绑定，并拒绝在入湖操作中重指已发布的路径或文档身份。见入湖第 812、838 行，覆盖不同文件名的跨域整目录扫描，以及旧文件归属保存。 |
| H11 · High | COMMIT 结果不确定时，原恢复标记只阻止重写同一文件。兄弟文档触发整目录同步时，未确认的候选仍可被扫描。首次创建的文件在进程骤停时还可能缺少恢复标记。 | `services/knowledge_sync/bridge.py:125`、第 197 行在替换前持久化恢复依据，并在 CLI 扫描前检查其他目标的未解决标记。见入湖第 848、904 行，覆盖前版存在和原本不存在两种情况、CLI 零启动，以及新文件的标记生命周期。 |

## 并发、事务与验证边界

- 扇出原有的代际票据、半开探针、终态零重试及兄弟任务清算均通过回归。新的终态用例还检验了兄弟分支已经产生业务数据的顺序。
- PostgreSQL 和内存适配器继续共用 `repositories/governance.py:152` 的文档发布操作。资产、绑定、一次 epoch 递增与幂等审计属于同一 UoW。覆盖控制面确认丢失、重试、恢复查询失败和并发重放的既有用例全部纳入全量验证。
- 本次使用真实本机子进程、文件描述符、ASGI 应用和异步 HTTP 流；PostgreSQL 驱动和 Stage 13 对端使用离线替身。文档哈希是治理文档版本的哈希，Phase 1 依赖受信本地检索端提供真实修订信息，摘录本身不能证明整份文档哈希。
- 外部索引和控制库之间仍无分布式提交。CLI 已成功、随后控制面确定回滚时，共享文件会恢复，已更新的外部索引仍需按恢复后的目录对账。这一部署边界与本次修复的“后续同步再次扫描未决候选”是两个独立问题。根目录锁的保护范围是使用该锁的写者，部署侧仍须限制其他进程的目录写权限。

复审只处理上述重大问题，未触碰小问题、风格调整或过度设计。全过程未执行 Git 写入或远端操作。

## 最终离线门禁

在仓库根目录执行 `make format && make verify`，使用锁定依赖及 `UV_OFFLINE=1`。标准 asyncio 事件循环验收退出码为 0。随后在限制网络的沙箱再次执行 `make verify`，仅用本地 POSIX 管道替代沙箱禁用的 socketpair 线程唤醒，同样退出 0。

| 门禁 | 实测结果 |
|---|---|
| Ruff 格式、lint | 67 个文件格式通过，lint 全通过 |
| mypy strict | 67 个源文件，0 个错误 |
| AST 导入与仓储事务检查 | 通过 |
| 禁入库检查 | 83 个 Git 路径，0 个禁入项 |
| pytest · 原生事件循环 | **625 passed in 18.80s** |
| pytest · 受限沙箱 | **625 passed in 18.64s** |

相对 Stage 4 收口的 599 项，本次新增 26 个回归用例（含参数化用例）。验证未启动 Docker、访问公网、调用外部模型或使用生产凭据。
