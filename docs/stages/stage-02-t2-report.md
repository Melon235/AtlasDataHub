# Stage 2 / T2.2 · data_mcp 安全执行引擎

离线验收通过。原有 174 项和新增 30 项测试全部通过。50 个同时到达的同权限冷请求只触发 1 次数仓执行。三组在飞撤权测试分别改变域纪元、策略和表密级，每组 20 个请求，返回旧权限行数均为 0。

## 交付文件

| 文件 | 职责 |
| --- | --- |
| `services/data_mcp/executor.py` | 冻结结果、分类错误、取消句柄、执行器 Protocol 和同步 psycopg 工作线程适配器 |
| `services/data_mcp/cache.py` | 五段权限键、异步缓存 Protocol、带锁 TTL/LRU 内存实现、作用域隔离单飞 |
| `services/data_mcp/execution.py` | 权威快照、决策审计、撤权复验、两级信号量、在飞请求登记及结构化输出 |
| `services/control_plane/repositories/protocols.py` | 增加只读事务模式和按物理表名集合批量查绑定的契约 |
| `services/control_plane/repositories/postgres.py`、`uow.py` | 参数化批量绑定查询，在 SERIALIZABLE 快照的首次读取前设置事务只读 |
| `services/control_plane/repositories/memory.py` | 实现相同批量查找，拒绝发布只读快照中的修改 |
| `tests/unit/test_data_mcp_concurrency.py` | 使用实际 UoW、PolicyCompiler、审计和事件屏障测试并发行为，使用 Fake psycopg 检查驱动边界 |
| `docs/stages/stage-02-t2-report.md` | 本次验收记录及 T2.3 接入约定 |

## 决策、审计与撤权

1. 每次请求从已验签 Principal 收窄有效域，在同一只读 UoW 中取得 epoch、活跃域内的资产、策略和绑定。对候选物理名称再做一次批量全局归属查询，因此其他域的重名绑定也会参与歧义检查。快照读取结束后调用 T2.1 编译器。
2. 使用独立写 UoW 追加并提交本次决策的审计记录。命中缓存和跟随共享查询的请求同样各有一条审计。引擎实例内串行提交这一步，以兼容内存 UoW 的乐观快照提交。审计失败终止调用；两类编译拒绝均返回 BYPASSED，缓存和数仓调用次数为零。
3. **Gate 1，缓存命中。** 发布前重新打开只读 UoW，用最新元数据复核原 SQL。已经变化的 epoch 会产生新缓存键；若变化发生在旧键命中窗口内，则驱逐旧值并返回 STALE_AUTHORIZATION_EPOCH。
4. **Gate 2，数仓返回。** 结果暂存于执行协程。重新取得快照并编译，比较全部有效域的 epoch、策略摘要、ALLOW 状态、表清单、规范 SQL，以及所引用资产的归属、密级与列规则。发现变化即丢弃结果。此时还没有缓存写入。
5. **Gate 3，向调用方发布。** 每个调用方独立复验，包括每个 Follower。若授权在 Gate 2 通过后、共享结果交付前改变，调用方逐个拒绝并驱逐旧键。旁路请求跳过缓存和单飞，仍经过编译、审计、Gate 2 和 Gate 3。

授权判定以最后一次权威快照为准。控制面提交、可插拔缓存和 MCP 网络交付是独立操作。测试分别覆盖了写缓存前撤权，以及写缓存后、发布复验前撤权这两个窗口。

## 单飞、舱壁与取消结算

缓存键采用 `atlasdh:sql:{principal_acl_digest}:{effective_domains_digest}:{domain_epochs_digest}:{policy_digest}:{canonical_sql_hash}`。ACL 摘要覆盖主体、租户、角色、全部授权域和密级。集合排序后计算 SHA-256。内存后端使用单调时钟、容量上限和 LRU 淘汰。单飞 Leader 在首次未命中后再读一次缓存，封住“首查未命中、加入单飞前其他任务已填充”的窗口。

同键等待者通过 `asyncio.shield` 等待共享执行。登记表保存每个逻辑请求自己的 trace、主体和取消句柄。取消最先发起请求的调用方，和取消任一 Follower 一样，只移除该等待者。最后一个等待者离开时才中断共享工作。Leader 异常传给全部等待者，最后一个等待者负责清理槽位。

物理执行先申请主体许可，再申请全局许可，两个等待阶段共享一次排队期限。超时返回 BACKPRESSURE_REJECTED。主体计数包含等待者，最后一个使用者退出时删除该主体信号量。取消或超时时先通知底层驱动，再等待工作协程、同步读线程及连接清理结束，最后释放许可。重复取消不会跳过结算。

## 数仓边界

执行器校验冻结的 ALLOW 决策、有界行数和编译 SQL，随后在工作线程接管一个空闲、非自动提交的专用连接。事务首先设置 READ ONLY 和决策规定的本地 statement_timeout，固定搜索路径，并核实当前用户、会话用户均为 warehouse_ro，当前数据库为 warehouse。通过命名服务端游标逐行读取，完整结果 JSON 的 UTF-8 字节预算包含列名、行、计数、截断标志和耗时。若连空结果的元数据也放不下，返回类型化错误。

驱动取消通知使用独立线程，可在普通工作线程繁忙时发送。适配器等待驱动返回后关闭专用连接。SQLSTATE 57014 根据本地取消状态与驱动超时诊断区分取消和超时，另有覆盖整个执行的异步期限。调用方只接收稳定错误码。

## 并发对抗实测

| 场景 | 观测结果 |
| --- | --- |
| 50 路、同主体同 SQL、冷缓存 | 50 个独立 trace 全部成功，数仓执行 1 次，穿透率 2%，缓存写 1 次；随后第 51 个请求 HIT，审计共 51 条 |
| 20 个不同主体、角色及 RLS，原文相同 | 20 次独立执行，20 个策略摘要，20 份结果均匹配各自主体，串读 0 次 |
| 查询在屏障内，分别递增 epoch、撤回策略、上调密级 | 每种变更各 20 路，均返回 DENIED / STALE_AUTHORIZATION_EPOCH；60 路合计返回数据 0 行、缓存写入 0 次 |
| 命中后撤权、写缓存后撤权 | 命中窗口中的旧值被驱逐；写缓存后撤权的 8 个共享调用方全部在发布前拒绝 |
| 有意固定 epoch、单独改元数据 | 表密级变更及策略撤回仍分别触发拒绝，缓存写入 0 次 |
| 全局 4、每主体 2 | A 的第 3 路背压拒绝时，B 同时取得余下 2 个许可；队列取消及全局层超时也归还已取得的个人许可 |
| 100 路旁路执行，固定随机种子取消 50 路 | 50 个底层句柄收到取消，另外 50 路成功；活动登记和单飞槽位均为 0，100 个全局许可全部归还，主体表为空 |
| 慢驱动清理、同一任务收到两次取消 | 清理期间仍持有唯一全局许可及在飞登记，驱动退出后两者才释放 |
| Fake psycopg | 拒绝非 ALLOW 和错误登录身份；验证只读 SQL、超时设置、256 KiB 截断、主动取消、工作线程回收以及驱动错误脱敏 |

## 离线门禁

在受限沙箱执行下列命令。本机已有的 pytest 适配器用 POSIX 管道完成 asyncio 跨线程唤醒，测试用例和断言使用仓库原件。

```sh
export UV_CACHE_DIR=/tmp/atlasdatahub-t11-uv
export PYTEST_PLUGINS=offline_pipe_loop
export PYTHONPATH=/tmp/atlas-public-gate.3e2gNBSG
make format && make verify
```

| 门禁 | 实测结果 |
| --- | --- |
| ruff format / format --check | 43 个文件格式通过 |
| ruff check | All checks passed! |
| mypy（strict=true） | Success: no issues found in 43 source files |
| 导入、纯编译器和 Repository 事务 AST 门禁 | 退出码 0 |
| 禁入库产物扫描 | 57 个已跟踪路径，0 个禁入项 |
| pytest | 收集 204 项，204 passed，0 失败，原有 174 项全部保留 |

## T2.3 接入

每个事件循环复用一个 `GovernedSqlExecutionEngine(uow_factory, executor, cache, config)`。FastMCP 工具从已验签且受 audience / token_use 约束的上下文取 Principal 和已绑定的 trace_id，调用 `await engine.execute(raw_sql=..., principal=..., trace_id=..., requested_domains=..., bypass_cache=...)`。审计表以 trace_id 唯一，每次独立执行需要独立 trace。已有决策时返回 `GovernedSqlOutcome`；仅 OK 携带行数据。作用域不合法或审计无法提交时，宿主处理带稳定 reason_code 的异常。

控制面工厂应返回独立的 UoW 上下文并负责归还其借入连接。数仓工厂向 `PostgresWarehouseReadOnlyExecutor` 转移专用连接所有权，并配置有限的连接建立超时。宿主关闭时可调用 `engine.registry.cancel_all()` 并等待请求结算；单条取消接口的所有权校验属于宿主入口。

本次实测范围是单进程、离线 Fake 驱动和内存缓存。进程间可复用相同 Redis 键格式；单飞和舱壁的计数范围为单个引擎实例。真实 PostgreSQL 取消时延、Redis 网络延迟及多副本吞吐仍需集成环境测量。
