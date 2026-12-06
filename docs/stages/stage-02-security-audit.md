# Stage 2 重大漏洞专项复审

在指定的 Stage 2 工作树中确认 **0 个 Critical、5 个 High**。5 项均完成定向修复。离线门禁通过，原有 221 项测试与新增 14 项回归共 **235 passed**。以下行号指向修复后的工作树。本次未触碰代码风格、小问题或过度设计，未执行 Git 提交、打标签或推送。

## 审查范围与检查面

| 检查面 | 生产代码 | 核查内容 |
| --- | --- | --- |
| SQL 编译与执行入口 | `services/data_mcp/policy_compiler.py`、`executor.py` | SEC-01～SEC-20 的语句/节点准入、嵌套作用域、物理归属、列过滤、RLS 子查询及 OFFSET 0、LIMIT、二次解析与终态拒绝。核对驱动入口只接收 ALLOW 决策。 |
| 撤权、缓存与合流 | `services/data_mcp/cache.py`、`execution.py`、`catalog.py` | 从主体、域、纪元、策略和规范 SQL 追踪到缓存键，再检查命中、数仓返回和每个等待者发布前的新快照。核对旁路缓存、共享任务取消和槽位清理。 |
| 并发与资源结算 | `services/data_mcp/execution.py`、`executor.py`、`server.py` | 核对个人与全局许可获取顺序、队列超时、按 trace 取消、底层线程收尾和 ASGI 停机等待。检查事务只读、账号/库名验证、语句时限、行数和序列化响应字节预算。 |
| MCP 工具与目录 | `services/data_mcp/server.py`、`catalog.py` | 检查五个工具的身份来源、内部 JWT audience、ContextVar 在 finally 中还原、域与密级收敛、指标和资产的返回字段，以及缺纪元或 DSN 时的错误响应。 |
| 仓储与架构 | `services/control_plane/repositories/{errors,protocols,postgres,uow,memory}.py`、`services/control_plane/services/governance_service.py`、`scripts/check_import_boundaries.py` | 核对 SERIALIZABLE 事务中切换只读、批量绑定查询的参数及空集合、内存只读快照禁止发布写入、持久化错误映射、事务所有者、编译器纯导入与 ADR-003 本地边界。 |

## 发现与修复

| 编号／严重度 | 代码位置与触发条件 | 影响与定向修复 | 离线回归 |
| --- | --- | --- | --- |
| H1 · High | `catalog.py:30`、`repositories/postgres.py:280`、`repositories/memory.py:243`、`policy_compiler.py:64`。本域已有可读绑定，另一域使用大小写不同的 PostgreSQL 未加引号名称登记同一关系。原批查按文本相等查找，快照中可能只剩本域的一条记录。 | 归属不唯一的物理表仍可被当作已授权表查询。两套仓储与编译快照现在共用 ASCII 碰撞键，并同时检查短名和 `derived.` 限定名。引号和空白变体参与保守冲突判定；单独建立读取授权仍要求规范名称、唯一归属和脱敏绑定。 | `test_data_mcp_tools_e2e.py:508` 覆盖 3 种命名变体，先填充缓存再加入竞争归属；目录隐藏绑定、SQL 终态拒绝，数仓调用数停留在 1。`test_data_mcp_concurrency.py:812` 在数仓执行期间改动外域绑定，本域 epoch 保持原值，发布返回 STALE，结果为空、缓存写入为 0。第 674 行的 Fake PG 测试核对 SQL 和绑定参数。 |
| H2 · High | `catalog.py:182`、`server.py:405`。原指标工具按域、活动状态和指标密级取记录，随后直接序列化。目标资产的策略已撤销，或公式引用受限列时，这条路径仍能返回定义。 | 同域无权主体可获知物理目标、业务公式和治理文档修订信息。现在在同一只读事务中读取指标及授权快照，复用编译器的表归属、脱敏、资产和策略判定，再校验公式的列、密级及表达式范围。任一不满足时，与未知指标返回同一份拒绝响应。`policy_compiler.py:412` | `test_data_mcp_tools_e2e.py:533` 从合法读取开始，分别验证撤销授权、禁读列、高密级列、未登记列、策略密级上限和外域目标。原完整指标契约断言保留，正向夹具为原公式补登记了 `amount` 列。 |
| H3 · High | `policy_compiler.py:340`。策略允许保存大写列标识，而原禁读集合与登记列直接按字符串比较。未加引号的策略列名和实际列名只差大小写时，显式列读取和目录投影均可能放行。 | 主体可读取治理策略已经禁读的字段值。现在统一折叠策略标识并映射回实际登记列；编译器及目录投影共用同一拒绝集合。 | `test_data_mcp_tools_e2e.py:563` 核对目录移除该列、SQL 决策为 SEC-08、结果为空，数仓调用为 0。 |
| H4 · High | `executor.py:184`、`server.py:291`。原执行器以无期限的 libpq 取消调用配合线程 join。取消连接的网络路径失去响应时，服务器端 statement_timeout 不能唤醒本地取消线程。 | 工作线程、连接和并发许可可能持续占用，最终拖住查询和停机。真实连接现在要求支持有界取消的 libpq，独立取消通道限时 1 秒；另持有原连接的套接字副本，取消结束或超时时关闭原流的读写方向，唤醒本地阻塞的驱动。线程结算后再关闭描述符及连接、归还许可。 | `test_data_mcp_concurrency.py:777` 模拟取消通道超时，核对原流 shutdown、句柄与连接关闭；第 800 行验证不支持有界取消时在任何查询前拒绝。保留原有任务取消、等待者隔离及关停结算测试。 |
| H5 · High | `policy_compiler.py:466`、`:504`、`:577`。原流程限制输入 SQL 字符数，然后直接进入 sqlglot 的列解析。投影别名被后续表达式重复引用，或嵌套来源重复展开通配符时，解析器创建的节点数可远超输入长度。 | 复制发生在数仓舱壁与语句超时之前，可能耗尽 MCP 进程内存，影响其他主体。现在在列解析前按作用域自底向上计算投影展开开销、通配符输出宽度，并对照总预算与 PostgreSQL 单结果集 1664 列上限；超限即以 SEC-17 终态拒绝。 | `test_policy_compiler.py:427` 用小型表达式核对别名复制计数，再缩小列数预算并设置优化器调用哨兵，确认在展开前拒绝且不产生编译 SQL。 |

## 验证结果

在仓库根目录执行以下命令。沙箱禁止 asyncio 默认本地 socketpair 的唤醒操作，因此沿用 Stage 2 已使用的 POSIX 管道测试适配器。它只替换测试事件循环的跨线程唤醒方式。

```bash
export UV_CACHE_DIR=/tmp/atlasdatahub-t11-uv
export PYTEST_PLUGINS=offline_pipe_loop
export PYTHONPATH=/tmp/atlas-public-gate.3e2gNBSG
make format && make verify
```

| 门禁 | 实测结果 |
| --- | --- |
| ruff format、ruff format --check | 46 个 Python 文件通过 |
| ruff check | All checks passed! |
| mypy，项目配置 strict=true | 46 个源文件，0 个错误 |
| AST 导入及事务边界检查 | 退出码 0，新增名称比较辅助模块也受编译器纯导入规则约束 |
| Git 禁入库检查 | 扫描 57 个已跟踪路径，0 个禁入项 |
| pytest | Python 3.11.16，235 项全部通过，耗时 8.39 秒 |

并发回归覆盖 50 个同作用域请求合为 1 次底层读取、20 个不同主体隔离、三类撤权各 20 路在飞结果均被拦截，以及 100 路取消压力下许可和注册项归还。验收使用进程内 Streamable HTTP、内存仓储与缓存、Fake psycopg。网络故障与驱动取消在适配层模拟；本次没有连接生产 PostgreSQL 或 Redis，也没有对生产库的实际角色权限、断网时延或峰值内存进行测量。
