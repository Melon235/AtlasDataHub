# Stage 2 收口报告 · 从内部 JWT 到受控数仓结果

`make format && make verify` 离线通过，**221 passed in 7.36s**。其中 69 项为 Stage 1.5 基线，105 项覆盖 T2.1 编译器，30 项覆盖 T2.2 执行与并发，17 项为 T2.3 新增的 MCP 工具集成测试。

真实 FastMCP Streamable HTTP 入口暴露 5 个本地工具。对同一合法 SQL，两个独立 trace 分别得到 MISS 和 HIT，Fake 数仓只执行 1 次。五类终态拒绝通过同一入口接受验证，每次都有独立的拒绝审计，数仓执行次数为 0。

## 模块与变更文件

以下路径相对于仓库根目录。

| 阶段 | 文件 | 职责 |
| --- | --- | --- |
| T2.1 | `services/data_mcp/policy_compiler.py` | 基于内存快照和 sqlglot 判定、重写及二次解析 PostgreSQL 查询；生成策略摘要、SQL 摘要与审计记录。T2.3 将资产策略匹配和列禁读计算提取为编译与发现共用的纯函数 |
| T2.1 | `scripts/check_import_boundaries.py`、`tests/unit/test_policy_compiler.py` | 编译器零 I/O 导入门禁及逐规则正反例 |
| T2.2 | `services/data_mcp/executor.py` | 校验 ALLOW 决策，核验 warehouse_ro 身份，开启只读事务，执行有界读取、UTF-8 字节截断和驱动取消结算 |
| T2.2 | `services/data_mcp/cache.py`、`services/data_mcp/execution.py` | 权限缓存键、TTL/LRU、单飞、快照编译与审计、发布栅栏、两级并发许可及 trace 登记。T2.3 保留缺失 epoch 和未配置控制面的错误分类 |
| T2.2 | `services/control_plane/repositories/protocols.py`、`postgres.py`、`uow.py`、`memory.py`（同目录） | 支持只读快照与批量按物理表核验归属，包含授权域外的竞争绑定 |
| T2.2 | `tests/unit/test_data_mcp_concurrency.py` | 可控屏障下的撤权、跨主体隔离、背压、取消及 Fake psycopg 驱动验证 |
| T2.3 | `services/data_mcp/catalog.py` | 将执行和发现共用的权威快照读取集中于一处；目录搜索先鉴权再计入 limit，详情只投影可见列与归属唯一的脱敏绑定 |
| T2.3 | `services/data_mcp/server.py` | FastMCP 工具注册、验签上下文消费、惰性连接工厂、结构化响应，以及应用 lifespan 关闭时的取消和等待 |
| T2.3 | `services/control_plane/repositories/errors.py`、`services/control_plane/services/governance_service.py` | 共享 `PersistenceNotConfiguredError`，保留原治理服务导入路径 |
| T2.3 | `tests/unit/test_data_mcp_tools_e2e.py` | 控制面签发内部 JWT，经真实 MCP 协议覆盖工具枚举、投影、认证、SQL 决策、缓存、故障与关闭 |
| 文档 | `docs/stages/stage-02-t1-report.md`、`stage-02-t2-report.md`、`stage-02-report.md`（同目录） | 分任务验收数据与本阶段总表 |

## 五个工具的调用契约

除健康检查外，HTTP 请求先经过内部 JWT 中间件。以下工具均从已验签上下文获取身份、trace 与会话；SQL 工具的调用参数只包含查询、请求域和缓存旁路选项。

| 工具 | 参数 | 成功结果与关键约束 |
| --- | --- | --- |
| `inspect_authorized_scope` | 无 | 返回 audience、主体、授权域、最高密级、trace_id 与绑定的 mcp_session_id，可独立于数据库使用 |
| `list_authorized_assets` | `requested_domains=None, query=None, limit=20` | 返回 `assets`。验证每个有效域的 epoch，按活跃域、资产、主体、角色、策略与密级过滤，支持按名称或描述进行不区分大小写的字面搜索。显式空域、越权域或缺少匹配策略均拒绝 |
| `describe_asset_schema` | `asset_id` | 返回 `asset.schema_columns` 与 `bindings`。列按登记顺序投影，去除策略禁读列、超出主体或策略密级的列和 DROP_COLUMN。绑定仅含规范派生表名与下沉脱敏标志；原始来源与列派生表达式不进入投影。缺失、跨域、超密级和无资产授权的响应相同 |
| `get_metric_definition` | `domain_id, metric_code` | 对有效域、epoch、指标活跃状态及密级核验后返回完整 `metric`。包括 SQL 表达式、目标派生表、治理文档 ID、版本、revision、内容哈希与本地引用锚点 |
| `execute_governed_sql` | `sql, requested_domains=None, bypass_cache=False` | 全部委托给 `GovernedSqlExecutionEngine.execute`。响应包含 status、reason_code、trace_id、mcp_session_id、cache_status、decision、result。决策只投影 ID、outcome、retry_class、违反规则、LIMIT、超时与策略摘要。只有 OK 携带列、行、行数、字节截断标志和耗时 |

每个独立 SQL 执行使用独立的已签发 trace；缓存命中也先提交本次决策审计。编译拒绝直接返回 BYPASSED。授权失败统一为 DENIED / AUTHORIZATION_DENIED。初次取快照时缺少有效 epoch 返回 ERROR / INFRASTRUCTURE_OR_EPOCH_FAILURE；执行中的授权跳变返回 DENIED / STALE_AUTHORIZATION_EPOCH。产生决策之前的错误返回空 decision，所有 SQL 错误均返回空 result。

宿主保留 `create_data_mcp_app(auth_config)` 调用方式，也支持按关键字注入 UoW 工厂、只读执行器、缓存和并发配置。每个应用实例复用执行引擎。默认工厂在业务调用时才读取 `CONTROL_PLANE_POSTGRES_DSN` 或 `WAREHOUSE_RO_POSTGRES_DSN`，设置有限连接建立超时并负责关闭连接。缺失时分别返回 PERSISTENCE_UNCONFIGURED 或 WAREHOUSE_UNCONFIGURED。`/healthz` 和已认证的作用域检查仍可用。

## 24 项安全与认证验收

表中的编译器、执行和 HTTP 用例分别位于上述三个 Stage 2 测试文件；JWT 用例位于 `tests/unit/test_jwt_auth_and_mcp.py`。数据库角色初始化契约由 `tests/unit/test_migrations_and_infra_contracts.py` 离线检查。

| 规则 | 强制行为 | 本次随全量门禁通过的验证 |
| --- | --- | --- |
| SEC-01 | 单条 PostgreSQL 查询 | 编译器拒绝堆叠语句；HTTP 验证规则号、终态审计及零数仓调用 |
| SEC-02 | 只读查询根节点，禁止写子树 | DDL、DML 和含数据修改的 CTE 均终止 |
| SEC-03 | 拒绝系统目录及系统表 | 编译器覆盖系统 Schema 和表；HTTP 拒绝 pg_catalog |
| SEC-04 | 限定允许的函数与表达式 | `test_function_filter` 覆盖危险函数、身份探测与自定义函数 |
| SEC-05 | 只允许唯一绑定且获授权的资产 | 拒绝无表查询、未注册表、归属歧义及跨域表；HTTP 验证跨域查询无结果 |
| SEC-06 | 递归鉴权所有物理来源 | 子查询、CTE、JOIN 和集合分支夹带越权表均阻断 |
| SEC-07 | 拒绝递归与 CTE 遮蔽 | 对递归、同层重名、遮蔽受控表或系统表分别断言 |
| SEC-08 | 各子句列级鉴权，安全展开星号 | 覆盖禁读列、超密级列、星号及 COUNT(*)；HTTP 验证目录和详情过滤，SQL 禁读列终止 |
| SEC-09 | 禁止敏感原始 Schema，校验脱敏是否下沉 | HTTP 拒绝 raw_restricted 查询；详情剔除未下沉、指向敏感 Schema 或归属歧义的绑定 |
| SEC-10 | 将适用行谓词以 AND 合并并包裹每个物理表 | 自连接两侧、外层 OR 和非法行谓词验证；跨 RLS 并发结果隔离 |
| SEC-11 | 注入或截顶外层 LIMIT | 编译器验证正整数与封顶；Fake 驱动再按 applied_limit、结果 JSON 字节预算截断 |
| SEC-12 | 阻断 dollar-quoting 与歧义注释 | 验证特殊注释终止，普通注释从规范 SQL 剥离 |
| SEC-13 | 拒绝写表与锁表变体 | SELECT INTO 及四类行锁子句均终止 |
| SEC-14 | warehouse_ro 专用只读事务 | 初始化 SQL 权限契约、执行器事务首句和角色/库名检查；HTTP 验证默认工厂连接回收 |
| SEC-15 | 执行超时与取消 | 角色 5000 ms 配置、事务级超时、Fake 驱动中断与工作线程回收 |
| SEC-16 | 终态不重试且无编译 SQL | HTTP 五类终态输入核对 TERMINAL_BLOCK、retry_class、空结果和零数仓执行 |
| SEC-17 | 预先检查空、控制字符及超长输入 | 编译器测试覆盖纯空白、纯注释、NUL 及最大长度 |
| SEC-18 | 区分可修复错误与高风险解析失败 | 语法错误和错列名分别进入对应修复类别；危险解析失败终止，无原文透传 |
| SEC-19 | 规范 SQL 再解析 | `test_roundtrip_rejects_changed_projection` 验证输出投影变化会阻断；正例复核授权表和 LIMIT |
| SEC-20 | 所有编译决策先审计，审计提交失败即终止 | 验证三种决策、每个共享等待者独立审计、故障短路；HTTP 核对主体、trace、会话、决策与重试类别 |
| AUTH-01 | 验证 Bearer、签名、时效和配置 | 原有 JWT 弱密钥、过期和签名用例；HTTP 调 SQL 缺少 Token 直接 401 |
| AUTH-02 | issuer、audience 与 token_use 必须匹配入口 | 用户 Token 和 RAG MCP Token 直接 403，SQL 工具和审计均未执行 |
| AUTH-03 | 限制演示签发、有效域与密级 | 演示开关与空授权域回归；HTTP 显式空域或越权域拒绝，资产与指标详情对未知及越权返回相同拒绝 |
| AUTH-04 | 内部令牌短效且会话绑定 trace | 控制面签发 DATA_MCP 内部令牌；HTTP 核对 trace_id、mcp_session_id 和审计关联，原有 TTL 验证通过 |

## 并发与停机实测

| 场景 | 结果 |
| --- | --- |
| 50 路同权限冷请求 | 1 次数仓读取、1 次缓存写，穿透率 2%；50 路全部成功，下一次查询 HIT |
| 20 个不同主体、角色和 RLS | 20 个权限摘要、20 次独立执行，跨主体串读 0 次 |
| 查询在飞时改变 epoch、撤回策略、上调密级 | 三组各 20 路，共 60 路全部拒绝；返回 0 行，缓存写入 0 次 |
| 缓存已写入、发布前撤权 | 8 个共享调用方分别复验，全部拒绝并驱逐旧键；旁路执行同样受发布栅栏约束 |
| 全局并发 4、每主体 2 | A 的第 3 路遇到背压时，B 同时取得另外 2 个许可 |
| 100 路执行、固定种子取消其中 50 路 | 50 个底层句柄收到取消，其余 50 路成功；在飞项和单飞槽位归零，100 个全局许可全部归还 |
| 同一应用的 HTTP 查询跨 trace 重查 | MISS 后 HIT 仍为 1 次执行；显式旁路独立执行，epoch 增加后再次 MISS，策略撤回后 DENIED |
| ASGI lifespan 关闭时存在在飞查询 | 停止接纳 SQL，调用 registry.cancel_all()，取消并等待包含快照与审计阶段在内的待处理执行任务。测试在关闭结束时确认 Fake 数仓收到取消且清理完成 |

栅栏以每个调用方最后一次权威快照为判定点。授权状态、缓存写入和网络交付是独立操作。停机期间 MCP 传输通道可能先关闭，客户端可能收到协议级中断；资源结算在应用关闭完成前结束。

## 最终离线验证

在受限沙箱中执行下列命令。已有的本地 pytest 适配器使用 POSIX 管道唤醒 asyncio 事件循环，FastMCP、ASGI 生命周期、JWT 中间件和控制面签发端点均运行实际实现。

```sh
export UV_CACHE_DIR=/tmp/atlasdatahub-t11-uv
export PYTEST_PLUGINS=offline_pipe_loop
export PYTHONPATH=/tmp/atlas-public-gate.3e2gNBSG
make format && make verify
```

| 验收项 | 实际结果 |
| --- | --- |
| ruff format / format --check | 45 个 Python 文件格式通过 |
| ruff check | All checks passed! |
| mypy，项目配置 strict=true | Success: no issues found in 45 source files |
| 架构 AST 检查 | 退出码 0，包含编译器纯导入边界、跨仓隔离与仓储事务门禁 |
| Git 禁入库文件扫描 | 57 个已跟踪路径，0 个禁入项 |
| pytest | Python 3.11.16，收集 221 项，221 passed in 7.36s |

验证采用进程内 Streamable HTTP、内存控制面与缓存、Fake 数仓和 psycopg 连接。真实 PostgreSQL / Redis 的网络时延、数据库权限实配和多副本吞吐需要在集成环境另行测量。单飞与舱壁计数范围为单个引擎实例。
