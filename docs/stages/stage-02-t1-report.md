# Stage 2 / T2.1 · PolicyCompiler 验收报告

`make format && make verify` 离线通过，174 项测试全部通过。原有 69 项全部保留，新增 105 项。编译器使用锁文件中的 sqlglot 29.0.1，交付的是 PostgreSQL 编译决策和可追加的审计记录。仓库连接、审计提交和实际执行属于 T2.2。

## 变更文件

| 文件 | 职责 |
| --- | --- |
| `services/data_mcp/policy_compiler.py` | 不可变元数据快照、作用域和列鉴权、谓词改写、二次解析、决策摘要与审计记录构造 |
| `scripts/check_import_boundaries.py` | 对编译器实施 AST 导入白名单，禁止框架、数据库、网络和文件 I/O 模块，也拦截相对导入 |
| `tests/unit/test_policy_compiler.py` | 正向编译、终态阻断、可修复拒绝、二次解析故障注入、审计与架构门禁测试 |
| `docs/stages/stage-02-t1-report.md` | 规则对照、验收结果及执行器接入约定 |

## SEC 验收对照

下表中省略文件名的测试均在 `test_policy_compiler.py`。`test_terminal` 的每组参数同时断言具体规则号、终态、禁止重试、无可执行 SQL，以及空的对外表清单。

| 规则 | 实现与验证范围 | 对应测试 |
| --- | --- | --- |
| SEC-01 | 按 PostgreSQL 词法识别分号，检查解析语句数，允许单一结尾分号 | `test_terminal`、`test_allowed` |
| SEC-02 | 只读查询根节点和正向 AST 语法集合，遍历子树拒绝写操作，包括数据修改 CTE | `test_terminal` |
| SEC-03 | 逐表检查系统 Schema、临时 Schema 和系统表名称 | `test_terminal` |
| SEC-04 | 仅放行支持的标量表达式及分析聚合，拒绝危险内置函数、身份查询、自定义函数和表函数 | `test_function_filter`、`test_allowed` |
| SEC-05 | 验证域、有效 epoch、唯一绑定、活跃资产、主体与策略密级，至少引用一张授权物理表 | `test_terminal`、`test_incomplete_metadata`、`test_snapshot_scope_digest_and_hash` |
| SEC-06 | 按词法作用域区分物理表和 CTE，递归覆盖 JOIN、相关子查询和集合运算；对照全部表节点防止漏检 | `test_terminal`、`test_allowed` |
| SEC-07 | 禁止递归 CTE、同层重名、遮蔽注册表和系统表名称 | `test_terminal` |
| SEC-08 | 按登记 schema 解析列，核验各查询子句的列引用。安全星号按登记顺序展开，部分授权或无列元数据时阻断，保留 COUNT(*) | `test_terminal`、`test_allowed`、`test_column_policy_cap_even_when_principal_can_read_restricted`、`test_count_with_undeclared_columns_and_schema_pinning` |
| SEC-09 | 禁止原始敏感 Schema，逐个核对绑定的物理表名、资产、域与下沉脱敏标志 | `test_terminal`、`test_incomplete_metadata` |
| SEC-10 | 独立解析受控谓词，按表引用分别注入过滤和允许列投影，自连接两侧均受约束 | `test_rls_before_join_and_outer_disjunction`、`test_invalid_rls` |
| SEC-11 | 注入或截顶最外层 LIMIT，拒绝零、负数、表达式和 ALL，保留小于上限的显式值 | `test_allowed`、`test_terminal`、`test_snapshot_scope_digest_and_hash`、`test_rls_before_join_and_outer_disjunction` |
| SEC-12 | 阻断 dollar-quoting、特殊注释指令，规范生成时去除普通注释 | `test_terminal`、`test_allowed` |
| SEC-13 | 在全树检测 INTO 和四种行锁子句 | `test_terminal` |
| SEC-14 | 沿用 `deploy/init-db.sql` 中的 `warehouse_ro` 只读角色、跨库 CONNECT 限制和原始 Schema 权限隔离 | 原有 `test_init_db_sql_enforces_four_databases_extensions_and_warehouse_ro` 校验初始化 SQL，实际会话由 T2.2 建立 |
| SEC-15 | 决策携带 100–5000 ms 超时，默认 5000 ms。数据库角色自带 5000 ms 硬上限 | 同一基础设施测试校验角色超时配置；本次未启动数据库测量取消时延 |
| SEC-16 | 每个终态决策固定为 TERMINAL_BLOCK，剥离 SQL，无修复预算；冻结契约校验结果组合 | `test_terminal`、`test_repair`、原有契约测试 |
| SEC-17 | 进入解析器前检查空白、长度和不可打印字符，词法阶段拦截纯注释 | `test_terminal` |
| SEC-18 | 高危解析失败终止，纯语法错误和未知列分别返回对应可修复类别，两者均无 SQL | `test_terminal`、`test_repair` |
| SEC-19 | 对生成文本再次进行 PostgreSQL 解析。核对完整 AST、只读语法、授权物理表及出现次数、外层行数上限、剩余星号位置 | `test_roundtrip_rejects_changed_projection` 在生成端修改投影，验证整单阻断；`test_allowed` 检查正例 |
| SEC-20 | 为三种决策构造冻结的 `AuditTraceRecord`，校验 trace、主体和策略摘要一致性，绑定 MCP 会话，保留 outcome 与 retry_class | `test_decision_audit_for_each_outcome`；持久化接入见下文 |

## 作用域、列权限与行过滤

构造 `PolicyCompilationContext` 时校验非空有效域属于已验签主体，且每个域都有严格正整数 epoch。索引复制后只读，快照更新副本重新校验。匹配主体支持 principal_id、角色名和 `role:<角色>`。策略必须活跃、同域、包含该资产，且允许资产密级。

同一资产的适用策略按策略 ID 和谓词文本排序。禁读列取并集；列密级同时受主体及每条适用策略约束；物理剔除列亦不可读。每条行谓词必须独立通过单语句、受限表达式和本表列名检查，随后用括号及 AND 合并。没有行谓词的另一条授权不会放宽已有行限制。

每处物理表读取均改写成保留原别名的子查询，只投影获准列；有 RLS 的包裹层包含 WHERE 和 OFFSET 0，过滤保持在物理表读取层。外层 OR 与 JOIN 条件仍处于调用方查询层。即使无可读列，COUNT(*) 仍可通过内部常量投影统计获准行。

表名在输出中固定为带 Schema 的物理名称。短表名必须唯一；目录中仅登记短名时按 `derived` 解析。当前支持常规小写物理标识符、显式 JOIN ON、CTE、关联查询和集合运算。自然连接、USING、位置式表列重命名、未收录函数或扩展语法均拒绝。列数据类型的完整 PostgreSQL 运行时语义不属于离线 AST 鉴权。

## 离线实测

默认沙箱禁止 asyncio 跨线程唤醒所需的本地 socketpair 发送，申请独立断网命名空间时自动审批超时。实测使用同一沙箱和本机已有的测试适配器，将事件循环的唤醒通道换成本地 POSIX 管道。所有测试由仓库原有 `make verify` 入口收集，无测试跳过，无 Docker、网络服务或外部密钥依赖。

```sh
export UV_CACHE_DIR=/tmp/atlasdatahub-t11-uv
export PYTEST_PLUGINS=offline_pipe_loop
export PYTHONPATH=/tmp/atlas-public-gate.3e2gNBSG
make format && make verify
```

| 实际门禁 | 结果 |
| --- | --- |
| ruff format / format --check | 39 个文件格式正确 |
| ruff check | All checks passed! |
| mypy，项目配置 strict=true | Success: no issues found in 39 source files |
| 导入与事务 AST 门禁 | 退出码 0 |
| Git 禁入库产物门禁 | 已跟踪的 57 个路径中 0 个禁入项 |
| pytest | Python 3.11.16，收集 174 项，174 passed in 3.92s |

## T2.2 接入约定

1. 宿主从已验签 MCP 上下文和同一控制面快照组装编译输入，使用仓储返回的真实 epoch。将用户 SQL 交给 `PolicyCompiler.compile`，只在返回 ALLOW 时向只读执行器传入 `decision.compiled_sql`。
2. 三类结果均调用 `build_sql_decision_audit(decision, context, created_at=...)`，将记录交给控制面 UoW 追加并提交。审计构造或提交失败须终止；终态拒绝直接结束查询分支。宿主负责提供已绑定的合法 trace ID 和可信时间。
3. 以 `decision.policy_digest` 和 `compute_canonical_sql_hash(decision.compiled_sql)` 共同隔离缓存及 Single-Flight。策略摘要覆盖主体、租户、角色、密级、有效域的 epoch 与命中策略。授权变化后重新取得快照，编译和鉴权先于任何缓存命中。
4. 执行器以 `warehouse_ro` 开启只读事务，落实决策中的超时和行数上限。数据库取消、权限错误及审计写入失败须显式返回错误。本任务的离线结果未验证真实数据库连接、查询计划或负载下的超时行为。
