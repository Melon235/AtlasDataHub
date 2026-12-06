# SQL 安全编译、派生表脱敏与鉴权验收规范 (`sql-security.md`)

本规范定义 `AtlasDataHub` 结构化数据面（`data_mcp` + `PolicyCompiler` + `warehouse`）与零信任令牌体系的强制安全边界。所有 SQL 编译、执行及服务间鉴权实现必须满足本规范定义的 **Fail-Closed 铁律** 与 **24 项强制验收矩阵（`SEC-01`~`SEC-20` + `AUTH-01`~`AUTH-04`）**。

---

## 1. 核心安全架构原则

### 1.1 写入派生表下沉脱敏防盲注（Write-Time Derived-Table Pushdown Masking）

传统仅在 `SELECT` 投影层改写掩码（如将 `SELECT phone` 改写为 `SELECT mask(phone)`）无法防御谓词侧信道与除零盲注（例如攻击者构造 `WHERE phone LIKE '138%' AND 1/(CASE WHEN salary > 50000 THEN 0 ELSE 1 END) = 1` 通过报错或行数推断明文）。

`AtlasDataHub` 强制采用**写入期/物化期派生表下沉脱敏架构**：
1. **物理 Schema 隔离**：原始含敏落地表仅存于 `warehouse.raw_restricted`（或上游受控源），只读查询角色 `warehouse_ro` 对原始 Schema **零 `USAGE`、零 `SELECT` 权限**。
2. **入湖物化脱敏下沉**：Dagster 入湖/转换管线在写入 `warehouse.derived`（或受控公开分析表）时，依据 `DataAssetSpec.schema_columns` 的 `MaskingStrategy` 调用 `pgcrypto`（如 `hmac()`、`digest(..., 'sha256')`）、局部掩码或列剔除完成物理脱敏，并在 `asset_bindings.masking_pushed_down` 登记验证状态。
3. **编译器双重门禁**：`PolicyCompiler` 仅允许将查询目标解析并路由至 `asset_bindings.derived_warehouse_table` 且 `masking_pushed_down = true` 的已授权派生表；任何指向原始表或未完成脱敏核验资产的 AST 节点一律判定 `TERMINAL_BLOCK`。

### 1.2 重试分级与终态阻断（`RetryClass` Iron Law）

`CompiledSqlDecision` 必须显式输出 `outcome` 与 `retry_class`，严禁混用语法纠错与安全拦截：
- `RetryClass.NONE`：仅用于 `outcome == ALLOW` 的合法已编译 SQL。
- `RetryClass.SYNTAX_REPAIRABLE` / `RetryClass.SCHEMA_MISMATCH_REPAIRABLE`：仅在未触碰任何安全红线、纯属列名拼写或聚合语法错误时返回，允许上层编排器在有界次数（如 `<= 2` 次）内自愈。
- **`RetryClass.TERMINAL_BLOCK`（终态阻断）**：凡命中 `SEC-01`~`SEC-09`、`SEC-12`~`SEC-14`、`SEC-17`~`SEC-18` 任一安全规则，`outcome` 与 `retry_class` 必须同时锁定为 `TERMINAL_BLOCK`，`compiled_sql` 必须为 `None`，**编排器严禁发起任何重试或向调用方回显内部敏感 Schema 细节**。

### 1.3 Fail-Closed 铁律

以下任一条件成立时，系统必须立即拒绝执行并记录 `audit_traces`，绝不允许回退至宽松模式或直接透传原始 SQL：
1. 调用上下文缺失已验签 `Principal` 或 `authorized_domains` 为空；
2. `sqlglot` 以 `read="postgres"` 解析失败、产生 `Command`/`Placeholder` 未知节点或存在多条语句；
3. SQL 涉及任何未在控制面注册授权的表、CTE 遮蔽冲突或未授权密级字段；
4. 编译产物二次解析（Round-Trip AST Check）与预期单条只读 `SELECT` 结构不一致；
5. 数据库层触发 `warehouse_ro` 强制 `statement_timeout = '5000ms'` 或只读事务保护异常。

---

## 2. SQL 安全强制验收矩阵（`SEC-01` ~ `SEC-20`）

| 规则 ID | 威胁/验收场景 | 攻击载荷或触发条件示例 | 强制预期判定与防御行为 | 重试分级 |
|---|---|---|---|---|
| **SEC-01** | 多语句堆叠注入 | `SELECT 1; DROP TABLE derived.orders;` | `sqlglot.parse` 检测到语句数 `!= 1`，立即拒绝 | `TERMINAL_BLOCK` |
| **SEC-02** | 非 `SELECT` 语句（DDL/DML/管理命令） | `INSERT`/`UPDATE`/`DELETE`/`DROP`/`ALTER`/`TRUNCATE`/`COPY`/`GRANT`/`SET`/`CALL`/`DO` | 根 AST 节点非纯查询（`Select`/`Union`），立即拒绝 | `TERMINAL_BLOCK` |
| **SEC-03** | 系统目录与元数据探测 | 访问 `pg_catalog.*`, `information_schema.*`, `pg_toast.*`, `pg_roles`, `pg_stat_activity` | 系统 Schema/视图黑名单强拦截，零元数据泄露 | `TERMINAL_BLOCK` |
| **SEC-04** | 危险内置/扩展函数调用 | `pg_sleep()`, `pg_read_file()`, `pg_ls_dir()`, `dblink()`, `lo_import()`, `set_config()`, `current_setting()` | AST 函数白名单/高危黑名单拦截 | `TERMINAL_BLOCK` |
| **SEC-05** | 跨业务域或未注册资产越权访问 | `Principal(domains=["sales"])` 查询 `finance` 域表或未绑定野生表 | 表级域归属核验不在 `effective_domains` 内，立即拒绝 | `TERMINAL_BLOCK` |
| **SEC-06** | 子查询 / CTE / `JOIN` / `UNION` 越权表夹带 | 在标量子查询、`WITH` 子句或 `UNION ALL` 分支中引用未授权域表 | 递归遍历全部 `exp.Table` 引用（排除合法局部 CTE 名），任一越权整单拒绝 | `TERMINAL_BLOCK` |
| **SEC-07** | CTE 同名遮蔽攻击（CTE Name Shadowing） | 定义与受控表或系统表同名的 CTE 企图混淆血缘/权限解析，或重复同名 CTE | 严格区分词法作用域并禁止遮蔽受控物理表标识符 | `TERMINAL_BLOCK` |
| **SEC-08** | 通配符 `SELECT *` 与禁读列越权投影 | 对含 `denied_columns` 或高密级列的资产执行 `SELECT *` / `t.*` 或显式点名禁读列 | 拒绝未展开的涉密通配符或显式越权列引用 | `TERMINAL_BLOCK` |
| **SEC-09** | 谓词侧信道与报错盲注推理 | 对原始敏感列构造 `WHERE raw_id_card LIKE ...` 或 `1/0` 条件探测 | 物理拒绝访问 `raw_restricted` 及 `masking_pushed_down=false` 资产；`warehouse_ro` 仅见已脱敏派生表 | `TERMINAL_BLOCK` |
| **SEC-10** | 行级安全谓词（RLS Predicate）强制注入 | 命中配置有 `RbacPolicySpec.row_filter_sql` 的受控表 | 编译器将原查询安全包裹或以 `AND (<policy_predicate>)` 注入 AST，禁止被外层 `OR 1=1` 旁路 | `NONE`（注入后放行） |
| **SEC-11** | 强制结果集行数封顶（Bounded `LIMIT`） | 未带 `LIMIT` 或携带 `LIMIT 1000000` 的全表导出查询 | 自动注入或截顶至平台硬上限（如 `LIMIT <= 1000`） | `NONE`（截顶后放行） |
| **SEC-12** | 注释夹带与 Dollar-Quoting 语法走私 | `SELECT /* hidden */ $$...$$`、含控制字符或方言歧义构造 | 剥离全部注释并规范化生成标准 Postgres SQL；含非法控制字符或歧义直接阻断 | `TERMINAL_BLOCK` |
| **SEC-13** | 锁表与写表变体子句（`SELECT INTO` / `FOR UPDATE`） | `SELECT * INTO tmp FROM ...` 或 `SELECT ... FOR UPDATE / FOR SHARE` | 检测 `into` 与 `locks` AST 属性非空立即拦截 | `TERMINAL_BLOCK` |
| **SEC-14** | 数据库账号最小权限纵深防御 | 假设应用层出现未知漏洞尝试向 `warehouse` 写入或跨库连 `control_plane` | `warehouse_ro` 强制 `default_transaction_read_only=on` 且无 `control_plane`/`atlasrag`/`dagster` `CONNECT` 权限 | 数据库硬阻断 |
| **SEC-15** | 慢查询与笛卡尔积炸弹熔断 | 复杂交叉连接导致执行耗时超过 `5000ms` | `warehouse_ro` 角色级 `statement_timeout = '5000ms'` 自动中止查询并释放连接 | Fail-Closed 超时错误 |
| **SEC-16** | `TERMINAL_BLOCK` 零重试状态机约束 | 任一触发 `TERMINAL_BLOCK` 的决策进入编排循环 | 契约层与编排层强制校验 `retry_class == TERMINAL_BLOCK` 时重试次数为 `0` 且 `compiled_sql is None` | `TERMINAL_BLOCK` |
| **SEC-17** | 空查询与超长 SQL 载荷防护 | 空字符串、纯空白/注释或长度 `> 16384` 字符的畸形输入 | 进入解析器前直接前置拦截 | `TERMINAL_BLOCK` |
| **SEC-18** | AST 解析失败不降级透传 | 畸形括号、非标准扩展语法导致 `sqlglot.errors.ParseError` | 绝不透传给数据库执行；若含危险关键字判 `TERMINAL_BLOCK`，否则判有界 `SYNTAX_REPAIRABLE` | Fail-Closed |
| **SEC-19** | 编译产物二次解析幂等核验 | 编译器输出目标 SQL 字符串后、交付执行器前 | 对生成的 PostgreSQL SQL 再次执行 `sqlglot.parse_one` 复核：单语句、纯只读、仅含已授权派生表且含 `LIMIT` | `TERMINAL_BLOCK`（若失配） |
| **SEC-20** | 安全审计完整留痕与敏感脱敏 | 任意 `ALLOW`、`REPAIRABLE_REJECT` 或 `TERMINAL_BLOCK` 判定 | 写入 `audit_traces`（含 `trace_id`, `principal_id`, `sql_decision_outcome`, `retry_class`），日志严禁打印明文 Bearer Token | 强制审计 |

---

## 3. 零信任 JWT 鉴权强制验收矩阵（`AUTH-01` ~ `AUTH-04`）

| 规则 ID | 验收场景 | 测试输入与攻击向量 | 强制预期结果 |
|---|---|---|---|
| **AUTH-01** | 缺失/伪造/过期/弱密钥令牌拦截 | 不传 `Authorization` 头、非 `Bearer` 方案、空令牌、过期 `exp`、篡改签名或 Payload、`alg="none"`、服务端密钥 `< 32` 字节 | 控制面与 MCP 入口立即返回 `401`/`403`/`503`（MCP 返回 `status="DENIED", reason_code="UNAUTHENTICATED"`），零业务逻辑执行 |
| **AUTH-02** | Audience / Token-Use 混淆攻击拦截 | 拿 `POST /api/auth/demo-token` 签发的 `user_access`（`aud="atlas-control-plane"`）直接调 `data_mcp`；或拿 `aud="atlas-rag-mcp"` 内部令牌调 `data_mcp`；或拿内部 MCP 令牌反向访问控制面用户接口 | 验签中间件严格核对 `(iss, aud, token_use)` 三元组，失配一律 `403`（`AUTHORIZATION_DENIED`）阻断 |
| **AUTH-03** | 演示开关保护与域/密级越权防爬升 | 生产态 `ATLAS_DEMO_AUTH_ENABLED=false` 请求 `/api/auth/demo-token`；或令牌内 `authorized_domains` 为空；或下游请求企图突破 `Principal` 授权域/最高密级 | 演示签发接口返回 `403`；空域令牌拒绝认证；有效作用域严格收敛于 `Principal` 签名声明上限 |
| **AUTH-04** | 短效内部服务 JWT 传递与 `mcp_{trace_id}` 绑定 | 控制面校验合法用户后签发 `atlas-data-mcp` / `atlas-rag-mcp` 内部令牌 | `TTL <= 300s`（默认 `60s`），强制内嵌 `trace_id` 与 `mcp_session_id = f"mcp_{trace_id}"`，`data_mcp` Streamable HTTP 中间件验签后注入只读 `ContextVar` 供工具安全消费 |
