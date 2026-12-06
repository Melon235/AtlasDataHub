# Stage 1 收口报告 · 控制面治理

2026-12-06，T1.1 与 T1.2 通过离线验收。控制面已能从已验签的用户身份出发，在限定业务域与密级内查询七张治理表，并将获准的治理写入、纪元更新和可信审计作为一个事务提交。共交付 19 个版本化端点，最终门禁为 **53 passed**。

## 实现与职责

| 交付 | 实现位置 | 职责 |
| --- | --- | --- |
| T1.1 持久层契约 | `services/control_plane/repositories/{errors,protocols}.py` | 七表读写协议、显式提交与回滚、缺失实体、冲突、无效纪元和事务状态错误 |
| T1.1 两套后端 | `repositories/{postgres,uow,memory,governance}.py`，位于 `services/control_plane/` | PostgreSQL 参数化 SQL、JSONB、可串行化外层事务和治理保存点；内存隔离快照、唯一键与外键检查、并发写冲突和原子发布 |
| T1.2 仓储查询扩展 | `services/control_plane/repositories/{protocols,postgres,memory}.py` | 管理员按域查询策略；按域筛选质量历史和审计后再排序、限量。既有调用方式继续可用 |
| T1.2 治理服务 | `services/control_plane/services/governance_service.py` | 作用域与角色检查、源实体和目标实体授权、服务端审计、事务编排及类型化响应 |
| T1.2 HTTP 与装配 | `services/control_plane/api/v1.py`、`services/control_plane/main.py` | 用户 Bearer 验证、请求收窄、主键校验、错误映射与惰性持久层装配 |
| 门禁与测试 | `scripts/check_import_boundaries.py`、`tests/unit/test_repositories_uow.py`、`tests/unit/test_governance_api.py` | 静态分层约束、两套仓储行为、HTTP 鉴权、全链路治理与故障回滚 |

T1.1 的七张表为 `domains`、`data_assets`、`asset_bindings`、`semantic_metrics`、`rbac_policies`、`asset_quality_snapshots`、`audit_traces`。其中快照与审计仅追加。仓储的事务细节及首轮 39 项测试结果见 [T1.1 报告](stage-01-t1-report.md)。

## HTTP 接口

下表路径统一以 `/api/v1` 开头。读接口直接返回实体、数组或 epoch 字典。写接口接收对应冻结 DTO，返回 `{"entity": ..., "trace_id": "..."}`。PUT 路径主键必须等于 DTO 主键。可重复传入 `requested_domains`，例如 `?requested_domains=finance&requested_domains=hr`。省略该参数使用令牌授权域；显式空值 `?requested_domains=` 返回 403。

| 资源 | GET | 写入 | 查询语义 |
| --- | --- | --- | --- |
| 业务域 | `/domains`、`/domains/epochs` | `PUT /domains/{domain_id}` | `active_only` 控制域列表；批量 epoch 任一缺失即拒绝整批 |
| 资产 | `/assets`、`/assets/search?q=...`、`/assets/{asset_id}` | `PUT /assets/{asset_id}` | 域与最高密级共同约束；目录搜索仅返回活跃资产，默认 20 条 |
| 绑定 | `/bindings` | `PUT /bindings/{binding_id}` | 可传 `asset_id`；域列表同样过滤不可见资产的绑定 |
| 指标 | `/metrics`、`/metrics/{domain_id}/{metric_code}` | `PUT /metrics/{metric_id}` | 范围查询返回活跃指标；域内编码唯一，单条查询核验密级 |
| 策略 | `/policies` | `PUT /policies/{policy_id}` | 支持 `active_only`；admin 查看域内策略，其他主体按自身 ID、角色名和 `role:<角色>` 精确匹配 |
| 质量 | `/quality/{asset_id}`、`/quality/{asset_id}/latest` | `POST /quality` | 先核验当前资产，再按快照采集域筛选历史。默认返回最近 20 条 |
| 审计 | `/audit`、`/audit/{trace_id}` | 由服务端随治理写入追加 | 默认最近 50 条。普通主体仅查本人记录，admin 可跨主体查询；记录中的域必须在本次作用域内 |

## 授权与事务不变量

1. 所有端点复用控制面用户令牌校验。缺失或非法 Bearer 返回 401；内部 MCP 令牌的 audience 或 token use 不符时返回 403。服务层与 HTTP 层均检查写角色 `admin` 或 `data_steward`。
2. `Principal.resolve_effective_domains` 拒绝显式空域或越权域；`clearance.cap_at` 将请求密级截顶至签名密级。读请求在同一 UoW 中验证有效域的 epoch，再读取数据。通过无域主键查询资产或审计时，未知与不可见记录使用相同的 403 响应。
3. 写入检查目标域、实体密级及已有实体归属；绑定和质量快照还要核验所属资产。跨域移动必须同时获准访问旧域与目标域，审计记录涵盖两者。历史快照保留采集域；只拥有新域权限的用户不会看到旧域快照。管理员审计也受域边界限制；缺少有效域归属的历史审计记录不经此 API 展示。
4. 新域允许在已有签名授权范围内以 epoch 1 建立。后续实质变更和质量追加在事务内递增受影响域 epoch。服务复用 T1.1 已完成的递增，对尚未递增的变更域补一次。已存在域的 epoch 以仓储值为准。跨域资产及绑定更新、原域和目标域各一次递增、审计追加与返回实体的读取均在显式提交前完成。
5. 写请求接受可选 `X-Trace-Id`，限定 8 至 96 位 ASCII 字母、数字、下划线或连字符；省略时生成 UUID 十六进制串。主体、受影响域、操作、UTC 时间、`mcp_session_id = mcp_{trace_id}` 及 `web_invoked = false` 均由服务构造。重复 trace ID 触发冲突并回滚整笔写入。客户端应在重试前通过审计接口核对原事务。
6. `create_control_plane_app(auth_config)` 保留既有调用方式。测试可注入 UoW 工厂；默认按治理请求解析 `CONTROL_PLANE_POSTGRES_DSN`，以 `autocommit=False` 连接。UoW 管理事务，请求资源栈负责关闭连接。未配置 DSN 时，治理端点返回 503；应用导入、健康检查与原认证端点可独立工作。

| HTTP | 原因码 |
| --- | --- |
| 400 / 422 | `INVALID_SCOPE`（含主键失配或不合法 trace）；`INVALID_REQUEST`（请求结构验证） |
| 401 / 403 | `UNAUTHENTICATED`；`AUTHORIZATION_DENIED` |
| 404 / 409 | `ENTITY_NOT_FOUND`；`ENTITY_CONFLICT` |
| 503 | `INFRASTRUCTURE_OR_EPOCH_FAILURE`、`PERSISTENCE_UNCONFIGURED`、`PERSISTENCE_FAILURE` |

治理错误响应只暴露状态和原因码。驱动异常、SQL 原文以及请求体验证失败时的原始输入不进入治理错误响应。

## 静态门禁与离线验收

AST 门禁覆盖跨仓与外部搜索包导入、生产代码导入测试包、冻结契约层导入 I/O 依赖、迁移导入运行时模块，以及仓储调用 `.commit()` 或 `.rollback()`。事务控制例外限于 `uow.py` 与 `memory.py` 的指定 UoW 类。T1.2 将治理服务目录加入框架与 I/O 导入检查，覆盖 FastAPI、Starlette、Uvicorn、psycopg、连接池、SQLAlchemy、Alembic 和 HTTP 客户端。临时目录负例验证了 FastAPI 和 psycopg 导入会被拦截。

最终执行命令如下。独立网络命名空间隔离公网，保留 TestClient 所需的进程内通信。Makefile 的各个目标均通过 `UV_OFFLINE=1 uv run --frozen --offline` 执行。

```sh
unshare --user --map-root-user --net env UV_CACHE_DIR=/tmp/atlasdatahub-t11-uv sh -c 'make format && make verify'
```

| 验收项 | 实测结果 |
| --- | --- |
| Ruff format 与 format --check | 33 个文件符合格式 |
| Ruff check | All checks passed! |
| mypy，项目配置 `strict = true` | 33 个源文件，0 个问题 |
| architecture-check | 退出码 0，0 个违规 |
| pytest | **53 passed in 2.29s**，完整门禁退出码 0 |

53 项包含冻结契约 7 项、JWT/MCP 5 项、迁移与基础设施 4 项、T1.1 仓储与 UoW 23 项、T1.2 治理 API 14 项。HTTP 测试使用真实验签、内存事务与 TestClient，另用 Fake psycopg 连接验证默认装配、惰性连接、读取成功及驱动失败时的关闭。验收无需 Docker、外部服务或模型密钥。真实 PostgreSQL 并发锁行为、执行计划和部署连接配置仍属于集成验证范围。

## Stage 2 PolicyCompiler 接口约定

- 从已验签 Principal 取得有效域与密级，在单一控制面 UoW 内读取 `domains.get_domain_epochs`、`rbac_policies.list_for_principals` 及资产元数据。缺失 epoch 或无匹配授权策略须显式拒绝。缓存键必须区分主体权限、有效范围和域纪元。
- 对 AST 识别的每张物理表调用 `asset_bindings.find_by_derived_table`，该接口可能返回多个候选。核验绑定域与资产域一致、资产活跃、密级获准、`masking_pushed_down` 已验证及候选归属明确，再使用字段规则、禁读列和行过滤策略编译查询。
- SQL 解析、鉴权、LIMIT 注入和终态阻断由 Stage 2 的纯编译逻辑承担；编译器通过传入的元数据工作。只有允许的编译结果才能交给严格只读的 warehouse 执行器。`TERMINAL_BLOCK` 写审计且重试预算为 0。
- 指标按域与编码读取，保留治理文档 revision、content hash 和本地引用锚点，供后续经受控 MCP 会话取得本地证据后比对。
