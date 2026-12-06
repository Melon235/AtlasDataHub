# Stage 3 收口报告

Stage 3 将权限感知血缘接入控制面与 data_mcp，并在控制面开放经过质量核验的影子表发布。离线集成测试使用实际 JWT 验签、FastAPI 和 FastMCP Streamable HTTP。并发测试让真实的 PolicyCompiler、执行引擎和 ShadowSwapService 共用同一控制面存储，验证切换提交前后的纪元栅栏。

## 交付清单

| 任务 | 主要文件 | 交付 |
| --- | --- | --- |
| T3.1 | `services/control_plane/services/lineage_service.py`、`scripts/check_import_boundaries.py`、`tests/unit/test_lineage_service.py` | 从资产、绑定、指标和治理文档构建 NetworkX DAG。检查环路，支持上下游与 1–16 跳遍历及下游影响分析。越权节点保留连通性，使用应用密钥和 trace 生成 HMAC-SHA-256 不透明 ID，同时清理标识、元数据和相邻边的描述。 |
| T3.2 | `services/control_plane/services/shadow_swap_service.py`、`services/warehouse/shadow_swap.py`、控制面 Repository、`tests/unit/test_shadow_swap.py` | 发布前检查脱敏证据、质量阈值、资产与列密级、物理表归属。数仓事务更新表名与 ACL。控制面事务提交绑定、快照、审计与幂等记录，成功发布使域纪元精确 +1。控制面失败可补偿，已提交但回执丢失时先核对持久化结果。 |
| T3.3 血缘装配 | `services/control_plane/services/{governance_service,errors}.py`、`repositories/{protocols,memory,postgres}.py`、`services/data_mcp/{catalog,server}.py` | 两个入口共用只读快照加载逻辑，在一次 UoW 中校验请求域纪元，读取含停用记录的完整拓扑，按入口选择策略并生成可返回的子图。指标仓储默认仍只查询活动记录。 |
| T3.3 控制面装配 | `services/control_plane/api/v1.py`、`services/control_plane/main.py`、`services/control_plane/auth/jwt_auth.py` | 新增三个路由、流水线写角色依赖、请求级写侧配置解析及脱敏错误映射。两端各自持有应用级血缘服务，显式配置与 JWT 相同的密钥时拒绝认证。控制面每次打开 UoW 均独立持有并回收连接。 |
| T3.3 验证 | `tests/unit/test_stage3_e2e_concurrent.py`、既有 MCP 工具清单和治理 API 契约测试 | 新增 15 项，覆盖双入口授权与脱敏、HTTP 写入和重放、故障映射、真实传输链路上的缓存失效、在飞结果拦截及并发资源回收。既有断言同步更新了工具数量和幂等冲突原因码。 |

## 对外接口与权限

| 入口 | 请求与返回 | 授权与失败语义 |
| --- | --- | --- |
| `GET /api/v1/lineage/{asset_id}` | 返回 LineageSubgraph。支持 direction、max_depth、requested_domains、requested_max_clearance 和 X-Trace-Id。 | 非 admin 须命中有效域内的活动资产策略；admin 仍受域、密级及受限原始源约束。未知根与不可见根响应相同。 |
| `GET /api/v1/lineage/{asset_id}/impact` | 返回 LineageImpactReport，列出可见的下游资产、指标，以及脱敏节点数。 | 与血缘查询共用授权边界。环路统一返回 409 LINEAGE_CYCLE_DETECTED，缺失纪元返回 503 INFRASTRUCTURE_OR_EPOCH_FAILURE。 |
| MCP `get_asset_lineage` | 第六个只读工具，接受 asset_id、direction、max_depth、requested_domains。返回血缘子图以及已验签内部令牌绑定的 trace_id、mcp_session_id。 | 包括 admin 在内的全部主体均须命中活动 RBAC。工具不接收自报身份。完整 HTTP 和 MCP 响应均通过敏感名称检查。 |
| `POST /api/v1/swaps/shadow` | 接受原始 JSON 对象和可选 X-Trace-Id，返回实体回执及 X-Idempotent-Replay。 | 只允许 admin、data_steward、pipeline_worker。非法表名和质量失败返回 422 并留下阻断审计。同一 trace 异载荷返回 409 IDEMPOTENCY_CONFLICT。 |

影子表写端只解析 WAREHOUSE_WRITER_POSTGRES_DSN，缺失返回 503 PERSISTENCE_UNCONFIGURED。候选表缺失、锁超时返回 409；执行失败、需要补偿返回 503。普通实体唯一性冲突仍为 409 ENTITY_CONFLICT。data_mcp 继续使用只读执行器，架构门禁拦截它导入数仓写侧适配器。

## 并发与一致性实测

| 场景 | 控制与观测 |
| --- | --- |
| 真实传输链路缓存换代 | MCP 连续执行相同 SQL，控制面通过 HTTP 发布 v2。四次结果依次为 v1 MISS、v1 HIT、v2 MISS、v2 HIT。底层执行 2 次，物理切表 1 次。 |
| 单条查询跨越发布边界 | 查询在 epoch 1 取得 v1 行后暂停。发布 v2 并提交 epoch 2 后释放查询，得到 STALE_AUTHORIZATION_EPOCH，result 为空，缓存写入 0 次。下一条查询 MISS 并返回完整 v2。 |
| 24 路并发持续读取 | 四轮各使 24 个独立查询完成物理读取并持有许可，同时由另一线程发起发布。两轮成功切换覆盖 v1 → v2 → v3，48 个跨纪元在飞查询全部阻断且 0 次写缓存。另两轮分别注入未脱敏数据与空表，门禁拒绝发布，48 个在飞查询全部返回原来的完整 12 行。 |
| 每轮写操作后的缓存与资源 | 每轮另发 24 个热点读，共 96 次 HIT，逐行校验均为已提交代际。观测到 0 空读、0 混代、0 staging 或未脱敏数据、0 旧代缓存脏读。每轮结束 registry 与 Single-Flight 活跃数为 0，全局与主体的 24 个许可全部归还。 |
| T3.2 基线 | T3.2 独立验收中，20 个物理表读线程完成 15,710 次读取，观察到四代完整结果。8 个相同 trace 的并发写只产生 1 次切换与 1 次纪元递增。 |

测试采用同步屏障确定查询已取得哪一代数据，使用不同批次的完整行序列比对输出。以上数字验证内存适配器上的并发协议；PostgreSQL DDL 顺序、权限与锁超时由离线 Fake 驱动覆盖。数仓提交与控制面提交之间仍有跨库补偿窗口。进程在该窗口退出时需要运维核对表与审计，这一边界不由查询缓存消除。

## 离线验收

执行 `make format && make verify`，uv 使用冻结锁文件和离线模式。阶段测试数从 235 增至 288、340，最终增至 **355**。

| 门禁 | 结果 |
| --- | --- |
| Ruff 格式与 lint | 54 个 Python 文件格式通过，lint 零错误 |
| mypy 严格模式 | 检查 54 个源文件，零错误 |
| AST 架构与禁入库检查 | 架构检查通过，70 个已追踪路径中 0 个禁入项 |
| pytest | 沙箱内使用 POSIX 管道唤醒 asyncio，355 passed in 12.63s。随后使用支持本机 socketpair 的默认事件循环复核完整 `make verify`，**355 passed in 12.73s**。 |

本阶段复用既有七表 Schema。T3.1 与 T3.2 的专项用例与失败恢复细节分别记录于 [T3.1 报告](stage-03-t1-report.md) 和 [T3.2 报告](stage-03-t2-report.md)。
