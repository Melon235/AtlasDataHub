# Stage 1 / T1.1 控制面仓储与事务边界

2026-12-06 验收通过。七张控制面表均已提供 PostgreSQL 和事务级内存实现。离线门禁共收集 39 个测试，全部通过，其中 23 个属于本次仓储、事务与架构门禁测试。

## 变更文件

| 文件 | 职责 |
| --- | --- |
| `services/control_plane/repositories/__init__.py` | 声明独立持久层包。 |
| `services/control_plane/repositories/errors.py` | 定义持久层基类错误，以及实体缺失、冲突、纪元缺失和事务状态错误。 |
| `services/control_plane/repositories/protocols.py` | 定义七表 Repository 和同步上下文管理器 UoW 的类型契约。 |
| `services/control_plane/repositories/governance.py` | 统一治理写入口，识别受影响域，校验纪元、查询范围和审计关联，并编排保存点内的变更。 |
| `services/control_plane/repositories/postgres.py` | 实现七表 SQL、冻结 DTO 与行映射、JSONB 参数适配，以及 psycopg 异常转换。 |
| `services/control_plane/repositories/uow.py` | 在借入的连接上管理 PostgreSQL 外层事务和仓储句柄生命周期。 |
| `services/control_plane/repositories/memory.py` | 实现事务快照、唯一键和外键检查、治理保存点、并发冲突检测与原子发布。 |
| `scripts/check_import_boundaries.py` | 在现有导入检查基础上增加仓储事务调用检查。 |
| `tests/unit/test_repositories_uow.py` | 覆盖内存可见性与约束、治理失败回滚、驱动调用契约及静态门禁正反例。 |
| `docs/stages/stage-01-t1-report.md` | 记录本次交付、验收证据与后续接入约定。 |

## 七表读写契约

| UoW 属性 | 支持的操作与边界 |
| --- | --- |
| `domains` | 创建、按主键更新或插入、读取、列举、单域递增和批量读取 epoch。更新现有域保留已存的 epoch 与创建时间。任一请求域缺失或 epoch 无效时，整批读取抛出 `MissingDomainEpochError`。 |
| `data_assets` | 创建、更新、读取、按域和最高密级列举、目录搜索。搜索只返回活跃资产；PostgreSQL 使用与迁移 GIN 索引相同的拼接表达式进行 `ILIKE` 匹配，将授权域、允许密级、字面搜索模式和条数分别绑定为参数。 |
| `asset_bindings` | 创建、更新、读取，按资产、域或派生表查找。派生表索引允许多条记录，查找返回全部候选及各自的域、资产与脱敏标志。写入绑定校验资产与域的归属。 |
| `semantic_metrics` | 创建、更新、按 ID 或域内编码读取，按域及密级列举活跃指标。保留指标 SQL、治理文档修订、内容哈希与引用锚点。 |
| `rbac_policies` | 创建、更新、读取，按主体匹配值与域的交集精确列举，支持包含停用策略。允许资产与禁读列以 JSONB 数组写入。 |
| `asset_quality_snapshots` | 追加、按资产取最新、按检查时间倒序限量查询。同一时间以快照 ID 排序，重复主键拒绝写入。 |
| `audit_traces` | 追加、按 trace ID 读取、按主体或全局列出最近记录。写入检查会话与 trace 的绑定，重复 trace ID 抛出 `EntityConflictError`。 |

单条查询缺失抛出 `EntityNotFoundError`。集合查询返回匹配项，空授权域不会扩大查询范围。两种实现均约束域内资产名和指标编码的唯一性。PostgreSQL 只投影冻结 DTO 的列；迁移中额外的 JSONB 元数据列使用数据库默认值，更新语句保留已有元数据。

## 事务与治理变更

- 每个 PostgreSQL UoW 使用一条空闲、关闭自动提交的控制面连接，以 `SERIALIZABLE` 隔离级别开启事务。仓储通过绑定于本次进入的句柄执行 SQL。显式 `commit()` 完成外层提交；提前退出、发生异常或未提交时回滚活动事务。已中止的事务不能被报告为提交成功。连接所有权保留在调用方。
- 内存 UoW 进入时复制已发布状态。写事务提交时，在锁内核对基础快照并发布完整新状态。其他写事务已发布时，旧写事务抛出 `EntityConflictError`，保留先前提交。该策略按整个存储检测冲突，写入不同表也可能发生冲突。回滚、提交或退出后，旧仓储句柄均失效。
- `create` 与 `upsert` 共用治理写入口。创建或变更指标、策略，迁移资产，以及调整已有资产的密级、字段规则或启用状态时，调用方须通过 `audit=` 传入 `AuditTraceRecord`。调整域的默认密级、启用状态或修改已有绑定也走这条路径。新建普通域、资产和绑定支持直接创建。
- 例如，`uow.data_assets.upsert(moved_asset, audit=record)` 在同一外层事务内更新资产和绑定，并按域 ID 稳定排序，对原域和目标域各执行一次原子加一，最后追加审计。质量快照保留采集时的域。治理操作使用保存点；即使调用方捕获重复审计等异常，后续提交也不会发布该次操作的部分结果。
- PostgreSQL 更新前锁定已存在的记录，以锁定的旧归属计算受影响域。查无此键时执行普通插入，并发创建冲突会显式失败。纪元递增使用单条 `UPDATE ... RETURNING domain_epoch`，批量读取逐个核对请求域。驱动的唯一键、外键、序列化冲突及超时均转换为持久层错误并保留异常原因。

## 静态架构门禁

检查器递归扫描 `services/control_plane/repositories/` 下 Python 文件的 AST，定位属性名为 `commit` 或 `rollback` 的调用，并报告相对路径和行号。事务模块 `uow.py` 和 `memory.py` 顶层的 `InMemoryControlPlaneUnitOfWork` 类拥有事务控制权限。测试在临时项目中同时覆盖允许的 UoW 调用、普通 SQL 调用、PostgreSQL 仓储中的违规提交和回滚，以及内存仓储类中的违规提交。

## 离线验证

默认执行沙箱拒绝本地 `socketpair.send`，已有 FastAPI `TestClient` 在线程唤醒处阻塞。最终验收在独立断网命名空间内执行，允许进程内通信。使用锁定依赖、本地虚拟环境和临时 uv 缓存，全程无需 Docker、外部服务或模型密钥。

```sh
unshare --user --map-root-user --net env UV_CACHE_DIR=/tmp/atlasdatahub-t11-uv sh -c 'make format && make verify'
```

Makefile 对下列每一步使用 `UV_OFFLINE=1 uv run --frozen --offline`。最终命令退出码为 0。

| 步骤 | 实际执行内容 | 最终结果 |
| --- | --- | --- |
| 格式化 | `ruff format services migrations scripts tests` | 28 个文件均已符合格式 |
| 格式检查 | `ruff format --check services migrations scripts tests` | 28 个文件通过 |
| 静态检查 | `ruff check services migrations scripts tests` | All checks passed! |
| 严格类型检查 | `mypy services migrations scripts tests`，项目配置启用 `strict = true` | 28 个源文件，0 个问题 |
| 架构检查 | `python scripts/check_import_boundaries.py` | 0 个违规 |
| 单元测试 | `pytest` | **39 passed in 0.88s** |

测试分布为冻结契约 7 个、JWT 与 MCP 5 个、迁移和基础设施 4 个、本任务 23 个。内存测试验证了可见性、回滚、跨域原子发布及审计冲突。Fake psycopg 连接验证了 SQL 和绑定参数、JSONB 值、保存点边界、错误映射及外层提交次数。此次验证未连接 PostgreSQL 服务，真实锁竞争与查询计划仍需集成环境验证。

## T1.2 接入

REST 层可按请求注入 UoW，先由已验签 Principal 计算有效域和最高密级，再把该范围传给仓储。域策略查询无匹配时，授权层应显式拒绝。治理写请求从可信身份及 trace 上下文构造审计记录，并在操作成功后显式提交。T1.2 承接连接池配置、HTTP 身份授权和持久层错误到 HTTP 响应的映射。后续 PolicyCompiler 对派生表候选仍需核验资产归属、有效域与 `masking_pushed_down`。
