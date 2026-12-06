# Stage 1.5 收口报告 · 治理写重试与幂等重放

2026-12-06，六个治理写端点完成加固。相同主体重送相同请求可以取得第一次提交的实体，即使该实体后来已更新。授权检查、实体变更、域纪元、审计和响应快照都在控制面的事务边界内完成。最终离线门禁通过 64 项测试，包括 Stage 1 原有的全部 53 项。

## 变更文件

| 文件 | 职责 |
| --- | --- |
| `services/control_plane/repositories/errors.py` | 定义瞬态写冲突和永久幂等冲突，沿用已有的冲突错误基类与 HTTP 409 映射 |
| `services/control_plane/repositories/idempotency.py` | 冻结的幂等记录及其与审计行的 trace、主体、操作关联校验 |
| `services/control_plane/repositories/protocols.py` | 扩展审计追加与幂等读取、目录更新和质量追加接口，保留原调用方式 |
| `services/control_plane/repositories/governance.py` | 在治理保存点内完成实体变更、绑定迁移、域纪元递增及附带权威响应的审计追加 |
| `services/control_plane/repositories/postgres.py` | 区分驱动故障、参数化绑定 JSONB，按 trace 读取专用 JSONB 字段，处理并发插入 |
| `services/control_plane/repositories/memory.py` | 幂等记录进入事务快照，随提交发布、随回滚丢弃；将过期写快照报告为瞬态冲突 |
| `services/control_plane/services/governance_service.py` | 规范请求指纹、重放鉴权、原始响应恢复、重试策略和有界退避 |
| `services/control_plane/api/v1.py` | 五个 PUT 与质量快照 POST 统一返回重放响应头 |
| `services/control_plane/main.py` | 默认工厂在单次请求内惰性复用连接，每次尝试创建新的事务 UoW，请求结束关闭连接 |
| `tests/unit/test_governance_concurrency.py` | 新增 11 项并发、重试、授权、驱动映射和事务回滚验证 |
| `docs/stages/stage-01.5-report.md` | 记录幂等协议、并发试验及验收结果 |

## 冲突分类与重试状态

| 触发条件 | 分类 | 处理 |
| --- | --- | --- |
| PostgreSQL 序列化失败、死锁，内存写事务提交时基础快照过期 | `ConcurrentWriteConflictError` | 结束本次 UoW，未耗尽预算时退避并进入全新事务；耗尽后原样抛出，HTTP 409 |
| 已存在的业务唯一键、驱动 `UniqueViolation` | `EntityConflictError` | 直接返回 409 |
| trace 已属另一主体、操作或请求，历史记录缺少可信指纹，或重放记录不完整 | `IdempotencyConflictError` | 通用 `409 ENTITY_CONFLICT`，响应不携带已有记录 |
| 授权、作用域、实体缺失、纪元缺失及其他持久层故障 | 原类型化错误 | 退出当前请求，沿用 Stage 1 的 HTTP 错误映射 |

每个逻辑请求只生成一次 trace 和指纹。每次尝试先在事务快照中查询 trace；匹配并授权后走只读返回，首次写入则显式提交。只有瞬态冲突进入重试分支。默认共允许 4 次尝试，包括首次；第 1 至 3 次失败后的等待上界分别为 5、10、20 ms。通用上限为 50 ms，默认在零与本次上界之间随机取值。策略不可变，测试可注入等待函数与抖动函数。

PostgreSQL 的治理新记录插入使用参数化 `ON CONFLICT DO NOTHING RETURNING 1`。当前快照中的唯一冲突按永久冲突处理。在可串行化事务中，驱动报告的序列化冲突或死锁走新事务重试。普通仓储调用保留原有行为。

## 幂等协议与授权

- 对主体 ID、操作名、实体主键和冻结 DTO 的完整 JSON 载荷组成的数组做稳定 JSON 编码，再计算 SHA-256。对象键排序、数组顺序保留，域的创建和更新时间、快照检查时间均参与计算。等价 JSON 的空白和对象键顺序不影响指纹。
- 客户端可指定合法的 `X-Trace-Id`；省略时服务端生成一个，并在本次请求的所有尝试中复用。审计使用已有的 `audit_traces.audit_payload.idempotency` 命名空间。它保存 trace、主体、操作、指纹与首次权威实体。查询审计列表和详情仍只投影原审计 DTO。七表迁移无需修改。
- 同一 trace 匹配成功后，仍检查当前写角色、原审计涉及的全部域及其 epoch，并复核目标实体和当前实体的域与密级。绑定、质量快照还要核验其所属资产。源域撤权、资产后来迁出可见范围等情况均会阻止读取历史响应。有效重放仅返回已存响应，不重复写实体、审计或 epoch。
- 首次成功返回 `X-Idempotent-Replay: false`，重放返回 `true`。HTTP JSON 保持 `{"entity": ..., "trace_id": "..."}`。历史普通审计如无幂等记录，其 trace 继续占用，不能作为新的写入键。
- 外层事务提交失败时，质量快照、域纪元、审计及幂等结果整体回滚。目录治理操作还保留内部保存点。调用方在响应丢失后可重发同一 trace 和同一载荷；自动生成的 trace 需要客户端已取得该值才能跨请求复用。

## 多线程并发与故障注入实测

屏障位于首轮事务提交之前，确保所有工作线程都已拿到旧快照。在下表的 16 线程试验中，配置每个操作最多 16 次尝试，注入零等待，允许整个存储共用一个乐观版本的内存后端在集中争用时收敛。其他 HTTP 用例使用默认策略。

| 场景 | 实测结果 |
| --- | --- |
| 10 线程向同一资产端点发送相同 trace 和载荷 | 10 个成功，首次响应头 1 个 false、9 个 true；9 个写快照冲突后转为重放，审计 1 条，finance 的 epoch 从 1 到 2；后续连续重送仍返回同一实体 |
| 16 线程混合写入 | 4 次双向跨域迁移、6 次追加不同质量快照、6 次更新不同指标。本轮 31 次提交尝试，15 次冲突重试，16 次成功提交，0 死锁，0 丢失更新 |
| 纪元与审计核对 | finance、hr 的 epoch 均从 4 到 14。每域增量均为 4 次迁移 + 3 次质量追加 + 3 次指标更新。逐一核对资产归属、快照 ID、指标内容、16 个幂等结果与 22 条审计总数（含 6 条准备数据） |
| 瞬态故障注入 | 前两次提交失败、第三次成功，确定性等待 5、10 ms。另模拟第一次实际发布后向服务抛出瞬态冲突，第二次尝试直接恢复原响应 |
| 持续冲突、永久冲突和撤权 | 测试策略耗尽 3 次尝试后原样抛错；HTTP 默认耗尽 4 次尝试返回 409。普通唯一键和幂等冲突均无退避；异主体或异载荷返回通用 409，撤权返回 403 |
| 驱动与 JSONB | Fake psycopg 核验三种异常的精确映射、绑定参数、JSONB 写入与专用字段读取、损坏或缺失记录的拒绝，以及仓储零提交、零回滚 |

## 离线验收

最终运行命令如下。独立网络命名空间隔离公网并允许 TestClient 的进程内通信。`PYTEST_ADDOPTS=-rP` 用于显示通过用例采集的实测计数。

```sh
unshare --user --map-root-user --net env UV_CACHE_DIR=/tmp/atlasdatahub-t11-uv PYTEST_ADDOPTS=-rP sh -c 'make format && make verify'
```

| 门禁 | 最终结果 |
| --- | --- |
| Ruff 格式化与格式检查 | 35 个文件符合格式 |
| Ruff lint | All checks passed! |
| mypy 严格模式 | 35 个源文件，0 个问题 |
| architecture-check | 0 个违规，退出码 0 |
| pytest | **64 passed in 2.78s**，完整命令退出码 0 |

测试分布为冻结契约 7 项、治理 API 14 项、本阶段并发 11 项、JWT/MCP 5 项、迁移与基础设施 4 项、仓储与 UoW 23 项。验收全程离线，无需 Docker 或外部密钥。上述计数来自内存后端及驱动替身；真实 PostgreSQL 的锁竞争分布、吞吐与延迟尚未测量。
