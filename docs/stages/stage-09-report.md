# Stage 9　异步任务、可靠消息和质量复核

## 业务入口

审批、驳回、撤回、撤权和到期事件会给申请人创建站内通知。到期任务在提交申请时就已登记。即使 Worker 暂停，Stage 8 的授权判定仍按截止时间停止授权。数据管理员可以提交一次质量复核，按任务执行时最新的受治理快照检查记录数、空值率、更新滞后、脱敏验证和上游状态，保留所选快照的引用。质量复核读已有快照，不触发数据采集。

| 接口 | 用法 |
|---|---|
| `POST /api/v1/jobs/quality-checks` | 传入 asset_id、minimum_rows、maximum_null_rate、maximum_lag_seconds。返回 202 和任务标识。 |
| `GET /api/v1/jobs?domain=sales&state=FAILED` | 按状态检查任务，支持 after 游标。普通用户限本人，管理员仍受域和密级约束。 |
| `GET /api/v1/jobs/{id}` 与 `GET /api/v1/jobs/{id}/quality` | 查看执行状态和复核结论。任务成功完成后，质量结论可以是 PASS 或 FLAGGED。 |
| `POST /api/v1/jobs/{id}/actions` | 传入 expected_version、action、reason。质量任务可 CANCEL。失败任务可 REDRIVE。结果未知须由平台管理员执行 RECONCILE。 |
| `GET /api/v1/notices?domain=sales` | 本人可见的事件引用。读取业务详情时仍按原业务规则检查。 |

写请求沿用 Stage 8 的 Idempotency-Key。共享 API、Worker 使用同一个控制库。在迁移后运行 `uv run --frozen --offline python -m services.control_plane.worker`，加 `--once` 执行一次投递与领取。Compose 提供 worker 和 full 配置，容器内连接参数应使用独立的控制库服务账号。

## 并发语义

1. 业务写入、命令回执、Outbox 事件和 PENDING 任务同事务提交。事件键含租户、受益人、类型、业务对象及版本。投递事务将事件置为 SENT 并将有效任务置为 READY。
2. 多个 Worker 按数据库时间和任务编号排序，使用 `FOR UPDATE SKIP LOCKED` 领取。租期默认 30 秒，支持续期。进程退出后，任务可被其他 Worker 接管，领取代次递增。
3. 业务结果、唯一回执、成功状态和审计同事务发布。发布前后均校验所持令牌、代次、运行状态和租期。外部耗时操作必须放在短事务之外。数据库事务重放仅包含本库写入。
4. 暂时失败默认至多 4 次执行，按 1、2、4 秒退避。耗尽后进入 FAILED。未知结果进入 UNKNOWN，核对回执后再决策。终态 SQL 拒绝、授权失效及陈旧输入进入 BLOCKED，禁止自动或人工重试原任务。取消与投递、接管与写回均受条件更新约束。

## 实测

`make verify` 离线通过 932 项。`make test-disposable` 在临时 PostgreSQL 17.8 与 Redis 8.2.10 中通过 11 项。8 个投递者争抢同一事件，仅一个成功。20 个并发领取请求，仅一个成功。租期过后由新持有者完成，旧持有者提交被拒。独立 Python Worker 运行两次，质量复核仅执行一次，25% 空值率触发 10% 阈值。以上数据来自受控并发与故障注入，不能推算线上吞吐。

[Worker 实现](../../services/control_plane/services/jobs.py) · [进程与数据库回归](../../tests/integration/test_workflows.py) · [一致性复核](stage-09-security-audit.md)
