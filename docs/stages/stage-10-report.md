# Stage 10　经营月报、异议复核和版本发布

## 华东 9 月销售额为什么从 200 元变成 180 元

本地测试的华东 9 月有两笔销售，金额分别为 120 元和 80 元，退款分别为 12 元和 8 元。另有异地和上月数据。已登记的销售额公式使用 SUM(amount)，月报首版为 200 元。员工提出未扣退款的异议，处理人建议修正。复核人核对本地制度的现行公式及版本差异后作出决定。Worker 从锁定的同一批次汇总重算，发布人验收后发布 180 元的第二版。原版、原始指标定义、复核证据和发布记录各自保留。

### 数据准备

使用 Stage 7 共享会话。报表用户必须有相同的受控销售视图，另按职责配置 report-publisher、report-handler 和 report-reviewer。销售表为 `derived.<name>`，有 region、report_month（YYYY-MM）、amount、refund_amount 四个业务字段。每行对应一个订单。数仓写入沿用脱敏、质量门禁、影子表切换和发布回执。控制面登记人民币销售额指标、负责制度和合格的批次快照。金额必须非负、无缺失、能精确表示为分。

### 业务 API

下表路径均以 `/api/v1` 开头。写入使用 `Idempotency-Key`。签字类操作必须携带 expected_version。返回的业务标识由服务器生成。

| 接口 | 语义 |
|---|---|
| `POST /reports`、`GET /reports` | 以 domain_id、region、period、metric_code 发布或查找月报。发布只接受业务维度，金额由 Data MCP 计算。 |
| `GET /reports/{report}`、`GET /reports/{report}/versions/{n}` | 读当前版或固定版本。每次都重新授权，返回分为单位的金额、批次和指标版本。 |
| `POST /reports/{report}/refresh` | 新数据批次到达时生成下一版。保留已核准的计算口径，涉及修正时重新核对制度证据。 |
| `POST /reports/{report}/versions/{n}/disputes` | 提交 reason_code、detail 和可选个人 evidence_ref。仅合并相同范围、相同报表版本和指标的 REFUND_NOT_DEDUCTED。OTHER 独立建单。 |
| `GET /reports/{report}/disputes?state=OPEN` | 业务处理队列。支持 after 游标。 |
| `GET /disputes/{id}`、`GET /disputes/{id}/mine` | 公开处理进度与本人的私有说明分开读取。evidence_ref 是业务凭证编号，不上传附件。 |
| `POST /disputes/{id}/claim`、`POST /disputes/{id}/proposal` | 条件认领后由持有者提交 recommendation 和 reason。可建议 DEDUCT_REFUND 或 KEEP_GROSS。 |
| `GET /disputes/{id}/evidence`、`POST /disputes/{id}/decisions` | 复核人读取本地制度片段。批准使用 APPROVE 和证据摘要 evidence_digest，驳回使用 REJECT。两者均需 reason。 |
| `POST /disputes/{id}/release` | 发布人核对 Worker 回执、批次、基础版本、指标和当前制度。版本切换、结案和各收件人的通知事件同一事务完成。 |

状态依次为 OPEN、WORKING、REVIEW、QUEUED、READY、RESOLVED。驳回转为 REJECTED，过期的同版问题转为 STALE。审批决定只适用于这份报表，治理目录里的原指标不被改写。报告用的制度公式只支持明确的扣退款场景。

## 并发实测

`make verify` 离线通过 944 项。运行 `make test-disposable`，共 12 项通过。[测试入口](../../tests/integration/test_monthly_reporting.py) 使用 PostgreSQL 17.8 的控制库和数仓、Dagster 脱敏发布、真实 Data MCP ASGI 应用和只读数仓驱动。制度侧是校验 Stage 13 请求、短效 JWT 及 trace 绑定的模拟响应。未调用付费模型。

| 工作负载 | 结果 |
|---|---|
| 100 个线程对齐提交，100 个同范围员工使用相同键文本 | 1 张主工单、100 份个人记录，0 次应用队列拒绝 |
| 50 个处理人员竞争同一版本 | 1 个成功认领 |
| 两个独立 API 进程跨版本读取 | 同一响应只出现版本 1 与 20000 分或版本 2 与 18000 分的有效配对 |
| 撤销一个观察账号后读取历史版 | 被撤销者返回 401，另一账号返回 200 |
| 更正发布后投递站内信 | 100 位员工各收到 1 份 |

最初 100 个线程直接争用 10 条数据库连接时，有请求超过 2 秒等待上限。增加应用层读写队列后，各自最多同时运行 4 个事务，分别容纳 128 个等待者，最多等 10 秒，饱和时返回 429。共享 API 生命周期内复用控制库连接。加入连接池的三轮观测中，100 次服务层提交的 P95 分别为 2712、2631 和 2147 毫秒，P99 分别为 2777、2694 和 2239 毫秒。后两轮还在发布阶段运行了双进程观察。三轮的提交负载相同，代码有增量变化。数据仅描述本机受控负载，未包含网关、登录和真实知识服务时间。

[边界复核](stage-10-security-audit.md) · [版本与工单逻辑](../../services/control_plane/services/reports.py)
