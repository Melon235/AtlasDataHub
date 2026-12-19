# 报表高峰期的部署与排查

场景是月末同一时段查月报、做临时分析和批量导出。先确保质量检查和权限到期能按时处理，再评估通知积压能否在业务时限内清空。参见[报表容量报告](../stages/stage-16-report.md)与[结算写入对照](../benchmarks/settlement-mixed.md)。

## 上线顺序

1. 在受控环境执行 `uv sync --frozen`，按 [配置样例](../../deploy/.env.example) 分别注入数据库、短效 JWT、缓存、导出和监控凭据。共享业务 API 使用 `ATLAS_SHARED_SESSIONS=1`。本地工作台另起进程。
2. 备份控制库，暂停 API 写入、调度及全部消费者，执行 `make migrate`。迁移 `20261219_0011` 暂时独占锁定发件箱与任务表，按任务种类回填发件箱分组、补索引并新增接管次数。旧任务历史的接管次数从零起算。无对应任务或种类未知的发件箱会阻止迁移，先核对备份与事件来源。迁移 `20261219_0012` 增加交付清单和逐批回执，保留存量账本的处理方式。启用新账本后禁止降级丢弃清单。所有 API 副本统一配置 `ATLAS_SETTLEMENT_SOURCES`，详见[结算接入指南](settlement-intake.md)。在大库预演锁表时间和存储增量。
3. 先按下节配置结算专用账号，再用同一版代码启动 API 和消费者。Compose 的 `worker` 或 `full` 配置包含 `worker`、`notification-worker` 与 `settlement-worker`。需要导出时另加 `exports` 配置，按 [受限账户设置](../stages/stage-13-report.md) 配置导出进程。仅启用 `core` 不会消费异步任务。
4. 先看所有副本抓取是否成功和队列快照是否可用。提交一笔质量检查和一笔通知，确认待派发、就绪和过期租约都能归零。再逐步恢复流量。
5. 需要回退时，先停写并停止调度及全部消费者。只要已创建要求来源清单的账本或存在交付记录，迁移就会拒绝回到 `0011`。此时保留 `0012`，修复后用兼容版本恢复。确实没有这两类数据时，才可退回 `0011` 再重启对应版本。继续退到 `0010` 还会丢失新增的接管计数，先保存统计。保留有账务数据的 Stage 15 表。

## 结算消费者的数据库权限

迁移完成后，管理员通过现有的凭据管理流程创建普通登录角色 `atlas_settlement_worker`。禁用角色继承，不授予其他角色的成员资格。单独授予控制库连接权限。由应用表所有者连接 `control_plane`，确认搜索路径指向受信任的应用 schema 后执行[授权脚本](../../deploy/settlement-worker-grants.sql)。

```sql
GRANT CONNECT ON DATABASE control_plane TO atlas_settlement_worker;
```

```bash
# 通过本机已配置的 psql 服务项选择控制库所有者
psql -X -v ON_ERROR_STOP=1 -d service=control_owner -f deploy/settlement-worker-grants.sql
```

结算进程需要读取清单与账本、核对当前授权及报表范围、更新订单与进度、追加凭据和审计。它不需要数仓连接、用户会话表、导出分块或文件密钥。Compose 只将 `SETTLEMENT_CONTROL_PLANE_DSN` 作为该进程的 `CONTROL_PLANE_POSTGRES_DSN`，未配置时无法启动。自建进程时也须单独注入上述专用连接。授权脚本适用于新角色，不能自动收回历史上通过其他路径取得的权限。上线时另核查实际角色成员关系和访问范围。

分别在四个独立进程中注入对应环境变量并运行以下命令。专用导出进程使用受限身份。

```bash
uv run --frozen --offline python -m services.control_plane.worker --lane critical
uv run --frozen --offline python -m services.control_plane.worker --lane notifications
uv run --frozen --offline python -m services.control_plane.export_worker
uv run --frozen --offline python -m services.control_plane.delivery_worker
```

| 消费者 | 负责的任务 | 维护工作 |
|---|---|---|
| critical | 权限到期、质量检查、月报重算 | 回收用量预留、清理过期导出 |
| notifications | 权限变更通知、月报异议通知、订阅投递 | 异议和订阅名单分页、订阅闹钟 |
| exports | 加密分块导出 | 独立入口、受限凭据和逐页复核 |
| settlement | 处理已封单的结算批次 | 每次提交同时更新流水、订单、回执与清单进度 |

原有 `--lane all` 保留兼容，能中转全部事件，领取非导出任务。结算消费者读取独立的交付清单，不参与发件箱任务领取。希望保证关键任务不受通知积压影响时，使用上面的独立消费者。导出过期清理的指标按资源归到 `exports/purge`，实际清理进程是 critical 或 all。

## 容量怎么分配

- 每个 API 进程默认允许 16 个在途 HTTP 请求，其中临时问数最多 8 个，结算批量上传及同步入账最多 7 个。分别由 `ATLAS_HTTP_INFLIGHT`、`ATLAS_QUERY_INFLIGHT` 和 `ATLAS_SETTLEMENT_INFLIGHT` 设置。后两类各至少 1 个且低于总量，总量上限 1,024。两类合计最多占总量减 1。普通请求仍可能占满总量。在入口被拒的请求返回 429 和 `Retry-After: 1`，没有占用控制库连接或模型预算。健康检查和抓取使用独立入口。
- `ATLAS_CONTROL_DB_SLOTS` 为每个进程的连接上限。先从数据库预算中留出运维、迁移、调度和 MCP 的连接，再按 API 进程数分配。压测给 API 总共 12 条连接，4 个进程每个 3 条。进程池按需创建连接，等待上限 2 秒，最多排 64 个等待者。进程间不互借空闲连接。
- 入口限制只控制单个进程。用户、部门和租户的模型配额另在共享账本结算。扩容后总入口名额也会变大，调节时一并检查模型限额、数据库等待和共享数仓负载。
- 重试需区分失败原因。容量拒绝可按响应建议加随机退避，写操作保留相同幂等键。外部调用结果未知时先按回执核销。SQL 的 `TERMINAL_BLOCK` 终止并审计，不进入重试或改写。

- Compose 中用 `ATLAS_POSTING_PARTS` 设置结算事务最多处理的连续批数（1 到 4，默认 4），用 `ATLAS_POSTING_ADMISSION` 设置竞争范围（默认 `tenant`，也可选 `book`）。独立进程使用对应参数 `--max-parts` 和 `--admission`。每个进程只使用一个数据库连接名额。调整时先停止旧消费者，确保所有副本配置一致，复查未完成清单。若单次持锁时间过长，先将批数降到 1，再观察入账和关账延迟。

## 抓取和追踪

1. 监控默认关闭。给 API 注入独立的 32 字节随机值，编码为 64 位十六进制的 `ATLAS_METRICS_TOKEN`。给 Prometheus 只读挂载同一个值到 `/run/secrets/atlas_metrics_token`。不要复用 JWT、缓存、掩码、导出或模型密钥。轮换时同步更新两端，并确认下一次抓取恢复。
2. 使用 [Prometheus 配置](../../deploy/monitoring/prometheus.yml) 和同目录 [告警规则](../../deploy/monitoring/alerts.yml)。默认目标为内网 `control-plane:8100/internal/metrics`，间隔 15 秒，超时 5 秒。每个抓取目标使用一个 API 进程，建议 `CONTROL_PLANE_WORKERS=1`。多副本逐一列出直连地址，指定相同的 `cluster` 标签。不要用同一个负载均衡地址轮询不同进程的累积计数器。限制到监控网段，外部网关不转发 `/internal/metrics`。
3. 在 Grafana 导入 [仪表盘 JSON](../../deploy/monitoring/atlas-control.json)，选择 Prometheus 数据源和集群。每个实例的 HTTP 计数先取速率再相加，延迟先按桶汇总再算分位数。共享队列按集群和分组取最大值，同一积压不会按副本数放大。不同快照有抓取时间差。
4. 开启追踪时配置 `ATLAS_OTLP_TRACES_URL`，例如 `http://otel-collector:4318/v1/traces`。仅支持本机回环地址 `127.0.0.1`、`localhost` 或内网主机名 `otel-collector`。采样率 `ATLAS_TRACE_SAMPLE_RATIO` 在 0 到 1 之间，默认 0.05。HTTP 响应中的 `X-Request-Id` 对应控制面新生成的 trace ID，未采样时仍会返回。只记录路由模板、方法、状态、固定操作名和枚举化的问数结果。MCP 调用记录控制面客户端耗时。追踪数据不包含会话令牌、SQL、参数或请求内容。
5. 导出端使用内存队列，最多 1,024 个 span，单批至多 128 个，故障或急停时可能丢失样本。业务审计以控制库记录为准。仓库提供配置和校验入口，Prometheus、Grafana、OTLP 接收器与告警通知通道由运行环境提供。

## 如何判断积压正在消退

![真实 Grafana 面板记录待派发数逐批降至零，最早等待时间先增长、后归零](../figures/queue-drain.png)

这次本地演练在临时 PostgreSQL 中登记了 12 个不同的质量检查任务，每次主动放行 4 个。左图的待派发数从 12 降到 8、4、0。右图显示，最早等待时间在前两次放行后仍继续增大，最高达到 27 秒。因为同批剩下的任务也已等待了近半分钟，直到最后一批完成才会归零。排查时要同时看数量、最早等待时间和完成回执。

截图来自 Grafana 11.6.16，使用本仓库的看板。Prometheus 在回环端口每秒抓取一次，测试刻意间隔约 8 秒放行。最终核对 12 个任务均已完成。这里展示的是取样和排查方法，实际部署默认每 15 秒抓取一次。

## 告警处理顺序

| 看到的信号 | 首先核对 | 后续动作 |
|---|---|---|
| 抓取失败或队列快照连续 1 分钟不可用 | `up` 和 `atlas_queue_snapshot_up`，依次检查目标、抓取凭据、迁移版本和连接池 | 快照失败时队列指标缺失，不能解释为没有积压。快照 SQL 只读，超时为 1.5 秒 |
| 到期等待超过 60 秒且持续 2 分钟 | 按 `lane` 和 `state` 区分未派发 outbox、ready、retry、fanout、timer 和 purge | 优先恢复对应进程。fanout 统计到期分发记录数，每条可能对应多名收件人。通知慢时只增加通知消费者并看控制库等待变化 |
| 过期租约持续 1 分钟，或 10 分钟内接管数增长至少 3 | 查询对应消费者的退出、连接耗时和任务代次 | 判定旧进程是否仍活跃，等待正常接管，核对唯一回执。禁止手工覆盖代次或直接更新任务为已完成 |
| failed、unknown 或 blocked 持续 5 分钟 | 查看任务状态和已有业务回执 | 先人工确认结果和错误类别。接管次数是保留任务历史中的累计值，清理旧记录后可能降低 |
| 服务端失败或未完成响应超过 1%，入口拒绝超过 3% | 两条规则分别判断，均看 5 分钟窗口，流量大于每秒 1 次且持续 2 分钟 | 对比总量拒绝与问数拒绝、DB 取连接与持有时间、模型排队、模型传输和两个 MCP 的耗时，再决定降低流量或调整副本 |
| HTTP 成功但问数降级 | `atlas_query_responses_total` 单独统计已完成的 2xx 问数结果。DEGRADED、PARTIAL_OK 或明确提供了 SQL 却返回 OK 且没有 SQL 面板时，5 分钟内至少 20 份响应、异常超过 1% 并持续 2 分钟触发告警 | 先看业务状态及两路 MCP 耗时。结果标签 cached 表示返回有行的缓存结果，rows 表示有行且未标缓存命中，empty 表示有面板无行，missing 表示显式提供 SQL 却无面板，none 表示无显式 SQL 且无面板。正常的纯文档回答不计为丢失 SQL 结果 |
| 问数返回 SECURITY_BLOCKED | 5 分钟估计增量至少 3 次且持续 1 分钟。该状态与 SQL 的 TERMINAL_BLOCK 分开统计 | 通过授权的审计渠道核对决策生成、交付复核和两路 MCP 的异常。缺少权威决策时保留阻断，不能自动放行、改写 SQL 或补发请求 |
| 月报读取 P95 连续 5 分钟高于 500 毫秒 | 对照报告 GET 路由、控制库等待与事务耗时 | 看是否受导出和通知清空竞争影响。服务侧直方图包含匹配该路由的各类响应，和压测按计划发起时刻计算的正确响应分位数分开看 |

Linux 部署还会采集每个 API 进程的 CPU 时间和常驻内存。CPU 按进程时间增量除以墙钟时间估算平均核数。RSS 含共享页，不能把多个副本 RSS 之和当成主机实际占用。在缺少 `/proc` 的环境中这两项可能不可用。

上述阈值供本机演练使用，部署后应按实际业务目标和正常负载重新设定。规则不会自动发送消息给外部人员。

## 结算进度与恢复

先确认 `atlas_queue_snapshot_up` 正常。抓取失败时不会用零代替未知的积压。各副本看到同一控制库，按集群和状态取最大值。指标不携带租户、账本、批号或金额。

| 观测 | 建议处理 |
|---|---|
| `atlas_settlement_declarations` 的 RECEIVING 持续存在 | 找签发人核对缺批、内容和封单。等待上游不等于消费者超时 |
| `atlas_settlement_pending_parts` 增长 | 这是声明批数减已提交批数的总和。RECEIVING 包括尚未到达的批次，也包括已接收、尚未封单的批次 |
| `atlas_settlement_oldest_seconds` 的 READY 大于 180 秒并持续 2 分钟 | 检查结算进程、连接、同一账本上的提交和最后一份入账回执。计时从封单或上次推进算起 |
| BLOCKED 清单存在超过 1 分钟 | 由财务按[补传和换版流程](settlement-intake.md)复核。保留历史和已入账前缀，不手动跳过批次 |

连接中断后重新启动结算进程，由已提交游标确定下一批。恢复时交叉检查未决数、流水和入账回执。Redis 故障期间按原策略处理冷查询，不将超时当作取得缓存租约。恢复后租约仍可能存活，观察拒绝原因并稍后再试。命令 `make test-recovery` 只会重启或暂停它自身创建的临时实例，使用缓存镜像，不指向 Compose 里的服务。

## 在本机验证配置

```bash
make check-monitoring
make smoke-monitoring
```

第一个命令需要 `promtool`，验证配置、规则、模拟告警与仪表盘查询。第二个命令还需本地 `prometheus`，在回环端口启动临时实例，抓取真实控制面 API 的合成月报请求，检查指标格式并执行各条看板查询。可用 `PROMTOOL` 和 `PROMETHEUS` 指定二进制绝对路径。测试自动生成临时凭据和存储，退出后删除。两个命令均不依赖付费模型和在线服务，也不属于常规离线门禁。
