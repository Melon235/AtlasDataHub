# Stage 18　高峰期收款入账与关账竞争

同一家公司同时补齐三个账期。ERP 送来收款，银行送来退款，员工在读月报和问数。上传可以乱序，同一订单上的金额、差异、调整和关账版本却需要可解释的先后关系。实验同时记录客户端拿到 202 的时间、财务看到最终入账的时间，以及其他读请求的正确率和延迟。

用同一套 6 万张订单、12 万笔流水，固定两个 API 进程和两个消费者，每种配置各运行四次。6 个上传客户端下，旧版与默认合批版的入账吞吐中位数分别为 **1,011.90 和 1,733.15 笔/秒**，从客户端开始上传到对应入账提交的批次 P95 中位数从 **102.99 秒降至 62.98 秒**。按租户合批在四轮中都有吞吐收益，三轮只有一个消费者提交过数据。

增加至 32 个上传客户端后，四轮读请求正确完成数从 1,252/1,800 增加至 1,800/1,800。上传被限流的次数从 1,037 增加至 1,231。读请求按计划发起，不自动重试。上传会等待并重试，等待时间计入接收和最终入账延迟。两种负载均为本地合成实验，查询已预热，制度与模型使用固定协议响应。

[季度容量对照](../benchmarks/settlement-quarter.md#stage18-results)在三个账期核验 300 万张合成订单和 600 万笔流水。单批和合批各跑一季，交付到关账耗时从 6,762.45 秒降到 5,258.87 秒，缩短 22.2%。保留三万份批次回执，提交次数从 30,000 减至 8,804。另用 60,018 笔流水将三版各轮换三次，单批和合批中位数为 1,062.08 和 1,677.42 笔/秒。同步版在小样本更快，缺少独立交付清单和接收凭据。

[逐轮数据与口径](../benchmarks/settlement-mixed.md) · [结算接入](../guides/settlement-intake.md) · [部署及告警](../guides/operations.md) · [工程复核](stage-18-security-audit.md)

## 两个消费者为何会互相拖慢

[上一版](stage-17-report.md)在单个可串行化事务里领取一份就绪清单，再取得账本锁。同一本账可能有 ERP 与银行两份清单。跳过已经被锁住的清单仍可能选到同一本账。数据库也要维护所读范围的谓词锁，即使是不同账本也可能发生可串行化冲突。

```mermaid
sequenceDiagram
    participant API as 业务 API
    participant DB as PostgreSQL
    participant W as 结算消费者
    participant C as 复核人
    API->>DB: 保存不可变来件和命令回执
    DB-->>API: 提交后返回 202
    API->>DB: 签发人核对完整性并封单
    W->>DB: 在短只读事务内查候选，归还连接
    W->>DB: 新事务尝试取得调度锁和账本锁
    alt 锁已占用
        W->>W: 查看其他候选或稍后重试
    else 已取得锁
        W->>DB: 按主键重读实际进度，复核两方权限
        loop 同一上传身份，最多四个连续批次
            W->>DB: 核对摘要，写订单、流水、回执和审计
        end
        W->>DB: 再查发布范围，更新游标，一次提交
    end
    C->>DB: 争用同一账本锁，核对最新版本与所有来源
```

[消费者](../../services/control_plane/services/delivery_work.py) 现在把只读候选查询和记账事务分开。一次看最早的 64 份就绪清单，每本账只尝试一份，成功提交后重新排队。候选可能已经改变，写入前必须重查。按账本调度允许不同账本并行，按租户调度会额外限制同一租户的入账消费者。两种方式都保留账本互斥、数据库版本约束和可串行化隔离。消费者的并发名额不能替代账务正确性校验。

## 一笔钱从哪里开始算成功

- [批次上传](../../services/control_plane/services/deliveries.py)先检查身份和原月报范围。批次 ID 可确定时，先尝试在当前事务插入命令回执，唯一性冲突后再查原回执核对内容，减少针对不存在键的读取。接收事务完成后即可回应。入账仍需独立封单。
- 对同一账本、来源、清单和两方授权版本，最多连续提交 4 批，合计不超过 800 笔。处理下一批前检查是否已经过 400 毫秒。这个值不能限制单批数据库执行时间。每一批都核对自身摘要、生成独立回执并递增账本版本。中途换人会结束本组。
- [逐单对账](../../services/control_plane/services/finance_ledger.py)按账本和订单号查找。对明确要求全部新增的流水，直接借助事件唯一索引写入。只要少写一条就回滚。同步旧账本和迟到退款仍须比较原内容。若第二批混入重复事件，整个事务回滚，再单独处理首批。接管从最新持久游标继续。
- [控制库仓储](../../services/control_plane/repositories/records.py)校验模型后用 JSONB 记录集代替数千个独立绑定参数。更新订单时按自然键关联，同时比对不可变 ID 和上一版本，再校验返回行数。授权仍然走两方的当前策略编译，SQL 终态拒绝不重试。

## 保护读请求并让积压可见

[HTTP 入口](../../services/control_plane/api/admission.py)分别限制总请求、问数、上传及同步入账。问数和大批量写合计至少留一个普通请求名额。过载返回 429 和 `Retry-After`，还未借用业务连接。报表、清单状态和回执查询等普通请求共享剩余容量。入口限制针对单进程，数据库池另行设限。

[队列快照](../../services/control_plane/repositories/queue_health.py)只汇总清单头。区分等待上游、已封单待入账、业务阻断。RECEIVING 的未完成批数包含尚未传到的部分。快照不可用时显示不可用，避免把抓取失败解释成积压清零。[告警配置](../../deploy/monitoring/alerts.yml)配合[看板](../../deploy/monitoring/)定位卡住的阶段。

## 可复现的取舍

```bash
make verify
make test-disposable
make check-monitoring
make test-recovery
make benchmark-order-plans
make benchmark-settlement
make benchmark-quarter-rotations
make benchmark-quarter
```

小规模的并发检查可用 `make benchmark-mixed MIXED_ORDERS=3000 MIXED_SECONDS=8`。多版本实验需要包含 Stage 17 提交的 Git 历史，本机已缓存指定的 PostgreSQL 和 Redis 镜像。监控校验需要本机 `promtool`。季度实验默认为每期 100 万笔订单，持续时间以小时计。

## 验收记录

- 离线 `make verify` 通过。300 个 Python 文件通过格式、静态与严格类型检查。1,108 项测试通过，44 项集成测试单列。
- `make test-disposable` 在临时 PostgreSQL 和 Redis 上完成全部 44 项集成测试，用时 183.52 秒。另行执行 `make test-recovery`，在 4 批已提交时重启数据库，重新核对后继续，最终 3,202 笔流水和 17 个批次回执均唯一。
- Docker Compose 配置解析通过。Promtool 校验 15 条规则、告警用例、抓取配置及看板的 19 个查询目标。另用本机 Prometheus 通过真实抓取测试。
- 两种上传并发的完整对照共 24 次。每次的数值保存在[逐轮统计](../benchmarks/settlement-mixed.csv)中并由离线用例重新校验。首次 32 客户端对照在旧版发生异步任务组异常，未完成的套次未混入正式汇总，补充诊断后重跑通过。中断详情及约束见[负载实验](../benchmarks/settlement-mixed.md)。
