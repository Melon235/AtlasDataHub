# Stage 17　财务怎样知道结算流水已经收齐

一个订单实收 12 元、退款 2 元，销售和收款两侧的净额都是 10 元。如果上游还漏送另一笔 5 元收款和等额退款，已知订单仍能逐笔匹配，净额也没有变化。财务需要知道上游承诺交付哪些批次，才能决定可以关账的时间。

本阶段为每个新账本引入按来源独立声明的交付清单。财务拿到凭据后签发，上传程序可以乱序并发传批。只有来源清单全部确认、每批都取得入账回执且所有差异已处理后，独立复核人才可以确认关账。

## 同一批数据有两种回执

```mermaid
sequenceDiagram
    participant I as 来源签发人
    participant A as 业务 API
    participant U as 上传账户
    participant P as PostgreSQL
    participant W as 结算消费者
    participant C as 财务复核人
    I->>A: 月份、截止时点、分项总数、顺序摘要
    A->>P: 固定来源、账本版本、声明版本
    U->>A: 先送第 2 批
    A->>P: 保存批次与命令回执
    A-->>U: 202 已接收
    I->>A: 查看清单
    A-->>I: 缺第 1 批
    U->>A: 补传第 1 批
    I->>A: 确认并封单
    A->>P: 校验连续序号、笔数、金额和摘要
    loop 从已提交游标继续
        W->>P: 复核两方授权和月报范围
        W->>P: 同事务写流水、差异、回执和游标
    end
    C->>A: 确认版本、来源清单、金额和笔数
    A->>P: 核对全部已入账、差异、参与人及结转
    A-->>C: 不可变关账快照
```

| 业务问题 | 处理位置 | 结果 |
|---|---|---|
| 缺批、乱序、零笔来源 | [独立签发工具](../../scripts/settlement_manifest.py) 和[清单服务](../../services/control_plane/services/deliveries.py) | 缺批按页列出。乱序抵达仍按顺序核对。无数据来源需要明确的零笔声明 |
| 客户端超时重投 | [接收 API](../../services/control_plane/api/deliveries.py) 与[约束](../../migrations/versions/20261219_0012_deliveries.py) | 同请求同参数返回原回执。不同请求试图覆盖同一批内容会失败 |
| 重复事件、权限变化、业务挂起 | [独立消费者](../../services/control_plane/services/delivery_work.py) | 标记阻断原因。换版继承已记账前缀，已记账的部分不能被覆盖 |
| 迟到退款与历史补录 | [账本校验](../../services/control_plane/services/finance_access.py) | 关账后新发生的退款按原规则结转，历史补录要经过重开和新版清单流程 |
| 两笔关账确认同时提交 | [关账事务](../../services/control_plane/services/finance.py) | 复核请求绑定原报表、账本版本和当前清单。过时确认失败，成功请求可幂等重放 |

## 复现与运行

```bash
make verify
make test-disposable
make benchmark-quarter-legacy PERIOD_ORDERS=1003
make benchmark-quarter PERIOD_ORDERS=1003
```

前两项分别检查离线门禁和真实数据库、缓存及本地协议链路。后两项以少量数据演示季度对照，需要本机已缓存固定镜像和包含 Stage 16 历史的 Git 仓库。省略 `PERIOD_ORDERS` 时每月 100 万笔，三个月共享同一套账本表，运行可能需要数小时。

[季度实测](../benchmarks/settlement-quarter.md) 拆分上游准备、接收、封单、最终入账和关账耗时，另给出同一清单的两种读取方式。[操作指南](../guides/settlement-intake.md) 说明配置、API、补传、换版与例外处理。[工程复核](stage-17-security-audit.md) 列出大数据量准备、终态阻断、历史迁移和并发故障的验证范围。

## 验收记录

- 离线 `make verify` 通过。283 个 Python 文件通过格式、静态检查和类型检查，1,093 项测试通过，39 项集成测试单列。验证进程未配置模型密钥，依赖解析使用离线模式，Docker 地址指向不存在的套接字。
- 临时 PostgreSQL 和 Redis 环境下，`make test-disposable` 最后一次 39 项全部通过，用时 171.93 秒。此前一次导出进程退出用例在准备策略时出现 `PersistenceError`，后续三次完整运行均通过。未确认该次失败的根因。
- 大样本与门禁分开运行。默认集成测试每期 1,003 张订单，季度基准每期 1,000,000 张订单。
