# 月末对账的数据模型与事务

财务要回答三个问题。销售明细和月报是否属于同一版，收款和退款是否收齐，哪些差异已经独立复核。以下关系图只列出与这三个问题直接相关的控制库实体。销售明细保存在数仓中，查询只使用已发布的脱敏表。

![从月报、独立清单到逐单复核与关账](settlement-architecture.svg)

## 订单、事件和回执怎样对应

```mermaid
erDiagram
    monthly_reports ||--|{ report_editions : publishes
    monthly_reports ||--o| finance_books : opens
    report_editions ||--o| finance_books : anchors
    finance_books ||--o{ finance_positions : tracks
    finance_positions ||--o{ finance_postings : receives
    finance_positions ||--o{ finance_adjustments : reviews
    finance_books ||--o{ finance_deliveries : requires
    finance_deliveries ||--o{ finance_delivery_parts : collects
    finance_delivery_parts ||--o| finance_posted_parts : receipts
    finance_books ||--o{ finance_posted_parts : sequences
    finance_books ||--o{ finance_closings : freezes
    finance_closings ||--o{ finance_reopenings : reconsiders
```

[账本与流水迁移](../../migrations/versions/20261219_0010_finance.py) 和 [来源清单迁移](../../migrations/versions/20261219_0012_deliveries.py) 定义实际字段、约束和索引。金额均按整数分保存。一份月报按租户和业务范围确定，版次随更正增加，账本与月报共享 ID，开账时再固定使用哪一版明细。每个订单的销售金额、实收金额和已批准调整分开保存。出现只有收款、查不到销售订单的情况，也需要创建对应的未决记录。

| 要解决的重试或竞争 | 唯一范围 | 应用如何使用 |
|---|---|---|
| 网络中断后重放一次操作 | 账户、动作、幂等键派生出命令回执 ID | [命令处理](../../services/control_plane/services/commands.py) 还要比对请求摘要。每次调用单独审计，重放成功指向第一次的业务结果 |
| 同一份文件乱序上传 | 清单 ID 与序号 | [交付清单](../../services/control_plane/services/deliveries.py) 区分收到哪批和已经入账到哪批，前者允许有空洞 |
| 上游重复发出一笔付款 | 租户、来源、事件号 | [流水写入](../../services/control_plane/services/finance_ledger.py) 与 HTTP 幂等键无关。清单中重复事件阻断该批。已关账的迟到退款按内容核对，重投不重复结转 |
| 两个消费者同时领取一份清单 | 账本、来源、入账序号，另有唯一的来件批次 ID | 换版时原回执仍指向原清单。新清单继承已经入账的前缀，后续序号才允许接收新内容 |
| 两笔相抵的退款误分配 | 账本 ID 与订单号 | 汇总一致仍保留两个未决项。复核绑定原订单的版本，后来的流水可能使调整提案失效 |
| 两人同时关账 | 账本 ID 与关账修订号 | 确认绑定账本版本和来源清单列表。重开要独立审批，再次关账生成新快照 |

## 来源清单状态

```mermaid
stateDiagram-v2
    [*] --> RECEIVING : 独立签发
    RECEIVING --> READY : 核对连续序号、摘要及分项总数
    RECEIVING --> POSTED : 封单且无新增批次
    RECEIVING --> BLOCKED : 业务挂起
    READY --> READY : 提交连续前缀
    READY --> POSTED : 提交最后一批
    READY --> BLOCKED : 挂起、权限失效或批次冲突
    RECEIVING --> SUPERSEDED : 更正清单
    BLOCKED --> SUPERSEDED : 换版
    POSTED --> SUPERSEDED : 开放账本上补充新版本
    SUPERSEDED --> [*]
```

每次换版都会新建一条 RECEIVING 记录。原记录保留为 SUPERSEDED。每个账本的每个来源同一时刻最多有一份有效清单。没有流水的来源也要出具零笔声明。一个来源达到 POSTED 仍需等待其他来源、逐单差异处理和独立关账。旧账本的同步入账兼容路径见[接入指南](../guides/settlement-intake.md)。

## 决定结果的三个提交

1. **接收事务**在核验权限后，保存命令回执和不可变来件。HTTP 202 允许客户端停止重发这一批。若响应在网络中丢失，客户端可携原键和原内容查询或重投。
2. **入账事务**先从队列读取候选，在新的可串行化事务内取得调度锁和账本锁，重新读取清单。检查两方身份、授权版本、原始报表和当前发布范围。写入逐笔流水、订单、余额、回执、游标和审计。若后续批次重复，整组回滚，再从首批单独处理。数据库提交之前进程退出，接管者看不到此次写入。提交之后退出，接管者按已提交的游标继续。[消费者](../../services/control_plane/services/delivery_work.py) · [真实进程退出测试](../../tests/integration/test_delivery_workers.py)
3. **关账事务**与入账共用同一账本锁。核对复核人独立性、当前版本、声明 ID、各来源已入账的笔数和金额、逐单差异以及结转，写入只读快照。若次月才发生一笔退款，原订单增加迟到退款统计，`finance_carry` 保存下一期应承接的金额。下一期账本可以稍后开立。原关账快照保持不变。[关账服务](../../services/control_plane/services/finance.py) · [来源完成检查](../../services/control_plane/services/finance_access.py)

三个提交相互独立。入账时的两个身份重新授权，读取旧凭证时也重新授权。可重试的数据库冲突要退出原工作单元并取得新快照。SQL 策略终态拒绝不进入业务重试。系统能核对上游给出的凭据，原始凭据是否覆盖上游全部业务仍需来源方负责。

## 组件边界

控制面管理身份、口径、审批、状态机和账本。Data MCP 负责已发布表的受控只读查询。AtlasRAG 只通过 MCP 返回本地制度依据。Redis 用于共享查询缓存和请求合并。结算消费者只依赖控制库。以同一事务保存业务状态和进度，减少跨服务提交点，也让控制库承担更多存储、索引及 WAL 成本。若要归档长期凭据，需先确定对账重放窗口、保留期及撤权后的访问规则。

[命令与故障排查](../guides/operations.md) · [并发对照](../benchmarks/settlement-mixed.md) · [完整旅程](../stages/stage-19-report.md)
