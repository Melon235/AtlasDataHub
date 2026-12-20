# AtlasDataHub 工程文档

[后端项目概览与复现](stages/backend-portfolio.md) 通过一笔退款解释数据授权、月报异议、更正、签收、受控导出和逐单关账。[13 个测试身份的业务流程](../tests/integration/test_finance_journey.py) 连接真实控制库、只读数仓和 Redis。使用 `make finance-journey JOURNEY_ORDERS=2` 可核对两笔合计抵消的退款误差。

| 业务问题 | 实现与取舍 | 复核 |
|---|---|---|
| 热点查询怎样减少回源 | [Stage 7　共享查询与缓存](stages/stage-07-report.md) | [复核](stages/stage-07-security-audit.md) |
| 谁能批准财务的临时权限 | [Stage 8　审批与授权](stages/stage-08-report.md) | [复核](stages/stage-08-security-audit.md) |
| 如何处理重复消费和进程退出 | [Stage 9　事务发件箱、任务与租约](stages/stage-09-report.md) | [复核](stages/stage-09-security-audit.md) |
| 多人同时提出异议时谁能改月报 | [Stage 10　报表发布与争议处理](stages/stage-10-report.md) | [复核](stages/stage-10-security-audit.md) |
| 怎样限制并发和模型成本 | [Stage 11　用量计量与预算](stages/stage-11-report.md) | [复核](stages/stage-11-security-audit.md) |
| 一次更正怎样通知所有订阅者 | [Stage 12　订阅、分批投递与签收](stages/stage-12-report.md) | [复核](stages/stage-12-security-audit.md) |
| 明细导到一半退出或撤权怎么办 | [Stage 13　异步导出与授权续传](stages/stage-13-report.md) | [复核](stages/stage-13-security-audit.md) |
| 同域资产和异议人数增长时如何控制成本 | [Stage 14　月报读取与分批关单](stages/stage-14-report.md) | [复核](stages/stage-14-security-audit.md) |
| 为什么两边金额相等仍不能关账 | [Stage 15　订单对账、跨期关账与口径审批](stages/stage-15-report.md) | [复核](stages/stage-15-security-audit.md) |
| 大批通知和临时问数同时到达，如何保护月报服务 | [Stage 16　任务隔离、容量与可观测性](stages/stage-16-report.md) | [复核](stages/stage-16-security-audit.md) |
| 上游少送一批净额为零的流水能否发现 | [Stage 17　来源清单、补传与关账](stages/stage-17-report.md) | [复核](stages/stage-17-security-audit.md) |
| 多个消费者处理同一本账，怎样减少回滚并保留读取能力 | [Stage 18　结算并发、调度与恢复](stages/stage-18-report.md) | [复核](stages/stage-18-security-audit.md) |
| 退款口径更正、对账、关账和撤权能否用一个命令跑通 | [Stage 19　月末关账全流程](stages/stage-19-report.md) | [复核](stages/stage-19-security-audit.md) |

[账本数据模型](architecture/settlement-records.md) 标明各张表的唯一约束、进度和事务边界。[业务全程实验](benchmarks/finance-journey.md) 在 10,003 和 100,003 张订单下，分别交替对照单批与合批入账。每次都核对两份独立清单、两笔一分钱差异、下期退款和撤权结果。[逐轮统计](benchmarks/finance-journey.csv)

[混合读写实验](benchmarks/settlement-mixed.md) 给出旧版、单批、按账本和按租户调度的轮换结果，同时列出 202 接收、最终入账、回滚和读取延迟。

[结算接入指南](guides/settlement-intake.md) 说明如何独立生成清单、传批、查回执、换版和关账。[季度实验](benchmarks/settlement-quarter.md) 分开计量接收和最终入账，每个版本各跑三季，每季 300 万张合成订单。[逐轮统计](benchmarks/settlement-quarter.csv)

[容量实验](benchmarks/control-capacity.md) 提供进程数和请求速率对照、长时间混合请求和进程中断结果。[值班指南](guides/operations.md) 说明迁移、分组部署、指标和告警处理。

[混合请求压测](benchmarks/backend-load.md) 区分已发布月报和临时问数。[明细导出实验](benchmarks/export-load.md) 区分数仓耗时、任务续跑和文件下载。[工作台基准](benchmarks/latest.md) 和 [模型运行指南](guides/real-model-runtime.md) 说明检索环境与历史测量范围。
