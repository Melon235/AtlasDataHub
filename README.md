# AtlasDataHub

简体中文 · [English](README.en.md)

**AtlasDataHub 是面向中型企业的经营报表与数据治理后端。** 财务可以从一条销售额口径冲突出发，申请查数权限、发起更正、签收新版月报，再用 ERP 收款和银行退款逐单对账。发布、更正、入账、关账和撤权都留下可复核的记录。

[业务与架构](docs/stages/backend-portfolio.md) · [数据模型与事务](docs/architecture/settlement-records.md) · [性能对照](docs/benchmarks/settlement-mixed.md) · [上线与故障排查](docs/guides/operations.md)

## 净额已经对上，为什么还不能关账？

销售额 200 元，退款 20 元，更正后的月报为 180 元。银行把第一笔订单的退款少记 1 分、第二笔多记 1 分。总额依旧正确。系统保留两个未决项，拒绝关账。独立复核批准调整后，旧的关账确认仍会因版本过时被拒绝。下一期再收到一笔 50 分退款，即使上游重投也只结转一次。

![销售明细、双来源清单、按序入账、独立复核与跨期结转](docs/architecture/settlement-architecture.svg)

### 在本机跑完整流程

准备 Python 3.11 或 3.12、uv 和 Docker。首次安装依赖并缓存固定镜像后，可离线重复运行。

```sh
uv sync --frozen
docker pull postgres:17.8-alpine
docker pull redis:8.2.10-alpine
make finance-journey JOURNEY_ORDERS=2
```

直接运行 `make finance-journey` 会放大到 **10,003 笔订单**，保留相同的两笔差异。程序使用 13 个合成身份，通过进程内的共享会话 HTTP API 办理业务，启动临时 PostgreSQL 和 Redis，执行 Dagster 发布、受控查询和独立核账。制度检索和模型响应使用固定测试数据，无需外部密钥。完成后自动回收临时实例。[步骤、输出和验收条件](docs/stages/stage-19-report.md)

## 后端设计与实测

| 业务问题 | 实现与证据 |
|---|---|
| 两笔相抵的流水都漏送，怎么发现 | [独立来源清单](docs/guides/settlement-intake.md) 固定笔数、分项金额、顺序摘要和截止时间。乱序接收后再封单。HTTP 202 只确认接收，财务看到逐批入账回执后才能关账 |
| 多个进程会不会重复记账 | [结算消费者](services/control_plane/services/delivery_work.py) 在可串行化事务中复核授权，提交订单、流水、回执和进度。进程在提交前后退出，分别验证回滚和接管。[中断实验](tests/integration/test_delivery_workers.py) |
| 单独改变合批上限有多大收益 | [月末流程对照](docs/benchmarks/finance-journey.md) 固定 100,003 张订单，每组运行三次。每事务上限从 1 批提高到 4 批，入账中位时间从 111.845 秒降至 69.760 秒，含审批、更正、关账与撤权的全流程从 267.572 秒降至 220.506 秒 |
| 季度数据能否逐笔核平 | [季度实验](docs/benchmarks/settlement-quarter.md) 每次在同一控制库核对 300 万张合成订单、600 万笔流水、3 万份回执和三次关账。每版各跑三轮，交付至关账的中位时间从 6,457.38 秒降至 4,920.71 秒，缩短 23.8% |
| 写入高峰时还能正常读月报吗 | [四组轮换实验](docs/benchmarks/settlement-mixed.md) 同时运行两个 API 进程和两个结算消费者。6 个上传客户端下，每轮 12 万笔流水，四轮吞吐中位数从 1,011.90 提升到 1,733.15 笔/秒。32 个客户端下，读请求正确完成数从 1,252/1,800 提升到 1,800/1,800，上传被限流的次数也增加了。 |
| 有大量旧通知时怎样保证关键任务先执行 | [通知积压对照](docs/stages/stage-16-report.md) 中，1,000 条旧通知下质量检查完成时间中位数由 9.04 秒降至 20.16 毫秒，清空全部任务由 9.04 秒增至 15.17 秒 |

![各配置的入账吞吐、最终入账 P95、读成功数与上传限流次数](docs/benchmarks/settlement-mixed.svg)

入账 P95 从客户端首次发送批次算到消费者提交，包含等待和重试。接收 202 时尚未计为入账。读流量包括月报和已预热的问数。[每轮数据](docs/benchmarks/settlement-mixed.csv) · [实验方法与局限](docs/benchmarks/settlement-mixed.md)

以上均为本机合成负载。常规检查运行 `make verify`，工作台的离线测试另需 Node.js（本项目使用 22）。已缓存镜像时，`make test-disposable` 验证真实数据库与缓存，`make test-recovery` 在专用临时实例中演练数据库重启和缓存暂停。[命令列表](Makefile) · [复现与验证范围](docs/README.md)

## 本地问数与资产治理

共享业务 API 负责审批、对账与关账。另一个可独立启动的本地工作台用于问数、资产发布和制度核对。两者的身份和会话分开管理。

本地工作台自带销售、财务、人力、供应链和风控五个业务域，包含 88 张发布表、45 项指标和 90 篇制度文档。默认使用本地规则完成问数，也支持接入兼容 Chat Completions 的模型辅助规划 SQL 和撰写回答。

### 两个工作入口

| 入口 | 可以做什么 |
|---|---|
| **业务工作台** `/workspace` | 提出业务问题，查看获准读取的数据、实际执行的 SQL 和引用的制度段落。从资产出发浏览上下游血缘，查阅自己的查询记录。 |
| **治理控制台** `/console` | 按业务域查找表和指标，检查脱敏批次并发布新表。上传制度修订、触发知识同步，查看全局审计记录并管理账号会话。 |

### 销售额里扣除退款了吗？

在自带数据中，华东分析员查到的销售额是 **200 CNY**。结果同时显示两个公式。数仓登记的是 `SUM(amount)`，现行制度写的是 `SUM(amount - refund_amount)`。工作台保留按登记公式算出的金额，并列出两份依据和修订号。展开「查看制度原文摘录」可复核公式所在的指标和执行条件。

![华东销售工作台的实际查询结果，包含金额、登记公式、制度公式和修订号](docs/figures/sales-policy.png)

### 问数与发布架构

![AtlasDataHub 的双门户、控制面、Data MCP、AtlasRAG 以及数据和文档来源](docs/architecture/dual-repo-zero-trust-architecture.svg)

**查询数据。** FastAPI 控制面识别账号和授权域，LangGraph 按问题选择 SQL 查询、指标定义或制度检索。`PolicyCompiler` 检查 SQL 涉及的表和列，再加入行级过滤与 LIMIT。因此，华东和华西分析员可以使用同一指标，各自只汇总本区域的订单。本地工作台读取 SQLite 发布快照，PostgreSQL 部署通过独立只读账号 `warehouse_ro` 执行。[SQL 编译器](services/data_mcp/policy_compiler.py)

**核对制度。** AtlasRAG 是独立的知识服务，负责本地文档解析、索引和检索。AtlasDataHub 通过 MCP Streamable HTTP 携带短效 JWT 调用 `search_domain_docs`。拿到证据后，先核对指标绑定的文档、修订号和内容哈希。版本发生变化时，再检查公式、单位和排除条件。SQL 触发终态拒绝时，助手停止该次查询、取消尚在执行的分支并记录审计。[双 MCP 查询时序](docs/architecture/dual-mcp-fanout-and-conflict-sequence.svg) · [口径核验实现](services/control_plane/services/conflict_detector.py)

**发布数据。** Dagster 将受限源数据脱敏后写入暂存表，质量检查绑定到本次处理的物理表。通过检查的批次才可切换为发布表，控制面随后登记资产绑定、质量结果和新的域版本。并发查询和缓存命中都要在交付前复核授权。[Dagster 发布流程](docs/architecture/dagster-masking-and-shadow-swap.svg) · [切表服务](services/control_plane/services/shadow_swap_service.py)

### 启动工作台

准备 Python 3.11 或 3.12、uv，以及支持本地目录 MCP 和同步的 AtlasRAG CLI。将 `atlasrag` 加入 PATH，在项目根目录打开交互式终端并执行以下命令。

```sh
make setup
export ATLASRAG_EXECUTABLE="$(command -v atlasrag)"
make workbench
```

打开终端显示的地址（默认 `http://127.0.0.1:8100/login`），用 `alice.east` 和本次启动的口令登录，选择「销售额口径与数据核验」即可复现上图。治理入口使用 `admin.gov`。共享检索服务与可选模型的配置见[运行指南](docs/guides/real-model-runtime.md)。

## 进一步了解

- **目录与血缘** · 五域样例如何组织原始表、暂存表、发布表和治理文档，以及跨域血缘如何按权限展示。[五域目录](docs/stages/stage-05c-data-report.md) · [血缘实现](services/control_plane/services/lineage_service.py)
- **检索与并发实测** · 在本地生成语料的 60 个分域问题中，54 个在前五条证据内命中目标制度（Recall@5 = 0.900）。另一组并发测试中，华东、华西各 50 个相同范围的冷请求，各触发一次数仓执行。这项统计衡量请求合并。另有带文档过滤的冲突分类测试，识别 15/15 个冲突，15 个对照均未误报。[完整结果与环境](docs/stages/stage-05d-report.md) · [原始 JSON](docs/benchmarks/latest.json)
- **开发与验证** · 依赖就绪后用 `make verify` 运行离线检查。已有独立测试数据库时，可运行 `make test-integration`。模型协议已用本机服务桩验证，真实服务商推理和 GPU 混合检索待宿主机验收。[构建入口](Makefile) · [模型接入与验证范围](docs/stages/stage-06-real-models-report.md)
