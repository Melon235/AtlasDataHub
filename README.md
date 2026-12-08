# AtlasDataHub

简体中文 · [English](README.en.md)

**AtlasDataHub 是面向分析员和数据治理团队的问数工作台。** 分析员可以一起查数和查制度，核对自己有权看到的数字按哪版口径计算。 在自带的销售数据里，华东分析员按登记公式 `SUM(amount)` 查到 **200 CNY**。现行制度要求扣除退款。工作台把数字、两版公式和本地引用放在一起，供治理人员复核。

- **业务工作台**提供问数、制度查证、权限血缘和个人审计。华东与华西账号可以查询同一张发布表，各自只看到获准的区域。
- **治理控制台**管理五域的资产与指标目录、写时脱敏、质量检查、切表发布、制度入湖和撤权。
- **模型接入**默认关闭，工作台使用本地规则。开启模型合成后，还可启用模型辅助规划。模型提出的 SQL 也要经过权限编译器。

## 一次问数如何执行

![控制面按计划并行查询数据 MCP 和 AtlasRAG 知识 MCP，交付前复核授权](docs/architecture/dual-repo-zero-trust-architecture.svg)

AtlasDataHub 负责身份、SQL 执行、指标口径和回答发布。独立部署的 AtlasRAG 负责文档解析、索引与检索。控制面通过 MCP Streamable HTTP 调用 `search_domain_docs`，用短效内部 JWT 绑定受众与身份，用 `mcp_{trace_id}` 关联会话。知识引用仅指向本地制度。默认工作台读取 SQLite 发布快照，PostgreSQL 部署使用独立的 `warehouse_ro` 账号。[双 MCP 执行时序](docs/architecture/dual-mcp-fanout-and-conflict-sequence.svg)

| 工程设计 | 行为与源码 |
|---|---|
| SQL 权限编译 | 编译器遍历 PostgreSQL 语法树，核对表、列与脱敏资产绑定，写入行级过滤和有界 LIMIT，再交给只读执行器。[PolicyCompiler](services/data_mcp/policy_compiler.py) |
| 按授权合并并发查询 | 缓存键包含主体、有效域、域纪元、策略和编译后的 SQL。相同键的冷请求可共用一次执行，命中缓存也要在交付前复核权限。[缓存键](services/data_mcp/cache.py) · [执行与复核](services/data_mcp/execution.py) |
| 终态阻断与取消 | SQL 返回终态拒绝时，协调器丢弃已到达的证据，取消并等待尚在执行的本地分支。助手记录审计，重试预算归零。[并发协调器](services/mcp_clients/fanout.py) · [状态图](services/assistant/graph.py) |
| 两段式口径核验 | 先匹配指标所属域与治理文档，核对修订号和内容哈希。发生漂移后再检查相关段落的公式、单位和排除条件，保留告警对应的本地引用。[冲突检测](services/control_plane/services/conflict_detector.py) |
| 脱敏数据发布 | 写侧将质量检查绑定到实际暂存表；切表时在锁内核验。控制面随后提交绑定和新纪元，提交失败时依据回执处理补偿。[发布流程图](docs/architecture/dagster-masking-and-shadow-swap.svg) · [切表服务](services/control_plane/services/shadow_swap_service.py) |

## 工作台实测

下表来自 Stage 5D 的一次本机 full 测量。工作台使用生成的五域语料、内存控制面、SQLite 发布快照和独立的 AtlasRAG 目录检索进程。目录含 **88 张发布表、45 项指标、90 篇制度**。[原始 JSON](docs/benchmarks/latest.json) · [B1–B7 完整结果](docs/benchmarks/latest.md)

| 验证问题 | 样本与结果 |
|---|---|
| 能检到目标制度吗？ | 每域 12 问，共 60 问。指定域、不指定文件名，Recall@5 **0.900**，MRR **0.900**。[评测实现](benchmarks/accuracy.py) |
| 能识别严重口径冲突吗？ | 指定治理文件后核验：15 个高危阳性全部识别，15 个干扰样本中 **0** 个被判高危。 |
| 相同 SQL 会跨身份共享结果吗？ | 华东、华西各 50 个同步冷请求，各执行 **1 次**数仓查询，分别返回 **200** 和 **700**。撤权实验中，撤权完成后旧令牌 **60/60** 被拒。 |
| 终态拒绝会交付什么？ | 六类输入共 20 次拒绝，**20/20** 写入审计，无证据交付。6 次报告取消了兄弟分支，其中 1 次受控保持知识分支在飞，返回时未结算分支为 **0**。 |

![24 对冷、热问数延时。热查的 P50 和 P99 更低，P95 更高](docs/figures/question-latency.svg)

24 对端到端问数中，冷查、热查 P50 分别为 **85.2 ms、73.9 ms**，P95 分别为 **94.6 ms、118.5 ms**。独立容器门禁另有 PostgreSQL 17.8、Redis 8.2.10 的 6 项历史通过记录。Stage 6 通过模拟模型响应和回环服务验证了受控规划与合成，真实模型推理和 GPU 混合检索仍待宿主机验收。[基准环境与容器记录](docs/stages/stage-05d-report.md) · [模型验收范围](docs/stages/stage-06-real-models-report.md)

## 在本机复现销售案例

准备 Python 3.11 或 3.12 和 uv。首次安装需要可用的依赖源或缓存。依赖就绪后，默认门禁离线执行，排除容器集成测试。

```sh
make setup
make verify
```

将支持本地目录 MCP 与同步的 AtlasRAG CLI 加入 PATH，在交互式终端启动工作台。

```sh
export ATLASRAG_EXECUTABLE="$(command -v atlasrag)"
make workbench
```

打开终端给出的回环地址（默认端口 8100），以 `alice.east` 和本次启动的口令登录，选择「销售额口径与数据核验」。下图截取自该账号的实际结果。**200 CNY** 来自登记公式，冲突卡右侧给出要求扣除退款的制度摘录和修订号。

![真实工作台返回 200 CNY，并对照登记公式与现行制度](docs/figures/sales-policy.png)

<details>
<summary>复现基准与容器集成测试</summary>

- `make benchmark` 使用独立端口运行完整 B1–B7，写入 `docs/benchmarks/latest.json` 和 `latest.md`。较小规模的协议烟测可用 `uv run --frozen --offline python -m benchmarks.run_all --profile quick`，输出到 `docs/benchmarks/quick/`。
- 原生数仓验证使用专用测试数据库。按部署环境配置 `deploy/.env`，执行 `make infra-up-core`。设置 `ATLAS_INTEGRATION_CONTROL_PLANE_DSN`、`ATLAS_INTEGRATION_WAREHOUSE_WRITER_DSN`、`ATLAS_INTEGRATION_WAREHOUSE_RO_DSN`、`ATLAS_INTEGRATION_REDIS_HOST` 和 `ATLAS_INTEGRATION_REDIS_PORT`，再运行 `make test-integration`。[集成用例](tests/integration)

</details>

## 深入项目

- **接入与部署**：[共享检索与可选模型运行指南](docs/guides/real-model-runtime.md) · [本地双门户](docs/stages/stage-05c-v2-report.md)
- **数据与治理**：[五域目录与语料](docs/stages/stage-05c-data-report.md) · [血缘与切表](docs/stages/stage-03-report.md) · [Dagster 写侧物化](docs/stages/stage-05b-report.md)
- **验证与复审**：[SQL 规则矩阵](.agents/rules/sql-security.md) · [并发验收](docs/stages/stage-05d-report.md) · [Stage 6 安全复审](docs/stages/stage-06-security-audit.md)
