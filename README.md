# AtlasDataHub

**多域数据与知识治理中台**。销售分析员问“华东销售额按哪版制度核算”，系统从发布表取数，同时查找有权阅读的本地制度。若数据库仍按 `SUM(amount)` 汇总、现行制度已经要求扣除退款，回答会并列展示登记公式、文档修订号、本地出处与口径冲突。相同 SQL 换成华西账号执行，行过滤条件、缓存空间与结果随身份改变。

![双仓、双门户与基础设施边界](docs/architecture/dual-repo-zero-trust-architecture.svg)

## 一次查询经过哪些防线

| 能力 | 行为与验收证据 |
|---|---|
| 身份与授权 | 密码经独立盐 scrypt 校验。短效内部 JWT 绑定目标 MCP、主体、追踪号及会话。账号撤权推进域纪元，执行中与缓存命中的结果在发布前复核。 |
| SQL 编译 | PostgreSQL AST 检查每张表与列，受控派生表包裹 RLS 谓词，限定行数、响应字节与执行时间。数据库使用独立只读账号。 |
| 双 MCP | 本仓与 AtlasRAG 物理独立运行。并行数据和知识分支遵循 ADR-003。SQL 终态阻断会取消并等待兄弟分支结束，重试预算归零。 |
| 答案与制度 | PDF、DOCX、XLSX、MD、TXT 提供本地证据。先核对治理文档归属、修订和哈希，出现漂移再检查现行公式、单位、排除条件与废止状态。 |
| 血缘与运维 | 有向图保留跨域拓扑，隐藏节点使用请求级不透明标识。编排通过质量门禁与原子切表推进发布版本，异常通过回执恢复。 |

![从问数、双 MCP 扇出到终态与受控交付](docs/architecture/dual-mcp-fanout-and-conflict-sequence.svg)

## 账号、门户与目录

本地工作台从 `/login` 登录。业务账号进入 `/workspace` 使用问数、血缘和个人审计。管理员还可进入 `/console` 检索目录、发布脱敏资产、入湖制度、审阅全局审计及吊销令牌。生产控制面默认关闭本地账号与工作台挂载。

| 账号 | 业务范围 | 密级与行范围 |
|---|---|---|
| `alice.east` | 销售 | INTERNAL · 华东 |
| `alice.west` | 销售 | INTERNAL · 华西 |
| `bob.finance` | 财务 | CONFIDENTIAL |
| `carol.hr` | 人力 | CONFIDENTIAL |
| `admin.gov` | 五域治理 | RESTRICTED |

| 域 | 原始表 | 暂存表 | 发布表 | 指标 | 制度文件 |
|---|---:|---:|---:|---:|---:|
| sales | 20 | 20 | 20 | 9 | 18 |
| finance | 20 | 20 | 20 | 9 | 18 |
| hr | 16 | 16 | 16 | 9 | 18 |
| supply_chain | 16 | 16 | 16 | 9 | 18 |
| risk_compliance | 16 | 16 | 16 | 9 | 18 |
| **合计** | **88** | **88** | **88** | **45** | **90** |

264 项表资产形成 368 条有向血缘边，控制面登记 128 条角色与资产策略。工作台的不可变 SQLite 代际快照仅挂载 88 张发布表，读者固定代际直至查询结束。真实数仓使用 PostgreSQL 17.8 写侧物化与只读侧授权。

![从受限源经写时脱敏、质量校验到原子切表和失败补偿](docs/architecture/dagster-masking-and-shadow-swap.svg)

## 测量结果

固定检索题集包含每域 12 问，排名查询不提供目标文件名。逐文件解析另行检查 20 PDF、18 DOCX、18 XLSX、18 MD 和 16 TXT，核对正文与表格锚点。工作台测试使用临时目录、内存控制面、SQLite 以及独立的真实知识进程。PG、Redis 与 Dagster 真库行为由单独的集成门禁验证。

| 测量 | 样本与实测结果 |
|---|---|
| 检索与冲突 | 90/90 文件返回证据；74/74 表格文档通过锚点检查。60 问 Recall@5 **0.900**，MRR **0.900**。15 阳性、15 干扰，精确率与召回率均 **100%**，误报 **0/15**。 |
| B1 延时 | 24 对请求。编译 P50 **3.50 ms**，只读快照执行 P50 **2.12 ms**。问数冷/热 P50 **85.22 / 73.94 ms**，中位加速比 **1.15×**。 |
| B2 混合权限 | 96 路，**26.10 请求/秒**，P99 **3.65 s**。无效令牌拒绝 4 次，已登录账号跨门户或跨域拒绝 12 次。越界标记、身份错配和 HTTP 500 均为 **0**。 |
| B3 同域 RLS | 华东与华西各 50 路冷未命中汇合，各执行 **1** 次数仓查询。华东全部 **200**，华西全部 **700**；第二轮 100 次全命中缓存。 |
| B4 撤权 | 撤权调用 **597 ms**。完成后旧令牌 **60/60** 被拒，华西账号 **60/60** 返回正确结果。 |
| B5 切表 | 24 个读者，206 次读取，两次发布。华东汇总 **200 → 320 → 420**。不合格批次收到 422。跨纪元拒绝交付 16 次，成功交付均来自完整代际。 |
| B6 知识更新 | 50 路，真实同步 **1.56 s**，读取 P99 **2.49 s**。直连检索 DEGRADED 1 次、OK 24 次。问数 DENIED 22 次、OK 3 次。同步后三次读到新修订。 |
| B7 终态与取消 | 六类固定只读输入共 20 次拒绝，20 次合法业务成功。终态审计 **20/20**，重试、证据泄露与未结算分支均为 **0**。6 个响应报告兄弟取消，其中 1 次受控保持知识分支在飞。 |
| 独立容器 | PG 17.8 与 Redis 8.2.10 共 **6/6** 通过，含真实 40001 重试、5 秒语句超时、排他锁等待、提交失败补偿及 Dagster 物化。 |

**SQL 验收分两层。** 20 类拒绝输入在离线编译器和 LangGraph 逐例验证。真实 HTTP 并发覆盖六类只读输入：未登记表、受限通配投影、原始来源、禁列、无表查询和非法行数。冻结矩阵另列 20 条规则，包含 RLS 放行、LIMIT 截顶、数据库权限、超时、零重试与审计。[冻结规则](.agents/rules/sql-security.md) · [分项实测](docs/benchmarks/latest.md) · [阶段报告](docs/stages/stage-05d-report.md)

## 专项复审记录

数字按阶段复审报告中的已修复发现计数。两个仓库各自维护审计记录，知识侧数字来自阶段验收交接。

| 范围 | Critical | High | 主要防线 |
|---|---:|---:|---|
| [0B–1.5](docs/stages/stage-01.5-security-audit.md) | 0 | 3 | JWT、会话与资产投影 |
| [2](docs/stages/stage-02-security-audit.md) | 0 | 5 | SQL 授权、执行与撤权 |
| [3](docs/stages/stage-03-security-audit.md) | 0 | 7 | 血缘裁剪、代际封印 |
| [4](docs/stages/stage-04-security-audit.md) | 0 | 11 | MCP 边界、取消、受控入湖 |
| [5A](docs/stages/stage-05a-security-audit.md) | 0 | 11 | 问数状态机、发布复验 |
| [5B](docs/stages/stage-05b-security-audit.md) | 1 | 7 | 写侧源对象、批量脱敏与部署 |
| [5C](docs/stages/stage-05c-security-audit.md) | 0 | 4 | 本地来源、凭据与进程隔离 |
| [5C-v2](docs/stages/stage-05c-v2-security-audit.md) | 0 | 7 | 密码、登录与会话吊销 |
| [5C-Data](docs/stages/stage-05c-data-security-audit.md) | 0 | 6 | 快照发布、五域权限与冲突检测 |
| [5D](docs/stages/stage-05d-security-audit.md) | 0 | 4 | 金丝雀可见面、已认证越权验收、终态取消见证与凭据保护 |
| AtlasRAG 13 | 1 | 11 | 企业知识 MCP 与身份边界 |
| AtlasRAG 13.5 | 0 | 9 | 五格式本地解析与检索 |

## 本地运行与独立验收

准备 Python 3.11 或 3.12 及 uv。首次设置需要已有依赖缓存或可访问依赖源。真实知识服务需要本机安装兼容的 CLI，通过 `ATLASRAG_EXECUTABLE` 指定可执行文件。

```sh
make setup
make verify
make workbench
```

启动后打开终端给出的回环入口，使用本次运行的本地口令。默认工作台端口 8100，Dagster 编排台端口 3000。停止启动器会关闭其托管的子进程并回收临时目录。

| 命令 | 范围 |
|---|---|
| `make benchmark` | 创建独占随机端口的工作台，运行 B1–B7，生成 [JSON](docs/benchmarks/latest.json) 与 [Markdown](docs/benchmarks/latest.md)。安全或正确性断言失败时以非零码退出。 |
| `uv run --frozen --offline python -m benchmarks.run_all --profile quick` | 较小并发的协议烟测，单独输出到 `docs/benchmarks/quick/`，完整准确度题集保留在 full 模式。 |
| `make infra-up-core` | 使用 `deploy/.env` 与 Compose 启动共享基础设施。初始化脚本隔离原始、暂存和发布 schema。 |
| `make test-integration` | 显式开启 PG 迁移、序列化冲突、读权限与超时、切表补偿、Dagster 真库物化、Redis TTL 六项测试。默认 `make verify` 排除 integration。 |

容器验收前在专用测试环境设置 `ATLAS_INTEGRATION_CONTROL_PLANE_DSN`、`ATLAS_INTEGRATION_WAREHOUSE_WRITER_DSN`、`ATLAS_INTEGRATION_WAREHOUSE_RO_DSN`、`ATLAS_INTEGRATION_REDIS_HOST`、`ATLAS_INTEGRATION_REDIS_PORT`。控制面 DSN 使用 PostgreSQL URL。测试在唯一 schema 中执行迁移往返，在数仓创建本次运行独占的对象。全部连接参数齐备才会访问基础设施。

阶段交付可从[控制面](docs/stages/stage-01.5-report.md)、[数据 MCP](docs/stages/stage-02-report.md)、[血缘与切表](docs/stages/stage-03-report.md)、[知识协同](docs/stages/stage-04-report.md)、[问数](docs/stages/stage-05a-report.md)、[编排](docs/stages/stage-05b-report.md)、[双门户](docs/stages/stage-05c-v2-report.md)、[五域数据](docs/stages/stage-05c-data-report.md)及[并发与基础设施验收](docs/stages/stage-05d-report.md)进入。
