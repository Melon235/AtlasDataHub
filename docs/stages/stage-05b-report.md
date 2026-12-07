# Stage 5B · 多域受控资产编排验收

基于 Dagster 1.13.32 发布 10 个资产、3 项阻断式质量检查和 5 个作业。销售、财务、人力可分别发布或合并发布，知识治理有独立的同步作业。真实 Webserver 的 `/server_info` 返回 200，GraphQL 返回的资产键与本地定义逐项一致，三项检查均为阻断模式。

## 资产与发布边界

| 域 | 受限源（raw_restricted） | 写时脱敏暂存表（staging_derived） | 发布表（derived） |
| --- | --- | --- | --- |
| 销售 | sales_orders_raw | sales_orders_masked_staging | sales_orders_masked |
| 财务 | finance_ledger_raw | finance_ledger_masked_staging | finance_revenue_ledger_masked |
| 人力 | hr_payroll | hr_payroll_masked_staging | hr_payroll_masked |

- `services/orchestrator/catalog.py` 与 `masking.py` 定义列契约、纯内存变换、pgcrypto 表达式及质量回执。哈希使用密钥与原值生成 64 位小写十六进制；部分掩码最多保留末四位，短值全部掩盖；置空列与移除列均从空值率分母排除。薪资按千位向下分桶。
- `warehouse_materializer.py` 在内存中逐行比对预期脱敏结果，在 PostgreSQL 内用双向 `EXCEPT ALL` 校验全批次及重复数。体检覆盖空表、空值率、源数据新鲜度、敏感列原值及直通文本中的明文。检查元数据仅含计数、质量状态与问题代码等信息。
- 暂存表由写侧创建并收回公众及只读角色的权限。检查和签章在同一持锁操作中完成；内存侧绑定表对象，PostgreSQL 侧核对关系 OID。印章绑定资产列契约、目标表和本次质量快照。阻断式检查通过后，发布步骤仍须以 `pipeline_worker` 身份调用 `ShadowSwapService`，由控制面统一提交快照、绑定、审计和域纪元。
- `resources.py`、`assets.py`、`definitions.py` 装配同一作业内的三层数仓资产与阻断检查。`knowledge_policy_documents_synced` 调用 `KnowledgeSyncService` 写入销售发布制度，经外部 `atlasrag sync` 返回修订号及内容哈希。

## 运行与部署

本地入口为 `dagster-webserver -m services.orchestrator.definitions -h 127.0.0.1 -p 3000`。未配置数据库时，每个作业运行从三个独立域的 v1 脱敏基准表及纪元 1 开始。知识资产需要可执行的 `atlasrag`，可通过 `ATLASRAG_SYNC_EXECUTABLE` 指定路径。

生产模式要求同时提供 `CONTROL_PLANE_POSTGRES_DSN`、`WAREHOUSE_WRITER_POSTGRES_DSN`、至少 16 字节的 `WAREHOUSE_MASKING_KEY` 和可写的 `SHARED_KNOWLEDGE_ROOT`。运行前需登记三域资产及列契约，准备带 `source_updated_at` 时间戳的受限源表。生产路径不初始化基准数据。Compose 的 Webserver 和 daemon 使用共享的 Dagster PostgreSQL 实例存储、知识目录和只读运维工具挂载；控制面与数仓分别使用独立数据库。初始化 SQL 禁止只读角色访问受限源与暂存 schema。

## 验证证据

| 验证项 | 实测结果 |
| --- | --- |
| 三域发布 | 真实 Dagster 物化执行三项检查，三个线上表均从 v1 切为新的脱敏批次，每域纪元从 1 到 2，逐域查到切换审计。 |
| 失败隔离 | 注入未脱敏批次后，下游发布没有物化记录，原表内容与纪元保持原值；直接调用切换服务以及伪造通过快照均被拒绝。 |
| 知识同步 | 除离线服务回归外，独立运行知识治理作业并调用真实本地 CLI，得到同步 ID、修订号、内容哈希和新纪元。 |
| PostgreSQL 适配 | FakeConnection 验证数据库和角色、事务模式、写时脱敏 SQL、撤权、签章及代际变更拒绝。Compose 配置解析通过。本轮未启动生产数据库或构建容器镜像。 |
| 静态与全量回归 | 执行 `make format`、`make verify`。格式检查覆盖 93 个文件，Ruff 通过，严格 mypy 检查 93 个文件无错误，AST 门禁通过，115 个 Git 路径中禁入项为 0。 |
| 原生离线 pytest | **725 passed，0 skipped，0 failed**，耗时 34.97 秒。包含四项双仓回环用例及新增的 Dagster Webserver 回环用例。唯一警告为 Dagster 提示测试所用的全局作业查询方法将更名。 |

VERIFY_STATUS: PASS
