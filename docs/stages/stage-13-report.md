# Stage 13　可恢复的月报明细导出

财务人员签收更正后的华东月报，需要把本月订单交给核算同事复核。月报总额从 200 元更正为 180 元，导出应保留成交金额、退款、净额与本版实际计入金额。原始联系方式不进入文件。临时审批撤销后，即使员工仍持有原会话、文件编号和字节偏移，也不能继续下载。

[Stage 13 的八人对账用例](https://github.com/Melon235/AtlasDataHub/blob/97a310e8b18b30f46056d42237d5b8bcfa5764c9/tests/integration/test_finance_journey.py) 从无权限开始，经过审批、异议、复核、更正、订阅签收，再以同一会话导出和撤权。两笔明细计入 10,800 分与 7,200 分，与第 2 版月报一致。财务仍可在授权期间查看第 1 版汇总，明细仅按当前有效版生成。审批撤销后，对已有文件的全量与分段请求都返回 403。[Stage 19](stage-19-report.md) 将这条用例扩展到 13 个身份，继续核验结算清单、关账与跨期退款。

## 一份文件怎样交付

```mermaid
sequenceDiagram
    participant U as 财务
    participant API as 控制面
    participant DB as PostgreSQL 控制库
    participant W as 导出 Worker
    participant M as Data MCP
    U->>API: 选择报表版本和用途，带幂等键
    API->>DB: 查有效权限、预留名额、登记任务与 Outbox
    DB-->>API: 已有文件编号或新编号
    API-->>U: 202，可按编号查进度
    loop 每批最多 1000 笔
        W->>DB: 领取租约，核对委托、报表、批次与游标
        W->>M: 短效内部 JWT 与固定列的受控查询
        M-->>W: 有界只读结果与策略摘要
        W->>DB: 复查授权和租约，提交密文、累计金额、游标与下一页任务
    end
    W->>M: 查末键后是否仍有记录
    W->>DB: 逐块校验并核对汇总，提交整文件摘要、完成回执和通知
    U->>API: 读取文件或带 Range 续传
    loop 每个分块
        API->>DB: 重验会话、权限、有效期和文件状态
        API-->>U: 释放数据库连接后发送核验过的字节
    end
```

1. **避免重复工作**。请求收据按租户内账号、动作和幂等键保存。换键重复申请相同版本与用途时，业务唯一索引也会合并，身份版本、策略和加密密钥版本参与区分。每人最多保留 2 份，每租户 16 份。登记按租户短暂协调，竞争失败先释放数据库连接。取消立即停止可见性，清理最后一块后释放名额。
2. **允许进程退出**。普通 Worker 可转发发件箱事件，但不能领取导出任务。专用 Worker 使用 `FOR UPDATE SKIP LOCKED` 领取一页，递增执行代次，在控制库事务外访问数仓。提交时再检查租期、代次、文件版本与权限。每次成功只重置本页重试计数。超时按 1、2、4 秒退避，同页共 4 次机会。陈旧输入、权限变更、异常数据和 SQL 终态拒绝不重试。取消、超时接管或提交结果未知时，以持久化游标和任务记录为准。
3. **保证账实一致**。按地区、月份和正整数订单序号建立唯一索引。固定查询只取 `order_id`、`amount`、`refund_amount`。每页从上次末键之后继续，跳过结果缓存。单价只接受能精确换算成分的整数或十进制串。明细逐笔计算净额，按版次选择成交额或净额计入 `reported_cents`。末页之后再查 1 行并要求为空。账期、更正版、数据批次、指标摘要、策略、域纪元或委托失效时停止交付。
4. **有界存储**。每份最多 1,000,000 行、96 MiB，每块最多 128 KiB。请求起算 24 小时到期。AES-256-GCM 分块加密，独立随机 nonce，分块位置、收件人、版次与查询标识等作为认证数据。校验阶段每次读一块并续租。整文件 SHA-256、完成回执、通知和任务成功在同一事务发布。清理每次最多删 32 块，不需要旧密钥。控制库保存了业务状态、审计和回执，删除密文不会自动清除备份。
5. **有界交付**。成功响应带精确长度、ETag、文件 SHA-256、附件名和 `Cache-Control: no-store`。下载端每个块重新核验，不会在等待客户端收取时占着数据库连接。撤权无法追回已送达字节，响应开始后若授权失效会中止后续分块。客户端应检查长度及整体摘要。

## 接入与运维

在一个治理目录中，先将销售资产升级为 [monthly_sales](../../services/orchestrator/catalog.py) 对应的列契约。源表除原有字段外须提供 `report_month TEXT` 和 `order_id BIGINT`。月份用 2000 至 2099 年内的 YYYY-MM，订单键须为已核准的非敏感正整数，不能用手机号、证件号等个人标识。地区、月份和订单键都不可为空。设置 Dagster 的 `ATLAS_MONTHLY_ORDERS=1` 并重新加载作业，经脱敏、全批核验、发布和月报刷新后使用。默认关闭以兼容旧资产。

- 先排空旧 Worker，再升级控制库到 `20261219_0008`，同步更新控制面、Data MCP、编排器和两类 Worker。旧版通用 Worker 不认识导出队列。降级到 `0007` 会删除本阶段文件、任务、相关消息和命令收据，应先停止接单并处理存量。
- 控制面打开 `ATLAS_SHARED_SESSIONS=1`。通过受信签发器给员工登记 `report-exporter` 角色并配置有效的数据权限。该角色单独不能读取订单。密钥和连接串通过部署环境或密钥管理器注入，不写入命令历史或仓库。
- API 和导出 Worker 使用相同的独立随机 32 字节密钥，环境变量名是 `ATLAS_EXPORT_KEY_HEX`，值为 64 位十六进制。它应与 JWT、缓存、脱敏密钥分开。部署采用单一当前密钥，轮换应先排空并回收存量，旧文件不会自动重加密。
- 专用 Worker 需要控制库连接、内部 JWT 配置和 `DATA_MCP_URL`。数仓读取仅由 Data MCP 以 `warehouse_ro` 完成。Compose 的专用进程须显式配置 `EXPORT_CONTROL_PLANE_DSN`，缺少时退出。宿主机直接启动时，将相同的专用连接串作为该进程的 `CONTROL_PLANE_POSTGRES_DSN`。Compose 的 `exports` 配置组启动导出相关服务，常规订阅和工单仍需 `worker`。制度检索与编排按部署选择对应服务。

由数据库管理员先通过受信凭据管理流程创建独立的 `atlas_export_worker` 登录账号并设置认证方式。使用普通登录权限，禁用继承，单独授予 `CONNECT ON DATABASE control_plane`。在已迁移的控制库中，以应用表所有者身份在受信应用 schema 下执行 [角色授权脚本](../../deploy/export-worker-grants.sql)。它核验当前库和角色、数仓连接权限、会话读取和审计修改权限，配置必要的表权限。不要在共享主账号下运行导出服务。降级后重新升级需要重授新建表权限。

```bash
# 已启动数据库，准备好专用密钥、共享会话与控制库环境后
make migrate
# 通过 psql 服务配置连接已升级的控制库，使用表所有者账号
psql -X -v ON_ERROR_STOP=1 --single-transaction -f deploy/export-worker-grants.sql
# 已有已发布月报的环境可启动基础服务和两类 Worker
make infra-up-exports
# 启动包含编排和制度服务的全套环境前，先检查配置组
docker compose --env-file deploy/.env -f deploy/docker-compose.yml --profile full --profile exports config --services
# 已在宿主机加载运行环境、控制面与 Data MCP 时，独立启动导出进程
uv run --frozen --offline python -m services.control_plane.export_worker
```

## 员工接口

统一前缀为 `/api/v1`。使用本人会话，写操作必须传 `Idempotency-Key`，长度 8 至 96 位，使用字母、数字、下划线和连字符。重复使用原键只会得到原收据，重新生成需要新键。

| 操作 | 接口与返回 |
|---|---|
| 申请 | `POST /reports/{id}/versions/{version}/exports`，传 `{"purpose":"RECONCILIATION"}`。用途另支持 MONTH_CLOSE、INTERNAL_AUDIT。成功返回 202，取 `entity_id` 作为文件编号 |
| 查进度 | `GET /exports/{id}`。观察 QUEUED、WRITING、VERIFYING、READY 及行数和字节数。任务失败原因通过本人 `GET /jobs?domain=sales&state=BLOCKED` 或 FAILED 查看 |
| 找到完成通知 | `GET /notices?domain=sales`，筛选 REPORT_EXPORT，以通知的 `subject` 作为文件编号 |
| 下载 | `HEAD` 或 `GET /exports/{id}/file`。单段 `Range: bytes=65536-` 配合之前的强 ETag 作为 `If-Range`，匹配返回 206，不匹配返回完整 200，此时应从头写入 |
| 取消或删除 | `POST /exports/{id}/cancel`。写入中和已就绪都能取消，已取消或过期的文件返回 410 |

等待就绪或版次已变常见响应为 409。权限失效返回 401 或 403。非法或多段范围返回 416。名额耗尽返回 429，先释放文件并等待回收。密钥或基础设施不可用会拒绝请求。

## 验收与复现

`make verify` 离线通过 1,028 项测试。224 个 Python 文件通过格式、静态检查和严格类型检查，导入边界检查通过。Stage 7 至 13 的 `make test-backend` 通过 120 项，已包含在离线总数中。单独执行 `make test-disposable`，27 项集成测试全部通过。

在本机解析 Compose 实际配置，`worker` 与 `exports` 两组共启用 6 个服务，`full` 与 `exports` 共启用 12 个。文件密钥仅传给控制面与专用 Worker，删除专用连接串后该进程未得到默认管理员连接。此项验证限于服务配置。原生用例实际启动临时数据库、本地应用与独立导出进程。

[分页对照实验](../benchmarks/export-load.md) 记录了两档数据量和三种受控取数方式。32 个线程使用不同幂等键提交相同业务申请，得到 1 个文件编号和 1 个任务。百万行原生用例逐笔核对预期文件摘要，完整交付 1,000 个分块，合计 27,629,693 字节。独立账号复测的续跑时间为 165.51 秒，下载和校验另计 28.95 秒。10 万行组内对照各 3 次，在 SQL 一致时，将数值游标每批最多取 16 行，续跑中位数从 29.91 秒降至 16.78 秒。两池竞争测试中，24 人抢 16 个名额，8 人被限流。8 个 Worker 同时争抢一个任务，只有 1 个领到。另有 12 个读取方在首块后同时暂停，登出后均拿不到下一块。

[原生导出测试](../../tests/integration/test_report_exports.py) 与 [离线回归](../../tests/stage13) 覆盖授权、财务口径、并发申请、租约、加密、断点、清理和迁移。数据由本地构造。原生测试使用临时 PostgreSQL 17.8、Redis 8.2.10，订单读取经真实只读数仓。首次处理使用独立 Python 进程和回环 HTTP，此后通过进程内 ASGI 调用同一 Data MCP 实现。两个分段响应合并后与独立生成的预期文件逐字节摘要比对。

另用 1,001 笔样本独立测试子进程异常退出。分别在首块提交前后和最终发布提交前后中断，四个时点各复测三次。12 次均得到相同的完整文件摘要，且仅保留一份回执和一条通知。提交前中断会重读未提交的页，测试主动提前了遗留租约的截止时间。

```bash
make test-backend
make verify
make test-disposable
PYTEST_ADDOPTS='-k export_process_exit_at_commit' make test-disposable
make benchmark-exports
ATLAS_TEST_EXPORT_ROWS=1000000 PYTEST_ADDOPTS='-k report_export_concurrent' make test-disposable
```

真实容器验证要求 Docker 和本机已有固定版本镜像。默认导出 100,003 行，超过 125,000 行时临时数据库卷上限从 512 MiB 提高到 2 GiB。每轮使用独立回环端口，结束后清理。测试不使用企业数据和付费模型。

[并发与分页对照数据](../benchmarks/export-load.md) · [复核与限制](stage-13-security-audit.md) · [后端项目与面试入口](backend-portfolio.md)
