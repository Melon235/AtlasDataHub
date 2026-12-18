# Stage 7　多进程会话和 SQL 热点读取

## 解决的业务问题

月报发布时，同一位区域经理打开多个页面。两个 API 进程需要看到相同的登录状态。两个 Data MCP 进程面对相同的冷查询，应尽量只让一个请求占用数仓。即使请求复用了数据，每次查询也要编译、审计和复核。

## 接入与容量

1. 执行 `make migrate` 升级控制库。将 `ATLAS_SHARED_SESSIONS=1` 用于所有公共 API 实例，统一签名配置、时钟和控制库。可信身份系统完成用户验证后，以服务端查出的 Principal 调用 `SharedSessions(control_uow, lambda: JwtAuthService(JwtAuthConfig.from_env())).issue(principal)`。只将返回的用户令牌交给对应用户。库中只登记摘要、到期时间及授权域。同一主体最多保留 128 个有效会话。工作台继续使用独立的本地账号。
2. `POST /api/auth/logout` 注销当前会话。`POST /api/v1/admin/accounts/{principal_id}/revoke` 要求同租户、具备相关域的 platform-admin，清除该用户全部会话并提升相关域的纪元。签发时间精度为秒，撤销当秒禁止再次签发。共享模式关闭公开签发及内部凭证导出。没有配套身份系统时，只可在可信测试夹具中签发。
3. Data MCP 同时配置 `ATLAS_SQL_CACHE_REDIS_URL`、独立随机 32 字节密钥的 64 位十六进制编码 `ATLAS_SQL_CACHE_KEY` 及每套数据环境独有的 `ATLAS_SQL_CACHE_NAMESPACE`。轮换密钥时更换命名空间。全部留空时使用进程内缓存。Redis 默认租期 9 秒，等待上限 6 秒，缓存有效期在设定值的 90% 至 100% 之间，本地命中最多额外缓存 1 秒且不超过原始截止时间。
4. 控制面和 Data MCP 的副本数由 `CONTROL_PLANE_WORKERS` 与 `DATA_MCP_WORKERS` 控制。单进程控制库连接上限为 `ATLAS_CONTROL_DB_SLOTS`，默认 10，等待 2 秒。每个 Data MCP 另有 `ATLAS_SQL_SLOTS`、`ATLAS_SQL_USER_SLOTS` 和 `ATLAS_SQL_QUEUE_SECONDS`。2+2 部署的默认上界为 40 条控制库连接和 32 条数仓读连接。另为发布、调度、迁移和维护预留连接。此处的 SQL 调度上限按进程生效。

## 验收

`make verify` 离线通过 914 项，另有 8 项集成测试单独运行。`make test-disposable` 使用本机已缓存的 postgres:17.8-alpine 和 redis:8.2.10-alpine，只绑定随机回环端口，自动销毁临时数据库。该目标也运行旧版迁移、Dagster 发布和补偿测试。Stage 7 独立容器复核 8 项全部通过。

[双进程对照](../../benchmarks/replicas.py) 使用刚发布的脱敏销售表、同一账号和同一条区域汇总 SQL，两进程各发出 25 个请求，每个进程独立校验共享会话。下表为加入控制库连接预算后的单轮实测。延迟包含授权快照、编译、审计和读取，采用最近秩，50 个样本的 P99 为最大值。

| 缓存 | 正确结果 | 数仓连接次数 | P95 | P99 |
|---|---:|---:|---:|---:|
| 各进程独立 | 50/50 | 2 | 598 ms | 609 ms |
| 进程内合并与 Redis 租约 | 50/50 | 1 | 607 ms | 619 ms |

两组各核对 50 条独立的决策审计。测试证明该负载下回源减少，观察到的延迟接近。测试没有经过 HTTP 网关、真实员工流量、检索或模型服务。不同账号仍使用独立缓存键。租约过期允许重新执行只读查询，后完成的旧持有者无法发布。

[共享会话与租约复核](stage-07-security-audit.md) · [集成入口](../../tests/integration/test_replicas.py)
