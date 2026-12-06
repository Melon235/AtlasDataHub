# Stage 0B / 1 / 1.5 重大漏洞专项复审

2026-12-06。审查指定生产代码后确认 **0 项 Critical、3 项 High**，三项均已定向修复。评级依据是可达代码路径、所需前提和对信任边界的影响。本次没有检查线上部署，也没有发现可证明线上已发生利用的证据。以下行号指修复后的工作树。

## 发现与修复

| 编号 | 严重度 | 文件与修复位置 | 触发条件、调用路径与影响 | 修复及回归 |
| --- | --- | --- | --- | --- |
| H1 | High | `services/control_plane/auth/jwt_auth.py:89`，配置来源见 `deploy/.env.example:25` | 部署沿用仓库公开的示例 HS256 密钥时，`JwtAuthConfig.from_env` 原先仅校验字节长度，示例值可通过。控制面与 MCP 均依赖该共享密钥验签，因而该配置下，签名无法区分可信签发方与知道示例值的人。使用独立密钥的部署不具有此前提。 | 配置层显式拒绝已发布的示例密钥，并在长度检查中排除首尾空白。沿用该配置的实例现在会在解析鉴权配置时返回 503，须为相应签发方与验签方配置独立生成、彼此一致的密钥。测试直接读取实际示例，验证 `AUTH_MISCONFIGURED`。 |
| H2 | High | `services/control_plane/auth/jwt_auth.py:457` | `InternalMcpAuthMiddleware` 调用 `verify_internal_mcp_token` 时，原逻辑验证签名、当前有效性、受众和用途，但没有比较签发与过期时间。受信签发方若错误签发超过 300 秒的内部令牌，该接收端会在规定寿命之后继续接受尚未过期的凭证。项目自带签发器原有的 300 秒限制仍有效。 | 验签后、建立 MCP 调用上下文前，要求整数时间戳且 `0 < exp - iat <= 300`。接收端边界测试使用已验签声明夹具，覆盖 300 秒通过、301 秒返回 403。已有测试另行覆盖真实签名验证。 |
| H3 | High | `services/control_plane/services/governance_service.py:138`、`:143`、`:348`、`:467` | 冻结契约允许某列的密级高于资产。原先资产列表、搜索和详情只核对资产级密级，再返回完整 `schema_columns`。能访问资产的低密级主体可读到高密级列名、类型及派生表达式。具有治理写角色的同域主体还可用整资产替换删除高密级列的脱敏规则；幂等重放同样只检查资产级密级。直接影响是控制面元数据泄露与治理规则被非授权修改。 | 三条读路径只投影可见列。资产更新同时核对新旧资产的全部列，重放核对请求与当前资产；写入整资产绑定或质量核验时也要求覆盖所属资产的列密级。HTTP 回归覆盖不同密级下的读结果，以及替换写、重放、绑定和质量写入的拒绝；最后核对权威实体、epoch 和审计条数。 |

## 审查范围与核心检查项

| 文件或目录 | 检查项 |
| --- | --- |
| `services/control_plane/auth/jwt_auth.py`、`services/data_mcp/server.py` | HS256 固定算法与签名验证、可信密钥配置、issuer / audience / token use、过期与寿命、Bearer 头、演示签发开关、trace 与 MCP 会话绑定、请求上下文恢复 |
| `services/control_plane/schemas/contracts.py` | 域和密级收窄、字段级脱敏契约、本地引用格式、禁止外部证据、SQL 决策终态约束 |
| `services/control_plane/services/governance_service.py`、`services/control_plane/api/v1.py`、`services/control_plane/main.py` | 鉴权依赖、读写角色、当前及历史域、密级、主键匹配、幂等重放授权、审计可见性、惰性连接与请求结束关闭 |
| `services/control_plane/repositories/{errors,idempotency,protocols,governance,postgres,uow,memory}.py` | 写冲突分类、存储指纹与身份校验、参数化 SQL、保存点与外层提交、回滚后的连接状态、快照发布、跨域双边 epoch、重试时新建 UoW |
| `migrations/versions/20261203_0001_stage0b_control_plane_init.py` | 七表主外键、域内唯一键、JSONB、epoch 与审计约束；将七个仓储 DTO 的全部 70 个投影列名与迁移 DDL 逐项比对，均有对应列 |

事务与 SQL 路径还通过原有的过期快照、提交失败、审计失败回滚、幂等重放、16 线程反向迁移以及 Fake psycopg 参数绑定测试复核。上述范围内未确认其他 Critical / High 问题。仅修改了鉴权与治理服务两个生产文件；本次未处理低危细节、代码风格或过度设计事项。

## 离线验收

新增的离线回归位于 `tests/unit/test_security_audit.py:31`、`:46`、`:81`。独立断网命名空间保留 TestClient 所需的本地通信。实际执行命令如下。

```sh
unshare --user --map-root-user --net env UV_CACHE_DIR=/tmp/atlasdatahub-t11-uv sh -c 'make format && make verify'
```

| 门禁 | 最终结果 |
| --- | --- |
| Ruff 格式检查、lint | 36 个文件格式通过，lint 全部通过 |
| mypy 严格模式 | 36 个源文件，0 个问题 |
| architecture-check | 退出码 0 |
| pytest | **68 passed in 2.47s**，含原有 64 项与新增 4 项 |

完整命令退出码为 0。验收无需公网、Docker 或外部密钥。真实 PostgreSQL 服务的锁调度与部署侧实际密钥状态不在此次离线验证的证据范围内。
