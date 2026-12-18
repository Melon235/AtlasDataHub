# Stage 8　临时资产授权和多级审批

业务场景为华东财务核对销售退款。管理员预先定义可申请的单资产策略，财务人员在自己已获准的域和密级上限内申请。通过后，现有 Data MCP 查询、助手路由及授权血缘读取看到临时策略。到期时立即停止授予，查询无需等待定时任务。

## 角色与状态

在共享会话模式下接入。可信身份系统必须提供租户、人员标识和签名角色。现有目录按部署共享，不同公司的源表和目录应分别部署。临时授权按租户及账号隔离。

- 管理员沿用治理 API，注册 `principal_match=requestable:east` 的活跃策略，仅包含一个已登记的派生资产，指定行过滤、禁用列和最高密级。此类策略只作申请模板。
- 申请人的角色包含唯一的 `department:east`。部门内任一具有 `manager:east` 的经理可以处理首签。域负责人或具有 `asset-owner:<asset_id>` 角色的资产负责人可二签。策略上限达到 CONFIDENTIAL 或 RESTRICTED 时，必须另由具有 `compliance:<domain_id>` 角色的人员会签。申请人不能自审，各签字人必须不同。
- 审批中可驳回，申请人可撤回。激活和撤销时推进域纪元。本人、域或资产负责人、适用的合规人员、平台管理员可撤销有效授权。有效期从提交时起算，范围为 60 秒至 7 天。每人上限 100 份活跃授权，同一资产最多一份。

## API

写请求要求 `Authorization` 和 `Idempotency-Key`，键由 8 至 96 位字母、数字、下划线或连字符组成。成功返回业务标识、首次生效版本、当前及首次追踪号和重放标记。申请内容及审批意见均保存在业务库，审计仅保存引用。

| 请求 | 用法 |
|---|---|
| `GET /api/v1/access/offers` | 列出可申请策略、资产和会签要求 |
| `POST /api/v1/access/requests` | 提交 `policy_id`、`duration_seconds`、`reason` |
| `GET /api/v1/access/inbox?domain=sales&state=MANAGER` | 经理、负责人、合规人员分别查看 MANAGER、OWNER、COMPLIANCE 队列，支持 after 游标 |
| `GET /api/v1/access/requests/{ref}` | 查看申请状态、版本、到期时间和历次签字 |
| `POST /api/v1/access/requests/{ref}/decisions` | 提交 `expected_version`、`action` 和 `reason`。操作为 APPROVE、REJECT、WITHDRAW 或 REVOKE |

## 验证

[离线用例](../../tests/stage8/test_access.py) 同时覆盖审批与真实 PolicyCompiler，数仓驱动使用可控替身。[临时 PostgreSQL](../../tests/integration/test_workflows.py) 使用 16 个提交线程发起 100 次同键请求，得到 1 份申请、99 次重放、100 个独立追踪号，全部关联到同一回执。批准、驳回同时竞争同一版本，只有一次决定生效。另验证授权激活后撤销。`make verify` 离线通过 924 项。运行 `make test-disposable`，包括迁移在内的 9 项集成检查通过。

[边界复核](stage-08-security-audit.md) · [授权实现](../../services/control_plane/services/access.py)
