# Stage 5C-v2 双门户与会话安全专项复审

本轮确认并修复 **7 项 High，0 项 Critical**。每项均有独立回归用例。宿主机离线 `make verify` 全量通过 **777 项**，含真实四服务回环。

## 发现与修复

行号指向修复后的工作树。下表用例均位于 `tests/stage5c/test_stage5c_v2_security_audit.py`。

| 编号 | 修复位置 | 触发条件、影响与修复 | 回归用例 |
| --- | --- | --- | --- |
| H1 | `services/workbench/accounts.py:172` | 更换来源地址可持续消耗口令校验与审计资源，审计失败还会漏记限流次数。现先计入失败预算，再写审计。每个已知账号独立限制每分钟 32 次失败处理，未知账号共用一个预算，超额直接返回 429。 | `test_failed_auth_work_is_bounded_before_audit` |
| H2 | `services/workbench/accounts.py:218`、`:296` | 系统时钟回拨时，按当前秒生成的吊销截止值可能早于旧令牌的签发时间。新登录还可能长时间占用工作线程。现清退目标账号的活动会话，取当前时间、已有截止值和已签发时间的最大值；同秒重签至多等待一次，较大回拨直接返回 503。 | `test_rollback_of_wall_clock_cannot_revive_session` |
| H3 | `services/workbench/accounts.py:124`、`:264` | 用户交回令牌后，审计存储故障可使该令牌继续通过验证。现先按 JTI 移除该会话，再提交审计。审计失败仍向调用方报告错误，同账号其他会话继续有效。每个账号最多登记 128 个活动会话。 | `test_logout_audit_failure_still_retires_only_surrendered_session` |
| H4 | `services/workbench/accounts.py:124`、`:273` | 管理员吊销一个账号时，慢事务持有全局验签所需的锁，可阻塞其他主体，连带卡住请求入口。现只在短临界区更新内存，事务期间暂停目标账号的验证。提交成功后清退目标会话，其他账号可持续验签。 | `test_slow_revocation_does_not_hold_verifier_lock` |
| H5 | `services/workbench/static/app.js:416` | 登出请求与页面读取共用取消信号，导航可能在服务端确认吊销前中断请求。现以独立的同源 `keepalive` 请求交回令牌，收到 204 或令牌已失效的 401 并读完响应后，才清除对应会话并跳转。503 保留重试机会。 | `test_logout_survives_view_reset_and_waits_for_receipt` |
| H6 | `services/control_plane/main.py:167` | 浏览器可领取独立的下游 MCP 凭据。父会话即使已登出或被管理员吊销，下游凭据仍可在剩余有效期内使用。工作台现在拒绝向浏览器签发两个受众的内部令牌，由服务端扇出组件持有凭据。 | `test_browser_session_cannot_export_independent_mcp_credentials` |
| H7 | `services/control_plane/api/v1.py:175`、`:254` | 切表和若干治理写路由会在拒绝无写权限的请求前缓冲正文，调用者可消耗控制面进程内存。现先验证写角色，再对声明长度和实际接收字节执行 256 KiB 上限。测试验证无权者得到 403，有权者声明超限得到 413，两种情况均未读取正文。 | `test_governance_writes_authorize_before_body` |

## 五个检查面

1. **认证与限流。** 未限流的已知及未知账号均执行 scrypt 和恒时摘要比对。每个账号使用独立随机盐。登录正文上限为 1 KiB，配置口令上限为 256 个 UTF-8 字节。审计记录及 HTTP 错误均未包含口令、盐或摘要。跨来源失败预算和时钟回拨见 H1、H2。
2. **登出、吊销与在飞响应。** 覆盖单会话登出、管理员自吊销及吊销他人、同秒重签、审计故障与交付前再验签。已登出的会话无法取得在飞问数结果。浏览器报告的 `ERR_ABORTED` 本身不能确认服务端是否已提交；H5 的回归直接运行实际前端处理函数，控制导航和响应顺序，核验何时清除凭据。
3. **双门户与行权限。** 普通账号访问治理配置、账号管理及写接口均被拒绝。相同 SQL 查询同一销售表，东区返回 200，西区返回 700，两者分别首次未命中、再次命中各自缓存。旧免密会话路由返回 404，生产默认未挂载本地账号或门户。
4. **前端与静态资源。** 检查了安全 DOM 写入、SVG 节点文本与坐标、门户切换和登出清屏。凭据仅驻留内存。三个门户页面及白名单静态资源具备同源 CSP、禁止嵌套、禁 MIME 嗅探和禁止缓存响应头。此面修复见 H5。
5. **进程与隔离。** 上阶段的独立签名密钥、读正文前的检查、子进程收养与回收、私有工作目录均有回归覆盖。真实四服务业务流程及父进程退出清理通过。跨仓导入门禁与工作台文案扫描通过。

## 验收

本轮已执行 `make format`、`make format-check`、`make lint`、`make typecheck` 和 `make architecture-check`。109 个 Python 文件通过格式与严格类型检查，禁入库门禁检查 149 个 Git 路径，命中 0 项。

宿主机离线 `make verify` 实测 **777 passed，0 skipped，0 failed**，pytest 用时 **76.22 秒**。包含原有 770 项与新增 7 项，以及双仓 HTTP、Dagster 和工作台回环用例。浏览器登出竞态由前端处理函数回归验证，本轮未另行开展人工浏览器复测。

CRITICAL_HIGH_FOUND: 7
VERIFY_STATUS: PASS
