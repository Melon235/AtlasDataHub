# Stage 12　跨月份报表订阅与可靠投递

华东经理可以直接关注销售月报，无需先提异议。区域经理通常希望在新版发布时马上收到提醒。财务可以选每月结账日上午八点接收当时最新的一版。两个岗位打开的都是投递时确定的版本。后续更正会保留原件，并标记原件已非当前版本。

## 接入

沿用共享会话模式。先为两个服务进程加载部署环境变量，再升级控制库到 Alembic 版本 `20261219_0007` 或后续版本，更新所有 API 和 Worker。历史月报按月份回填最新指针。原有账号须经受信签发器重新登录一次以登记可用于后台任务的身份。生产环境需要提供所选时区的 IANA 时区数据。

```bash
make migrate
ATLAS_SHARED_SESSIONS=1 uv run --frozen --offline uvicorn services.control_plane.main:app
# 在另一个终端启动相同控制库上的进程，可运行多个副本
uv run --frozen --offline python -m services.control_plane.worker
```

以下路径使用 `/api/v1` 前缀、员工会话和本人身份。所有写操作带 `Idempotency-Key`。同键同内容返回原收据，每次请求保留独立审计。更改命令还要求 `expected_version`。

| 操作 | 路径及请求 |
|---|---|
| 关注某份月报所属的域、区域和指标 | `POST /reports/{id}/subscriptions`，即时推送用 `{"frequency":"PUBLISHED"}` |
| 每月最后一天北京时间 8 点收取最新月报 | 同一接口传 `{"frequency":"MONTHLY","day":31,"minute_of_day":480,"timezone":"Asia/Shanghai"}` |
| 查看自己的订阅 | `GET /subscriptions?domain=sales`，按返回的最后一个 record_id 传 after 翻页 |
| 暂停、恢复、改期或取消 | `POST /subscriptions/{id}/changes`，示例为 `{"expected_version":1,"action":"RESCHEDULE","schedule":{"frequency":"WEEKLY","day":1,"minute_of_day":540}}`。其他 action 为 PAUSE、RESUME、CANCEL |
| 收取、阅读、签收 | `GET /notices?domain=sales` 中选择 REPORT_DELIVERY，使用该通知的 record_id 调用 `GET /report-deliveries/{id}`，再调用 `POST /report-deliveries/{id}/ack` |
| 排查失败 | 本人可用 `GET /jobs?domain=sales&state=BLOCKED` 查看原因。暂停的订阅经重新授权后可恢复。排查基础设施失败沿用 [Stage 9](stage-09-report.md) 的任务管理接口 |

同一账号对同一系列只保留一份配置。取消后可用新的幂等键重新订阅。暂停和取消阻止后续投递，已收到的历史版本保留，读取仍需通过当下授权和原身份版本检查。日报使用 DAILY，周一到周日依次为 1 到 7，月末按当月最后一天截短。支持上海、纽约、伦敦和 UTC 四个时区。夏令时缺失时刻顺延一小时，重复时刻只取第一次。停机跨越多个周期时只补最近一个时间点。

## 一次发布如何到达 100 人

```mermaid
sequenceDiagram
    participant P as 发布人
    participant DB as 控制库
    participant S as 调度器
    participant W as 投递 Worker
    participant U as 订阅者
    P->>DB: 月报版本、系列序号、一个分发记录同事务提交
    loop 每批最多 32 人
        S->>DB: 锁定进度行并按主键读取下一批
        S->>DB: 任务、发件箱事件、投递引用和游标一并提交
    end
    W->>DB: 领取事件和任务，确认租期及执行代次
    W->>DB: 重查身份、订阅代次、报表版本、审批权限和域纪元
    W->>DB: 原子写入站内信、回执、任务终态及审计
    U->>DB: 通过控制面重新验权，读取固定版本并签收
```

- 发布首版、数据刷新和异议更正都推进系列序号。首次订阅或恢复只接收此后发生的即时事件。旧月份更正不回退最新月份指针。与异议申请人收到的工单结案通知分别去重。
- 定时订阅通过独立闹钟行领取。推进下一次触发时间不修改员工看到的配置版本。每份订阅和每个时点或版次只有一条投递记录。晚到且已被新版取代的任务停止投递。
- 同一报表的注册、同一版本的投递分别用事务级非阻塞锁协调。注册在进程内按键排队。竞争失败后释放连接再退避。收件人、授权和最终效果均在可串行化事务内核验。只有发件箱转发与单任务领取使用读已提交、行锁跳过和版本条件更新。
- 任务不保存令牌。受信登录负责更新身份版本。单端退出保留明确委托的订阅，管理员撤权及身份变化使旧委托失效。重新确认也无法使用旧身份版本的投递链接。重新编译被终态拒绝时，任务、拒绝审计与暂停订阅一同落库。

## 验收口径

本阶段运行 `make verify` 通过 994 项离线测试，另有 19 项集成用例在 `make test-disposable` 中全部通过。`make test-backend` 的 86 项属于离线集合。

[原生测试](../../tests/integration/test_subscriptions.py) 使用 PostgreSQL 17.8、两个独立控制库连接池和合成订单。100 个线程同时创建不同员工的订阅。提交更正后仅登记一个分发进度行。首批 32 人完成入队，换成 6 个竞争消费者续跑，四批累计 100 人。核验 100 个不同收件人、100 条通知和对应执行回执。另有 16 次同键提交得到 1 份订阅及 15 次重放，16 个定时调度竞争者中 1 个推进时钟。前三项订阅用例连同既有租期接管用例，在三组全新的临时数据库中均通过。以上为本机线程与数据库竞争结果，未测企业线上吞吐或外部邮件送达率。

[财务流程](../../tests/integration/test_finance_journey.py) 实际执行审批、订阅、修订、签收、撤权及再读拒绝。制度和模型使用受控响应。通知仅在站内投递。用户收件箱可按域翻页，业务内容需通过受控阅读接口取得。

```bash
make test-backend
PYTEST_ADDOPTS='-k "subscription or finance_journey or reclaimed_lease"' make test-disposable
make test-disposable
make verify
```

[复核与开发中发现的问题](stage-12-security-audit.md) · [面试与复现入口](backend-portfolio.md)
