# Stage 5C-v2 · 账号认证与双门户

工作台使用运行实例独立的账号目录、随机盐和 scrypt 校验。登录页提示从启动终端取得初始口令，支持按账号通过环境变量覆盖。分析员进入业务工作台；平台治理管理员可进入控制台并切换业务视图。

## 设计依据

读取本机两套 Apple Design Skill。dickwu 的 macOS、Layout、Typography、Color、Materials 与 Liquid Glass 指导导航材质、字号层次与内容留白；Sidebars、Split Views、Toolbars、Lists and Tables 用于门户导航、血缘详情和可筛选分页目录；Managing Accounts、Generative AI 与 Accessibility 用于显式登录退出、来源与执行计划披露、键盘操作和减少动态效果。emilkowalski 的 Apple Design 与 UI Cheatsheet 用于即时按压反馈、等宽数字与直接拖拽。资源全部由控制面同源提供。

## 认证、权限与使用

运行 `make workbench` 后打开 `http://127.0.0.1:8100/login`。交互终端首次输出各账号的随机初始口令。环境覆盖键按账号转换，例如 `WORKBENCH_PASSWORD_ALICE_EAST`。浏览器刷新后需重新登录。账号目录与吊销状态仅用于本地单进程控制面，启动器每次生成独立签名密钥。

| 主体 | 门户 | 数据范围 |
| --- | --- | --- |
| alice.east / alice.west | 业务工作台 | sales · INTERNAL，分别应用 east / west 行过滤 |
| bob.finance | 业务工作台 | finance · CONFIDENTIAL |
| carol.hr | 业务工作台 | hr · CONFIDENTIAL |
| admin.gov | 默认治理控制台，可进入业务工作台 | sales、finance、hr · RESTRICTED |

五个账号独立加盐，scrypt 派生结果采用恒定时间比对。相同来源和账号在一分钟内五次失败后进入一分钟冷却。退出吊销单个 JTI；管理员吊销会话时，在一个工作单元中递增受影响域纪元并写审计，再于同一临界区推进签发时间下限。同秒旧令牌也失效。问数在交付结果前再次核验会话。原免密入口返回 404，生产默认不挂载两个门户或账号管理接口。

业务门户提供问数、血缘和个人审计；治理门户提供可分页筛选的资产与指标目录、质量门禁与切表、制度入湖、全局审计与账号吊销。页面仅在内存中持有 Bearer 凭据。发布与入湖继续调用原有治理接口。

## 交互实现与验证范围

- `sidebars.md`、`toolbars.md` 的 Best practices 落在分门户导航与上下文工具栏。大图使用 0.4–2.2 倍指针锚定缩放、指针捕获平移、节点搜索、适应画布与可关闭的详情栏。
- `managing-accounts.md` 的 Best practices 落在明确登录、可见退出和吊销确认。查询默认呈现数值和口径冲突；治理后 SQL、修订依据及执行路径可按需展开。
- 账号回归覆盖第五次失败的 429、角色拒绝、单会话登出、同秒账号吊销、提交失败的回滚和在飞问数发布复验。实际编译器与内存数仓对同一条 SQL 返回东区 200、西区 700，各自的两次查询分别为 MISS 和 HIT。

## 验证结果

`make format`、`make format-check`、`make lint`、`make typecheck`、`make architecture-check` 均通过，静态 Python 检查覆盖 108 个文件。另行通过 JavaScript 语法检查、工作台文案扫描与 `git diff --check`。

沙箱离线执行未筛选的 `make verify`，使用 POSIX 管道唤醒 asyncio 测试循环。pytest 共收集 770 项，763 项通过，7 项因系统禁止创建回环套接字而跳过。待宿主机复验的是双仓 HTTP 四项、Dagster 一项、四服务业务与进程清理各一项。四服务用例已覆盖东西区登录、查询与缓存隔离、登出、治理发布、制度同步、账号吊销及审计。真实浏览器逐屏验收由编排器执行。

VERIFY_STATUS: READY_FOR_NATIVE_LOOPBACK
