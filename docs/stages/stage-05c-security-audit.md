# Stage 5C 工作台重大安全复审

确认并修复 **4 项 High，0 项 Critical**。复审依据为工作树差异、新增文件、已安装的 Dagster 代码及离线回归。本轮只处理可触发的重大问题，未做界面、命名或低危重构。

## 发现、影响与回归

下列行号指向修复后的入口。专项回归集中在 `tests/stage5c/test_stage5c_security_audit.py`。

| 编号 | 触发条件与实际影响 | 修复位置与回归用例 |
| --- | --- | --- |
| H1 · 身份与存储配置跨界 | 显式启用工作台但省略依赖时，原工厂会读取宿主 JWT 密钥和数据库配置。若与生产实例共享密钥及签发者，本地白名单管理员令牌亦可在生产实例通过验签。遗漏本地仓储适配器还可能把操作发往部署库。 | `services/control_plane/main.py:115`、`:179`、`:201`、`:215`。工作台要求独立签名配置，检测到与宿主环境密钥相同即拒绝，缺少控制库、数仓写侧或知识适配器均返回 503。空授权域检查集中到 `auth/jwt_auth.py:245` 的公共签发入口。用例为 `test_workbench_cannot_issue_with_host_key`、`test_local_token_never_falls_back_to_deployment_storage`、`test_empty_domain_principal_rejected_at_issuance`。 |
| H2 · 身份检查前无界读取 | FastAPI 原先会先缓冲会话和暂存请求，再执行处理器或依赖。匿名请求即可能耗尽控制面进程内存，与其共进程的数据服务也会受影响。 | `services/workbench/router.py:111`、`services/control_plane/api/bounded.py:21`。复用既有有界路由，在读取正文前校验回环来源和浏览器跨站标记，暂存还先校验 Bearer 身份与写角色。两条路由分别校验声明长度及累计字节数，上限均为 1 KiB。用例 `test_local_posts_bound_before_json` 检查拒绝时已读取的分块数及 401、403、413 状态。 |
| H3 · 强制退出遗留服务树与私有目录 | 原清理依赖启动器执行退出回调。启动器被强制终止时，独立会话中的服务、派生进程以及在飞同步可能继续运行，保留监听端口、密钥环境或文档视图。 | `scripts/run_workbench.py:70`、`:102`、`:169` 与 `scripts/workbench_supervisor.py:15`。独立监督进程持有临时目录，通过管道 EOF 感知启动器死亡，作为 Linux 子进程收养者终止并回收脱离原进程组的后代。启动器用 pidfd 感知 Make 任务退出，同步命令也受所有者 pidfd 与超时约束。同步视图位于本次私有目录。用例 `test_owner_death_reaps_detached_descendants_and_directory` 覆盖常驻服务和在飞同步，`test_real_workbench_fullstack_loopback_outer_owner_exit` 覆盖真实四服务关闭。 |
| H4 · 子进程重新加载宿主配置 | Dagster 1.13.32 的 CLI 会读取当前工作目录中的环境文件。原启动器继承项目工作目录，即使已裁剪环境变量，仍可能把生产 DSN、目录或其他配置加载进本地编排作业。 | `scripts/workbench_supervisor.py:85` 将服务工作目录固定到本次私有目录。用例 `test_worker_does_not_discover_launch_directory_secrets` 使用无敏感信息的标记文件及 Dagster 自身的读取函数，核验工作目录和配置隔离。 |

## 五个检查面的复核结论

1. **生产装配与会话**。生产默认无工作台页面、会话及暂存路由。角色和域来自服务端三身份白名单。已有身份接口保持独立开关。工作台写路由同时检查对端、Host、已有 Origin/Referer 和跨站标记，支持映射为 IPv4 的 IPv6 回环对端。合法本机会话可按需重新签发，令牌仍受有效期、用途和受众约束。重大问题见 H1、H2。
2. **编译后 SQL**。服务端默认省略执行计划，普通 MCP 客户端拒收意外计划。工作台成功分支可展示计划；客户端拒收带计划的失败响应，终态和撤权发布拒绝均清除业务面板。本面未发现独立重大缺陷。
3. **共享数仓与暂存**。核对角色、有效域、资产与列密级、活动状态、代际锁和签章绑定。SQLite 表名来自固定管道，列名与受信目录逐项比对，行值参数化。失败批次无印章，切换服务继续独立核验。HTTP 只收取固定字段并返回质检报告及切换请求。相关入口问题见 H2。
4. **浏览器与静态资源**。核对 DOM 文本写入、SVG 属性来源、角色切换时的取消与清屏、内存令牌，以及静态成功响应和未列名资源的 404 安全标头。Dagster 链接由同源配置端点使用固定回环地址及整数端口构造。静态目录的前提是本机安装文件受信，工作台及入湖接口均无写入该目录的路径。本面未发现独立重大缺陷。
5. **进程与隔离**。启动密钥按次生成，命令行、签发回执与报告均不含密钥。服务树清理和工作目录问题见 H3、H4。核对跨仓导入门禁、工作台资源、启动器、Makefile 与报告文案。既有兼容接口保持原名。

## 验证

已执行 `make format`、`make format-check`、`make lint`、`make typecheck` 和 `make architecture-check`。格式与严格类型检查覆盖 105 个 Python 文件，架构门禁通过，133 个已追踪路径中禁入库命中数为 0。进程死亡测试只操作各用例自行启动的进程；真实服务测试使用回环监听和临时目录。

本机离线 `make verify` 全量结果为 **761 passed，0 skipped，0 failed，0 warnings**，pytest 用时 57.17 秒。原有 751 项及新增 10 项全部通过，包含真实四服务业务闭环、外层任务退出、Dagster 与双仓 HTTP 回环。文案扫描通过，`git diff --check` 通过。

CRITICAL_HIGH_FOUND: 4
VERIFY_STATUS: PASS
