# Stage 5C · 治理与智能问数工作台

运行 `make workbench`，在浏览器打开 `http://127.0.0.1:8100/`。默认端口为控制面 8100、结构化数据 MCP 8101、制度知识 MCP 8102、Dagster 3000。启动器支持自定义端口和 `--no-dagster`。如知识服务可执行文件不在约定位置，设置 `ATLASRAG_EXECUTABLE` 指向本机安装。

## 交付与运行边界

| 组件 | 职责 |
| --- | --- |
| `services/workbench/{contracts,runtime,router}.py` | 三域目录与角色、实时数仓、暂存质检、回环会话及静态资源白名单 |
| `services/workbench/static/{index.html,app.css,app.js}` | 原生问数面板、交互 SVG 血缘、发布与入湖、审计筛选及定时刷新 |
| `services/control_plane/{main,seed,auth/jwt_auth}.py` | 显式装配工作台、复用既有令牌签发与受控内存查询实现 |
| `services/data_mcp/server.py`、`services/mcp_clients/data_mcp_client.py`、`services/assistant/{state,service}.py` | 本地服务端与客户端均显式启用后，成功查询可向面板传递编译器生成的 SQL。拒绝与终态阻断响应清除执行计划 |
| `scripts/run_workbench.py`、`Makefile`、`pyproject.toml` | 四服务启动、探活与关闭，静态文件随 Python 包分发 |
| `tests/stage5c/` | 无套接字安全与契约回归、真实四服务回环联测 |

生产控制面默认关闭工作台。启用后的会话端点校验回环对端、请求主机及浏览器提供的 Origin 和 Referer，按服务端白名单签发身份。浏览器仅在内存保存令牌，切换身份会取消旧请求并清除该身份的结果。页面和静态资源统一使用同源 CSP、禁止嵌框、禁止 MIME 嗅探、无来源转发及禁止缓存策略。

本地控制面与数据 MCP 共用同一目录和线上表代际。启动器退出后会清除临时知识目录与 Dagster 运行目录。Dagster 子进程加载 Stage 5B 资产定义，独立作业使用自身资源。页面上的批次发布在工作台共享数仓中执行。

## 端到端验收

| 场景 | 实际观测 |
| --- | --- |
| 智能问数与冲突 | Alice 首查华东销售额为 200 CNY，再查命中缓存。执行 SQL 含华东行过滤、`OFFSET 0` 和有界 `LIMIT`。登记公式 `SUM(amount)` 与制度公式 `SUM(amount - refund_amount)` 触发 CRITICAL，带 L1 本地依据。 |
| 跨域与终态阻断 | Alice 查询财务指标得到 DENIED，Bob 在财务域查询结果为 20%。受限表查询返回 TERMINAL_BLOCK、重试预算 0，审计可以按同一追踪 ID 查回。 |
| 血缘与影响 | 管理员从财务汇聚资产向上四跳可见人力原始源及销售暂存节点。Alice 的销售图保留连边，用不透明节点替换隐藏来源。浏览器可切换方向与深度，点击节点查看详情和下游影响。 |
| 写时脱敏与切表 | 未脱敏批次被实际切换接口以 HTTP 422、MASKING_NOT_VERIFIED 拒绝，销售纪元仍为 1。通过质检的批次由表所有者签章，发布后纪元变为 2；同一问题首次查询错过旧缓存，返回 320 CNY。 |
| 入湖与审计 | 通过知识入湖接口更新销售制度，由真实 CLI 同步。销售纪元变为 3，正在运行的知识 MCP 返回与同步回执一致的新修订号和正文。审计流可按身份授权范围查询发布、问数与安全阻断记录。 |

## 验证

已运行 `make format` 和 `make verify`。格式、lint、严格类型、AST 边界、禁入库检查与 pytest 均纳入全量门禁。真实回环用例检查服务退出后的子进程、线程及临时目录清理。浏览器验收覆盖工作身份切换、终态阻断、血缘重绘、两类发布回执、入湖与复查、审计表格以及窄屏布局。

本机离线全量结果为 **751 passed，0 skipped，0 failed**，pytest 用时 40.17 秒。原有 743 项及本阶段新增 8 项全部通过，含真实 Dagster、双仓 HTTP 和四服务工作台回环用例。Ruff 格式与静态检查通过，mypy 严格检查通过 102 个 Python 文件；架构检查通过，133 个已追踪路径中禁入库命中数为 0。文案扫描另行覆盖本阶段新增的工作台目录、启动脚本、Makefile 与本报告。

Chromium 实测桌面视口 1440 × 1000，移动视口宽 390 像素、文档宽 390 像素。交互检查期间页面脚本异常数为 0。

VERIFY_STATUS: PASS
