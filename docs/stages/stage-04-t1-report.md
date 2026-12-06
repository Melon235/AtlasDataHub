# Stage 4 · T4.1 双 MCP 异步客户端验收报告

本次交付两个可复用异步客户端。DataMcpClient 经进程内 HTTP 传输调用真实 FastMCP 应用的全部六个工具。AtlasRagMcpClient 经模拟 Stage 13 ASGI 服务验证请求和响应契约。原有 379 项和新增 75 项测试全部通过。

## 模块与接口

| 文件 | 职责 |
|---|---|
| `services/mcp_clients/__init__.py` | 内部客户端包入口 |
| `services/mcp_clients/transport.py` | 冻结端点配置、令牌签发 Protocol、HTTP 连接池生命周期、字节预算、JSON-RPC/SSE 解包及类型化异常 |
| `services/mcp_clients/data_mcp_client.py` | 六个具名异步方法、冻结的目录和查询响应、主体与结果作用域复核 |
| `services/mcp_clients/atlasrag_client.py` | 唯一工具 `search_domain_docs`、Stage 13 冻结契约和证据授权检查 |
| `scripts/check_import_boundaries.py` | 客户端包禁止导入 `services.warehouse`，涵盖绝对和包相对导入，并沿用全仓隔离规则 |
| `tests/unit/test_dual_mcp_clients.py` | 两端 ASGI 联测、恶意响应、分片与资源释放、签发和架构边界回归 |

两个客户端均以端点配置和令牌签发器构造，支持 `async with` 或显式 `await aclose()`。调用方可通过关键字 `transport` 注入 httpx 异步适配器。宿主可以复用同一客户端的连接池，每次工具调用独立签发 JWT。实际签发接口使用项目既有的双 MCP audience 类型，令牌包的受众和寿命字段为 `target_audience`、`expires_in`。

## 协议与权限验收

| 检查面 | 实现与实测 |
|---|---|
| 目的地与凭据 | 仅接收具备主机名的 HTTP(S) 地址，拒绝内嵌凭据、fragment、控制字符。配置白名单后按完整主机匹配。每次请求核对令牌的受众、寿命、trace 和会话，携带对应的 Bearer 与会话头。测试在两个 ASGI 端点分别验签并检查受众和 TTL。302 测试仅收到一次请求。 |
| 有界传输 | 每次调用分配递增的整数 RPC ID。连接与整次调用均有超时；默认 512 KiB 响应预算覆盖 JSON、SSE 通知和注释。传输请求 identity 编码，拒绝压缩响应。SSE 支持跨块事件和空启动事件，收到匹配帧即关闭响应；超限亦关闭。 |
| 响应绑定 | 匹配 JSON-RPC 版本和 ID，拒绝错误帧、重复 JSON 键以及文本与结构化内容不一致。401、403、超时、连接失败、协议错误和业务安全违例可分别识别。 |
| data_mcp 六工具 | 实测身份与作用域、资产列表、资产模式、指标定义、受控 SQL、血缘图。客户端核对 trace、会话、对象标识、域与密级；未知资产正常返回结构化拒绝。测试覆盖跨域血缘的脱敏、SQL 放行与终态阻断，阻断后底层数仓累计仍仅执行了此前获准的那一次查询。 |
| Stage 13 §5.1 | 空域、越权域在发送前拒绝；按主体密级截顶，序列化时剔除可选空字段。ASGI 端逐字段检查查询、域、有效密级、证据数量、文档约束、过滤器、缓存选项和 trace 关联。 |
| Stage 13 §5.2 与 ADR-003 | JSON 和 SSE 均覆盖 OK、EMPTY、DENIED、DEGRADED。复用冻结响应契约，核对本地调用标志、trace、数量、唯一的本地引用、每项证据的域、密级与指定文档版本。测试覆盖 TEXT_PARENT 与 TABLE，拒绝伪造锚点、外部引用、版本替换及非法 Unicode。 |

## 离线验证

运行 `make format && make verify`，使用既有依赖锁和离线 uv 缓存。标准 asyncio 事件循环与沙箱内使用本地管道唤醒的事件循环分别完成全套验证。

| 门禁 | 实测结果 |
|---|---|
| Ruff 格式检查、静态检查 | 60 个 Python 文件格式通过，lint 通过 |
| mypy strict | 60 个源文件，0 个错误 |
| AST 导入与事务门禁 | 通过 |
| 禁入库路径门禁 | 检查 83 个 Git 路径，0 个禁入项 |
| pytest | 标准事件循环 454 passed，13.90 秒；沙箱管道事件循环 454 passed，14.20 秒 |

联测全程在本地进程内完成。data_mcp 使用实际服务、中间件、编译器与执行引擎，控制面和数仓使用内存测试依赖。AtlasRAG 一侧验证的是本仓冻结的 Stage 13 协议镜像，真实部署的服务可达性与配置仍需在部署环境核验。T4.2 可直接消费结构化 SQL 决策和本地证据的 revision_id、content_hash 实现扇出及口径冲突检测。
