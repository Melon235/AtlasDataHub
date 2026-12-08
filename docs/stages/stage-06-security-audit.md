# Stage 6 安全专项复审

本轮确认并修复 **7 项 High，0 项 Critical**。范围涵盖模型 HTTP 出站、受控规划、共享检索的签名与目录，以及工作台回答和证据的渲染。回归用例集中在 [test_stage6_security_audit.py](../../tests/stage6/test_stage6_security_audit.py)。

| 编号 | 影响与根因 | 修复位置与行为 | 离线回归用例 |
| --- | --- | --- | --- |
| H1 · High | 外部 HTTPS 原先只判断 URL 上的主机，域名解析所得地址未经检查。代理地址也可指向链路本地或特殊用途地址。 | [模型出站检查](../../services/assistant/llm_adapter.py#L114)对直连域名检查全部解析结果，将实际连接固定到已核验的公网 IP，保留原 Host 与 TLS SNI。代理模式限制地址，域名型服务商须显式列入白名单。共享 MCP 的 [URL 校验](../../services/workbench/contracts.py#L27)也对 HTTPS 字面量地址执行特殊地址检查。 | `test_dns_bound_to_connection_and_tls`、`test_proxy_address_policy`、`test_proxy_connect_preserves_provider_identity` |
| H2 · High | HTTPX 原先沿用 5 秒读超时，即使模型调用配置了 20 秒，合法的非流式推理也会提前失败并回退。 | [HTTP 客户端](../../services/assistant/llm_adapter.py#L272)将配置值传入传输层，同时保留整次调用的总时限。 | `test_dns_bound_to_connection_and_tls` 检查实际出站请求携带的读超时。 |
| H3 · High | 普通业务标识符末尾的字母和数字会被当作引用。包含 `SQL1` 或 `model2` 的合规回答因而被拒绝。 | [回答验证](../../services/assistant/llm_adapter.py#L317)区分标识符与独立引用，保留中文紧邻引用的用法，继续拒绝未授权引用、非规范引用及外链。 | `test_citation_boundaries` |
| H4 · High | 模型配置的结构化校验异常可带回原始输入。合法密钥含 JSON 转义字符时，模型原样回显也可能通过原有字符串检查。 | [配置异常](../../services/assistant/llm_adapter.py#L158)仅含固定错误码。模型适配器按一致的 JSON 编码检查[响应回显](../../services/assistant/llm_adapter.py#L356)，在结果交给规划或合成逻辑前拒绝。 | `test_secret_redacted_from_diagnostics_and_reply` |
| H5 · High | 模型将规则计划从表 A 改为表 B 后，旧指标、治理文档及资产仍可附着于 B 的结果，造成错误口径结论，并使纠偏读取 A 的结构。 | [模型规划](../../services/assistant/service.py#L234)一起清除原计划的关联，只从本次授权目录恢复可识别的资产。仅选择登记指标或使用其已知计算式时恢复指标与文档绑定。 | `test_new_sql_cannot_inherit_another_metric` 覆盖无编码、未知编码及模型重报旧编码。 |
| H6 · High | 复用目录时仅确认清单存在，已放宽角色权限、降低密级或改指其他文件的清单可能随工作台启动得到接受。 | [目录复用校验](../../services/workbench/knowledge_corpus.py#L237)限长解析清单，逐条比对登记路径、文档 ID、域、密级及角色。通过已打开的目录描述符校验文件，拒绝链接、重复项和权限放宽。失败时保留原文件。 | `test_reuse_rejects_invalid_publication` |
| H7 · High | 直接装配共享工作台时，遗漏或重复配置 RAG 签名密钥可合并两个信任域。显式配置独立密钥时，非工作台内部签发接口仍可能给 RAG 令牌选错签名器。 | [应用装配](../../services/control_plane/main.py#L125)强制共享工作台提供独立签名配置。[内部签发接口](../../services/control_plane/main.py#L211)按受众选择相应签名器。 | `test_shared_signer_required_and_separate`、`test_explicit_rag_signer_is_used_by_token_endpoint` |

## 其他核查结论

- 锁定版本 HTTPX 0.29.0 将无尾斜杠代理地址的 `path` 解析为 `/`。已核验回环代理的 CONNECT 目标及认证头隔离。代理模式下，受信代理承担目标域名解析与出站网段限制。部署条件见[运行指南](../guides/real-model-runtime.md)。
- 规划目录复用编译器的资产授权及列裁剪，检查活跃域、物理归属、策略密级和禁读列。现有联测覆盖 RLS、LIMIT、终态零重试及撤权前后复验。未识别的模型 SQL 仍经 data MCP 和 PolicyCompiler。
- 运行状态端点验证了匿名 401、认证成功后的四字段白名单，以及两类响应的 `no-store` 和 `nosniff`。工作台通过文本节点展示模型名与边界提示。实际执行 `renderAnswer` 的 DOM 检查确认零分可见，空值、非数和字符串分数均被忽略。
- 目录校验发生在启动复用时。共享目录的后续变更仍依赖受控文件写权限和检索服务的实时 ACL。独立导出继续要求空目录。
- 独立签名检查涵盖共享工作台及显式传入 RAG 签名配置的控制面。使用非工作台工厂连接独立信任域时，应同时传入控制面与 RAG 两套签名配置；仅设置 MCP URL 的旧版单信任域装配沿用原契约。

## 验证范围

`UV_OFFLINE=1 make verify` 通过。Ruff 格式、lint、严格 mypy（133 个 Python 文件）、导入边界和禁入文件检查均通过。pytest 实测 **908 passed，6 deselected**，耗时 203.69 秒；其中本轮新增 30 项安全回归。默认门禁按标记排除了 6 项真容器集成测试。

本轮使用锁定依赖、模拟模型响应及本机回环服务。真实模型 API、GPU 混合检索与 BGE 重排由宿主机在双仓审计后验收。

VERIFY_STATUS: READY_FOR_NATIVE_VERIFY
