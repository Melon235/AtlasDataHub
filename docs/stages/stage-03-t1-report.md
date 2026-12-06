# Stage 3 · T3.1 权限感知血缘服务

`LineageGraphService` 接收宿主提供的目录快照、已验签主体与请求作用域，返回冻结契约 `LineageSubgraph` 或 `LineageImpactReport`。本次交付为内存领域服务。数据库迁移、HTTP 路由和 MCP 工具均无变更。

## 文件与职责

| 文件 | 职责 |
| --- | --- |
| `services/control_plane/services/lineage_service.py` | 冻结输入快照、建图、全图 DAG 校验、有界遍历、逐节点授权、HMAC 投影和影响分析 |
| `scripts/check_import_boundaries.py` | 对血缘模块执行专用导入白名单，覆盖数据库、网络、Web、文件系统及 NetworkX 的读写子模块 |
| `pyproject.toml` | 仅对缺少类型声明的外部包 `networkx` 配置 mypy 导入例外，服务和测试继续接受 strict 检查 |
| `tests/unit/test_lineage_service.py` | 覆盖方向、深度、权限收敛、序列化脱敏、影响计数、密钥、碰撞及架构边界 |

## 从快照到子图

1. **建立完整拓扑。** 资产保留业务 ID。冻结契约中的 `WAREHOUSE_TABLE` 映射为 `RAW_SOURCE`，`METRIC_VIEW` 映射为 `SEMANTIC_METRIC`；影响报告仍按原始业务实体区分资产和指标。指标节点使用 `metric:{metric_id}`。合成的原始源与文档 ID 包含类型和域；文档若已登记为知识资产，则直接复用其 ID 和权限。快照拥有附加节点元数据的只读副本。
2. **解析来源。** 在全域绑定索引中用 `collision_key` 匹配物理名，短名按 `derived` 解释。来源唯一指向另一受控资产时，生成资产间派生边；未解析的来源建为受限原始节点。竞争归属不会任选一方或公开歧义源名。指标仅在目标绑定唯一时产生目标资产到指标的边。原始源到资产、知识文档到消费者的边均沿数据流方向。
3. **校验和遍历。** 先确认根资产可读，再验证全图的节点冲突、边端点与有向环。环统一抛出固定码 `LINEAGE_CYCLE_DETECTED`。使用 NetworkX 在原图和反向视图上分别做带深度上限的最短路径遍历。`BOTH` 取两个集合的并集。即使中间节点不可见，遍历仍能到达深度内的后续节点。保留访问集合的全部诱导边，包括同一对端点之间不同类型的关系；节点、边分别排序。
4. **计算影响。** `analyze_impact` 复用 `DOWNSTREAM` 投影。可见下游资产和指标以各自原始业务 ID 升序返回；根节点排除，隐藏节点只贡献计数与脱敏拓扑。

## 授权与脱敏边界

- 请求域必须属于签名主体，且在快照中存在；请求密级受主体密级截顶。停用域、停用资产、超密级资产与未知资产作为根时，统一返回 `AuthorizationDeniedError("AUTHORIZATION_DENIED")`。
- `policies=None` 启用域、状态与密级校验；传入空元组表示零资产授权。提供策略时匹配活跃的同域主体 ID、角色或 `role:<角色>`，同时检查资产白名单及策略密级。指标还要求目标资产可读。合成原始源始终按 RESTRICTED 保护；共享文档取各消费者的最高密级，并通过可读消费者的有效授权核验。
- 对隐藏节点，使用密钥对 `UTF8(trace_id + NUL + original_node_id)` 计算 HMAC-SHA-256，取前 16 个十六进制字符，加前缀 `redacted_`。显式密钥至少 16 字节且不能全零；默认每个服务实例生成 32 字节随机密钥。同一密钥和 trace 下可稳定连接同一节点，新的 trace 会改变其标识。公开 trace 与候选 ID 不足以重算 HMAC。投影内如发生 ID 冲突，整个请求拒绝。
- 隐藏节点保留节点类型；域固定为 `redacted`，展示名仅含类型，密级固定为 RESTRICTED，物理名和元数据清空。边两端同步换码，任一端隐藏即清空变换摘要。公开结果仍有意揭示访问范围内的拓扑、类型和数量；HMAC 保护的是原 ID，不消除根据特殊图形结构关联两次结果的可能。
- T3.3 宿主负责提供可信快照、Principal 和策略。跨实例需要同一 trace 对应相同脱敏 ID 时，应由宿主注入同一高熵密钥。附加节点的声明密级、可见节点元数据与双端可见的边摘要均由快照生产方定级。

## 回归证据

| 场景 | 断言 |
| --- | --- |
| HR 原始薪资源 → HR 脱敏资产 → Sales 资产 → 指标，附治理文档 | 高权主体得到四种关系；调换快照输入顺序后序列化输出一致 |
| Sales 分析师读取同一子图 | 两个 HR 节点被替换，边连通性保持；整份 JSON 不含 HR 域、原始表名、资产名或受保护的变换摘要 |
| 同域密级、角色策略和撤权 | INTERNAL、CONFIDENTIAL 均看不到原始源；三种主体匹配形式都能隐藏未授权中间资产并保留下游连通；不活动、歧义或无授权目标的指标不会出现在影响 ID 中 |
| HMAC 与密钥 | 核验明确的 HMAC 字节输入和输出，换 trace、换实例密钥及无密钥 SHA-256 均不能复用测试标识；短密钥、空密钥、全零密钥拒绝 |
| DAG、附加拓扑与遍历边界 | 双节点环、三节点环、根外附加环及自环均拒绝；缺失端点和重复节点拒绝；检查单跳截断、双向并集、非法深度及隐藏节点精确计数 |
| 导入边界 | 临时目录中的合法内存导入通过，数据库、网络、Web/MCP、文件系统、读写子模块和运行时宿主导入被定位到对应行 |

## 离线验收

在仓库根目录运行以下命令。使用本机已有的 setuptools 构建缓存，以及前一阶段的 POSIX 管道测试适配器；适配器仅替代沙箱限制的 asyncio 跨线程 socketpair 唤醒。全程使用冻结锁文件，无需公网、Docker 或外部密钥。

```bash
export UV_CACHE_DIR=/tmp/atlasdatahub-t11-uv
export PYTEST_PLUGINS=offline_pipe_loop
export PYTHONPATH=/tmp/atlas-public-gate.3e2gNBSG
make format && make verify
```

| 门禁 | 实测结果 |
| --- | --- |
| ruff format / format --check | 48 个 Python 文件格式通过 |
| ruff check | All checks passed! |
| mypy strict | 48 个源文件，0 个错误 |
| AST 架构门禁 | 退出码 0 |
| Git 禁入库门禁 | 检查 70 个已跟踪路径，0 个禁入项 |
| pytest | Python 3.11.16、NetworkX 3.6.1；原有 235 项与新增 53 项全部通过，**288 passed in 8.80s** |

验收状态为 **PASS**。仅执行 Git 只读检查，工作树改动留待后续验收。
