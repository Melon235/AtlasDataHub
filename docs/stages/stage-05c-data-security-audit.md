# Stage 5C-Data 安全专项复审

在 `main` 工作树核查了代际发布、库文冲突、指标路由、血缘投影及控制台写入五个边界。确认 **0 项 Critical、6 项 High**，均已定向修复。严重度按受影响的权限边界、分析服务可用性和治理结论完整性评定。

| 编号 | 影响与修复 | 修复位置 | 离线回归用例 |
| --- | --- | --- | --- |
| H1 | 88 张发布表的分析读与切表共用写锁，建库、控制面重试或延迟提交均可阻塞其他域的读者。现在私下构建候选文件，读者仅在固定代际时短暂持锁。控制面原子发布纪元和审计后，以追踪 ID 与切表令牌共同确认候选代际，覆盖提交成功但确认尚未返回的窗口。失败补偿保留原代际。 | `services/workbench/snapshots.py:63`、`services/control_plane/repositories/memory.py:63` | `test_read_during_build_commit_and_compensation` |
| H2 | 治理文档采用两列键值表时，公式或单位行可因缺少指标编码而被整行丢弃，导致公式变更或量纲冲突漏报。现识别治理属性行，并保留多指标矩阵的标识列过滤及 Excel 缓存值剥离。 | `services/control_plane/services/conflict_detector.py:224` | `test_governing_table_and_current_clause` 的键值表、单位与多指标用例 |
| H3 | 历史条款与现行条款共句，或示例段后接正式规定时，历史标记可遮蔽现行公式和退款规则。现识别现行分句边界，限制单行示例及代码围栏的作用范围，在表格中分别处理显式历史列与现行列。 | `services/control_plane/services/conflict_detector.py:265` | `test_governing_table_and_current_clause` 的历史句、围栏、排除项与历史列用例 |
| H4 | 同域表级授权曾足以将依赖禁读列的指标及其治理文档 ID 送入规划和检索。显式 SQL 的准备步骤也曾重新查找未经资产授权的绑定。现复用编译器的指标表达式授权，仅从已授权唯一绑定取得修复上下文，准备阶段重新核对纪元。 | `services/assistant/service.py:87` | `test_routing_keeps_unauthorized_metadata_out_of_plan` |
| H5 | 按域名写死的密级门槛允许部分 CONFIDENTIAL 写角色重新物化目录中登记为 RESTRICTED 的暂存表，影响待发布批次。HTTP 将已验签身份传给物化器，在访问批次前核对原始、暂存及发布资产的归属、唯一绑定、活跃状态、资产和列密级。五个内置账号中仅治理管理员具备写角色；回归另使用受限流水线身份检验这条边界。 | `services/workbench/router.py:215`、`services/workbench/runtime.py:238` | `test_five_domain_stage_authorization` |
| H6 | 发布端校验域和密级后未复核服务清单的文档 ACL。同域写角色可替换其他区域专享的制度文件。现于目录锁内、重放返回和文件替换前，按真实主体与角色检查目标清单。此处同时校验供检索文件的解码字节数，前端上传与服务端均采用 8 MiB 上限。 | `services/knowledge_sync/bridge.py:71`、`services/control_plane/services/knowledge_sync_service.py`、`services/workbench/static/app.js` | `test_served_document_write_checks_acl_and_parser_budget` |

## 边界复核

- **代际可见性。** 在建库和提交前分别暂停写线程，新读均可访问完整 88 张表，华东合计为 200。成功提交后、写线程取得确认前的新读返回 320。提交失败后仍为 200。已固定旧代际的连接直至关闭仍可读 200。覆盖含空格、百分号、问号和井号的路径，文件权限为 `0600`、目录为 `0700`，只读附加库拒绝修改，最后一个读者退出后目录清理完成。原实现可证实的故障是读阻塞，没有观察到其他线程读出未提交数据。
- **库文与规划。** 先核验治理文档归属和修订漂移，再比较目标指标的现行条款。SQL 覆盖仍须经编译器，RAG 文档 ID 只收窄检索，域、密级、文档约束及返回证据仍接受校验。未识别的自然语言可进入调用方已授权的本地检索范围。
- **血缘。** 注册的原始表所有者连边仍经过 RAW_SOURCE 的 RESTRICTED 门槛和最终投影。对销售、财务、人力账号分别执行五跳遍历，原始节点使用不透明 ID、脱敏域、空限定名及空元数据。此面未发现 Critical/High。回归为 `test_registered_raw_lineage_stays_opaque`。
- **控制台与文档。** 配置中的发布列表按域、密级和清单 ACL 过滤。文件异步读取后复核取消信号，渲染使用安全 DOM 接口。真实同步 CLI 接受恰好 8 MiB 的文本，对同类文件增加一个字节返回 `INVALID_REQUEST`。拒绝发布的回归验证原文件字节和域纪元均保持原值。

## 验收

- 真实本地 HTTP 专项复测覆盖五格式 90/90 篇文档，74/74 篇含表文件的锚点通过。固定 60 问命中 54 问，Recall@5 与 MRR 均为 **0.900**。六个未命中问题均返回证据歧义。
- 真实冲突命中 **15/15**，干扰误报 **0/15**。五账号完成 9 组授权问数与血缘核验，450 次文档访问中获准 145 次、拒绝 305 次，受测响应中越权金丝雀为 **0**。
- 沙箱离线 `make verify` 退出码 0。Ruff 格式与 lint、117 个 Python 文件的严格类型检查、AST 架构门禁及禁入库检查均通过。pytest **794 passed，9 skipped**，含本轮 16 个新增回归实例。受限环境使用进程外临时 POSIX 管道适配 asyncio 自唤醒。9 项跳过均因需要回环监听，其中本阶段的 2 项已在允许回环的本机单独通过，完整原生门禁留待编排器复验。
- 范围包括五域 264 张表、45 个指标与五格式语料。JS 语法、DOM 安全回归和新增文本扫描通过。本轮执行验证使用内存控制面和 SQLite。自定义暂存适配器须接收已验签主体，知识目录适配器的发布前检查还须接收解码字节数；8 MiB 门槛适用于有服务清单的目录。

CRITICAL_HIGH_FOUND: 6

VERIFY_STATUS: READY_FOR_NATIVE_VERIFY
