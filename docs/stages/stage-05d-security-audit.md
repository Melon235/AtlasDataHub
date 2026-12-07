# Stage 5D 收官安全专项复审

本轮确认 **0 项 Critical、4 项 High**。三项影响并发验收发现越权或终态回归的能力，一项涉及测试失败时公开凭据。内存仓储、生产认证、SQL 编译器及数据库迁移均未改动。

| 编号 | 根因与影响 | 修复位置 | 离线回归用例 |
|---|---|---|---|
| H1 · 响应观测漏检 | 只扫描解包后的 JSON 和大写字符串。跨域标记经大小写折叠，或只在响应头、错误正文、额外 MCP 帧出现时，泄露计数仍可能为零。 | `benchmarks/observations.py:60` 的扫描器覆盖键、值、二进制和集合；`check_response` 在 HTTP 状态分支和 MCP 解包前检查头、正文及解码字段。MCP 保留原有字节上限和取消清理，B2 独立核对请求身份。 | `test_scanner_checks_case_bytes_sets_and_keys`、`test_wire_before_status_and_decoding` |
| H2 · 拒绝流量缺少已认证主体 | 原 B2 的负向请求全部使用无效令牌。即使管理门户或血缘目录丢失授权检查，匿名 401 也能让门禁通过。 | `benchmarks/workloads.py:238`。同一并发波次覆盖无效令牌、销售账号读管理清单、跨域血缘、跨域目录。核对 HTTP 状态、授权原因和错误信封字段，逐类计数。 | `test_authenticated_denial_cohorts`，包含在拒绝响应中额外夹带业务字段的反例 |
| H3 · 终态门禁可以无取消样本通过 | 原回环只有未登记表一种输入。若所有兄弟分支都先完成，未结算数自然为零，取消与清算代码完全失效也可能得到 PASS。原断言还只检查部分终态字段。复审中实际观测到一次零取消样本的 PASS。 | `benchmarks/workloads.py:60` 与 `Suite.terminal`。六类有界只读输入覆盖多个决策路径。一个指定追踪号保持知识分支在飞，必须同时观察到取消异常、等待结束和终态回执。逐条验证冻结响应、固定终止文案、零预算与审计记录。 | `test_terminal_matrix_and_sealed_publication`、`test_cancellation_claim_requires_settled_sibling` |
| H4 · 失败诊断暴露连接凭据 | 用合成凭据证实，pytest 默认会在失败回溯打印包含密码的 DSN fixture；驱动异常和捕获输出也可进入 JUnit。基准的失败诊断另有透传下游原因文本、证据摘录的路径。 | `tests/integration/conftest.py:10` 将容器失败报告限制为相对源码位置、执行阶段、异常类型，并清除捕获输出。`Suite.sql` 使用固定错误码，`benchmarks/accuracy.py` 保留题目位置和检查类别。报告写入失败时清理 0600 临时文件。 | `test_native_failure_artifacts_hide_connection_parameters` 实际检查控制台与 JUnit；`test_remote_failure_text_cannot_be_published` 检查异常和写入中断 |

## 其余审计结论

- **事务隔离。** 逐字段递归复核八张内存映射。域、资产（含列规则）、绑定、指标、策略、质量快照、审计七类值的公开契约只含冻结模型、不可变标量及元组。`IdempotencyRecord.response_entity` 含可变 JSON，事务分叉、保存点和发布继续深拷贝。提交时在同一把锁内比较基础版本并替换状态；影子表见证读取同一发布指针。`test_shared_snapshot_leaves_and_savepoint` 同时约束字段类型与嵌套 JSON 回滚行为。
- **资源与容器。** 默认工作台逐次生成独立签名材料，基准子类仅在该实例保留签发器。启动异常及上下文退出均经资源栈关闭；本轮基准校验了子进程、线程与私有目录回收。集成测试缺少五个显式连接参数中的任意一个便跳过。临时 schema 和本轮数仓对象在 finally 中删除；Redis 仅写随机命名的 NX 键，设置 450 ms 服务端 TTL，中途失败也按 TTL 过期。RESP2 读头上限 4096 字节，批量上限 65536 字节，连接与套接字读超时 4 秒。当前命令只接受简单字符串、批量或空值；错误和整数等非预期回复均使测试失败。
- **发布物。** 三张 SVG 经 XML 检查，仅引用图内标识，无脚本、事件属性、外部资源或 foreignObject。首页和报告相对链接可解析，公开产物扫描通过。首页历史统计沿用各阶段审计范围，兄弟仓统计标明来源为验收交接。未改动样式、命名或低危细节。

## 实测与验收

- 完整 B1–B7 真实回环运行通过。B2 有 96 路请求，4 次无效令牌拒绝、12 次已认证授权拒绝，越界标记、身份错配、HTTP 500 均为零。
- B7 六类只读样本共 20 次终态拒绝，20 条合法业务成功。6 个响应报告兄弟取消（含 1 个受控见证），清算 P50/P99 为 24.38/75.65 ms，返回时未结算分支为零。20 类语法样本另有离线编译器和编排终态覆盖。详见[机器读数](../benchmarks/latest.json)、[分项指标](../benchmarks/latest.md)及[阶段报告](stage-05d-report.md)。
- 新增专项回归 15 项全部通过。本轮沙箱离线 `make verify` 为 **838 passed、9 skipped、6 deselected**（137.80 秒）。9 项依赖监听或双进程回环；六项容器测试有独立入口，未配置连接参数时实测 6 项全部跳过。Ruff 与严格类型检查覆盖 129 个文件，架构及禁入库检查通过。宿主机保留最终含监听用例与真容器的复验。

CRITICAL_HIGH_FOUND: 4

VERIFY_STATUS: READY_FOR_NATIVE_VERIFY
