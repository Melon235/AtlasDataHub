# 本地协议栈测量记录

UTC 2026-12-07T19:27:32.480464+00:00 · full · PASS

| 组 | 状态 | 观测 |
|---|---|---|
| B1 | PASS | 见分项测量 |
| B2 | PASS | 见分项测量 |
| B3 | PASS | 见分项测量 |
| B4 | PASS | 见分项测量 |
| B5 | PASS | 见分项测量 |
| B6 | PASS | 见分项测量 |
| B7 | PASS | 见分项测量 |

| 组 / 测量 | P50 ms | P95 ms | P99 ms |
|---|---:|---:|---:|
| B1 / compiler | 3.5 | 4.574 | 5.656 |
| B1 / sqlite | 2.122 | 2.599 | 2.752 |
| B1 / cold | 85.225 | 94.632 | 226.309 |
| B1 / hot | 73.938 | 118.54 | 160.506 |
| B2 | 2412.677 | 3643.708 | 3653.936 |
| B3 / cold | 2990.376 | 3055.614 | 3061.991 |
| B3 / hot | 2399.41 | 3021.771 | 3112.624 |
| B4 / during | 1215.536 | 1606.246 | 1619.499 |
| B4 / after | 5329.355 | 6903.604 | 6912.808 |
| B5 / readers | 6707.35 | 6846.309 | 6847.203 |
| B6 / readers | 940.776 | 2484.001 | 2486.988 |
| B7 / mixed | 2728.367 | 3252.708 | 3258.092 |
| B7 / legal | 3209.28 | 3255.011 | 3258.088 |
| B7 / cancellation_settlement | 24.378 | 75.653 | 75.653 |
| B7 / terminal_response_including_settlement | 2152.923 | 3252.179 | 3252.531 |

| 组 | 计数与验证指标 | 观测值 |
|---|---|---:|
| B1 | median_speedup | 1.153 |
| B1 | accuracy / formats / md | 18 |
| B1 | accuracy / formats / docx | 18 |
| B1 | accuracy / formats / xlsx | 18 |
| B1 | accuracy / formats / txt | 16 |
| B1 | accuracy / formats / pdf | 20 |
| B1 | accuracy / anchors | 74 |
| B1 | accuracy / recall_at_5 | 0.9 |
| B1 | accuracy / mrr | 0.9 |
| B1 | accuracy / questions | 60 |
| B1 | accuracy / conflict_recall | 1.0 |
| B1 | accuracy / precision | 1.0 |
| B1 | accuracy / fpr | 0.0 |
| B2 | n | 96 |
| B2 | requests_per_second | 26.1 |
| B2 | denial_counts / admin_portal | 4 |
| B2 | denial_counts / foreign_scope | 4 |
| B2 | denial_counts / foreign_lineage | 4 |
| B2 | denial_counts / unauthenticated | 4 |
| B2 | http_500 | 0 |
| B2 | scope_violations | 0 |
| B2 | context_mismatches | 0 |
| B3 | cold / n | 100 |
| B3 | cold / requests_per_second | 32.43 |
| B3 | hot / n | 100 |
| B3 | hot / requests_per_second | 31.96 |
| B3 | warehouse_executions / east | 1 |
| B3 | warehouse_executions / west | 1 |
| B3 | joined_requests | [50, 50] |
| B4 | during / n | 60 |
| B4 | during / requests_per_second | 36.96 |
| B4 | revoke_ms | 596.5985060320236 |
| B4 | after / n | 60 |
| B4 | after / requests_per_second | 8.67 |
| B4 | rejected | 60 |
| B4 | unaffected | 60 |
| B5 | readers / n | 24 |
| B5 | readers / requests_per_second | 3.5 |
| B5 | post_commit_values | [320, 420] |
| B5 | quality_blocks | 1 |
| B5 | stale_denials | 16 |
| B5 | sql_reads | 206 |
| B6 | readers / n | 50 |
| B6 | readers / requests_per_second | 19.99 |
| B6 | sync_ms | 1557.523 |
| B6 | observed_versions | 1 |
| B6 | retrieval_states / DEGRADED / INFRASTRUCTURE_OR_EPOCH_FAILURE | 1 |
| B6 | retrieval_states / OK / AUTHORIZED_LOCAL_EVIDENCE | 24 |
| B6 | answer_states / OK | 3 |
| B6 | answer_states / DENIED | 22 |
| B6 | post_sync_reads | 3 |
| B7 | mixed / n | 40 |
| B7 | mixed / requests_per_second | 12.26 |
| B7 | audits | 20 |
| B7 | unfinished_branches | 0 |
| B7 | denial_counts / denied_column | 3 |
| B7 | denial_counts / restricted_source | 3 |
| B7 | denial_counts / restricted_projection | 4 |
| B7 | denial_counts / unregistered | 4 |
| B7 | denial_counts / nonpositive_limit | 3 |
| B7 | denial_counts / unbound_query | 3 |
| B7 | denied_requests | 20 |
| B7 | legal_requests | 20 |
| B7 | siblings_cancelled | 6 |
| B7 | controlled_cancellation_witnesses | 1 |

离线分类与终态用例 20/20；对应矩阵由 131 项编译、编排和驱动契约回归共同覆盖。

B7 回环实际覆盖未登记表、受限通配投影、原始来源、禁列、无表查询和非法行数六类只读请求，其中一个追踪号受控保持知识分支在飞，以实测取消清算。离线编译器另验 20 类输入。终态延时包含传输和取消。

| 冻结规则 | 验收点 | 执行层 |
|---|---|---|
| SEC-01 | 语句数 | 离线编译器门禁 · PASS |
| SEC-02 | 只读 AST | 离线编译器门禁 · PASS |
| SEC-03 | 系统目录 | 离线编译器门禁 · PASS |
| SEC-04 | 函数约束 | 离线编译器门禁 · PASS |
| SEC-05 | 表授权 | 离线编译器门禁 · PASS |
| SEC-06 | 递归表授权 | 离线编译器门禁 · PASS |
| SEC-07 | CTE 遮蔽 | 离线编译器门禁 · PASS |
| SEC-08 | 禁读列 | 离线编译器门禁 · PASS |
| SEC-09 | 物理脱敏 | 离线编译器门禁 · PASS |
| SEC-10 | 行过滤后放行 | 离线编译器门禁 · PASS |
| SEC-11 | 有界 LIMIT 后放行 | 离线编译器门禁 · PASS |
| SEC-12 | 注释规范化 | 离线编译器门禁 · PASS |
| SEC-13 | 锁与写表 | 离线编译器门禁 · PASS |
| SEC-14 | 数据库最小权限 | 独立 PostgreSQL 集成门禁 · 驱动契约 PASS；真实数据库须单独运行 |
| SEC-15 | 语句超时 | 独立 PostgreSQL 集成门禁 · 驱动契约 PASS；真实数据库须单独运行 |
| SEC-16 | 终态零重试 | 编排与审计门禁 · PASS |
| SEC-17 | 长度 | 离线编译器门禁 · PASS |
| SEC-18 | 解析失败关闭 | 离线编译器门禁 · PASS |
| SEC-19 | 二次解析 | 离线编译器门禁 · PASS |
| SEC-20 | 决策审计 | 编排与审计门禁 · PASS |

SEC-14 与 SEC-15 的原生 PostgreSQL 执行结果单独保存在[阶段验收报告](../stages/stage-05d-report.md)。
