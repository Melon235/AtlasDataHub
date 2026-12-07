# Stage 5B 重大漏洞专项复审

本次从 Stage 5A 已归档版本核对工作树差异，并审阅新增编排模块、测试和部署文件。发现并修复 **1 项 Critical、7 项 High**。下表的行号指向修复后的代码，回归用例均在 `tests/stage5b/test_stage5b_security_audit.py`。

| 严重度 | 触发条件与影响 | 定向修复与证据 |
| --- | --- | --- |
| High | 明文出现在其他行的直通列、敏感原值不足四个字符，或数值列实际承载文本时，原检查可能批准整批发布。 | 两种适配器均按整批比对敏感原值与直通字段，并检查物理类型。见 `services/orchestrator/masking.py:180`、`services/orchestrator/warehouse_materializer.py:157` 和 `:306`。回归 `test_no_plaintext_in_any_public_cell`、`test_catalog_numeric_projection_cannot_carry_free_text`。 |
| Critical | 配置的受限源若是含可执行逻辑的视图或自定义类型，原实现会在已装载脱敏密钥的写者会话中读取它。拥有源对象定义权的一方可借写者权限读取密钥；原部署默认使用集群管理账号，进一步放大影响。 | 在加载密钥前锁定并核验普通表、所有者、继承、规则、行安全及所用列的内建类型。只计数的步骤不加载密钥。见 `services/orchestrator/warehouse_materializer.py:157`。回归 `test_writer_rejects_untrusted_raw_before_loading_key` 覆盖计数、物化和检查三个入口。 |
| High | 物理切换已提交、控制面仍未确认时，另一轮物化可重建同名暂存表，使回滚无法恢复上一代，导致控制面与线上表失配。 | 物化和检查均按切换服务的键空间及顺序取得事务级咨询锁。超时先退出，暂存表名由发布会话保留至补偿结束。见 `services/orchestrator/warehouse_materializer.py:147`。回归 `test_compensation_reserves_staging_name`。 |
| High | 暂存表带有第三方表级或列级读取授权时，原签章校验仅排除写授权。读取授权可随表迁入线上 schema，让已有该 schema 使用权的角色绕过受控查询读取数据。 | 新建表提交前、签章前及持锁切表时，统一核验属主与全部非属主显式授权。见 `services/warehouse/shadow_swap.py:328`。回归 `test_third_party_read_acl_cannot_cross_publish_boundary`。 |
| High | 写者开启语句参数或错误参数日志时，参数化的 `set_config` 仍可将脱敏密钥写入数据库日志。 | 在发送密钥前检查会话日志设置，危险配置下回滚；新数仓默认关闭正常及错误语句的参数记录。见 `services/orchestrator/warehouse_materializer.py:206`、`deploy/init-db.sql:54`。回归 `test_unsafe_parameter_logging_never_receives_masking_key`。 |
| High | 缺少两个业务 DSN 而保留共享知识根时，作业可用临时控制面批准真实目录写入，同步后的文件与权威审计、纪元失配。 | 部署模式强制要求两个 DSN。本地模式仅使用实例下的知识目录，逐级拒绝符号链接，并检查目录所有者与写权限。见 `services/orchestrator/resources.py:177`。回归 `test_local_catalog_cannot_publish_to_shared_root`。 |
| High | 管理界面原来接入业务网络，端口可随全局绑定配置对外开放；可触发发布的进程以 root 运行且持有集群初始化凭据。业务侧误入管理面或编排进程失陷会扩大跨库影响。 | 两个编排服务改用独立管理网和显式配置的分库 DSN；端口仅发布到回环地址，进程以 UID/GID 10001 运行。见 `deploy/docker-compose.yml:232`、`deploy/Dockerfile.dagster:10`。回归 `test_dagster_runs_without_bootstrap_credentials_or_root`。 |
| High | 原构建规则放行整个服务目录，运行时又挂载该目录。混入源码树且被 Git 忽略的凭据文件仍可能进入镜像或被容器读取。 | 构建上下文仅放行锁文件、项目配置与服务 Python 源文件，并去掉整棵宿主服务目录的挂载。见 `deploy/Dockerfile.dagster.dockerignore:1`、`deploy/docker-compose.yml:247`。回归 `test_image_and_runtime_only_include_application_sources`。 |

## 五个检查面的其余结论

1. **写时脱敏和质量回执**。敏感列与空策略组合在契约入口被拒；物化边界也会拒绝绕过模型构造校验的对象，包括全空批次。补测多字节 HMAC、短值掩盖、数值分桶边界及非有限输入。薪资分桶的整数部分最多接受 38 位；内存转换与数仓门禁均拒绝超界值。问题元数据只保留契约列名与原因码。
2. **签章、并发与发布**。检查与签章绑定同一持锁关系代际，发布步骤按运行标识和域取回质量快照。缺失签章或代际被替换均会终止发布。回滚保留原有 OID 与发布标记核验。
3. **编排与知识治理**。PostgreSQL 路径在执行 SQL 前拒绝跳过脱敏的配置。知识资产使用显式流水线角色并调用既有知识入湖服务；该服务负责清单作用域校验、文件回滚及持久化结果核对。
4. **容器与数据库**。核对 Dockerfile、构建过滤规则、基础设施初始化、Dagster 存储配置、服务启动命令和健康检查。Compose 展开后的两个编排服务均只加入管理网络。全量测试包含真实 Webserver 的健康检查及 GraphQL 资产图查询。
5. **工程边界与文案**。复核契约、导入守卫、依赖声明及锁文件，纯脱敏模块、跨仓导入和仓储事务门禁通过；新增运维界面与报告文案扫描通过。原资产图测试已换用当前 Dagster 查询方法。此次修改限于重大缺陷、对应回归和该项告警。

## 部署与验证边界

- Compose 运维环境需分别配置 `DAGSTER_POSTGRES_DSN`、`DAGSTER_CONTROL_PLANE_DSN` 和 `WAREHOUSE_WRITER_POSTGRES_DSN`。三个服务账号分别获得编排数据库存储、控制面治理事务、数仓源表读取与受控表所有权所需权限。既有数据卷需允许 UID/GID 10001 写入 Dagster 工作目录和受控知识目录。
- 新数据库使用初始化 SQL 的日志设置。已有部署需给数仓写者会话设置 `log_parameter_max_length=0`、`log_parameter_max_length_on_error=0`，关闭参数审计、自动执行计划记录和调试计划输出；设置生效后使用新连接。
- PostgreSQL 锁、ACL、原始对象与密钥传输检查通过离线驱动适配测试；本轮未连接真实 PostgreSQL，也未构建容器镜像。Compose 配置通过解析，并核验了展开后的网络和端口绑定。

## 最终验收

已执行 `make format` 和原生离线 `make verify`。格式检查、Ruff、严格 mypy 均通过，检查 94 个 Python 文件；AST 门禁通过，已追踪的 115 个路径中禁入项为 0。pytest **743 passed，0 skipped，0 failed**，耗时 35.13 秒，无警告。含 18 个新增专项回归实例、真实 Dagster 回环及四项双仓回环用例。

CRITICAL_HIGH_FOUND: 8
VERIFY_STATUS: PASS
