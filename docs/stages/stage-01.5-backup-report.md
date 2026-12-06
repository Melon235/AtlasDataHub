# Stage 1.5 托管备份记录

2026-12-06。离线验收通过，本机已保存完整 Git 恢复快照。**GitHub 托管备份未完成。**

| 项目 | 核验结果 |
| --- | --- |
| 目标远端 | `https://github.com/Melon235/AtlasDataHub.git` |
| 已审代码提交 | `5bfdd385d178346ce66fb6795addd0eda0a22587`，本机恢复仓库实测 SHA |
| 本地分支和标签 | `main`；`stage-01.5-audited` 指向上述代码提交。备份报告作为后续文档提交进入 main |
| 文件数 | 阶段代码提交 56 个，含本报告的 main 共 57 个 |
| 禁入库检查 | 对恢复仓库执行 `git add -A`，检查 `git status --short`，运行暂存区及全部 tracked 门禁。禁入库路径为 0。逐文件核对代码提交与项目目录内容一致 |
| 内容核对 | 暂存内容中未发现私钥、常见供应商令牌、紧凑 JWT、二进制文件或超过 2 MB 的文件。凭据字段与连接串命中位置为环境模板、Compose 变量、程序字段和离线测试夹具 |
| 原项目 Git 状态 | 项目根目录的 `.git` 挂载只读。`git init -b main` 返回 `Read-only file system`，`git rev-parse --verify HEAD` 返回 `not a git repository`。恢复副本拥有独立 Git 元数据 |
| 推送与远端核验 | **FAILED**。恢复仓库中 `git ls-remote origin` 连续 3 次返回 `Could not resolve host: github.com`。GitHub API 的 HTTPS 查询及两次重试也在连接端口 443 时超时。远端 refs 未取得，无法判定远端为空；本次未推送分支或标签 |
| 本机恢复文件 | `runtime/backups/stage-01.5-audited.bundle`，包含本地 main、里程碑标签及完整历史；位于忽略目录，不进入公开提交 |

`make format && make verify` 在原目录通过，69 项测试全绿。另在已有 Git 索引的恢复副本复核 `make verify`，确认新门禁实际扫描 tracked 路径。Ruff、严格 mypy、架构门禁和 pytest 均通过。默认沙箱限制本地 socketpair，测试进程使用临时 POSIX 管道完成 asyncio 线程唤醒，沿用原有全部测试与断言。

项目规则已记录后续 Stage 的提交、暂存核验与远端复核流程。恢复文件只提供同机恢复；GitHub 上的分支、标签和历史仍需在网络恢复后核实。
