# 使用 Shared Runtime 与真实模型问数

工作台通过短效签名 JWT 调用 Shared Runtime 的 `/mcp`。检索、ACL 和重排由 AtlasRAG 执行；模型只负责生成候选查询和分析已经授权的结果。默认关闭两个模型调用入口。

## 1. 导出语料，建立混合索引

在两个服务均可访问的受控文件系统上，选择一个新的空目录。从 AtlasDataHub 根目录执行：

```bash
export ATLASRAG_EXECUTABLE="${ATLASRAG_EXECUTABLE:?请指定已安装的 AtlasRAG CLI}"
export SHARED_KNOWLEDGE_ROOT="${SHARED_KNOWLEDGE_ROOT:?请指定共享目录}"
make export-corpus OUTPUT_DIR="$SHARED_KNOWLEDGE_ROOT"
"$ATLASRAG_EXECUTABLE" mcp-bootstrap --help
```

`ATLASRAG_EXECUTABLE` 应指向含 Shared Runtime MCP 功能的 AtlasRAG 可执行文件。导出物包括 90 篇制度文档和带域、密级、访问角色、文档版本的 `.atlasrag-mcp.json`。独立导出命令要求空目录；工作台复用清单时校验已登记文档的路径、域、密级和访问角色。可使用更严格的访问范围及新版文件。含未知文档、链接文件或放宽权限的清单会在启动时被拒绝。

在 **AtlasRAG 部署侧**，将运行配置的知识根目录指向同一路径，设置 `RUNTIME_CONFIG` 与 `PUBLISHED_VERSIONS`（发布版本文件路径，放在知识目录外），然后执行：

```bash
"$ATLASRAG_EXECUTABLE" mcp-bootstrap --config "$RUNTIME_CONFIG" \
  --manifest "$SHARED_KNOWLEDGE_ROOT/.atlasrag-mcp.json" \
  --output-versions "$PUBLISHED_VERSIONS" --stdlib-parsers --json
```

使用 PostgreSQL 17.8、Milvus 的 `schema-v2-acl` 集合、Redis，以及本地可用的 CUDA 模型权重。在检索配置中启用 Qwen3-Embedding 稠密向量、Milvus BM25、RRF 融合和 BGE-Reranker-v2-m3。先确认索引与模型就绪。如果 CLI 没有该子命令，应先切换到支持共享检索的发行版本。目录检索服务与混合索引服务的能力不同。

## 2. 启动带鉴权的 Shared Runtime

从密钥管理器向工作台注入独立的 `ATLAS_JWT_SECRET`（至少 32 字节），向 AtlasRAG 注入相同值的 `ATLASRAG_MCP_HS256_SECRET`。为本地工作台分配独立的运行实例和信任域。工作台的用户会话和 data MCP 继续用每次启动生成的另一把密钥。

在 AtlasRAG 的运行环境中：

```bash
export ATLASRAG_MCP_ENABLED=true ATLASRAG_MCP_AUTH_MODE=HS256_SHARED_SECRET
export ATLASRAG_MCP_ISSUER=atlas-control-plane ATLASRAG_MCP_AUDIENCE=atlas-rag-mcp
export ATLASRAG_MCP_DOMAINS_CLAIM=authorized_domains ATLASRAG_MCP_CLEARANCE_CLAIM=clearance
export ATLASRAG_MCP_ROLES_CLAIM=roles ATLASRAG_MCP_PRINCIPAL_ID_CLAIM=principal_id
export ATLASRAG_MCP_MAX_TOKEN_TTL_SECONDS=300
"$ATLASRAG_EXECUTABLE" serve --host 127.0.0.1 --port 8102 \
  --config "$RUNTIME_CONFIG" --server-config "$SERVER_CONFIG" --stdlib-parsers
```

使用部署方提供的运行配置与服务配置，挂载共享目录并配置本次发布的版本文件。工作台用 `search_domain_docs` 检索，按调用人的身份、域与密级签发 `aud=atlas-rag-mcp` 的令牌。客户端也校验返回证据的域、密级、版本、引用和追踪绑定。

## 3. 连接工作台，验证模型与证据

在工作台进程环境中保留第 1 步的目录变量和第 2 步的专用签名密钥。使用 DeepSeek 时，从密钥管理器注入 `ATLAS_LLM_API_KEY`，然后执行：

```bash
export ATLASRAG_MCP_URL=http://127.0.0.1:8102/mcp
export ATLAS_LLM_ENABLED=true ATLAS_LLM_PLANNER_ENABLED=true
export ATLAS_LLM_ENDPOINT_URL=https://api.deepseek.com/chat/completions
export ATLAS_LLM_ALLOW_EXTERNAL_HTTPS=true ATLAS_LLM_ALLOWED_HOSTS=api.deepseek.com
export ATLAS_LLM_MODEL=deepseek-chat
make workbench
```

启用外部推理会把问题、授权目录摘要或获准交付的业务数据发送至所选服务商。选择本机 Ollama/vLLM 时，改用完整的兼容端点（例如 `http://127.0.0.1:11434/v1/chat/completions`），设置实际加载的模型名，清除外部主机白名单、代理及不需要的 API Key，并设置 `ATLAS_LLM_ALLOW_EXTERNAL_HTTPS=false`。模型须支持非流式 Chat Completions 和 JSON 对象输出。默认忽略系统代理；外部 HTTPS 部署可显式配置 `ATLAS_LLM_PROXY_URL`。直连时客户端校验 DNS 返回的每个地址，再以原主机名验证 TLS。经代理连接域名时，须将服务商域名加入 `ATLAS_LLM_ALLOWED_HOSTS`，由受信代理解析该域名并限制目标网段。回环代理可使用无尾斜杠的地址。

登录 `/workspace` 后，先查询“华东销售额”，检查回答卡的模型名、`L1` 来源、修订号、锚点和证据分数。再试“对比本期业务表现”，检查是否显示“LLM 辅助规划”及受控 SQL 的行过滤和 LIMIT。只有上游实际返回的数值才会展示；判断双路重排是否真正生效，应检查同一次响应的 `ranking_metadata` 和上游索引状态。已登录用户可通过 `GET /api/v1/assistant/runtime` 检查装配模式。

默认请求超时 20 秒，输入上限 512 KiB，响应上限 64 KiB，生成上限 1024 tokens。可分别用 `ATLAS_LLM_TIMEOUT_SECONDS`、`ATLAS_LLM_MAX_REQUEST_BYTES`、`ATLAS_LLM_MAX_RESPONSE_BYTES`、`ATLAS_LLM_MAX_TOKENS` 调整。合成失败默认返回本地回答并标记 `LLM_SYNTHESIS_FALLBACK_TO_LOCAL`；设置 `ATLAS_LLM_FALLBACK_TO_LOCAL=false` 则返回 `DEGRADED`。规划响应无效时沿用原规则计划。
