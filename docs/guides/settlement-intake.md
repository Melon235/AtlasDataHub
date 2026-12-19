# 从独立来源清单到关账

财务系统先提供本期交付凭据。上传服务根据同一份、有固定顺序的上游文件分批送达。财务复核人可以核对源单号、截止时点、收退款笔数、分项金额、缺批、处理进度和逐批回执。清单的可信度来自上游出具流程和独立的签发账户。摘要只能证明收到的内容与声明一致，无法替上游证明原始业务真实或全部交付。

## 配置与分工

按[上线说明](operations.md)迁移控制库并启用共享会话。所有调用者由可信身份提供方签发会话，拥有同一租户、域及原月报的有效行列权限和 `report-exporter`。以下角色为额外要求。

| 操作 | 角色 | 约束 |
|---|---|---|
| 申请对账导出、开账、装入销售、挂起 | `finance-analyst` | 只能装入本人可用的受控文件。建立清单后禁止重置账本 |
| 声明、封单 | `settlement-manifest:erp` 或 `settlement-manifest:bank` | 按来源授权。同版由原签发人封单。不能用开账人的身份签发，不能上传自己签发的这份文件 |
| 传批 | `settlement:erp` 或 `settlement:bank` | 来源、序号和内容均受限。接收和入账分别检查授权 |
| 复核、关账 | `finance-controller` | 参与导入、声明、挂起、提议或入账的人不得自行批准本账本 |

每个 API 进程用相同的 `ATLAS_SETTLEMENT_SOURCES`，取值为 `ERP`（默认）、`BANK` 或 `ERP,BANK`，配置为空或未知值会拒绝初始化。按实际数据来源选择。若两个系统提供同一笔付款的镜像，应由业务先选定权威来源。不同来源可以有相同的事件编号，重复付款仍会成为逐单差异。开账时冻结来源集合，后续改配置只影响新账本。迁移前的存量账本保持同步合同，通过 `required_sources=[]` 识别。

## 独立生成清单

使用带时区的时间、整数分、1 起始的序号。每行一个 JSON 批，1 到 200 笔，HTTP 正文最多 64 KiB。一份清单最多 20,000 批。以下为演示用的两行，上游可以把完整 JSONL 保存在受控目录中。

```jsonl
{"source":"ERP","entries":[{"event_id":"p-3","order_id":3,"kind":"PAYMENT","amount_cents":1200,"occurred_at":"2026-09-01T04:00:00Z"}]}
{"source":"ERP","entries":[{"event_id":"r-3","order_id":3,"kind":"REFUND","amount_cents":200,"occurred_at":"2026-09-02T04:00:00Z"}]}
```

由财务提供当前账本版本、原版月报 ID 和账本 ID。上游签发人用自己的文件生成声明。工具仅从文件读取，不连接控制库，也不发送任何请求。下例的环境变量指向受控文件和对应账本字段。

```bash
uv run --frozen --offline python -m scripts.settlement_manifest "$SOURCE_JSONL" \
  --source ERP --period 2026-09 --edition-id "$EDITION_ID" \
  --expected-version "$BOOK_VERSION" --reference ERP-202609-01 \
  --cutoff 2026-10-01T00:00:00+08:00 --reason "核对结算凭证"
```

- 截止时间至少为北京时间下月一日零时，不得晚于数据库当前时间。收款必须发生于账期内，退款可以晚于账期，所有事件均须在截止时点或之前。
- 首版 `revision=1`。更正时传入 `--revision` 和 `--previous`，后者为被替代的清单 ID。清单始终覆盖整份文件，包括之前已入账的前缀。禁止减少已入账的批数或把截止时点向前移。
- 来源确实没有数据时可以使用空文件，签发零批声明后显式封单。账本整体仍要求有流水才能关账。
- 跨语言对接按[实现](../../services/control_plane/services/delivery_digest.py)及[独立测试向量](../../tests/stage17/test_manifest_cli.py)核对。每笔按事件号、订单号、种类、金额、UTC ISO 时间排列，时间固定六位微秒和 `+00:00`。将 `["settlement-v1",source,ordinal,events]` 紧凑编码为 UTF-8 JSON，取 SHA-256。初值为字节串 `atlas-settlement-v1` 的 SHA-256。按序号逐批连接前一个摘要和本批摘要的原始字节，取 SHA-256，最后输出小写十六进制。批内顺序也是合同的一部分。

## HTTP 操作

前缀为 `/api/v1/finance/books/{ref}`。每次写请求都要设置独立的 `Idempotency-Key`，使用 8 到 96 个英文字母、数字、下划线或短横线。响应丢失后用原键原参数重试。所有请求都使用当前有效的用户会话。

| 操作 | 路径与请求 | 成功时核对 |
|---|---|---|
| 声明 | `POST /deliveries`，正文为工具输出 | 从 `entity_id` 取得清单 ID，交给上传人 |
| 上传 | `PUT /deliveries/{id}/parts/{n}`，正文为第 n 行 | HTTP 202 仅代表已持久接收。可以乱序，不会提前入账 |
| 查看 | `GET /deliveries/{id}?first=1&limit=100`，每次最多 200 批 | `missing` 给出本页缺批。按 `through+1` 继续，至 `declaration.parts`。返回元数据和状态，不回传流水正文 |
| 封单 | `POST /deliveries/{id}/seal`，提交该清单的 `expected_version` | 数量、笔数、金额、顺序和摘要全相符才能启动消费者 |
| 追踪 | `GET /deliveries/{id}/parts/{n}/receipt` | 入账前返回 409。成功后给出提交的账本版本、累计摘要与原始清单 ID |
| 挂起 | `POST /deliveries/{id}/suspend`，提交该清单的 `expected_version` 和 `reason` | 进入 BLOCKED，保存挂起人和原因。若下一批已提交，先重读进度 |
| 关账 | `POST /close`，沿用[原合同](../stages/stage-15-report.md)，增加 `expected_deliveries` | 从最新账本 `deliveries` 按顺序取 ID。核对独立凭据中的总笔数、净额、结转和版本后再确认 |

## 操作例外

1. **RECEIVING**。按页找缺批并补传。已占用的序号只接受同一上传人、同一身份版本及相同内容。内容不同或独立声明有误时走新版清单，保留旧版。
2. **READY**。每次提交后游标推进，业务流水、差异、账本、批次凭据和游标同事务写入。消费者崩溃后启动同配置进程，未提交的事务由数据库回滚。连接错误时观察进度并恢复数据库，不能跳过批次。
3. **BLOCKED**。检查 `failure` 和 `processed+1`。AUTHORITY 表示授权或依赖记录失效，POLICY 表示受控编译被拒，CONFLICT 表示事件重复或冲突，INVALID_PART 表示内容不符合合同，SUSPENDED 来自人工挂起。由财务和独立来源共同核实后，签发人建立新版。仅补传 `inherited+1` 以后的部分。已入账记录只能通过业务调整或追加事件处理。旧版变为 SUPERSEDED，原凭据仍可查询。
4. **POSTED**。逐单差异仍须单独解决。若已关账，截止点之后新发生的退款可按原结转规则单独提交到 `/settlements`。重复退款只结转一次。漏掉的历史收款、混合批次及截止点前的退款不能借此写入。符合重开条件时先走双人重开再补充清单。存在已结转退款或下一期已关账等不支持的情形，保留上游凭证并交给财务处理，系统不会改写原关账快照。

控制库同时保存来件和账本，需为数据、索引、备份及 WAL 预留空间。按企业财务保留期单独制定归档制度，本实现没有自动清除结算凭证的作业。
