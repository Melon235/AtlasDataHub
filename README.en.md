# AtlasDataHub

[简体中文](README.md) · English

**AtlasDataHub is a reporting and data governance backend for mid-sized companies.** Finance teams can request access, challenge a sales figure, approve a corrected report, reconcile orders against ERP payments and bank refunds, and close the month with an audit trail.

[Backend design](docs/stages/backend-portfolio.md) · [Data model and transactions](docs/architecture/settlement-records.md) · [Performance comparison](docs/benchmarks/settlement-mixed.md) · [Operations](docs/guides/operations.md)

## The totals agree. What still blocks the close?

Sales are CNY 200 and refunds are CNY 20. The corrected report shows CNY 180. The bank assigns one cent too little to one refund and one cent too much to another. The totals match, yet two orders require review. An independent reviewer approves each adjustment. An earlier close request is now stale. A later 50-cent refund is carried into the next period once, even if the bank resends it.

![Order imports, independent declarations, ledger posting, review and carry-forward](docs/architecture/settlement-architecture.en.svg)

### Run the month-end case locally

Use Python 3.11 or 3.12, uv and Docker. Install the locked dependencies and cache the two images once. Subsequent runs can work offline.

```sh
uv sync --frozen
docker pull postgres:17.8-alpine
docker pull redis:8.2.10-alpine
make finance-journey JOURNEY_ORDERS=2
```

The default `make finance-journey` runs **10,003 orders** with the same two exceptions. Thirteen synthetic identities use the shared-session HTTP API through an in-process client. The runner exercises Dagster, governed queries, disposable PostgreSQL and Redis, then checks the records independently. Policy retrieval and model responses use local test doubles. No external API key is required. The runner removes the temporary instances on exit. [Walkthrough and acceptance checks](docs/stages/stage-19-report.md)

## Backend design and measurements

| Question | Implementation and evidence |
|---|---|
| Could a missing payment and an equal refund go unnoticed? | [Independent declarations](docs/guides/settlement-intake.md) bind counts, separate amounts, the ordered digest and a cutoff. A 202 response confirms receipt. Closing requires posting receipts for every part. |
| Can two processes post the same events? | The [settlement worker](services/control_plane/services/delivery_work.py) rechecks both actors and commits entries, balances, receipts and the cursor in one serializable transaction. [Process exit tests](tests/integration/test_delivery_workers.py) cover both sides of commit. |
| How much does batching alone save? | With 100,003 orders and three runs per setting, [changing only the limit](docs/benchmarks/finance-journey.md) from one to four batches per transaction cut median posting time from 111.845 s to 69.760 s. The full workflow including approval, correction, close and revocation fell from 267.572 s to 220.506 s. |
| How much data was reconciled? | Each [quarterly run](docs/benchmarks/settlement-quarter.md) reconciled 3 million synthetic orders, 6 million events, 30,000 receipts and three monthly closes in one control database. Across three runs per version, median delivery-to-close time fell 23.8%, from 6,457.38 s to 4,920.71 s. |
| How do reads fare during uploads? | [Four rotating configurations](docs/benchmarks/settlement-mixed.md) share two API processes and two settlement workers. With six upload clients and 120,000 events per run, median throughput rose from 1,011.90 to 1,733.15 events/s across four runs. With 32 clients, successful reads rose from 1,252/1,800 to 1,800/1,800. More upload attempts were rate limited. |
| Can old notifications delay critical work? | With 1,000 notifications ahead of a quality check, [separate worker queues](docs/stages/stage-16-report.md) reduced its median completion time from 9.04 s to 20.16 ms. Draining all work took 15.17 s, up from 9.04 s. |

![Posting throughput, p95, successful reads and rate-limited uploads by configuration](docs/benchmarks/settlement-mixed.en.svg)

Posting p95 covers each batch from its first submission until the worker commits, including waits and retries. A 202 response only confirms receipt. Read traffic includes reports and prewarmed queries. [Per-run data](docs/benchmarks/settlement-mixed.csv) · [Method and limitations](docs/benchmarks/settlement-mixed.md)

All workloads are local and synthetic. The offline workbench checks use Node.js 22. Run `make verify` for offline checks, `make test-disposable` for database and cache integration, and `make test-recovery` to restart PostgreSQL and pause Redis in dedicated temporary instances. [Build targets](Makefile) · [Validation scope](docs/README.md)

## Local workbench and data governance

The shared business API handles approvals, reconciliation and close. The separate local workbench exposes questions, asset publication and policy review. Its identities and sessions are independent of the shared API.

The local workbench includes 88 published tables, 45 metrics and 90 policy documents across sales, finance, HR, supply chain and risk. Questions run with local rules by default. An optional Chat Completions-compatible model can help plan SQL and write answers.

### Workspaces

| Entry point | What you can do |
|---|---|
| **Analyst workspace** `/workspace` | Ask a business question, inspect the authorized results and executed SQL, and read the cited policy passage. Explore upstream and downstream assets or review your own query history. |
| **Governance console** `/console` | Browse tables and metrics by domain, check a masked batch and publish a new table. Upload a policy revision, synchronize documents, review audit records and manage account sessions. |

### Does sales revenue account for refunds?

In the bundled dataset, an East region analyst sees **200 CNY** in sales. The result shows how that number was calculated. The warehouse uses the registered formula `SUM(amount)`, while the current policy specifies `SUM(amount - refund_amount)`. The workbench keeps the original amount visible alongside both formulas and the document revision. Expand the policy excerpt to check the metric and the conditions that apply.

![Live sales query showing the amount, registered and documented formulas, and revision identifiers](docs/figures/sales-policy.png)

### Query and publication architecture

![AtlasDataHub workspaces, control plane, Data MCP, AtlasRAG and their data sources](docs/architecture/dual-repo-zero-trust-architecture.en.svg)

**Querying data.** The FastAPI control plane resolves the account and its authorized domains. LangGraph selects SQL execution, metric lookup or document retrieval as the question requires. `PolicyCompiler` checks table and column access, then adds row filters and a bounded LIMIT. East and West analysts can use the same metric while aggregating orders only for their own region. The local workbench reads published SQLite snapshots. PostgreSQL deployments execute with the dedicated read-only `warehouse_ro` account. [SQL compiler](services/data_mcp/policy_compiler.py)

**Checking policy.** AtlasRAG runs separately and handles local document parsing, indexing and retrieval. AtlasDataHub calls `search_domain_docs` over MCP Streamable HTTP with a short-lived JWT. It matches the evidence to the metric’s governing document and checks its revision and content hash. A change prompts a closer comparison of formulas, units and exclusions. A terminal SQL denial ends the query, cancels outstanding branches and produces an audit record. [Dual MCP sequence](docs/architecture/dual-mcp-fanout-and-conflict-sequence.en.svg) · [Conflict detector](services/control_plane/services/conflict_detector.py)

**Publishing data.** Dagster masks restricted source data on write to a staging table. Quality checks bind to that physical table. A passing batch can replace the published table, after which the control plane records its asset binding, quality results and new domain epoch. Concurrent queries and cache hits both recheck authorization before releasing results. [Dagster publication flow](docs/architecture/dagster-masking-and-shadow-swap.en.svg) · [Swap service](services/control_plane/services/shadow_swap_service.py)

### Launch the workbench

Install Python 3.11 or 3.12, uv and an AtlasRAG CLI with local directory MCP and sync support. Put `atlasrag` on PATH and run the following from an interactive terminal at the project root.

```sh
make setup
export ATLASRAG_EXECUTABLE="$(command -v atlasrag)"
make workbench
```

Open the URL printed by the launcher (default `http://127.0.0.1:8100/login`). Sign in as `alice.east` with the password printed for this run, then select **销售额口径与数据核验** to reproduce the sales example. Use `admin.gov` for the governance console. [Shared retrieval and optional model setup](docs/guides/real-model-runtime.md)

## Explore the project

- **Catalog and lineage** · How the five domains link source tables, staging tables, published assets and policy documents, and how permissions shape cross-domain lineage. [Five-domain catalog](docs/stages/stage-05c-data-report.md) · [Lineage implementation](services/control_plane/services/lineage_service.py)
- **Retrieval and concurrency** · On a generated local corpus, 54 of 60 domain-scoped questions retrieved the target document in the top five results (Recall@5 = 0.900). In a separate workload, East and West each issued 50 concurrent cold requests and triggered one warehouse execution per region. This counts warehouse executions. A separate classification check with a document filter identified 15 of 15 conflicts and raised zero alerts on 15 controls. [Results and environment](docs/stages/stage-05d-report.md) · [Raw JSON](docs/benchmarks/latest.json)
- **Development and verification** · Once dependencies are installed, run `make verify` for offline checks. Use `make test-integration` for independently configured test services. Local service stubs exercise the model protocol. Live provider inference and GPU hybrid retrieval await host acceptance. [Build targets](Makefile) · [Model integration and validation scope](docs/stages/stage-06-real-models-report.md)
