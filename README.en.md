# AtlasDataHub

[简体中文](README.md) · English

**AtlasDataHub is a query workbench for analysts and data governance teams.** Analysts can look up a number alongside the policy that defines it, with access checks on both the data and the documents. In the bundled sales dataset, an East region analyst gets **200 CNY** using the registered formula, `SUM(amount)`. The current policy requires a refund deduction. The workbench shows the amount, both formulas and a local citation so the governance team can review the discrepancy.

- The **analyst workspace** supports questions about data and policy, permission-aware lineage and personal audit history. East and West analysts can query the same published table and see their respective regions.
- The **governance console** manages assets and metrics across five domains, masking on write, quality checks, table publication, document ingestion and access revocation.
- **Model integration** is off by default and the workbench uses local rules. Enable model synthesis to generate answers, then optionally enable SQL planning. Model-proposed SQL passes through the same policy compiler.

## How a question runs

![The control plane can query the Data MCP and the AtlasRAG Knowledge MCP in parallel, then recheck access before releasing an answer](docs/architecture/dual-repo-zero-trust-architecture.svg)

AtlasDataHub owns identity, SQL execution, metric definitions and answer publication. AtlasRAG runs separately and owns document parsing, indexing and retrieval. The control plane calls `search_domain_docs` over MCP Streamable HTTP. A short-lived internal JWT binds the audience and identity, and `mcp_{trace_id}` correlates the session. Citations point to local documents. The default workbench reads published SQLite snapshots. PostgreSQL deployments use a separate `warehouse_ro` account. [Dual MCP sequence](docs/architecture/dual-mcp-fanout-and-conflict-sequence.svg)

| Design | Behavior and implementation |
|---|---|
| SQL policy compilation | The compiler walks the PostgreSQL syntax tree, checks tables, columns and masked-asset bindings, and applies row filters and a bounded LIMIT before read-only execution. [PolicyCompiler](services/data_mcp/policy_compiler.py) |
| Authorization-scoped query reuse | The cache key binds the principal, effective domains, domain epochs, policy and compiled SQL. Concurrent misses on the same key can share an execution. Cache hits still pass an authorization check before release. [Cache key](services/data_mcp/cache.py) · [Execution and checks](services/data_mcp/execution.py) |
| Terminal denial and cancellation | On a terminal SQL denial, the coordinator discards evidence already received, cancels outstanding local tasks and waits for them to settle. The assistant records the decision with a retry budget of zero. [Coordinator](services/mcp_clients/fanout.py) · [State graph](services/assistant/graph.py) |
| Two-stage metric review | The detector matches the domain and governing document, then checks the revision and content hash. On drift it inspects the relevant passage for changes in the formula, units or exclusions and attaches the local citation to the alert. [Conflict detector](services/control_plane/services/conflict_detector.py) |
| Publishing masked data | The writer binds quality checks to the physical staging table. The swap validates that seal under lock. The control plane then commits the binding and new epoch, retaining a receipt for compensation if the commit fails. [Publication diagram](docs/architecture/dagster-masking-and-shadow-swap.svg) · [Swap service](services/control_plane/services/shadow_swap_service.py) |

## Workbench measurements

These observations come from one local Stage 5D full run using a generated five-domain corpus, an in-memory control plane, published SQLite snapshots and a separate AtlasRAG directory retrieval process. The catalog includes **88 published tables, 45 metrics and 90 documents**. [Raw JSON](docs/benchmarks/latest.json) · [Full B1–B7 results](docs/benchmarks/latest.md)

| Question | Sample and observation |
|---|---|
| Did retrieval find the governing document? | 12 questions per domain, 60 total. Queries specified the domain and omitted the filename. **0.900** Recall@5 and **0.900** MRR. [Evaluation code](benchmarks/accuracy.py) |
| Did the detector recognize severe conflicts? | With the governing file specified, it identified all 15 severe cases and flagged **0** of 15 distractors as severe. |
| Did identical SQL share results across identities? | East and West each sent 50 synchronized cold requests. Each group triggered **1** warehouse execution and returned **200** and **700**, respectively. In the revocation workload, **60/60** requests using the old token were denied after revocation completed. |
| What did a terminal denial deliver? | Six input categories produced 20 denials, **20/20** audit records and no evidence in the responses. Six responses reported sibling cancellation, including one controlled in-flight knowledge task. **0** local branches remained unsettled at return. |

![Latency across 24 cold and hot question pairs. Hot P50 and P99 were lower and hot P95 was higher](docs/figures/question-latency.svg)

Across 24 paired end-to-end requests, cold and hot P50 were **85.2 ms and 73.9 ms**. P95 was **94.6 ms and 118.5 ms**, respectively. A separate historical run passed six container integration checks on PostgreSQL 17.8 and Redis 8.2.10. Stage 6 exercised planning and synthesis with simulated model responses and loopback services. Live provider inference and GPU hybrid retrieval await host acceptance. [Benchmark environment and container checks](docs/stages/stage-05d-report.md) · [Model validation scope](docs/stages/stage-06-real-models-report.md)

## Run the sales example

Install Python 3.11 or 3.12 and uv. Initial setup needs a package source or populated cache. Once dependencies are installed, the default gate runs offline and excludes container integration tests.

```sh
make setup
make verify
```

Put an AtlasRAG CLI with local directory MCP and sync support on PATH. Start the workbench from an interactive terminal.

```sh
export ATLASRAG_EXECUTABLE="$(command -v atlasrag)"
make workbench
```

Open the loopback URL printed by the launcher (default port 8100). Sign in as `alice.east` using the password printed for this run. Select **销售额口径与数据核验** (verify sales revenue against policy). In the actual result below, **200 CNY** comes from the registered formula. The right side of the conflict card shows the policy revision and its refund deduction.

![Live workbench result showing 200 CNY and the registered formula alongside the governing policy](docs/figures/sales-policy.png)

<details>
<summary>Reproduce the benchmarks and container checks</summary>

- `make benchmark` runs B1–B7 on dedicated ports and writes `docs/benchmarks/latest.json` and `latest.md`. For a smaller protocol smoke test, run `uv run --frozen --offline python -m benchmarks.run_all --profile quick`. Results go to `docs/benchmarks/quick/`.
- For native warehouse checks, use dedicated test databases. Configure `deploy/.env` for your deployment and run `make infra-up-core`. Set `ATLAS_INTEGRATION_CONTROL_PLANE_DSN`, `ATLAS_INTEGRATION_WAREHOUSE_WRITER_DSN`, `ATLAS_INTEGRATION_WAREHOUSE_RO_DSN`, `ATLAS_INTEGRATION_REDIS_HOST` and `ATLAS_INTEGRATION_REDIS_PORT`, then run `make test-integration`. [Integration tests](tests/integration)

</details>

## Explore the project

- **Setup and deployment** · [Shared retrieval and optional models](docs/guides/real-model-runtime.md) · [Local portals](docs/stages/stage-05c-v2-report.md)
- **Data and governance** · [Five-domain catalog and corpus](docs/stages/stage-05c-data-report.md) · [Lineage and publication](docs/stages/stage-03-report.md) · [Dagster materialization](docs/stages/stage-05b-report.md)
- **Validation and review** · [SQL rule matrix](.agents/rules/sql-security.md) · [Concurrency acceptance](docs/stages/stage-05d-report.md) · [Stage 6 security review](docs/stages/stage-06-security-audit.md)
