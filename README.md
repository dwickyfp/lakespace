<div align="center">
  <img src="docs/assets/readme/lakespace-mark.svg" alt="LakeSpace" width="80" />

# LakeSpace

**A governed lakehouse with its own Rust engine, SQL dialect and AI workspace**

[What it is](#what-lakespace-is) · [Features](#key-features) · [Screenshots](#screenshots) · [Architecture](#architecture) · [Cutover status](#cutover-status-w5) · [Run locally](#run-locally) · [Layout](#project-layout) · [Docs](#documentation)
</div>

## What LakeSpace is

LakeSpace is a data platform where people, SQL clients, notebooks and AI
agents query the same governed data under one identity and one authorization
path. Tables are Apache Iceberg v3 tables in object storage, catalogued by
Apache Polaris and queried by `lakespace-gateway`, a Rust engine built on
Apache DataFusion. LakeSpace owns its SQL dialect and its policy engine, so
roles, row access policies and masking policies are applied inside every query
plan.

It has two user surfaces:

| Surface | What it is for |
| --- | --- |
| **LakeSpace Console** | SQL Workspace, catalog and Database Explorer, stages, ingestion and export, tasks and streams, ML, users, roles and data access, monitoring |
| **LakeStudio** | Chat with one selected agent, inline tables and charts, Dataviz dashboards, notebooks, skills and connectors |

**Astro** is the in-app assistant that helps with the page you are on. It
queries as your active role and switches role only when you approve it.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme/sql-workspace-dark.webp" />
  <img src="docs/assets/readme/sql-workspace.webp" alt="LakeSpace Console SQL Workspace: a revenue-by-region query in the editor, its six-row result grid with column histograms, the workspace file tree and the Database Explorer tree" width="100%" />
</picture>

*The SQL Workspace in the LakeSpace Console: a query, its result grid and the catalog beside it.*

## Key features

- **Own analytical engine.** `lakespace-gateway` plans and runs queries with
  DataFusion (distributed through Ballista) over Iceberg v3 tables, including
  row-level `UPDATE`, `DELETE` and `MERGE`, deletion vectors, snapshots, streams
  on change-tracked tables, enforced `CHECK` constraints, partition evolution,
  `EXPLAIN ANALYZE` and table maintenance that also runs on its own, within
  each table's retention (removing orphan files stays a manual step).
- **Pipelines and loading.** `CREATE STREAM PIPELINE INTO <target> AS SELECT ...`
  keeps a table equal to a query's result by writing only the rows a source
  change affects, by key or by group. `COPY INTO` and pipes load files from a
  stage, and Auto Loader creates the table from the files, adds new columns as
  they arrive and keeps values that do not fit in a rescued-data column.
- **LakeSpace SQL.** A strict dialect inspired by Snowflake SQL: one spelling
  per type and function, lowercase identifier folding and strict transactions.
  It is not Snowflake-compatible and makes no compatibility claim
  ([ADR-002](docs/architecture/native-engine/ADR-002-lakespace-sql-dialect.md)).
- **Governance in the plan.** RBAC with a role hierarchy, exactly one active
  role per session, row access and masking policies written as a `CASE` on
  `CURRENT_ROLE()`, and an audit record for every governed decision and
  refusal. Polaris RBAC with short-lived, scoped storage credentials is the
  second layer on object storage.
- **Standard clients.** Flight SQL for Arrow-native clients (ADBC, Python,
  BI connectors) and the MySQL wire protocol on port `4406` for existing BI
  tools and JDBC.
- **Semantic layer and ontology.** Semantic Views define metrics, dimensions
  and relationships. The Supernova Business Ontology records what the business
  calls each metric, and stewards approve every change to it
  ([architecture](docs/arch-18-business-ontology.md)).
- **LakeStudio agents.** Each turn runs one selected agent through a bounded
  assistant engine with tools, skills, scoped memory and per-call consent for
  external tools ([architecture](docs/arch-15-governed-studio.md)).
- **Dataviz.** Charts and dashboards whose queries run as the viewer and
  their active role ([architecture](docs/arch-19-studio-dataviz.md)).
- **Notebooks and ML.** Notebook code runs in OpenSandbox, apart from the
  API ([architecture](docs/arch-20-lakespace-notebook.md)). ML covers
  classification, regression, forecasting, anomaly detection and clustering,
  with versioned models.

## Screenshots

The screenshots use a fictional retail dataset.

| Database Explorer | LakeStudio |
| --- | --- |
| <img src="docs/assets/readme/database-explorer.webp" alt="Database Explorer showing the catalog tree with the retail database expanded and the orders table's Insights tab: top queries, top roles, top people and rows written per day" width="100%" /> | <img src="docs/assets/readme/lakestudio-chat.webp" alt="LakeStudio chat with the Sales Analyst agent: an answer with a revenue-by-region table and a monthly revenue line chart, and a document artifact open beside the chat" width="100%" /> |
| Catalogs, databases and tables, with usage and access for each object. | An agent answers with tables and charts and writes an artifact beside the chat. |

| Dataviz | Roles and privileges |
| --- | --- |
| <img src="docs/assets/readme/dataviz-dashboard.webp" alt="Dataviz dashboard named Retail sales overview with four KPI tiles, a monthly revenue line chart by channel, a revenue-by-region bar chart and a revenue-by-channel donut" width="100%" /> | <img src="docs/assets/readme/access-roles.webp" alt="Roles page for SALES_ANALYST with its table privileges listed and the Add privilege dialog open, offering object types, one, all or future objects, and SELECT, INSERT, UPDATE and DELETE" width="100%" /> |
| Dashboards whose queries run as the viewer and their active role. | Grant privileges on one object, all objects or future objects to a role. |

## Architecture

Python and the latest stable FastAPI own the application API. Rust powers
the HTTP front door and the engine. All new core components use Rust.
LakeStudio, AI/ML and notebook execution use Python. Both sides share
one identity and one policy model.

```mermaid
flowchart LR
    Web["LakeSpace Console / LakeStudio<br/>React + TypeScript"]
    BI["BI tools, JDBC<br/>MySQL wire :4406"]
    Arrow["ADBC, Python, BI connectors<br/>Flight SQL"]
    App["Python services<br/>API · LakeStudio agents · AI/ML · notebooks"]
    Proxy["MySQL wire proxy"]
    GW["lakespace-gateway (Rust)<br/>LakeSpace SQL · DataFusion · policy engine"]
    PG["PostgreSQL 18<br/>control metadata · users · policy store · audit"]
    Polaris["Apache Polaris<br/>Iceberg REST catalog · RBAC"]
    Lake["Object storage<br/>Iceberg v3 tables · stages"]
    Redis["Redis<br/>sessions · cache · wakeups"]
    Sandbox["OpenSandbox<br/>notebook and Python execution"]

    Web --> Edge["Rust HTTP front door"] --> App
    BI --> Proxy
    Proxy -->|Flight SQL| GW
    Arrow --> GW
    App -->|Flight SQL, asserted identity| GW
    App --> PG
    App --> Redis
    App --> Sandbox
    GW --> PG
    GW --> Polaris
    GW -->|vended credentials| Lake
    Polaris --> Lake
```

| Component | Role |
| --- | --- |
| **Rust gateway** | `lakespace-gateway` serves Flight SQL (and Spark Connect for internal notebooks), plans with DataFusion, scans and writes Iceberg v3 through Polaris, and enforces privileges, row access and masking policies in the plan. Code: [`engine/`](engine/README.md) |
| **LakeSpace SQL** | `lakespace-sql` parses, validates and plans the dialect. Grammar and conformance: [grammar](docs/architecture/native-engine/grammar/README.md), `engine/crates/lakespace-sql/conformance/registry.tsv` |
| **Policy store** | Roles, role hierarchy, privileges, ownership and row access and masking policies in PostgreSQL, read by the `lakespace-policy` engine ([POLICY_STORE.md](docs/architecture/native-engine/POLICY_STORE.md)) |
| **User store** | LakeSpace users with Argon2id password hashes in PostgreSQL ([USER_STORE.md](docs/architecture/native-engine/USER_STORE.md)). The app opens gateway sessions with a signed identity assertion, never a password ([contract](docs/architecture/native-engine/IDENTITY_ASSERTION.md)) |
| **Protocols** | Flight SQL on the gateway. The MySQL wire proxy on `4406` keeps BI and JDBC clients working and reaches the gateway over Flight SQL |
| **Python services** | FastAPI app and workers: LakeStudio agents, assistant, semantic layer, ontology, Dataviz, AI/ML and the notebook runtime. Code: [`backend/`](backend/README.md) |
| **Control plane** | PostgreSQL 18 holds control metadata, durable jobs, outbox and audit. Redis holds sessions, caches and wakeups |
| **Deployment** | One single-host Compose file ([deploy/production](deploy/production/README.md)) |

### What makes LakeSpace fast

Queries run in one Rust process, the gateway, with no JVM. Most of a query's
time goes to finding the data, reading it and decoding it, so most of the
work is there:

- **Planning from metadata only.** A statement's tables load together
  before planning, not one after another. Row counts, null counts and
  min/max values come from the Iceberg manifests the planner already reads.
  DataFusion uses them to order joins and choose build sides. They also
  answer `COUNT(*)`, `MIN` and `MAX` on unfiltered, delete-free tables
  without a scan.
- **Reading less.** Files and row groups whose statistics rule out a
  filter are skipped. Pages are skipped with page indexes, which LakeSpace
  writers record. Only projected columns are read, and nearby byte ranges
  are merged into one request. A hash join's build-side bounds, and a
  top-N query's running bound, reach the Iceberg scan, which skips row groups
  and pages outside them as each file opens.
- **Not reading twice.** Three caches, each limited to what its storage
  credential may read:
  - Metadata and Parquet footers, in memory and in an encrypted disk tier.
  - Data blocks in aligned 256 KiB pieces, charged to the query memory
    pool. The cache grows with the pool: half of the pool's memory beyond
    2 GiB when no override is set. Production Compose also enables
    16 GiB of encrypted local disk per gateway and executor for evicted
    blocks. Budget each replica separately when they share a host.
  - Decoded column chunks, three quarters of the data cache by default,
    kept in the narrowest integer type that holds their values and widened
    one batch at a time. A string chunk with at most 256 distinct values is
    kept as one-byte keys, and a filter on it is evaluated once per value.

  The data block and decoded caches evict by TinyLFU, which keeps what is
  read most often, so one statement larger than the cache does not empty it. An entry is dropped
  when its file is deleted, when its table is dropped, or at a maximum age.
  Writes never fill a cache.
- **Fewer, larger files.** One statement writes through one rolling
  writer, so `INSERT` and `CREATE TABLE AS SELECT` produce files at the
  table's target size with full 128 Ki-row groups, and a scan opens fewer
  files and makes larger requests.
- **Decoding and computing in columns.** Execution is Apache Arrow and
  DataFusion, vectorized and spread across cores; distributed reads run on
  Ballista executors. Release builds use thin LTO and one code generation
  unit, so Arrow and DataFusion kernels inline into the engine's loops.
- **Governance inside the plan.** Row access and masking policies are
  expressions in the same plan, so they are optimized with the query. They
  do not need a second pass.

These are measured, not assumed. CI runs TPC-H against StarRocks, on the
same Iceberg tables and on its native tables, against DuckDB and against
Trino on the same Iceberg tables; scale factor 5 and the SSB benchmark run
nightly. Every answer is checked, and nothing is tuned per query. In the
latest full run (one 4-CPU host, 28 December 2026), warm queries with the
cache at its default size took 1.82 s at scale factor 1 against 2.90 s on
StarRocks native tables (19 of 22 queries faster), and 5.78 s against
7.69 s at scale factor 5 (16 of 22 faster). With the caches off, LakeSpace
was faster than StarRocks and Trino reading the same Iceberg tables at both
sizes. Cold first runs are still slower than StarRocks native tables, and
these are single runs on one host, where times move by up to a quarter
between runs. The
[performance history](docs/architecture/native-engine/PERFORMANCE_HISTORY.md)
records each change, its result and the ideas that were dropped.

The [backend roadmap](docs/roadmap/BACKEND_RUST.md) defines the FastAPI and Rust
boundary, API durability, performance checks and the MCP integration plan.

## Cutover status (W5)

Roadmap wave **W5** moves the product to the architecture above. On
7 December 2026 the owner cancelled the migration from StarRocks:
LakeSpace starts fresh on the Rust engine, and StarRocks remains only as an
external catalog type that users can add.

- **Done:** every app engine path runs on the gateway, which is the only
  SQL parser; the PostgreSQL user and policy stores are active; the MySQL
  proxy, tasks, streams and pipes run on the gateway; production Compose,
  recovery on the new engine and the stage credential vendor are in place.
- **Done (R10).** The control metadata inventory has 154 active PostgreSQL
  targets and 14 retired entries.
- **Done (R14).** The owner [approved the historical SF1 benchmark](docs/architecture/native-engine/W5_R14_APPROVAL.md)
  on 30 December 2026. W5 reports GO with 16 prerequisites complete and
  four cancelled. The [six technical M6 gates](docs/architecture/production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md#native-engine-m6-exit-review)
  remain open. The [deferred production notes](docs/architecture/production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md#deferred-production-notes)
  cover the capacity benchmark and operational and security signoff.

Each item, its gate and its current state is tracked in the
[W5 cutover plan](docs/architecture/native-engine/W5_CUTOVER_PLAN.md).
`python3 scripts/w5_readiness.py` prints the readiness report.

## Run locally

You need Docker Compose, Node.js with [pnpm](https://pnpm.io/), Python 3.11
with [uv](https://docs.astral.sh/uv/), and, for engine work, the Rust
toolchain pinned in [`engine/rust-toolchain.toml`](engine/rust-toolchain.toml).

**App.** [HOW_TO_RUN.md](HOW_TO_RUN.md) sets up the development
infrastructure, secrets and the PostgreSQL metadata. The app never runs
migrations at startup. Then start every development process from the
repository root:

```bash
./dev.sh
```

It starts the web API (`8000`), query service (`8001`), MySQL proxy (`4406`),
scheduler, the workload processes and Vite (`5173`), and waits until they are
ready. Open <http://localhost:5173> and sign in with your LakeSpace account.

**Engine.** The Rust workspace builds and tests on its own. The
[catalog stack](engine/catalog-stack/README.md) runs Polaris, PostgreSQL and
local object storage, and [Run the gateway](engine/README.md#run-the-gateway)
shows the gateway configuration.

```bash
cd engine
cargo test --workspace --locked
```

## Project layout

```text
.
├── engine/                Rust workspace: gateway, SQL, Iceberg, policy, migration, DR
├── backend/               Python services: API, MySQL proxy, agents, AI/ML, notebooks
│   ├── app/modules/       Domain services and API routes
│   ├── metadata_migrations/  PostgreSQL control metadata migrations
│   └── tests/             Unit, integration, eval and benchmark suites
├── frontend/              React Console and LakeStudio
├── deploy/production/     Single-host production Compose template
├── docker/                Development Compose files and images
├── docs/                  Product, architecture, operations and research
├── scripts/               Rebrand and W5 readiness scripts
└── workspace/             Example workspaces and SQL samples
```

## Documentation

| Topic | Read |
| --- | --- |
| Engine decisions | [Native engine index](docs/architecture/native-engine/README.md), [ADR-001 engine strategy](docs/architecture/native-engine/ADR-001-engine-strategy.md), [ADR-003 access, protocol and platform](docs/architecture/native-engine/ADR-003-access-protocol-platform.md) |
| SQL dialect | [ADR-002](docs/architecture/native-engine/ADR-002-lakespace-sql-dialect.md), [grammar](docs/architecture/native-engine/grammar/README.md) |
| Governance | [Policy store](docs/architecture/native-engine/POLICY_STORE.md), [user store](docs/architecture/native-engine/USER_STORE.md), [identity assertion](docs/architecture/native-engine/IDENTITY_ASSERTION.md) |
| Roadmap | [Hybrid backend roadmap](docs/roadmap/BACKEND_RUST.md) |
| LakeStudio and AI | [Governed Studio](docs/arch-15-governed-studio.md), [Business ontology](docs/arch-18-business-ontology.md), [Dataviz](docs/arch-19-studio-dataviz.md), [Notebooks](docs/arch-20-lakespace-notebook.md) |
| Operations | [HOW_TO_RUN.md](HOW_TO_RUN.md), [production Compose](deploy/production/README.md) |
| Design | [DESIGN.md](DESIGN.md) |

LakeSpace is under active development. In-app user documentation lives under
`/docs` in the Console.

## Contributing

Read [AGENTS.md](AGENTS.md) first: it holds the engineering contract, the
task router to each area's guide and the required checks. In short:

- Branch from `main` as `feat/<goal>` and open a pull request to `main`.
- Run the checks for what you change. CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml))
  owns the exact commands:

  ```bash
  # backend
  cd backend && uv run pytest tests/unit && uv run ruff check <changed files>
  # frontend
  cd frontend && pnpm lint && pnpm test && pnpm build
  # engine
  cd engine && cargo fmt --all --check && cargo clippy --workspace --all-targets --locked -- -D warnings && cargo test --workspace --locked && cargo deny check
  ```

- New names follow the LakeSpace rebrand rules in [docs/rules/architecture.md](docs/rules/architecture.md#naming) (ARC-015 to ARC-019).
  `python .github/scripts/rebrand_guard.py` checks them.
- User-visible changes update the matching `/docs` page in the same pull
  request ([authoring guide](frontend/src/features/docs/content/AUTHORING.md)).

Support the project on [Ko-fi](https://ko-fi.com/dwickyferi).

## License

Internal project; not yet licensed for distribution.

Production frontend builds serve the notices of the code they bundle under
`/licenses/`, and each web font in `/fonts/` has its license file beside it.
`pnpm check:bundle`, `pnpm check:licenses` and
`backend/scripts/check_licenses.py` fail on a missing notice or a dependency
license outside the allowlist. These are engineering gates, not a legal review
of distribution.
