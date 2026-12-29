# Native engine

Decisions and evidence for the LakeSpace engine: the Rust engine in
[`engine/`](../../../engine/README.md), served by `lakespace-gateway`. Dated
records describe the state on the date they give.

- [ADR-001: Engine strategy](ADR-001-engine-strategy.md): owner decisions.
- [ADR-002: LakeSpace SQL dialect](ADR-002-lakespace-sql-dialect.md): the public SQL
  language, implemented by `engine/crates/lakespace-sql`.
- [ADR-003: Access, protocol and platform](ADR-003-access-protocol-platform.md):
  the LakeSpace policy engine and Polaris RBAC, the PostgreSQL user store,
  MySQL wire plus Flight SQL, Iceberg v3 tables and single-host Compose.
- [ADR-004: Spark Connect on the LakeSpace gateway](ADR-004-spark-connect.md):
  proposed. Spark Connect for internal notebooks as a gateway protocol, with
  the [M7-S0 spike report](SPARK_CONNECT_S0.md) (capability matrix,
  evidence, risks, estimates, go/no-go).
- [Distributed workers](DISTRIBUTED_WORKERS.md): opt-in `lakespace-worker`
  scheduler and executors for the gateway's eligible reads, what stays on the
  gateway, and single-host measurements.
- [Policy store](POLICY_STORE.md) and [user store](USER_STORE.md): active.
  Roles, the role hierarchy, privileges, row access and masking policies,
  and LakeSpace users in PostgreSQL, read by the gateway for every
  statement.
- [Statement analysis](STATEMENT_ANALYSIS.md): active. The
  `AnalyzeStatements` Flight action, through which the app classifies SQL
  with the gateway's own parser, without running it.
- [Data cache design](DATA_CACHE_DESIGN.md): the metadata, footer, data
  block and decoded column caches, their memory and disk tiers, sealing and
  eviction.
- [Identity assertion](IDENTITY_ASSERTION.md): the contract by which
  the app and the MySQL proxy open gateway sessions as a user or service
  principal without a password (ADR-003 D3.4).
- [Spec source](source/README.md): the draft engine design specs, status proposal.
- [Analytical SQL research and acceptance cases](analytical-sql.md) and
  [prioritized dialect backlog](../production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md#native-sql-dialect-delivery-order).
- [Benchmark harness](BASELINE.md): TPC-H SF1 on the gateway.
- [Performance history](PERFORMANCE_HISTORY.md): every performance change, newest first, with its measured TPC-H result. A performance pull request adds an entry.
- [Adaptive engine review](ADAPTIVE_ENGINE_REVIEW.md): an external
  performance specification checked against main, item by item, with the
  delivery plan.
- [M1 exit record](M1_EXIT.md): distributed Iceberg reads, work items and
  ICE acceptance cases mapped to their tests.
- [M3 exit record](M3_EXIT.md): row-level DML and DDL, work items mapped
  to their tests, deferrals.
- [M3 update write amplification](M3_WRITE_AMPLIFICATION.md): what one
  UPDATE writes per format and mode (engine side).
- [W5 cutover plan](W5_CUTOVER_PLAN.md): dated record, read by the readiness
  report `scripts/w5_readiness.py`.
- [Native Snowflake reader](SNOWFLAKE_READER.md): accepted design for a
  read-only Snowflake linked database, postponed.
- [LakeSpace hybrid backend roadmap](../../roadmap/BACKEND_RUST.md) covers
  the Rust front door, Python service boundary and route-by-route migration
  alongside the engine v2.1 waves.

## Engine M0 status (historical, 2026-11-30)

This section records milestone M0 as it stood when it started. The engine
has since become the product path; see the
[W5 cutover plan](W5_CUTOVER_PLAN.md) for the current state.

On 2026-11-30 the owner started milestone M0 of the LakeSpace engine: the Rust
workspace lives on `main` under [`engine/`](../../../engine/README.md),
outside the product path. M0 covers the workspace and its CI gate, the port of
the proven research crates (Iceberg v3 scan, codecs and writes) and the
`lakespace-sql` frontend for the [ADR-002](ADR-002-lakespace-sql-dialect.md) dialect.

| Item | State |
|---|---|
| Workspace, toolchain pin, CI job, cargo-deny and SBOM | In review |
| `lakespace-sql` error catalog (ADR-002 §5) and conformance registry | In review |
| Port of `lakespace-iceberg`, `lakespace-iceberg-write` and their tests | Not started |
| `lakespace-sql` parser and admission validator | In review |
| `lakespace-sql` canonical type and function names | In review |
| `lakespace-sql` DataFusion planner hooks (queries, types, variant paths) | In review |
| `lakespace-sql` expression semantics (strict typing, checked overflow, exact decimals) | In review |
| `lakespace-sql` policy-injection hook for the LakeSpace policy engine | In review |
| `lakespace-sql` canonical functions on DataFusion (part of NSQL-FN-001) | In review |

Conformance status per ID, and the lane and wave that closes each unfinished
ID, is machine-readable in `engine/crates/lakespace-sql/conformance/registry.tsv`.
