# ADR-001: Engine strategy

- Status: accepted (owner, 2026-11-30). Access, protocol and platform
  questions (Q5, Q6, Q7, Q9) are decided in
  [ADR-003](ADR-003-access-protocol-platform.md). The dialect details of Q4
  are in [ADR-002](ADR-002-lakespace-sql-dialect.md).
- Date: 2026-11-30.
- Scope: the analytical engine behind LakeSpace's governed SQL.

## Context

LakeSpace needs one engine it owns end to end: the public SQL language, its
semantics and errors, authorization of every statement, and the open table
format its data lives in. The engine is built on Apache DataFusion and
Apache Ballista in Rust, stores managed tables as Apache Iceberg and reaches
them through an Apache Polaris REST catalog.

## Decision

| # | Question | Decision |
|---|---|---|
| Q1 | Main goal | **LakeSpace owns its engine, without a JVM in the engine.** |
| Q4 | Public SQL dialect | **LakeSpace has its own SQL dialect, modelled on Snowflake SQL** (clean, consistent, easy to understand). The syntax and semantics are in [ADR-002](ADR-002-lakespace-sql-dialect.md). |
| Q12 | Language scope | **The engine and the SQL layer are Rust. The app and AI layer (API, Studio, Astro, Dataviz backend) stays Python.** |
| Q13 | Owner of the SQL language | **The SQL frontend lives inside the engine** (`engine/crates/lakespace-sql`). There is one parser; the app has no SQL grammar. |
| Q14 | Iceberg table format | **LakeSpace uses Iceberg format version 3** (deletion vectors, row lineage, the v3 types) for every Iceberg table it manages. |
| — | Engine Port | **`EngineSession` is the app-to-engine boundary** (`backend/app/sql_frontend/engine/port.py`): connect as the caller, execute, catalog introspection, output schema, capability and transaction runner. It holds no parser or planner logic. The LakeSpace gateway session (`backend/app/sql_frontend/engine/lakespace.py`) is its only implementation. |
| Q11 | Multi-tenancy (`tenant_id`) | **One organization per deployment.** `lakespace_meta` has no `tenant_id`; tenancy would need its own design. |

Consequences:

1. The Rust LakeSpace engine (`engine/`, served by `lakespace-gateway`) is the
   only engine in the product path. No second engine, routing flag, opt-in
   mode or parallel old/new path is added.
2. The Python app reaches data only through the Engine Port. Python callers
   hand it SQL; the engine parses, binds, authorizes and plans it.
3. Every Iceberg path LakeSpace uses for managed tables reads and writes
   format v3, and its support is checked on the engine's own Iceberg stack
   (`engine/crates/lakespace-iceberg`, `engine/crates/lakespace-iceberg-write`)
   before use.
4. New syntax goes through the engine's SQL frontend, never through a second
   parser or a dialect-rewrite proxy in the app.

## Follow-up

- Record each later owner answer in this ADR or a new ADR with its date.
