# Architecture rules

These rules keep LakeSpace one product with one engine: the Rust engine in
`engine/`, served by `lakespace-gateway`. They say which component owns each
kind of logic and state, how new capabilities join the existing owners, how
features are switched on and how things are named. The process map is in the
root [AGENTS.md](../../AGENTS.md); the rules against duplicated logic inside
one component are in [one-source.md](one-source.md).

## Sources of truth

### ARC-001 · The Rust engine decides what SQL means

- **Level:** MUST
- **Scope:** `backend/`, `frontend/`
- **Rule:** Parsing, validation, binding, type coercion, rewriting, semantic compilation, query planning and execution, governance, plan and result caching and catalog resolution MUST happen in the engine's crates, and the app and frontend MUST only build requests, send them to the gateway and show the answer.
- **Why:** Two engines drift: users get different answers, privileges and errors from different paths, and every fix has to be made twice.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** Control metadata queries against PostgreSQL are not engine SQL and stay in the app. Benchmarks and the notebook runtime may use other engines as baselines or user tools.
- **Source:** Owner, 14 Dec 2026 and 1 Jan 2027
- **Good:** `backend/app/modules/agents/semantic/compiler.py` sends the plan to the gateway action `CompileSemanticPlan` and maps the answer.
- **Bad:** A Python class builds `SELECT` text from a semantic model.

### ARC-002 · No SQL parser, planner or embedded engine in the app or frontend

- **Level:** MUST NOT
- **Scope:** `backend/pyproject.toml`, `frontend/package.json`
- **Rule:** The app and frontend dependencies MUST NOT include a SQL parser, planner or embedded engine such as `sqlglot`, `sqlparse`, `duckdb`, `datafusion`, `polars`, `pyspark` or `node-sql-parser`.
- **Why:** A parser in the app is the first step of a second engine.
- **Check:** CI `single-engine-guard`
- **Exceptions:** Benchmark harnesses and the notebook runtime image, which are not app dependencies.

### ARC-003 · A missing engine answer becomes a gateway action

- **Level:** MUST
- **Scope:** `backend/`, `frontend/`, `engine/crates/`
- **Rule:** When the app needs an answer about SQL that the engine does not give yet, the change MUST add a gateway action that reads no data (like `AnalyzeExpressions`, `CompileSemanticPlan` or `AnalyzeCalculations` in `engine/crates/lakespace-gateway/src/analyze.rs`) or SQL the engine runs, and MUST NOT add a Python or TypeScript fallback.
- **Why:** The engine stays the only place that knows the dialect; the app asks instead of guessing.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** None.
- **Good:** PR #943 reads dataset column types from the engine's Arrow schema instead of parsing SQL type names in `backend/app/sql_frontend/binding/types.py`.

### ARC-004 · No Java in the product

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** The product MUST NOT contain Java, Kotlin or Scala code, Java builds or a JVM in any image; the engine MUST be Rust.
- **Why:** The owner chose a Rust engine with no JVM to run, patch or secure.
- **Check:** CI `single-engine-guard`
- **Exceptions:** CI test fixtures listed in `.github/single-engine-guard/allowlist.toml`: the Iceberg Java correctness oracle in `engine/fixtures/iceberg-java/` and the JDBC client probes under `backend/tests/integration/`.
- **Source:** Owner, 14 Dec 2026 ("engine nya harus rust, jangan ada java")

### ARC-005 · The single-engine baseline only goes down

- **Level:** MUST NOT
- **Scope:** `.github/single-engine-guard/`
- **Rule:** A change MUST NOT raise a count in `.github/single-engine-guard/baseline.json` or add an allowlist entry without a `reason` that explains why the item is not a second engine.
- **Why:** The baseline records today's leftovers; letting it grow would let new compilers and switches in under cover of old ones.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** None.
- **Good:** PR #943 removes the app's type-name parser and lowers the baseline with `single_engine_guard.py --update`.

### ARC-006 · Verify implementation facts in source first

- **Level:** MUST
- **Scope:** all
- **Rule:** Before relying on how something works, a contributor MUST verify it in source and tests first, then in manifests and configuration, then in current architecture and operations documents, and MUST treat historical specs, benchmarks and proposals as context only.
- **Why:** Documents lag the code; a target diagram does not prove an implementation, and old code does not cancel an approved migration.
- **Check:** Review
- **Exceptions:** None.

### ARC-007 · Existing code does not cancel an approved migration

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A contributor MUST NOT treat code that still follows an earlier design as a reason to extend that design when an approved target replaces it.
- **Why:** Building on the old path makes the migration longer and adds a second implementation to remove later.
- **Check:** Review
- **Exceptions:** The owner explicitly stops or changes the migration.

## Ownership

### ARC-008 · Each kind of state has one owner

- **Level:** MUST
- **Scope:** all
- **Rule:** Each kind of state MUST be stored by the owner in the table below and nowhere else.
- **Why:** State with two owners splits on the first failure, and recovery cannot tell which copy is right.
- **Check:** Review
- **Exceptions:** Caches that the owner itself invalidates, held in Redis or in process.

| State | Owner |
| --- | --- |
| Durable LakeSpace control metadata | PostgreSQL 18, `lakespace_control.lakespace_meta` |
| User authentication, roles, privileges and data policies | The PG user and policy stores in `lakespace_meta` |
| Governed analytical data | The LakeSpace engine: Iceberg tables in the Polaris catalog |
| Stream changes | The source table's own commits on the gateway |
| Durable jobs, definitions, outbox, claims, fencing, consent and receipts | PostgreSQL |
| Sessions, caches and wakeups | Redis, with critical and cache workloads separated |
| File, notebook and model payloads | The existing managed object and file storage owner |

### ARC-009 · New capabilities extend the existing owner

- **Level:** MUST
- **Scope:** all
- **Rule:** A new app, feature or workload MUST use the shared identity, policy, SQL, storage, audit and assistant services, and MUST NOT add a parallel repository framework, parser, planner, authorization engine, scheduler, semantic execution path or inference loop.
- **Why:** Each parallel framework is a second source of truth that drifts from the first.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** A task whose approved scope explicitly replaces that architecture, in which case the old one is removed as [one-source.md](one-source.md) requires.

### ARC-010 · The HTTP front door and the gateway boundary stay in place

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-server/`, `backend/app/sql_frontend/engine/`
- **Rule:** Public HTTP MUST enter through `lakespace-server`, and user data MUST be reached only through the governed gateway boundary.
- **Why:** The front door routes and the gateway governs; a path around either skips routing rules or governance.
- **Check:** Review
- **Exceptions:** None.
- **Source:** Owner, backend decision of 30 Dec 2026 (`docs/roadmap/BACKEND_RUST.md`)

### ARC-011 · Contracts stay compatible

- **Level:** MUST
- **Scope:** all
- **Rule:** A change MUST keep APIs, SQL, opaque IDs, owners, notebooks and artifacts compatible unless the approved change explicitly alters them.
- **Why:** Saved notebooks, clients and links outlive the change that broke them.
- **Check:** Review
- **Exceptions:** Contracts that are not live yet, as the naming rules describe.

## Features

### ARC-012 · Features are active by default

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A change MUST NOT add an enable, disable, experimental or opt-in flag, a kill switch, or parallel old and new behavior for a feature.
- **Why:** Switches multiply the paths to test and leave users on old behavior by accident.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** Authorization, consent, provider setup and infrastructure prerequisites still apply. Topology, transport, tuning and destructive-operation acknowledgements are configuration, not feature switches. The owner explicitly asks for a switch.
- **Bad:** `EXPERIMENTAL_PIPELINES: bool = False` in `backend/app/core/config.py`.

### ARC-013 · Existing flags are not precedent

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A contributor MUST NOT cite an existing flag as permission to add another one.
- **Why:** The flags that exist are counted leftovers, not a pattern to follow.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** None.

### ARC-014 · New behavior is active through the normal product path

- **Level:** MUST
- **Scope:** all
- **Rule:** New user-visible behavior MUST be reachable through the normal product path (routes, tool catalogs, SQL, startup) in the same change that adds it.
- **Why:** A hidden path is untested in real use and is usually forgotten.
- **Check:** Review
- **Exceptions:** None.

## Naming

The product was renamed Nova → LakeSpace, Neva → Astro and Studio → <!-- rebrand-r8: keep -->
LakeStudio across code, crates, packages, services, environment variables,
error codes, metrics, schemas and docs (owner decision, 4 December 2026).

### ARC-015 · New names use the LakeSpace forms

- **Level:** MUST
- **Scope:** all
- **Rule:** New code, docs, tests, environment variables, metrics and identifiers MUST use `lakespace-x` (kebab), `lakespace_x` (snake), `LAKESPACE_X` (screaming), `LakeSpaceX` (types, capital S) and `X-LakeSpace-*` (headers), with `astro` for the persona and neutral names (`assistant`, `studio`, `/api/...`) for brand-neutral modules.
- **Why:** One spelling per form keeps search, scripts and the rebrand guard reliable.
- **Check:** CI `rebrand-guard`; Review
- **Exceptions:** Names that stay, listed in ARC-018.
- **Source:** Owner, 4 Dec 2026

### ARC-016 · The brand is never abbreviated

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** Names MUST NOT abbreviate the brand as `ls`, `LS_`, `lks` or similar.
- **Why:** Abbreviations collide with common words and tools and defeat search.
- **Check:** Review
- **Exceptions:** None.

### ARC-017 · Renames are mechanical and scripted

- **Level:** MUST
- **Scope:** all
- **Rule:** A rename MUST be 1:1 and mechanical, in a small per-area pull request with a repeatable script under `scripts/rebrand/`, and runtime environment variables MUST use a hard cut that refuses to start on an old `NOVA_*` name with no fallback. <!-- rebrand-r8: keep -->
- **Why:** Concurrent branches rebase with the same script; a fallback keeps the old name alive forever.
- **Check:** CI `rebrand-guard`; Review
- **Exceptions:** Contracts that are not live yet (engine error codes, Flight metadata, engine environment) change without aliases and need no refusal.

### ARC-018 · History is not rewritten

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A rename MUST NOT change applied migrations, reports, ticket IDs, protocol document IDs or `NSQL-*` registry IDs, or the persisted names listed below.
- **Why:** Those names identify records that already exist; changing them breaks references and upgrades.
- **Check:** CI `rebrand-guard`; Review
- **Exceptions:** None.

Names that stay or were renamed in place:

- Ticket IDs (`NOVA-<n>`) and protocol document IDs (`NOVA-TXN-002`). <!-- rebrand-r8: keep -->
- `lakespace_admin` is the bootstrap administrator of the PG user store;
  `LAKESPACE_SYSTEM` and `LAKESPACE_DEMO` are retired and no code reads or
  creates them.
- The metadata database and schema are `lakespace_control` and
  `lakespace_meta`; applied migrations keep the earlier names, which the
  installer reads as the new ones. The engine schema and logins
  (`lakespace_engine`, `lakespace_engine_owner`, `lakespace_engine_app`) work
  the same way; an engine database keeps the name it was created with.
- The Polaris principals are renamed in place (`lakespace_planner` and the
  rest). The Polaris realm and lake catalog are `lakespace` on a new install
  and keep the name a deployment was created with.
- Notebooks attach LakeSpace's tables as `lakespace`; the earlier `nova` stays attached read-only for saved notebooks. <!-- rebrand-r8: keep -->

### ARC-019 · The rebrand guard count only goes down

- **Level:** MUST NOT
- **Scope:** `.github/rebrand-guard/`
- **Rule:** A change MUST NOT raise the rebrand guard's count for any area; a name that must stay MUST be listed in `.github/rebrand-guard/allowlist.toml` with a reason and the phase that removes it, or carry the comment `rebrand-<phase>: keep` on its line.
- **Why:** The ratchet is how the rename finishes without a big-bang change.
- **Check:** CI `rebrand-guard`
- **Exceptions:** Names of phases not marked done in `.github/rebrand-guard/phases.toml` stay allowed until their phase lands; the phase's pull request adds its names, marks it done and runs the guard with `--update`.

## Designing a change

### ARC-020 · A new app, domain or workload records its design first

- **Level:** MUST
- **Scope:** all
- **Rule:** Before implementing a new app, domain, workload or architectural replacement, the contributor MUST record its entrypoints, caller identity, metadata and payload owners, external effects, execution role, failure and recovery behavior and acceptance checks in the existing architecture document or the pull request.
- **Why:** These are the decisions that are expensive to change once callers depend on them.
- **Check:** Review
- **Exceptions:** A small fix needs no separate proposal.

### ARC-021 · Callers, schemas, wiring, permissions and docs change together

- **Level:** MUST
- **Scope:** all
- **Rule:** A change MUST update the affected callers, schemas, runtime wiring, permissions and documentation in the same pull request as the code it changes.
- **Why:** A change that lands one part at a time leaves `main` in a state nobody designed.
- **Check:** Review
- **Exceptions:** None.
