# Architecture 13: SQL Frontend

> How the app hands SQL to the LakeSpace engine. The app has no SQL grammar,
> parser, binder or planner of its own (removed in W5 R11, 7 December 2026).
> The LakeSpace engine parses, binds, plans and runs every statement
> (`engine/crates/lakespace-sql`, [grammar](architecture/native-engine/grammar/README.md));
> the app asks it through the Engine Port
> ([statement analysis](architecture/native-engine/STATEMENT_ANALYSIS.md)).
> What remains under `backend/app/sql_frontend/` is described in its
> [guide](../backend/app/sql_frontend/AGENTS.md).

## Components

- **Parsing, binding and planning** are the engine's: the `lakespace-sql` crate
  implements the LakeSpace dialect ([ADR-002](architecture/native-engine/ADR-002-lakespace-sql-dialect.md)),
  and the gateway runs every statement on the caller's session, opened by
  identity assertion with one named active role.
- **Statement analysis** comes from the gateway's `AnalyzeStatements` action:
  kind, effects, objects, target, parameters, details for app-owned statements
  (users, app tasks, `CREATE MODEL`, `CALL SYSTEM$...`) and a per-statement
  worksheet admission (refusal, confirmation, stage export, role switch).
  `backend/app/sql_frontend/engine/` is the Engine Port over the gateway;
  `analysis/effects.py` keeps the effects and the confirmation policy.
- **Worksheet execution** is `backend/app/modules/query/worksheet.py`
  (`run_worksheet`); the MySQL proxy and other app callers use
  `QueryService.execute`, which keeps the app's regex guard
  (`common/sql_guard.py`) before the gateway's analysis.
- **Stages** are engine schema objects. The engine checks the stage privilege
  and the gateway issues a short-lived key for that one stage; no app code
  translates `@stage` or injects storage credentials
  ([02 — Stage Queries](sql_docs/02-stage-queries.md)).
- **Authorization** is the gateway's, from the policy store
  ([POLICY_STORE.md](architecture/native-engine/POLICY_STORE.md)).
- **New syntax** is an engine change: the grammar, the parser and the
  conformance registry (`engine/crates/lakespace-sql/conformance/registry.tsv`).

- **Statements the app owns** are listed in `backend/app/modules/query/native.py`:
  `CREATE`, `ALTER` and `DROP USER` (applied through the user store), tasks the
  app scheduler owns, `CREATE MODEL ... AS query` (trained by the app's ML
  engine after the gateway's `AuthorizeCreateModel`) and `CALL SYSTEM$...`
  semantic-view procedures. Each is recognised from the gateway's analysis,
  never from the SQL text.
- **Destructive confirmation** comes from the analysis on the caller's
  session. The query API returns `needs_confirmation`
  (`backend/app/modules/query/router.py`); the worksheet resubmits the same SQL
  only after the user confirms.
- **Streaming results**: `ExecutionContext.row_sink`
  (`backend/app/sql_frontend/context.py`) receives column names and row batches
  as the engine produces them; the MySQL proxy (`backend/app/proxy/executor.py`)
  writes them to the client without holding the whole result.
- **Query Autopilot** uses the gateway's analysis for fingerprints and governed
  maintenance; see [Query Autopilot architecture](arch-14-query-autopilot.md).

See [01 — The SQL Pipeline](sql_docs/01-dialect-pipeline.md) for the current flow.
