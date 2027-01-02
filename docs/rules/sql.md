# SQL rules

These rules govern the LakeSpace SQL dialect, its grammar in
`engine/crates/lakespace-sql`, and the app's port to the engine in
`backend/app/sql_frontend/`. The general rule that LakeSpace has one engine,
and that the app and frontend do not parse, plan or generate SQL, is in
[architecture.md](architecture.md); this file owns the dialect and the port.
The scoped guides are the [engine guide](../../engine/AGENTS.md) and the
[SQL frontend guide](../../backend/app/sql_frontend/AGENTS.md).

## The dialect

### SQL-001 · New syntax is an engine change

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-sql/`, `backend/`, `frontend/`
- **Rule:** New SQL syntax MUST be added to the engine's SQL frontend in `engine/crates/lakespace-sql`, never as a parser, regex router or prefix match in the app or frontend.
- **Why:** The app has had no SQL grammar since its parser, binder and planner were removed on 7 December 2026; a second recognizer drifts from what the engine runs.
- **Check:** CI `single-engine-guard`; Test `backend/tests/unit/test_app_parser_users.py`; Review
- **Exceptions:** None.
- **Good:** A new `CREATE ALERT` form is a `lakespace-sql` parser and validator change with its grammar page.
- **Bad:** `if sql.strip().upper().startswith("SUBMIT TASK")` in a backend router.

### SQL-002 · `lakespace-sql` implements ADR-002 only

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-sql/`
- **Rule:** `lakespace-sql` MUST accept only the canonical LakeSpace spellings of [ADR-002](../architecture/native-engine/ADR-002-lakespace-sql-dialect.md) plus the Snowflake spellings that ADR-002 §4 lists, as listed in `src/functions.rs` (`SPELLINGS`, `DATE_PART_SPELLINGS`).
- **Why:** One documented dialect is what users, docs and tests can rely on; accepting more spellings widens the contract with no decision behind it.
- **Check:** CI `engine`; Test `engine/crates/lakespace-sql/tests/it/sql_functions.rs`
- **Exceptions:** None.

### SQL-003 · Other dialects' synonyms are rejected with a hint

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-sql/`
- **Rule:** A synonym or compatibility spelling from another dialect MUST be rejected with `LAKESPACE_SYNONYM_NOT_ALLOWED` and a hint that names the canonical spelling.
- **Why:** A refusal that names the right spelling teaches the dialect; silent acceptance spreads non-canonical SQL into saved worksheets.
- **Check:** CI `engine`; Test `engine/crates/lakespace-sql/tests/it/frontend.rs`
- **Exceptions:** The Snowflake spellings ADR-002 §4 lists (SQL-002).
- **Good:** `SELECT UCASE(name)` fails with `LAKESPACE_SYNONYM_NOT_ALLOWED` and a hint naming `UPPER` (the `SYNONYMS` table in `src/functions.rs`).
- **Bad:** Treating `UCASE` as an alias of `UPPER`.

### SQL-004 · Unquoted identifiers fold to lowercase

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-sql/`
- **Rule:** Unquoted identifiers MUST fold to lowercase, and quoted identifiers MUST stay exact and case-sensitive (ADR-002 Q1).
- **Why:** Lowercase folding matches DataFusion's normalization and Iceberg catalogs, which store lowercase names.
- **Check:** CI `engine`; Review
- **Exceptions:** None.

### SQL-005 · Unsupported SQL fails explicitly before planning

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-sql/`
- **Rule:** An unsupported clause, option or managed statement MUST fail with an explicit LakeSpace error before planning; it MUST NOT be ignored or passed through.
- **Why:** An ignored clause returns an answer to a different question than the user asked, and nobody notices.
- **Check:** CI `engine`; Test `engine/crates/lakespace-sql/tests/it/errors.rs`
- **Exceptions:** None.
- **Bad:** Parsing a table option the engine does not support and planning the statement without it.

### SQL-006 · Snowflake function support is tracked

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-sql/src/functions.rs`, `docs/architecture/native-engine/grammar/snowflake-functions.md`
- **Rule:** A change that adds, changes or removes a Snowflake-spelled function in `lakespace-sql` MUST update `docs/architecture/native-engine/grammar/snowflake-functions.md` in the same change.
- **Why:** The tracking page is the one list of which Snowflake functions LakeSpace supports and how.
- **Check:** Review
- **Exceptions:** None.

### SQL-007 · StarRocks exists only as an external catalog connector

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** Code, SQL and names MUST NOT add StarRocks dialect compatibility, StarRocks engine fallbacks, StarRocks-shaped SQL or StarRocks names outside the StarRocks external catalog connector.
- **Why:** StarRocks is one of the catalogs a user adds (PostgreSQL, Snowflake, StarRocks), never the engine; StarRocks-shaped SQL elsewhere brings the retired engine back by the side door.
- **Check:** Test `backend/tests/unit/test_no_starrocks_access.py`; Test `backend/tests/unit/query_autopilot/test_no_starrocks_statements.py`; Review
- **Exceptions:** The connector (`backend/app/modules/catalog/sources/starrocks.py` and the StarRocks connection type in `engine/crates/lakespace-sql/src/plan/connections.rs`), benchmarks that use StarRocks as a baseline, and history that is not rewritten.
- **Source:** Owner, 7 Dec 2026

## The app's engine port

### SQL-008 · The app has no SQL parser, tokenizer or rewrite

- **Level:** MUST NOT
- **Scope:** `backend/`, `frontend/`
- **Rule:** The app MUST NOT add a SQL parser, tokenizer or SQL rewrite, or import a SQL grammar; it asks the engine through `backend/app/sql_frontend/engine/`.
- **Why:** The engine is the only owner of what SQL means; an app-side reading of a statement disagrees with the engine on edge cases.
- **Check:** Test `backend/tests/unit/test_app_parser_users.py`; CI `single-engine-guard`; CI `backend-unit`
- **Exceptions:** None.
- **Bad:** `import sqlglot` to find the tables a statement reads.

### SQL-009 · A refused statement is reported, not rerouted

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** A statement the engine refuses MUST be reported to the caller with the engine's error, and MUST NOT be translated or routed to another path.
- **Why:** Rerouting a refusal is a second parser in disguise and bypasses the engine's governance.
- **Check:** Review
- **Exceptions:** None.
- **Bad:** Catching a refusal of `SET @v = 1` and storing the variable in the app.

### SQL-010 · User-data access goes through `current_engine()`

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** New code that reads or writes user data MUST go through `current_engine()` in `backend/app/sql_frontend/engine/selection.py`, never a direct driver connection.
- **Why:** `current_engine()` returns the one configured `LakeSpaceEngine` over the Rust gateway; a driver connection has no caller identity or policy.
- **Check:** Test `backend/tests/unit/test_no_starrocks_access.py`; Review
- **Exceptions:** Control metadata queries against PostgreSQL are not user data and stay in the app.

### SQL-011 · The engine port fails closed on incomplete configuration

- **Level:** MUST
- **Scope:** `backend/app/sql_frontend/engine/`
- **Rule:** `current_engine()` MUST fail closed, refusing to build an engine, when the gateway configuration is incomplete.
- **Why:** A partial configuration that falls back to defaults can reach the wrong gateway or run without a signing key.
- **Check:** CI `backend-unit`; Review
- **Exceptions:** None.

### SQL-012 · Engine sessions open with the caller's own identity

- **Level:** MUST
- **Scope:** `backend/app/sql_frontend/engine/`
- **Rule:** Engine sessions for user statements MUST open with the caller's own principal and active role in the signed identity assertion.
- **Why:** The gateway authorizes from the session's identity; any other identity gives the caller someone else's privileges.
- **Check:** CI `backend-unit`; CI `gateway-e2e`; Review
- **Exceptions:** The syntax analysis service principal for syntax-only analysis (SQL-013).

### SQL-013 · Catalog-bound analysis uses the caller's session

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** Analysis that needs the catalog (names, types or privileges) MUST use the caller's `EngineSession.analyze`; `syntax.analyze_*` in `engine/syntax.py`, which runs as the service principal `svc_syntax`, MUST be used only for syntax-only analysis.
- **Why:** `svc_syntax` holds no privilege, so catalog answers through it are wrong or leak what the caller cannot see.
- **Check:** Review
- **Exceptions:** None.
- **Good:** Column types for a worksheet come from the caller's session.
- **Bad:** Calling `syntax.analyze_expressions` to check whether the caller may read a table.

### SQL-014 · Plans, analyses and results are credential-free

- **Level:** MUST
- **Scope:** `backend/app/sql_frontend/`, `engine/crates/lakespace-sql/`
- **Rule:** Plans, statement analyses and results MUST NOT contain credentials or secret values.
- **Why:** These objects are cached, logged, shown in the UI and passed to agents; a secret in them leaks everywhere they go.
- **Check:** Review
- **Exceptions:** None.

### SQL-015 · Stages and connections are authorized before a secret is resolved

- **Level:** MUST
- **Scope:** `backend/app/sql_frontend/`, `engine/crates/`
- **Rule:** Every stage and connection scope a statement uses MUST be authorized for the caller before any secret for it is resolved.
- **Why:** Resolving first lets a refused caller trigger credential use and timing signals for a stage they may not touch.
- **Check:** Review
- **Exceptions:** None.

### SQL-016 · Errors and audit text are redacted

- **Level:** MUST
- **Scope:** `backend/app/sql_frontend/`
- **Rule:** Errors and audit text derived from a statement MUST be redacted, and audit text MUST come from `analyze_audit_text`, which returns literal-free text.
- **Why:** Statement literals carry passwords, keys and personal data that audit logs keep for a long time.
- **Check:** Review
- **Exceptions:** None.

### SQL-017 · Effects and destructive confirmations are declared explicitly

- **Level:** MUST
- **Scope:** `backend/app/sql_frontend/analysis/effects.py`
- **Rule:** Statement effects and destructive confirmations MUST be declared explicitly in `backend/app/sql_frontend/analysis/effects.py` (`PlanEffects`), not inferred from statement text in a caller.
- **Why:** Confirmation prompts and agent consent depend on knowing whether a statement drops, deletes or replaces data.
- **Check:** CI `backend-unit`; Review
- **Exceptions:** None.

### SQL-018 · No implied rollback or atomicity

- **Level:** MUST NOT
- **Scope:** `backend/app/sql_frontend/`
- **Rule:** The app MUST NOT tell a caller, in an API, message or confirmation, that a statement can be rolled back or is atomic unless the engine provides that for it.
- **Why:** A user who believes a change is reversible takes risks they would not take otherwise.
- **Check:** Review
- **Exceptions:** None.

### SQL-019 · Tests that need the gateway's analysis carry `requires_gateway`

- **Level:** MUST
- **Scope:** `backend/tests/`
- **Rule:** A backend test whose logic needs the gateway's SQL analysis MUST carry the `requires_gateway` marker, so it runs against a real gateway when `LAKESPACE_GATEWAY_BIN` is set (`backend/tests/unit/conftest.py`).
- **Why:** A fake analysis in a test is a second SQL parser that passes while the engine disagrees.
- **Check:** CI `gateway-e2e`; Review
- **Exceptions:** None.
