# One source of truth rules

Every concept in LakeSpace has exactly one implementation, in one owner. A
concept is anything whose meaning must not differ between two places: a
parser, compiler or grammar, a type mapping, a validation or limit, a SQL
builder, a formula, a business rule, an enum or vocabulary, a wire schema, a
configuration default. These rules say how to find the owner before writing
code, how to move an implementation without leaving a second one behind, and
how shared values cross languages. [architecture.md](architecture.md) says
which component owns SQL; this file applies the same principle to everything.

CI's duplication guard (`.github/scripts/duplication_guard.py`, run in the
`single-engine-guard` job) finds copied Python functions and value lists
written in more than one file, and fails when either grows.

## Finding the owner

### ONE-001 · Each concept has one owner

- **Level:** MUST
- **Scope:** all
- **Rule:** Each concept MUST have exactly one implementation, in the owner the table below names or, for a concept not listed, in the module that already implements it.
- **Why:** Two implementations of one concept disagree sooner or later, and users then get different answers from different paths.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** None.

| Concept | Owner |
| --- | --- |
| SQL parsing, validation, binding and errors | `engine/crates/lakespace-sql` |
| Semantic views and semantic plans | `lakespace_sql::semantic_compile`, gateway action `CompileSemanticPlan` |
| Chart calculations and calculated fields | `lakespace_sql::calc`, gateway action `AnalyzeCalculations` |
| Expression analysis | Gateway action `AnalyzeExpressions` |
| Query families for Query Autopilot | `lakespace_sql::autopilot`, gateway action `AnalyzeAutopilotQuery` |
| Column types of tables and queries | The engine's Arrow schema; the app maps Arrow types and never parses SQL type names |
| Privileges, row filters and masks | `engine/crates/lakespace-policy` and the policy store |
| Role name comparison | `backend/app/common/roles.py` |
| Control metadata access | `backend/app/core/metadata_db.py` |
| Application configuration and defaults | `backend/app/core/config.py` |
| Secret encryption | `backend/app/common/crypto.py` and `backend/app/storage/secrets.py` |
| Native visualization contracts | `backend/app/modules/viz/contracts/`, generated for the browser by `backend/scripts/generate_viz_contracts.py` |
| Public route manifest | `backend/scripts/generate_route_manifest.py` |
| Browser API access | `frontend/src/lib/api-client.ts` |
| Design tokens | `docs/design/lakespace/tokens.json`, mirrored in `frontend/src/styles/theme.css` |

### ONE-002 · Search for the owner before writing new logic

- **Level:** MUST
- **Scope:** all
- **Rule:** Before writing logic for a concept, a contributor MUST look for its existing implementation (the owner table, then a search of `engine/`, `backend/app/` and `frontend/src/` for its names and key terms, then the gateway actions in `engine/crates/lakespace-gateway/src/analyze.rs`) and MUST state what was found in the pull request description.
- **Why:** Most duplicates are written by someone who did not know the first one existed.
- **Check:** Review
- **Exceptions:** None.
- **Good:** "Searched `rg -n 'quarter|week' backend/app frontend/src`: the time grains are defined in `viz/contracts/queries.py`; the new filter imports them."

A search that is usually enough:

```bash
rg -n -i '<name>|<synonym>' engine/crates backend/app frontend/src
rg -n 'pub const [A-Z_]+: &str = "' engine/crates/lakespace-gateway/src/analyze.rs
rg -n '<value one>.*<value two>' backend/app frontend/src   # an enum or vocabulary
```

## One implementation

### ONE-003 · No parallel implementation of an owned concept

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A change MUST NOT add a second implementation of an owned concept in another module, component or language, whether written anew, translated or copied.
- **Why:** A parallel implementation is a second source of truth, and its drift shows up as bugs only on one path.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** The test oracles ONE-015 allows.
- **Bad:** `backend/app/sql_frontend/binding/types.py` parsed SQL type names with StarRocks-shaped rules while the engine had its own types, so timestamp columns were refused; PR #943 replaces it with the engine's Arrow schema.

### ONE-004 · A helper needed twice moves to one owner

- **Level:** MUST NOT
- **Scope:** `backend/app/`, `frontend/src/`, `engine/crates/`
- **Rule:** When a second module needs existing helper code, the change MUST NOT copy it; it MUST import it from its owner or move it to a shared module that both import.
- **Why:** Copied helpers get fixed in one place and stay broken in the other.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** None.
- **Bad:** `_iso` in `backend/app/modules/agents/repository.py` and `backend/app/modules/assistant/repository.py`, and `_text_from_frame` in the agents and assistant routers, are the same code in two files (counted in the duplication guard's baseline).

### ONE-005 · A move deletes the old implementation in the same pull request

- **Level:** MUST
- **Scope:** all
- **Rule:** A change that moves a concept to a new owner MUST delete the old implementation, its callers' references to it and its now-unused tests in the same pull request.
- **Why:** An old implementation left "for now" keeps callers, gets fixed separately and never goes away.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** Readers of stored data in an earlier format, as ONE-007 allows.
- **Good:** PR #929 moved semantic compilation to `lakespace_sql::semantic_compile` and deleted the Python compiler, derived-metric and calculation modules in the same change; PR #941 then removed the second join planner in `plan/semantic.rs` so `SEMANTIC_VIEW` uses the same compiler.

### ONE-006 · A move proves parity before the old code goes

- **Level:** MUST
- **Scope:** all
- **Rule:** A change that moves a concept MUST first run the old implementation's cases (its tests, golden files or recorded inputs) against the new owner and MUST show equal results or list each intended difference in the pull request.
- **Why:** Parity tests are the evidence that deleting the old code loses nothing.
- **Check:** Review
- **Exceptions:** None.
- **Good:** During PR #929 every unit test that compiled a semantic plan ran both compilers; none of 12,661 tests produced a different SQL text, error class or message, and only then was the Python compiler deleted.

### ONE-007 · No fallback, shadow or dual-run path

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A change MUST NOT keep a replaced implementation reachable as a fallback, a shadow or comparison run, a `try` new `except` old, or a `legacy` module that callers can still use.
- **Why:** A fallback hides failures of the new owner and keeps the old one alive.
- **Check:** Review
- **Exceptions:** Read-only upcasters for stored data in an earlier format (the schema-2 canvas upcaster in `backend/app/modules/viz/canvas.py`, `backend/app/modules/notebooks/legacy_notebooks.py`), which read old data and write only the current format.
- **Bad:** `try: plan = gateway.compile(model) except EngineError: plan = python_compile(model)`.

### ONE-008 · No switch between an old and a new path

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A change MUST NOT add a setting, flag or environment variable that selects between an old and a new implementation of a concept.
- **Why:** A selector keeps two implementations in production and doubles the paths to test.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** None.

## Shared values and contracts

### ONE-009 · Values shared across languages are generated from one source

- **Level:** MUST
- **Scope:** `backend/app/`, `frontend/src/`, `engine/crates/`
- **Rule:** An enum, vocabulary, constant set or schema that more than one language or component needs MUST be defined once and generated or served to the others (a generator script with a `--check` mode, or an API response), and MUST NOT be written out again by hand.
- **Why:** Hand-copied vocabularies drift: a value added on the server is rejected by the browser, or the other way round.
- **Check:** CI `single-engine-guard`; CI `backend-static`; Review
- **Exceptions:** A single wire value compared in one place, test fixtures, and documentation examples.
- **Good:** `backend/scripts/generate_viz_contracts.py` writes the browser's dataviz contracts from the Pydantic models, and CI runs it with `--check`.
- **Bad:** The time grains `day, week, month, quarter, year` are written out in 15 files across `backend/app/` and `frontend/src/` (counted in the duplication guard's baseline).

### ONE-010 · Generated files are never edited by hand

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A contributor MUST NOT edit a generated file by hand; the change MUST edit the source and rerun the generator, and every generator MUST have a drift check in CI.
- **Why:** A hand edit is overwritten by the next run, or makes the copy differ from its source.
- **Check:** CI `backend-static`; CI `backend-performance`; CI `frontend`; Review
- **Exceptions:** None.

### ONE-011 · Business validation is defined once on the server

- **Level:** MUST
- **Scope:** `backend/app/`, `frontend/src/`
- **Rule:** A validation, limit or default that decides whether a request is accepted MUST be defined once on the server, and the frontend MUST take it from the API's schema or response rather than write its own copy.
- **Why:** A client-side copy accepts what the server refuses, or refuses what it accepts.
- **Check:** Review
- **Exceptions:** Checks that only shape input (a required field is empty, a number field holds text) may run in the browser when the server enforces the same rule.

### ONE-012 · A configuration default is written in one place

- **Level:** SHOULD
- **Scope:** all
- **Rule:** A configuration default SHOULD be defined once, in `backend/app/core/config.py` for the app or the engine's configuration type for the engine, with Compose files, scripts and docs setting explicit values or linking to it rather than restating the default.
- **Why:** Two defaults for one setting make deployments behave differently from development without anyone changing a value.
- **Check:** Review
- **Exceptions:** The production template's explicit values, which are deployment configuration.

## Keeping it that way

### ONE-013 · The duplication guard baseline only goes down

- **Level:** MUST NOT
- **Scope:** `.github/duplication-guard/`
- **Rule:** A change MUST NOT add a new duplicate group or spread an existing one to more files in `.github/duplication-guard/baseline.json`, and an allowlist entry MUST give its `reason`.
- **Why:** The baseline holds today's duplicates so they can be removed; it must not become a place to park new ones.
- **Check:** CI `single-engine-guard`; Test `.github/scripts/test_duplication_guard.py`
- **Exceptions:** None.

### ONE-014 · A duplicate in a touched file is removed when in scope

- **Level:** SHOULD
- **Scope:** all
- **Rule:** A change that edits code holding a baselined duplicate SHOULD remove that duplicate when doing so stays within the change's scope, and then lower the baseline with `duplication_guard.py --update`.
- **Why:** The baseline shrinks fastest when each change cleans up what it touches.
- **Check:** Review
- **Exceptions:** The removal would change behavior outside the task.

### ONE-015 · A test oracle is independent of the code under test

- **Level:** MUST NOT
- **Scope:** `backend/tests/`, `frontend/src/`, `engine/`
- **Rule:** A test MUST NOT compute its expected value by reimplementing the code under test; it MUST use fixed expected values, golden files or an independent reference implementation.
- **Why:** A copied oracle repeats the bug it should catch.
- **Check:** Review
- **Exceptions:** Reference engines used only as test oracles: DuckDB in the TPC-H checks and the Iceberg Java fixtures.

### ONE-016 · Text states a rule once and links to it

- **Level:** MUST
- **Scope:** all
- **Rule:** Guides, docs and skills MUST link to a rule or a document that owns a fact instead of restating it.
- **Why:** Restated rules drift into contradictions, which is what this rulebook replaced.
- **Check:** CI `rules-lint`; Review
- **Exceptions:** User docs in `/docs` restate behavior for users in their own words.
