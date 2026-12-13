# Functional SQL test matrix

The Python suite in `backend/tests/integration/functional_sql/` executes SQL through
LakeSpace's public MySQL proxy. It checks values, result types, refusals, fixture effects,
and cleanup. A generated recipe is a candidate test; it becomes evidence only after
execution and a passing oracle.

The suite is still being verified. The full matrix has not passed. Do not infer
complete SQL support from the inventory, generated cases, or a passing subset.

## Status on the LakeSpace engine

The suite has **not yet been ported** to the LakeSpace engine. Its inventory
still reads a grammar file that no longer exists
(read by `inventory.py` and `manifest.py`) and lists functions with `SHOW FULL BUILTIN FUNCTIONS`, so it
cannot run as written against the current stack. Its recorded baseline
(`baseline.json`, `scalar_registry.json`, `engine_registry.json`) describes the
earlier engine's function catalog, not LakeSpace SQL. Porting it means
re-basing the inventory on the LakeSpace grammar and the engine's function
registry.

Current evidence for LakeSpace SQL is the engine's conformance registry,
`engine/crates/lakespace-sql/conformance/registry.tsv` (one row per conformance
ID with its status), with the integration tests in
`engine/crates/lakespace-sql/tests/it/` and the gateway's tests. The grammar is
[docs/architecture/native-engine/grammar/](../architecture/native-engine/grammar/README.md),
and the meaning of each conformance ID is in its
[conformance list](../architecture/native-engine/grammar/conformance.md).

## Inventory and manifest

The manifest records every inventory identity, even when no executable case exists.
Each entry carries its source, cases, SQL, setup, expected result, oracle, and
prerequisite. Unmapped entries remain blocked. Internal names and pseudo-types
require an explicit supported user path or a sourced exclusion; their presence in
`SHOW FUNCTIONS` alone does not establish a callable public contract.

## Required coverage

Coverage is derived from the inventory, so the required groups are set again when
the inventory is re-based on the LakeSpace engine.

Every supported public signature needs a positive case. Additional cases cover
NULL, empty inputs, type limits, overflow, decimal precision, invalid arguments,
missing objects, dependency failures, and denied permissions. Aggregate states
must be constructed by their owning functions. Casting an ordinary scalar into a
state is not evidence.

## Execution

Run from `backend/` with the repository's Python 3.11 environment:

```bash
uv sync --locked
uv run python -m tests.integration.functional_sql.run --target local --suite all --strict
```

Provide `LAKESPACE_SQL_TEST_PASSWORD` through a private environment or use the
interactive password prompt. The runner never places the password in process
arguments. The real mysql:8.0 client reads a temporary private option file.

Useful selections:

```bash
uv run python -m tests.integration.functional_sql.run --inventory --strict
uv run python -m tests.integration.functional_sql.run --suite core --workers 1 --strict
uv run python -m tests.integration.functional_sql.run --suite scalar,complex --workers 1 --strict
uv run python -m tests.integration.functional_sql.run --suite conditional,analytic,table --workers 1 --strict
uv run python -m tests.integration.functional_sql.run --suite geospatial --strict
uv run python -m tests.integration.functional_sql.run --suite geospatial,protocol --strict
uv run python -m tests.integration.functional_sql.run --suite stage --strict
uv run python -m tests.integration.functional_sql.run --suite ai --configure-ai --strict
uv run python -m tests.integration.functional_sql.run --suite all --rerun /path/to/report.json --strict
```

`--case` selects a case ID glob and can be repeated to select multiple cases. `--report-dir` selects an artifact directory.
For the user-authorized security exclusion in this development run, append
`--exclude-group security --exclusion-reason "User requested skipping security cases"`.
The runner preserves these cases as `USER_EXCLUDED` in `excluded_cases.json` and
the manifest. They never count as passed tests or positive coverage.

`--host`, `--port`, `--api-url`, and `--user` select explicit endpoints and a caller.
`--role` defaults to `ACCOUNTADMIN`; both clients explicitly activate that role.
Use a role assigned to the tested principal for restricted-access cases.
ML fixture training defaults to LakeSpace's `balanced` mode. `--ml-mode` selects
`interactive`, `balanced`, or `best`; the chosen mode and SQL appear in the report.
Mode-specific deadlines still apply. A timeout remains a blocked prerequisite,
including when another mode can train successfully.
The pytest adapter can run the same matrix:

```bash
LAKESPACE_SQL_TEST_SUITE=core uv run pytest tests/integration/functional_sql/test_acceptance.py -v
```

The adapter requires `LAKESPACE_SQL_TEST_PORT`, `LAKESPACE_SQL_TEST_API_URL`, and
`LAKESPACE_SQL_TEST_PASSWORD`. Its `functional_sql` marker keeps it separate from the
ordinary seeded `engine` CI selection. Missing explicit configuration fails.

All outcomes must pass for exit zero. `--strict` documents that intent; omitting it
does not weaken failure handling. Unknown groups and empty selections fail.
Inventory drift also blocks the run. Update the baseline only after researching
and reviewing the changed signatures and grammar alternatives.

## Fixtures and boundaries

Each run creates its own `lakespace_sql_test_*` database and deterministic data. Stage
fixtures use unique names and prefixes. Provisioning and confirmation use LakeSpace's
existing API, while primary query evidence comes from the public MySQL path.
Cleanup checks database absence and removes uploaded files before stage metadata.
A private `fixtures.json` journal records each provisioning attempt before dependent
work. An interrupted run can recover its owned objects with:

```bash
uv run python -m tests.integration.functional_sql.run --cleanup-fixtures /path/to/fixtures.json
```

Recovery verifies the target, API endpoint, principal, and fixture name/scope
before removing objects. Its report preserves the original run's failed outcomes.
Task tests check metadata and sink data, native task effects, and isolated worker
completion. ML tests train the five supported kinds through the authenticated API
and verify predictions and forecasts through MySQL. Training evidence is retained
per model when a later dependency fails. Task/model/file cleanup precedes database
cleanup.
A failed cleanup is part of the report and prevents a successful run.

State combinator trials require `--isolated-stack`, a separate proxy port, and a
separate API endpoint. The runner rejects the active local endpoints for this
mode. Restart/fault/shared-data/global trials also belong in disposable stacks.
Never seed the active governed LakeSpace deployment or remove another checkout's
containers or volumes.

Proxy transactions run on the caller's engine session: committed rows persist,
rolled-back rows do not, and a role change inside a transaction is refused.
Unsupported session changes must return explicit errors. Supported system
settings execute on the caller connection. A script answers one result per
statement; `USE`, role changes and assignments inside it apply to the statements
after them. Destructive cases run on their own tables, never on shared fixtures. Bounded ML
prediction and API materialization retain their existing relay contract.
User-variable expressions are evaluated once through the caller's SQL path;
later reads use the saved value. Assignment failures preserve the previous value.
Model deletion verifies physical artifact absence before removing registry
identity; failed storage cleanup leaves metadata available for retry.

## AI spending

The approved configuration uses Kenari `deepseek-v4-1-flash` for the seven aliases.
`--configure-ai` persists these aliases through LakeSpace's existing configuration API.
The test first verifies redaction with a synthetic canary. A failed redaction check
blocks live provider work.

The shared ledger defaults to `/tmp/lakespace-functional-sql/ai-budget.json`. It reserves
a conservative per-call upper bound before live execution, including token
headroom and retries, and refuses reservations above US$10. Reports distinguish
this upper bound from actual billed usage, which SQL responses do not expose.
Preserve the ledger across runs; deleting it would reset the shared budget.

## Reports and interpretation

The runner writes `inventory.json`, `cases.json`, `excluded_cases.json`, `manifest.json`,
`fixtures.json`, `report.json`,
`junit.xml`, and `report.html`. JSON preserves observed rows and column metadata,
SQL reproductions, timings, coverage identities, cost reservation, and cleanup
evidence. Failed effect checks retain their observed values. A MySQL timeout
closes the connection before another query can consume its delayed response.
HTML escapes SQL/data. JUnit records blocked cases as errors with zero
skips.
Reports include hashes of application source, harness, and repository configuration
files before and after execution. Changing these files during a run blocks the
result and requires rerunning. These hashes describe disk contents; the test
operator must also start the API/proxy from the same code before acceptance.

`function_signatures_positive` counts passing value/effect cases.
`function_signatures_refusal` counts passing expected-refusal cases separately.
The union, `function_signatures_tested`, measures tested contracts and does not
mean every listed overload executed successfully. A subset's PASS applies only to
that selection. Full `all` runs add blocked outcomes for every unmapped function
or statement. `scalar_logical_overloads_tested` counts passing typed recipes from
the source registry independently of the lossy catalog entries.

## Completion gates

Complete coverage means the mandatory supported matrix and documented exclusions
have been reviewed, every required live case passed, and cleanup and LakeSpace health
were verified. It does not guarantee every possible SQL/input combination.

Before delivery, run the full backend unit coverage suite, eval scorecard,
changed-file Ruff, seeded real-engine integration with all isolated port overrides,
and the gateway's policy-store and role acceptance (CI "Engine policy store" and
"Engine stack gates"). Grammar changes are made in the engine's grammar and need
its conformance registry and tests updated. Required checks must cover the final
code after remote-main integration. Missing dependencies, engine crashes,
incomplete coverage, failed checks, or failed cleanup block commit/push under
the repository's completion rules.
