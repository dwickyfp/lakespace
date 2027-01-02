# Backend guide

Scope: `backend/`. The [rulebook](../docs/rules/README.md) is binding here: read it and the rules listed below before you change this code.

## What lives here

The Python application: FastAPI web and query roles, the feature domains, the
worker and scheduler roles and the MySQL-protocol proxy. Under the owner
decision of 30 December 2026 ([BACKEND_RUST.md](../docs/roadmap/BACKEND_RUST.md))
Python and FastAPI own the application API; the core lives in the Rust engine.
Paths below are repository-relative; commands run from `backend/`.

| Path | What it holds |
| --- | --- |
| `backend/app/main.py` | FastAPI app; `LAKESPACE_PROCESS_ROLE` (`all`, `web`, `query`) selects its startup duties |
| `backend/app/modules/` | Feature domains: router (HTTP I/O), service (domain behavior), repositories and adapters (persistence, external I/O) |
| `backend/app/sql_frontend/engine/` | The engine port: Flight SQL to `lakespace-gateway`, one session per caller identity and active role |
| `backend/app/core/metadata_db.py` | The one async psycopg 3 pool owner for PostgreSQL metadata, and its 409/503 exceptions |
| `backend/app/core/metadata_migrations.py`, `metadata_cutover.py`, `metadata_importer.py` | One-shot migrator, epoch and cutover tool, metadata import |
| `backend/metadata_migrations/` | Ordered PG migrations (see its [guide](metadata_migrations/AGENTS.md)) |
| `backend/app/core/config.py` | Settings |
| `backend/app/storage/secrets.py` | Secret resolution; encryption helpers in `backend/app/common/crypto.py` |
| `backend/app/common/durable_jobs.py`, `job_wakeups.py` | Durable-job infrastructure and Redis wakeups |
| `backend/app/worker/`, `backend/app/scheduler/` | Worker and scheduler roles (see the [runtime guide](app/worker/AGENTS.md)) |
| `backend/app/proxy/` | MySQL-protocol proxy |
| `backend/app/modules/catalog/sources/starrocks.py` | StarRocks external-catalog source, the only `asyncmy` user, with `backend/app/mysql_driver_guard.py` |
| `backend/scripts/check_user_data_system_access.py` | Boundary check for system shortcuts in user-data adapters (CI `backend-static`) |

Runtime and dependency truth: `backend/.python-version` (Python 3.11),
`backend/pyproject.toml` and `backend/uv.lock`.

Current domain docs: [Intelligence](../docs/28-intelligence-foundation.md),
[native ML](../docs/28-native-ml-runtime.md) and
[task orchestration](../docs/08-task-manager.md). Historical backend
architecture examples do not describe the current module layout or database
APIs.

## Rules for this scope

From [backend.md](../docs/rules/backend.md):
- `BE-001` Application APIs stay on Python and the latest stable FastAPI
- `BE-002` New core components are built in safe Rust
- `BE-003` Routers and adapters stay thin
- `BE-004` Application code lives in its existing feature domain
- `BE-005` Services own behavior; repositories and adapters own I/O
- `BE-006` Runtime and dependencies come from the pinned files
- `BE-007` Guides do not copy dependency lists
- `BE-008` Backend interfaces are typed
- `BE-009` User data goes through the engine port
- `BE-010` asyncmy is used only by the StarRocks external catalog
- `BE-011` PG metadata goes through the one metadata_db owner
- `BE-012` No synchronous metadata I/O
- `BE-013` System connections serve only control-plane work
- `BE-014` Delegated execution keeps cancellation, sanitized errors and redacted audit
- `BE-015` Inspect migrations and repository before changing durable metadata
- `BE-016` CRUD configuration uses the existing primary-key conventions
- `BE-017` Audit and analytics models follow their actual schema
- `BE-018` Configuration comes through config.py
- `BE-019` Secrets use the existing encryption and resolution
- `BE-020` No plaintext credential fallback
- `BE-021` A new app surface uses the shared services
- `BE-022` The domain service owns the transaction and effect lifecycle
- `BE-023` Routers and tools do not bypass the service
- `BE-024` A shared abstraction needs a concrete shared responsibility
- `BE-025` Contracts are defined before consumers are wired
- `BE-026` Durable commands define their transition and recovery
- `BE-027` Every entrypoint keeps the same identity and authorization
- `BE-028` Startup, routes, tool catalogs and docs register together
- `BE-029` Long-running work runs in its owning runtime role
- `BE-030` No fire-and-forget tasks as durable jobs
- `BE-031` No untrusted ML or Python inside the API
- `BE-032` Admission and dependency pools are bounded
- `BE-060` Backend changes pass the unit and coverage run
- `BE-061` Backend changes pass the agent eval scorecard
- `BE-062` Changed Python files pass Ruff
- `BE-063` Full-application mypy passes
- `BE-064` Data-path changes run the real-engine integration suites
- `BE-065` Integration suites use throwaway keys and CI's fixtures
- `BE-066` User-data adapter changes run the system-access check

From [data-safety.md](../docs/rules/data-safety.md):
- `DAT-003` Reseed and fault tests run only on disposable resources
- `DAT-006` Control metadata lives only in PostgreSQL
- `DAT-009` No dual-write of metadata
- `DAT-010` No metadata backend selection flag
- `DAT-011` No generic SQL dialect-rewrite proxy
- `DAT-015` A prepared store does not authorize a caller switch
- `DAT-017` Repositories use the caller's actor-bound transaction
- `DAT-027` State, definition, job, outbox and audit commit together
- `DAT-030` Intent is persisted before an external effect
- `DAT-031` Unknown outcomes are verified, not replayed
- `DAT-048` Metadata changes run the real PostgreSQL 18 suite

Process-role rules (`BE-033` to `BE-059`) are listed in the
[runtime guide](app/worker/AGENTS.md); metadata rules in the
[metadata guide](metadata_migrations/AGENTS.md).

From other areas that apply here:

[architecture.md](../docs/rules/architecture.md):
- `ARC-001` The Rust engine decides what SQL means
- `ARC-003` A missing engine answer becomes a gateway action
- `ARC-009` New capabilities extend the existing owner
- `ARC-012` Features are active by default
- `ARC-021` Callers, schemas, wiring, permissions and docs change together

[one-source.md](../docs/rules/one-source.md):
- `ONE-002` Search for the owner before writing new logic
- `ONE-003` No parallel implementation of an owned concept
- `ONE-004` A helper needed twice moves to one owner
- `ONE-011` Business validation is defined once on the server
- `ONE-012` A configuration default is written in one place

[security.md](../docs/rules/security.md):
- `SEC-003` User data is authorized by principal, one active role and the policy store
- `SEC-024` Caller credentials are never replaced by privileged ones
- `SEC-034` Stored secrets are never exposed

[testing.md](../docs/rules/testing.md):
- `TST-001` A change runs every gate its paths require
- `TST-005` Checks are never weakened to pass

## Commands

[CI](../.github/workflows/ci.yml) owns setup, pins and gate status. Jobs:
`backend-unit`, `backend-static`, `metadata-pg`, `gateway-e2e`.

```bash
uv sync --locked
uv run pytest tests/unit --cov=app --cov-branch --cov-report=term-missing --cov-report=xml:coverage.xml
uv run python -m tests.eval.report
uv run ruff check --force-exclude <changed .py paths relative to backend/>   # blocking
uv run ruff check .                                                          # full tree, report-only
uv run mypy app --no-error-summary                                           # blocking
uv run python scripts/check_user_data_system_access.py                       # user-data adapter changes
uv lock --upgrade-package fastapi                                            # FastAPI update
```

Integration suites: `gateway` suites start the `lakespace-gateway` binary on
loopback (`LAKESPACE_GATEWAY_BIN`); `metadata_pg` suites need a disposable TLS
PostgreSQL 18 fixture (`tests/integration/prepare_metadata_fixture.py`,
`LAKESPACE_TEST_METADATA_ADMIN_DSN`, `LAKESPACE_TEST_METADATA_DISPOSABLE=acknowledged`).
Copy the exact commands and environment from the `gateway-e2e` and
`metadata-pg` jobs.

## Related guides

| Change | Guide |
| --- | --- |
| PG schema, metadata transactions, grants/RLS, import, epoch/cutover | [Metadata](metadata_migrations/AGENTS.md) |
| Process lifecycle, HTTP/worker split, scheduler/proxy startup, scaling | [Runtime](app/worker/AGENTS.md), [Docker](../docker/AGENTS.md) |
| Query service, proxy, ML SQL preparation, grammar, dialect helpers, SQL tests | [SQL frontend](app/sql_frontend/AGENTS.md) |
| Auth, role gates, the policy store, stage authorization, user-data adapters | [Access control](app/modules/access_control/AGENTS.md) |
| Assistant loop, providers, tool registry, consent, evals | [Assistant](app/modules/assistant/AGENTS.md) |
| Studio agents, Missions, automations, resources, semantic agent tools | [Agents](app/modules/agents/AGENTS.md) |
| Workspace files, versions, shares, object publication | [Workspaces](app/modules/workspaces/AGENTS.md) |
| Notebook documents, packages, runtimes, data tokens | [Notebooks](app/modules/notebooks/AGENTS.md) |
| Autopilot recommendation, experiment and apply lifecycle | [Autopilot](app/modules/query_autopilot/AGENTS.md) |
| Native datasets, charts, dashboards, Dataviz | [Native visualization](app/modules/viz/AGENTS.md) |
| Test Compose, seed scripts, engine fixtures | [Docker](../docker/AGENTS.md) |
