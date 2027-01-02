# Backend rules

These rules govern the Python application in `backend/`: the FastAPI web and
query roles, the feature domains under `backend/app/modules/`, the worker and
scheduler roles, and the MySQL-protocol proxy. The scoped guides are
[backend/AGENTS.md](../../backend/AGENTS.md) and
[backend/app/worker/AGENTS.md](../../backend/app/worker/AGENTS.md).
PostgreSQL metadata transactions, migrations and cutover are in
[data-safety.md](data-safety.md); general evidence rules are in
[testing.md](testing.md).

## Stack and code structure

### BE-001 · Application APIs stay on Python and the latest stable FastAPI

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** The application API MUST stay on Python with the latest stable FastAPI release, and a FastAPI update MUST change the constraint in `backend/pyproject.toml` and `backend/uv.lock` together through `uv lock --upgrade-package fastapi`.
- **Why:** The owner decided that FastAPI owns the application API permanently; a constraint and lock that disagree install an untested version.
- **Check:** CI `backend-unit`; CI `backend-static`; Review
- **Exceptions:** A blocked upgrade is allowed only with a recorded incompatibility and a follow-up before release.
- **Source:** Owner, 30 Dec 2026 ([BACKEND_RUST.md](../roadmap/BACKEND_RUST.md))

### BE-002 · New core components are built in safe Rust

- **Level:** MUST
- **Scope:** `backend/`, `engine/`
- **Rule:** A new core component (execution, planning, policy enforcement, storage, a scheduling primitive or a protocol engine) MUST be built in safe Rust in `engine/`, not in Python in `backend/`.
- **Why:** The owner decision keeps Python for application APIs and moves the core to Rust; new Python core work grows what must later be ported.
- **Check:** Review
- **Exceptions:** A necessary `unsafe` boundary is allowed when its invariants are documented and reviewed. Python-specific execution that already exists (agent orchestration, ML and notebook runtimes, workers, the MySQL proxy) stays in Python until its approved cutover.
- **Source:** Owner, 30 Dec 2026 ([BACKEND_RUST.md](../roadmap/BACKEND_RUST.md))

### BE-003 · Routers and adapters stay thin

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** A router, agent tool adapter or protocol adapter MUST only validate its input, call the owning domain service and translate the result and errors, and MUST NOT contain domain behavior.
- **Why:** Behavior in an adapter is skipped by every other entrypoint that reaches the same capability.
- **Check:** Review
- **Exceptions:** None.
- **Good:** A router parses a Pydantic request and calls the domain service method.
- **Bad:** A router computes a state transition and writes the domain's table itself.

### BE-004 · Application code lives in its existing feature domain

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** Python application code MUST go into the existing feature domain under `backend/app/modules/` that owns the behavior, following that module's structure, and MUST NOT create a parallel abstraction beside it.
- **Why:** Two owners for one behavior drift apart and split fixes.
- **Check:** Review
- **Exceptions:** A genuinely new domain, added under BE-021 to BE-028.

### BE-005 · Services own behavior; repositories and adapters own I/O

- **Level:** MUST
- **Scope:** `backend/app/modules/`
- **Rule:** Domain behavior MUST live in the domain's service, and persistence and external I/O MUST go through the domain's existing repository or adapter.
- **Why:** One place per responsibility keeps transactions, authorization and error translation consistent.
- **Check:** Review
- **Exceptions:** None.

### BE-006 · Runtime and dependencies come from the pinned files

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** The Python version and dependencies MUST come from `backend/.python-version`, `backend/pyproject.toml` and `backend/uv.lock`, installed with `uv sync --locked`.
- **Why:** CI and production install the reviewed lock; anything else runs untested code.
- **Check:** CI `backend-unit`; CI `backend-static`
- **Exceptions:** None.

### BE-007 · Guides do not copy dependency lists

- **Level:** MUST NOT
- **Scope:** `backend/`, `docs/`
- **Rule:** An `AGENTS.md`, rule or engineering document MUST NOT copy the backend's dependency list or versions; it names `backend/pyproject.toml` and `backend/uv.lock` instead.
- **Why:** A copied list goes stale the next time the lock changes.
- **Check:** Review
- **Exceptions:** None.

### BE-008 · Backend interfaces are typed

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** Backend code MUST use typed Python interfaces, Pydantic models for API request and response schemas, and the established dataclasses of its domain.
- **Why:** Full-application mypy and the OpenAPI contract depend on types being present.
- **Check:** CI `backend-static`; Review
- **Exceptions:** None.

## Data, metadata and configuration access

### BE-009 · User data goes through the engine port

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** Code that reads or writes user data MUST go through the engine port in `backend/app/sql_frontend/engine/` (Flight SQL to `lakespace-gateway`, one session per caller identity and active role).
- **Why:** The gateway is the only place that authorizes user data; another path skips governance.
- **Check:** CI `gateway-e2e`; CI `backend-static`; Script `backend/scripts/check_user_data_system_access.py`; Review
- **Exceptions:** External catalogs a user adds read their own source through the catalog source adapters in `backend/app/modules/catalog/sources/`.

### BE-010 · asyncmy is used only by the StarRocks external catalog

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** `asyncmy` MUST NOT be imported outside the StarRocks external-catalog source `backend/app/modules/catalog/sources/starrocks.py` and its driver hardening module `backend/app/mysql_driver_guard.py`.
- **Why:** StarRocks exists only as an external catalog; a MySQL driver elsewhere reopens a path around the engine.
- **Check:** Test `backend/tests/unit/test_mysql_driver_guard.py`; Review
- **Exceptions:** None.

### BE-011 · PG metadata goes through the one metadata_db owner

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** PostgreSQL metadata access MUST use async psycopg 3 through the one pool owner `backend/app/core/metadata_db.py`, and no other module opens a metadata pool or connection.
- **Why:** One owner enforces pool limits, actor binding, timeouts and error translation for every metadata call.
- **Check:** Test `backend/tests/unit/test_metadata_db_config.py`; CI `metadata-pg`; Review
- **Exceptions:** The one-shot migrator `backend/app/core/metadata_migrations.py` and the cutover tool `backend/app/core/metadata_cutover.py` open their own privileged connections.

### BE-012 · No synchronous metadata I/O

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** Application code MUST NOT perform synchronous PostgreSQL metadata I/O.
- **Why:** A blocking call stalls the event loop for every request in the process.
- **Check:** Review
- **Exceptions:** None.

### BE-013 · System connections serve only control-plane work

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** A system connection MUST serve only control-plane, bootstrap and health operations, and data a caller can see MUST use the existing delegated execution path with the caller's `SecurityContext`.
- **Why:** A system connection carries no caller governance, so caller-visible data read through it leaks across roles.
- **Check:** CI `backend-static`; Script `backend/scripts/check_user_data_system_access.py`; Review
- **Exceptions:** Lines the check script allows with the `lakespace-control-plane` marker.
- **Bad:** An assistant tool calls `execute_system(` to read a user's table.

### BE-014 · Delegated execution keeps cancellation, sanitized errors and redacted audit

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** A change to a delegated execution path MUST preserve cancellation propagation, sanitized error messages and redacted audit logging.
- **Why:** Losing any of them leaks data in errors or logs, or leaves runaway queries.
- **Check:** CI `backend-unit`; CI `gateway-e2e`; Review
- **Exceptions:** None.

### BE-015 · Inspect migrations and repository before changing durable metadata

- **Level:** MUST
- **Scope:** `backend/app/`, `backend/metadata_migrations/`
- **Rule:** Before changing durable metadata, the author MUST read the owning domain's migrations in `backend/metadata_migrations/` and its metadata repository.
- **Why:** The actual schema, grants and revision rules live there, not in a generic template.
- **Check:** Review
- **Exceptions:** None.

### BE-016 · CRUD configuration uses the existing primary-key conventions

- **Level:** MUST
- **Scope:** `backend/app/modules/`, `backend/metadata_migrations/`
- **Rule:** A CRUD configuration table or repository MUST use the primary-key conventions already used by its domain.
- **Why:** Opaque IDs are part of the API contract; a new key style breaks callers and imports.
- **Check:** Review
- **Exceptions:** None.

### BE-017 · Audit and analytics models follow their actual schema

- **Level:** MUST
- **Scope:** `backend/app/modules/`
- **Rule:** An audit or analytics table model MUST follow that table's actual schema in `backend/metadata_migrations/`, not a generic table template.
- **Why:** These tables have append-only and retention semantics a CRUD template does not express.
- **Check:** CI `metadata-pg`; Review
- **Exceptions:** None.

### BE-018 · Configuration comes through config.py

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** Backend configuration MUST be read through the settings in `backend/app/core/config.py`.
- **Why:** One settings owner validates values at startup and keeps secrets out of reprs and logs.
- **Check:** Review
- **Exceptions:** None.

### BE-019 · Secrets use the existing encryption and resolution

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** Stored credentials MUST be encrypted and resolved through the existing encryption and `backend/app/storage/secrets.py` resolution.
- **Why:** A second secret path has its own, unreviewed failure modes.
- **Check:** Test `backend/tests/unit/test_secret_references.py`; Review
- **Exceptions:** None.

### BE-020 · No plaintext credential fallback

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** When encryption or secret resolution fails, the code MUST NOT persist a plaintext credential as a fallback; it fails the operation.
- **Why:** A fallback turns a transient error into a permanent plaintext secret.
- **Check:** Test `backend/tests/unit/test_secret_keys_failclosed.py`; Test `backend/tests/unit/test_secret_reference_failclosed_paths.py`
- **Exceptions:** None.

## Adding an app or domain

### BE-021 · A new app surface uses the shared services

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** A new app or domain MUST NOT add its own user store, policy engine, SQL path, object-store client framework, scheduler or inference loop; it calls the shared services that own them.
- **Why:** Each parallel copy is a second place where identity, governance or durability can diverge.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** A task that explicitly replaces that architecture.

### BE-022 · The domain service owns the transaction and effect lifecycle

- **Level:** MUST
- **Scope:** `backend/app/modules/`
- **Rule:** The domain service MUST own the transaction and the lifecycle of external effects, keeping request validation, domain commands, persistence and external adapters as separate explicit steps.
- **Why:** Only the service can commit state, intent and audit together and decide recovery.
- **Check:** Review
- **Exceptions:** None.

### BE-023 · Routers and tools do not bypass the service

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** A router, agent tool or worker MUST NOT bypass the domain service's authorization or write the domain's tables directly.
- **Why:** A direct write skips authorization, revision checks and audit.
- **Check:** Review
- **Exceptions:** None.

### BE-024 · A shared abstraction needs a concrete shared responsibility

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** A new shared abstraction MUST NOT be introduced unless it serves a concrete responsibility that several owners already share, or an approved replacement.
- **Why:** Speculative frameworks add indirection without removing duplication.
- **Check:** Review
- **Exceptions:** None.

### BE-025 · Contracts are defined before consumers are wired

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** A new capability MUST define its actor and scope, object identity, compatibility, revision or idempotency, and error contracts before any consumer is wired to it.
- **Why:** Consumers built on an undefined contract encode guesses that are hard to change.
- **Check:** Review
- **Exceptions:** None.

### BE-026 · Durable commands define their transition and recovery

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** A durable command MUST define its state transition, job or definition, outbox, receipt and recovery rules, reusing the durable-job infrastructure in `backend/app/common/durable_jobs.py` and the domain owner.
- **Why:** An effect without a defined recovery is replayed or lost after a crash.
- **Check:** Review
- **Exceptions:** A command with no external effect needs only its state transition.

### BE-027 · Every entrypoint keeps the same identity and authorization

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** Every entrypoint that reaches a capability (UI and API, SQL and the proxy, notebooks, assistant tools, schedules, maintenance) MUST call the same service with the same identity and authorization, without duplicating its logic.
- **Why:** The least checked entrypoint becomes the way around governance.
- **Check:** Review
- **Exceptions:** None.

### BE-028 · Startup, routes, tool catalogs and docs register together

- **Level:** MUST
- **Scope:** `backend/app/`, `frontend/src/features/docs/`
- **Rule:** A new capability MUST register its normal startup, routes, agent tool catalog entries and `/docs` page in the same change.
- **Why:** A capability missing from one of them is unreachable or undocumented on that path.
- **Check:** Review
- **Exceptions:** A capability with no user-visible surface needs no `/docs` page.

## Process roles and workloads

### BE-029 · Long-running work runs in its owning runtime role

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** Long-running work MUST run in its owning worker or scheduler role, and an HTTP handler only persists the intent and exposes status, cancellation and recovery through the established contracts.
- **Why:** Keeping HTTP handling separate from long-running workload ownership keeps request latency bounded and makes work survive a web restart.
- **Check:** Test `backend/tests/unit/test_process_role.py`; Review
- **Exceptions:** None.

### BE-030 · No fire-and-forget tasks as durable jobs

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** Code MUST NOT use a fire-and-forget task (`asyncio.create_task` without an owner, a thread, `BackgroundTasks`) for work that must survive a restart; such work is a durable job.
- **Why:** An untracked task disappears with its process and leaves no record to recover.
- **Check:** Review
- **Exceptions:** Best-effort, process-local work whose loss is harmless, such as telemetry flushing (BE-036).

### BE-031 · No untrusted ML or Python inside the API

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** The web and query processes MUST NOT execute untrusted ML or user Python code.
- **Why:** User code in the API process can read its credentials and crash every request it serves.
- **Check:** Review
- **Exceptions:** None.

### BE-032 · Admission and dependency pools are bounded

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** Every workload and request path MUST configure bounded admission (concurrency, queue or backlog limit) and bounded dependency pools, with defined rejection or backpressure behavior.
- **Why:** Unbounded queues turn overload into memory exhaustion instead of a clear refusal.
- **Check:** Review
- **Exceptions:** None.

### BE-033 · Heavy workload loops stay out of HTTP processes

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** A heavy workload loop MUST NOT be recombined into an HTTP process.
- **Why:** The split between HTTP and worker roles is what lets each be sized, restarted and drained on its own.
- **Check:** Test `backend/tests/unit/test_process_role.py`; Review
- **Exceptions:** None.

### BE-034 · No new scheduler or consumer framework for a feature

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** A feature MUST NOT add its own scheduler, queue consumer or worker framework; it extends the existing roles in `backend/app/worker/` and `backend/app/scheduler/`.
- **Why:** Each framework needs its own claims, fencing, supervision and shutdown, which the existing roles already provide.
- **Check:** Review
- **Exceptions:** None.

### BE-035 · The maintenance role owns the background refresh loops

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** Catalog refresh, News refresh, operational health samples, Search polling and builds, Feature Store schedules, ML retention and Workspace object reconciliation MUST run in the maintenance role (`backend/app/worker/maintenance.py`), and HTTP requests only persist their intent.
- **Why:** These loops are long-running and must run once per deployment, not once per web process.
- **Check:** Test `backend/tests/unit/test_maintenance_worker.py`; Test `backend/tests/unit/test_process_role.py`
- **Exceptions:** None.

### BE-036 · Telemetry flushing stays in its originating process

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** Per-process telemetry flushing MUST stay in the process that produced the telemetry until an approved durable handoff for it is implemented.
- **Why:** Moving it without a durable handoff loses buffered telemetry when a process exits.
- **Check:** Review
- **Exceptions:** None.

### BE-037 · The outbox role publishes wakeups and never runs job effects

- **Level:** MUST NOT
- **Scope:** `backend/app/worker/`
- **Rule:** The outbox role (`backend/app/worker/outbox.py`) MUST NOT execute a job effect or open engine or session pools; it publishes committed job identifiers to the capped Redis wakeup stream with the outbox PG login.
- **Why:** The outbox has the narrowest login; giving it effects or engine access widens what a compromise reaches.
- **Check:** Test `backend/tests/unit/test_outbox_publisher.py`; Test `backend/tests/unit/test_worker_roles.py`
- **Exceptions:** Applying session role fences (BE-039), which touches only the session store.

### BE-038 · Wakeup consumers claim work in PostgreSQL

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** A consumer of the Redis wakeup stream MUST claim the job in PostgreSQL before running it, because an unknown publication acknowledgment may repeat a wakeup.
- **Why:** The wakeup is a hint; only the PG claim prevents two workers running one job.
- **Check:** Test `backend/tests/unit/test_task_orchestration_worker.py`; CI `metadata-pg`
- **Exceptions:** None.

### BE-039 · Session role fences are applied with a lease, idempotently, with a receipt

- **Level:** MUST
- **Scope:** `backend/app/worker/`, `backend/app/modules/auth/`
- **Rule:** The outbox role MUST apply committed SQL role revokes to open sessions by claiming `lakespace_session_role_fences` events with a lease and fencing token, setting the affected users' role epoch idempotently per event and recording a receipt (`backend/app/modules/auth/session_role_fences.py`).
- **Why:** A revoke that reaches open sessions twice or not at all leaves access that should be gone.
- **Check:** Test `backend/tests/unit/test_session_role_fences.py`; CI `metadata-pg`
- **Exceptions:** None.

### BE-040 · Interactive agent routes keep gateway affinity

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`, `backend/app/modules/assistant/`
- **Rule:** Interactive agent and assistant routes MUST use the web metadata login and keep the gateway session affinity until durable recovery and cross-replica ownership of consent and cancellation are tested.
- **Why:** Consent and cancel ownership is process-local today; routing a run to another replica loses them.
- **Check:** Review
- **Exceptions:** None.

### BE-041 · A worker role name is not a readiness claim

- **Level:** MUST NOT
- **Scope:** `backend/app/worker/`, `docs/`
- **Rule:** A report or document MUST NOT present a worker role's name as proof that interactive agent separation or full dependency readiness exists.
- **Why:** Both are target work; a role name describes wiring, not tested behavior.
- **Check:** Review
- **Exceptions:** None.

### BE-042 · Agent workload processes run the shared bounded engine

- **Level:** MUST NOT
- **Scope:** `backend/app/worker/`
- **Rule:** An agent workload process MUST NOT restore the historical Smart/Auto multi-agent product behavior; it runs the shared bounded assistant engine.
- **Why:** LakeStudio runs one selected agent; a worker role is not a reason to bring back delegation.
- **Check:** Review
- **Exceptions:** An explicit owner request to restore multi-agent behavior.

### BE-043 · A new or changed workload records its decisions first

- **Level:** MUST
- **Scope:** `backend/app/worker/`, `backend/app/scheduler/`, `docs/architecture/production-refactor/`
- **Rule:** Before a new or changed workload role is declared ready, each concern in the table below MUST be decided and recorded in `docs/architecture/production-refactor/ENTRYPOINTS.csv` or the owning architecture record, and the matching contracts implemented.
- **Why:** A role with an undecided claim, identity or shutdown contract fails in ways no test was written for.
- **Check:** Review
- **Exceptions:** None.

| Concern | Required decision and evidence |
| --- | --- |
| Ownership | One domain service and durable state owner; explicit producer and consumer paths |
| Identity | Caller or authorized service principal, active role, context version and workload-specific credentials |
| Admission | Bounded concurrency, queue/backlog limits, dependency pools and rejection/backpressure behavior |
| Claims | Durable claim, lease/fencing and cancellation ownership; duplicate submission and stale-worker refusal |
| Effects | Immutable definition/intent, receipts and verification of unknown outcomes |
| Resources | CPU, memory, PIDs, time/output limits and isolation of user code/model execution |
| Lifecycle | Initialization failure, task supervision, drain deadline and descendant cleanup |
| Health | Process liveness separately from dependency/schema/epoch/capacity readiness |
| Operations | Stable instance labels, metrics, redacted logs, alerts and recovery procedure |

### BE-044 · Registry, CLI validation, lazy initialization and supervision change together

- **Level:** MUST
- **Scope:** `backend/app/worker/`
- **Rule:** Adding or changing a role MUST update the role registry (`ROLES` in `backend/app/worker/supervisor.py`), the `--role` CLI validation and lazy initialization in `backend/app/worker/__main__.py`, and its supervision in the same change.
- **Why:** A role known to one of them and not the others starts without supervision or cannot be selected.
- **Check:** Test `backend/tests/unit/test_worker_roles.py`
- **Exceptions:** None.

### BE-045 · Required roles run through normal startup

- **Level:** MUST
- **Scope:** `backend/app/worker/`, `docker/`, `deploy/production/`
- **Rule:** A required role MUST start in normal development startup and in the production service wiring without an extra enable switch.
- **Why:** A role that needs a switch is off in the deployments that forget it, and features are active by default.
- **Check:** CI `production-compose`; Review
- **Exceptions:** None.

### BE-046 · A role initializes only its own dependencies

- **Level:** MUST
- **Scope:** `backend/app/worker/`, `backend/app/main.py`
- **Rule:** A process MUST initialize only the dependencies and credentials its selected role needs.
- **Why:** Every extra credential or pool is more a compromised role can reach and more that can fail its startup.
- **Check:** Test `backend/tests/unit/test_worker_roles.py`; Test `backend/tests/unit/test_process_role.py`
- **Exceptions:** None.

### BE-047 · Worker roles never hold the Docker socket

- **Level:** MUST NOT
- **Scope:** `backend/app/worker/`, `docker/`, `deploy/production/`
- **Rule:** An application or worker role MUST NOT receive the Docker socket; only the OpenSandbox controller holds Docker access.
- **Why:** The Docker socket is root on the host.
- **Check:** CI `production-compose`; Review
- **Exceptions:** None.

### BE-048 · Every long-lived task is supervised

- **Level:** MUST
- **Scope:** `backend/app/worker/`, `backend/app/scheduler/`, `backend/app/main.py`
- **Rule:** Every long-lived task MUST be supervised so that an unexpected return, a task failure or a broken heartbeat is observable and fails the owning process, never leaving a healthy parent around a dead worker.
- **Why:** A dead loop behind a healthy health check stops work silently.
- **Check:** Test `backend/tests/unit/test_worker_roles.py`; Test `backend/tests/unit/test_worker_loop_heartbeat.py`; Test `backend/tests/unit/test_maintenance_worker.py`
- **Exceptions:** None.

### BE-049 · Partial initialization is closed and children are reaped

- **Level:** MUST
- **Scope:** `backend/app/worker/`
- **Rule:** On initialization failure and on shutdown, a process MUST close every dependency it already opened and reap its child processes.
- **Why:** Leaked pools hold database connections, and orphaned children keep ports and locks.
- **Check:** Test `backend/tests/unit/test_worker_roles.py`
- **Exceptions:** None.

### BE-050 · Shutdown stops admission before draining

- **Level:** MUST
- **Scope:** `backend/app/worker/`, `backend/app/scheduler/`, `backend/app/main.py`
- **Rule:** Shutdown MUST stop admitting new work before draining, bound every wait, propagate cancellation and close pools in dependency order.
- **Why:** Admitting work during a drain means the drain never finishes, and unordered closes fail in-flight work.
- **Check:** Test `backend/tests/unit/test_worker_roles.py`
- **Exceptions:** None.

### BE-051 · Container grace outlasts the drain budget

- **Level:** MUST
- **Scope:** `backend/app/worker/`, `deploy/production/compose.yaml`, `docker/`
- **Rule:** A container's `stop_grace_period` MUST be longer than its process's drain and termination budgets (for example `SHUTDOWN_SECONDS` in `backend/app/worker/__main__.py`).
- **Why:** Otherwise the container is killed mid-drain and the controlled shutdown never completes.
- **Check:** Review
- **Exceptions:** None.

### BE-052 · Interrupted external effects keep recoverable state

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** An external effect interrupted by shutdown or cancellation MUST leave its persisted intent and state in a form that recovery can verify and resume.
- **Why:** A shutdown is routine; it must not create effects nobody can account for.
- **Check:** Review
- **Exceptions:** None.

### BE-053 · Redis is transport and cache, not a durable owner

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** New code MUST NOT make Redis the durable owner of jobs, claims or effects, and an existing Redis claim MUST NOT be cited as proof that durable ownership has migrated.
- **Why:** In the target design Redis is transport and cache; durable claims and receipts live in PostgreSQL.
- **Check:** Review
- **Exceptions:** None.

### BE-054 · A lost worker or wakeup neither loses work nor retries it blindly

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** A worker death or a lost wakeup MUST NOT erase committed work or cause an unverified retry of a mutation.
- **Why:** Committed work must finish exactly once; a blind retry repeats an external change.
- **Check:** Test `backend/tests/unit/test_task_reconciler.py`; Review
- **Exceptions:** None.

## Scaling and recovery proof

### BE-055 · Replicas wait for proven multi-owner safety

- **Level:** MUST NOT
- **Scope:** `backend/`, `deploy/production/`, `docker/`
- **Rule:** The replica count of a role MUST NOT be increased until its claims, fencing, actor and session isolation, resource admission and side-effect recovery are shown to support multiple owners.
- **Why:** A process split or larger resource limit alone does not make replicas safe.
- **Check:** Review
- **Exceptions:** None.

### BE-056 · Scale tests run concurrent instances on one durable queue

- **Level:** MUST
- **Scope:** `backend/tests/`
- **Rule:** A test that claims multi-instance safety MUST run concurrent instances and stale workers against the same durable queue, not only independent happy-path workers.
- **Why:** Duplicate claims and stale-worker writes only appear when instances compete.
- **Check:** Review
- **Exceptions:** None.

### BE-057 · A Compose configuration check is not scale evidence

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A passing Compose configuration check MUST NOT be reported as evidence of startup, safe replication or capacity.
- **Why:** It proves the file parses, nothing about how the processes behave.
- **Check:** Review
- **Exceptions:** None.

### BE-058 · Process-role changes verify the lifecycle cases

- **Level:** MUST
- **Scope:** `backend/app/worker/`, `backend/app/scheduler/`, `backend/app/main.py`
- **Rule:** A process-role change MUST test role selection and default startup, partial initialization cleanup, unexpected exit, cancellation, graceful and hard shutdown, registry identity, health failure, and that normal product submission reaches the owning process.
- **Why:** These are the paths where a role silently stops working or runs a hidden path.
- **Check:** Test `backend/tests/unit/test_worker_roles.py`; Test `backend/tests/unit/test_process_role.py`; Test `backend/tests/unit/test_worker_health_file.py`
- **Exceptions:** None.

### BE-059 · Capacity and HA claims come from measured runs

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A capacity or availability claim MUST NOT rest on the owner's release load waiver or on single-host tests; it cites a run with its device, limits, concurrency, duration, latency or backlog, and failures.
- **Why:** A waiver defers the test, and one host cannot show cross-host failover.
- **Check:** Review
- **Exceptions:** None.

## Backend validation gates

### BE-060 · Backend changes pass the unit and coverage run

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** A backend code change MUST pass `uv run pytest tests/unit --cov=app --cov-branch --cov-report=term-missing --cov-report=xml:coverage.xml`, run from `backend/` after the final edit.
- **Why:** The unit suite is the backend's broadest regression gate.
- **Check:** CI `backend-unit`
- **Exceptions:** Changes to instructions or engineering prose only.

### BE-061 · Backend changes pass the agent eval scorecard

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** A backend code change MUST pass `uv run python -m tests.eval.report`, run from `backend/` after the final edit.
- **Why:** The offline agent harness catches assistant behavior regressions the unit suite does not name.
- **Check:** CI `backend-unit`
- **Exceptions:** Changes to instructions or engineering prose only.

### BE-062 · Changed Python files pass Ruff

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** Every changed Python file MUST pass `uv run ruff check --force-exclude <changed paths relative to backend/>`.
- **Why:** The diff-scoped Ruff run is blocking while the full-tree baseline is burned down.
- **Check:** CI `backend-static`
- **Exceptions:** None. Full-tree `uv run ruff check .` is report-only.

### BE-063 · Full-application mypy passes

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** A backend code change MUST pass `uv run mypy app --no-error-summary` without new ignores that hide failures.
- **Why:** Typed interfaces are only a contract if the checker runs on the whole app.
- **Check:** CI `backend-static`
- **Exceptions:** None.

### BE-064 · Data-path changes run the real-engine integration suites

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** A change to database access, SQL execution, auth, storage or the proxy MUST run the integration suites CI runs for that area: the `gateway` suites against the `lakespace-gateway` binary on loopback and the `metadata_pg` suites against a disposable TLS PostgreSQL 18.
- **Why:** Mocks do not show how the gateway, the user store and the proxy behave together.
- **Check:** CI `gateway-e2e`; CI `metadata-pg`
- **Exceptions:** None.

### BE-065 · Integration suites use throwaway keys and CI's fixtures

- **Level:** MUST
- **Scope:** `backend/tests/integration/`
- **Rule:** A backend integration suite MUST run with CI's commands, fixtures and environment and with freshly generated throwaway signing and encryption keys, never real deployment keys.
- **Why:** A test that uses real keys can leak or corrupt real secrets.
- **Check:** CI `gateway-e2e`; CI `metadata-pg`; Review
- **Exceptions:** None.

### BE-066 · User-data adapter changes run the system-access check

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/tools/`, `backend/app/modules/agents/tools/`, `backend/app/modules/agents/semantic/`, `backend/app/modules/ml_engine/data/`
- **Rule:** A change to a user-data adapter MUST pass `uv run python scripts/check_user_data_system_access.py`, run from `backend/`.
- **Why:** The script is the repository boundary check for system shortcuts in user-data code; CI runs it in `backend-static`.
- **Check:** CI `backend-static`; Script `backend/scripts/check_user_data_system_access.py`
- **Exceptions:** None.
