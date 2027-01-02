# Runtime and scaling guide

Scope: `backend/app/worker/`, and also `backend/app/main.py`,
`backend/app/scheduler/`, proxy startup, background controllers and any
process-role change elsewhere. The [rulebook](../../../docs/rules/README.md) is binding here: read it and the rules listed below before you change this code.

## What lives here

| File | Role |
| --- | --- |
| `__main__.py` | Selected-role wiring: `python -m app.worker --role <role>`, lazy initialization, `SHUTDOWN_SECONDS` drain budget |
| `supervisor.py` | Development launcher: with no argument it supervises one OS child process per role; `ROLES` is the role registry |
| `health.py`, `health.sh` | Process liveness file and container health check; heartbeats in `backend/app/modules/task_orchestration/process_health.py` |
| `maintenance.py` | Maintenance role: catalog, News, operational health, Search, Feature Store schedules, ML retention, Workspace object reconciliation |
| `outbox.py` | Outbox role: publishes committed job IDs to the capped Redis wakeup stream and applies session role fences |

Worker roles (`ROLES`): `task`, `ml`, `notebook`, `automation`, `autopilot`,
`maintenance`, `outbox`. A deployment container selects one role; the
no-argument launcher is for development. HTTP roles are chosen in
`backend/app/main.py` with `LAKESPACE_PROCESS_ROLE` (`all`, `web`, `query`).

The outbox role uses the outbox PG login. Publication acknowledgments can be
unknown, so a wakeup may repeat; consumers still claim work in PostgreSQL
(`backend/app/common/job_wakeups.py`). The same role claims
`lakespace_session_role_fences` events with a lease and fencing token, sets
the affected users' role epoch in the session store and records a receipt
(`backend/app/modules/auth/session_role_fences.py`).

Current limits: consent and cancel ownership for agent runs is process-local,
interactive agent and assistant routes use the web metadata login, and
interactive agent separation and full dependency readiness are target work.

Ownership records:
[entrypoints](../../../docs/architecture/production-refactor/ENTRYPOINTS.csv)
and [dependencies](../../../docs/architecture/production-refactor/DEPENDENCIES.md);
verify both against source before changing them. Deployment wiring is in the
[Docker guide](../../../docker/AGENTS.md).

## Rules for this scope

From [backend.md](../../../docs/rules/backend.md):
- `BE-029` Long-running work runs in its owning runtime role
- `BE-030` No fire-and-forget tasks as durable jobs
- `BE-031` No untrusted ML or Python inside the API
- `BE-032` Admission and dependency pools are bounded
- `BE-033` Heavy workload loops stay out of HTTP processes
- `BE-034` No new scheduler or consumer framework for a feature
- `BE-035` The maintenance role owns the background refresh loops
- `BE-036` Telemetry flushing stays in its originating process
- `BE-037` The outbox role publishes wakeups and never runs job effects
- `BE-038` Wakeup consumers claim work in PostgreSQL
- `BE-039` Session role fences are applied with a lease, idempotently, with a receipt
- `BE-040` Interactive agent routes keep gateway affinity
- `BE-041` A worker role name is not a readiness claim
- `BE-042` Agent workload processes run the shared bounded engine
- `BE-043` A new or changed workload records its decisions first
- `BE-044` Registry, CLI validation, lazy initialization and supervision change together
- `BE-045` Required roles run through normal startup
- `BE-046` A role initializes only its own dependencies
- `BE-047` Worker roles never hold the Docker socket
- `BE-048` Every long-lived task is supervised
- `BE-049` Partial initialization is closed and children are reaped
- `BE-050` Shutdown stops admission before draining
- `BE-051` Container grace outlasts the drain budget
- `BE-052` Interrupted external effects keep recoverable state
- `BE-053` Redis is transport and cache, not a durable owner
- `BE-054` A lost worker or wakeup neither loses work nor retries it blindly
- `BE-055` Replicas wait for proven multi-owner safety
- `BE-056` Scale tests run concurrent instances on one durable queue
- `BE-057` A Compose configuration check is not scale evidence
- `BE-058` Process-role changes verify the lifecycle cases
- `BE-059` Capacity and HA claims come from measured runs

From [data-safety.md](../../../docs/rules/data-safety.md):
- `DAT-003` Reseed and fault tests run only on disposable resources
- `DAT-018` Scheduled work keeps its service-principal context
- `DAT-030` Intent is persisted before an external effect
- `DAT-031` Unknown outcomes are verified, not replayed
- `DAT-040` Application processes never migrate or use the owner login

The backend validation gates (`BE-060` to `BE-066`) apply too; see the
[backend guide](../../AGENTS.md).

From other areas that apply here:

[architecture.md](../../../docs/rules/architecture.md):
- `ARC-009` New capabilities extend the existing owner

[infrastructure.md](../../../docs/rules/infrastructure.md):
- `INF-004` Assistant and agent routes stay on one web replica per session
- `INF-024` Shutdown grace matches drain budgets and partial startup is tested
- `INF-025` Replicas are not added on spare CPU or memory alone

[security.md](../../../docs/rules/security.md):
- `SEC-047` Sandboxes get no host mounts or Docker socket

## Commands

Run from `backend/`, after the backend gates:

```bash
uv run python -m app.worker --role maintenance     # one role
uv run python -m app.worker                        # development launcher, every role
uv run pytest tests/unit/test_worker_roles.py tests/unit/test_process_role.py \
  tests/unit/test_worker_health_file.py tests/unit/test_worker_loop_heartbeat.py \
  tests/unit/test_maintenance_worker.py tests/unit/test_outbox_publisher.py \
  tests/unit/test_session_role_fences.py
```

Role admission against a real PG18 epoch: `tests/integration/test_metadata_process.py`
in CI job `metadata-pg`. Compose wiring: CI job `production-compose`.

## Related guides

- [Backend](../../AGENTS.md): backend code and validation gates
- [Metadata](../../metadata_migrations/AGENTS.md): workload logins, migrator, epochs
- [Docker](../../../docker/AGENTS.md): Compose services, stack reuse, disposable fault infrastructure
- [Assistant](../modules/assistant/AGENTS.md) and [Agents](../modules/agents/AGENTS.md): agent workloads
