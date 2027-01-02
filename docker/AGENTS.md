# Docker guide

Scope: `docker/`, `deploy/production/`, `dev.sh`. The [rulebook](../docs/rules/README.md) is binding here: read it and the rules listed below before you change this code.

## What lives here

Paths are repository-relative; commands run from the repository root unless
stated otherwise. [HOW_TO_RUN.md](../HOW_TO_RUN.md) covers local setup and
operational prerequisites.

### Development topology

`docker/docker-compose-engine.yml` is the local stack. Its default services
are Redis, one object store (`lakespace-lake`, for the app's buckets and the
engine's lake) and the OpenSandbox server. Its `lakespace-engine` profile adds
the LakeSpace engine: the Rust gateway, Polaris, the engine database and their
bootstraps ([docker/lakespace-engine/README.md](lakespace-engine/README.md)).
The `lakespace-cluster` profile adds the distributed worker roles
(`lakespace-worker-scheduler`, `lakespace-executor`) and the `catalog-test`
profile a PostgreSQL for catalog tests. The gateway
governs every query from the LakeSpace policy store and publishes no host
port; host processes reach it as that README describes.

The backend and its workloads run on the host through `dev.sh`; as
containers they run only in the production template. Host-process ownership is
in `dev.sh`, the worker role registry and the
[runtime guide](../backend/app/worker/AGENTS.md), not in Compose profile names.

| Process (host, `dev.sh`) | Port |
| --- | --- |
| web | 8000 |
| query | 8001 |
| MySQL proxy | 4406 |
| Vite frontend | 5173 |
| scheduler and supervised workload processes | none |

`dev.sh` checks workload configuration before startup, then waits for role
readiness and worker heartbeats. Compose and environment files own deployment
port bindings.

### Process startup

- `LAKESPACE_PROCESS_ROLE` (`all`, `web` or `query`, in
  `backend/app/core/config.py`) decides which startup duties a web or query
  process runs.
- Each workload needs a published PostgreSQL schema and epoch. PG provisioning
  and installation belong to the restricted bootstrap and the one-shot
  migrator in the [metadata guide](../backend/metadata_migrations/AGENTS.md).
- Assistant and agent routes use the web metadata owner. Their consent and
  cancel state is process-local, and the front door
  (`engine/crates/lakespace-server/src/upstream.rs`) keeps one session on one
  web replica by an affinity key.

### Images

| Image | Built from |
| --- | --- |
| Gateway | `docker/lakespace-gateway.Dockerfile`, at the delivered engine source |
| Backend | `docker/backend.Dockerfile` |
| Frontend | `docker/frontend.Dockerfile` |
| Notebook runtime | `docker/notebook-runtime/` |
| Metadata test runtime (CI) | `docker/metadata-test.Dockerfile` |

### Production template

The production template is `deploy/production/compose.yaml`
([README](../deploy/production/README.md)): one file with inline environment
and YAML anchors (`x-app`, `x-worker`, `x-app-secrets`, `x-unprivileged`, …).
Secrets come from Compose secret files created by `init-secrets.sh`;
`__REQUIRED__` values stop startup. Only `lakespace-edge` publishes ports (443
and 4406), and it answers `/api/v1/internal/` with 404.
`compose.multi-node.yaml` is generated from it by `multi-node.py` and adds the
distributed engine workers on the same host. `check-compose.py` holds the static
rules CI applies to both files. The accepted scope and migration state are in
the [acceptance contract](../docs/architecture/production-refactor/ACCEPTANCE.md)
and [traceability](../docs/architecture/production-refactor/TRACEABILITY.md).

The template runs two Redis services (`INF-019`): `lakespace-redis` for
critical state and cache epochs (`noeviction`, append-only file in
`redis_data`) and `lakespace-redis-cache` for cached answers (`allkeys-lru`,
nothing on disk). The app reads them as `REDIS_URL` and `REDIS_CACHE_URL`;
the development stack uses databases 0 and 1 of its one Redis.

## Rules for this scope

From [infrastructure.md](../docs/rules/infrastructure.md):
- `INF-001` Application processes never migrate metadata at startup
- `INF-002` Runtime initialization only probes the installed PG authority
- `INF-003` Engine role guards, authentication defaults and Stream journals are preserved
- `INF-004` Assistant and agent routes stay on one web replica per session
- `INF-005` Internal API routes are never public
- `INF-006` No administrative engine access through public paths
- `INF-007` Health and readiness checks are preserved
- `INF-008` Images are pinned
- `INF-009` Production is one Compose file with inline environment
- `INF-010` No `.env`, override chain or opt-in profiles for required production roles
- `INF-011` Production secrets come from secret files and `__REQUIRED__` stops startup
- `INF-012` The template, `init-secrets.sh` and their checks change together
- `INF-013` Git holds only credential-free templates
- `INF-014` The real deployment file stays outside Git with restricted permissions
- `INF-015` Stable encryption and signing values stay stable and scoped
- `INF-016` Expanded Compose configuration is never printed
- `INF-017` Production services are bounded and privately bound
- `INF-018` Production capacity stays adjustable and local capacity is reported separately
- `INF-019` State owners run as separate services
- `INF-020` Metadata PostgreSQL is not a user connection
- `INF-021` Dependencies and credentials are assigned per role
- `INF-022` Only the OpenSandbox controller gets the Docker socket
- `INF-023` Initialization, migration and readiness are wired explicitly
- `INF-024` Shutdown grace matches drain budgets and partial startup is tested
- `INF-025` Replicas are not added on spare CPU or memory alone
- `INF-026` Single-host Compose is not claimed as high availability
- `INF-027` No KVM, Kata, Kubernetes or separate hosts without an approved scope change
- `INF-028` Recovery needs off-host backups and a tested restore
- `INF-029` Development checks are not production acceptance
- `INF-030` A new or replaced service updates all its wiring together
- `INF-031` Service changes prove fresh and existing-state startup on disposable infrastructure
- `INF-032` Image and patch changes need patch verification and governed acceptance
- `INF-033` Governed behavior is proven on the gateway
- `INF-034` Compose changes are validated without printing secrets
- `INF-035` Inspect running stacks before any container-dependent command
- `INF-036` Test fixtures are inspected so they reuse running services
- `INF-037` Compose commands name the project and its files
- `INF-038` No duplicate stack because a port is busy
- `INF-039` The governed development stack is not used for destructive suites
- `INF-040` Ask before a separate stack, fresh initialization or a shared reset
- `INF-041` Start a stack automatically only when none runs
- `INF-042` Rebuild only the changed service inside its project
- `INF-043` Ask before recreating a service whose compose file is gone
- `INF-044` Host processes restart only after the schema and epoch are published
- `INF-045` Helper containers are removed after the check
- `INF-046` Shared data and other checkouts' volumes are never removed to pass tests

From [rust-engine.md](../docs/rules/rust-engine.md):
- `RST-005` A new engine migration takes the next number
- `RST-024` Scan and write changes rerun the Iceberg Java oracle and stack gates

From other areas that apply here:

[data-safety.md](../docs/rules/data-safety.md):
- `DAT-001` Destructive operations need the owner's explicit yes
- `DAT-002` Shared data is never reset to make a test pass
- `DAT-005` Old data volumes are kept until the owner releases them

[security.md](../docs/rules/security.md):
- `SEC-044` Volumes LakeSpace does not encrypt sit on encrypted storage
- `SEC-045` Archives that scripts write are encrypted
- `SEC-048` Only the OpenSandbox controller holds Docker access

## Commands

Find the running stacks first, then act on the project that runs the file you
need, whatever its name:

```bash
docker compose ls          # each project and its compose files
docker ps                  # containers and host ports
```

Apply a changed image, Dockerfile, patch or service configuration to that
project, one service at a time:

```bash
docker compose -p <project> -f <files> up -d --build --no-deps <service>
# a profile service the project lacks, in the same project
docker compose -p <project> -f <files> --profile lakespace-engine up -d --build --no-deps <service>
```

Validate a development Compose change without printing secret-bearing
configuration (with the required local environment), then run the affected
startup, readiness and integration checks:

```bash
docker compose -f docker/docker-compose-engine.yml config --quiet
```

Production template checks (CI job `production-compose`):

```bash
cd deploy/production
docker compose -f compose.yaml config --format json | python3 check-compose.py
python3 multi-node.py --check
cd ../..
bash deploy/production/check-startup.sh
```

CI jobs for this scope: `lakespace-engine-compose` (the `lakespace-engine`
profile from a fresh volume and an in-place upgrade), `production-compose`,
`production-full-stack`, and the gateway stack gates `engine-stack` and
`engine-policy-store` for governed behavior. CI startup and teardown apply to
its ephemeral runners, not to a developer's running stack.

## Related guides

- [Runtime guide](../backend/app/worker/AGENTS.md): process roles, admission, readiness and adding roles.
- [Metadata guide](../backend/metadata_migrations/AGENTS.md): PG bootstrap, the one-shot migrator and epochs.
- [Access control guide](../backend/app/modules/access_control/AGENTS.md): governed behavior checks.
- [Backend guide](../backend/AGENTS.md): test infrastructure and backend gates.
- [Engine guide](../engine/AGENTS.md): the gateway the `lakespace-engine` profile runs.
- [Governed Studio operations](../docs/governed-studio-operations.md): starting a stack when none runs.
