# Infrastructure rules

These rules govern how LakeSpace is wired and run: the development Compose
stack in `docker/`, the production template in `deploy/production/`, process
startup duties, and how contributors reuse the stacks already running on a
machine. The [Docker guide](../../docker/AGENTS.md) describes the current
topology and commands, and the [production README](../../deploy/production/README.md)
describes the template. Sandbox isolation and secret handling are in
[security.md](security.md); destructive operations and recovery semantics are
in [data-safety.md](data-safety.md).

## Process startup

### INF-001 · Application processes never migrate metadata at startup

- **Level:** MUST NOT
- **Scope:** `backend/app/`, `dev.sh`, `deploy/production/compose.yaml`
- **Rule:** A web, query, proxy, scheduler or worker process, and `dev.sh`, MUST NOT migrate PostgreSQL metadata or publish a metadata epoch at startup; they require an already published schema and epoch for their workload and refuse to start without it.
- **Why:** Migration belongs to the restricted bootstrap and the one-shot migrator; an app that migrates holds owner rights it must not have and races its replicas.
- **Check:** CI `production-compose`; CI `metadata-pg`; Review
- **Exceptions:** None.

### INF-002 · Runtime initialization only probes the installed PG authority

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** Runtime metadata and task initialization MUST NOT create metadata tables; they only probe the installed PostgreSQL authority.
- **Why:** PG provisioning and installation belong to the separate bootstrap and migrator in the [metadata guide](../../backend/metadata_migrations/AGENTS.md).
- **Check:** CI `metadata-pg`; Review
- **Exceptions:** None.

### INF-003 · Engine role guards, authentication defaults and Stream journals are preserved

- **Level:** MUST
- **Scope:** `docker/`, `deploy/production/`, `engine/crates/lakespace-gateway/`
- **Rule:** Deployment and initialization changes MUST preserve the engine's role guards, its authentication defaults and the Stream journals that commit together with analytical data.
- **Why:** These guards are what keep a fresh or upgraded stack governed; dropping one in wiring opens the engine without any code change.
- **Check:** CI `lakespace-engine-compose`; CI `engine-policy-store`; Review
- **Exceptions:** None.

### INF-004 · Assistant and agent routes stay on one web replica per session

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-server/`, `deploy/production/`
- **Rule:** Assistant and agent routes MUST be pinned to one web replica per session and MUST NOT be balanced round robin.
- **Why:** Their consent and cancel state is process-local; a request on another replica cannot see the pending consent or stop the running turn.
- **Check:** Test `engine/crates/lakespace-server/src/upstream.rs`; Review
- **Exceptions:** None.

### INF-005 · Internal API routes are never public

- **Level:** MUST NOT
- **Scope:** `engine/crates/lakespace-server/`, `deploy/production/`, `docker/`
- **Rule:** Routes under `/api/v1/internal/` MUST NOT be reachable through the public front door or the edge.
- **Why:** Internal routes trust their callers as LakeSpace processes and do no user authentication.
- **Check:** Test `engine/crates/lakespace-server/src/routes.rs`; Script `deploy/production/check-compose.py`; CI `production-compose`
- **Exceptions:** None.

### INF-006 · No administrative engine access through public paths

- **Level:** MUST NOT
- **Scope:** `docker/`, `deploy/production/`, `engine/crates/lakespace-server/`, `backend/app/`
- **Rule:** Administrative engine access and operator credentials MUST NOT be exposed through any public LakeSpace path.
- **Why:** A public path to engine administration is a governance bypass for anyone who reaches the front door.
- **Check:** Script `deploy/production/check-compose.py`; Test `backend/tests/unit/test_no_starrocks_access.py`; Review
- **Exceptions:** None.

### INF-007 · Health and readiness checks are preserved

- **Level:** MUST
- **Scope:** `docker/`, `deploy/production/`, `dev.sh`
- **Rule:** A change MUST keep every existing health and readiness check and every existing safe development override, or replace it with an equivalent one in the same change.
- **Why:** Startup ordering, restarts and `dev.sh`'s role readiness wait depend on these checks.
- **Check:** Script `deploy/production/check-compose.py`; CI `production-compose`; Review
- **Exceptions:** None.

## Images

### INF-008 · Images are pinned

- **Level:** MUST
- **Scope:** `docker/`, `deploy/production/`
- **Rule:** Every image MUST be pinned: third-party images by digest, this repository's production images by their release tag, and the gateway image built from `docker/lakespace-gateway.Dockerfile` at the delivered engine source.
- **Why:** A floating tag changes what runs without a change in Git, so a deployment cannot be reproduced or rolled back.
- **Check:** Script `deploy/production/check-compose.py`; CI `production-compose`; Review
- **Exceptions:** None.
- **Good:** `image: redis:8.12.2-alpine@sha256:7c001f90...`.
- **Bad:** `image: redis:8-alpine`.

## Production template

### INF-009 · Production is one Compose file with inline environment

- **Level:** MUST
- **Scope:** `deploy/production/`
- **Rule:** Production MUST be delivered as one Compose entrypoint, `deploy/production/compose.yaml`, with inline environment and reusable YAML anchors separated by privilege.
- **Why:** One file is what the owner accepted: an operator can read and adjust the whole deployment in one place.
- **Check:** CI `production-compose`; Review
- **Exceptions:** `deploy/production/compose.multi-node.yaml`, the same deployment plus distributed engine workers on the same host, is generated from `compose.yaml` by `multi-node.py` and checked by the same rules.
- **Good:** Workers share `<<: *worker`; app secrets come from `*app-secrets`.

### INF-010 · No `.env`, override chain or opt-in profiles for required production roles

- **Level:** MUST NOT
- **Scope:** `deploy/production/`
- **Rule:** Starting the required production roles MUST NOT require a `.env` file, a Compose override chain or an opt-in profile; all required services start on a plain `docker compose up`.
- **Why:** Hidden inputs make the running configuration differ from the file an operator reads.
- **Check:** CI `production-compose`
- **Exceptions:** Existing development overrides in `docker/` remain development tooling.

### INF-011 · Production secrets come from secret files and `__REQUIRED__` stops startup

- **Level:** MUST
- **Scope:** `deploy/production/`
- **Rule:** The production template MUST take secrets from Compose secret files, and every value an operator must supply MUST be `__REQUIRED__` so that startup stops until it is set.
- **Why:** A placeholder that starts quietly runs production with a default or empty credential.
- **Check:** CI `production-compose`; Script `deploy/production/check-startup.sh`; Script `deploy/production/check-compose.py`
- **Exceptions:** None.

### INF-012 · The template, `init-secrets.sh` and their checks change together

- **Level:** MUST
- **Scope:** `deploy/production/`, `.github/workflows/ci.yml`
- **Rule:** A change to `deploy/production/compose.yaml` MUST update `deploy/production/init-secrets.sh` and the production CI checks in the same change when it adds, renames or removes a secret, service or checked property.
- **Why:** A template whose secrets script or checks lag behind fails at first deployment rather than in CI.
- **Check:** CI `production-compose`; CI `production-full-stack`
- **Exceptions:** None.

### INF-013 · Git holds only credential-free templates

- **Level:** MUST
- **Scope:** all
- **Rule:** Deployment files tracked in Git MUST be credential-free templates.
- **Why:** Anything committed is copied to every clone, fork and CI log for good.
- **Check:** Script `deploy/production/check-compose.py`; Review
- **Exceptions:** None.

### INF-014 · The real deployment file stays outside Git with restricted permissions

- **Level:** MUST
- **Scope:** `deploy/production/`
- **Rule:** The actual deployment file, its secret values and its TLS material MUST stay outside Git, with file permissions that restrict them to the operator.
- **Why:** The deployment file holds stable secrets and adjustable resources for a real installation.
- **Check:** Review
- **Exceptions:** None.

### INF-015 · Stable encryption and signing values stay stable and scoped

- **Level:** MUST
- **Scope:** `deploy/production/`, `docker/`
- **Rule:** Stable encryption and signing values MUST be mounted only into the services that need them and MUST NOT be rotated on restart.
- **Why:** A rotated key makes existing encrypted data and signed sessions unreadable; a key mounted everywhere widens who can forge or decrypt.
- **Check:** Script `deploy/production/check-compose.py`; Script `deploy/production/check-backup-secrets.sh`; Review
- **Exceptions:** None.

### INF-016 · Expanded Compose configuration is never printed

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** Expanded Compose configuration with interpolated values MUST NOT be printed to logs, CI output or artifacts; validation uses `docker compose config --quiet` or pipes the output straight into a checker.
- **Why:** Expanded configuration contains every interpolated secret.
- **Check:** Review
- **Exceptions:** None.
- **Good:** `docker compose -f compose.yaml config --format json | python3 check-compose.py`.
- **Bad:** `docker compose config` in a CI step.

### INF-017 · Production services are bounded and privately bound

- **Level:** MUST
- **Scope:** `deploy/production/`
- **Rule:** Every production service MUST define private management bindings, TLS where it serves traffic, CPU, memory, PID and output limits, rotated logs, quotas and restart and shutdown behavior.
- **Why:** An unbounded or publicly bound service lets one fault or one port scan take the host.
- **Check:** Script `deploy/production/check-compose.py`; CI `production-compose`
- **Exceptions:** None.

### INF-018 · Production capacity stays adjustable and local capacity is reported separately

- **Level:** MUST
- **Scope:** `deploy/production/`
- **Rule:** Production capacity MUST stay adjustable in the single production file, and capacity measured on a local or CI machine MUST be reported separately from production capacity.
- **Why:** A laptop or runner measurement says nothing about the operator's host.
- **Check:** Review
- **Exceptions:** None.

### INF-019 · State owners run as separate services

- **Level:** MUST
- **Scope:** `deploy/production/`
- **Rule:** PostgreSQL 18 for `lakespace_control.lakespace_meta`, critical Redis, cache Redis and each owning workload MUST run as separate services, with analytical data in the engine and payloads with their storage owner.
- **Why:** A shared service couples failure, eviction and credentials of workloads that must fail and recover independently.
- **Check:** CI `production-compose`; Script `deploy/production/check-startup.sh`; Review
- **Exceptions:** None.

### INF-020 · Metadata PostgreSQL is not a user connection

- **Level:** MUST NOT
- **Scope:** `deploy/production/`, `docker/`, `backend/app/`
- **Rule:** The metadata PostgreSQL MUST NOT be reachable through user connection settings.
- **Why:** User connections are governed by the engine; the metadata database holds identities, roles and policies.
- **Check:** Review
- **Exceptions:** None.

### INF-021 · Dependencies and credentials are assigned per role

- **Level:** MUST
- **Scope:** `deploy/production/`, `docker/`
- **Rule:** Each process role MUST receive only the dependencies, networks and credentials that role uses.
- **Why:** A credential a role does not need is one more path to data when that role is compromised.
- **Check:** Script `deploy/production/check-compose.py`; Review
- **Exceptions:** None.

### INF-022 · Only the OpenSandbox controller gets the Docker socket

- **Level:** MUST
- **Scope:** `deploy/production/`, `docker/`
- **Rule:** The Docker socket MUST be mounted only into the OpenSandbox controller service (`lakespace-opensandbox` in production), and application workers and user-code runtimes MUST NOT inherit the socket, host mounts or infrastructure credentials.
- **Why:** The Docker socket is root on the host.
- **Check:** Script `deploy/production/check-compose.py`; CI `production-compose`
- **Exceptions:** None.

### INF-023 · Initialization, migration and readiness are wired explicitly

- **Level:** MUST
- **Scope:** `deploy/production/`, `docker/`
- **Rule:** Initialization, the one-shot migration and application readiness MUST be explicit Compose dependencies, and readiness MUST prove the schema epoch, dependency access and available capacity rather than rest on a process heartbeat.
- **Why:** A healthy heartbeat does not prove the schema epoch, dependency access or available capacity.
- **Check:** CI `production-compose`; CI `production-full-stack`
- **Exceptions:** None.

### INF-024 · Shutdown grace matches drain budgets and partial startup is tested

- **Level:** MUST
- **Scope:** `deploy/production/`
- **Rule:** Each service's shutdown grace MUST match its drain and termination budget, and startup tests MUST cover failure after partial startup as well as clean startup.
- **Why:** A short grace kills work mid-commit; a stack only tested from clean never proves it recovers from a half-started state.
- **Check:** Script `deploy/production/check-startup.sh`; CI `production-compose`
- **Exceptions:** None.

### INF-025 · Replicas are not added on spare CPU or memory alone

- **Level:** MUST NOT
- **Scope:** `deploy/production/`, `docker/`
- **Rule:** A replica count MUST NOT be raised because CPU or memory is available or a service is labeled scalable; the runtime's claim and fencing, session and consent, and duplicate-effect checks come first.
- **Why:** A second replica of a role without fencing runs the same job twice or loses session state.
- **Check:** Review
- **Exceptions:** None.

### INF-026 · Single-host Compose is not claimed as high availability

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A report, document or pull request MUST NOT describe single-host Compose, replicas on one host, or single-host Docker OpenSandbox as host high availability or enterprise isolation.
- **Why:** Every replica on one host fails with that host.
- **Check:** Review
- **Exceptions:** None.

### INF-027 · No KVM, Kata, Kubernetes or separate hosts without an approved scope change

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** Changes MUST NOT add KVM, Kata, Kubernetes or separate hosts to the delivery without an approved scope change from the owner; this delivery accepts single-host Docker OpenSandbox.
- **Why:** The accepted production target is one Compose file on one host; another topology is a different product to operate.
- **Check:** Review
- **Exceptions:** None.

### INF-028 · Recovery needs off-host backups and a tested restore

- **Level:** MUST
- **Scope:** `deploy/production/`, `engine/crates/lakespace-dr/`
- **Rule:** A recovery claim MUST rest on a PostgreSQL base backup with WAL and a manifest for the engine catalog and object storage, copied off the host, with a tested restore and point-in-time recovery.
- **Why:** A backup directory on the same host is lost with the host.
- **Check:** CI `engine-stack`; Script `deploy/production/check-backup-secrets.sh`; Review
- **Exceptions:** None.

### INF-029 · Development checks are not production acceptance

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A passing development Compose stack or a successful `docker compose config` MUST NOT be reported as production deployment acceptance; acceptance follows the [acceptance contract](../architecture/production-refactor/ACCEPTANCE.md).
- **Why:** The development stack runs a different topology with development credentials.
- **Check:** Review
- **Exceptions:** None.

### INF-030 · A new or replaced service updates all its wiring together

- **Level:** MUST
- **Scope:** `deploy/production/`, `docker/`, `dev.sh`
- **Rule:** Adding or replacing a service MUST update, in the same change, its normal launchers, dependency order, network and credential scope, limits, health checks, metrics and alerts, and the runbook.
- **Why:** A service that is wired in one place and not another starts in CI and fails in the first real deployment.
- **Check:** CI `production-compose`; CI `production-full-stack`; Review
- **Exceptions:** None.

### INF-031 · Service changes prove fresh and existing-state startup on disposable infrastructure

- **Level:** MUST
- **Scope:** `deploy/production/`, `docker/`
- **Rule:** A service, schema or seed change MUST be validated for fresh initialization and for compatibility with existing state, on disposable infrastructure, without silently restarting or reseeding shared dependencies.
- **Why:** Deployments upgrade in place; a change that only works on an empty volume breaks every existing installation.
- **Check:** CI `lakespace-engine-compose`; CI `production-compose`
- **Exceptions:** None.

### INF-032 · Image and patch changes need patch verification and governed acceptance

- **Level:** MUST
- **Scope:** `docker/`, `deploy/production/`
- **Rule:** A change to an image, Dockerfile or applied patch MUST run its patch verification and the governed acceptance checks before merge.
- **Why:** An image change can drop a patch or a guard without any code diff showing it.
- **Check:** CI `lakespace-engine-compose`; CI `production-full-stack`; CI `engine-policy-store`
- **Exceptions:** None.

### INF-033 · Governed behavior is proven on the gateway

- **Level:** MUST
- **Scope:** `docker/`, `deploy/production/`
- **Rule:** A claim that governance works in a stack MUST rest on enforcement observed through the gateway stack tests, not on a successful policy write.
- **Why:** A policy row that was written but not enforced looks identical to a working policy until someone reads data they should not.
- **Check:** CI `engine-policy-store`; CI `engine-stack`
- **Exceptions:** None.

### INF-034 · Compose changes are validated without printing secrets

- **Level:** MUST
- **Scope:** `docker/`, `deploy/production/`
- **Rule:** A Compose change MUST pass `docker compose -f docker/docker-compose-engine.yml config --quiet` (or the production checks for `deploy/production/`) and then the affected container startup, readiness and integration checks.
- **Why:** Interpolation errors and missing variables surface only when the file is resolved.
- **Check:** CI `lakespace-engine-compose`; CI `production-compose`
- **Exceptions:** None.

## Running stacks

### INF-035 · Inspect running stacks before any container-dependent command

- **Level:** MUST
- **Scope:** all
- **Rule:** Before a container-dependent command, test or fixture, the contributor MUST run `docker compose ls` and `docker ps` and identify the existing projects, their compose files and host ports.
- **Why:** The machine often already runs a LakeSpace stack with development data; a blind command acts on the wrong one or starts a duplicate.
- **Check:** Review
- **Exceptions:** CI runners, which start from an empty machine.

### INF-036 · Test fixtures are inspected so they reuse running services

- **Level:** MUST
- **Scope:** `backend/tests/`, `engine/`, `frontend/`
- **Rule:** Before running a test fixture or script that can provision containers (Compose or Testcontainers), the contributor MUST inspect it and point its endpoints at compatible running services so it reuses them without teardown.
- **Why:** Automatic provisioning also creates a stack, and teardown can remove volumes another task depends on.
- **Check:** Review
- **Exceptions:** None.
- **Bad:** Concluding no stack runs because the default port does not answer.

### INF-037 · Compose commands name the project and its files

- **Level:** MUST
- **Scope:** all
- **Rule:** Every `docker compose` command against a running stack MUST pass that project's `-p <project>` and the same `-f` files that `docker compose ls` lists for it.
- **Why:** Without them Compose acts on a project derived from the directory name and creates new containers beside the running ones.
- **Check:** Review
- **Exceptions:** None.

### INF-038 · No duplicate stack because a port is busy

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A port conflict, leftover data or another checkout MUST NOT be a reason to start a new Compose project; compatible services are reused at their actual ports.
- **Why:** A second engine or supporting stack splits state and doubles resource use on the machine.
- **Check:** Review
- **Exceptions:** None.

### INF-039 · The governed development stack is not used for destructive suites

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** Suites that drop or reseed data MUST NOT run against the `docker/docker-compose-engine.yml` project; only an existing disposable test stack is reseeded.
- **Why:** The governed development stack holds development data used for live Studio, policy and UI checks.
- **Check:** Review
- **Exceptions:** None.
- **Good:** Integration suites bring their own disposable PostgreSQL 18 and gateway fixtures, as CI runs them; with only the governed stack up, run compatible non-destructive checks there.

### INF-040 · Ask before a separate stack, fresh initialization or a shared reset

- **Level:** MUST
- **Scope:** all
- **Rule:** The contributor MUST ask the owner before creating a separate test or acceptance stack, running fresh initialization, or resetting data on a shared stack, and MUST report which suite requirement is incompatible.
- **Why:** These steps destroy or shadow state another person or task relies on; a different compose file does not authorize duplication.
- **Check:** Review
- **Exceptions:** Work the owner has already authorized in those exact terms, and CI's ephemeral runners.

### INF-041 · Start a stack automatically only when none runs

- **Level:** MUST
- **Scope:** all
- **Rule:** A local stack MUST be started automatically only when no LakeSpace stack is running and initialization is safe, under its default project name, and left running for the next check.
- **Why:** Project names and shifted ports in `HOW_TO_RUN.md` and the governed Studio operations guide describe starting a stack when none runs, not a second one beside it.
- **Check:** Review
- **Exceptions:** None.

### INF-042 · Rebuild only the changed service inside its project

- **Level:** MUST
- **Scope:** `docker/`
- **Rule:** An image, Dockerfile, patch or service configuration change MUST be applied by rebuilding and recreating only the changed service in the same project with `docker compose -p <project> -f <files> up -d --build --no-deps <service>`.
- **Why:** Rebuilding one service keeps the other containers and every volume as they are.
- **Check:** Review
- **Exceptions:** None.
- **Good:** A profile service the project lacks, such as the `lakespace-engine` profile, is added to that same project with `--profile lakespace-engine`.

### INF-043 · Ask before recreating a service whose compose file is gone

- **Level:** MUST
- **Scope:** all
- **Rule:** If a compose file that `docker compose ls` lists for a project no longer exists, the contributor MUST ask the owner before recreating any of that project's services.
- **Why:** Recreating without that file drops its overrides and silently changes the service configuration.
- **Check:** Review
- **Exceptions:** None.

### INF-044 · Host processes restart only after the schema and epoch are published

- **Level:** MUST
- **Scope:** `dev.sh`, `backend/`, `frontend/`
- **Rule:** Host processes (backend, workers, frontend) MUST be restarted to load new code only after the metadata schema and epoch they require have been published.
- **Why:** Startup checks that state and refuses otherwise; a restart is not a PG migration or cutover.
- **Check:** Review
- **Exceptions:** None.

### INF-045 · Helper containers are removed after the check

- **Level:** MUST
- **Scope:** all
- **Rule:** A helper container the contributor starts for a check MUST be removed once the check is done.
- **Why:** Leftover helpers hold ports, networks and volumes that the next check trips over.
- **Check:** Review
- **Exceptions:** Helpers a test removes itself (`--rm`), such as the MySQL client in proxy tests.

### INF-046 · Shared data and other checkouts' volumes are never removed to pass tests

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A contributor MUST NOT reset shared data or remove another checkout's volumes to make a test pass.
- **Why:** Those volumes hold other people's and other tasks' work, and their loss cannot be undone.
- **Check:** Review
- **Exceptions:** None.
