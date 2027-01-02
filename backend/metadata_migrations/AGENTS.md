# Metadata migration guide

Scope: `backend/metadata_migrations/`, and the callers of
`backend/app/core/metadata_db.py`, `metadata_migrations.py`,
`metadata_bootstrap.py`, `metadata_cutover.py` and the metadata import code,
wherever they live. The [rulebook](../../docs/rules/README.md) is binding here: read it and the rules listed below before you change this code.

## What lives here

Ordered SQL migrations (`0001_deployment_state.sql` upward) for the control
metadata schema `lakespace_meta` in the PostgreSQL 18 database
`lakespace_control`. Older revisions name the schema and roles with the earlier
prefix, which the installer reads as `lakespace_meta`.

| Path | Role |
| --- | --- |
| `backend/app/core/metadata_migrations.py` | One-shot migrator: `python -m app.core.metadata_migrations --app-version <release>` (the `lakespace-metadata-migrate` service in `deploy/production/compose.yaml`) |
| `backend/app/core/metadata_schema.py` | Loads the migration files and their checksums |
| `backend/app/core/metadata_db.py` | The async metadata pool and unit of work; `MetadataConflict` (409), `MetadataReadOnlyMaintenance`, `MetadataOutcomeUnknown`, `MetadataSchemaMismatch` (503) |
| `backend/app/core/metadata_actor.py`, `metadata_scope.py`, `backend/app/common/metadata_actors.py` | Actor binding for metadata transactions |
| `backend/app/core/metadata_bootstrap.py`, `metadata_process.py` | Workload logins and process admission to the published epoch |
| `backend/app/core/metadata_cutover.py` | `status`, `freeze`, `publish-epoch`, `unfreeze`, `initialize-epoch` (fresh install) |
| `backend/app/core/metadata_import*.py`, `metadata_importer.py` | Import conversions, payloads, manifest and semantics |

Records to read before a change, in `docs/architecture/production-refactor/`:
[acceptance contract](../../docs/architecture/production-refactor/ACCEPTANCE.md),
[ownership matrix](../../docs/architecture/production-refactor/METADATA_OWNERSHIP.csv),
[source calls](../../docs/architecture/production-refactor/SYSTEM_CALLS.csv),
[column transforms](../../docs/architecture/production-refactor/COLUMN_TRANSFORMS.csv)
and [traceability](../../docs/architecture/production-refactor/TRACEABILITY.md).

Cutover order: add the migration, install it with the one-shot migrator, write
and verify the import, port every caller and writer, rehearse twice, then
freeze writers, import the final snapshot, verify, publish the epoch,
smoke-test and reopen writes. After that, recovery is from PostgreSQL and its
receipts.

Upgrade and release scripts for the PostgreSQL volumes:
`scripts/postgres-upgrade.sh` (17 to 18, copy mode, keeps the 17 volume) and
`scripts/postgres-release-pg17.sh` (archives and removes a 17 volume, only on
the owner's yes).

## Rules for this scope

From [data-safety.md](../../docs/rules/data-safety.md):
- `DAT-001` Destructive operations need the owner's explicit yes
- `DAT-002` Shared data is never reset to make a test pass
- `DAT-003` Reseed and fault tests run only on disposable resources
- `DAT-004` A disposable label does not authorize dropping shared objects
- `DAT-005` Old data volumes are kept until the owner releases them
- `DAT-006` Control metadata lives only in PostgreSQL
- `DAT-007` Nothing reads or writes LAKESPACE_SYSTEM
- `DAT-008` A fresh install publishes its first epoch with initialize-epoch
- `DAT-009` No dual-write of metadata
- `DAT-010` No metadata backend selection flag
- `DAT-011` No generic SQL dialect-rewrite proxy
- `DAT-012` No fallback to a stale metadata copy
- `DAT-013` PG metadata is never a user SQL connection
- `DAT-014` Authority is established before a metadata edit
- `DAT-015` A prepared store does not authorize a caller switch
- `DAT-016` Prepared stores stay labelled until runtime uses them
- `DAT-017` Repositories use the caller's actor-bound transaction
- `DAT-018` Scheduled work keeps its service-principal context
- `DAT-019` Authorization settings are transaction-local and cleared
- `DAT-020` Workload logins have explicit grants and forced RLS
- `DAT-021` SECURITY DEFINER projections are restricted
- `DAT-022` RLS does not replace the gateway's policy checks
- `DAT-023` Shared-file membership and data-role authorization stay distinct
- `DAT-024` Concurrent changes use constraints and revision CAS
- `DAT-025` Conflicts return 409 and maintenance refusals 503
- `DAT-026` A stale revision is never overwritten
- `DAT-027` State, definition, job, outbox and audit commit together
- `DAT-028` Repositories neither commit the outer transaction nor retry uncertain commits
- `DAT-029` Encrypted values and secret references stay with their owner
- `DAT-030` Intent is persisted before an external effect
- `DAT-031` Unknown outcomes are verified, not replayed
- `DAT-032` A PG transaction does not make external effects atomic
- `DAT-033` Stream journals stay in their data transaction
- `DAT-034` Schema changes are a new ordered migration
- `DAT-035` Applied migrations are never edited
- `DAT-036` Logical names and opaque IDs are preserved
- `DAT-037` New migrations use the lakespace_meta names
- `DAT-038` A migration defines the full table contract
- `DAT-039` Only the one-shot migrator installs schema
- `DAT-040` Application processes never migrate or use the owner login
- `DAT-041` Imports convert explicitly and verify provenance
- `DAT-042` Imports preserve historical rows and IDs
- `DAT-043` Ambiguity goes to a redacted conflict manifest
- `DAT-044` Every real caller and writer is ported
- `DAT-045` Cutover is rehearsed twice
- `DAT-046` Cutover freezes writers and verifies before publishing the epoch
- `DAT-047` Cutover updates the ownership and traceability records
- `DAT-048` Metadata changes run the real PostgreSQL 18 suite
- `DAT-049` Fixture setup and teardown are read before running
- `DAT-050` Metadata tests cover the failure and security cases
- `DAT-051` Imports are tested against the real schema
- `DAT-052` Cross-system effects get crash and receipt tests
- `DAT-053` User-data paths use the gateway's policy-store acceptance
- `DAT-054` New metadata suites are registered in CI's explicit selection

From [backend.md](../../docs/rules/backend.md):
- `BE-011` PG metadata goes through the one metadata_db owner
- `BE-012` No synchronous metadata I/O
- `BE-015` Inspect migrations and repository before changing durable metadata
- `BE-016` CRUD configuration uses the existing primary-key conventions
- `BE-017` Audit and analytics models follow their actual schema

From other areas that apply here:

[architecture.md](../../docs/rules/architecture.md):
- `ARC-008` Each kind of state has one owner

[testing.md](../../docs/rules/testing.md):
- `TST-006` Nothing collected is not a pass
- `TST-011` Kinds of evidence stay distinct

## Commands

The real PG18 suite is CI job `metadata-pg` (two shards; each file is listed
explicitly). It builds `docker/metadata-test.Dockerfile`, prepares a private
TLS fixture and starts a disposable Compose project `lakespace-metadata-ci`:

```bash
# from the repository root
docker build -f docker/metadata-test.Dockerfile -t lakespace-metadata-test:ci .
# from backend/
uv run python tests/integration/prepare_metadata_fixture.py "$RUNNER_TEMP/lakespace-metadata-pg"
docker compose -p lakespace-metadata-ci -f "$RUNNER_TEMP/lakespace-metadata-pg/compose.yaml" up -d --wait
LAKESPACE_TEST_METADATA_ADMIN_DSN=... LAKESPACE_TEST_METADATA_DISPOSABLE=acknowledged \
  uv run pytest tests/integration/test_metadata_migrator.py -v
uv run python tests/integration/check_metadata_logs.py <server log>   # credential canary scan
```

Check `docker compose ls` and `docker ps` first and follow the
[Docker guide](../../docker/AGENTS.md); copy the exact steps from the
`metadata-pg` job in [CI](../../.github/workflows/ci.yml). Focused unit tests:
`uv run pytest tests/unit/test_metadata_db_config.py tests/unit/test_metadata_import.py tests/unit/test_metadata_cutover_manifest.py tests/unit/test_metadata_fresh_epoch.py`.

## Related guides

- [Backend](../AGENTS.md): backend code, validation gates
- [Runtime](../app/worker/AGENTS.md): process roles, workload logins, shutdown
- [Access control](../app/modules/access_control/AGENTS.md): the user and policy stores in `lakespace_meta`
- [Docker](../../docker/AGENTS.md): stack reuse and disposable fixtures
