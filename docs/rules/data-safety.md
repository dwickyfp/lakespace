# Data safety rules

These rules protect data that cannot be recreated: the PostgreSQL control
metadata, the lake, object storage, Docker volumes and published git history.
They cover destructive operations everywhere in the repository, and the
metadata store's authority, transactions, external effects, migrations, imports
and cutover. The scoped guide for metadata work is
[backend/metadata_migrations/AGENTS.md](../../backend/metadata_migrations/AGENTS.md);
backend process and code rules are in [backend.md](backend.md).

## Destructive operations

### DAT-001 · Destructive operations need the owner's explicit yes

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A contributor MUST NOT drop or truncate a table or schema, delete object-store data, remove a Docker volume, reset shared state, rewrite published git history or delete another person's branch without the repository owner's explicit yes for that exact operation.
- **Why:** The owner decided to be asked before anything that deletes data or cannot be undone; a lost volume or rewritten history has no recovery.
- **Check:** Review
- **Exceptions:** Resources a job or test created for itself and removes on teardown, such as CI's `lakespace-metadata-ci` database in the `metadata-pg` job.
- **Source:** Owner, 14 Dec 2026 ("ask before deleting data or anything that can't be undone")
- **Good:** The report asks the owner whether to run `scripts/postgres-release-pg17.sh` and waits.
- **Bad:** `docker compose down -v` on the development stack to get a clean database for a test.

### DAT-002 · Shared data is never reset to make a test pass

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A contributor MUST NOT reset shared development data, reseed a shared database or remove another checkout's or stack's volumes to make a test pass.
- **Why:** Other people and agents work on the same stack; their data and state are not disposable.
- **Check:** Review
- **Exceptions:** None.

### DAT-003 · Reseed and fault tests run only on disposable resources

- **Level:** MUST
- **Scope:** all
- **Rule:** A test that reseeds data or injects faults (worker or dependency death, Redis loss, unknown external commits) MUST run only on existing disposable resources or in authorized CI, never on development or production data.
- **Why:** These tests destroy or corrupt the state they run on by design.
- **Check:** CI `metadata-pg`; CI `gateway-e2e`; Review
- **Exceptions:** None.

### DAT-004 · A disposable label does not authorize dropping shared objects

- **Level:** MUST NOT
- **Scope:** `backend/tests/`, `docker/`
- **Rule:** A fixture's disposable label or ownership guard (such as `LAKESPACE_TEST_METADATA_DISPOSABLE=acknowledged`) MUST NOT be taken as permission to drop a shared schema or rotate live roles.
- **Why:** The label says a fixture may be destroyed, not that the database it points at is the fixture.
- **Check:** Review
- **Exceptions:** None.

### DAT-005 · Old data volumes are kept until the owner releases them

- **Level:** MUST
- **Scope:** all
- **Rule:** After an upgrade, the old data volume MUST be kept (as `scripts/postgres-upgrade.sh` keeps the PostgreSQL 17 volume) until the owner approves its release, which runs `scripts/postgres-release-pg17.sh` with `POSTGRES_RELEASE_CONFIRM` set.
- **Why:** The old volume is the copy to go back to if the upgraded cluster turns out to be wrong.
- **Check:** Review
- **Exceptions:** None.
- **Good:** The release script first writes and verifies an encrypted archive of the 17 volume, then removes it.
- **Bad:** `docker volume rm lakespace_metadata_db` once the stack runs on PostgreSQL 18.

## Metadata authority

### DAT-006 · Control metadata lives only in PostgreSQL

- **Level:** MUST
- **Scope:** `backend/`, `engine/`
- **Rule:** Durable LakeSpace control metadata MUST be stored only in PostgreSQL 18, in `lakespace_control.lakespace_meta`.
- **Why:** One authority is what makes revisions, grants and recovery well defined.
- **Check:** CI `metadata-pg`; Review
- **Exceptions:** None.

### DAT-007 · Nothing reads or writes LAKESPACE_SYSTEM

- **Level:** MUST NOT
- **Scope:** `backend/`, `engine/`
- **Rule:** Code MUST NOT read, write or create `LAKESPACE_SYSTEM`, which is retired.
- **Why:** The earlier metadata store is a stale copy once PostgreSQL holds the authority.
- **Check:** Review
- **Exceptions:** Tests and benchmark corpora that assert it is refused or absent.

### DAT-008 · A fresh install publishes its first epoch with initialize-epoch

- **Level:** MUST
- **Scope:** `backend/app/core/`, `deploy/production/`, `docker/`
- **Rule:** A fresh install MUST publish its first metadata epoch with `python -m app.core.metadata_cutover initialize-epoch`, after the migrator installs the schema.
- **Why:** Application roles admit only a published epoch; installation alone does not activate one.
- **Check:** Test `backend/tests/unit/test_metadata_fresh_epoch.py`; CI `metadata-pg`
- **Exceptions:** None.

### DAT-009 · No dual-write of metadata

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** Code MUST NOT write control metadata to PostgreSQL and to any other store at the same time.
- **Why:** Two copies written in separate transactions diverge on the first partial failure.
- **Check:** Review
- **Exceptions:** None.

### DAT-010 · No metadata backend selection flag

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** Code MUST NOT add an opt-in metadata backend flag or any setting that selects between metadata stores.
- **Why:** A selectable backend keeps the old store alive and makes the authority depend on configuration.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** None.

### DAT-011 · No generic SQL dialect-rewrite proxy

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** Code MUST NOT add a generic SQL dialect-rewrite proxy in front of the metadata store.
- **Why:** Rewriting another store's SQL hides which authority answered and what the statement really did.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** None.

### DAT-012 · No fallback to a stale metadata copy

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** Code and operations MUST NOT fall back to an earlier metadata store or a stale copy; once PostgreSQL accepts new writes, recovery uses PostgreSQL and its receipts only.
- **Why:** A stale copy lacks every write since cutover, so falling back silently loses them.
- **Check:** Review
- **Exceptions:** None.

### DAT-013 · PG metadata is never a user SQL connection

- **Level:** MUST NOT
- **Scope:** `backend/`, `engine/`, `frontend/`
- **Rule:** The PostgreSQL metadata database MUST NOT be exposed as a user SQL connection.
- **Why:** Users would bypass the services, grants and audit that protect control metadata.
- **Check:** Review
- **Exceptions:** None.

### DAT-014 · Authority is established before a metadata edit

- **Level:** MUST
- **Scope:** `backend/metadata_migrations/`, `backend/app/core/`, `backend/app/modules/`
- **Rule:** Before a metadata change, the author MUST read the acceptance contract, `METADATA_OWNERSHIP.csv`, `SYSTEM_CALLS.csv`, `COLUMN_TRANSFORMS.csv` and the owning domain's review, and inspect its actual schema and every writer (bootstrap, SQL and proxy, API, workers, import, repair, retention).
- **Why:** A writer nobody looked at keeps writing the old shape after the change.
- **Check:** Review
- **Exceptions:** None.

### DAT-015 · A prepared store does not authorize a caller switch

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** A prepared PG repository, fixture or caller port MUST NOT be used to switch a production caller; source and target authority are recorded separately and callers move only through the approved all-domain cutover.
- **Why:** A passing prepared store test does not establish the owning API, object-store lifecycle or cutover.
- **Check:** Review
- **Exceptions:** None.

### DAT-016 · Prepared stores stay labelled until runtime uses them

- **Level:** MUST
- **Scope:** `backend/`, `docs/architecture/production-refactor/`
- **Rule:** Prepared stores and prepared caller ports MUST stay labelled as prepared in code and records until normal runtime uses the verified target authority.
- **Why:** An unlabelled prepared store reads as finished migration work.
- **Check:** Review
- **Exceptions:** None.

## Transactions and identity

### DAT-017 · Repositories use the caller's actor-bound transaction

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** A metadata repository MUST receive an explicit actor-bound PG transaction from its service, bound to the principal, exactly one active role, the login identity and the security-context version.
- **Why:** Grants and RLS decide from the bound actor; an unbound transaction runs with no or the wrong authority.
- **Check:** Test `backend/tests/unit/test_metadata_domain_actors.py`; CI `metadata-pg`
- **Exceptions:** None.

### DAT-018 · Scheduled work keeps its service-principal context

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** Scheduled and background work MUST bind its explicit service-principal context, never a user's or an owner's identity.
- **Why:** Service work has its own grants and audit trail.
- **Check:** CI `metadata-pg`; Review
- **Exceptions:** None.

### DAT-019 · Authorization settings are transaction-local and cleared

- **Level:** MUST
- **Scope:** `backend/app/core/`
- **Rule:** Actor and authorization settings MUST be set transaction-locally and narrower authorization scopes cleared on success, failure and cancellation, so a reused or pooler connection never inherits authority.
- **Why:** A pooled connection that keeps the last caller's settings serves the next caller with that authority.
- **Check:** CI `metadata-pg`; Test `backend/tests/integration/test_metadata_pgbouncer.py`
- **Exceptions:** None.

### DAT-020 · Workload logins have explicit grants and forced RLS

- **Level:** MUST
- **Scope:** `backend/metadata_migrations/`, `backend/app/core/`
- **Rule:** Application workload logins MUST have explicit grants and forced RLS where a table holds per-actor rows, and MUST be unable to own schema objects, migrate, assume owner roles or bypass RLS.
- **Why:** A workload login with owner powers turns any SQL injection into full metadata control.
- **Check:** Test `backend/tests/integration/test_metadata_migrator.py`; CI `metadata-pg`
- **Exceptions:** None.

### DAT-021 · SECURITY DEFINER projections are restricted

- **Level:** MUST
- **Scope:** `backend/metadata_migrations/`
- **Rule:** A fixed SECURITY DEFINER projection MUST restrict its callers, search path, returned fields and operation, and validate the bound actor.
- **Why:** It runs with its owner's rights, so any gap is a privilege escalation.
- **Check:** CI `metadata-pg`; Review
- **Exceptions:** None.

### DAT-022 · RLS does not replace the gateway's policy checks

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** Metadata RLS MUST NOT be relied on to govern user data; user data is authorized by the gateway's policy store.
- **Why:** RLS protects control metadata only; the governed data path is the engine's.
- **Check:** CI `engine-policy-store`; Review
- **Exceptions:** None.

### DAT-023 · Shared-file membership and data-role authorization stay distinct

- **Level:** MUST
- **Scope:** `backend/app/modules/`
- **Rule:** A domain MUST keep shared-file membership and active data-role authorization as separate checks with their own contracts.
- **Why:** Sharing a file does not grant access to the data it queries, and the reverse.
- **Check:** Review
- **Exceptions:** None.

### DAT-024 · Concurrent changes use constraints and revision CAS

- **Level:** MUST
- **Scope:** `backend/app/`, `backend/metadata_migrations/`
- **Rule:** A metadata write that can race MUST be protected by database constraints and a revision compare-and-swap.
- **Why:** Without CAS the last writer silently wins over a change it never saw.
- **Check:** CI `metadata-pg`
- **Exceptions:** None.

### DAT-025 · Conflicts return 409 and maintenance refusals 503

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** A revision conflict MUST surface as 409 through `MetadataConflict` and a maintenance write refusal as 503 through `MetadataReadOnlyMaintenance` (`backend/app/core/metadata_db.py`).
- **Why:** Clients decide to reload or wait from these codes.
- **Check:** CI `backend-unit`; CI `metadata-pg`
- **Exceptions:** None.

### DAT-026 · A stale revision is never overwritten

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** Code MUST NOT silently overwrite a row whose revision is newer than the one the caller read.
- **Why:** Silent overwrites lose another user's change.
- **Check:** CI `metadata-pg`
- **Exceptions:** None.

### DAT-027 · State, definition, job, outbox and audit commit together

- **Level:** MUST
- **Scope:** `backend/app/`
- **Rule:** When an operation produces them, domain state, the immutable definition, the job and outbox rows and the success audit MUST commit in one transaction.
- **Why:** Separate commits leave a job without its definition, or a change without its audit.
- **Check:** CI `metadata-pg`; Review
- **Exceptions:** None.

### DAT-028 · Repositories neither commit the outer transaction nor retry uncertain commits

- **Level:** MUST NOT
- **Scope:** `backend/app/`
- **Rule:** A repository MUST NOT commit its caller's outer transaction or retry a commit whose outcome is unknown.
- **Why:** The service owns the transaction; a retried uncertain commit can apply a change twice.
- **Check:** Review
- **Exceptions:** None.

### DAT-029 · Encrypted values and secret references stay with their owner

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** Metadata code MUST keep encrypted values and secret references in their existing owner, and SQL errors, import manifests and test artifacts MUST NOT contain those values or credentials.
- **Why:** Errors and artifacts are copied into logs, tickets and CI uploads.
- **Check:** CI `metadata-pg`; Review
- **Exceptions:** None.

## External effects and recovery

### DAT-030 · Intent is persisted before an external effect

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** The exact intent of an external mutation (object storage, engine, provider) MUST be committed before the mutation runs, with its receipt and lease or fencing checks tied to that intent.
- **Why:** After a crash, only a persisted intent tells recovery what may have happened.
- **Check:** Review
- **Exceptions:** None.

### DAT-031 · Unknown outcomes are verified, not replayed

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** A lease loss or an unknown commit outcome MUST NOT trigger an automatic replay of the mutation; it enters explicit verification or blocked recovery (`MetadataOutcomeUnknown`).
- **Why:** Lease expiry says the worker lost contact, not that the effect did not happen.
- **Check:** Test `backend/tests/unit/test_task_reconciler.py`; Review
- **Exceptions:** None.

### DAT-032 · A PG transaction does not make external effects atomic

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** Code MUST NOT assume that a PostgreSQL transaction makes an object-storage, engine or provider effect atomic with it; each such effect needs its own intent, receipt and verification.
- **Why:** The external system commits independently of PostgreSQL.
- **Check:** Review
- **Exceptions:** None.

### DAT-033 · Stream journals stay in their data transaction

- **Level:** MUST
- **Scope:** `backend/`, `engine/`
- **Rule:** A Stream journal entry that belongs to a data commit MUST be written in that data transaction, not in a separate metadata transaction.
- **Why:** Stream changes are the source table's own commits; a separate write can miss or invent changes.
- **Check:** Review
- **Exceptions:** None.

## Schema migrations

### DAT-034 · Schema changes are a new ordered migration

- **Level:** MUST
- **Scope:** `backend/metadata_migrations/`
- **Rule:** A metadata schema change MUST be a new SQL file with the next number in `backend/metadata_migrations/`.
- **Why:** The ledger applies revisions in order and records each one's checksum.
- **Check:** CI `metadata-pg`
- **Exceptions:** None.

### DAT-035 · Applied migrations are never edited

- **Level:** MUST NOT
- **Scope:** `backend/metadata_migrations/`
- **Rule:** An applied migration file or its recorded checksum MUST NOT be edited.
- **Why:** Installed deployments already ran the old bytes; the migrator and application refuse a changed revision.
- **Check:** Test `backend/tests/integration/test_metadata_migrator.py::test_changed_applied_bytes_refuse_migrator_and_application`; CI `metadata-pg`
- **Exceptions:** None.

### DAT-036 · Logical names and opaque IDs are preserved

- **Level:** MUST
- **Scope:** `backend/metadata_migrations/`
- **Rule:** A migration MUST preserve logical table names and opaque IDs, and physical names MUST be lower case in `lakespace_meta`.
- **Why:** Callers, imports and audit history refer to these names and IDs.
- **Check:** CI `metadata-pg`; Review
- **Exceptions:** None.

### DAT-037 · New migrations use the lakespace_meta names

- **Level:** MUST
- **Scope:** `backend/metadata_migrations/`
- **Rule:** A new migration MUST name the schema `lakespace_meta` and the current role names; only older revisions keep the earlier prefix, which the installer reads as `lakespace_meta`.
- **Why:** Applied revisions are history and stay as written; new ones use the renamed product names.
- **Check:** CI `rebrand-guard`; CI `metadata-pg`
- **Exceptions:** None.

### DAT-038 · A migration defines the full table contract

- **Level:** MUST
- **Scope:** `backend/metadata_migrations/`
- **Rule:** A migration that adds or changes a table MUST define its types, keys, references, uniqueness, revision and tombstone behavior, grants, RLS and audit according to the owning domain's semantics.
- **Why:** A table without grants or revision behavior is either unreachable or unprotected.
- **Check:** CI `metadata-pg`; Review
- **Exceptions:** None.

### DAT-039 · Only the one-shot migrator installs schema

- **Level:** MUST
- **Scope:** `backend/app/core/`, `deploy/production/`, `docker/`
- **Rule:** Schema changes MUST be installed only by the one-shot migrator `python -m app.core.metadata_migrations --app-version <release>`, which commits pending DDL, ledger checksums and the schema version atomically and does not activate the epoch.
- **Why:** One atomic installer leaves either the old or the new schema, never a partial one.
- **Check:** Test `backend/tests/integration/test_metadata_migrator.py`; CI `metadata-pg`
- **Exceptions:** None.

### DAT-040 · Application processes never migrate or use the owner login

- **Level:** MUST NOT
- **Scope:** `backend/app/`, `deploy/production/`, `docker/`
- **Rule:** An application or worker process MUST NOT hold the owner or migrator credentials or run PG migrations at startup.
- **Why:** A runtime process with DDL rights can destroy the schema it serves.
- **Check:** Test `backend/tests/integration/test_metadata_migrator.py::test_application_identity_cannot_run_migrator`; Test `backend/tests/integration/test_metadata_process.py`
- **Exceptions:** None.
- **Bad:** Citing the existing pre-cutover schema bootstrap as a reason to migrate PG from a worker.

## Imports and cutover

### DAT-041 · Imports convert explicitly and verify provenance

- **Level:** MUST
- **Scope:** `backend/app/core/`
- **Rule:** A metadata import MUST use explicit conversions and verify source timestamp provenance, text versus ciphertext, nullable values, key sets, duplicates and object receipts.
- **Why:** Implicit conversion silently changes values that audit and recovery depend on.
- **Check:** Test `backend/tests/unit/test_metadata_import.py`; Test `backend/tests/integration/test_metadata_importer.py`
- **Exceptions:** None.

### DAT-042 · Imports preserve historical rows and IDs

- **Level:** MUST
- **Scope:** `backend/app/core/`
- **Rule:** A metadata import MUST preserve historical rows and their IDs.
- **Why:** Opaque IDs are referenced by URLs, audit and other domains.
- **Check:** Test `backend/tests/integration/test_metadata_importer.py`
- **Exceptions:** None.

### DAT-043 · Ambiguity goes to a redacted conflict manifest

- **Level:** MUST NOT
- **Scope:** `backend/app/core/`
- **Rule:** An import MUST NOT deduplicate rows or infer missing history to pass; unresolved ambiguity goes to a redacted conflict manifest.
- **Why:** A guessed row looks real and cannot be told apart from imported history later.
- **Check:** Test `backend/tests/unit/test_metadata_cutover_manifest.py`; Review
- **Exceptions:** None.

### DAT-044 · Every real caller and writer is ported

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** A metadata cutover MUST port every real caller and writer of the domain, including maintenance and recovery paths, and validate their compatibility.
- **Why:** One unported writer keeps writing to the old authority.
- **Check:** Review
- **Exceptions:** None.

### DAT-045 · Cutover is rehearsed twice

- **Level:** MUST
- **Scope:** `backend/`, `docs/architecture/production-refactor/`
- **Rule:** A cutover MUST be rehearsed twice, including an interrupted import and its recovery, before it runs on a deployment.
- **Why:** The first rehearsal finds the problems; the second shows the fixes hold.
- **Check:** Review
- **Exceptions:** None.

### DAT-046 · Cutover freezes writers and verifies before publishing the epoch

- **Level:** MUST
- **Scope:** `backend/app/core/`
- **Rule:** At cutover, every writer MUST be frozen and work drained or checkpointed, the final snapshot exported and imported, counts, key sets, digests and semantics verified, and the epoch published only after that validation, then smoke-tested before writes reopen.
- **Why:** A write during the snapshot or an unverified import is lost or wrong in the new authority.
- **Check:** Test `backend/tests/unit/test_metadata_cutover_manifest.py`; Review
- **Exceptions:** None.

### DAT-047 · Cutover updates the ownership and traceability records

- **Level:** MUST
- **Scope:** `docs/architecture/production-refactor/`
- **Rule:** A completed cutover MUST update the ownership matrix, storage grants, traceability, risks and the operational and user docs with its result.
- **Why:** These records are how the next change learns which store is the authority.
- **Check:** Review
- **Exceptions:** None.

## Metadata validation

### DAT-048 · Metadata changes run the real PostgreSQL 18 suite

- **Level:** MUST
- **Scope:** `backend/metadata_migrations/`, `backend/app/core/`, `backend/app/modules/`
- **Rule:** A change to PG storage, a migration or a metadata caller port MUST pass CI's real PostgreSQL 18 suite, including the pinned transaction pooler and the affected concurrency and grant/RLS cases.
- **Why:** Grants, RLS, CAS and pooler behavior only exist in a real server.
- **Check:** CI `metadata-pg`
- **Exceptions:** None.

### DAT-049 · Fixture setup and teardown are read before running

- **Level:** MUST
- **Scope:** `backend/tests/integration/`
- **Rule:** Before running a PG metadata suite, the contributor MUST read its fixture setup and teardown and confirm it targets a disposable database.
- **Why:** The suites create, drop and rotate roles; pointed at the wrong database they destroy it.
- **Check:** Review
- **Exceptions:** None.

### DAT-050 · Metadata tests cover the failure and security cases

- **Level:** MUST
- **Scope:** `backend/tests/integration/`
- **Rule:** Metadata tests for a change MUST cover the affected cases among fresh install, upgrade, checksum or epoch mismatch, rollback, RLS and direct SQL grant refusal, actor, login and role changes, cross-user access, concurrent CAS, maintenance, cancellation and pool reuse.
- **Why:** These are the cases where metadata loses data or leaks across users.
- **Check:** CI `metadata-pg`
- **Exceptions:** None.

### DAT-051 · Imports are tested against the real schema

- **Level:** MUST
- **Scope:** `backend/tests/`
- **Rule:** Import tests MUST run against the real migrated schema, and failed attempts and explicit skips MUST be kept in the evidence.
- **Why:** A hand-built test schema hides the constraints that real imports hit.
- **Check:** Test `backend/tests/integration/test_metadata_importer.py`; CI `metadata-pg`
- **Exceptions:** None.

### DAT-052 · Cross-system effects get crash and receipt tests

- **Level:** MUST
- **Scope:** `backend/tests/`
- **Rule:** A domain that mutates another system MUST add tests for a crash between intent and effect and for receipt-based verification.
- **Why:** The crash window is where duplicate or lost effects come from.
- **Check:** Review
- **Exceptions:** None.

### DAT-053 · User-data paths use the gateway's policy-store acceptance

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** A change that affects a user-data path MUST pass the gateway's policy-store and role acceptance, because PG metadata fixtures cannot establish that boundary.
- **Why:** User-data governance is enforced in the engine, not in PostgreSQL.
- **Check:** CI `engine-policy-store`; CI `engine-stack`
- **Exceptions:** None.

### DAT-054 · New metadata suites are registered in CI's explicit selection

- **Level:** MUST
- **Scope:** `backend/tests/integration/`, `.github/workflows/ci.yml`
- **Rule:** A new PG metadata test file MUST be added to a shard's explicit `tests` list in the `metadata-pg` job of `.github/workflows/ci.yml`, in the shard with less run time.
- **Why:** The job runs only the files it lists; an unlisted suite never runs.
- **Check:** CI `metadata-pg`; Review
- **Exceptions:** None.
