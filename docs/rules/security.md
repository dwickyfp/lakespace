# Security rules

These rules cover who a caller is, how their one active role and the policy
store decide what they may read and change, how secrets are kept, what is
encrypted on disk and what sandboxed code may touch. They apply to every
path that handles identity, roles, policies, stages, secrets, notebooks, ML
or user-data adapters. The scoped guide is
[access control](../../backend/app/modules/access_control/AGENTS.md); the
[policy store](../architecture/native-engine/POLICY_STORE.md) and
[user store](../architecture/native-engine/USER_STORE.md) documents describe
the stores themselves.

## Identity and sessions

### SEC-001 · One user store authenticates users

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** Code MUST NOT create a user or password store other than the PG user store in `lakespace_meta` (`lakespace_users` and `lakespace_user_roles`, ADR-003 D3).
- **Why:** A second store lets a sign-in, a password or a role assignment disagree with the one the gateway trusts.
- **Check:** Test `backend/tests/unit/test_lakespace_sign_in.py`; Review
- **Exceptions:** None.
- **Good:** A new sign-in path calls `LakeSpaceUserRepository` in `backend/app/modules/auth/user_store.py`.
- **Bad:** A connector keeps its own table of user names and password hashes.

### SEC-002 · Role assignments and defaults live in the user store

- **Level:** MUST
- **Scope:** `backend/`, `engine/`
- **Rule:** A user's role assignments and default role MUST be read from and written to the PG user store, and nowhere else.
- **Why:** Role activation validates against the user store; a copy elsewhere can activate a role the store no longer assigns.
- **Check:** Test `backend/tests/unit/test_active_role_gate.py`; Review
- **Exceptions:** None.

### SEC-003 · User data is authorized by principal, one active role and the policy store

- **Level:** MUST
- **Scope:** all
- **Rule:** Every access to user data MUST be authorized from the caller's principal, exactly one named active role and the policy store (roles, the role hierarchy, privileges, and row access and masking policies) as the gateway enforces it.
- **Why:** The gateway is the single place that applies privileges, row filters and masks; any other basis gives different answers on different paths.
- **Check:** CI `engine-policy-store`; CI `engine-stack`; Test `backend/tests/unit/test_query_active_role.py`
- **Exceptions:** None.

### SEC-004 · Assigned, default and active roles stay distinct

- **Level:** MUST
- **Scope:** `backend/`, `frontend/`
- **Rule:** Code MUST keep a session's assigned roles, default role and active role as three distinct values and MUST NOT derive one from another except through role activation.
- **Why:** Treating an assigned role as active grants data the caller did not choose to use.
- **Check:** Test `backend/tests/unit/test_active_role_gate.py`; Review
- **Exceptions:** None.

### SEC-005 · A role is never chosen by list order or by activating all

- **Level:** MUST NOT
- **Scope:** `backend/`, `frontend/`, `engine/`
- **Rule:** Code MUST NOT pick a caller's active role by its position in a list of assigned roles, and MUST NOT activate all assigned roles at once.
- **Why:** List order is not a decision by the caller, and activating every role widens access beyond the one role the session declares.
- **Check:** Test `backend/tests/unit/test_query_active_role.py`; Review
- **Exceptions:** None.
- **Bad:** `active_role = user.roles[0]`.

### SEC-006 · Role activation validates before it changes the session

- **Level:** MUST
- **Scope:** `backend/app/modules/access_control/`, `backend/app/modules/auth/`, `backend/app/core/`
- **Rule:** Role activation (`SecurityContext`, `backend/app/modules/access_control/role_activation.py`) MUST validate the assignment in the user store, set the requested role and verify it before it updates session state.
- **Why:** Updating the session first leaves it holding a role that may not be assigned.
- **Check:** Test `backend/tests/unit/test_active_role_gate.py`; Test `backend/tests/eval/test_assistant_role_switch.py`
- **Exceptions:** None.

### SEC-007 · Sessions start from the explicit default role

- **Level:** MUST
- **Scope:** `backend/`, `engine/`
- **Rule:** A new session MUST start with the user's explicit default role from the user store as its one active role.
- **Why:** An implicit or guessed starting role makes the first statement of a session run with an unintended role.
- **Check:** Test `backend/tests/unit/test_lakespace_sign_in.py`; Review
- **Exceptions:** None.

### SEC-008 · Ambiguous or stale identity fails closed

- **Level:** MUST
- **Scope:** all
- **Rule:** A request with missing, multiple, ambiguous or stale identity, or one that finds the user or policy store unreadable, MUST be refused rather than run with a guessed identity or cached grants.
- **Why:** Failing open on an identity error is the easiest way to read data as the wrong role.
- **Check:** Test `backend/tests/unit/test_access_control_policy_store.py`; Test `backend/tests/eval/test_security_context_boundary.py`
- **Exceptions:** None.

### SEC-009 · Caller identity propagates through every path

- **Level:** MUST
- **Scope:** `backend/`, `engine/`
- **Rule:** Principal, active role, login or session identity and security-context version MUST travel unchanged through SQL, Semantic Views, tools, LakeStudio, ML, delegation and caches.
- **Why:** A path that drops or replaces any of them runs work as someone else or with an outdated role.
- **Check:** Test `backend/tests/eval/test_security_context_boundary.py`; Test `backend/tests/unit/test_shared_agent_rbac.py`
- **Exceptions:** None.

### SEC-010 · Delegated state is revalidated at checkpoints

- **Level:** MUST
- **Scope:** `backend/app/modules/access_control/`, `backend/app/modules/agents/`, `backend/app/modules/task_orchestration/`
- **Rule:** Delegated work MUST revalidate the delegating caller's identity and role at the established checkpoints of `backend/app/modules/access_control/run_delegation.py` before it continues.
- **Why:** A role revoked while delegated work runs must stop that work at its next checkpoint.
- **Check:** Test `backend/tests/eval/test_security_context_boundary.py`; Review
- **Exceptions:** None.

### SEC-011 · Caches keep the security partition

- **Level:** MUST
- **Scope:** `backend/`, `engine/`
- **Rule:** A cache of user data or of results derived from it MUST key its entries by the existing security partition and by every policy scope its owner requires.
- **Why:** A cache shared across roles serves one role's rows or unmasked values to another.
- **Check:** Test `backend/tests/eval/test_security_context_boundary.py`; Review
- **Exceptions:** None.

### SEC-012 · Taking a role away runs inside role_change

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** A change that takes a role away from users (revoking it from a user, or revoking or dropping a role in the hierarchy) MUST run inside `backend/app/modules/auth/session_roles.py` `role_change` and name the affected users before it commits.
- **Why:** Naming the users lets their open sessions advance their context version and drop a revoked active role ([user store](../architecture/native-engine/USER_STORE.md#sessions-and-role-changes)).
- **Check:** Test `backend/tests/unit/test_session_role_changes.py`
- **Exceptions:** Grants add access and need no `role_change`.

### SEC-013 · A store path that takes a role away writes a session role fence

- **Level:** MUST
- **Scope:** `backend/metadata_migrations/`, `backend/app/modules/auth/`
- **Rule:** A new store path that takes a role away from users MUST record the affected users in `lakespace_meta.lakespace_session_role_fences` in its own transaction, as `change_role_grant` does (metadata 0137), for the outbox worker to apply.
- **Why:** A `REVOKE ROLE` run in SQL on the gateway cannot reach the session store; the fence, applied by `backend/app/modules/auth/session_role_fences.py`, is how those sessions learn of it.
- **Check:** CI `metadata-pg`; Test `backend/tests/integration/test_metadata_session_role_fences.py`; Test `backend/tests/unit/test_session_role_fences.py`
- **Exceptions:** Grants need no fence.

### SEC-014 · Passwords are written only through LakeSpaceUserRepository

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** Code MUST NOT write `password_hash` except through `LakeSpaceUserRepository` in `backend/app/modules/auth/user_store.py`, which refuses a user's last three passwords.
- **Why:** A direct write skips hashing parameters and the password history check.
- **Check:** Test `backend/tests/unit/test_password_history.py`; Test `backend/tests/unit/test_admin_password_reset.py`
- **Exceptions:** None.

## Governance

### SEC-015 · The gateway is the only authorization engine

- **Level:** MUST NOT
- **Scope:** `backend/`, `frontend/`
- **Rule:** The app and the frontend MUST NOT add a governance bypass or a second authorization, policy, row-filter or mask engine; that logic belongs to the access-control service and the gateway.
- **Why:** UI and SQL governance must converge on one decision, or the same user sees different rows in different places.
- **Check:** Test `backend/tests/unit/test_access_control_policy_store.py`; Review
- **Exceptions:** None.

### SEC-016 · Roles and members change through the policy store functions

- **Level:** MUST
- **Scope:** `backend/app/modules/access_control/`
- **Rule:** Access Control MUST create, change and remove roles and role members only through the policy store functions in `lakespace_meta`.
- **Why:** The functions check the caller's authority and keep the hierarchy consistent in one transaction.
- **Check:** Test `backend/tests/unit/test_access_control_policy_store.py`; CI `engine-stack`
- **Exceptions:** None.

### SEC-017 · Privileges, filters and masks change by SQL in the caller's session

- **Level:** MUST
- **Scope:** `backend/app/modules/access_control/`
- **Rule:** Changes to privileges, row filters and masks MUST be sent as `GRANT`/`REVOKE` and row access or masking policy statements in the caller's own gateway session.
- **Why:** The gateway then authorizes every change as the caller and records it like any other governed statement.
- **Check:** Test `backend/tests/integration/test_access_control_policy_store_stack.py`; CI `engine-stack`
- **Exceptions:** None.

### SEC-018 · Policy reads use the role-scoped store functions

- **Level:** MUST
- **Scope:** `backend/app/modules/access_control/`
- **Rule:** Policy store reads MUST use `policy_store_roles()` for an administrator and `policy_store_session_roles()` for anyone else (`backend/app/modules/access_control/policy_store.py`).
- **Why:** A non-administrator must see only the roles their session may see.
- **Check:** Test `backend/tests/unit/test_access_control_policy_store.py`
- **Exceptions:** None.

### SEC-019 · Unsupported managed governance fails closed

- **Level:** MUST
- **Scope:** `backend/app/modules/access_control/`, `backend/app/sql_frontend/`
- **Rule:** A managed governance form the gateway does not support MUST be refused with an explicit error instead of being approximated or passed through.
- **Why:** An approximated policy looks applied while it protects nothing.
- **Check:** Test `backend/tests/unit/test_access_control_policy_store.py`; Review
- **Exceptions:** None.

### SEC-020 · Every ML model path asks model_access

- **Level:** MUST
- **Scope:** `backend/app/modules/ml_engine/`, `backend/app/modules/ai_ml/`, `backend/app/modules/access_control/`
- **Rule:** Every ML path that lists, reads, scores, changes or deletes a model MUST ask `backend/app/modules/access_control/model_access.py` (ownership by the trainer, else `USAGE` from `policy_store_session_model_grants()`, metadata 0135).
- **Why:** Models are not engine objects, so the gateway grants nothing for them ([model grants](../architecture/native-engine/POLICY_STORE.md#model-grants-in-the-ml-api-0135)).
- **Check:** Test `backend/tests/unit/test_ml_model_access.py`
- **Exceptions:** None.

### SEC-021 · No model check outside model_access

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** Code MUST NOT add a model access check outside `model_access.py` or bypass it with a direct model registry read.
- **Why:** A second check drifts from the first, and a direct read skips it.
- **Check:** Test `backend/tests/unit/test_ml_model_access.py`; Review
- **Exceptions:** None.

### SEC-022 · Model access refuses on an unreadable store and audits refusals

- **Level:** MUST
- **Scope:** `backend/app/modules/access_control/`, `backend/app/modules/ml_engine/`
- **Rule:** Model access MUST answer HTTP 503 when the grant store cannot be read and MUST audit every refusal.
- **Why:** An unreadable store must not look like an empty grant list, and refusals are evidence of attempted access.
- **Check:** Test `backend/tests/unit/test_ml_model_access.py`
- **Exceptions:** None.

### SEC-023 · A policy change is applied only after the store refresh bound

- **Level:** MUST
- **Scope:** `backend/`, `engine/`
- **Rule:** Code that depends on a committed policy change being applied MUST wait for the gateway's policy store refresh bound (its maximum age) instead of assuming the change is immediate.
- **Why:** A gateway sees a committed change only when it next reads the store, every few seconds.
- **Check:** Test `backend/tests/integration/test_access_control_policy_store_stack.py`; Review
- **Exceptions:** None.

## Privileged identities

### SEC-024 · Caller credentials are never replaced by privileged ones

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** User-data access MUST NOT run with root, system, service, agent-owner or any more privileged credentials in place of the caller's own identity.
- **Why:** The privileged identity bypasses the caller's role, row filters and masks.
- **Check:** CI `backend-static`; Script `backend/scripts/check_user_data_system_access.py`; Review
- **Exceptions:** Explicitly authorized service-principal work under SEC-025.
- **Bad:** An agent tool calls `execute_system(` to read a table the caller asked about.

### SEC-025 · Service principals keep their own identity

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** Explicitly authorized service work, including existing scheduled work, MUST run as its own authorized principal and role and keep its own authorization and revalidation checks.
- **Why:** A service principal is governed like any caller; borrowing another identity hides who did what.
- **Check:** Test `backend/tests/integration/test_task_worker_owner_run_stack.py`; CI `engine-stack`
- **Exceptions:** None.

### SEC-026 · Control-plane privileges do not authorize user data

- **Level:** MUST NOT
- **Scope:** `backend/`, `engine/`
- **Rule:** Control-plane, bootstrap and health-check privileges MUST NOT authorize reads of user data.
- **Why:** Those logins exist to run the platform, not to read what users stored.
- **Check:** CI `backend-static`; Script `backend/scripts/check_user_data_system_access.py`; Review
- **Exceptions:** None.

### SEC-027 · ACCOUNTADMIN guards are preserved

- **Level:** MUST
- **Scope:** all
- **Rule:** `ACCOUNTADMIN` guards MUST be preserved in generic SQL, managed operations, services, bootstrap and the UI.
- **Why:** The account administrator is the last way to recover governance; losing it can lock the owner out.
- **Check:** Test `backend/tests/integration/test_metadata_admin_roles_any_case.py`; Review
- **Exceptions:** None.

### SEC-028 · ACCOUNTADMIN is never dropped, altered, renamed or revoked

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** Code MUST NOT drop, alter or rename the `ACCOUNTADMIN` role or revoke its privileges.
- **Why:** Same reason as SEC-027: the role must always exist with its full authority.
- **Check:** Test `backend/tests/integration/test_metadata_admin_roles_any_case.py`; Review
- **Exceptions:** None.

### SEC-029 · Role names are compared through app/common/roles.py

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** Role names MUST be compared only through `backend/app/common/roles.py` (`is_account_admin`, `is_security_admin`, `is_user_admin`, `is_any_role`), never with `==` or `in` on names as written.
- **Why:** A session folds its active role to lower case, so a literal comparison misses `accountadmin`.
- **Check:** Test `backend/tests/unit/test_admin_roles_any_case.py`
- **Exceptions:** None.
- **Good:** `if is_account_admin(ctx.active_role):`
- **Bad:** `if ctx.active_role == "ACCOUNTADMIN":`

### SEC-030 · Governed actions and refusals are audited, redacted

- **Level:** MUST
- **Scope:** `backend/`, `engine/`
- **Rule:** Role switches, policy administration, other governed actions and every denied execution MUST write an audit event whose fields are redacted of credentials and secret values.
- **Why:** Audit shows who changed or tried to reach governed data, and an audit log must not become a secret store.
- **Check:** Test `backend/tests/unit/test_audit_credential_redaction.py`; Test `backend/tests/unit/test_stage_audit.py`
- **Exceptions:** None.

## Secrets

### SEC-031 · Secrets use the existing encryption and resolution

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** Stored secrets MUST be encrypted with `backend/app/common/crypto.py` (Fernet, key from the `app_fernet_key` secret) and resolved through the existing secret references; code MUST NOT add another cipher or key.
- **Why:** One key and one resolver keep rotation, backup and audit in one place.
- **Check:** Test `backend/tests/unit/test_secret_references.py`; Test `backend/tests/unit/test_secret_keys_failclosed.py`
- **Exceptions:** The engine seals its own disk tiers and webhook URLs under SEC-038 and SEC-043.

### SEC-032 · Session passwords stay encrypted in Redis

- **Level:** MUST
- **Scope:** `backend/app/core/`, `backend/app/modules/auth/`
- **Rule:** A session password kept in Redis MUST be stored only in encrypted form (`encrypted_password` in `backend/app/core/redis.py`).
- **Why:** Redis holds sessions in its append-only file on disk and in backups.
- **Check:** Test `backend/tests/unit/test_session_without_password.py`; Review
- **Exceptions:** None.

### SEC-033 · Provider credentials use encrypted persistence

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** Credentials for supported providers (AI providers, MCP connectors, external catalogs) MUST be persisted encrypted, as in `lakespace_meta.config_ai_provider_credentials`.
- **Why:** A provider key in the clear in PostgreSQL is readable by anyone with a database dump.
- **Check:** Test `backend/tests/unit/test_ai_ml_provider_api_key.py`; Test `backend/tests/unit/test_mcp_connector_governance.py`
- **Exceptions:** None.

### SEC-034 · Stored secrets are never exposed

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** Stored secrets, control-plane credentials, raw provider secret payloads and credential-bearing execution state MUST NOT appear in responses, logs, diagnostics, frontend state, queues, artifacts or provider context.
- **Why:** Each of those places is read by more people or systems than the secret's owner.
- **Check:** Test `backend/tests/unit/test_credential_leaks.py`; Test `backend/tests/unit/test_http_exception_credential_leak.py`; Test `backend/tests/unit/test_explain_credential_leak.py`; CI `metadata-pg`
- **Exceptions:** None.

### SEC-035 · Credential entry is separate from secret readback

- **Level:** MUST
- **Scope:** `backend/`, `frontend/`
- **Rule:** A flow that lets a user enter a credential MUST be write-only and distinct from any readback, which returns at most the secret's name or presence.
- **Why:** An edit form that echoes the stored value turns every viewer of the form into a holder of the secret.
- **Check:** Test `backend/tests/unit/test_mcp_connector_governance.py`; Review
- **Exceptions:** None.

### SEC-036 · Plans carry no credentials

- **Level:** MUST NOT
- **Scope:** `backend/`, `engine/`
- **Rule:** Query plans, prepared statements and plan caches MUST NOT contain credentials or resolved secret values.
- **Why:** Plans are cached, logged and explained; a credential inside one leaks through all three.
- **Check:** Test `backend/tests/unit/test_explain_credential_leak.py`; Review
- **Exceptions:** None.

### SEC-037 · Stages are authorized before their secrets resolve

- **Level:** MUST
- **Scope:** `backend/`, `engine/`
- **Rule:** Access to a stage MUST be authorized for the caller before the stage's credentials or other secrets are resolved.
- **Why:** Resolving first hands a secret to code running for a caller who may be refused.
- **Check:** Test `backend/tests/unit/test_stage_registration_boundary.py`; Review
- **Exceptions:** None.

## Encryption at rest

The owner decided on 14 December 2026 that data on disk is encrypted. What
LakeSpace encrypts itself today: the gateway's metadata and data block disk
caches (AES-256-GCM under `gateway_cache_key`), notification webhook URLs
(under `gateway_notification_key`), stored credentials (Fernet under
`app_fernet_key`) and the archives its scripts write (AES-256-CBC, PBKDF2,
600000 iterations). What it does not encrypt itself: the PostgreSQL, Redis,
object store, engine state and sandbox volumes; SEC-044 covers those.

### SEC-038 · Engine disk tiers are sealed with AES-256-GCM

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-iceberg/`
- **Rule:** Every entry the gateway writes to a disk cache tier (`gateway_metadata_cache`, `gateway_data_cache`) MUST be sealed in `engine/crates/lakespace-iceberg/src/io_cache.rs` with AES-256-GCM, a random 96-bit nonce and the cache key as associated data, before it reaches disk.
- **Why:** The metadata tier holds manifest statistics and the data tier holds table blocks; both are user data.
- **Check:** CI `engine`; Test `engine/crates/lakespace-iceberg/src/io_cache.rs`
- **Exceptions:** None.
- **Source:** Owner, 14 Dec 2026 ([DATA_CACHE_DESIGN](../architecture/native-engine/DATA_CACHE_DESIGN.md)).

### SEC-039 · A new disk tier is sealed in the application

- **Level:** MUST
- **Scope:** `engine/`, `backend/`
- **Rule:** A new component that keeps table data, statistics or other user data on local disk MUST seal each entry in the application, as SEC-038 does, before its first write.
- **Why:** Encryption by the host volume alone does not protect an entry copied or read by another process on the same host.
- **Check:** Review
- **Exceptions:** Query spill under SEC-042.
- **Source:** Owner, 14 Dec 2026.

### SEC-040 · The disk tier key comes from a secret file and is never logged

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-iceberg/`, `deploy/production/`
- **Rule:** The disk tier key MUST come only from the file named by `LAKESPACE_CACHE_KEY_FILE` (the Compose secret `gateway_cache_key`, 64 hexadecimal digits) and MUST NOT be logged; without that file the gateway uses a random per-process key and empties the directory.
- **Why:** A logged key decrypts every cached entry, and a missing key must not leave old entries readable.
- **Check:** CI `engine`; Test `engine/crates/lakespace-iceberg/src/io_cache.rs`; CI `production-compose`
- **Exceptions:** None.
- **Source:** Owner, 14 Dec 2026.

### SEC-041 · Disk tier directories are private to the gateway user

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-iceberg/`, `deploy/production/`
- **Rule:** A disk tier directory MUST have mode 0700 and be owned by the gateway's non-root user.
- **Why:** Sealing protects content; the mode keeps other users on the host from reading or replacing entries.
- **Check:** CI `engine`; Review
- **Exceptions:** None.
- **Source:** Owner, 14 Dec 2026.

### SEC-042 · Query spill stays on the gateway's tmpfs

- **Level:** MUST
- **Scope:** `deploy/production/`, `engine/crates/lakespace-gateway/`
- **Rule:** Gateway spill files MUST go only to the gateway's `/tmp` tmpfs, sized at least `LAKESPACE_GATEWAY_POOL_SPILL_BYTES`, and never to a disk volume.
- **Why:** Spill holds intermediate query data unsealed; a memory-backed tmpfs keeps it off disk.
- **Check:** CI `production-compose`; Script `deploy/production/check-compose.py`
- **Exceptions:** None.

### SEC-043 · Webhook URLs are sealed before they are stored

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-gateway/`
- **Rule:** A notification webhook URL MUST be sealed in `engine/crates/lakespace-gateway/src/notifications.rs` with AES-256-GCM under the key from `LAKESPACE_NOTIFICATION_KEY_FILE`, with the integration id as associated data, before it is stored.
- **Why:** Webhook URLs often carry a token in their path or query.
- **Check:** CI `engine`; Test `engine/crates/lakespace-gateway/src/notifications.rs`
- **Exceptions:** None.

### SEC-044 · Volumes LakeSpace does not encrypt sit on encrypted storage

- **Level:** MUST
- **Scope:** `deploy/production/`
- **Rule:** A production deployment MUST place the `metadata_db`, `catalog_db`, `redis_data`, `object_store_data`, `engine_state` and `opensandbox_data` volumes on host storage encrypted at rest, because LakeSpace writes them unencrypted.
- **Why:** The owner decision covers all data on disk, and these volumes hold user data, credentials and sessions in the clear.
- **Check:** Review
- **Exceptions:** Disposable CI and development stacks.
- **Source:** Owner, 14 Dec 2026 (all data on disk encrypted) and 2 Jan 2027 (host encryption covers these volumes; server-side encryption in the object store was considered and dropped).

Encrypted host storage is how a production deployment meets encryption at
rest for these volumes, the lake in `object_store_data` included. The object
store does not encrypt objects itself, so there is no server-side encryption
key to keep or rotate.

### SEC-045 · Archives that scripts write are encrypted

- **Level:** MUST
- **Scope:** `deploy/production/`, `scripts/`
- **Rule:** A script that writes secrets or a volume to an archive MUST encrypt it (today AES-256-CBC with PBKDF2 and 600000 iterations, as `deploy/production/backup-secrets.sh` and `scripts/postgres-release-pg17.sh` do) and read it back before it reports success.
- **Why:** An archive leaves the host's encrypted storage, and an unreadable archive is no backup.
- **Check:** CI `production-compose`; Script `deploy/production/check-backup-secrets.sh`
- **Exceptions:** None.

## Sandboxes and ML

### SEC-046 · Sandboxed code receives no infrastructure credentials

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/notebooks/`, `backend/app/modules/agents/`, `docker/notebook-runtime/`, `deploy/production/`
- **Rule:** Notebook, Python and MCP execution MUST NOT receive infrastructure, provider or catalog credentials through code, environment, files or any other channel.
- **Why:** User code in a sandbox can read everything it is given; data reaches it through scoped data tokens instead.
- **Check:** Test `backend/tests/unit/test_notebook_opensandbox_adapter.py`; Test `backend/tests/unit/test_notebook_data_tokens.py`; CI `production-compose`
- **Exceptions:** None.

### SEC-047 · Sandboxes get no host mounts or Docker socket

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/notebooks/`, `docker/`, `deploy/production/`
- **Rule:** Notebook, Python and MCP sandboxes MUST NOT be given host mounts or the Docker socket.
- **Why:** Either one lets sandboxed code escape to the host.
- **Check:** Test `backend/tests/unit/test_notebook_opensandbox_adapter.py`; Review
- **Exceptions:** None.

### SEC-048 · Only the OpenSandbox controller holds Docker access

- **Level:** MUST NOT
- **Scope:** `deploy/production/`, `docker/`
- **Rule:** A service other than `lakespace-opensandbox` MUST NOT mount the Docker socket or otherwise hold Docker access.
- **Why:** Docker access is root on the host; one controller is the only place it is needed.
- **Check:** CI `production-compose`; Script `deploy/production/check-compose.py`
- **Exceptions:** None.

### SEC-049 · ML execution is isolated from the API

- **Level:** MUST
- **Scope:** `backend/app/modules/ml_engine/`, `backend/app/worker/`
- **Rule:** ML training and scoring MUST run in the ML worker workload, not in an HTTP API process.
- **Why:** Model code and heavy dependencies must not share memory or credentials with request handling.
- **Check:** Test `backend/tests/unit/test_ml_execution_hardening.py`; Review
- **Exceptions:** None.

### SEC-050 · ML artifact provenance is verified

- **Level:** MUST
- **Scope:** `backend/app/modules/ml_engine/`
- **Rule:** An ML model artifact MUST be checked against its recorded provenance (its `artifact_sha256` digest) before it is loaded or served.
- **Why:** A replaced artifact would run unreviewed code or give unreviewed predictions under a trusted name.
- **Check:** Test `backend/tests/unit/test_ml_artifact_upload.py`; Test `backend/tests/unit/test_ml_boundary_hardening.py`
- **Exceptions:** None.

### SEC-051 · Target isolation is not claimed without tests

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A report or document MUST NOT describe sandbox, ML or process isolation as complete unless tests that exercise that boundary passed on the delivered source.
- **Why:** A process split or a new service definition is not evidence that code is contained.
- **Check:** Review
- **Exceptions:** None.

## Validation

### SEC-052 · Policy acceptance comes from the real engine

- **Level:** MUST
- **Scope:** `backend/app/modules/access_control/`, `backend/app/modules/auth/`, `engine/crates/lakespace-policy/`
- **Rule:** A change to roles, sessions, the policy store or engine governance MUST pass CI `engine-policy-store` and CI `engine-stack` (which runs `backend/tests/integration/test_access_control_policy_store_stack.py`) before it is called accepted; unit mocks MUST NOT count as acceptance.
- **Why:** Only the gateway against real PostgreSQL shows what the policy store actually enforces.
- **Check:** CI `engine-policy-store`; CI `engine-stack`
- **Exceptions:** None.

### SEC-053 · Security changes test the cases they affect

- **Level:** MUST
- **Scope:** `backend/app/modules/access_control/`, `backend/app/modules/auth/`, `backend/app/core/`
- **Rule:** A change to roles, sessions, delegation, caches or policies MUST test each affected case among: assigned but inactive roles, missing or multiple roles, revoked assignments, session-version changes, unauthorized delegation, cache isolation, row filters, masking, `ACCOUNTADMIN` and policy store failure.
- **Why:** These are the cases where earlier security defects were found.
- **Check:** CI `backend-unit`; Review
- **Exceptions:** None.
