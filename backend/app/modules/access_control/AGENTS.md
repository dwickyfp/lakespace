# Access control guide

Scope: `backend/app/modules/access_control/`, and also the role and auth gates
in `backend/app/core/`, `backend/app/modules/auth/`, stage access and every
user-data adapter, even though they live outside this directory. The
[rulebook](../../../../docs/rules/README.md) is binding here: read it and the
rules listed below before you change this code.

## What lives here

The PG user store in `lakespace_meta` authenticates principals and holds role
assignments and default roles
([user store](../../../../docs/architecture/native-engine/USER_STORE.md)). The
policy store in `lakespace_meta` holds roles, the role hierarchy, privileges,
and row access and masking policies, which the gateway enforces
([policy store](../../../../docs/architecture/native-engine/POLICY_STORE.md)).
This module is the app's client of both.

| File | What it owns |
| --- | --- |
| `security_context.py` | `SecurityContext`, the execution identity every user-data operation needs |
| `role_activation.py` | Single-role activation, its refusal and its result |
| `service.py`, `router.py`, `schemas.py` | The Access Control API on the policy store |
| `policy_store.py` | Reads of roles, privileges and impersonation (`policy_store_roles()`, `policy_store_session_roles()`, `policy_store_session_model_grants()`) |
| `model_access.py` | Who may see, use and manage an ML model (metadata 0135) |
| `governed_execution.py` | The fail-closed entry point for user-owned SQL execution |
| `run_delegation.py` | Signed grants that let a scheduled run act as its owner on the gateway |
| `data_tokens.py` | Session-bound data tokens: short-lived proxy passwords, used by notebooks |
| `row_conditions.py` | The row conditions the Access Control page writes |
| `business_policy.py` | Decision approval rules layered after data authorization and tool consent |
| `preview.py` | A bounded policy preview read as the signed-in person |
| `passed_checks.py` | Shares one run between identical concurrent access checks |
| `metadata_repository.py` | Access-control configuration in PostgreSQL |

Outside this directory:

| Path | What it owns |
| --- | --- |
| `backend/app/modules/auth/user_store.py` | `LakeSpaceUserRepository`: users, password hashes and password history |
| `backend/app/modules/auth/session_roles.py` | `role_change`, which advances the context version of sessions that lose a role |
| `backend/app/modules/auth/session_role_fences.py` | Applies the fences that `change_role_grant` records in `lakespace_session_role_fences` (metadata 0137) for a `REVOKE ROLE` run in SQL |
| `backend/app/common/roles.py` | Case-insensitive role-name checks (`is_account_admin`, `is_security_admin`, `is_user_admin`, `is_any_role`) |

A session folds its active role to lower case. A committed policy change
reaches a gateway when it next reads the store, every few seconds, bounded by
its maximum age.

## Rules for this scope

From [security.md](../../../../docs/rules/security.md):
- `SEC-001` One user store authenticates users
- `SEC-002` Role assignments and defaults live in the user store
- `SEC-003` User data is authorized by principal, one active role and the policy store
- `SEC-004` Assigned, default and active roles stay distinct
- `SEC-005` A role is never chosen by list order or by activating all
- `SEC-006` Role activation validates before it changes the session
- `SEC-007` Sessions start from the explicit default role
- `SEC-008` Ambiguous or stale identity fails closed
- `SEC-009` Caller identity propagates through every path
- `SEC-010` Delegated state is revalidated at checkpoints
- `SEC-011` Caches keep the security partition
- `SEC-012` Taking a role away runs inside role_change
- `SEC-013` A store path that takes a role away writes a session role fence
- `SEC-014` Passwords are written only through LakeSpaceUserRepository
- `SEC-015` The gateway is the only authorization engine
- `SEC-016` Roles and members change through the policy store functions
- `SEC-017` Privileges, filters and masks change by SQL in the caller's session
- `SEC-018` Policy reads use the role-scoped store functions
- `SEC-019` Unsupported managed governance fails closed
- `SEC-020` Every ML model path asks model_access
- `SEC-021` No model check outside model_access
- `SEC-022` Model access refuses on an unreadable store and audits refusals
- `SEC-023` A policy change is applied only after the store refresh bound
- `SEC-024` Caller credentials are never replaced by privileged ones
- `SEC-025` Service principals keep their own identity
- `SEC-026` Control-plane privileges do not authorize user data
- `SEC-027` ACCOUNTADMIN guards are preserved
- `SEC-028` ACCOUNTADMIN is never dropped, altered, renamed or revoked
- `SEC-029` Role names are compared through app/common/roles.py
- `SEC-030` Governed actions and refusals are audited, redacted
- `SEC-034` Stored secrets are never exposed
- `SEC-037` Stages are authorized before their secrets resolve
- `SEC-052` Policy acceptance comes from the real engine
- `SEC-053` Security changes test the cases they affect

From other areas that apply here:

[architecture.md](../../../../docs/rules/architecture.md):
- `ARC-001` The Rust engine decides what SQL means

[one-source.md](../../../../docs/rules/one-source.md):
- `ONE-001` Each concept has one owner

[data-safety.md](../../../../docs/rules/data-safety.md):
- `DAT-020` Workload logins have explicit grants and forced RLS
- `DAT-022` RLS does not replace the gateway's policy checks

[testing.md](../../../../docs/rules/testing.md):
- `TST-006` Nothing collected is not a pass

## Commands

Run from `backend/`, after the backend CI gates:

```bash
uv run pytest tests/unit/test_access_control_policy_store.py tests/unit/test_query_active_role.py tests/unit/test_active_role_gate.py tests/unit/test_shared_agent_rbac.py
uv run pytest tests/unit/test_admin_roles_any_case.py tests/unit/test_session_role_changes.py tests/unit/test_session_role_fences.py tests/unit/test_password_history.py tests/unit/test_ml_model_access.py
uv run pytest tests/eval/test_security_context_boundary.py
uv run python scripts/check_user_data_system_access.py
```

Real-engine acceptance runs in CI: the "Engine policy store (PostgreSQL 18)"
job (`engine-policy-store`) and the "Engine stack gates" job
(`engine-stack`), which runs
`tests/integration/test_access_control_policy_store_stack.py` against the
gateway.

## Related guides

- [Backend](../../../AGENTS.md)
- [SQL frontend](../../sql_frontend/AGENTS.md) for managed SQL
- [Metadata migrations](../../../metadata_migrations/AGENTS.md) for policy store schema changes
- [Notebooks](../notebooks/AGENTS.md) for data tokens in the runtime
