# Workspaces guide

Scope: `backend/app/modules/workspaces/`. The
[rulebook](../../../../docs/rules/README.md) is binding here: read it and the
rules listed below before you change this code.

## What lives here

Workspace ownership and shares, file metadata, file versions and the file
payloads in Workspace object storage. Metadata is in PostgreSQL
(`lakespace_meta`); payloads are objects. Notebook documents use this file
lifecycle.

| File | What it owns |
| --- | --- |
| `service.py` | `WorkspaceService`: files, metadata in PostgreSQL, payloads in object storage |
| `spaces.py` | The space service: personal and shared workspaces, access resolution (`for_entry`) |
| `metadata_service.py` | File commands with metadata in PostgreSQL |
| `metadata_files.py`, `metadata_sharing.py` | File entries and version receipts, ownership and shares, in the caller's PG transaction |
| `actor.py` | The acting session: revalidated caller identity for every operation |
| `object_reconciler.py` | Removes objects that no live file or version references |
| `storage_bootstrap.py`, `storage_errors.py` | Storage setup and error classification |
| `router.py`, `schemas.py` | The Workspace API |
| `studio_files.py`, `studio_files_router.py` | LakeStudio file access |

Personal namespaces are named after the person; shared namespaces are
`~ws/<id>`. File shares grant edit or view to assigned roles. The
[Workspace port record](../../../../docs/architecture/production-refactor/PG_WORKSPACES.md)
describes the PG ownership and permission contract.

## Rules for this scope

From [app-domains.md](../../../../docs/rules/app-domains.md):
- `APP-001` Workspaces is the only file writer
- `APP-002` Shared namespaces are not usernames
- `APP-003` Access is resolved through the owning space service
- `APP-004` A hidden workspace stays hidden
- `APP-005` File shares do not activate roles
- `APP-006` Workspace ownership grants no one else's data or runtime
- `APP-007` Only the owner manages a workspace's name and shares
- `APP-008` Sharing a file does not transfer ownership
- `APP-009` Audit names the acting person
- `APP-010` Revoked and stale sessions are refused at the authorization boundary
- `APP-011` Identifiers, owners and formats survive migration
- `APP-012` Versions are reserved with revision compare-and-swap
- `APP-013` Duplicate historical versions are kept and reported
- `APP-014` Metadata is published with immutable object receipts
- `APP-015` Uncertain publication goes through the recovery path
- `APP-016` No object is deleted after an uncertain commit until it is reconciled
- `APP-017` Subtree changes and share replacement are atomic in metadata
- `APP-018` Names and paths are matched literally
- `APP-019` Concurrent writes are tested for collisions, permissions and retention
- `APP-020` Object-store effects are tested through the service lifecycle
- `APP-021` File access never shows storage credentials or endpoints
- `APP-022` Workspace changes test the access and version cases they affect

From [security.md](../../../../docs/rules/security.md):
- `SEC-003` User data is authorized by principal, one active role and the policy store
- `SEC-034` Stored secrets are never exposed

From other areas that apply here:

[data-safety.md](../../../../docs/rules/data-safety.md):
- `DAT-024` Concurrent changes use constraints and revision CAS
- `DAT-026` A stale revision is never overwritten
- `DAT-030` Intent is persisted before an external effect
- `DAT-031` Unknown outcomes are verified, not replayed

## Commands

Run from `backend/`, after the backend CI gates:

```bash
uv run pytest tests/unit/test_workspace_service.py tests/unit/test_workspace_spaces.py tests/unit/test_workspace_file_versions.py tests/unit/test_workspace_object_reconciler.py
```

The real-PG workspace tests (`tests/integration/test_metadata_workspace*.py`)
run in CI job `metadata-pg` against a disposable PostgreSQL 18.

## Related guides

- [Backend](../../../AGENTS.md)
- [Metadata migrations](../../../metadata_migrations/AGENTS.md) for PG schema and transactions
- [Notebooks](../notebooks/AGENTS.md) for notebook content changes
- [Access control](../access_control/AGENTS.md)
- [Frontend](../../../../frontend/AGENTS.md) and the [docs authoring guide](../../../../frontend/src/features/docs/content/AUTHORING.md) for visible file actions, revisions, permissions or errors
