# Notebooks guide

Scope: `backend/app/modules/notebooks/`, and the kernel side in
`docker/notebook-runtime/lakespace_runtime/`. The
[rulebook](../../../../docs/rules/README.md) is binding here: read it and the
rules listed below before you change this code.

## What lives here

Governed Python and SQL notebooks stored as Workspace files, and their
OpenSandbox runtime. Architecture:
[arch-20](../../../../docs/arch-20-lakespace-notebook.md).

| File | What it owns |
| --- | --- |
| `document.py` | The `.ipynb` codec, validation and structural edits |
| `documents.py` | Notebook documents stored as Workspace files, with revisioned edits |
| `repository.py`, `metadata_repository.py` | Durable notebook metadata in PostgreSQL: lifecycle records, finished executions, package metadata |
| `packages.py`, `uploads.py` | Notebook packages and files, and checks on uploaded files |
| `legacy_notebooks.py` | Opens notebooks saved before the rename as LakeSpace notebooks |
| `router.py`, `schemas.py` | The notebook HTTP API |
| `runtime/state.py` | Live runtime state in Redis: sessions, queues, leases, running executions (`channel(notebook_id, username)`) |
| `runtime/service.py` | API-side runtime operations: record intent and wake the worker |
| `runtime/worker.py` | The runtime worker, which holds a runtime's lease |
| `runtime/provider.py`, `runtime/opensandbox_provider.py` | The sandbox provider seam and its OpenSandbox adapter |
| `runtime/kernel_calls.py` | The trusted code the worker runs in a kernel around user cells |
| `runtime/rpc.py` | Requests a kernel makes to LakeSpace while a cell runs (stages, PostgreSQL, Snowflake, large writes) |
| `runtime/events.py`, `runtime/outputs.py` | Bounded event streams served as SSE, and normalized cell outputs |

LakeSpace data reaches a kernel through the MySQL proxy with a notebook data
token (`backend/app/modules/access_control/data_tokens.py`, purpose
`notebook`), bound to the session and the runtime. Moving live runtime
authority from Redis to PostgreSQL is approved target work; until then the
Redis queues carry the work itself.

## Rules for this scope

From [app-domains.md](../../../../docs/rules/app-domains.md):
- `APP-001` Workspaces is the only file writer
- `APP-023` Notebook content is written only by WorkspaceService
- `APP-024` document.py and documents.py own the notebook format and edits
- `APP-025` Outputs are never saved into the .ipynb
- `APP-026` Notebook state is neither dual-written nor given a fallback
- `APP-027` The Redis notebook queues are authoritative
- `APP-028` Runtime state is keyed by notebook and person
- `APP-029` The lease holder is the only writer of runtime status and executions
- `APP-030` Notebooks are resolved through the space service
- `APP-031` Only the provider adapter imports the OpenSandbox SDK
- `APP-032` Runtime unit tests use a fake provider and fakeredis
- `APP-033` Kernel code is built in kernel_calls.py with quoted user text
- `APP-034` The data token reaches the kernel by one-time file handoff
- `APP-035` Notebook data goes through a bound notebook data token
- `APP-036` Writes the kernel cannot make are worker requests in rpc.py
- `APP-037` Runtime generations, claims and fencing are preserved
- `APP-038` Runtime changes test concurrency and loss
- `APP-039` Notebooks write only the lakespace key and engine

From [security.md](../../../../docs/rules/security.md):
- `SEC-046` Sandboxed code receives no infrastructure credentials
- `SEC-047` Sandboxes get no host mounts or Docker socket
- `SEC-048` Only the OpenSandbox controller holds Docker access
- `SEC-051` Target isolation is not claimed without tests

From other areas that apply here:

[one-source.md](../../../../docs/rules/one-source.md):
- `ONE-007` No fallback, shadow or dual-run path

[data-safety.md](../../../../docs/rules/data-safety.md):
- `DAT-009` No dual-write of metadata
- `DAT-031` Unknown outcomes are verified, not replayed

## Commands

Run from `backend/`:

```bash
uv run pytest tests/unit/test_notebook_runtime.py tests/unit/test_notebook_document.py tests/unit/test_notebook_data_tokens.py tests/unit/test_notebook_rpc.py tests/unit/test_notebook_route_identity.py tests/unit/test_legacy_notebooks.py
```

Kernel-side tests run in the image (CI job `notebook-runtime`), from the
repository root:

```bash
docker build -t lakespace-notebook-runtime:dev docker/notebook-runtime
docker run --rm --entrypoint python lakespace-notebook-runtime:dev -m pytest -q -p no:cacheprovider /opt/lakespace/tests
```

Live check against a running development stack: `backend/scripts/notebook_live_check.py`.

## Related guides

- [Backend](../../../AGENTS.md)
- [Workspaces](../workspaces/AGENTS.md) for file changes
- [Runtime](../../worker/AGENTS.md) for controller and process changes
- [Metadata migrations](../../../metadata_migrations/AGENTS.md) for PG ports
- [Access control](../access_control/AGENTS.md) for data tokens
- [Docker](../../../../docker/AGENTS.md) before any container command
