# Architecture 03: Backend Architecture

> FastAPI application structure and how the backend reaches data.

The backend's rules live in the [backend guide](../backend/AGENTS.md); the SQL
boundary is described in [Architecture 13](arch-13-sql-frontend.md). Runtime
and dependency truth is `backend/pyproject.toml` and `backend/uv.lock`.

---

## Layout

| Path | Owns |
|------|------|
| `backend/app/main.py` | The FastAPI application |
| `backend/app/core/` | Configuration (`config.py`), metadata database access (`metadata_db.py`), dependencies |
| `backend/app/modules/` | Feature domains: a router, a service and repositories per domain |
| `backend/app/sql_frontend/` | The Engine Port to the LakeSpace gateway and the shared statement types |
| `backend/app/proxy/` | The MySQL-protocol endpoint |
| `backend/app/scheduler/`, `backend/app/worker/` | Schedules and long-running work |
| `backend/app/storage/` | Secret-reference resolution (`secrets.py`) |
| `backend/app/observability/` | Prometheus instrumentation |
| `backend/metadata_migrations/` | The PostgreSQL metadata schema |

---

## Engine connection

LakeSpace has one engine, the Rust LakeSpace gateway:

- `app.sql_frontend.engine.current_engine()` builds the gateway engine at
  startup from `LAKESPACE_GATEWAY_LOCATION` (`grpc+tls://host:port`; plain
  `grpc://` only on loopback) and `LAKESPACE_GATEWAY_TLS_ROOT_CERTS`, and
  fails closed when the configuration or the assertion signing key is
  missing. Nothing falls back to another engine.
- Every user statement runs on the caller's own gateway session, opened with
  a signed identity assertion (principal, active role, security-context
  version), never a password
  ([identity assertion](architecture/native-engine/IDENTITY_ASSERTION.md)).
- The gateway analyzes each statement (`AnalyzeStatements`) for its kind and
  effects, which drive the destructive-action confirmation and the audit row,
  then runs it and enforces the policy store's privileges, row access and
  masking policies.
- LakeSpace's own control metadata is not in the engine: it lives in
  PostgreSQL (`lakespace_control.lakespace_meta`).
