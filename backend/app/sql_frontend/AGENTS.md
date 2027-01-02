# SQL frontend guide

Scope: `backend/app/sql_frontend/`. The [rulebook](../../../docs/rules/README.md) is binding here: read it and the rules listed below before you change this code.

## What lives here

The app has no SQL grammar: its own parser, binder and planner were removed
on 7 December 2026. The LakeSpace engine parses, binds, plans and runs every
statement; its dialect is in `engine/crates/lakespace-sql` and documented
under `docs/architecture/native-engine/grammar/`
([architecture](../../../docs/arch-13-sql-frontend.md)).

`backend/app/sql_frontend/` holds the app-to-engine boundary and the shared
types around it:

| Path | What it is |
| --- | --- |
| `engine/` | The engine port (ADR-001, step S4): the `Engine` and `EngineSession` protocols in `port.py`, `LakeSpaceEngine` in `lakespace.py` over the Rust gateway client in `gateway.py`, signed identity assertions in `assertion.py` |
| `engine/selection.py` | `current_engine()`: builds the one `LakeSpaceEngine` for the process from its settings and raises `EngineConfigurationError` on an incomplete gateway configuration |
| `engine/syntax.py` | `syntax.analyze_*` (`analyze_expressions`, `analyze_joins`, `analyze_audit_text`): syntax-only analysis as the service principal `svc_syntax` (`LAKESPACE_SYNTAX_ANALYSIS_PRINCIPAL`), whose role holds no privilege |
| `engine/audit_text.py` | Literal-free audit text through `analyze_audit_text` |
| `analysis/effects.py` | `PlanEffects`: statement effects and confirmation policy |
| `binding/` | The column, table and type descriptions the engine returns |

Two ways to analyze a statement:

- `EngineSession.analyze`, on the caller's session: binds names, types and
  privileges against the catalog.
- `syntax.analyze_*`: syntax only, no catalog and no data, the same answer
  under any role.

See [STATEMENT_ANALYSIS.md](../../../docs/architecture/native-engine/STATEMENT_ANALYSIS.md).

## Rules for this scope

From [sql.md](../../../docs/rules/sql.md):
- `SQL-001` New syntax is an engine change
- `SQL-005` Unsupported SQL fails explicitly before planning
- `SQL-007` StarRocks exists only as an external catalog connector
- `SQL-008` The app has no SQL parser, tokenizer or rewrite
- `SQL-009` A refused statement is reported, not rerouted
- `SQL-010` User-data access goes through `current_engine()`
- `SQL-011` The engine port fails closed on incomplete configuration
- `SQL-012` Engine sessions open with the caller's own identity
- `SQL-013` Catalog-bound analysis uses the caller's session
- `SQL-014` Plans, analyses and results are credential-free
- `SQL-015` Stages and connections are authorized before a secret is resolved
- `SQL-016` Errors and audit text are redacted
- `SQL-017` Effects and destructive confirmations are declared explicitly
- `SQL-018` No implied rollback or atomicity
- `SQL-019` Tests that need the gateway's analysis carry `requires_gateway`

From [rust-engine.md](../../../docs/rules/rust-engine.md):
- `RST-001` Boundary changes are checked against ADR-001 and ADR-002
- `RST-002` The backend reaches the gateway only through the engine port
- `RST-003` The backend never opens engine storage for user data
- `RST-025` Engine behavior is proven on the engine built from this commit

From other areas that apply here:

[architecture.md](../../../docs/rules/architecture.md):
- `ARC-001` The Rust engine decides what SQL means
- `ARC-003` A missing engine answer becomes a gateway action

[one-source.md](../../../docs/rules/one-source.md):
- `ONE-001` Each concept has one owner
- `ONE-003` No parallel implementation of an owned concept
- `ONE-007` No fallback, shadow or dual-run path

## Commands

Run from `backend/`. The backend gates apply (unit with coverage, agent eval,
changed-file Ruff, full-application mypy); see the
[backend guide](../../AGENTS.md) for the full list.

```bash
# The guard that fails if an app module imports a SQL grammar again
uv run pytest tests/unit/test_app_parser_users.py

# requires_gateway tests: deselected unless LAKESPACE_GATEWAY_BIN points at a built gateway
# (tests/unit/conftest.py); CI job gateway-e2e runs them
LAKESPACE_GATEWAY_BIN="$PWD/../engine/target/debug/lakespace-gateway" uv run pytest tests/unit -m requires_gateway
```

## Related guides

- [Engine guide](../../../engine/AGENTS.md): where new syntax and analysis actions are added.
- [Backend guide](../../AGENTS.md): the app's domains and validation gates.
- [Access control guide](../modules/access_control/AGENTS.md): identity, roles and stage authorization.
