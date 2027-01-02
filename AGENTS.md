# LakeSpace engineering contract

LakeSpace shares governed data access across Console, LakeStudio, notebooks,
HTTP and MySQL clients. [README.md](README.md) describes the product and
[HOW_TO_RUN.md](HOW_TO_RUN.md) local operation.

## The rulebook is binding

Every engineering rule for this repository is in the rulebook,
[docs/rules/](docs/rules/README.md). Its rules apply to every change, made by
a person, a coding agent or a script.

1. **Read before you change anything.** Read
   [docs/rules/README.md](docs/rules/README.md), the rules with scope `all`
   ([architecture](docs/rules/architecture.md),
   [one source of truth](docs/rules/one-source.md),
   [security](docs/rules/security.md), [data safety](docs/rules/data-safety.md),
   [testing](docs/rules/testing.md), [workflow](docs/rules/workflow.md),
   [reporting](docs/rules/reporting.md), [rules](docs/rules/rules.md)), then
   the area files and scoped guides the task router below names for your
   paths (RUL-001).
2. **Rules are binding.** `MUST` and `MUST NOT` rules are required; a change
   that breaks one is not mergeable. A `SHOULD` rule may be departed from only
   with a written reason that names its ID in the pull request.
3. **Which rule wins.** An explicit instruction from the owner for the current
   task sets a rule aside for that task only; name the rule ID and quote the
   instruction in the pull request and report (RPT-008). Otherwise `MUST` wins
   over `SHOULD`, and the rule with the most specific scope wins. A narrower
   rule never weakens a wider `MUST` unless the wider rule's exceptions say
   so. The full order is in [README.md](docs/rules/README.md#which-rule-wins).
4. **Rules live only in the rulebook.** This file and the scoped guides point
   to rules by ID and never restate them (RUL-002). Change a rule only in a
   pull request that edits `docs/rules/` (RUL-004). When two rules conflict,
   stop, say so, and fix the rulebook in the same pull request (RUL-006).
5. **CI checks the rulebook.** The `rules-lint` job checks every rule's format,
   IDs, checks and links and that every guide names live rule IDs. The
   `single-engine-guard` job also runs the duplication guard
   (ONE-013).

The rules agents break most often, in one line each:

- One engine: the Rust engine decides what SQL means; the app and frontend
  never parse, plan or generate SQL (ARC-001, ARC-003). No Java (ARC-004).
- One implementation per concept: search for the owner first (ONE-002); never
  copy or run a second implementation (ONE-003, ONE-007); a move deletes the
  old code with parity tests in the same pull request (ONE-005, ONE-006).
- Features are on by default: no enable, experimental or opt-in switch
  (ARC-012).
- No destructive operation without the owner's explicit yes (DAT-001).
- Caller identity and one active role reach every data path; never substitute
  privileged credentials (SEC-003, SEC-024). Secrets never leave their owner
  (SEC-034).
- Every user-visible change updates its `/docs` page in the same change
  (DOC-001).
- Checks are never weakened to pass, and an unrun suite is not a pass
  (TST-005, TST-006).
- Benchmark once at the end of a batch of work (PRF-001); every performance
  pull request adds a history entry (PRF-010).
- Synchronize with `main` before every commit and push (GIT-006); merge only
  with every check green (GIT-012).
- Report at each milestone, in the owner's language, with verified and
  inferred kept apart (RPT-001, RPT-002, RPT-004).

## LakeSpace at a glance

One deployment is one Compose project
([`deploy/production/compose.yaml`](deploy/production/compose.yaml)); the
development stack runs the same processes ([Docker guide](docker/AGENTS.md)).

| Process | Code | What it does |
| --- | --- | --- |
| `lakespace-server` | `engine/crates/lakespace-server` | Public HTTP front door: app routes (the manifest `routes.json`) to web and query, everything else to the frontend |
| `lakespace-frontend` | `frontend/` | The React UI: Console, LakeStudio and `/docs`, served by nginx |
| `lakespace-web`, `lakespace-query` | `backend/app` (FastAPI) | API, assistant and LakeStudio (web); worksheet and query API (query) |
| `lakespace-proxy` | `backend/app/proxy` | MySQL-protocol endpoint for MySQL clients |
| `lakespace-scheduler`, `lakespace-*-worker` | `backend/app/scheduler`, `backend/app/worker --role …` | Schedules and long-running work: task, ml, notebook, automation, autopilot, maintenance, outbox |
| `lakespace-gateway` | `engine/` | The LakeSpace engine: Flight SQL (and Spark Connect) sessions, LakeSpace SQL, the policy store, DataFusion planning, Ballista workers, Iceberg reads and writes |
| `lakespace-metadata-db` | PostgreSQL 18 | Control metadata, users, roles and policies (`lakespace_control.lakespace_meta`) |
| `lakespace-redis` | Redis | Sessions, caches, wakeups |
| `lakespace-polaris`, `lakespace-catalog-db` | Apache Polaris | The Iceberg REST catalog and its database |
| `lakespace-lake` | S3-compatible object store | Table data, stages, workspace and model files |
| `lakespace-opensandbox` | OpenSandbox | Notebook, Python and MCP sandboxes |

The data path: the app opens one gateway session per caller with a signed
identity assertion (`backend/app/sql_frontend/engine/gateway.py`), as the
caller's principal and active role. The gateway parses and validates the
statement (`lakespace-sql`), authorizes it from the policy store
(`lakespace-policy`), plans it with DataFusion (Ballista for distributed
reads) and reads or commits Iceberg tables through Polaris with credentials
it vends per table. MySQL clients reach the same sessions through the proxy;
notebooks reach data through data tokens, never infrastructure credentials.
External catalogs (PostgreSQL, Snowflake, StarRocks) are connections a user
adds; StarRocks is never the engine (SQL-007).

Changing state lives in records, not in guides: the
[acceptance contract](docs/architecture/production-refactor/ACCEPTANCE.md),
[traceability](docs/architecture/production-refactor/TRACEABILITY.md), the
[delivery and QA backlog](docs/architecture/production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md),
[TASK_ENHANCEMENT.md](TASK_ENHANCEMENT.md) and the
[performance history](docs/architecture/native-engine/PERFORMANCE_HISTORY.md).

## Task router

Read every line that matches your change, even when the edited file is outside
the guide's directory.

| Change | Rules | Scoped guide |
| --- | --- | --- |
| Any change | [architecture](docs/rules/architecture.md), [one source](docs/rules/one-source.md), [security](docs/rules/security.md), [data safety](docs/rules/data-safety.md), [testing](docs/rules/testing.md), [workflow](docs/rules/workflow.md), [reporting](docs/rules/reporting.md) | This file |
| Rust engine workspace | [rust-engine](docs/rules/rust-engine.md), [sql](docs/rules/sql.md), [performance](docs/rules/performance.md) | [engine](engine/AGENTS.md) |
| LakeSpace SQL dialect, grammar, the app's engine port | [sql](docs/rules/sql.md) | [engine](engine/AGENTS.md), [SQL frontend](backend/app/sql_frontend/AGENTS.md) |
| Backend app, domain, repository, API or new capability | [backend](docs/rules/backend.md) | [backend](backend/AGENTS.md) |
| PG schema, metadata transactions, grants and RLS, imports, cutover | [data safety](docs/rules/data-safety.md) | [metadata](backend/metadata_migrations/AGENTS.md), [ownership inventory](docs/architecture/production-refactor/METADATA_OWNERSHIP.csv) |
| HTTP lifecycle, workers, scheduler, proxy process, admission, scaling | [backend](docs/rules/backend.md), [infrastructure](docs/rules/infrastructure.md) | [runtime](backend/app/worker/AGENTS.md), [Docker](docker/AGENTS.md) |
| Auth, roles, policy store, stages, filters and masks, user-data adapters, secrets, encryption | [security](docs/rules/security.md) | [access control](backend/app/modules/access_control/AGENTS.md) |
| Assistant loop, providers, consent, tools | [assistant](docs/rules/assistant.md) | [assistant](backend/app/modules/assistant/AGENTS.md) |
| LakeStudio agents, Missions, automations, resources, memory | [assistant](docs/rules/assistant.md) | [agents](backend/app/modules/agents/AGENTS.md) |
| Workspace files, versions, shares, object publication | [app domains](docs/rules/app-domains.md) | [workspaces](backend/app/modules/workspaces/AGENTS.md) |
| Notebook documents and runtime, OpenSandbox, data tokens | [app domains](docs/rules/app-domains.md), [security](docs/rules/security.md) | [notebooks](backend/app/modules/notebooks/AGENTS.md) |
| Query Autopilot recommendations and apply lifecycle | [app domains](docs/rules/app-domains.md) | [Autopilot](backend/app/modules/query_autopilot/AGENTS.md) |
| Native datasets, charts, dashboards, Dataviz | [app domains](docs/rules/app-domains.md) | [native visualization](backend/app/modules/viz/AGENTS.md) |
| Ontology domains, concepts, relations, metrics | [app domains](docs/rules/app-domains.md) | [ontology architecture](docs/arch-18-business-ontology.md) |
| Frontend routes, components, labels or layout | [frontend](docs/rules/frontend.md) | [frontend](frontend/AGENTS.md), [DESIGN.md](DESIGN.md) |
| User docs and `/docs`, engineering documents | [docs](docs/rules/docs.md) | [authoring guide](frontend/src/features/docs/content/AUTHORING.md) |
| Compose, bootstrap, images, running stacks, container test fixtures | [infrastructure](docs/rules/infrastructure.md) | [Docker](docker/AGENTS.md) |
| Benchmarks and performance work | [performance](docs/rules/performance.md) | [performance history](docs/architecture/native-engine/PERFORMANCE_HISTORY.md) |
| The rulebook, a guide or a CI guard | [rules](docs/rules/rules.md), [testing](docs/rules/testing.md) | [rulebook README](docs/rules/README.md) |

Which checks a change must pass is in TST-001 in
[testing.md](docs/rules/testing.md); [CI](.github/workflows/ci.yml) owns the
commands, pins and setup.

## Skills

Skills in `.agents/skills/` are advice on how to do the work; the rulebook
wins where they differ. Use only the relevant ones:

- [antislop core](.agents/skills/antislop/SKILL.md) plus `antislop-copywriting`
  for prose, `antislop-ui` for visuals, `antislop-human` for accessibility,
  `antislop-layoutmobile` for responsive layout, or `antislop-code` for
  comment hygiene.
- `lakespace-page-layout` for Console page layout ([frontend.md](docs/rules/frontend.md)).
- The Rust skills listed in [RUST_SKILLS.md](.agents/skills/RUST_SKILLS.md)
  for work in `engine/` (RST-026).

Within these packaged skills, `antislop.md` means the core file linked above
and `skills/antislop-*/` the matching folder under `.agents/skills/`.

## Keeping the guides

Each `AGENTS.md` has a `CLAUDE.md` beside it that imports it, so Claude Code
loads the same rules other agents read; edit the `AGENTS.md` (RUL-009). A
scoped guide holds its code map, the IDs of the rules for its scope, its
commands and related guides, and nothing binding of its own (RUL-002).
