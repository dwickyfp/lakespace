# LakeSpace rulebook

This folder holds every binding engineering rule for LakeSpace. It applies to
every contributor: people, coding agents and scripted changes. Read this page
and the area files your change touches **before** you edit anything.

The root [AGENTS.md](../../AGENTS.md) says when the rulebook applies and where
each area guide lives. Scoped `AGENTS.md` files describe their code and list
the rule IDs that apply there. They do not restate rules. When a guide and a
rule disagree, the rule wins and the guide is fixed in the same change.

## Levels

| Level | Meaning |
| --- | --- |
| `MUST` | Required. A change that breaks it is not mergeable. |
| `MUST NOT` | Forbidden. A change that does it is not mergeable. |
| `SHOULD` | The default. A change may depart from it only with a written reason in the pull request description that names the rule ID. |
| `SHOULD NOT` | Avoided by default, with the same written-reason exception. |

There is no `MAY`: anything a rule does not forbid is allowed.

## Which rule wins

1. An explicit instruction from the repository owner for the current task can
   set a rule aside for that task only. The pull request and the report name
   the rule ID and quote the instruction. A permanent change goes through
   [RUL-004](rules.md#rul-004--a-rule-changes-only-in-a-pull-request-that-edits-this-rulebook).
2. `MUST` and `MUST NOT` win over `SHOULD` and `SHOULD NOT`.
3. Between rules of the same level, the rule whose scope is more specific to
   the changed file wins (`backend/app/modules/notebooks/` over `backend/`
   over `all`).
4. A narrower rule may add requirements. It MUST NOT weaken a `MUST` or
   `MUST NOT` of a wider scope unless the wider rule's **Exceptions** field
   names that case.
5. Rules win over guide prose, and guides win over skills in
   `.agents/skills/`. Skills are advice for how to do the work.
6. When two rules still conflict, stop, ask the owner, and fix the rulebook in
   the same pull request as the work
   ([RUL-006](rules.md#rul-006--a-conflict-between-rules-is-reported-and-fixed-not-resolved-silently)).

## Areas

| Prefix | File | Covers |
| --- | --- | --- |
| `ARC` | [architecture.md](architecture.md) | One engine, component ownership, state owners, features on by default, naming |
| `ONE` | [one-source.md](one-source.md) | One implementation per concept: no code duality, parity when moving code, generated shared values |
| `RST` | [rust-engine.md](rust-engine.md) | The Rust engine workspace in `engine/` |
| `SQL` | [sql.md](sql.md) | The LakeSpace SQL dialect, its grammar and the app's engine port |
| `BE` | [backend.md](backend.md) | The FastAPI app, its domains, process roles, workers and the proxy |
| `AI` | [assistant.md](assistant.md) | The assistant loop, tools, consent and LakeStudio agents |
| `APP` | [app-domains.md](app-domains.md) | Workspaces, notebooks, Query Autopilot, visualization and ontology |
| `FE` | [frontend.md](frontend.md) | The React app, design system, layout and browser checks |
| `SEC` | [security.md](security.md) | Identity, roles, governance, secrets, encryption and sandboxes |
| `DAT` | [data-safety.md](data-safety.md) | Destructive operations, metadata migrations, effects and recovery |
| `INF` | [infrastructure.md](infrastructure.md) | Compose, images, running stacks and production deployment |
| `TST` | [testing.md](testing.md) | Validation gates, CI and evidence |
| `PRF` | [performance.md](performance.md) | Benchmarks, performance claims and the performance history |
| `DOC` | [docs.md](docs.md) | User docs in `/docs` and engineering documents |
| `GIT` | [workflow.md](workflow.md) | Branches, commits, pull requests and merging |
| `RPT` | [reporting.md](reporting.md) | How agents report progress and results |
| `RUL` | [rules.md](rules.md) | How rules are written, added, changed and retired |

## Rule format

Each area file starts with a `#` title and a short paragraph. Rules follow as
`###` headings in ascending ID order. Sections (`##`) may group rules inside a
file. Every rule uses exactly this shape:

```markdown
### ARC-001 · The Rust engine decides what SQL means

- **Level:** MUST
- **Scope:** `backend/`, `frontend/`
- **Rule:** Parsing, binding, planning and governance of SQL MUST happen in the engine.
- **Why:** Two engines drift, and users get different answers from different paths.
- **Check:** CI `single-engine-guard`; Review
- **Exceptions:** Benchmarks and the notebook runtime may use other engines as baselines.
- **Good:** The app calls the gateway action `CompileSemanticPlan`.
- **Bad:** The app builds SQL text from a semantic model in Python.
```

| Field | Required | Content |
| --- | --- | --- |
| Heading | Yes | `### <PREFIX>-<NNN> · <title>`: the prefix of the file, a three-digit number, a middle dot and a short title that states the rule |
| **Level** | Yes | One of `MUST`, `MUST NOT`, `SHOULD`, `SHOULD NOT` |
| **Scope** | Yes | `all`, or a comma-separated list of repository paths in backticks (directories end with `/`; a glob such as `**/*.rs` is allowed). Every path must exist |
| **Rule** | Yes | One sentence, ending with a full stop, that contains the level word in capitals. Concrete: name the file, function, command or value where one exists |
| **Why** | Yes | The reason, in one or two sentences |
| **Check** | Yes | How a breach is found, as `;`-separated items: ``CI `<job id>` `` (a job in `.github/workflows/`), ``Test `<path>` ``, ``Script `<path>` `` or `Review`. Every job and path must exist |
| **Exceptions** | Yes | The allowed cases, or `None.` |
| **Source** | No | Who decided it and when, for an owner decision (`Owner, 14 Dec 2026`) |
| **Good**, **Bad** | No | A short example of following and breaking the rule |
| **Status** | No | `retired: <reason>` for a rule that no longer applies. A retired rule keeps its heading and ID forever |

Longer examples or tables may follow the field list as ordinary Markdown, up to
the next heading.

## How the rulebook is checked

`python .github/scripts/rules_lint.py` checks the rulebook in CI (job
`rules-lint`). It fails when:

- a rule lacks a required field, uses an unknown level, or its rule sentence
  lacks the level word;
- an ID is duplicated, out of order, or has the wrong prefix for its file;
- a scope path, test, script or CI job it names does not exist;
- an `AGENTS.md`, `CLAUDE.md` or rule file names a rule ID that does not exist
  or is retired;
- a scoped `AGENTS.md` names no rule ID, or lacks its `CLAUDE.md` pair that
  imports it;
- a relative link in an `AGENTS.md` or a rule file points at a missing file
  or a missing heading of a rule file.

The duplication guard (`.github/scripts/duplication_guard.py`, in the CI job
`single-engine-guard`) backs [one-source.md](one-source.md): it fails when a
Python function body or a list of string values is copied into another file.

Run `python .github/scripts/rules_lint.py --summary` to print the rule count
per area and level.

## Reading order for a change

1. [AGENTS.md](../../AGENTS.md), this page and the rules with scope `all`:
   [architecture](architecture.md), [one source of truth](one-source.md),
   [security](security.md),
   [data safety](data-safety.md), [testing](testing.md),
   [workflow](workflow.md) and [reporting](reporting.md).
2. The area files for the paths you change, found through the task router in
   AGENTS.md.
3. The scoped `AGENTS.md` beside the code, for its map, entrypoints and
   commands.
