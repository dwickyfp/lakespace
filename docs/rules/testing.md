# Testing rules

These rules say which checks a change runs, what counts as a pass and how
evidence is recorded. [CI](../../.github/workflows/ci.yml) owns commands, pins
and setup; area files name their own gates (for example
[backend.md](backend.md), [frontend.md](frontend.md),
[rust-engine.md](rust-engine.md)). Focused tests never replace the
applicable suites.

## Choosing the checks

### TST-001 · A change runs every gate its paths require

- **Level:** MUST
- **Scope:** all
- **Rule:** Before commit and push, a change MUST pass every check the table below lists for each kind of path it touches, run on the final delivered source.
- **Why:** A check run on an earlier version of the change proves nothing about the delivered one.
- **Check:** CI `changes`; Review
- **Exceptions:** TST-008 covers checks that cannot run locally.

| Change | Required checks |
| --- | --- |
| Rulebook, `AGENTS.md`, engineering docs only | `python .github/scripts/rules_lint.py`, the diff, local links and source-backed claims; application suites are not required for prose alone |
| User docs | Run applicable examples live, the docs browser tests, view `/docs` ([docs.md](docs.md)) |
| Backend code | Unit and coverage, agent scorecard, changed-file Ruff, full-application mypy ([backend.md](backend.md)) |
| PG metadata, schema or import | Backend gates plus the real PG18 suites ([data-safety.md](data-safety.md)) |
| DB access, SQL, auth, storage or proxy | Backend gates plus the seeded real-engine integration suites |
| SQL grammar or generated parser | Pin and drift check, regenerated artifacts, SQL and consumer regressions ([sql.md](sql.md)) |
| Agent behavior | Backend gates plus affected `backend/tests/eval/` trajectories ([assistant.md](assistant.md)) |
| Security, policy store or engine governance | Backend checks plus CI "Engine policy store" and "Engine stack gates" ([security.md](security.md)) |
| Frontend code | The CI `frontend` job's steps ([frontend.md](frontend.md)) |
| Notebook runtime image | Image build and kernel tests, affected governed notebook flows |
| Runtime or deployment | Code checks, Compose validation, affected startup, readiness, shutdown and recovery checks ([infrastructure.md](infrastructure.md)) |
| Engine Rust code | `cargo fmt --check`, `cargo clippy -D warnings`, `cargo test`, `cargo deny` ([rust-engine.md](rust-engine.md)) |
| Single-engine rule, duplication or a new engine client | The single-engine and duplication guards and their tests, plus the engine owner's tests |

### TST-002 · Diagnose with focused checks, deliver with full ones

- **Level:** MUST
- **Scope:** all
- **Rule:** A contributor MUST use focused tests to find a problem and MUST then run the full applicable suites after the last edit.
- **Why:** Focused runs are fast but miss interactions the full suite catches.
- **Check:** Review
- **Exceptions:** None.

### TST-003 · Failure paths are tested, not only the happy path

- **Level:** MUST
- **Scope:** all
- **Rule:** A change MUST test invalid input, authorization refusal, dependency failure and concurrency wherever its code handles them.
- **Why:** Those paths are where data leaks and duplicate effects happen, and they are rarely exercised by hand.
- **Check:** Review
- **Exceptions:** None.

### TST-004 · Defects found are fixed and the affected checks rerun

- **Level:** MUST
- **Scope:** all
- **Rule:** A contributor MUST fix a defect a check finds within the change's scope and rerun every check the fix affects, or report the defect as open.
- **Why:** A known failure that is neither fixed nor reported reaches users.
- **Check:** Review
- **Exceptions:** None.

## What counts as a pass

### TST-005 · Checks are never weakened to pass

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A contributor MUST NOT disable, skip, mark as expected to fail or loosen a check or assertion to obtain a pass.
- **Why:** A weakened check hides the regression it was written to catch.
- **Check:** Review
- **Exceptions:** The owner explicitly approves removing a check that no longer tests real behavior, recorded in the pull request.

### TST-006 · Nothing collected is not a pass

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A contributor MUST NOT report a suite as passed when it collected no tests, skipped the relevant cases, lacked a prerequisite or ran under an owner waiver.
- **Why:** A suite that did not run cannot fail.
- **Check:** Review
- **Exceptions:** None.

### TST-007 · Results apply only to the source they ran on

- **Level:** MUST
- **Scope:** all
- **Rule:** A contributor MUST rerun affected checks whenever the delivered source, dependencies or configuration change after the last run, including after merging `main`.
- **Why:** A merge or a late edit can break what the earlier run passed.
- **Check:** Review
- **Exceptions:** Documentation-only edits after a code run need only the documentation checks.

### TST-008 · An unavailable required check blocks delivery

- **Level:** MUST
- **Scope:** all
- **Rule:** When a required check cannot run locally, the change MUST NOT be committed or pushed as complete unless the owner explicitly moved that check to CI for this change, and the contributor MUST then record the exception and follow the CI run to its outcome.
- **Why:** Skipping a gate because it is inconvenient ships untested code.
- **Check:** Review
- **Exceptions:** Pushing to a draft pull request so that CI runs the check is allowed, because a draft is not delivered as complete; the report names every check that ran only in CI.

### TST-009 · Cancelled or superseded runs are not passes

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A contributor MUST NOT count a cancelled, superseded or incomplete CI run as a pass.
- **Why:** The run did not finish, so it gave no verdict.
- **Check:** Review
- **Exceptions:** None.

### TST-010 · Guards have their own tests

- **Level:** MUST
- **Scope:** `.github/scripts/`
- **Rule:** Every guard script in `.github/scripts/` MUST have a `test_*.py` unit test that CI runs before the guard itself.
- **Why:** A broken guard passes everything silently.
- **Check:** CI `rules-lint`; CI `single-engine-guard`; CI `rebrand-guard`
- **Exceptions:** `changed-areas.sh`, which only classifies paths for CI.

## Evidence

### TST-011 · Kinds of evidence stay distinct

- **Level:** MUST
- **Scope:** all
- **Rule:** Reports and acceptance records MUST keep local, CI, governed-engine, live-AI and fault-injection evidence apart, and MUST record for each the commit, image and schema versions, topology, commands, results, skips and sanitized artifacts.
- **Why:** Evidence from one environment says nothing certain about another.
- **Check:** Review
- **Exceptions:** None.

### TST-012 · Failed attempts are kept

- **Level:** MUST
- **Scope:** all
- **Rule:** Acceptance evidence MUST retain earlier failed attempts, not only the final passing run.
- **Why:** Failures show flakiness and limits that a single good run hides.
- **Check:** Review
- **Exceptions:** None.

### TST-013 · Mocks do not replace live AI evidence

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** A contributor MUST NOT present mocked-provider results as live AI evidence, and live AI checks MUST keep every attempt and assert known data, output schemas and expected tool effects rather than prose matches.
- **Why:** A mock shows the code path works, not that a real model behaves as claimed.
- **Check:** Review
- **Exceptions:** None.

### TST-014 · Release acceptance follows the acceptance contract

- **Level:** MUST
- **Scope:** all
- **Rule:** A release claim MUST apply the release-specific load and embedding decisions in [ACCEPTANCE.md](../architecture/production-refactor/ACCEPTANCE.md) without weakening any other gate.
- **Why:** The contract is the owner's definition of done for a release.
- **Check:** Review
- **Exceptions:** None.

### TST-015 · Delivery records are updated with the result

- **Level:** MUST
- **Scope:** all
- **Rule:** A change that implements, activates or tests tracked work MUST update the matching records (listed below) with what was implemented, what is active, what was tested and what remains open.
- **Why:** The next contributor plans from those records, not from the pull request history.
- **Check:** Review
- **Exceptions:** None.

The records are [traceability](../architecture/production-refactor/TRACEABILITY.md),
the [delivery and QA backlog](../architecture/production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md)
and `TASK_ENHANCEMENT.md`.
