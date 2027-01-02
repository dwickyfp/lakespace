# Rust engine rules

These rules govern the Rust engine workspace in `engine/`: the
`lakespace-gateway` binary and the crates it is built from, which parse, plan,
govern and run every query. The [engine guide](../../engine/AGENTS.md) maps the
crates and lists the commands. The LakeSpace SQL dialect that the
`lakespace-sql` crate implements has its own rules in [sql.md](sql.md).

## Boundaries

### RST-001 · Boundary changes are checked against ADR-001 and ADR-002

- **Level:** MUST
- **Scope:** `engine/`, `backend/app/sql_frontend/engine/`
- **Rule:** A change to the engine's crate boundaries, its process roles or the backend-to-gateway boundary MUST be checked against [ADR-001](../architecture/native-engine/ADR-001-engine-strategy.md) and [ADR-002](../architecture/native-engine/ADR-002-lakespace-sql-dialect.md) before it is made.
- **Why:** The two ADRs record why the engine is split the way it is; a boundary moved without them reopens settled decisions silently.
- **Check:** Review
- **Exceptions:** None.

### RST-002 · The backend reaches the gateway only through the engine port

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** The backend MUST reach the gateway only through `backend/app/sql_frontend/engine/`, over Flight SQL with signed identity assertions.
- **Why:** One port keeps identity, governance and error handling in one place for every caller.
- **Check:** Review
- **Exceptions:** None.
- **Good:** A service calls `current_engine()` and opens a session as the caller.
- **Bad:** A module opens its own `pyarrow.flight` client to the gateway address.

### RST-003 · The backend never opens engine storage for user data

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** The backend MUST NOT open the engine database, the Polaris catalog or the lake object store to read or write user data.
- **Why:** Only the gateway applies the policy store; a direct read skips privileges, row filters and masks.
- **Check:** Test `backend/tests/unit/test_no_starrocks_access.py`; Review
- **Exceptions:** None.

## Engine database migrations

### RST-004 · An applied engine migration is never edited

- **Level:** MUST NOT
- **Scope:** `engine/crates/lakespace-gateway/migrations/`, `engine/crates/lakespace-iceberg-write/migrations/`
- **Rule:** An engine database migration under `engine/crates/*/migrations/` that has been merged MUST NOT be edited, renamed or deleted; a fix is a new migration.
- **Why:** Installed engine databases record each applied migration by name in `lakespace_engine.schema_migrations` and never rerun it, so an edit reaches only fresh installs and splits deployments.
- **Check:** Test `engine/crates/lakespace-gateway/tests/it/migrations.rs`; Review
- **Exceptions:** None.

### RST-005 · A new engine migration takes the next number

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-gateway/migrations/`, `engine/crates/lakespace-gateway/src/lib.rs`
- **Rule:** A new engine migration MUST go in `engine/crates/lakespace-gateway/migrations/` with the next free four-digit number across `engine/crates/*/migrations/`, and be added to `MIGRATIONS` in `engine/crates/lakespace-gateway/src/lib.rs`.
- **Why:** The engine bootstraps (`docker/lakespace-engine/bootstrap.py`, and `engine/catalog-stack/bootstrap.sh` for the test stack) apply every listed migration as the owner, and the gateway refuses a schema with migrations it does not know.
- **Check:** Test `engine/crates/lakespace-gateway/tests/it/migrations.rs`
- **Exceptions:** None.
- **Good:** `0049_<name>.sql` after `0048_email_notifications.sql`, listed last in `MIGRATIONS`.

## Rust code and dependencies

### RST-006 · Engine code is safe Rust

- **Level:** MUST NOT
- **Scope:** `engine/`
- **Rule:** Engine crates MUST NOT contain `unsafe` code: the workspace lint `unsafe_code = "forbid"` in `engine/Cargo.toml` stays, and every crate's `Cargo.toml` keeps `[lints] workspace = true`.
- **Why:** The product decision is to build core components in safe Rust; the forbid lint makes a breach fail the build instead of relying on review.
- **Check:** CI `engine`; Review
- **Exceptions:** None. Removing the lint is a rulebook change.
- **Bad:** Adding `#![allow(unsafe_code)]` to a crate root, or a crate without `[lints] workspace = true`.

### RST-007 · No fork of the upstream engine crates

- **Level:** MUST NOT
- **Scope:** `engine/`
- **Rule:** The engine MUST NOT depend on a fork, patched copy or vendored copy of `sqlparser`, DataFusion, Ballista or iceberg-rust.
- **Why:** A fork has to be rebased by hand on every upstream release and hides which behavior is upstream.
- **Check:** CI `engine`; Review
- **Exceptions:** None.
- **Bad:** A `[patch.crates-io]` entry for `datafusion`, or a `vendor/iceberg` directory.

### RST-008 · Upstream engine crates are pinned exactly

- **Level:** MUST
- **Scope:** `engine/Cargo.toml`
- **Rule:** `sqlparser`, the DataFusion crates, the Ballista crates and the iceberg-rust crates MUST be pinned exactly in `engine/Cargo.toml`, as an `=` version or a git `rev`.
- **Why:** A range lets the lockfile move under the parser corpus and the validator, which are only valid for one upstream version.
- **Check:** Test `engine/crates/lakespace-sql/tests/it/corpus.rs`; Review
- **Exceptions:** None.
- **Good:** `datafusion = { version = "=56.1.0", ... }`; `iceberg = { git = "...", rev = "222ce2cc..." }`.
- **Bad:** `sqlparser = "0.63"`.

### RST-009 · An upstream engine crate upgrade is its own pull request

- **Level:** MUST
- **Scope:** `engine/Cargo.toml`, `engine/Cargo.lock`
- **Rule:** An upgrade of `sqlparser`, DataFusion, Ballista or iceberg-rust MUST be its own pull request, with no unrelated feature or fix in it.
- **Why:** Upgrade regressions are found by diffing corpus and test output, which only works when nothing else changed.
- **Check:** Review
- **Exceptions:** Code changes the upgrade itself forces to compile or to keep tests passing belong in the same pull request.

### RST-010 · An upgrade reruns the parser corpus and the validator inventory

- **Level:** MUST
- **Scope:** `engine/`
- **Rule:** An upgrade of `sqlparser`, DataFusion, Ballista or iceberg-rust MUST rerun the parser corpus (`cargo test -p lakespace-sql --test it corpus::`) and the validator inventory tests as a blocking gate before merge.
- **Why:** The admission validator is only proven against the AST of the pinned parser; a new variant or field must be classified before it reaches users (NSQL-PARSE-004).
- **Check:** CI `engine`; Test `engine/crates/lakespace-sql/tests/it/corpus.rs`
- **Exceptions:** None.

### RST-011 · The golden corpus is regenerated only after review

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-sql/`
- **Rule:** The golden parser corpus MUST be regenerated only after the new parser output is reviewed, with `LAKESPACE_UPDATE_GOLDEN=1 cargo test -p lakespace-sql --test it corpus::`, in the same change that sets `PINNED_SQLPARSER` in `tests/it/corpus.rs` to the new version.
- **Why:** Regenerating first turns every parser change into an accepted expectation without anyone reading it.
- **Check:** Test `engine/crates/lakespace-sql/tests/it/corpus.rs`; Review
- **Exceptions:** None.

### RST-012 · The admission validator destructures without `..`

- **Level:** MUST NOT
- **Scope:** `engine/crates/lakespace-sql/src/validate.rs`
- **Rule:** The admission validator MUST NOT use `..` or a passing wildcard arm when it destructures an allowed upstream struct or enum; each new field or variant is classified as handled, rewritten or rejected.
- **Why:** An exhaustive match makes an upstream addition fail to compile until someone decides what it means; `..` lets it through unchecked.
- **Check:** CI `engine`; Review
- **Exceptions:** A wildcard arm that rejects the statement is allowed; a wildcard arm that accepts is not.
- **Good:** `Statement::Query(q) => ...` with every `Query` field named and each set field checked.
- **Bad:** `Query { body, .. } => validate_body(body)`.

### RST-013 · Conformance IDs are marked only for what passes

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-sql/conformance/registry.tsv`
- **Rule:** A conformance ID in `crates/lakespace-sql/conformance/registry.tsv` MUST be marked `pass` only when its whole case passes, and `frontend` when only the parser and validator half passes.
- **Why:** The registry is the engine's support claim; a `pass` for half a case tells users a feature works when it does not run.
- **Check:** CI `engine`; Test `engine/crates/lakespace-sql/tests/it/conformance_registry.rs`
- **Exceptions:** None.

### RST-014 · The debug profile stays lean

- **Level:** MUST
- **Scope:** `engine/Cargo.toml`
- **Rule:** The `[profile.dev]` in `engine/Cargo.toml` MUST keep `debug = "line-tables-only"` for workspace crates and `debug = false` for dependencies.
- **Why:** Full debug info multiplies the size of every test binary and fills developer disks and CI caches.
- **Check:** Review
- **Exceptions:** None.

### RST-015 · Release builds only when measuring

- **Level:** MUST NOT
- **Scope:** `engine/`
- **Rule:** Engine checks and tests MUST NOT be built with `--release` unless the run measures performance.
- **Why:** A release build with thin LTO takes many times longer and proves nothing a debug build does not, except speed.
- **Check:** Review
- **Exceptions:** Building a release image or binary to ship or to run a production-shaped stack (for example CI `production-full-stack`).

### RST-016 · One integration-test binary per crate

- **Level:** MUST
- **Scope:** `engine/crates/`
- **Rule:** An engine crate MUST have at most one integration-test binary, `tests/it/main.rs` with one module per area, declared with `autotests = false` and one `[[test]] name = "it"`.
- **Why:** Each extra `tests/*.rs` binary links the whole stack again, about 350 MB per binary.
- **Check:** Script `engine/scripts/check-test-layout.sh`; CI `engine`
- **Exceptions:** A crate with a single `tests/<name>.rs` file and no other test file already has one binary.
- **Good:** `cargo test -p lakespace-sql --test it corpus::` selects one module.
- **Bad:** Adding `tests/new_area.rs` beside `tests/it/`.

## Iceberg writes

### RST-017 · Iceberg writes are LakeSpace code on public iceberg-rust types

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-iceberg-write/`
- **Rule:** Iceberg write paths MUST be implemented in `lakespace-iceberg-write` on public iceberg-rust core types, without waiting on an upstream contribution and without a vendored fork.
- **Why:** The write protocol (intents, markers, reconciliation) is LakeSpace's own contract and must not depend on upstream release timing.
- **Check:** Review
- **Exceptions:** None.

### RST-018 · Every Iceberg commit persists its intent first

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-iceberg-write/`, `engine/crates/lakespace-gateway/`
- **Rule:** Every Iceberg commit MUST persist its write intent before it writes to the catalog.
- **Why:** Without a durable intent, a crash between writing files and committing leaves work nobody can find or reconcile.
- **Check:** CI `engine`; CI `engine-stack`; Test `engine/crates/lakespace-iceberg-write/tests/it/intent_pg.rs`
- **Exceptions:** None.

### RST-019 · Every Iceberg commit carries the transaction marker

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-iceberg-write/`
- **Rule:** Every Iceberg commit MUST carry the LakeSpace transaction marker (the transaction id) in its snapshot summary.
- **Why:** The marker is how reconciliation tells whether a given intent's commit landed.
- **Check:** CI `engine`; CI `engine-stack`
- **Exceptions:** None.

### RST-020 · Every Iceberg commit requires `main` at its parent

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-iceberg-write/`
- **Rule:** Every Iceberg commit MUST require the table's `main` ref to still point at the commit's parent snapshot.
- **Why:** Without that requirement a concurrent writer's snapshot is silently overwritten.
- **Check:** CI `engine`; Test `engine/crates/lakespace-iceberg-write/tests/it/conflicts.rs`
- **Exceptions:** None.

### RST-021 · An unknown commit outcome is reconciled, never retried blindly

- **Level:** MUST NOT
- **Scope:** `engine/crates/lakespace-iceberg-write/`, `engine/crates/lakespace-gateway/`
- **Rule:** When an Iceberg commit's outcome is unknown, the engine MUST NOT retry it before reconciling the outcome from the table's snapshots and the transaction marker.
- **Why:** A blind retry of a commit that already landed writes the rows twice.
- **Check:** CI `engine-stack`; Review
- **Exceptions:** None.

## Credentials and correctness

### RST-022 · Plans carry storage profile names only

- **Level:** MUST
- **Scope:** `engine/crates/`
- **Rule:** Physical plans and task messages MUST carry storage profile names only, and each process MUST resolve credentials from its own profiles.
- **Why:** Plans are serialized across processes and into logs; a credential in a plan leaks to every executor and record.
- **Check:** Test `engine/crates/lakespace-iceberg/tests/it/g2_lite.rs`; Review
- **Exceptions:** None.

### RST-023 · Tests prove no secret reaches a serialized plan

- **Level:** MUST
- **Scope:** `engine/crates/`
- **Rule:** A change to plan or task serialization MUST keep a test that serializes plans with canary credentials and fails if any canary appears in the bytes.
- **Why:** Credential leaks through new plan fields are invisible in review and only a byte search catches them.
- **Check:** Test `engine/crates/lakespace-iceberg/tests/it/g2_lite.rs`
- **Exceptions:** None.

### RST-024 · Scan and write changes rerun the Iceberg Java oracle and stack gates

- **Level:** MUST
- **Scope:** `engine/crates/lakespace-iceberg/`, `engine/crates/lakespace-iceberg-write/`
- **Rule:** A change to Iceberg scans or writes MUST rerun the Iceberg Java 1.12 fixtures (`engine/fixtures/`) and the stack gates (`cargo test -- --ignored`).
- **Why:** Iceberg Java is the reference reader and writer; only the fixtures prove other Iceberg clients read what LakeSpace wrote and the other way round.
- **Check:** CI `engine-stack`
- **Exceptions:** None.

### RST-025 · Engine behavior is proven on the engine built from this commit

- **Level:** MUST
- **Scope:** all
- **Rule:** A claim about engine behavior MUST be verified against the engine built from the same commit and its tests; newer upstream behavior or another database is not evidence.
- **Why:** LakeSpace pins and wraps its upstream crates, so upstream documentation or another engine's answer often differs from what LakeSpace runs.
- **Check:** CI `engine`; CI `engine-stack`; Review
- **Exceptions:** None.
- **Bad:** Documenting a function as supported because DataFusion's latest release has it.

## Working practice

### RST-026 · Engine rules win over the Rust skills

- **Level:** MUST
- **Scope:** `engine/`
- **Rule:** Where a Rust skill listed in `.agents/skills/RUST_SKILLS.md` (including `unsafe-checker` for `unsafe` and FFI review) differs from an engine rule, the engine rule MUST be followed.
- **Why:** The skills are generic Rust advice copied from upstream; exact pins, no forks, one test binary and the validation commands are LakeSpace contracts.
- **Check:** Review
- **Exceptions:** None.

### RST-027 · Engine changes pass fmt, clippy, tests and deny

- **Level:** MUST
- **Scope:** `engine/`
- **Rule:** Every change in `engine/` MUST pass `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings`, `cargo test --workspace --locked` and `cargo deny --locked check`, run in `engine/`.
- **Why:** These are the engine's merge gates in CI; a local pass on a subset hides warnings and license or advisory failures.
- **Check:** CI `engine`; CI `engine-fmt`
- **Exceptions:** A stacked pull request that does not target `main` runs only CI `engine-fmt`; the full gate runs once it targets `main`.
