# Workflow rules

These rules cover how a change moves from the checkout to `main`: inspecting
the working tree, branches, commits, synchronizing with `main`, pull requests
and merging. Checks are in [testing.md](testing.md) and reports in
[reporting.md](reporting.md).

## Before editing

### GIT-001 · Inspect the checkout before editing

- **Level:** MUST
- **Scope:** all
- **Rule:** Before editing, a contributor MUST inspect the active checkout, its branch, its staged, unstaged and untracked changes and the relevant running services, and MUST identify concurrent work.
- **Why:** Other people and agents work in the same repository; editing blind overwrites their work.
- **Check:** Review
- **Exceptions:** None.

### GIT-002 · Continued work keeps its earlier goal

- **Level:** MUST
- **Scope:** all
- **Rule:** When a task continues an earlier session, the contributor MUST keep that session's goal, constraints and acceptance criteria unless the owner changes them.
- **Why:** A new session that restarts from its own reading of the task undoes decisions already made.
- **Check:** Review
- **Exceptions:** None.

### GIT-003 · Only the owned goal is committed

- **Level:** MUST
- **Scope:** all
- **Rule:** A contributor MUST commit only the changes that belong to the task's goal and MUST leave unrelated staged, unstaged and untracked changes as they were.
- **Why:** Sweeping other work into a commit ships it unreviewed or loses it in a revert.
- **Check:** Review
- **Exceptions:** None.

## Branches and commits

### GIT-004 · Branches are named feat/<goal>

- **Level:** MUST
- **Scope:** all
- **Rule:** A new branch MUST be named `feat/<goal>` with a short lowercase kebab-case goal and MUST NOT contain `codex`.
- **Why:** Predictable names show what a branch is for and let scripts find feature branches.
- **Check:** Review
- **Exceptions:** A branch that the agent platform assigns to the session (for example `claude/...`).

### GIT-005 · No automatic worktree

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A contributor MUST NOT create a git worktree unless the task needs one, and before creating one MUST record the original checkout and its active branch as the delivery target and inspect `git worktree list`.
- **Why:** Stray worktrees hold stale code that local processes may end up running.
- **Check:** Review
- **Exceptions:** None.

### GIT-006 · Synchronize with main before every commit and push

- **Level:** MUST
- **Scope:** all
- **Rule:** Before every commit and again before push, a contributor MUST fetch `main`, integrate any missing commits without discarding concurrent work, resolve conflicts and rerun the checks the integration affects.
- **Why:** A change tested against an old `main` can break the new one.
- **Check:** Review
- **Exceptions:** None.

### GIT-007 · Every commit runs CI

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A commit message MUST NOT contain a marker that skips CI, such as `[skip ci]`, `[ci skip]`, `[no ci]` or `[skip actions]`.
- **Why:** A commit that skipped CI reaches `main` without a verdict.
- **Check:** CI `single-engine-guard`
- **Exceptions:** None.

### GIT-008 · Commit and push once checks pass

- **Level:** MUST
- **Scope:** all
- **Rule:** After the applicable checks pass, the contributor MUST commit and push, setting the upstream on the first push.
- **Why:** Work that stays local is lost when the session or machine goes away.
- **Check:** Review
- **Exceptions:** The owner asks to hold the change locally.

### GIT-009 · Published history is not rewritten

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A contributor MUST NOT force-push `main` or another person's branch, or rebase commits that others have pulled.
- **Why:** Rewritten history loses other people's commits and breaks their checkouts.
- **Check:** Review
- **Exceptions:** `git push --force-with-lease` on the contributor's own branch whose pull request has not merged, when its history holds only that contributor's work.

## Pull requests

### GIT-010 · A pull request has one goal

- **Level:** SHOULD
- **Scope:** all
- **Rule:** A pull request SHOULD carry one goal, small enough to review as a whole.
- **Why:** Mixed pull requests are hard to review, revert and bisect.
- **Check:** Review
- **Exceptions:** Mechanical renames and dependency upgrades that the owner asked to land together.

### GIT-011 · A pull request description says before, after and how

- **Level:** MUST
- **Scope:** all
- **Rule:** A pull request description MUST follow the repository's template when one exists, and otherwise MUST give a "Before:" paragraph, an "After:" paragraph, a short "How" paragraph, the checks run with their results, the owner search ONE-002 requires, and every rule ID the change sets aside with the owner's quoted instruction.
- **Why:** Reviewers and later readers need the intent, the evidence and the exceptions in one place.
- **Check:** Review
- **Exceptions:** None.

### GIT-012 · A pull request merges only with every check green

- **Level:** MUST
- **Scope:** all
- **Rule:** A pull request MUST be merged only after every required CI check on its final head commit has passed.
- **Why:** A merge on a red or unfinished run puts an unverified change on `main`.
- **Check:** Review
- **Exceptions:** None.

### GIT-013 · An agent merges its own green pull request

- **Level:** MUST
- **Scope:** all
- **Rule:** An agent MUST merge its own pull request once GIT-012 holds, unless the owner asked to review it or hold it.
- **Why:** The owner decided that finished work should land without waiting for a manual merge.
- **Check:** Review
- **Exceptions:** A draft pull request that is waiting on an owner decision.
- **Source:** Owner, 14 Dec 2026 ("Untuk pr yang bisa di merge maka merge saja")

### GIT-014 · A failed step blocks a completion claim

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A contributor MUST NOT report work as complete while synchronization, a required check, the commit, the push or a required integration has failed.
- **Why:** The owner plans from the report; a false completion hides the failure.
- **Check:** Review
- **Exceptions:** None.

## After merging

### GIT-015 · Local processes run the delivered source

- **Level:** MUST
- **Scope:** all
- **Rule:** After delivery, the contributor MUST make the owner's local processes run the delivered source in the original checkout, using the existing infrastructure.
- **Why:** A merged fix that the running stack does not load is not yet in effect.
- **Check:** Review
- **Exceptions:** Cloud sessions that cannot reach the owner's machine say so in their report.

### GIT-016 · A task removes only its own worktree

- **Level:** MUST
- **Scope:** all
- **Rule:** After delivery, a contributor MUST keep any needed uncommitted, untracked or ignored files, verify the feature is in the target branch, and remove only the task's own temporary worktree with `git worktree remove`, never by force.
- **Why:** Forced or broad cleanup deletes other tasks' work or the original checkout.
- **Check:** Review
- **Exceptions:** None.

## Before committing

### GIT-017 · The whole owned diff is reviewed before commit

- **Level:** MUST
- **Scope:** all
- **Rule:** Before committing, the contributor MUST review the complete owned diff, its secret boundaries and its documentation, not only the last edit.
- **Why:** Mistakes made early in a long task are invisible in the last step's diff.
- **Check:** Review
- **Exceptions:** None.
