# Rules about the rules

These rules say how the rulebook itself is read, written and changed. The
format is defined in [README.md](README.md) and checked by
`.github/scripts/rules_lint.py` in the CI job `rules-lint`.

### RUL-001 · The rules are read before any change

- **Level:** MUST
- **Scope:** all
- **Rule:** Before editing anything, a contributor MUST read [README.md](README.md), the rules with scope `all` and the area files and scoped guides for the paths the change touches.
- **Why:** Rules that are not read are not followed, and most review findings are rules the author did not know.
- **Check:** Review
- **Exceptions:** None.

### RUL-002 · Binding rules live only in the rulebook

- **Level:** MUST
- **Scope:** all
- **Rule:** Every binding engineering rule MUST be written in `docs/rules/`, and `AGENTS.md` guides, skills and other documents MUST refer to rules by ID instead of stating their own.
- **Why:** Rules written in several places drift into contradictions.
- **Check:** CI `rules-lint`; Review
- **Exceptions:** Product decisions in architecture records (ADRs), which rules cite as their source.

### RUL-003 · Every rule follows the rulebook format

- **Level:** MUST
- **Scope:** `docs/rules/`
- **Rule:** Every rule MUST have the heading, fields and level words that [README.md](README.md) defines, with one concrete rule sentence, a reason, a real check and its exceptions.
- **Why:** A fixed shape makes every rule quick to read and lets CI check it.
- **Check:** CI `rules-lint`; Test `.github/scripts/test_rules_lint.py`
- **Exceptions:** None.

### RUL-004 · A rule changes only in a pull request that edits this rulebook

- **Level:** MUST
- **Scope:** all
- **Rule:** Adding, changing or retiring a rule MUST happen in a pull request that edits `docs/rules/`, states the reason and source in its description, and updates every guide that lists the rule.
- **Why:** Rules changed in chat or in a commit message are invisible to the next contributor.
- **Check:** CI `rules-lint`; Review
- **Exceptions:** None.

### RUL-005 · Policy comes from the owner

- **Level:** MUST
- **Scope:** `docs/rules/`
- **Rule:** A new or loosened rule that changes policy MUST have the owner's decision, recorded in its **Source** field with the date.
- **Why:** Agents apply the rulebook with authority; only the owner can decide what that authority is.
- **Check:** Review
- **Exceptions:** A change that only clarifies wording, fixes a path or records behavior CI already enforces needs no owner decision; its pull request says which kind of change it is.

### RUL-006 · A conflict between rules is reported and fixed, not resolved silently

- **Level:** MUST
- **Scope:** all
- **Rule:** A contributor who finds two rules that conflict, or a rule that contradicts the code or an owner decision, MUST report it and fix the rulebook in the same pull request as the work, asking the owner when the fix changes policy.
- **Why:** A silently resolved conflict returns for the next contributor, who may resolve it the other way.
- **Check:** Review
- **Exceptions:** None.

### RUL-007 · Rule IDs are permanent

- **Level:** MUST NOT
- **Scope:** `docs/rules/`
- **Rule:** A rule ID MUST NOT be reused, renumbered or deleted; a rule that no longer applies MUST stay with a `Status: retired: <reason>` field, and new rules take the next free number in their file.
- **Why:** Pull requests, reports and guides cite IDs; a reused ID changes what those old citations mean.
- **Check:** CI `rules-lint`; Review
- **Exceptions:** None.

### RUL-008 · A new area has a prefix and a file

- **Level:** MUST
- **Scope:** `docs/rules/`
- **Rule:** A new rule area MUST add a row with a new two-to-four-letter prefix and its file to the area table in [README.md](README.md), and a route in the root `AGENTS.md` task router.
- **Why:** The lint reads the table to know which prefixes exist, and contributors find areas through the router.
- **Check:** CI `rules-lint`
- **Exceptions:** None.

### RUL-009 · A new scoped guide comes in a pair and lists its rules

- **Level:** MUST
- **Scope:** all
- **Rule:** A new scoped guide MUST be an `AGENTS.md` with a `CLAUDE.md` beside it that only imports it (`@AGENTS.md`), MUST list the rule IDs that apply to its scope, and MUST get a row in the root task router.
- **Why:** Claude Code reads `CLAUDE.md` and other agents read `AGENTS.md`; both must load the same rules.
- **Check:** CI `rules-lint`
- **Exceptions:** Guides generated elsewhere, such as `docs/design/lakespace/AGENTS.md`, which carry their own generator mark.

### RUL-010 · Superseded text is removed in the same change

- **Level:** MUST
- **Scope:** all
- **Rule:** When a rule replaces or changes guidance written elsewhere (a guide, a skill, a document), the same pull request MUST remove or correct that text.
- **Why:** Leftover text is read as a second, older rule.
- **Check:** Review
- **Exceptions:** Historical records, which are labelled historical as [docs.md](docs.md) requires.

### RUL-011 · A cheap check backs a MUST rule

- **Level:** SHOULD
- **Scope:** `docs/rules/`, `.github/`
- **Rule:** A `MUST` or `MUST NOT` rule whose breach a script can detect cheaply SHOULD get that check in CI, named in the rule's **Check** field.
- **Why:** Review misses what a script never does.
- **Check:** Review
- **Exceptions:** None.

### RUL-012 · Recurring review findings become rules

- **Level:** SHOULD
- **Scope:** all
- **Rule:** When the same problem is found in review more than once and no rule covers it, the contributor SHOULD propose a rule for it in a pull request.
- **Why:** The rulebook should grow from real mistakes, not from guesses.
- **Check:** Review
- **Exceptions:** None.
