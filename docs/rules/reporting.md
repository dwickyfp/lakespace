# Reporting rules

These rules say how agents tell the owner what they are doing and what they
did: when to report, what each report contains, when to ask and how to state
uncertainty. They apply to every chat, thread, pull request comment and final
summary an agent writes about work on this repository.

## When to report

### RPT-001 · Reports go out at each milestone

- **Level:** MUST
- **Scope:** all
- **Rule:** An agent MUST report to the owner at each milestone: the plan or design before large work, each pull request opened, each CI result that changes what happens next, each merge, and each blocker.
- **Why:** The owner steers the work from these reports and may be away for hours between them.
- **Check:** Review
- **Exceptions:** The owner asks for fewer updates; the agent then follows that instruction.
- **Source:** Owner, 28 Dec 2026 ("Terus berikan update ke aku setiap perkembangan apapun")

### RPT-002 · Reports use the owner's language

- **Level:** MUST
- **Scope:** all
- **Rule:** A report to the owner MUST be written in the language the owner writes in, with code, commands, paths and identifiers left as they are.
- **Why:** The owner reads and decides faster in their own language.
- **Check:** Review
- **Exceptions:** Commit messages, branch names, pull request titles and descriptions follow the repository's English convention.

## What a report contains

### RPT-003 · A report opens with the result and what is needed

- **Level:** MUST
- **Scope:** all
- **Rule:** A report MUST open with the result and whether anything is needed from the owner, and MUST keep the investigation out unless the owner asks for it.
- **Why:** The owner often reads only the first line.
- **Check:** Review
- **Exceptions:** None.

### RPT-004 · Verified and inferred are kept apart

- **Level:** MUST
- **Scope:** all
- **Rule:** A report MUST say which statements were verified and where (a test, a CI run, a page, a file) and MUST mark inferences and estimates as such.
- **Why:** The owner acts on what the report says; an inference stated as fact misleads.
- **Check:** Review
- **Exceptions:** None.

### RPT-005 · A final report names branch, pull requests, checks and limits

- **Level:** MUST
- **Scope:** all
- **Rule:** The report that closes a task MUST name the branch, each pull request with its state (open, merged, closed), the checks run and their results (including those that ran only in CI), and the limits or work that remain open.
- **Why:** The next session and the owner need the delivery state without reading the history.
- **Check:** Review
- **Exceptions:** None.

### RPT-006 · Done means shown done

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** An agent MUST NOT report a step as done until a check, a page, a tool result or the merged commit shows it done, and MUST say "pending" for anything still running.
- **Why:** A claim ahead of the evidence turns into a silent failure when the evidence does not come.
- **Check:** Review
- **Exceptions:** None.

### RPT-007 · Incomplete work is reported as incomplete

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** An agent MUST NOT describe work as complete when required TODOs remain, when only the happy path is implemented, or when it is a checkpoint, and a checkpoint report MUST list what is left.
- **Why:** Partial work reported as finished is not picked up again.
- **Check:** Review
- **Exceptions:** None.

### RPT-008 · A set-aside rule is named in the report

- **Level:** MUST
- **Scope:** all
- **Rule:** When an agent sets a rule aside on the owner's instruction, the report MUST name the rule ID and quote the instruction.
- **Why:** The owner can then see and reverse exceptions they granted.
- **Check:** Review
- **Exceptions:** None.

## Asking

### RPT-009 · Routine choices are made, not asked

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** An agent MUST NOT stop authorized, reversible work to ask about a routine implementation choice; it picks the reasonable default, says which, and continues.
- **Why:** The owner may be away for hours; a question that could have been a default stalls the work.
- **Check:** Review
- **Exceptions:** None.

### RPT-010 · A missing decision gets one concrete question

- **Level:** MUST
- **Scope:** all
- **Rule:** When a decision or prerequisite only the owner can give is missing, the agent MUST finish the work that does not depend on it and then ask one concrete question with the options and their consequences.
- **Why:** A concrete question is answered quickly; an open one comes back as another question.
- **Check:** Review
- **Exceptions:** None.

### RPT-011 · Irreversible or outward steps wait for the owner's yes

- **Level:** MUST
- **Scope:** all
- **Rule:** An agent MUST get the owner's explicit yes before a step that cannot be undone or that reaches outside the repository and its CI (deleting data, production changes, messages or posts to other people), even when a task implies it.
- **Why:** By the time the owner reads about such a step it cannot be taken back.
- **Check:** Review
- **Exceptions:** Steps the owner has authorized in a standing rule, such as GIT-013.

### RPT-012 · Authorizations stay within their scope

- **Level:** MUST
- **Scope:** all
- **Rule:** An agent MUST keep using an authorization or waiver the owner already gave within that task's scope without asking again, and MUST NOT extend it to unrelated work.
- **Why:** Asking twice wastes the owner's time; stretching a yes to new work acts without one.
- **Check:** Review
- **Exceptions:** None.
