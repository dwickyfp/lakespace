# Documentation rules

These rules cover two kinds of writing. User documentation is the `/docs`
surface, rendered from Markdown in `frontend/src/features/docs/content/`; its
authoring guide is
[AUTHORING.md](../../frontend/src/features/docs/content/AUTHORING.md) and its
code is described in [frontend/AGENTS.md](../../frontend/AGENTS.md).
Engineering documents are the architecture records under `docs/`, the
`AGENTS.md` guides, this rulebook and the work tracker `TASK_ENHANCEMENT.md`.

## User documentation

### DOC-001 · A user-visible change updates its docs page in the same change

- **Level:** MUST
- **Scope:** `backend/`, `engine/`, `frontend/`
- **Rule:** A change to anything users see or call (a UI label, step or screen, an API, SQL syntax or behaviour, or a `lakespace` notebook call) MUST update the `/docs` page that describes it in the same pull request.
- **Why:** Docs that lag the product send users down steps that no longer work.
- **Check:** Review
- **Exceptions:** None.
- **Good:** Renaming the **Run** button also changes the step "Press **Run**" in `frontend/src/features/docs/content/sql/` in the same pull request.
- **Bad:** A new SQL command merged with a follow-up issue "write docs later".

### DOC-002 · Every user-facing feature has a docs page

- **Level:** MUST
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** Every feature users can see or call MUST have a page in `frontend/src/features/docs/content/`, added in the change that makes the feature visible.
- **Why:** A feature without a page is one users cannot find or learn.
- **Check:** Review
- **Exceptions:** None.

### DOC-003 · Only verified behaviour is documented

- **Level:** MUST
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** A docs page MUST describe only behaviour that was verified in the running LakeSpace product built from the change, never behaviour that is planned, prepared or assumed from another product.
- **Why:** Users trust the docs as a statement of what works.
- **Check:** Review
- **Exceptions:** None.

### DOC-004 · Every SQL and Python example is run in LakeSpace first

- **Level:** MUST
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** Every SQL and Python example in a docs page MUST be run in LakeSpace, with the result the page shows, before it is documented as working, including an example adapted from StarRocks, Snowflake or another product.
- **Why:** An example that fails on copy-paste breaks the reader's first attempt and their trust.
- **Check:** Review
- **Exceptions:** None.

### DOC-005 · Pages are written in plain English for a first-time user

- **Level:** MUST
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** A docs page MUST be written in plain English for someone who has never used a database tool, and MUST define each term the reader needs the first time it appears.
- **Why:** The docs serve analysts and business users, not only engineers.
- **Check:** Review
- **Exceptions:** None.
- **Good:** "A stage is a named folder of files LakeSpace can read."

### DOC-006 · Pages use the exact labels users see

- **Level:** MUST
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** A docs page MUST name menu items, page titles, buttons and fields exactly as they appear on screen, in **bold** inside steps.
- **Why:** Users follow the docs by matching words on screen.
- **Check:** Review
- **Exceptions:** None.
- **Good:** "Open **Stages** and press **Create stage**."
- **Bad:** "Go to the storage admin and add a new location."

### DOC-007 · User docs carry no infrastructure details

- **Level:** MUST NOT
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** A docs page MUST NOT mention internal endpoints or API routes, physical endpoints, internal file paths, environment variables, storage vendors, physical bucket names or credentials.
- **Why:** These are deployment details; exposing them leaks internals and ties users to one setup.
- **Check:** Test `frontend/src/features/docs/content.test.ts`; Review
- **Exceptions:** None.
- **Bad:** `FILES('s3://lakespace-lake/raw/orders.csv')` or "call `/api/v1/stages`".

### DOC-008 · File access in docs uses stages and connection names

- **Level:** MUST
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** Docs that read or write files MUST refer to them through `@stage` references and configured connection names.
- **Why:** Stages and connections are the governed interface users have; physical locations are not.
- **Check:** Test `frontend/src/features/docs/content.test.ts`; Review
- **Exceptions:** None.
- **Good:** `SELECT $1, $2 FROM @csv_files/export/;`

### DOC-009 · /docs is one surface rendered from Markdown

- **Level:** MUST NOT
- **Scope:** `frontend/`
- **Rule:** User documentation MUST NOT be added through a docs framework, site generator or second app; it is Markdown in `frontend/src/features/docs/content/` rendered by the `/docs` surface in `frontend/src/features/docs/`.
- **Why:** One surface keeps docs inside the product, searchable, linkable and checked by one test suite.
- **Check:** Test `frontend/src/features/docs/content.test.ts`; Review
- **Exceptions:** None.

### DOC-010 · Pages live at content/section/NN-slug.md

- **Level:** MUST
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** A docs page MUST be a file `content/<section>/<NN>-<slug>.md`, where `<section>` is registered in `frontend/src/features/docs/nav.ts`, `<NN>` is a two-digit order and `<slug>` is lowercase kebab-case.
- **Why:** The renderer discovers pages by this pattern and builds the URL from it.
- **Check:** Test `frontend/src/features/docs/content.test.ts`
- **Exceptions:** `AUTHORING.md`, which is not a page.
- **Good:** `content/sql/03-stages.md`, served at `/docs/sql/stages`.

### DOC-011 · A new docs section is registered in nav.ts

- **Level:** MUST
- **Scope:** `frontend/src/features/docs/nav.ts`
- **Rule:** A new docs section MUST be added to `DOCS_SECTIONS` in `frontend/src/features/docs/nav.ts` with its title and summary, and MUST contain at least one page.
- **Why:** Unregistered folders are not published, and an empty section is a dead entry in the navigation.
- **Check:** Test `frontend/src/features/docs/content.test.ts`
- **Exceptions:** None.

### DOC-012 · Published slugs stay stable

- **Level:** MUST NOT
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** The `<slug>` of a published docs page MUST NOT be renamed.
- **Why:** Other pages and in-product help link to slugs; a rename breaks them.
- **Check:** Test `frontend/src/features/docs/content.test.ts`; Review
- **Exceptions:** None.

### DOC-013 · Pages start with title and description front matter

- **Level:** MUST
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** Every docs page MUST start with front matter holding `title` and a one-sentence `description`, and its body MUST start at `##` headings with no `#` heading.
- **Why:** The renderer shows the title itself and uses the description on section and search pages.
- **Check:** Test `frontend/src/features/docs/content.test.ts`
- **Exceptions:** None.

### DOC-014 · Pages follow the five-part structure

- **Level:** SHOULD
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** A docs page SHOULD contain, in order, what it is, before you start (role, privilege and prerequisites), numbered steps with one action each, complete examples, and limits and errors.
- **Why:** A fixed shape lets readers find prerequisites and error meanings without reading the whole page.
- **Check:** Review
- **Exceptions:** None.

### DOC-015 · Code blocks name their language

- **Level:** MUST
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** Every fenced code block in a docs page MUST name its language, such as `sql`, `python` or `text`.
- **Why:** The renderer highlights and labels code by its language.
- **Check:** Test `frontend/src/features/docs/content.test.ts`
- **Exceptions:** None.

### DOC-016 · Callouts and tables use the renderer's Markdown

- **Level:** MUST
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** Callouts MUST be blockquotes that start with a bold label (`> **Note:**`, `> **Tip:**`, `> **Warning:**`), and tables MUST use GitHub-flavoured Markdown.
- **Why:** The docs renderer recognises only these forms; anything else renders as plain text.
- **Check:** Test `frontend/src/features/docs/content.test.ts`; Review
- **Exceptions:** None.

### DOC-017 · Links between pages use absolute docs paths

- **Level:** MUST
- **Scope:** `frontend/src/features/docs/content/`
- **Rule:** A link to another docs page MUST use an absolute docs path such as `/docs/sql/stages` as its target, and it MUST point to an existing page, and to an existing heading when it names one.
- **Why:** The content test resolves these paths; relative or file links break in the browser.
- **Check:** Test `frontend/src/features/docs/content.test.ts`
- **Exceptions:** None.

### DOC-018 · A docs change passes the docs checks and is viewed in /docs

- **Level:** MUST
- **Scope:** `frontend/src/features/docs/`
- **Rule:** A change to user docs MUST pass `frontend/src/features/docs/content.test.ts` and the docs browser tests, and the changed pages MUST be opened in `/docs` in the running frontend before the change is reported done.
- **Why:** The tests catch structure and leaks; only viewing the page catches rendering problems they cannot see.
- **Check:** CI `frontend`; Test `frontend/src/features/docs/content.test.ts`; Test `frontend/src/features/docs/docs-markdown.test.tsx`
- **Exceptions:** None.

## Engineering documents

### DOC-019 · Target, implemented and historical behaviour are labelled

- **Level:** MUST
- **Scope:** `docs/`, `AGENTS.md`, `**/AGENTS.md`
- **Rule:** An engineering document MUST label each description of behaviour as implemented (in the source of this commit), approved target, or historical, so a reader never mistakes a plan or an old design for running code.
- **Why:** Agents and reviewers act on what the docs claim; an unlabelled target reads as fact.
- **Check:** Review
- **Exceptions:** None.
- **Good:** "Target (approved 30 Dec 2026): ... Implemented today: ..."
- **Bad:** A diagram of a planned service with no label, in a page that describes the running system.

### DOC-020 · Guides hold no changing inventories or rollout state

- **Level:** MUST NOT
- **Scope:** `AGENTS.md`, `**/AGENTS.md`, `docs/rules/`
- **Rule:** `AGENTS.md` guides and this rulebook MUST NOT carry changing inventories, test counts, rollout state or defect lists; those belong in `docs/architecture/production-refactor/ACCEPTANCE.md`, `TRACEABILITY.md` and `DELIVERY_STATUS_AND_QA_BACKLOG.md`.
- **Why:** Guides are read as stable rules; numbers and status in them go stale within days.
- **Check:** Review
- **Exceptions:** None.
- **Bad:** "The backend has 4,812 unit tests and W5 is 80 % done" in `backend/AGENTS.md`.

### DOC-021 · Prepared or unrun work is not described as completed

- **Level:** MUST NOT
- **Scope:** all
- **Rule:** A document, record or report MUST NOT describe a prepared port, a new service definition, a prepared store, a passing fixture, a separate process or an unrun acceptance case as completed behaviour, cutover or proven horizontal scaling.
- **Why:** Prepared pieces are not running behaviour, and claiming them as done hides the remaining work.
- **Check:** Review
- **Exceptions:** None.
- **Good:** "The PG service is prepared; the runtime still reads the old owner. Cutover: open."
- **Bad:** "Migrated to PostgreSQL" because the migration file exists.

## TASK_ENHANCEMENT.md

### DOC-022 · Finished tracker steps are ticked in the same change

- **Level:** MUST
- **Scope:** `TASK_ENHANCEMENT.md`
- **Rule:** A pull request that completes a step listed in `TASK_ENHANCEMENT.md` MUST tick that step and record its evidence (pull request, commit or test ID) in the same pull request.
- **Why:** The tracker is the list of open work; a done step left open sends the next agent to redo it.
- **Check:** Review
- **Exceptions:** None.

### DOC-023 · A tracker step is ticked only with evidence

- **Level:** MUST NOT
- **Scope:** `TASK_ENHANCEMENT.md`
- **Rule:** A step in `TASK_ENHANCEMENT.md` MUST NOT be ticked without evidence in the repository or CI; a partial, conditional or deferred step stays unticked and its entry says what landed and what remains.
- **Why:** The file's header makes a tick a claim of proof; a tick without it is a false completion.
- **Check:** Review
- **Exceptions:** None.
- **Good:** `- [ ] Fast read after ALTER: added columns keep the fast path (#<pr>); renamed columns still fall back.`
- **Bad:** `- [x] Evolved-table fast read` while the pull request is still a draft.

### DOC-024 · Tracker results are recorded apart from decisions, with estimates marked

- **Level:** MUST
- **Scope:** `TASK_ENHANCEMENT.md`
- **Rule:** Implementation and measurement results in `TASK_ENHANCEMENT.md` MUST be recorded separately from the REV decisions, each with its pull request, commit or test ID, and every estimated figure MUST be marked as an estimate.
- **Why:** Decisions set conditions and results prove them; mixing the two, or unmarked estimates, make a target look met.
- **Check:** Review
- **Exceptions:** None.
