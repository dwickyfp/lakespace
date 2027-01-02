# App domain rules

These rules cover four application domains in `backend/app/modules/`:
Workspaces (files, versions and shares), Notebooks (documents and the
OpenSandbox runtime), Query Autopilot (recommendations and experiments) and
native visualization (Dataviz datasets, charts and dashboards). Each domain
has a scoped guide beside its code:
[workspaces](../../backend/app/modules/workspaces/AGENTS.md),
[notebooks](../../backend/app/modules/notebooks/AGENTS.md),
[Query Autopilot](../../backend/app/modules/query_autopilot/AGENTS.md) and
[visualization](../../backend/app/modules/viz/AGENTS.md). The business
ontology (`backend/app/modules/ontology/`) has no domain rules of its own yet;
it follows [security.md](security.md) and the backend rules.

## Workspaces

### APP-001 · Workspaces is the only file writer

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** Code MUST NOT write workspace file metadata, shares or file payloads outside `backend/app/modules/workspaces/`, including from a router, an agent tool or the notebook runtime.
- **Why:** A second writer skips revision checks, receipts and audit.
- **Check:** Test `backend/tests/unit/test_workspace_service.py`; Review
- **Exceptions:** None.

### APP-002 · Shared namespaces are not usernames

- **Level:** MUST NOT
- **Scope:** `backend/`, `frontend/`
- **Rule:** Code MUST NOT treat a shared namespace (`~ws/<id>`) as a username; only a personal namespace identifies a person.
- **Why:** Reading `~ws/<id>` as a person grants or audits the wrong identity.
- **Check:** Test `backend/tests/unit/test_workspace_spaces.py`
- **Exceptions:** None.

### APP-003 · Access is resolved through the owning space service

- **Level:** MUST
- **Scope:** `backend/`
- **Rule:** Code MUST resolve the caller's access through `backend/app/modules/workspaces/spaces.py` before it reads or changes a workspace entry.
- **Why:** The space service is the one place that applies ownership, shares and hidden workspaces.
- **Check:** Test `backend/tests/unit/test_workspace_spaces.py`; Test `backend/tests/unit/test_workspace_file_download.py`
- **Exceptions:** None.

### APP-004 · A hidden workspace stays hidden

- **Level:** MUST
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** A workspace hidden from the caller MUST stay absent from every listing, lookup and error message the caller receives.
- **Why:** An error that names a hidden workspace reveals that it exists.
- **Check:** Test `backend/tests/unit/test_workspace_spaces.py`; CI `metadata-pg`
- **Exceptions:** None.

### APP-005 · File shares do not activate roles

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** A file share granted to an assigned role MUST NOT activate that role for data queries; SQL and notebook data execution use only the caller's single active role through the gateway.
- **Why:** Shares decide who sees a file, not what data its queries may read.
- **Check:** Test `backend/tests/integration/test_metadata_workspaces.py`; CI `metadata-pg`
- **Exceptions:** None.

### APP-006 · Workspace ownership grants no one else's data or runtime

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** Owning a workspace MUST NOT grant access to another person's data or notebook runtime.
- **Why:** A shared workspace holds files from several people, each governed by their own role.
- **Check:** Test `backend/tests/unit/test_notebook_route_identity.py`; Review
- **Exceptions:** None.

### APP-007 · Only the owner manages a workspace's name and shares

- **Level:** MUST
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** Only the workspace owner MUST be able to rename it or change its shares; an administrator gains no ownership of another user's workspace.
- **Why:** Editors work inside a workspace; they do not decide who else may.
- **Check:** Test `backend/tests/integration/test_metadata_workspaces.py`; CI `metadata-pg`
- **Exceptions:** None.

### APP-008 · Sharing a file does not transfer ownership

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** Sharing a file MUST NOT change its owner.
- **Why:** Ownership decides who may manage and delete it.
- **Check:** Test `backend/tests/integration/test_metadata_workspace_people.py`; CI `metadata-pg`
- **Exceptions:** None.

### APP-009 · Audit names the acting person

- **Level:** MUST
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** A workspace audit event MUST name the person who acted, not the shared namespace the file is in.
- **Why:** A namespace is not accountable for a change.
- **Check:** Test `backend/tests/unit/test_workspace_service.py`; Review
- **Exceptions:** None.

### APP-010 · Revoked and stale sessions are refused at the authorization boundary

- **Level:** MUST
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** Workspace operations MUST revalidate the caller's identity at the established authorization boundary (`backend/app/modules/workspaces/actor.py`) and refuse a revoked or stale session there; a PostgreSQL scope alone does not do this.
- **Why:** The database trusts the role assignments the server supplies and cannot see a revoked session.
- **Check:** Test `backend/tests/integration/test_metadata_workspace_service.py`; CI `metadata-pg`
- **Exceptions:** None.

### APP-011 · Identifiers, owners and formats survive migration

- **Level:** MUST
- **Scope:** `backend/app/modules/workspaces/`, `backend/metadata_migrations/`
- **Rule:** A migration or import of workspace data MUST keep entry, workspace and version IDs, owners, file formats and existing API behavior unchanged.
- **Why:** Notebooks, links and shares refer to these IDs.
- **Check:** Test `backend/tests/integration/test_metadata_workspace_files.py`; CI `metadata-pg`
- **Exceptions:** None.

### APP-012 · Versions are reserved with revision compare-and-swap

- **Level:** MUST
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** A new file version MUST be reserved with revision compare-and-swap and MUST NOT be numbered with an unlocked `MAX(version)+1`.
- **Why:** Concurrent writers would otherwise take the same number.
- **Check:** Test `backend/tests/integration/test_metadata_workspace_files.py`; Test `backend/tests/unit/test_workspace_file_versions.py`; CI `metadata-pg`
- **Exceptions:** None.

### APP-013 · Duplicate historical versions are kept and reported

- **Level:** MUST
- **Scope:** `backend/app/modules/workspaces/`, `backend/metadata_migrations/`
- **Rule:** Duplicate historical version rows MUST be preserved with their IDs, and an ambiguous version read or import MUST be reported explicitly rather than resolved by discarding rows.
- **Why:** Dropping a duplicate loses a version a user may need.
- **Check:** Test `backend/tests/integration/test_metadata_workspace_files.py`; CI `metadata-pg`
- **Exceptions:** None.

### APP-014 · Metadata is published with immutable object receipts

- **Level:** MUST
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** A file version MUST be published in metadata with an immutable receipt for its stored object and the expected revision it replaces.
- **Why:** The receipt ties metadata to exactly one object, and the expected revision stops lost updates.
- **Check:** Test `backend/tests/integration/test_metadata_workspace_files.py`; CI `metadata-pg`
- **Exceptions:** None.

### APP-015 · Uncertain publication goes through the recovery path

- **Level:** MUST
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** Cancellation, a lost commit response, an orphan object and an incomplete publication MUST be handled by the Workspace recovery path, whose reconciler (`backend/app/modules/workspaces/object_reconciler.py`) removes only objects that no live file or version references.
- **Why:** The metadata commit and the object write are separate effects.
- **Check:** Test `backend/tests/unit/test_workspace_object_reconciler.py`; Test `backend/tests/integration/test_metadata_workspace_objects.py`
- **Exceptions:** None.

### APP-016 · No object is deleted after an uncertain commit until it is reconciled

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** Code MUST NOT delete a stored object after an uncertain metadata commit until reconciliation has established which version owns it.
- **Why:** The commit may have succeeded, and deleting the object would break a published version.
- **Check:** Test `backend/tests/unit/test_workspace_object_reconciler.py`
- **Exceptions:** None.

### APP-017 · Subtree changes and share replacement are atomic in metadata

- **Level:** MUST
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** Subtree rename, subtree delete and share replacement MUST each commit in one metadata transaction.
- **Why:** A partial rename or share swap leaves files at wrong paths or with the wrong audience.
- **Check:** Test `backend/tests/integration/test_metadata_workspace_files.py`; CI `metadata-pg`
- **Exceptions:** None.

### APP-018 · Names and paths are matched literally

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** A `%` or `_` in a workspace name or path MUST NOT widen a subtree selection.
- **Why:** Treating them as `LIKE` wildcards renames or deletes files outside the subtree.
- **Check:** Test `backend/tests/integration/test_metadata_workspace_files.py`; CI `metadata-pg`
- **Exceptions:** None.

### APP-019 · Concurrent writes are tested for collisions, permissions and retention

- **Level:** MUST
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** A change to workspace writes MUST test name collisions, permissions and version retention under concurrent writers.
- **Why:** These break only when two writers overlap.
- **Check:** Test `backend/tests/unit/test_workspace_name_collision.py`; CI `metadata-pg`
- **Exceptions:** None.

### APP-020 · Object-store effects are tested through the service lifecycle

- **Level:** MUST
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** A change to file storage MUST test the real service lifecycle and its recovery in addition to repository fixtures.
- **Why:** A metadata transaction does not make object-store effects atomic; only the service shows both together.
- **Check:** Test `backend/tests/unit/test_workspace_file_upload.py`; Test `backend/tests/integration/test_metadata_workspace_service.py`
- **Exceptions:** None.

### APP-021 · File access never shows storage credentials or endpoints

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/workspaces/`, `frontend/`
- **Rule:** User-facing file access MUST NOT expose storage credentials or physical storage endpoints.
- **Why:** Users reach files through LakeSpace, and a storage credential bypasses every share.
- **Check:** Test `backend/tests/unit/test_workspace_file_download.py`; Review
- **Exceptions:** None.

### APP-022 · Workspace changes test the access and version cases they affect

- **Level:** MUST
- **Scope:** `backend/app/modules/workspaces/`
- **Rule:** A workspace change MUST test each affected case among personal and shared access, assigned but inactive roles, view, edit and owner boundaries, another user's files, revision conflicts, version history, subtree operations and partial storage failures.
- **Why:** These are the boundaries where workspace defects were found.
- **Check:** CI `backend-unit`; CI `metadata-pg`; Review
- **Exceptions:** None.

## Notebooks

### APP-023 · Notebook content is written only by WorkspaceService

- **Level:** MUST
- **Scope:** `backend/app/modules/notebooks/`
- **Rule:** A notebook is a Workspace file, and `WorkspaceService` MUST be the only writer of its content.
- **Why:** Notebooks then share the file lifecycle, versions and shares of every other file.
- **Check:** Test `backend/tests/unit/test_notebook_document.py`; Review
- **Exceptions:** None.

### APP-024 · document.py and documents.py own the notebook format and edits

- **Level:** MUST
- **Scope:** `backend/app/modules/notebooks/`
- **Rule:** The notebook format (the `.ipynb` codec, validation and structural edits) MUST be implemented in `backend/app/modules/notebooks/document.py`, and revisioned edits of stored notebooks in `documents.py`.
- **Why:** One owner keeps every editor and tool producing the same document.
- **Check:** Test `backend/tests/unit/test_notebook_document.py`
- **Exceptions:** None.

### APP-025 · Outputs are never saved into the .ipynb

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/notebooks/`
- **Rule:** Execution outputs MUST NOT be saved into the notebook's `.ipynb` content.
- **Why:** Outputs hold query results governed by the runner's role; the file is shared with others.
- **Check:** Test `backend/tests/unit/test_notebook_outputs_and_files.py`
- **Exceptions:** None.

### APP-026 · Notebook state is neither dual-written nor given a fallback

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/notebooks/`
- **Rule:** Notebook state MUST NOT be dual-written to PostgreSQL and Redis or read from one as a fallback for the other.
- **Why:** PG (`repository.py`) owns lifecycle records, finished executions and package metadata; Redis (`runtime/state.py`) owns live sessions, queues, leases and running state.
- **Check:** Test `backend/tests/integration/test_metadata_notebooks.py`; Review
- **Exceptions:** None.

### APP-027 · The Redis notebook queues are authoritative

- **Level:** MUST
- **Scope:** `backend/app/modules/notebooks/`
- **Rule:** Code MUST treat the notebook queues in `backend/app/modules/notebooks/runtime/state.py` as the authoritative work queue, not as wakeups that may be lost, until their authority moves to PostgreSQL.
- **Why:** Dropping a queued item loses a user's run request.
- **Check:** Test `backend/tests/unit/test_notebook_runtime.py`
- **Exceptions:** None.

### APP-028 · Runtime state is keyed by notebook and person

- **Level:** MUST
- **Scope:** `backend/app/modules/notebooks/`
- **Rule:** Notebook runtime state MUST be keyed by notebook and person (`state.channel(notebook_id, username)`) and MUST NOT be keyed by notebook id alone.
- **Why:** A notebook in a shared workspace would otherwise run one person's code under another's identity.
- **Check:** Test `backend/tests/unit/test_notebook_runtime.py`; Test `backend/tests/unit/test_notebook_route_identity.py`
- **Exceptions:** None.

### APP-029 · The lease holder is the only writer of runtime status and executions

- **Level:** MUST
- **Scope:** `backend/app/modules/notebooks/`
- **Rule:** Only the worker holding a runtime's lease MUST write that runtime's status and its execution rows; the API records intent and wakes the worker.
- **Why:** Two writers of one execution row lose or contradict updates.
- **Check:** Test `backend/tests/unit/test_notebook_runtime.py`
- **Exceptions:** None.

### APP-030 · Notebooks are resolved through the space service

- **Level:** MUST
- **Scope:** `backend/app/modules/notebooks/`
- **Rule:** A notebook MUST be resolved through `space_service.for_entry` in `backend/app/modules/workspaces/spaces.py`, with `edit=True` for changes, and never by the caller's username alone.
- **Why:** A notebook may sit in a shared workspace that the username does not name.
- **Check:** Test `backend/tests/unit/test_notebook_route_identity.py`
- **Exceptions:** None.

### APP-031 · Only the provider adapter imports the OpenSandbox SDK

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** A module other than `backend/app/modules/notebooks/runtime/opensandbox_provider.py` MUST NOT import the OpenSandbox SDK.
- **Why:** One adapter keeps the sandbox boundary reviewable and replaceable in tests.
- **Check:** Test `backend/tests/unit/test_notebook_opensandbox_adapter.py`; Review
- **Exceptions:** None.

### APP-032 · Runtime unit tests use a fake provider and fakeredis

- **Level:** MUST
- **Scope:** `backend/tests/unit/`
- **Rule:** Unit tests of the notebook runtime MUST use a fake sandbox provider and fakeredis, as `backend/tests/unit/test_notebook_runtime.py` does.
- **Why:** Unit tests run without Docker or Redis in CI.
- **Check:** CI `backend-unit`
- **Exceptions:** None.

### APP-033 · Kernel code is built in kernel_calls.py with quoted user text

- **Level:** MUST
- **Scope:** `backend/app/modules/notebooks/`
- **Rule:** Code sent to a kernel MUST be built in `backend/app/modules/notebooks/runtime/kernel_calls.py`, with user text carried only inside JSON quoted by `repr`.
- **Why:** User text spliced into code runs as code.
- **Check:** Test `backend/tests/unit/test_notebook_outputs_and_files.py`
- **Exceptions:** None.

### APP-034 · The data token reaches the kernel by one-time file handoff

- **Level:** MUST
- **Scope:** `backend/app/modules/notebooks/`, `docker/notebook-runtime/`
- **Rule:** The scoped notebook data token MUST reach the kernel only through the existing one-time file handoff, never in code or environment.
- **Why:** Code and environment are visible to user code and outputs for the life of the kernel.
- **Check:** Test `backend/tests/unit/test_notebook_data_tokens.py`; CI `notebook-runtime`
- **Exceptions:** None.

### APP-035 · Notebook data goes through a bound notebook data token

- **Level:** MUST
- **Scope:** `backend/app/modules/notebooks/`, `backend/app/modules/access_control/`
- **Rule:** A notebook MUST read LakeSpace data only through the proxy with a notebook data token (`backend/app/modules/access_control/data_tokens.py`, purpose `notebook`) bound to the session and the runtime, and MUST NOT be given any other credential.
- **Why:** The token carries the person's identity and role, and the proxy applies their governance.
- **Check:** Test `backend/tests/unit/test_notebook_data_tokens.py`; Test `backend/tests/unit/test_proxy_data_token_login.py`
- **Exceptions:** None.

### APP-036 · Writes the kernel cannot make are worker requests in rpc.py

- **Level:** MUST
- **Scope:** `backend/app/modules/notebooks/`
- **Rule:** A write the kernel cannot make through the proxy (stages, PostgreSQL, Snowflake, large LakeSpace writes) MUST be a request kind in `backend/app/modules/notebooks/runtime/rpc.py` that the worker runs as the runtime's user through the owning service and its authorization, never with a service account.
- **Why:** The worker then acts with the person's rights and checks, not with its own.
- **Check:** Test `backend/tests/unit/test_notebook_rpc.py`
- **Exceptions:** None.

### APP-037 · Runtime generations, claims and fencing are preserved

- **Level:** MUST
- **Scope:** `backend/app/modules/notebooks/`
- **Rule:** Runtime changes MUST preserve per-person generations, claims, fencing, data token revocation and reconnect state.
- **Why:** They stop a stale worker or a reconnect from acting on a runtime it no longer owns.
- **Check:** Test `backend/tests/unit/test_notebook_runtime.py`
- **Exceptions:** None.

### APP-038 · Runtime changes test concurrency and loss

- **Level:** MUST
- **Scope:** `backend/app/modules/notebooks/`
- **Rule:** A change to runtime control MUST test concurrent controllers, stale workers and loss of Redis or the sandbox.
- **Why:** Process separation alone does not prove runtime isolation or safe replicas.
- **Check:** Test `backend/tests/unit/test_notebook_runtime.py`; Review
- **Exceptions:** None.

### APP-039 · Notebooks write only the lakespace key and engine

- **Level:** MUST
- **Scope:** `backend/app/modules/notebooks/`, `docker/notebook-runtime/`
- **Rule:** Notebooks MUST write the metadata key and SQL engine `lakespace`, and only `backend/app/modules/notebooks/legacy_notebooks.py` and the kernel read the earlier key, engine and catalog alias; nothing writes them.
- **Why:** Notebooks saved before the rename still open, without keeping the old names alive.
- **Check:** Test `backend/tests/unit/test_legacy_notebooks.py`; CI `notebook-runtime`; CI `rebrand-guard`
- **Exceptions:** None.

## Query Autopilot

### APP-040 · Autopilot user-data SQL runs as the enrolled identity

- **Level:** MUST
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** Every Autopilot statement over user data MUST run through `AuthorizedSQL` (`backend/app/modules/query_autopilot/runtime.py`) and the shared query service with the exact enrolled identity.
- **Why:** Autopilot acts for the enrolled principal and role and must see only what they see.
- **Check:** Test `backend/tests/unit/query_autopilot/test_service.py`; Test `backend/tests/unit/query_autopilot/test_policy_revision.py`
- **Exceptions:** None.

### APP-041 · Metadata connections never execute workload data

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** Autopilot's metadata repository connections MUST NOT execute workload or user-data SQL.
- **Why:** The metadata login is not governed by the policy store.
- **Check:** Test `backend/tests/unit/query_autopilot/test_service.py`; Review
- **Exceptions:** None.

### APP-042 · Query families and sandbox mappings come from the engine

- **Level:** MUST
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** A query's family, canonical form and sandbox table mapping MUST come from the gateway action `AnalyzeAutopilotQuery` (`lakespace_sql::autopilot::structure`, called as `autopilot_structure` in `backend/app/sql_frontend/engine/port.py`); the app MUST NOT fingerprint or rewrite SQL itself.
- **Why:** Only the engine parses SQL; an app fingerprint would disagree with what the engine runs.
- **Check:** Test `backend/tests/unit/query_autopilot/test_native_structure.py`; Test `backend/tests/unit/query_autopilot/test_gateway_autopilot.py`; CI `single-engine-guard`
- **Exceptions:** None.

### APP-043 · SQL the gateway will not classify gets no structural recommendation

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** A statement that `AnalyzeAutopilotQuery` refuses MUST NOT become an executable structural recommendation.
- **Why:** Without a family and a replayable shape there is nothing to test the change against.
- **Check:** Test `backend/tests/unit/query_autopilot/test_gateway_autopilot.py`
- **Exceptions:** None.

### APP-044 · A family shape does not authorize cohort sharing

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** Matching query shapes MUST NOT merge evidence or recommendations across principal, active role, context version, catalog and database, or policy and settings scope.
- **Why:** The same query under another role reads different rows.
- **Check:** Test `backend/tests/unit/query_autopilot/test_aggregation.py`; Test `backend/tests/unit/query_autopilot/test_snapshot_binding.py`
- **Exceptions:** None.

### APP-045 · Intent is persisted before every effect

- **Level:** MUST
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** Autopilot MUST persist an intent before every engine or payload side effect.
- **Why:** After a crash the intent is how recovery finds what may have happened.
- **Check:** Test `backend/tests/unit/query_autopilot/test_evidence_recovery.py`; Test `backend/tests/integration/test_metadata_query_autopilot.py`
- **Exceptions:** None.

### APP-046 · An uncertain submission is reconciled, not resubmitted

- **Level:** MUST
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** A submission with an uncertain outcome MUST be reconciled against the engine's state and MUST NOT be resubmitted blindly.
- **Why:** A resubmitted change may apply twice.
- **Check:** Test `backend/tests/unit/query_autopilot/test_engine_ownership.py`; Test `backend/tests/unit/query_autopilot/test_evidence_recovery.py`
- **Exceptions:** None.

### APP-047 · Lease loss leaves recoverable durable state

- **Level:** MUST
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** Losing a job lease MUST interrupt its execution and leave a recoverable durable state, without stopping the worker loop.
- **Why:** Another worker picks the job up; a dead loop stops all jobs.
- **Check:** Test `backend/tests/unit/query_autopilot/test_evidence_recovery.py`
- **Exceptions:** None.

### APP-048 · Approvals bind the exact candidate and its evidence

- **Level:** MUST
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** An approval MUST bind the exact candidate version, experiment, evidence, enrollment and policy it was given for.
- **Why:** An approval of one candidate must not apply to a changed one.
- **Check:** Test `backend/tests/unit/query_autopilot/test_snapshot_binding.py`; Test `backend/tests/unit/query_autopilot/test_acceptance_binding.py`
- **Exceptions:** None.

### APP-049 · Experiments increment the version and void earlier approvals

- **Level:** MUST
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** An experiment MUST increment the candidate version, and an approval MUST NOT be restored after an experiment or a material evidence change.
- **Why:** New evidence is a new decision for the reviewer.
- **Check:** Test `backend/tests/unit/query_autopilot/test_policy_experiments.py`
- **Exceptions:** None.

### APP-050 · Autopilot never applies a materialized-view candidate

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** Autopilot MUST NOT apply a `MATERIALIZED_VIEW` candidate in production (`require_native_apply` refuses it); its recommendation is the reviewed `CREATE DYNAMIC TABLE` statement for the table owner to run.
- **Why:** LakeSpace has no transparent rewrite onto a dynamic table, so queries keep reading the base tables until someone points them at it.
- **Check:** Test `backend/tests/unit/query_autopilot/test_gateway_dynamic_tables.py`
- **Exceptions:** None.

### APP-051 · A fixture trial does not prove row access and masking safety

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** A materialized-view or dynamic-table trial on a fixture MUST NOT be reported as proof that the change is safe under row access and masking policies.
- **Why:** The fixture's roles and policies are not the production ones.
- **Check:** Review
- **Exceptions:** None.

### APP-052 · Fixture, live, judge and production results stay separate

- **Level:** MUST
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** Autopilot reports MUST label fixture results, live measurements, judge opinions and production outcomes separately, and missing evidence MUST NOT be shown as a passing check.
- **Why:** Reviewers weigh each kind differently.
- **Check:** Test `backend/tests/unit/query_autopilot/test_live_scorecard.py`; Review
- **Exceptions:** None.

### APP-053 · The LLM judge has no execution authority

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** The LLM judge (`backend/app/modules/query_autopilot/judge.py`) MUST NOT run or approve anything and receives only a reduced, bounded projection of the evidence.
- **Why:** The judge is model output, and its input must not carry data or secrets beyond what it needs.
- **Check:** Test `backend/tests/unit/query_autopilot/test_measured_judge.py`
- **Exceptions:** None.

### APP-054 · Autopilot changes test interruption and recovery

- **Level:** MUST
- **Scope:** `backend/app/modules/query_autopilot/`
- **Rule:** An Autopilot change MUST test cancellation, stale evidence, uncertain application and compensation, lease loss and recovery between durable writes, where the change touches them.
- **Why:** These are the points where an experiment can leave an object or a claim behind.
- **Check:** CI `backend-unit`; CI `metadata-pg`; Review
- **Exceptions:** None.

## Native visualization

### APP-055 · Dataviz and the Artifact Panel share one document and query service

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Dataviz and the LakeStudio Artifact Panel MUST use the same native document and query services.
- **Why:** Two services would show the same chart differently.
- **Check:** Test `backend/tests/unit/test_native_viz_service.py`; Review
- **Exceptions:** None.

### APP-056 · A conversation link does not copy a document

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/viz/`, `backend/app/modules/agents/`
- **Rule:** Linking a dataset, chart or dashboard from a conversation MUST NOT copy it.
- **Why:** A copy drifts from the original and escapes its permissions.
- **Check:** Test `backend/tests/unit/test_viz_artifacts.py`
- **Exceptions:** None.

### APP-057 · Widget identity stays separate from chart identity

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`, `frontend/src/features/native-dataviz/`
- **Rule:** A dashboard widget MUST keep its own identity, separate from the identity of the chart it references.
- **Why:** One chart can appear in several widgets, each with its own layout.
- **Check:** Test `backend/tests/unit/test_native_viz_canvas.py`
- **Exceptions:** None.

### APP-058 · Browser contracts are generated, never hand-edited

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/contracts/`, `frontend/`
- **Rule:** Browser contracts for native visualization MUST be generated from `backend/app/modules/viz/contracts/` with `backend/scripts/generate_viz_contracts.py`, and generated schemas MUST NOT be edited by hand.
- **Why:** The generator keeps the browser and the API on the same versioned definitions.
- **Check:** CI `backend-static`; Test `backend/tests/unit/test_native_viz_contracts.py`
- **Exceptions:** None.

### APP-059 · Chart calculations are compiled by the engine

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Worksheet views and calculated fields MUST be compiled by the engine's `AnalyzeCalculations` gateway action (`lakespace_sql::calc`), called from `backend/app/modules/viz/compiler.py` and `calculated.py`, which keep no copy of the calculation language.
- **Why:** A second calculation owner in the app gives different totals for the same chart and breaks the one-engine rule.
- **Check:** Test `backend/tests/unit/test_viz_calc.py`; Test `backend/tests/unit/test_native_viz_calculation_total.py`; CI `single-engine-guard`
- **Exceptions:** None.

### APP-060 · Stored revisions are immutable and upcast on read

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Code MUST NOT rewrite a stored document revision; `backend/app/modules/viz/canvas.py` upcasts stored schema-2 dashboards to schema-3 canvases on read.
- **Why:** Revisions are history and receipts refer to them ([ADR-001](../architecture/native-dataviz/ADR-001-free-canvas.md)).
- **Check:** Test `backend/tests/unit/test_native_viz_canvas.py`; Test `backend/tests/integration/test_metadata_viz.py`
- **Exceptions:** None.

### APP-061 · Earlier operation shapes stay byte-stable

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Earlier document operation shapes MUST stay byte-stable and be adapted in `backend/app/modules/viz/operations.py`.
- **Why:** Receipts digest the submitted operation; changing its bytes breaks every earlier receipt.
- **Check:** Test `backend/tests/unit/test_native_viz_operations.py`
- **Exceptions:** None.

### APP-062 · A new document version ships upcaster, fixtures and browser mirror together

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`, `frontend/src/features/native-dataviz/`
- **Rule:** A new document schema version MUST add its upcaster, golden fixtures and the browser mirror in the same change.
- **Why:** Without all three, stored documents or the editor stop opening.
- **Check:** Test `backend/tests/unit/test_native_viz_canvas.py`; CI `frontend`; Review
- **Exceptions:** None.

### APP-063 · Dataset fields come from the authorized analyzer

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Dataset authoring MUST derive fields from the gateway analyzer authorized for the caller and from catalog identity.
- **Why:** The analyzer knows the types and the caller's access; rows do not.
- **Check:** Test `backend/tests/unit/test_native_viz_datasets.py`
- **Exceptions:** None.

### APP-064 · Types are never inferred from rows, and reflection is not permission

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Dataset code MUST NOT infer field types from result rows or treat catalog reflection as `SELECT` permission.
- **Why:** A sample hides types, and seeing a column's name does not mean the caller may read it.
- **Check:** Test `backend/tests/unit/test_native_viz_datasets.py`; Review
- **Exceptions:** None.

### APP-065 · Identity and schema are revalidated around execution

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Dataset execution MUST revalidate the source's physical identity, schema and the caller's security context before and after it runs.
- **Why:** A replaced table or a role switch during a run would otherwise show the wrong data.
- **Check:** Test `backend/tests/unit/test_native_viz_service.py`; Test `backend/tests/unit/test_native_viz_held_session.py`
- **Exceptions:** None.

### APP-066 · Replacing a source is an explicit new revision

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Replacing a dataset's source MUST create an explicit new revision.
- **Why:** Charts built on the old source must be able to see that it changed.
- **Check:** Test `backend/tests/unit/test_native_viz_datasets.py`
- **Exceptions:** None.

### APP-067 · Engine and directory I/O stay outside metadata transactions

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Gateway calls and directory lookups MUST run outside metadata transactions.
- **Why:** A slow engine call inside a transaction holds locks and connections.
- **Check:** Test `backend/tests/unit/test_native_viz_service.py`; Review
- **Exceptions:** None.

### APP-068 · The document repository owns revisions, receipts, audit and outbox

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Revision compare-and-swap, immutable references, idempotency receipts, audit and the transactional outbox for documents MUST be owned by the native document repository.
- **Why:** One owner keeps a document's change, its receipt and its events in one transaction.
- **Check:** Test `backend/tests/integration/test_metadata_viz.py`; CI `metadata-pg`
- **Exceptions:** None.

### APP-069 · An unknown mutation outcome is resolved by its receipt

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`, `frontend/src/features/native-dataviz/`
- **Rule:** A document mutation with an unknown outcome MUST be resolved through its receipt before another intent is submitted.
- **Why:** Submitting again may apply the change twice.
- **Check:** Test `backend/tests/unit/test_native_viz_operations.py`; Test `backend/tests/integration/test_metadata_viz.py`
- **Exceptions:** None.

### APP-070 · Public reads use NativeDocumentService projections

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Public reads of documents MUST go through `NativeDocumentService` projections (`backend/app/modules/viz/document_service.py`); full dataset definitions serve only internal execution and authorized draft editing.
- **Why:** The projection is what removes private definitions.
- **Check:** Test `backend/tests/unit/test_native_viz_service.py`; Test `backend/tests/unit/test_native_viz_router.py`
- **Exceptions:** None.

### APP-071 · Publication hides source SQL and metric expressions

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Publication responses MUST NOT expose a dataset's source SQL or metric expressions.
- **Why:** Viewers of a published dashboard may not be allowed to see how it is computed.
- **Check:** Test `backend/tests/unit/test_native_viz_service.py`
- **Exceptions:** None.

### APP-072 · Definitions persist; preview rows and resolved secrets never do

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Documents MUST persist definitions and provenance only, and MUST NOT persist preview rows or resolved secrets.
- **Why:** Stored rows escape the governance of later reads, and stored secrets leak with the document.
- **Check:** Test `backend/tests/unit/test_native_viz_preview.py`; Review
- **Exceptions:** None.

### APP-073 · The query service executes with exact values and the caller's identity

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Visualization queries MUST run through the shared query service, keeping exact integer and decimal values, explicit time zones, bounded admission and streaming, and the caller's identity.
- **Why:** Rounding or a guessed time zone changes the numbers a dashboard shows.
- **Check:** Test `backend/tests/unit/test_native_viz_qa_dataset_query.py`; Test `backend/tests/unit/test_native_viz_qa_time_filters.py`
- **Exceptions:** None.

### APP-074 · Unsupported semantics are rejected, not substituted

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`
- **Rule:** A chart request with unsupported or ambiguous semantics MUST be rejected instead of being answered with a substituted source, privilege, metric, type or result.
- **Why:** A substituted answer looks right and is wrong.
- **Check:** Test `backend/tests/unit/test_native_viz_qa_semantic_metrics.py`; Review
- **Exceptions:** None.

### APP-075 · Native Dataviz is the only chart and dashboard engine

- **Level:** MUST NOT
- **Scope:** `backend/`, `frontend/`
- **Rule:** Code MUST NOT add Apache Superset publication, sync or compatibility paths or any other chart and dashboard engine beside native Dataviz.
- **Why:** Superset was removed on 16 November 2026 ([historical note](../arch-17-superset.md)).
- **Check:** Review
- **Exceptions:** None.

### APP-076 · Legacy worksheet views stay read-only

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Legacy worksheet views MUST stay read-only through the viz core.
- **Why:** New charts are native Dataviz documents; legacy views are kept only to open.
- **Check:** Test `backend/tests/unit/test_viz_core.py`
- **Exceptions:** None.

### APP-077 · Historical and current viz behavior are labelled in documentation

- **Level:** MUST
- **Scope:** `docs/`, `frontend/src/features/docs/content/`
- **Rule:** Architecture and user documentation about charts and dashboards MUST label historical behavior and current behavior explicitly.
- **Why:** Readers otherwise follow instructions for removed features.
- **Check:** Review
- **Exceptions:** None.

### APP-078 · Viz changes test identity, sources, streams, privacy and unknown outcomes

- **Level:** MUST
- **Scope:** `backend/app/modules/viz/`
- **Rule:** A native visualization change MUST run the affected contract, service and HTTP tests, real PG18 revision and ACL race tests and governed source checks through the gateway, covering stale identity, role switches, revoked access, replacement sources, interrupted streams, publication privacy and unknown mutation outcomes.
- **Why:** These are the cases where documents leak or lose changes.
- **Check:** CI `backend-unit`; CI `metadata-pg`; CI `engine-stack`
- **Exceptions:** None.

### APP-079 · Metadata and fixture tests do not establish release acceptance

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/viz/`
- **Rule:** Passing metadata or fixture tests MUST NOT be reported as acceptance of an editor, a migration or a release.
- **Why:** Those need the browser, the real engine and the real data path.
- **Check:** Review
- **Exceptions:** None.
