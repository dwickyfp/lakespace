# Assistant rules

These rules cover the shared assistant loop in `backend/app/modules/assistant/`
(Astro in the Console and every LakeStudio agent), its providers, context,
budgets, tools and consent, and the LakeStudio agents, Missions and automations
in `backend/app/modules/agents/`. The scoped guides are
[assistant](../../backend/app/modules/assistant/AGENTS.md) and
[agents](../../backend/app/modules/agents/AGENTS.md). Identity, roles and
secrets inside tools also follow [security.md](security.md).

## One loop, one agent

### AI-001 · A LakeStudio turn runs one selected agent through AssistantLoop

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`, `backend/app/modules/assistant/`
- **Rule:** A LakeStudio turn MUST run exactly one selected agent through `AssistantLoop` in `backend/app/modules/assistant/service.py`.
- **Why:** One loop keeps bounds, consent, redaction and evidence checks the same for every agent.
- **Check:** Test `backend/tests/eval/test_studio_lifecycle_closure.py`; CI `backend-unit`
- **Exceptions:** None.

### AI-002 · No second inference or tool loop

- **Level:** MUST NOT
- **Scope:** `backend/`
- **Rule:** Code MUST NOT add an inference or tool loop beside `AssistantLoop`, whether for a new mode, tool, domain or the agents module.
- **Why:** A forked loop silently drops the guards the shared loop enforces.
- **Check:** Review
- **Exceptions:** None.
- **Good:** A new agent mode passes its own context and tool registry to `AssistantLoop`.
- **Bad:** A Missions helper calls the provider in its own `while` loop to run tools.

### AI-003 · Smart and Auto multi-agent behavior stays removed

- **Level:** MUST NOT
- **Scope:** `backend/`, `frontend/`
- **Rule:** Code MUST NOT reintroduce Smart/Auto multi-agent collaboration (`__smart__`, `__auto__`, their worker and delegation tools, a separate inference loop or Smart-only routes).
- **Why:** The owner removed it; its [Smart](../arch-11-smart-collaboration.md) and [Auto](../arch-08-agent-harness.md) documents are historical.
- **Check:** Review
- **Exceptions:** The owner explicitly asks for multi-agent behavior in the current task.

### AI-004 · A standalone agent runtime executes the shared loop

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`, `backend/app/worker/`
- **Rule:** An agent runtime moved into its own process MUST execute the shared `AssistantLoop`; process isolation MUST NOT restore Smart/Auto delegation.
- **Why:** Moving where the loop runs does not change which loop runs.
- **Check:** Review
- **Exceptions:** None.

### AI-005 · Historical Smart rows are kept and never written

- **Level:** MUST
- **Scope:** `backend/metadata_migrations/`, `backend/app/modules/agents/`
- **Rule:** Metadata migrations MUST preserve historical Smart rows, and runtime code MUST NOT write them or delegate from them.
- **Why:** The rows are history users may still read; writing them would restore a removed feature.
- **Check:** Test `backend/tests/integration/test_metadata_retired_agents.py`; CI `metadata-pg`
- **Exceptions:** None.

### AI-006 · LakeStudio orchestration lives in the agents module

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`, `backend/app/modules/assistant/`
- **Rule:** Agent registry and configuration, semantic grounding, resources, memory, Missions, automations and the LakeStudio turn routes MUST live in `backend/app/modules/agents/` and compose the shared loop.
- **Why:** The assistant module stays a shared engine that Astro and LakeStudio both use unchanged.
- **Check:** Review
- **Exceptions:** None.

## Providers and the stream

### AI-007 · Provider behavior stays behind the provider interfaces

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** Provider-specific behavior MUST stay behind `backend/app/modules/assistant/provider.py` and `provider_capabilities.py`.
- **Why:** The loop, tools and tests must not depend on which provider answers.
- **Check:** Review
- **Exceptions:** None.

### AI-008 · Provider reasoning is not evidence

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** A provider's reasoning MUST NOT be treated as an artifact, as evidence or as a business result.
- **Why:** Reasoning is unverified model text, not data.
- **Check:** Test `backend/tests/eval/test_live_reasoning_trajectory.py`
- **Exceptions:** None.

### AI-009 · A reasoning summary is shown live only

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`
- **Rule:** A reasoning summary returned by the provider MUST be shown only as a bounded, redacted `model_reasoning` activity (`backend/app/modules/assistant/stream_guard.py`) and MUST NOT be stored in message content or sent back to the model.
- **Why:** Storing or replaying it turns unverified text into context and history.
- **Check:** Test `backend/tests/unit/test_assistant_stream_guard.py`; Test `backend/tests/eval/test_live_reasoning_trajectory.py`
- **Exceptions:** None.

### AI-010 · Narration before a tool call carries no figures

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/assistant/`
- **Rule:** Text streamed before a tool call MUST NOT contain figures.
- **Why:** A number shown before the data is read cannot have been verified.
- **Check:** Test `backend/tests/unit/test_assistant_stream_guard.py`
- **Exceptions:** None.

### AI-011 · Answer text is published after numeric verification

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`
- **Rule:** Answer text MUST be published only after its figures pass numeric verification against tool evidence.
- **Why:** Users act on the numbers in an answer.
- **Check:** Test `backend/tests/unit/test_assistant_stream_guard.py`; CI `backend-unit`
- **Exceptions:** None.

### AI-012 · The stream publishes only bounded, redacted activity

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** The stream MUST publish only bounded, redacted intent, actions, results and verified answers.
- **Why:** The stream reaches the browser; unbounded or unredacted payloads leak data and secrets.
- **Check:** Test `backend/tests/unit/test_assistant_stream_guard.py`; Test `backend/tests/eval/test_mixed_tool_stream.py`
- **Exceptions:** None.

## Context and budgets

### AI-013 · Context is bounded by ContextManager

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** Model context MUST be built by `ContextManager` in `backend/app/modules/assistant/context.py`, which keeps the system and recent window, clears stale tool payloads and bounds earlier-turn notes; code MUST NOT replay an unbounded transcript.
- **Why:** An unbounded transcript overruns the provider's window and carries stale data into new answers.
- **Check:** Test `backend/tests/unit/test_assistant_context.py`
- **Exceptions:** None.

### AI-014 · Context overflow ends the turn explicitly

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`
- **Rule:** A turn whose context cannot fit MUST end with the `context_overflow` finish reason (`backend/app/modules/assistant/turn_outcome.py`).
- **Why:** A silent truncation gives an answer from partial context with no sign of it.
- **Check:** Test `backend/tests/eval/test_turn_outcome_trajectory.py`
- **Exceptions:** None.

### AI-015 · The loop's bounds are respected

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** The loop MUST enforce its iteration, wall-time, context-token, provider-output and per-tool bounds, including across checkpoint and resume.
- **Why:** The bounds cap cost and stop runaway turns.
- **Check:** Test `backend/tests/eval/test_iteration_cap_partial.py`; Test `backend/tests/eval/test_harness_guards_trajectory.py`
- **Exceptions:** None.

### AI-016 · Recovery does not reset consumed budgets

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** Resuming or recovering a turn MUST NOT reset the budgets it has already consumed.
- **Why:** A reset lets repeated failures run without limit.
- **Check:** Test `backend/tests/eval/test_agent_coordination_checkpoint.py`
- **Exceptions:** None.

### AI-017 · No second provider retry loop

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** Code MUST NOT add a provider retry loop beside the one the provider interface already has.
- **Why:** Nested retries multiply calls and cost and hide the real failure.
- **Check:** Review
- **Exceptions:** None.

### AI-018 · LakeStudio budgets come from settings and the agent's profile

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`
- **Rule:** A LakeStudio turn MUST apply the step, time, context and token budgets from current settings and the agent's budget profile.
- **Why:** Hard-coded budgets ignore the owner's configuration.
- **Check:** Test `backend/tests/eval/test_studio_autonomous_trajectory.py`; Review
- **Exceptions:** None.

## Tools and consent

### AI-019 · New tools join the shared registry with a classification

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** A new tool MUST be registered in the shared tool registry with the established effect or read-only classification.
- **Why:** Consent and unattended-run limits are decided from that classification.
- **Check:** Test `backend/tests/unit/test_agents_registries.py`; CI `backend-unit`
- **Exceptions:** None.

### AI-020 · Agent-selectable tools are listed in tool_catalog

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`
- **Rule:** A tool that LakeStudio agents may select MUST be exposed through `backend/app/modules/agents/tool_catalog.py`.
- **Why:** Agent settings and the loop read the catalog; a tool outside it is invisible or ungoverned.
- **Check:** Test `backend/tests/unit/test_agents_registries.py`
- **Exceptions:** None.

### AI-021 · Unknown effects or missing consent refuse the call

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** A tool call whose effect is unknown or whose required consent is missing MUST be refused.
- **Why:** Silence is not permission to change something for the user.
- **Check:** Test `backend/tests/eval/test_assistant_consent_budget.py`; Test `backend/tests/eval/test_durable_consent_trajectory.py`
- **Exceptions:** None.

### AI-022 · Only LakeStudio's interactive loop runs without the approval gate

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** Astro and unattended runs MUST run `AssistantLoop` with the approval gate on; only LakeStudio's interactive loop uses `approval_gate=False`, and it MUST audit every call as the caller.
- **Why:** The interactive user watches and owns each call; nobody watches an unattended run.
- **Check:** Test `backend/tests/eval/test_studio_autonomous_trajectory.py`; Test `backend/tests/unit/test_studio_autonomous_actions.py`
- **Exceptions:** None.

### AI-023 · Classification decides what an unattended run may call

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** An unattended run MUST call only the tools that their classification allows for unattended work.
- **Why:** With no one to approve, the classification is the only guard on effects.
- **Check:** Test `backend/tests/eval/test_automation_round1.py`
- **Exceptions:** None.

### AI-024 · Tools run with the authenticated caller's context

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** Every tool MUST receive and use the authenticated caller's security context for the data and role changes it makes.
- **Why:** A tool that acts as anyone else bypasses the caller's role and policies.
- **Check:** Test `backend/tests/eval/test_security_context_boundary.py`; Test `backend/tests/eval/test_assistant_policy_on_engine.py`
- **Exceptions:** None.

### AI-025 · Tools query through the common SQL frontend

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** Tools MUST execute queries and SQL-only validation through `backend/app/sql_frontend/`, never through their own engine or connection.
- **Why:** The frontend sends SQL to the gateway as the caller; a side path escapes governance.
- **Check:** Test `backend/tests/eval/test_studio_no_raw_sql_substitute.py`; Review
- **Exceptions:** None.

### AI-026 · Approval requests are recorded before the card is shown

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`
- **Rule:** `backend/app/modules/assistant/consent.py` MUST record each approval request through `consent_ledger.py` (PG `assistant_tool_consents`) before the approval card is shown.
- **Why:** A request that exists only in memory is lost on restart and cannot be audited.
- **Check:** Test `backend/tests/unit/test_assistant_durable_consent.py`; Test `backend/tests/integration/test_metadata_assistant_tool_consents.py`; CI `metadata-pg`
- **Exceptions:** None.

### AI-027 · Approvals are decided by compare-and-swap

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** Routes MUST decide approvals through `consent_broker.decide`, a compare-and-swap from pending, and MUST NOT call `resolve(..., True)`.
- **Why:** Two deciders racing must not both succeed.
- **Check:** Test `backend/tests/unit/test_assistant_durable_consent.py`; Test `backend/tests/unit/test_assistant_consent_ownership.py`
- **Exceptions:** None.

### AI-028 · Only the holding process runs an approved call

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`
- **Rule:** An approved tool call MUST run only in the process that holds the request, after that process claims it.
- **Why:** Running it elsewhere duplicates the effect or runs it without the held inputs.
- **Check:** Test `backend/tests/unit/test_assistant_consent_ownership.py`
- **Exceptions:** None.

### AI-029 · Secure input and uploads stay in the holder's memory

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/assistant/`
- **Rule:** Secure input, uploads, tool arguments and human answers MUST NOT be written to the consent record; secure input and uploads stay in the holding process's memory.
- **Why:** The record is durable and visible to administrators; secrets must not be.
- **Check:** Test `backend/tests/unit/test_assistant_durable_consent.py`
- **Exceptions:** None.

### AI-030 · Human-input questions stay process-local

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`
- **Rule:** Human-input questions (`backend/app/modules/assistant/human_input.py`) MUST stay in the process that asked them.
- **Why:** Their durable handoff is not built; another process cannot resume them.
- **Check:** Test `backend/tests/eval/test_human_input_trajectory.py`
- **Exceptions:** None.

### AI-031 · Ownership of approvals and cancellation is preserved

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** Only the caller who owns a turn MUST be able to approve its calls or cancel it.
- **Why:** Another user approving or cancelling a turn acts on work that is not theirs.
- **Check:** Test `backend/tests/unit/test_assistant_consent_ownership.py`; Test `backend/tests/eval/test_astro_cancellation.py`
- **Exceptions:** None.

## Evidence and trust

### AI-032 · Untrusted content keeps its trust level

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** Tool outputs, attachments, external documents, coordination text, saved prose, memory and MCP responses MUST keep their existing trust level and grant no authority to act.
- **Why:** Text from outside the user's request can carry instructions written by anyone.
- **Check:** Test `backend/tests/eval/test_external_content_is_not_evidence.py`
- **Exceptions:** None.

### AI-033 · Completion claims need verified data evidence

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** A business result or completion claim MUST rest on verified tool or data evidence with source and provenance, never on catalog listings or narrative assertions.
- **Why:** A listing shows a table exists, not what it says.
- **Check:** Test `backend/tests/eval/test_evidence_health_trajectory.py`; Test `backend/tests/eval/test_external_content_is_not_evidence.py`
- **Exceptions:** None.

### AI-034 · Provenance survives to the final answer

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`, `backend/app/modules/assistant/`
- **Rule:** Provenance MUST be carried through semantic query plans, artifacts, numeric checks and the final answer.
- **Why:** Without it a user cannot tell which query produced a number.
- **Check:** Test `backend/tests/eval/test_chart_data_provenance.py`; Test `backend/tests/unit/test_artifact_provenance.py`
- **Exceptions:** None.

## Recovery and persistence

### AI-035 · Only established failure classes are retried

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** The loop MUST retry only the established retryable failure classes and MUST treat authorization, policy, consent and secret failures as terminal.
- **Why:** Retrying a refusal either repeats the refusal or finds a way around it.
- **Check:** Test `backend/tests/eval/test_harness_guards_trajectory.py`
- **Exceptions:** None.

### AI-036 · An uncertain mutating operation is not replayed

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** After recovery or process loss the loop MUST NOT replay a mutating tool call whose outcome is uncertain, and a persisted run is not permission to replay its tools.
- **Why:** A replay can apply the same change twice.
- **Check:** Test `backend/tests/unit/test_agent_run_journal.py`; Review
- **Exceptions:** None.

### AI-037 · Loop state stays separate from the persisted journals

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** Ephemeral loop and provider state MUST stay separate from the persisted thread, artifact and run journals, and code MUST NOT add another persistence path for turns.
- **Why:** One durable record per kind keeps recovery and audit consistent.
- **Check:** Review
- **Exceptions:** None.

### AI-038 · Snapshots and public projections carry no secrets or private reasoning

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** Snapshots, public timelines and public trace projections (`backend/app/modules/agents/public_projections.py`) MUST NOT contain credentials, secret-bearing context or private provider reasoning.
- **Why:** These projections are shown to users and shared viewers.
- **Check:** Test `backend/tests/eval/test_public_route_trajectory.py`; Review
- **Exceptions:** None.

## LakeStudio agents

### AI-039 · A LakeStudio turn runs as the caller

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`
- **Rule:** A LakeStudio turn MUST run as the caller's principal, exactly one active role, auth session and security-context version.
- **Why:** The agent acts for the caller and may read only what the caller may read.
- **Check:** Test `backend/tests/eval/test_security_context_boundary.py`
- **Exceptions:** None.

### AI-040 · Agent access is revalidated before each run and handoff

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`
- **Rule:** Access to an agent (owner, shared role grant or verified access check in `backend/app/modules/agents/access.py`) MUST be revalidated before the agent runs or work is handed to it.
- **Why:** A share revoked since the last turn must stop the next one.
- **Check:** Test `backend/tests/unit/test_shared_agent_rbac.py`
- **Exceptions:** None.

### AI-041 · Sharing an agent does not share its owner's data

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/agents/`
- **Rule:** Sharing an agent MUST NOT authorize the user it is shared with to read its owner's data or private resources.
- **Why:** The shared user runs the agent with their own role, not the owner's.
- **Check:** Test `backend/tests/unit/test_shared_agent_rbac.py`; Test `backend/tests/eval/test_studio_resource_scope.py`
- **Exceptions:** None.

### AI-042 · The run journal writes through actor-bound transactions

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`
- **Rule:** `backend/app/modules/agents/run_journal.py` MUST persist turns, events and producer generations in PostgreSQL through actor-bound transactions.
- **Why:** The actor binding applies the caller's row-level security to every journal write.
- **Check:** Test `backend/tests/unit/test_agent_run_journal.py`; Test `backend/tests/integration/test_metadata_agents.py`; CI `metadata-pg`
- **Exceptions:** None.

### AI-043 · Thread admission stays on the Redis lock

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`
- **Rule:** Thread admission MUST go through `harness_repository.admission_lock`, and consent and cancellation MUST keep their process-local ownership with session affinity until their durable handoff and recovery are built.
- **Why:** Without the lock two turns run on one thread; without affinity a request reaches a process that does not hold the turn.
- **Check:** Test `backend/tests/unit/test_run_coordination.py`
- **Exceptions:** None.

### AI-044 · No fallback to rows from an earlier store

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/agents/`, `backend/app/modules/assistant/`
- **Rule:** Agent and assistant code MUST NOT read historical rows from an earlier metadata store as a fallback for PostgreSQL.
- **Why:** The migration is one-way; a fallback serves stale state.
- **Check:** Review
- **Exceptions:** None.

### AI-045 · Missions keep their admission lock, scope checks and cancellation

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`
- **Rule:** Missions MUST link to direct turns through the turn hooks and keep their admission lock, scope checks and cancellation semantics.
- **Why:** A Mission is a series of governed turns; skipping the hooks skips their checks.
- **Check:** Test `backend/tests/unit/test_studio_missions.py`
- **Exceptions:** None.

### AI-046 · Automations run as the schedule owner in the automation workload

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`, `backend/app/worker/`
- **Rule:** Automations MUST run per agent in the dedicated automation workload, as the schedule owner through the authorized worker execution account, and the task executor MUST NOT own their lifecycle.
- **Why:** Sharing the task executor's code does not make the task process responsible for an automation.
- **Check:** Test `backend/tests/eval/test_automation_action_trajectory.py`; Review
- **Exceptions:** None.

### AI-047 · Catalogs are extended, not duplicated

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`, `backend/app/modules/assistant/`
- **Rule:** A new tool, skill, resource or memory kind MUST be added to its existing catalog, not to a new one.
- **Why:** Parallel catalogs disagree about what an agent may use.
- **Check:** Review
- **Exceptions:** None.

### AI-048 · Memory and derived caches stay in owner and role scope

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`, `backend/app/modules/assistant/`
- **Rule:** Agent memory and caches derived from turns MUST be scoped to their owner and role and follow current evidence and approval rules.
- **Why:** Memory read under another role leaks what that role saw.
- **Check:** Test `backend/tests/eval/test_agent_memory.py`
- **Exceptions:** None.

### AI-049 · Platform skills declare their audience

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/skill_library/`, `backend/app/modules/assistant/`
- **Rule:** A platform skill MUST declare `audience` in its frontmatter (default `assistant`), and agent settings and LakeStudio agents MUST offer and load only skills marked `audience: assistant, agents`.
- **Why:** The default `assistant` skills (SQL authoring, account and stage administration, Astro's prose) are written for Astro only.
- **Check:** Test `backend/tests/unit/test_assistant_skill_library.py`
- **Exceptions:** None.

## Validation

### AI-050 · Loop behavior changes add scripted trajectories

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** A change to loop control flow, tools, guards, termination or retry MUST add or update scripted trajectories in `backend/tests/eval/` that assert selected tools, consent, caller context, redaction or evidence, bounds and finish reason.
- **Why:** Unit and wall-clock tests do not show what the loop decides across a whole turn.
- **Check:** CI `backend-unit`; Review
- **Exceptions:** None.

### AI-051 · Ordinary evals use fake providers and tools

- **Level:** MUST
- **Scope:** `backend/tests/eval/`
- **Rule:** Trajectories in `backend/tests/eval/` MUST use fake providers and tools and MUST run without a provider key.
- **Why:** They run on every change in CI and must be deterministic.
- **Check:** CI `backend-unit`
- **Exceptions:** Tests marked live, which are separate acceptance evidence.

### AI-052 · Overhead changes run the loop microbenchmark

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`
- **Rule:** A change to loop overhead or scheduling MUST run `backend/tests/benchmark/test_assistant_loop.py` and report the result.
- **Why:** The loop runs on every turn; small costs add up.
- **Check:** Test `backend/tests/benchmark/test_assistant_loop.py`; Review
- **Exceptions:** None.

### AI-053 · Live provider benchmarks do not replace deterministic tests

- **Level:** MUST NOT
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** A live provider benchmark MUST NOT be offered in place of the deterministic unit and trajectory tests.
- **Why:** Live results vary by provider and day and cannot gate a change.
- **Check:** Review
- **Exceptions:** None.

### AI-054 · Live provider runs report prerequisites and costs

- **Level:** MUST
- **Scope:** `backend/app/modules/assistant/`, `backend/app/modules/agents/`
- **Rule:** A task that needs live provider benchmarks MUST report their prerequisites (provider, model, key) and cost.
- **Why:** The owner decides whether a paid run is worth it.
- **Check:** Review
- **Exceptions:** None.

### AI-055 · LakeStudio changes test invalidation, admission, ownership and evidence

- **Level:** MUST
- **Scope:** `backend/app/modules/agents/`
- **Rule:** A change to LakeStudio agents MUST test each affected case among role and session invalidation, Mission admission and cancellation, automation ownership and final evidence.
- **Why:** These are the lifecycle points where a turn can run as the wrong identity or claim an unproven result.
- **Check:** Test `backend/tests/eval/test_studio_lifecycle_closure.py`; CI `backend-unit`
- **Exceptions:** None.
