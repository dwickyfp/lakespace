# LakeStudio agents guide

Scope: `backend/app/modules/agents/`. The
[rulebook](../../../../docs/rules/README.md) is binding here: read it and the
rules listed below before you change this code.

## What lives here

Agent registry and configuration, semantic grounding, resources, memory,
Missions, automations and the LakeStudio turn routes. A LakeStudio turn runs
one selected agent through the shared `AssistantLoop` of the
[assistant module](../assistant/AGENTS.md). The architecture is
[governed Studio](../../../../docs/arch-15-governed-studio.md).

| File | What it owns |
| --- | --- |
| `router.py`, `studio_router.py`, `studio_service.py` | LakeStudio turn routes, identity, role options and preferences |
| `registry.py`, `tool_catalog.py`, `tool_policy.py` | Per-agent tool registries, the agent-selectable tool catalog and platform tool policy |
| `skill_catalog.py`, `personal_skills.py` | Platform skills offered to agents and caller-owned skills |
| `access.py`, `sharing.py` | Agent access verification and sharing |
| `run_journal.py` | The durable turn journal in PostgreSQL (turns, events, producer generations) |
| `harness_repository.py`, `run_coordination.py` | Redis coordination: thread admission (`admission_lock`) |
| `mission.py`, `mission_router.py` | Missions over existing journals and Intelligence records |
| `automations.py`, `automation_jobs.py`, `turns.py` | Scheduled agent runs, each occurrence persisted before it runs the loop |
| `memory.py`, `resources.py`, `knowledge.py` | Scoped agent memory, explicit resource scope and knowledge |
| `semantic/` | Semantic grounding for agents |
| `public_projections.py` | Public Mission transport and sanitized replay |
| `artifact_provenance.py`, `artifact_repository.py` | Artifacts and their provenance |

Smart/Auto multi-agent collaboration (`__smart__`, `__auto__`, its worker and
delegation tools) was removed. Its architecture documents
([Smart](../../../../docs/arch-11-smart-collaboration.md),
[Auto](../../../../docs/arch-08-agent-harness.md)) are historical, and
historical Smart rows stay in metadata with no writer. Consent and
cancellation are owned by the process running the turn; a turn keeps session
affinity until their durable handoff is built.

Platform skills declare `audience` in frontmatter. The default `assistant`
means Astro only (SQL authoring, account and stage administration, Astro's
prose); today only `native-ml` is marked `audience: assistant, agents`.
Older agent configurations that name other skills are ignored.

## Rules for this scope

From [assistant.md](../../../../docs/rules/assistant.md):
- `AI-001` A LakeStudio turn runs one selected agent through AssistantLoop
- `AI-002` No second inference or tool loop
- `AI-003` Smart and Auto multi-agent behavior stays removed
- `AI-004` A standalone agent runtime executes the shared loop
- `AI-005` Historical Smart rows are kept and never written
- `AI-006` LakeStudio orchestration lives in the agents module
- `AI-018` LakeStudio budgets come from settings and the agent's profile
- `AI-020` Agent-selectable tools are listed in tool_catalog
- `AI-022` Only LakeStudio's interactive loop runs without the approval gate
- `AI-032` Untrusted content keeps its trust level
- `AI-033` Completion claims need verified data evidence
- `AI-034` Provenance survives to the final answer
- `AI-036` An uncertain mutating operation is not replayed
- `AI-038` Snapshots and public projections carry no secrets or private reasoning
- `AI-039` A LakeStudio turn runs as the caller
- `AI-040` Agent access is revalidated before each run and handoff
- `AI-041` Sharing an agent does not share its owner's data
- `AI-042` The run journal writes through actor-bound transactions
- `AI-043` Thread admission stays on the Redis lock
- `AI-044` No fallback to rows from an earlier store
- `AI-045` Missions keep their admission lock, scope checks and cancellation
- `AI-046` Automations run as the schedule owner in the automation workload
- `AI-047` Catalogs are extended, not duplicated
- `AI-048` Memory and derived caches stay in owner and role scope
- `AI-049` Platform skills declare their audience
- `AI-050` Loop behavior changes add scripted trajectories
- `AI-055` LakeStudio changes test invalidation, admission, ownership and evidence

From [security.md](../../../../docs/rules/security.md):
- `SEC-009` Caller identity propagates through every path
- `SEC-010` Delegated state is revalidated at checkpoints
- `SEC-024` Caller credentials are never replaced by privileged ones
- `SEC-046` Sandboxed code receives no infrastructure credentials

From other areas that apply here:

[architecture.md](../../../../docs/rules/architecture.md):
- `ARC-001` The Rust engine decides what SQL means
- `ARC-003` A missing engine answer becomes a gateway action

[one-source.md](../../../../docs/rules/one-source.md):
- `ONE-003` No parallel implementation of an owned concept
- `ONE-004` A helper needed twice moves to one owner
- `ONE-005` A move deletes the old implementation in the same pull request

## Commands

Run from `backend/`, after the backend CI gates:

```bash
uv run pytest tests/unit/test_agent_run_journal.py tests/unit/test_run_coordination.py tests/unit/test_studio_missions.py tests/unit/test_shared_agent_rbac.py
uv run pytest tests/eval/test_security_context_boundary.py tests/eval/test_studio_lifecycle_closure.py
uv run python -m tests.eval.report
```

## Related guides

- [Backend](../../../AGENTS.md)
- [Assistant](../assistant/AGENTS.md) for the shared loop, tools and consent
- [Access control](../access_control/AGENTS.md)
- [Runtime](../../worker/AGENTS.md) when moving process ownership
- [Frontend](../../../../frontend/AGENTS.md) and its browser and layout gates for LakeStudio UI changes
