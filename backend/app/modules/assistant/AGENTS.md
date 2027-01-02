# Assistant guide

Scope: `backend/app/modules/assistant/`. The
[rulebook](../../../../docs/rules/README.md) is binding here: read it and the
rules listed below before you change this code.

## What lives here

The shared assistant engine. `AssistantLoop` owns provider and tool
iteration; Astro (the Console assistant) and LakeStudio agents compose it with
their own context and tool registries. LakeStudio orchestration lives in the
sibling [agents module](../agents/AGENTS.md). The
[engine design and measurements](../../../../docs/benchmarks/nova-124-agentic-harness.md)
are a dated record; verify current behavior in this module and its tests.

| File | What it owns |
| --- | --- |
| `service.py` | `AssistantLoop`: the provider and tool loop, its bounds and its approval gate (`approval_gate`) |
| `context.py` | `ContextManager`: the finite context window sent to the provider |
| `provider.py`, `provider_capabilities.py` | Provider calls and what each provider supports |
| `registry.py`, `tools/` | The tool registry and the Astro tools |
| `tool_gate.py` | The shared schema and consent boundary for loop and supervised operations |
| `consent.py`, `consent_ledger.py` | Approval requests, recorded in PG `assistant_tool_consents`; `consent_broker` decides them |
| `human_input.py` | Questions the loop asks the user, held in the asking process |
| `stream_guard.py` | What reaches the stream: redaction, the live `model_reasoning` activity, figures held until verified |
| `guards.py`, `data_evidence.py`, `answer_contract.py` | Harness guards, data provenance and completion checks |
| `turn_outcome.py` | Finish reasons, including `context_overflow` |
| `state.py`, `repository.py`, `security.py` | The thread a turn reads and appends to, its persistence and its binding to the session |
| `skill_registry.py`, `skill_library/` | Platform skills and their `audience` frontmatter |

LakeStudio's interactive loop runs with `approval_gate=False` and audits every
call as the caller; Astro and unattended runs keep the gate.

## Rules for this scope

From [assistant.md](../../../../docs/rules/assistant.md):
- `AI-001` A LakeStudio turn runs one selected agent through AssistantLoop
- `AI-002` No second inference or tool loop
- `AI-003` Smart and Auto multi-agent behavior stays removed
- `AI-007` Provider behavior stays behind the provider interfaces
- `AI-008` Provider reasoning is not evidence
- `AI-009` A reasoning summary is shown live only
- `AI-010` Narration before a tool call carries no figures
- `AI-011` Answer text is published after numeric verification
- `AI-012` The stream publishes only bounded, redacted activity
- `AI-013` Context is bounded by ContextManager
- `AI-014` Context overflow ends the turn explicitly
- `AI-015` The loop's bounds are respected
- `AI-016` Recovery does not reset consumed budgets
- `AI-017` No second provider retry loop
- `AI-019` New tools join the shared registry with a classification
- `AI-020` Agent-selectable tools are listed in tool_catalog
- `AI-021` Unknown effects or missing consent refuse the call
- `AI-022` Only LakeStudio's interactive loop runs without the approval gate
- `AI-023` Classification decides what an unattended run may call
- `AI-024` Tools run with the authenticated caller's context
- `AI-025` Tools query through the common SQL frontend
- `AI-026` Approval requests are recorded before the card is shown
- `AI-027` Approvals are decided by compare-and-swap
- `AI-028` Only the holding process runs an approved call
- `AI-029` Secure input and uploads stay in the holder's memory
- `AI-030` Human-input questions stay process-local
- `AI-031` Ownership of approvals and cancellation is preserved
- `AI-032` Untrusted content keeps its trust level
- `AI-033` Completion claims need verified data evidence
- `AI-035` Only established failure classes are retried
- `AI-036` An uncertain mutating operation is not replayed
- `AI-037` Loop state stays separate from the persisted journals
- `AI-038` Snapshots and public projections carry no secrets or private reasoning
- `AI-049` Platform skills declare their audience
- `AI-050` Loop behavior changes add scripted trajectories
- `AI-051` Ordinary evals use fake providers and tools
- `AI-052` Overhead changes run the loop microbenchmark
- `AI-053` Live provider benchmarks do not replace deterministic tests
- `AI-054` Live provider runs report prerequisites and costs

From [security.md](../../../../docs/rules/security.md):
- `SEC-009` Caller identity propagates through every path
- `SEC-024` Caller credentials are never replaced by privileged ones
- `SEC-034` Stored secrets are never exposed

From other areas that apply here:

[architecture.md](../../../../docs/rules/architecture.md):
- `ARC-009` New capabilities extend the existing owner

[one-source.md](../../../../docs/rules/one-source.md):
- `ONE-003` No parallel implementation of an owned concept
- `ONE-004` A helper needed twice moves to one owner

[testing.md](../../../../docs/rules/testing.md):
- `TST-013` Mocks do not replace live AI evidence

## Commands

Run from `backend/`, after the backend CI gates. The full trajectory suite is
separate from the CI scorecard, which covers its registered golden scenarios:

```bash
uv run pytest tests/eval
uv run python -m tests.eval.report
```

Focused unit coverage includes context pruning, consent ownership, tool
errors, streaming and cancellation, and shared-engine consumers, for example:

```bash
uv run pytest tests/unit/test_assistant_context.py tests/unit/test_assistant_consent_ownership.py tests/unit/test_assistant_durable_consent.py tests/unit/test_assistant_stream_guard.py
```

Offline microbenchmarks, when overhead or scheduling changes:

```bash
uv run pytest tests/benchmark/test_assistant_loop.py
```

## Related guides

- [Backend](../../../AGENTS.md)
- [Agents](../agents/AGENTS.md) for LakeStudio agents, Missions and automations
- [Access control](../access_control/AGENTS.md) for data and role changes made by tools
- [SQL frontend](../../sql_frontend/AGENTS.md) for query execution and SQL-only validation
