# Query Autopilot guide

Scope: `backend/app/modules/query_autopilot/`. The
[rulebook](../../../../docs/rules/README.md) is binding here: read it and the
rules listed below before you change this code.

## What lives here

Governed, deterministic query optimization and its evidence ledger.
Architecture: [arch-14](../../../../docs/arch-14-query-autopilot.md);
operations: [Query Autopilot](../../../../docs/30-query-autopilot.md).

| File | What it owns |
| --- | --- |
| `service.py`, `router.py` | Enrollment, discovery, candidates, experiments, approvals and the API |
| `runtime.py` | `AuthorizedSQL`: delegated I/O through the shared query service as the enrolled identity |
| `telemetry.py` | Bounded workload telemetry; asks the gateway for each statement's structure |
| `gateway_evidence.py`, `evidence.py`, `log_evidence.py`, `statistics_evidence.py` | Evidence read with gateway statements (`EXPLAIN`, `DESCRIBE QUERY`, `SHOW TABLE HEALTH`) |
| `aggregation.py`, `detection.py`, `enrichment.py` | Families, rollups and detectors over measured, scoped facts |
| `experiments.py`, `correctness.py`, `statistics.py` | Before and after trials with full result proofs and an independent control |
| `actions.py`, `dynamic_tables.py`, `engine_state.py` | Closed action templates, materialized-view candidates as dynamic tables, postconditions and compensation |
| `jobs.py`, `repository.py`, `metadata_repository.py` | Durable intents and leases, and control metadata in PostgreSQL |
| `judge.py` | The optional LLM review, with no execution or approval capability |
| `verification.py`, `acceptance.py` | Plan and resource pairing across an action, and the policy acceptance check |

A query's family (its fingerprint), canonical form and the mapping of its
tables onto an enrolled sandbox come from the engine: the gateway action
`AnalyzeAutopilotQuery` runs `lakespace_sql::autopilot::structure`, and the
app calls it as `autopilot_structure` (`backend/app/sql_frontend/engine/port.py`).
LakeSpace has no transparent rewrite onto a dynamic table, so a
materialized-view candidate is tried as a sandbox dynamic table and
recommended as a `CREATE DYNAMIC TABLE` statement for the table owner.

## Rules for this scope

From [app-domains.md](../../../../docs/rules/app-domains.md):
- `APP-040` Autopilot user-data SQL runs as the enrolled identity
- `APP-041` Metadata connections never execute workload data
- `APP-042` Query families and sandbox mappings come from the engine
- `APP-043` SQL the gateway will not classify gets no structural recommendation
- `APP-044` A family shape does not authorize cohort sharing
- `APP-045` Intent is persisted before every effect
- `APP-046` An uncertain submission is reconciled, not resubmitted
- `APP-047` Lease loss leaves recoverable durable state
- `APP-048` Approvals bind the exact candidate and its evidence
- `APP-049` Experiments increment the version and void earlier approvals
- `APP-050` Autopilot never applies a materialized-view candidate
- `APP-051` A fixture trial does not prove row access and masking safety
- `APP-052` Fixture, live, judge and production results stay separate
- `APP-053` The LLM judge has no execution authority
- `APP-054` Autopilot changes test interruption and recovery

From [security.md](../../../../docs/rules/security.md):
- `SEC-009` Caller identity propagates through every path
- `SEC-024` Caller credentials are never replaced by privileged ones
- `SEC-025` Service principals keep their own identity

From other areas that apply here:

[architecture.md](../../../../docs/rules/architecture.md):
- `ARC-001` The Rust engine decides what SQL means
- `ARC-003` A missing engine answer becomes a gateway action

[data-safety.md](../../../../docs/rules/data-safety.md):
- `DAT-030` Intent is persisted before an external effect
- `DAT-031` Unknown outcomes are verified, not replayed

[testing.md](../../../../docs/rules/testing.md):
- `TST-013` Mocks do not replace live AI evidence

## Commands

Run from `backend/`, after the full backend gates and the affected query,
proxy, security and real-engine trajectories:

```bash
uv run pytest tests/unit/query_autopilot
```

The real-PG Autopilot tests (`tests/integration/test_metadata_query_autopilot.py`
and `tests/integration/test_metadata_autopilot_*.py`) run in CI job
`metadata-pg`.

## Related guides

- [Backend](../../../AGENTS.md)
- [SQL frontend](../../sql_frontend/AGENTS.md)
- [Access control](../access_control/AGENTS.md)
- [Runtime](../../worker/AGENTS.md) for the worker and leases
