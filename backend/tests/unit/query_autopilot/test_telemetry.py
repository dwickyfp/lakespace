from unittest.mock import AsyncMock

import pytest

from app.modules.query_autopilot.telemetry import EXECUTION, Collector, ExecutionIdentity, purpose


@pytest.mark.asyncio
async def test_queue_is_bounded_and_failure_does_not_retry_user_work():
    c = Collector(1)
    args = dict(
        identity=ExecutionIdentity(),
        sql="select id from t",
        source="web",
        status="success",
        elapsed_ms=1,
        kwargs={"username": "alice", "role": "analyst"},
    )
    c.observe(**args)
    c.observe(**args)
    assert c.accepted == 1 and c.dropped == 1
    with purpose("diagnostic"):
        c.observe(**args)
    assert c.dropped == 1
    repo = AsyncMock()
    repo.observations.side_effect = RuntimeError("offline")
    await c.flush(repo)
    assert repo.observations.call_count == 1
    assert c.dropped == 2 and c.queue.empty()


def test_native_role_unavailable_is_observed_but_cannot_be_enrolled():
    from app.modules.query_autopilot.models import Enrollment
    from tests.unit.query_autopilot.test_policy_experiments import fixtures

    collector = Collector()
    collector.observe(
        identity=ExecutionIdentity(),
        sql="SELECT 1",
        source="web",
        status="success",
        elapsed_ms=1,
        kwargs={"username": "alice"},
    )
    observation = collector.queue.get_nowait()
    assert observation.scope.active_role is None
    _, enrollment, _ = fixtures()
    with pytest.raises(ValueError, match="explicit named active role"):
        Enrollment.model_validate({**enrollment.model_dump(), "scope": observation.scope})


async def test_audit_metadata_failure_does_not_fallback_or_claim_durable_telemetry(monkeypatch):
    from app.common import audit
    from app.core.metadata_db import MetadataUnavailable

    write = AsyncMock(side_effect=MetadataUnavailable())
    monkeypatch.setattr(audit, "_persist", write)
    identity = ExecutionIdentity()
    token = EXECUTION.set(identity)
    try:
        with pytest.raises(MetadataUnavailable):
            await audit.write_audit_log(
                event_type="QUERY", user_name="alice", action="SELECT", object_type="QUERY",
                object_name="query", status="SUCCESS",
            )
        write.assert_awaited_once()
        assert identity.audit_ids == []
    finally:
        EXECUTION.reset(token)


async def test_policy_epoch_is_frozen_at_query_start_and_isolates_cohorts(monkeypatch):
    """A query keeps the policy epoch it started under, even if it changes
    while the query runs; the next query starts a new cohort."""
    from app.modules.query import service as query_module
    from app.modules.query.repository import QueryResult
    from app.modules.query_autopilot import telemetry
    from app.modules.query_autopilot.telemetry import QueryShape

    c = Collector()
    monkeypatch.setattr(telemetry, "collector", c)
    shape = QueryShape("family-orders", "SELECT id FROM orders", True, False, None)

    async def execute(*, sql, username, role, database, next_epoch):
        # The gateway classified the statement while it ran (analyze_workload).
        EXECUTION.get().gateway_shape = shape
        c.policy_revision = next_epoch
        return QueryResult(columns=["id"], rows=[[1]], row_count=1)

    observed = query_module._observe_sql_execution(execute)
    kwargs = {"username": "alice", "role": "analyst", "database": "analytics"}
    c.policy_revision = "3:58:2"
    await observed(sql="SELECT id FROM orders", next_epoch="3:59:2", **kwargs)
    earlier = c.queue.get_nowait()
    await observed(sql="SELECT id FROM orders", next_epoch="3:59:2", **kwargs)
    later = c.queue.get_nowait()
    assert earlier.scope.policy_revision == "3:58:2"
    assert later.scope.policy_revision == "3:59:2"
    assert earlier.family_id == later.family_id
    assert earlier.scope.cohort_id != later.scope.cohort_id


@pytest.mark.parametrize("shutdown_drain", [False, True])
async def test_process_collector_binds_service_identity_and_preserves_user_scope(
    monkeypatch, shutdown_drain,
):
    import asyncio

    from app.core.metadata_actor import acting_as, current_actor
    from app.modules.access_control.security_context import SecurityContext
    from app.modules.query_autopilot import runtime
    from app.modules.query_autopilot.repository import TELEMETRY_ACTOR

    caller = SecurityContext("caller", "ANALYST", session_id="login", security_context_version=8)
    collector = Collector()
    collector.observe(identity=ExecutionIdentity(), sql="SELECT 42", source="web",
                      status="success", elapsed_ms=1,
                      kwargs={"username": "caller", "role": "ANALYST",
                              "security_context_version": 8})
    stop = asyncio.Event()
    if shutdown_drain:
        stop.set()
    observed = []

    async def get_policy(*args):
        assert current_actor() == TELEMETRY_ACTOR
        return {}

    async def save(batch):
        assert current_actor() == TELEMETRY_ACTOR
        observed.extend(batch)
        stop.set()

    repo = AsyncMock()
    repo.get.side_effect = get_policy
    repo.page.return_value = []
    repo.observations.side_effect = save
    monkeypatch.setattr(runtime, "current_policy_revision", AsyncMock(return_value="revision"))
    with acting_as(caller):
        async with asyncio.timeout(1):
            await collector.run(stop, repo)
        assert current_actor() == caller
    assert collector.persisted == 1 and collector.failed_batches == 0
    assert len(observed) == 1
    assert observed[0].scope.principal == "caller"
    assert observed[0].scope.active_role == "ANALYST"
    assert observed[0].scope.security_context_version == 8


_CORRELATION_SQL = (
    "SELECT LAST_QUERY_ID() AS lakespace_engine_query_id, "
    "CATALOG() AS lakespace_catalog, DATABASE() AS lakespace_database"
)


@pytest.mark.asyncio
async def test_collector_reports_running_only_while_its_loop_runs():
    import asyncio

    c = Collector()
    repo = AsyncMock()
    repo.get.return_value = None
    repo.page.return_value = []
    stop = asyncio.Event()
    task = asyncio.create_task(c.run(stop, repo))
    await asyncio.sleep(0)
    assert c.running and c.collects_workload()
    with purpose("diagnostic"):
        assert not c.collects_workload()
    stop.set()
    await task
    assert not c.running and not c.collects_workload()
