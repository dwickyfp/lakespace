"""Unit tests for heartbeat reconciliation (NOVA-37).

These prove, with fakes, that:

* a **lost node** — a running node whose worker heartbeat lapsed — is marked
  ``abandoned``, an explicit state, never success;
* a fresh node is never abandoned;
* two passes on unchanged state change nothing (idempotency);
* ``scan`` reports only genuinely pending runs for re-enqueue.
"""

from __future__ import annotations

from typing import Any

import pytest

from app.modules.task_orchestration.reconciler import Reconciler
from tests.unit.test_task_orchestration_worker import FakeRepository as WorkerRepository


class FakeRepository(WorkerRepository):
    """The reconciler-facing repository surface, in memory.

    Conditional transitions mirror the SQL ``WHERE state IN (...)`` guard so a
    repeated pass is observable as a no-op.
    """

    def __init__(self) -> None:
        self.tasks: dict[str, dict[str, Any]] = {}
        self.task_runs: dict[str, dict[str, Any]] = {}
        self.graph_runs: dict[str, dict[str, Any]] = {}
        self.stale_task_runs: list[dict[str, Any]] = []

    def add_task(self, name: str, *, owner: str = "alice") -> str:
        task_id = f"id_{name}"
        self.tasks[task_id] = {
            "id": task_id,
            "name": name,
            "created_by": owner,
            "consecutive_fail_count": 0,
        }
        return task_id

    def add_node_run(
        self,
        run_id: str,
        task_id: str,
        state: str = "running",
        *,
        graph_run_id: str = "gr1",
        started_at: Any = None,
    ) -> dict[str, Any]:
        row = {
            "id": run_id,
            "graph_run_id": graph_run_id,
            "task_id": task_id,
            "attempt": 1,
            "state": state,
            "starrocks_query_id": None,
            "error_message": None,
            "started_at": started_at,
            "lease_generation": 1,
        }
        self.task_runs[run_id] = row
        return row

    async def list_tasks(self, graph_id: str | None = None):
        return list(self.tasks.values())

    async def transition_task_run(
        self, run_id, from_states, to_state, *, query_id=None, error_message=None
    ):
        row = self.task_runs[run_id]
        if row["state"] not in from_states:
            return False
        row["state"] = to_state
        if query_id is not None:
            row["starrocks_query_id"] = query_id
        if error_message is not None:
            row["error_message"] = error_message
        return True

    async def list_graph_runs_by_state(self, states, *, limit=1000):
        return [
            r for r in self.graph_runs.values() if r["state"] in states
        ][:limit]

    async def list_stale_task_runs(self, older_than_seconds, *, limit=200):
        return self.stale_task_runs[:limit]

    async def list_stale_graph_runs(self, older_than_seconds, *, limit=200):
        return []


@pytest.fixture
def audit(monkeypatch):
    captured: list[dict[str, Any]] = []

    async def fake_audit(**kwargs):
        captured.append(kwargs)
        return "audit-id"

    monkeypatch.setattr(
        "app.modules.task_orchestration.reconciler.write_audit_log", fake_audit
    )
    return captured


class TestLostTraceSettledByHeartbeat:
    """AC #2 via the durable signal: a lapsed heartbeat settles the node.

    The engine keeps no task trace, so a lost node is settled here: ``scan``
    reports a ``RUNNING`` node whose worker heartbeat stopped and
    ``abandon_stale_nodes`` performs the conditional write with
    ``NODE_ABANDONED`` audit, independent of any engine read. This is the "task
    was running when the worker died" scenario, and it cannot fire on a healthy
    in-flight node because the worker keeps stamping its heartbeat.
    """

    async def test_stale_heartbeat_is_reported_for_abandonment(self):
        repo = FakeRepository()
        task_id = repo.add_task("A")
        node = repo.add_node_run("n1", task_id)
        repo.stale_task_runs.append(node)

        report = await Reconciler(repo, heartbeat_timeout_seconds=120).scan()

        assert report.abandoned_task_runs == ["n1"]
        assert report.abandoned_graph_runs == ["gr1"]

    async def test_abandoned_node_ids_filters_by_graph_run(self):
        repo = FakeRepository()
        task_id = repo.add_task("A")
        node = repo.add_node_run("n1", task_id, graph_run_id="gr1")
        other = repo.add_node_run("n2", task_id, graph_run_id="gr2")
        repo.stale_task_runs.extend([node, other])

        ids = await Reconciler(repo, heartbeat_timeout_seconds=120).abandoned_node_ids("gr1")

        assert ids == ["n1"]

    async def test_a_healthy_node_is_not_reported(self):
        """A node whose heartbeat is fresh is never a lost trace."""
        repo = FakeRepository()
        task_id = repo.add_task("A")
        repo.add_node_run("n1", task_id)

        report = await Reconciler(repo, heartbeat_timeout_seconds=120).scan()

        assert report.abandoned_task_runs == []

    async def test_stale_heartbeat_settles_the_node_with_audit(self, audit):
        """AC #3: the heartbeat path abandons the row, not just reports it."""
        repo = FakeRepository()
        task_id = repo.add_task("A")
        node = repo.add_node_run("n1", task_id)
        repo.stale_task_runs.append(node)

        abandoned = await Reconciler(repo, heartbeat_timeout_seconds=120).abandon_stale_nodes()

        assert [row["id"] for row in abandoned] == ["n1"]
        assert repo.task_runs["n1"]["state"] == "abandoned"
        assert [entry["action"] for entry in audit] == ["NODE_ABANDONED"]

    async def test_settling_a_stale_node_is_idempotent(self, audit):
        """AC #5: a second pass on the same stale row writes nothing."""
        repo = FakeRepository()
        task_id = repo.add_task("A")
        node = repo.add_node_run("n1", task_id)
        repo.stale_task_runs.append(node)
        reconciler = Reconciler(repo, heartbeat_timeout_seconds=120)

        first = await reconciler.abandon_stale_nodes()
        audit_count = len(audit)
        second = await reconciler.abandon_stale_nodes()

        assert [row["id"] for row in first] == ["n1"]
        assert second == []
        assert len(audit) == audit_count
        assert repo.task_runs["n1"]["state"] == "abandoned"

    async def test_a_fresh_node_is_never_abandoned(self, audit):
        repo = FakeRepository()
        task_id = repo.add_task("A")
        repo.add_node_run("n1", task_id)

        abandoned = await Reconciler(repo, heartbeat_timeout_seconds=120).abandon_stale_nodes()

        assert abandoned == []
        assert repo.task_runs["n1"]["state"] == "running"
        assert audit == []


class TestScanPendingOnly:
    """``scan`` reports only genuinely ``pending`` runs for re-enqueue.

    A ``running`` run is being executed (or is covered by the heartbeat path),
    so re-enqueueing it would be delivery churn. Separating the two also removes
    a starvation window: a shared oldest-first capped query let a long-lived
    ``running`` run hide newer ``pending`` runs from recovery.
    """

    async def test_running_run_is_not_reported_as_pending(self, audit):
        repo = FakeRepository()
        repo.graph_runs["gr_pending"] = {"id": "gr_pending", "state": "pending"}
        repo.graph_runs["gr_running"] = {"id": "gr_running", "state": "running"}

        report = await Reconciler(repo).scan()

        assert report.pending_graph_runs == ["gr_pending"]
