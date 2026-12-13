"""Explorer insights over orchestration graphs: next run, table uses, stream consumers."""
from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from app.sql_frontend.analysis.effects import PlanEffects
from app.sql_frontend.engine.analysis import AnalyzedObject, AnalyzedStatement, StatementAnalysis
from tests.unit.test_task_orchestration_api import (  # noqa: F401 - autouse fixtures
    FakeRepository,
    alice,
    bob,
    engine_role_check,
    make_client,
    restore_repository,
)

WHEN = json.dumps({
    "version": 1,
    "tree": {"op": "has_data", "stream": "db1.orders_changes"},
    "streams": {"db1.orders_changes": "s1"},
})


def _repo() -> FakeRepository:
    repo = FakeRepository()
    repo.add_task("rollup", schedule_kind="cron", schedule_expr="0 6 * * *")
    repo.tasks["rollup"]["definition"] = (
        "INSERT INTO finance.daily SELECT order_date, SUM(amount) FROM db1.orders GROUP BY 1"
    )
    repo.add_task("apply", schedule_kind="interval", schedule_expr="5 MINUTE")
    repo.tasks["apply"]["when_ast"] = WHEN
    repo.add_graph_run("r1", "db1.default.apply", started_at=datetime.now(UTC))
    return repo


class _AnalysingEngine:
    """The caller's gateway session: it answers each statement's analysis."""

    def __init__(self) -> None:
        self.opened: list[tuple[str, str, str | None]] = []
        self.analysed: list[str] = []

    def connect_as_caller(self, username, password, *, identity=None, database=None):
        engine = self

        @asynccontextmanager
        async def session():
            engine.opened.append((username, identity.active_role, database))

            class Session:
                async def analyze(self, sql):
                    engine.analysed.append(sql)
                    return StatementAnalysis(database, "public", (_insert_select(sql),), None)

            yield Session()

        return session()


def _insert_select(sql: str) -> AnalyzedStatement:
    target = AnalyzedObject("table", "finance.daily", ("finance", "public", "daily"), "write")
    return AnalyzedStatement(
        index=0, start=0, end=len(sql.encode()), line=1, column=1, kind="insert",
        effects=PlanEffects(reads_data=True, writes_data=True), read_only=False,
        transaction_control=False, session_state=False, allowed_in_transaction=True,
        carries_secret=False,
        objects=(
            AnalyzedObject("relation", "db1.orders", ("db1", "public", "orders"), "read"),
            target,
        ),
        target=target, positional_parameters=0, named_parameters=(), columns=None, error=None,
    )


def test_graph_insights_name_tables_and_next_run_without_sql(monkeypatch) -> None:
    from app.sql_frontend import engine as engine_package

    engine = _AnalysingEngine()
    monkeypatch.setattr(engine_package, "current_engine", lambda: engine)
    repo = _repo()
    client = make_client(repo, alice())
    body = client.get("/api/v1/task-orchestration/graphs/db1.default.rollup/insights").json()
    # The gateway analysed the stored SQL on the caller's own session and role.
    assert engine.analysed == [repo.tasks["rollup"]["definition"]]
    assert {(user, role) for user, role, _db in engine.opened} == {("alice", "analyst")}
    assert [item["name"] for item in body["reads"]] == ["db1.public.orders"]
    assert [item["name"] for item in body["writes"]] == ["finance.public.daily"]
    assert body["next_run_at"] is not None
    assert "SELECT" not in json.dumps(body)


def test_graph_insights_hide_another_owners_graph() -> None:
    client = make_client(_repo(), bob())
    response = client.get("/api/v1/task-orchestration/graphs/db1.default.rollup/insights")
    assert response.status_code == 404


def test_stream_consumers_list_the_graph_waiting_on_the_stream() -> None:
    client = make_client(_repo(), alice())
    body = client.get(
        "/api/v1/task-orchestration/stream-consumers",
        params={"database": "db1", "name": "orders_changes", "tz": "UTC"},
    ).json()
    assert [(item["task"], item["on_data"], item["runs_today"]) for item in body["consumers"]] == [
        ("apply", True, 1)
    ]
    other = client.get(
        "/api/v1/task-orchestration/stream-consumers",
        params={"database": "db1", "name": "other_stream"},
    ).json()
    assert other["consumers"] == []


def test_stream_consumers_are_only_the_callers_visible_graphs() -> None:
    client = make_client(_repo(), bob())
    body = client.get(
        "/api/v1/task-orchestration/stream-consumers",
        params={"database": "db1", "name": "orders_changes"},
    ).json()
    assert body["consumers"] == []


def test_graph_insights_show_failure_targets_and_recent_failures() -> None:
    from datetime import timedelta

    repo = _repo()
    graph = "db1.default.rollup"
    repo.notification_targets[graph] = [
        {"target": "#revenue", "channel": "slack", "on_event": "failure",
         "created_by": "alice", "created_at": datetime.now(UTC)},
    ]
    repo.failure_rows[graph] = [
        {"graph_run_id": "r-new", "target": "#revenue", "channel": "slack",
         "failed_at": datetime.now(UTC) - timedelta(days=2)},
        {"graph_run_id": "r-old", "target": "#revenue", "channel": "slack",
         "failed_at": datetime.now(UTC) - timedelta(days=45)},
    ]
    body = make_client(repo, alice()).get(
        f"/api/v1/task-orchestration/graphs/{graph}/insights"
    ).json()
    assert [(n["target"], n["channel"]) for n in body["notifications"]] == [("#revenue", "slack")]
    assert [f["graph_run_id"] for f in body["failures"]] == ["r-new"]


def test_notifications_are_hidden_with_the_graph() -> None:
    repo = _repo()
    repo.notification_targets["db1.default.rollup"] = [
        {"target": "#revenue", "channel": "slack", "on_event": "failure"},
    ]
    response = make_client(repo, bob()).get(
        "/api/v1/task-orchestration/graphs/db1.default.rollup/notifications"
    )
    assert response.status_code == 404


class _Writer:
    calls: list[tuple[str, list[str]]] = []

    def __init__(self, actor) -> None:
        self.actor = actor

    async def replace_notifications(self, graph_id: str, targets: list[str]) -> None:
        _Writer.calls.append((graph_id, targets))


def test_owner_role_replaces_targets_as_the_caller(monkeypatch) -> None:
    from app.modules.task_orchestration import router as orch

    async def no_audit(**_kwargs) -> None:
        return None

    _Writer.calls = []
    monkeypatch.setattr(orch, "TaskOrchestrationRepository", _Writer)
    monkeypatch.setattr(orch, "write_audit_log", no_audit)
    repo = _repo()
    for task in repo.tasks.values():
        task["owner_role"] = "analyst"
    user = {**alice(), "security_context_version": 1}
    client = make_client(repo, user)
    response = client.put(
        "/api/v1/task-orchestration/graphs/db1.default.rollup/notifications",
        json={"targets": [" #revenue ", "#revenue", "finance@example.com"]},
    )
    assert response.status_code == 200, response.text
    assert _Writer.calls == [("db1.default.rollup", ["#revenue", "finance@example.com"])]
    # Another active role is refused before anything is written.
    other = make_client(repo, {**user, "active_role": "public", "roles": ["analyst", "public"]})
    refused = other.put(
        "/api/v1/task-orchestration/graphs/db1.default.rollup/notifications",
        json={"targets": ["#revenue"]},
    )
    assert refused.status_code in {403, 404}
    assert len(_Writer.calls) == 1
