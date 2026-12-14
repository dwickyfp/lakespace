
import pytest

from app.modules.query.repository import QueryResult
from app.modules.query.service import QueryService


@pytest.mark.requires_gateway
@pytest.mark.asyncio
async def test_query_service_regular_sql_runs_on_the_callers_session(
    monkeypatch, caller_sessions,
):
    service = QueryService()
    caller_sessions.respond(r"^SELECT 1$", QueryResult(
        columns=["1"], rows=[[1]], row_count=1, executed_sql="SELECT 1",
    ))
    statuses: list[str] = []

    async def fake_audit_log(**kwargs):
        statuses.append(kwargs["status"])

    monkeypatch.setattr("app.modules.query.service.session_password", lambda _: "secret",
        raising=False,
    )
    monkeypatch.setattr("app.modules.query.service.write_audit_log", fake_audit_log)
    monkeypatch.setattr("app.modules.query.native.write_audit_log", fake_audit_log)

    result = await service.execute(role="analyst",
        sql="SELECT 1",
        username="analyst",
        encrypted_password="encrypted",
    )

    assert result.rows == [[1]]
    assert caller_sessions.statements() == ["SELECT 1"]
    assert statuses == ["SUCCESS"]


@pytest.mark.requires_gateway
@pytest.mark.asyncio
async def test_query_service_execute_statements_continues_until_error(monkeypatch):
    service = QueryService()
    seen: list[str] = []

    async def fake_execute(**kwargs):
        seen.append(kwargs["sql"])
        if kwargs["sql"] == "SELECT fail":
            raise ValueError("boom")
        return QueryResult(columns=["ok"], rows=[[kwargs["sql"]]], row_count=1)

    monkeypatch.setattr(service, "execute", fake_execute)

    results = await service.execute_statements(role="analyst",
        sql="SELECT 1; SELECT 2; SELECT fail; SELECT 3",
        username="analyst",
        encrypted_password="encrypted",
    )

    assert seen == ["SELECT 1", "SELECT 2", "SELECT fail"]
    assert len(results) == 3
    assert results[-1].warnings == ["boom"]
