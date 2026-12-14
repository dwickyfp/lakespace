"""Per-call-site regression tests for the data-egress guard (NOVA-86, AC2).

The shared guard is unit-tested in ``test_sql_guard_egress.py``. These tests pin
the *wiring*: each user-facing path must consult the guard **before** it hands
the statement to the engine. A test on the guard function alone stays green if a
future refactor removes the ``guard_sql`` call from a router, which is exactly
the regression AC2 exists to prevent.

Each test stubs the engine boundary and asserts it was never reached.
"""

import pytest

from app.core.exceptions import ForbiddenSQLError
from app.modules.query.repository import QueryResult
from app.modules.query.service import QueryService

#: One representative payload per clause family. The shared guard's own module
#: covers the full matrix; here the point is that the path refuses at all.
EGRESS_PAYLOADS = [
    "SELECT 1 INTO OUTFILE 's3://b/x' FORMAT AS CSV",
    "SELECT 1 INTO FILES('path'='s3://b/x')",
    "SELECT 1 INTO @stage1.x.csv",
    "SELECT 1 INTO@stage1.x.csv",
]


class RecordingRepo:
    """Stub repository that records the SQL handed to the engine."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    async def execute_as_user(self, sql, **kwargs):
        self.calls.append(sql)
        return QueryResult(executed_sql=sql, columns=["v"], rows=[[1]], row_count=1)


@pytest.fixture
def query_service(monkeypatch):
    """A QueryService with a recording repo and no real audit/decrypt."""
    svc = QueryService()
    repo = RecordingRepo()
    svc._repo = repo

    async def no_audit(**kwargs):
        return None

    monkeypatch.setattr("app.modules.query.service.write_audit_log", no_audit)
    monkeypatch.setattr("app.modules.query.service.session_password", lambda value: "pw")
    return svc, repo


# ── query/service.py:217 — POST /api/v1/query/execute ───────────────────────


@pytest.mark.parametrize("sql", EGRESS_PAYLOADS)
async def test_query_execute_refuses_egress_before_the_engine(query_service, sql):
    svc, repo = query_service
    with pytest.raises(ForbiddenSQLError):
        await svc.execute(role="analyst", sql=sql, username="analyst", encrypted_password="enc")
    assert repo.calls == [], "the engine was reached with an egress statement"


@pytest.mark.parametrize("sql", EGRESS_PAYLOADS)
async def test_query_execute_refuses_egress_even_when_destructive_is_confirmed(query_service, sql):
    # ``confirm_destructive`` is for DROP/TRUNCATE, not for consenting to egress.
    svc, repo = query_service
    with pytest.raises(ForbiddenSQLError):
        await svc.execute(role="analyst",
            sql=sql,
            username="analyst",
            encrypted_password="enc",
            confirm_destructive=True,
        )
    assert repo.calls == []


@pytest.mark.requires_gateway
async def test_query_execute_still_runs_an_ordinary_select(query_service, caller_sessions):
    # The over-block control: a plain SELECT must still reach the engine.
    svc, _repo = query_service
    await svc.execute(role="analyst", sql="SELECT 1", username="analyst", encrypted_password="enc")
    assert caller_sessions.statements() == ["SELECT 1"]


async def test_query_explain_refuses_egress_before_the_engine(query_service):
    # ``query/service.py:949`` — the EXPLAIN path consults the same guard.
    svc, repo = query_service
    with pytest.raises(ForbiddenSQLError):
        await svc.explain(role="analyst",
            sql="SELECT 1 INTO OUTFILE 's3://b/x'",
            username="analyst",
            encrypted_password="enc",
        )
    assert repo.calls == []
