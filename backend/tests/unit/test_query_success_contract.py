"""Contract tests for ``success`` on ``POST /api/v1/query/execute``.

The contract: a statement the engine rejected is never reported ``success:
true``, and a statement that succeeded is never reported ``success: false``.

Nothing pinned this before. ``grep -rn "success" backend/tests/`` contained no
assertion that a failure reports ``success=false``, and the mutation

    sed -i 's/success=not is_error,/success=True,/' app/modules/query/router.py

left all 549 tests green — the field the frontend renders its failure marker
from (``frontend/src/features/workspaces/index.tsx``) was free to break
silently.

The old predicate inferred failure from the *shape* of the result
(``bool(warnings) and not columns and row_count == 0``), which misreported a
successful write that returns no rows and carries a notice. These tests
therefore cover both directions — they are what makes the shape predicate
impossible to reintroduce.

Requests go through the real router and the real worksheet on the caller's
gateway session; only that session (``worksheet_engine_fake.py``) and the
session lookup are stubbed. ``QueryResult`` objects for refusals and failures
are produced by the worksheet's own paths, never hand-assembled, so a
regression in how a path marks failure fails these tests.
"""

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.core.exceptions import EngineQueryError, register_exception_handlers
from app.modules.query.repository import QueryResult
from tests.unit.worksheet_engine_fake import WorksheetEngine, install

EXECUTE_ENDPOINT = "/api/v1/query/execute"

SELECT_SQL = "SELECT 1 AS x"
BAD_SQL = "SELECT * FROM no_such_table_zzz"


class FakeEngine(WorksheetEngine):
    """The caller's gateway session (``worksheet_engine_fake``).

    It answers a query with its rows and a write with no rows and its affected
    rows, and raises ``EngineQueryError`` for a statement the engine rejects
    while running it, set with ``fail_with``.
    """

    fail_with: EngineQueryError | None = None

    @property
    def calls(self) -> list[str]:
        return self.statements()

    def _answer(self, sql):
        if self.fail_with is not None:
            raise self.fail_with
        return super()._answer(sql)


@pytest.fixture
def execute_client(monkeypatch, request):
    """The production router and worksheet, with the caller's session stubbed."""
    import app.modules.query.router as router_module
    from app.core import deps as deps_module

    engine = FakeEngine()
    if request.node.get_closest_marker("requires_gateway") is None:
        install(monkeypatch, engine)

    async def no_audit(**kwargs):
        return None

    monkeypatch.setattr(router_module, "write_audit_log", no_audit)

    async def fake_current_user():
        return {
            "username": "analyst",
            "session_id": "sess-success-contract",
            "roles": ["analyst"],
            "assigned_roles": ["analyst"],
            "active_role": "analyst",
            "encrypted_password": "enc",
        }

    app = FastAPI()
    register_exception_handlers(app)
    app.include_router(router_module.router, prefix="/api/v1/query")
    app.dependency_overrides[deps_module.get_current_user] = fake_current_user

    with TestClient(app, raise_server_exceptions=False) as client:
        yield client, engine


class TestFailureIsReportedAsFailure:
    """AC#1 — a statement the engine rejected is never ``success: true``.

    The failure is raised by the engine and turned into an error result by
    ``QueryService.execute_statements`` (the path ``service.py`` documents as
    "Stops on first error"). Nothing is hand-assembled here.
    """

    @pytest.mark.requires_gateway
    def test_failed_statement_is_marked_with_its_own_reason(self, execute_client):
        client, engine = execute_client
        engine.fail_with = EngineQueryError("SQL error: Unknown table 'no_such_table_zzz'")

        payload = client.post(EXECUTE_ENDPOINT, json={"sql": BAD_SQL}).json()

        assert len(payload) == 1
        assert payload[0]["success"] is False, "a failed statement was reported as success"
        assert payload[0]["error"], "the failure must be explicit on the result"
        assert "no_such_table_zzz" in payload[0]["error"]
        assert engine.calls == [BAD_SQL], "the statement must have reached the engine"

    def test_connection_error_reports_success_false(self, execute_client):
        client, engine = execute_client
        engine.fail_with = EngineQueryError("Connection error: gone away")

        payload = client.post(EXECUTE_ENDPOINT, json={"sql": SELECT_SQL}).json()

        assert payload[0]["success"] is False
        assert "gone away" in payload[0]["error"]

    def test_a_statement_the_engine_refuses_never_runs(self, execute_client):
        """The engine's analysis refuses before anything runs — still a failure."""
        client, engine = execute_client
        engine.refuse(r"@missing", "Stage missing does not exist or is not authorized")

        payload = client.post(
            EXECUTE_ENDPOINT, json={"sql": "SELECT * FROM @missing/data.csv"}
        ).json()

        assert payload[0]["success"] is False
        assert payload[0]["error"] == "Stage missing does not exist or is not authorized"
        assert engine.calls == [], "a statement the engine refused must not be executed"


class TestMultiStatementIsScoredPerStatement:
    """AC#2 — ``SELECT 1; SELECT bad`` is ``[true, false]``, not contaminated."""

    def test_first_statement_succeeds_second_fails(self, execute_client):
        client, engine = execute_client

        engine.respond(
            "no_such_table", EngineQueryError("SQL error: Unknown table 'no_such_table_zzz'")
        )

        payload = client.post(EXECUTE_ENDPOINT, json={"sql": f"{SELECT_SQL}; {BAD_SQL}"}).json()

        assert [item["success"] for item in payload] == [True, False]
        assert payload[0]["error"] is None
        assert payload[1]["error"], "the failing statement must carry its own error"
        assert [item["original_sql"] for item in payload] == [SELECT_SQL, BAD_SQL]
        assert engine.calls == [SELECT_SQL, BAD_SQL], "both statements ran, in order"

    def test_successful_pair_is_true_true(self, execute_client):
        client, _engine = execute_client

        payload = client.post(EXECUTE_ENDPOINT, json={"sql": "SELECT 1; SELECT 2"}).json()

        assert [item["success"] for item in payload] == [True, True]


class TestSuccessfulWriteStaysSuccessful:
    """AC#4 — the direction that was actually broken in production.

    A write succeeds with no ``description`` (``columns=[]``, ``row_count=0``)
    and a notice in ``warnings``. The old shape predicate read all three as
    failure.
    """

    def test_non_fatal_warning_alone_never_means_failure(self, execute_client):
        """The class of bug, not just one statement.

        Any result carrying a warning with no rows must still report success
        when the statement itself did not fail.
        """
        client, engine = execute_client
        engine.respond(r"^DROP", lambda sql: QueryResult(
            affected_rows=0, executed_sql=sql, warnings=["UNDROP TABLE t restores it"],
        ))

        # A destructive statement reaches the engine only once the caller has
        # confirmed it; ``DROP TABLE`` then returns no ``description`` at all.
        payload = client.post(
            EXECUTE_ENDPOINT, json={"sql": "DROP TABLE t", "confirm_destructive": True}
        ).json()

        assert engine.calls == ["DROP TABLE t"]
        assert payload[0]["success"] is True
        assert payload[0]["warnings"] == ["UNDROP TABLE t restores it"]
        assert payload[0]["columns"] == [] and payload[0]["row_count"] == 0

    def test_unconfirmed_destructive_statement_is_not_success(self, execute_client):
        """Refused before execution is still a failure, and says why."""
        client, engine = execute_client

        payload = client.post(EXECUTE_ENDPOINT, json={"sql": "DROP TABLE t"}).json()

        assert engine.calls == [], "the refused statement must not reach the engine"
        assert payload[0]["success"] is False
        assert payload[0]["needs_confirmation"] is True
        assert "confirmation" in payload[0]["error"].lower()

    def test_a_load_with_a_notice_and_no_rows_is_success(self, execute_client):
        client, engine = execute_client
        engine.respond(r"^COPY INTO", lambda sql: QueryResult(
            affected_rows=42, executed_sql=sql, warnings=["1 file was already loaded"],
        ))

        payload = client.post(
            EXECUTE_ENDPOINT, json={"sql": "COPY INTO t FROM @stage1/data.csv"}
        ).json()

        assert payload[0]["success"] is True
        assert payload[0]["affected_rows"] == 42
        assert payload[0]["warnings"] == ["1 file was already loaded"]
        assert payload[0]["columns"] == [] and payload[0]["row_count"] == 0


class TestFieldSemantics:
    """``success`` stays a boolean and ``error`` states the failure directly."""

    def test_success_is_always_a_bool(self, execute_client):
        client, engine = execute_client
        engine.fail_with = EngineQueryError("SQL error: boom")
        failed = client.post(EXECUTE_ENDPOINT, json={"sql": BAD_SQL}).json()
        engine.fail_with = None
        ok = client.post(EXECUTE_ENDPOINT, json={"sql": SELECT_SQL}).json()

        assert ok[0]["success"] is True
        assert failed[0]["success"] is False
        assert isinstance(ok[0]["success"], bool) and isinstance(failed[0]["success"], bool)

    def test_response_keeps_the_fields_the_frontend_reads(self, execute_client):
        """``success`` etc. stay present — the frontend renders this payload."""
        client, engine = execute_client
        engine.fail_with = EngineQueryError("SQL error: boom")

        result = client.post(EXECUTE_ENDPOINT, json={"sql": BAD_SQL}).json()[0]

        for field in (
            "success",
            "columns",
            "rows",
            "row_count",
            "affected_rows",
            "elapsed_ms",
            "original_sql",
            "executed_sql",
            "warnings",
            "destructive",
            "needs_confirmation",
            "error",
        ):
            assert field in result, f"{field} disappeared from the response"


class TestEngineFailureCannotBeLaunderedIntoSuccess:
    """No path from a real engine error to ``success: true``."""

    @pytest.mark.parametrize(
        "message",
        [
            "SQL error: Unknown table 't'",
            "Connection error: (2006, 'server has gone away')",
            "Access denied for user 'analyst'",
        ],
    )
    def test_error_message_never_yields_success_true(self, execute_client, message):
        client, engine = execute_client
        engine.fail_with = EngineQueryError(message)

        payload = client.post(EXECUTE_ENDPOINT, json={"sql": BAD_SQL}).json()

        assert payload[0]["success"] is False
