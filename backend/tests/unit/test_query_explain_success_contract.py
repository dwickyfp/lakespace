"""Contract tests for ``success`` on ``POST /api/v1/query/explain``.

``test_query_success_contract.py`` pinned the contract on ``/query/execute``
(NOVA-14): ``success`` reflects ``QueryResult.error``, never the shape of the
result. The ``explain`` path had the identical failure site — a statement
refused before it reached the engine — but it omitted ``error=``, so
``QueryResult.success`` stayed ``True`` for a statement that never ran and the
router reported a false success.

These tests are the mirror image, for the same reason: only a request through
the real router and the real worksheet can catch a missing ``error=`` at the
refusal site ``explain`` has. Both directions are covered, because a contract
that only pins ``success=False`` on failure would pass just as well if the fix
over-blocked and never reported success at all.

Only the caller's gateway session is stubbed (``worksheet_engine_fake.py``);
refusals are produced by the worksheet's own paths, never hand-assembled.
"""

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.core.exceptions import register_exception_handlers
from app.modules.query.repository import QueryResult
from tests.unit.worksheet_engine_fake import WorksheetEngine, install

EXPLAIN_ENDPOINT = "/api/v1/query/explain"

SELECT_SQL = "SELECT 1 AS x"
STAGE_SQL = "SELECT * FROM @stage1/data.csv"
MISSING_STAGE_SQL = "SELECT * FROM @nope/data.csv"
MISSING_STAGE = "Stage nope does not exist or is not authorized"


class FakeEngine(WorksheetEngine):
    """The caller's gateway session: ``EXPLAIN`` returns the engine's plan, and
    its analysis refuses the stage ``nope``, which does not exist."""

    @property
    def calls(self) -> list[str]:
        return self.statements()


@pytest.fixture
def explain_client(monkeypatch, request):
    """The production router and worksheet, with the caller's session stubbed."""
    from app.core import deps as deps_module

    engine = FakeEngine()
    engine.refuse(r"@nope", MISSING_STAGE)
    engine.respond(r"^EXPLAIN", lambda sql: QueryResult(
        columns=["plan_type", "plan"], rows=[["logical_plan", "Projection: x"]],
        row_count=1, executed_sql=sql,
    ))
    if request.node.get_closest_marker("requires_gateway") is None:
        install(monkeypatch, engine)

    async def fake_current_user():
        return {
            "username": "analyst",
            "session_id": "sess-explain-success-contract",
            "roles": ["analyst"],  # deliberately non-admin
            "assigned_roles": ["analyst"],
            "active_role": "analyst",
            "encrypted_password": "enc",
        }

    import app.modules.query.router as router_module

    async def no_audit(**kwargs):
        return None

    monkeypatch.setattr(router_module, "write_audit_log", no_audit)
    app = FastAPI()
    register_exception_handlers(app)
    app.include_router(router_module.router, prefix="/api/v1/query")
    app.dependency_overrides[deps_module.get_current_user] = fake_current_user

    with TestClient(app, raise_server_exceptions=False) as client:
        yield client, engine


class TestFailedTranslationIsReportedAsFailure:
    """AC#1 — a stage that cannot be translated is never ``success: true``."""

    def test_unknown_stage_reports_success_false(self, explain_client):
        client, engine = explain_client
        engine.calls.clear()

        payload = client.post(EXPLAIN_ENDPOINT, json={"sql": MISSING_STAGE_SQL}).json()

        assert payload["success"] is False, "a refused statement was reported as success"
        assert payload["error"], "the failure must be explicit on the result"
        assert "nope" in payload["error"]
        assert engine.calls == [], "a statement the engine refused must not be executed"


class TestSuccessfulExplainStaysSuccessful:
    """AC#2 — the fix must not over-block a plan that was produced."""

    def test_plain_select_reports_success_true(self, explain_client):
        client, engine = explain_client

        payload = client.post(EXPLAIN_ENDPOINT, json={"sql": SELECT_SQL}).json()

        assert payload["success"] is True
        assert payload["error"] is None
        assert engine.calls == [f"EXPLAIN {SELECT_SQL}"]

    @pytest.mark.xfail(
        reason="App bug: run_worksheet(explain=True) (app/modules/query/worksheet.py, "
        "query = f'EXPLAIN {original}') prefixes EXPLAIN even when the statement already "
        "is an EXPLAIN, so the engine receives 'EXPLAIN EXPLAIN SELECT 1 AS x'",
        strict=True,
    )
    def test_existing_explain_is_not_prefixed_twice(self, explain_client):
        client, engine = explain_client
        payload = client.post(EXPLAIN_ENDPOINT, json={"sql": f"EXPLAIN {SELECT_SQL}"}).json()
        assert payload["success"] is True
        assert engine.calls == [f"EXPLAIN {SELECT_SQL}"]

    def test_stage_explain_reports_success_true(self, explain_client):
        """A plan of a stage read succeeds; the engine reads the stage itself."""
        client, engine = explain_client

        payload = client.post(EXPLAIN_ENDPOINT, json={"sql": STAGE_SQL}).json()

        assert payload["success"] is True, "a successful @stage explain read as failure"
        assert payload["error"] is None
        assert engine.calls == [f"EXPLAIN {STAGE_SQL}"]

    def test_warning_alone_never_means_failure(self, explain_client):
        """The class of bug: a non-empty ``warnings`` must not decide ``success``."""
        client, engine = explain_client
        engine.respond(r"^EXPLAIN", lambda sql: QueryResult(
            columns=["plan_type", "plan"], rows=[["logical_plan", "Projection: x"]],
            row_count=1, executed_sql=sql, warnings=["statistics are missing for orders"],
        ))

        payload = client.post(EXPLAIN_ENDPOINT, json={"sql": STAGE_SQL}).json()

        assert payload["success"] is True
        assert payload["warnings"] == ["statistics are missing for orders"]
        assert payload["error"] is None


class TestFieldSemantics:
    """``success`` stays a boolean and ``error`` states the failure directly."""

    def test_success_is_always_a_bool(self, explain_client):
        client, _engine = explain_client

        ok = client.post(EXPLAIN_ENDPOINT, json={"sql": SELECT_SQL}).json()
        failed = client.post(EXPLAIN_ENDPOINT, json={"sql": MISSING_STAGE_SQL}).json()

        assert ok["success"] is True
        assert failed["success"] is False
        assert isinstance(ok["success"], bool) and isinstance(failed["success"], bool)

    @pytest.mark.requires_gateway
    def test_response_keeps_the_fields_the_frontend_reads(self, explain_client):
        client, _engine = explain_client

        result = client.post(EXPLAIN_ENDPOINT, json={"sql": MISSING_STAGE_SQL}).json()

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
            "error",
        ):
            assert field in result, f"{field} disappeared from the response"


class TestExecuteContractIsUntouched:
    """AC#4 — NOVA-14's ``/query/execute`` behaviour is not changed by this fix.

    The mutation that matters: deleting ``error=`` from ``explain`` fails this
    module, while deleting ``error=`` from ``execute`` fails
    ``test_query_success_contract.py``. Neither fix can silently cover the other.
    """

    def test_the_refusal_site_is_shared_by_both_paths(self, explain_client):
        """Both paths mark the engine's refusal the same way — no drift."""
        client, engine = explain_client

        explain = client.post(EXPLAIN_ENDPOINT, json={"sql": MISSING_STAGE_SQL}).json()
        execute = client.post(
            "/api/v1/query/execute", json={"sql": MISSING_STAGE_SQL}
        ).json()[0]

        assert explain["success"] is False
        assert execute["success"] is False
        assert explain["error"] == execute["error"], "the two paths disagree on the reason"
        assert explain["error"] == MISSING_STAGE
        assert engine.calls == [], "a refused statement must not be executed"
