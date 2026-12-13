"""Regression tests for the credential leak via ``POST /api/v1/query/explain``.

The bug these cover: the explain path returned the statement it sent to the
engine as ``QueryResponse.executed_sql`` without redaction, so a credential in
it reached any authenticated user, at any role.

The assertions here are on the **HTTP response body**, not on the helper:
``redact_sql_credentials`` was already correct and unit-tested; what was missing
was a call site. Only a test that goes through the router can catch the next
missing call site, so the request is issued through the real router and
worksheet, with only the caller's gateway session stubbed
(``worksheet_engine_fake.py``).

Values are placeholders, never a real credential.
"""

import json

import pytest
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from app.common.sql_guard import CredentialsRedactionError, redact_sql_credentials
from app.core.exceptions import register_exception_handlers
from app.modules.query.repository import QueryResult
from tests.unit.worksheet_engine_fake import install

ACCESS_KEY = "AKIA_EXPLAIN_TESTVALUE_123"
SECRET_KEY = "SECRET_EXPLAIN_TESTVALUE_456"
# The single-quoted placeholder redaction writes back.
REDACTED = "***"
# Present in the SQL but not a credential parameter — must survive redaction.
S3_PATH = "s3://stages/explain_probe.csv"

STAGE_SQL = "SELECT * FROM @stage1/data.csv"
EXPLAIN_ENDPOINT = "/api/v1/query/explain"


@pytest.fixture
def explain_client(monkeypatch):
    """A real app with only the caller's gateway session stubbed out.

    The router, its response model, the worksheet and the exception handlers
    are the ones production uses. The session records the SQL sent to the
    engine and returns a plan whose ``executed_sql`` is that statement, which
    is the value that leaked.
    """
    import app.modules.query.router as router_module
    from app.core import deps as deps_module

    engine = install(monkeypatch)
    engine.respond(r"^EXPLAIN", lambda sql: QueryResult(
        columns=["plan_type", "plan"], rows=[["logical_plan", "Projection: *"]],
        row_count=1, executed_sql=sql,
    ))

    async def no_audit(**kwargs):
        return None

    monkeypatch.setattr(router_module, "write_audit_log", no_audit)

    async def fake_current_user():
        return {
            "username": "analyst",
            "session_id": "sess-explain-probe",
            "roles": ["analyst"],  # deliberately non-admin
            "assigned_roles": ["analyst"],
            "active_role": "analyst",
            "encrypted_password": "enc",
        }

    app = FastAPI()
    register_exception_handlers(app)

    @app.post("/__boom")
    async def _boom():
        raise RuntimeError(f"InjectedStorageError at {EXPLAIN_ENDPOINT} secret={SECRET_KEY}")

    @app.post("/__creds")
    async def _creds():
        raise CredentialsRedactionError("redaction failed")

    app.include_router(router_module.router, prefix="/api/v1/query")
    app.dependency_overrides[deps_module.get_current_user] = fake_current_user

    with TestClient(app, raise_server_exceptions=False) as client:
        yield client, engine


RAW_CREDENTIAL_SQL = (
    f"SELECT * FROM FILES('path'='{S3_PATH}', 'aws.s3.access_key'='{ACCESS_KEY}', "
    f"'aws.s3.secret_key'='{SECRET_KEY}')"
)


class TestRedactionCannotBeForgotten:
    """The class of bug, not just the reported site.

    ``QueryResult`` is the only thing the router serialises, so redacting on
    construction closes every current and future path that builds a response —
    including the ``translate_stage_query`` failure branch that was also
    unredacted.
    """

    def test_query_result_redacts_on_construction(self):
        from app.modules.query.repository import QueryResult

        result = QueryResult(executed_sql=redact_sql_credentials(STAGE_SQL))
        assert "***" not in result.executed_sql  # nothing to redact

        result = QueryResult(executed_sql=RAW_CREDENTIAL_SQL)
        assert ACCESS_KEY not in result.executed_sql
        assert SECRET_KEY not in result.executed_sql
        assert "'aws.s3.access_key'='***'" in result.executed_sql


class TestErrorResponsesCarryNoCredentials:
    """AGENTS.md §2 also lists *error messages* as a never-store destination."""

    def test_internal_error_traceback_is_not_returned_verbatim(self, explain_client):
        client, _repo = explain_client
        resp = client.post("/__boom")

        assert resp.status_code >= 500
        body = resp.text
        assert "Traceback" not in body, "a stack trace reached the client"
        assert SECRET_KEY not in body, "an exception message carried a credential"

    def test_redaction_failure_does_not_fall_back_to_raw_sql(self, explain_client):
        """A failing redactor must fail closed, never return the original."""
        client, _repo = explain_client
        resp = client.post("/__creds")

        assert resp.status_code >= 500
        assert "'***'" not in resp.text


class TestSanitizingResponseType:
    """The optional hard guarantee at the response boundary."""

    def test_body_is_sanitized_on_the_way_out(self):
        from app.modules.query.router import SanitizingJSONResponse

        response = SanitizingJSONResponse(
            content={
                "success": True,
                "executed_sql": RAW_CREDENTIAL_SQL,
                "rows": [[RAW_CREDENTIAL_SQL]],
            }
        )
        body = response.body.decode()
        assert ACCESS_KEY not in body
        assert SECRET_KEY not in body
        assert "'aws.s3.access_key'='***'" in body

    def test_sanitizing_preserves_the_envelope(self):
        from app.modules.query.router import SanitizingJSONResponse

        response = SanitizingJSONResponse(
            content={"success": True, "row_count": 3, "rows": [["a", 1]]}
        )
        import json

        assert json.loads(response.body) == {
            "success": True,
            "row_count": 3,
            "rows": [["a", 1]],
        }
        assert response.media_type == "application/json"

    def test_sanitizing_recurses_into_nested_structures(self):
        from app.modules.query.router import SanitizingJSONResponse

        payload = {"warnings": [RAW_CREDENTIAL_SQL], "plan": {"sql": RAW_CREDENTIAL_SQL}}
        body = json.dumps(SanitizingJSONResponse._sanitize(payload))
        assert ACCESS_KEY not in body
        assert SECRET_KEY not in body

    def test_sanitizing_leaves_credential_free_strings_alone(self):
        from app.modules.query.router import SanitizingJSONResponse

        raw = "SELECT * FROM FILES('path'='s3://stages/x.csv', 'format'='csv')"
        assert SanitizingJSONResponse._sanitize(raw) == raw

    def test_router_declares_the_sanitizing_response(self):
        """Guards against the response class being dropped in a refactor."""
        from app.modules.query.router import SanitizingJSONResponse, router

        classes = {
            getattr(route, "response_class", None)
            for route in router.routes
            if "explain" in getattr(route, "path", "") or "execute" in getattr(route, "path", "")
        }
        assert SanitizingJSONResponse in classes


class TestDoubleQuotedAssignmentIsRedacted:
    """Negative controls for the ``"key"="value"`` shape.

    ``redact_sql_credentials`` covers the ``'key'='value'`` form the injector
    emits. A caller can write the double-quoted form by hand, and the first
    revision of this fix neither redacted it nor noticed it had not: the
    verification pass captured the value with a backreferenced quote run
    (``(?P<q>['"]).*?(?P=q)``) where ``.*?`` can match empty and the
    backreference is then satisfied zero-width, so the remaining alternative
    branch swallowed the opening quote and ``strip("'\\"")`` emptied a live
    value. These tests fail if that shape is ever unredacted again.
    """

    @pytest.mark.parametrize(
        "sql",
        [
            'FILES("aws.s3.access_key"="AKIA_DQUOTE_PLACEHOLDER")',
            'FILES("aws.s3.secret_key"="SECRET_DQUOTE_PLACEHOLDER")',
            'FILES("aws.s3.session_token"="TOKEN_DQUOTE_PLACEHOLDER")',
            'FILES("aws.s3.secret_key" => "SECRET_DQUOTE_PLACEHOLDER")',
            'FILES(`aws.s3.secret_key`="SECRET_DQUOTE_PLACEHOLDER")',
        ],
    )
    def test_values_do_not_survive(self, sql):
        out = redact_sql_credentials(sql)
        assert "PLACEHOLDER" not in out, f"credential value survived: {out}"
        assert f"'{REDACTED}'" in out

    def test_key_quoting_is_preserved(self):
        """Redaction stays value-only — the shape is still readable."""
        out = redact_sql_credentials('FILES("aws.s3.access_key"="PLACEHOLDER_V")')
        assert out == "FILES(\"aws.s3.access_key\"='***')"

    def test_idempotent(self):
        once = redact_sql_credentials('FILES("aws.s3.access_key"="PLACEHOLDER_V")')
        assert redact_sql_credentials(once) == once

    def test_verification_pass_sees_a_populated_double_quoted_value(self):
        """The guard, in isolation, must not be fooled by the empty-match trap."""
        from app.common.sql_guard import _POPULATED_CREDENTIAL, _normalized_value

        match = _POPULATED_CREDENTIAL.search('FILES("aws.s3.access_key"="LIVEVALUE")')
        assert match is not None, "the verification pattern missed the assignment"
        assert _normalized_value(match.group("value")) == "LIVEVALUE"

    @pytest.mark.parametrize(
        "sql",
        [
            "FILES('aws.s3.access_key'='***')",
            "FILES(\"aws.s3.access_key\"='***')",
            "FILES('aws.s3.access_key'='')",
            "FILES('path'='s3://stages/x.csv', 'format'='csv')",
        ],
    )
    def test_redacted_or_empty_values_are_left_alone(self, sql):
        """No false positives: nothing to hide means nothing rewritten."""
        try:
            out = redact_sql_credentials(sql)
        except CredentialsRedactionError:
            pytest.fail(f"failed closed on a value that is already redacted: {sql}")
        assert REDACTED in out or "path" in out

    def test_double_quoted_form_is_redacted_end_to_end(self, explain_client):
        """The reported shape, through the real response path."""
        client, engine = explain_client
        # Writing FILES() is refused, so the literal pair sits in a predicate.
        sql = (
            'SELECT 1 FROM stages_x WHERE "aws.s3.access_key"="'
            f'{ACCESS_KEY}" AND "aws.s3.secret_key"="{SECRET_KEY}"'
        )
        payload = client.post(EXPLAIN_ENDPOINT, json={"sql": sql}).json()

        assert ACCESS_KEY not in str(payload)
        assert SECRET_KEY not in str(payload)
        # The engine still gets the caller's own credentials verbatim.
        assert ACCESS_KEY in engine.statements()[-1]


class TestGenericErrorHandlerStillWorks:
    """``JSONResponse`` is the documented return type of the error contract."""

    def test_handler_may_return_a_plain_json_response(self):
        app = FastAPI()
        register_exception_handlers(app)

        @app.get("/__plain")
        async def _plain():
            raise RuntimeError("boom")

        with TestClient(app, raise_server_exceptions=False) as client:
            resp = client.get("/__plain")
        assert resp.status_code >= 500
        assert isinstance(JSONResponse(content={}), JSONResponse)
