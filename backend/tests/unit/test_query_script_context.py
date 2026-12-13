"""A web script's ``USE`` applies to the statements after it.

Each statement of a script used to run on its own pooled connection, so the
session state a ``USE`` left on one connection was gone by the next statement:
``USE pg_shop.public; SELECT ... FROM customers`` failed with "No database
selected", and with a Workspace database selected the ``USE`` was silently
ignored and the query read the wrong database. The worksheet now runs the
whole script on one gateway session of the caller.
"""

from __future__ import annotations

import pytest

from tests.unit.test_query_success_contract import (  # noqa: F401 - fixture
    EXECUTE_ENDPOINT,
    execute_client,
)


@pytest.fixture
def recording(execute_client):  # noqa: F811 - the imported fixture
    return execute_client


def test_use_selects_the_database_of_the_next_statements(recording):
    client, engine = recording
    payload = client.post(EXECUTE_ENDPOINT, json={
        "sql": "USE pg_shop.public; SELECT 1 AS x; SELECT 1 AS x",
        "database": "analytics",
    }).json()

    assert [r["success"] for r in payload] == [True, True, True]
    assert [(r.sql, r.database) for r in engine.executed] == [
        ("USE pg_shop.public", "analytics"),
        ("SELECT 1 AS x", "pg_shop"),
        ("SELECT 1 AS x", "pg_shop"),
    ]
    # One session holds the script, so its USE reaches the statements after it.
    assert len(engine.opened) == 1


@pytest.fixture
def quiet_audit(monkeypatch):
    from app.modules.query.service import query_service

    async def _no_audit(**_kwargs):
        return None

    monkeypatch.setattr(query_service, "_audit_engine_result", _no_audit)
    return query_service


@pytest.mark.asyncio
async def test_preflight_honours_set_catalog_default_clearing_the_database(quiet_audit):
    refusal = await quiet_audit.preflight_script(
        ["SET CATALOG default_catalog", "CREATE STREAM s1 ON TABLE t"],
        username="u",
        database="QA_DB",
    )
    assert refusal is not None


def test_web_script_use_then_stream_passes_preflight(recording):
    """The whole-script preflight of ``execute_statements`` follows the USE too."""
    client, _ = recording
    payload = client.post(EXECUTE_ENDPOINT, json={
        "sql": "USE QA_DB; CREATE STREAM s1 ON TABLE t",
    }).json()
    assert "active database is required" not in str(payload)


def test_empty_script_has_an_error_code(recording):
    client, engine = recording
    payload = client.post(EXECUTE_ENDPOINT, json={"sql": "  ;  "}).json()
    assert payload[0]["success"] is False
    assert payload[0]["error_code"] == "syntax_error"
    assert engine.executed == []


@pytest.mark.asyncio
async def test_proxy_preflight_refuses_the_script_when_gateway_cannot_answer(quiet_audit):
    from unittest.mock import AsyncMock

    session = AsyncMock()
    session.analyze.side_effect = ConnectionError("down")
    refused = await quiet_audit.preflight_script(
        ["select 1", "select 2"], username="u", gateway_session=session,
    )
    assert refused.error == "Engine preflight is unavailable"
    session.analyze.assert_awaited_once_with("select 1")
