"""The worksheet's column types and time split on ``POST /query/execute``."""

import pytest

from app.modules.query.column_types import display_type, display_types
from app.modules.query.repository import QueryResult
from tests.unit.worksheet_engine_fake import install


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("(253, 1020, 0)", "VARCHAR"),
        ("(8, 20, 0)", "BIGINT"),
        ("(246, 18, 2)", "DECIMAL(18,2)"),
        ("(246, None, None)", "DECIMAL"),
        ("(10, 10, 0)", "DATE"),
        ("(12, 19, 0)", "DATETIME"),
        ("DECIMAL(10,3)", "DECIMAL(10,3)"),
        ("BIGINT", "BIGINT"),
        ("(999, 1, 0)", ""),
        ("(not a tuple", ""),
        ("", ""),
        (None, ""),
    ],
)
def test_display_type(raw, expected):
    assert display_type(raw) == expected


def test_display_types_keeps_column_order():
    assert display_types(("(253, 4, 0)", "(246, 18, 2)")) == ["VARCHAR", "DECIMAL(18,2)"]


def test_execute_response_carries_types_and_time_split(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    import app.modules.query.router as router_module
    from app.core import deps as deps_module
    from app.core.exceptions import register_exception_handlers

    install(monkeypatch).respond(r"^SELECT", lambda sql: QueryResult(
        columns=["REGION", "REVENUE"], rows=[["EU", 1.5]], row_count=1,
        executed_sql=sql, column_types=("(253, 40, 0)", "(246, 18, 2)"),
        engine_roundtrip_ms=140.0, fetch_ms=5.0,
    ))

    async def no_audit(**kwargs):
        return None

    async def current_user():
        return {"username": "analyst", "session_id": "s", "roles": ["analyst"],
                "assigned_roles": ["analyst"], "active_role": "analyst",
                "encrypted_password": "enc"}

    monkeypatch.setattr(router_module, "write_audit_log", no_audit)
    app = FastAPI()
    register_exception_handlers(app)
    app.include_router(router_module.router, prefix="/api/v1/query")
    app.dependency_overrides[deps_module.get_current_user] = current_user
    with TestClient(app) as client:
        body = client.post("/api/v1/query/execute", json={"sql": "SELECT 1"}).json()[0]
    assert body["column_types"] == ["VARCHAR", "DECIMAL(18,2)"]
    assert body["engine_roundtrip_ms"] >= 140.0
    assert body["fetch_ms"] >= 5.0
    assert body["total_ms"] >= body["lakespace_ms"] >= 0
