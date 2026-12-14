"""The object browser tree lists what the caller's gateway session lists."""

from __future__ import annotations

from contextlib import asynccontextmanager

import pytest

# ── On the gateway engine ─────────────────────────────────────


class _Table:
    def __init__(self, database: str, schema: str, name: str, table_type: str) -> None:
        self.database, self.schema, self.name, self.table_type = (
            database, schema, name, table_type
        )


class _Caller:
    def __init__(self, tables, *, unreachable: bool = False) -> None:
        self._tables = tables
        self.unreachable = unreachable

    async def tables(self):
        return self._tables


def _on_gateway(monkeypatch, caller: _Caller) -> list[dict]:
    from app.modules.objects import service as service_module

    opened: list[dict] = []

    @asynccontextmanager
    async def metadata(user):
        opened.append(user)
        yield caller

    monkeypatch.setattr(service_module, "on_gateway", lambda: True, raising=False)
    monkeypatch.setattr(service_module, "caller_metadata", metadata)
    return opened


USER = {"username": "alice", "active_role": "analyst", "session_id": "sid"}


async def test_on_the_gateway_the_tree_counts_what_the_callers_session_lists(monkeypatch):
    from app.modules.objects.service import ObjectService

    opened = _on_gateway(monkeypatch, _Caller([
        _Table("sales", "public", "orders", "TABLE"),
        _Table("sales", "q1", "lines", "TABLE"),
        _Table("sales", "public", "v_orders", "VIEW"),
        _Table("hr", "public", "emp", "TABLE"),
    ]))
    tree = await ObjectService().browse_tree(
        username="alice", encrypted_password="", user=USER
    )
    assert tree == [
        {"name": "hr", "table_count": 1, "view_count": 0, "mv_count": 0, "total_objects": 1},
        {"name": "sales", "table_count": 2, "view_count": 1, "mv_count": 0,
         "total_objects": 3},
    ]
    assert opened == [USER]  # the caller's own session, nothing else


async def test_on_the_gateway_another_role_is_refused_not_switched(monkeypatch):
    from app.core.exceptions import InsufficientRoleError
    from app.modules.objects.service import ObjectService

    opened = _on_gateway(monkeypatch, _Caller([]))
    with pytest.raises(InsufficientRoleError):
        await ObjectService().browse_tree(
            username="alice", encrypted_password="", role="admin", user=USER
        )
    with pytest.raises(InsufficientRoleError):
        await ObjectService().browse_tree(username="alice", encrypted_password="")
    assert opened == []


async def test_on_the_gateway_an_unreachable_listing_is_an_error_not_an_empty_tree(
    monkeypatch,
):
    from app.core.exceptions import EngineQueryError
    from app.modules.objects.service import ObjectService

    _on_gateway(monkeypatch, _Caller([], unreachable=True))
    with pytest.raises(EngineQueryError) as failed:
        await ObjectService().browse_tree(username="alice", encrypted_password="", user=USER)
    assert failed.value.status_code == 503

