"""A web session that holds no password (ADR-003 D3.3).

On the gateway engine sign-in stores no password in the Redis session: the
app opens the caller's engine session by identity assertion. Such a session
is valid.
"""

from __future__ import annotations

import fakeredis.aioredis
import pytest
from fastapi.security import HTTPAuthorizationCredentials

from app.core import deps
from app.core.redis import session_store
from app.core.security import create_access_token
from app.modules.access_control import data_tokens


class _Engine:
    def __init__(self, by_identity: bool) -> None:
        self.signs_in_by_identity = by_identity


GATEWAY = True


@pytest.fixture
async def redis(monkeypatch):
    fake = fakeredis.aioredis.FakeRedis(decode_responses=True)
    monkeypatch.setattr(session_store, "_redis", fake)
    try:
        yield fake
    finally:
        await fake.aclose()


def _on(monkeypatch, by_identity: bool) -> None:
    monkeypatch.setattr("app.sql_frontend.engine.current_engine", lambda: _Engine(by_identity))


async def _session() -> str:
    return await session_store.create(
        "alice", "", ["analyst"], default_role="analyst", active_role="analyst"
    )


async def _request_user(session_id: str) -> dict:
    token = create_access_token("alice", session_id)
    return await deps.get_current_user(
        HTTPAuthorizationCredentials(scheme="Bearer", credentials=token)
    )


async def test_a_gateway_session_without_a_password_authenticates_requests(
    redis, monkeypatch
) -> None:
    _on(monkeypatch, GATEWAY)
    session_id = await _session()
    user = await _request_user(session_id)
    assert (user["username"], user["active_role"]) == ("alice", "analyst")
    assert user["encrypted_password"] == ""


async def test_a_data_token_binds_to_a_gateway_session_without_a_password(
    redis, monkeypatch
) -> None:
    _on(monkeypatch, GATEWAY)
    session = await data_tokens.resolve_session(await _session())
    assert (session.username, session.active_role) == ("alice", "analyst")
    assert session.encrypted_password == ""
