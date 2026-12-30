from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fakeredis.aioredis import FakeRedis
from fastapi import HTTPException

from app.core.exceptions import SessionExpiredError
from app.core.metadata_db import MetadataConflict
from app.core.redis import session_store
from app.modules.users import router
from app.modules.users.schemas import UserLockChange


@pytest.fixture
async def sessions(monkeypatch):
    async with FakeRedis(decode_responses=True) as redis:
        monkeypatch.setattr(session_store, "_redis", redis)
        yield session_store


async def sign_in(name, epoch="0"):
    return await session_store.create(
        name, "", ["analyst"], default_role="analyst", active_role="analyst",
        credential_epoch=epoch,
    )


@pytest.mark.parametrize("protected", [False, True])
async def test_serving_store_lock_preserves_revision_and_protected_accounts(
    monkeypatch, protected, sessions,
):
    first = await sign_in("sara")
    second = await sign_in("sara")
    other = await sign_in("jon")
    repo = AsyncMock()
    repo.user.return_value = {
        "user_name": "sara", "roles": ["accountadmin" if protected else "analyst"],
        "default_role": "analyst", "locked": False, "revision": 6, "has_password": True,
    }
    repo.set_locked.return_value = 7

    @asynccontextmanager
    async def transaction(actor):
        assert actor.principal == "jon"
        yield SimpleNamespace(connection=object())
        assert (await sessions.credential_epoch("sara")).startswith("pending:")
        assert await sessions.get(first) is None

    monkeypatch.setattr(router, "metadata_transaction", transaction)
    monkeypatch.setattr(router, "LakeSpaceUserRepository", lambda conn, actor: repo)
    change = UserLockChange(locked=True, expected_revision=6)
    user = {"username": "jon", "roles": ["SECURITYADMIN"], "active_role": "SECURITYADMIN"}
    if protected:
        with pytest.raises(HTTPException) as refused:
            await router.set_account_lock("sara", change, user)
        assert refused.value.status_code == 403
        repo.set_locked.assert_not_awaited()
        assert await sessions.get(first) is not None
    else:
        assert await router.set_account_lock("sara", change, user) == {
            "locked": True, "lock_revision": 7,
        }
        repo.set_locked.assert_awaited_once_with("sara", True, expected_revision=6)

        assert await sessions.get(second) is None
        assert not (await sessions.credential_epoch("sara")).startswith("pending:")
        with pytest.raises(SessionExpiredError):
            await sign_in("sara", "0")
    assert await sessions.get(other) is not None


@pytest.mark.parametrize("failure", ["revision", "redis", "commit"])
async def test_lock_failure_does_not_publish_a_success(monkeypatch, sessions, failure):
    sid = await sign_in("sara")
    repo = AsyncMock()
    repo.user.return_value = {
        "user_name": "sara", "roles": ["analyst"], "default_role": "analyst",
        "locked": False, "revision": 6, "has_password": True,
    }
    committed = False

    @asynccontextmanager
    async def transaction(actor):
        nonlocal committed
        yield SimpleNamespace(connection=object())
        if failure == "commit":
            raise RuntimeError("commit not confirmed")
        committed = True

    monkeypatch.setattr(router, "metadata_transaction", transaction)
    monkeypatch.setattr(router, "LakeSpaceUserRepository", lambda conn, actor: repo)
    if failure == "revision":
        repo.set_locked.side_effect = MetadataConflict()
    if failure == "redis":
        monkeypatch.setattr(sessions._redis, "set", AsyncMock(side_effect=RuntimeError("offline")))
    with pytest.raises(MetadataConflict if failure == "revision" else RuntimeError):
        await router.set_account_lock(
            "sara", UserLockChange(locked=True, expected_revision=6),
            {"username": "jon", "roles": ["SECURITYADMIN"], "active_role": "SECURITYADMIN"},
        )
    assert not committed
    if failure == "commit":
        assert (await sessions.credential_epoch("sara")).startswith("pending:")
        assert await sessions.get(sid) is None
    else:
        assert await sessions.get(sid) is not None
