"""User administration on the LakeSpace engine (``LakeSpaceUserAdmin``) on PG18.

The users router sends its user endpoints here on LakeSpace. These tests drive
it as an administrator through the web login against the real user and policy
stores: create with roles and one default role, list and detail in the
StarRocks response shapes, update in one transaction, password reset with a
forced change that ends the user's sessions, drop, and the refusals (protected users, StarRocks-only
properties, a host, the last accountadmin, a non-administrator).
"""

from __future__ import annotations

import pytest
from fakeredis.aioredis import FakeRedis

from app.core import metadata_runtime, metadata_scope
from app.core.metadata_db import (
    MetadataConflict,
    MetadataIntegrityViolation,
    MetadataPermissionDenied,
)
from app.core.redis import session_store
from app.modules.auth import session_roles
from app.modules.auth.user_ddl import apply_user_statement
from app.modules.auth.user_store import LakeSpaceUserRepository
from app.modules.users import lakespace_users
from app.modules.users.lakespace_users import LakeSpaceUserAdmin, UserAdminError
from app.modules.users.router import set_account_lock
from app.modules.users.schemas import UserCreate, UserLockChange, UserUpdate
from app.sql_frontend.engine.analysis import UserStatement
from tests.integration.test_metadata_bootstrap import environment  # noqa: F401
from tests.integration.test_metadata_policy_roles import (  # noqa: F401
    ADMIN,
    person,
    store,
)

pytestmark = pytest.mark.metadata_pg

PASSWORD = "correct horse battery 7"


@pytest.fixture
async def admin(store, monkeypatch):  # noqa: F811
    web = await store.database("web")
    monkeypatch.setattr(lakespace_users, "metadata_db", lambda: web)
    monkeypatch.setattr(metadata_runtime, "metadata_db", lambda: web)
    # Creating a user joins or opens a metadata transaction on the same store.
    monkeypatch.setattr(metadata_scope, "metadata_db", lambda: web)
    # A revoked role is published to the user's open sessions, read on the same store.
    monkeypatch.setattr(session_roles, "metadata_db", lambda: web)

    async def no_logins(self):
        return {"ana": "2026-12-06 09:00:00+00:00"}

    monkeypatch.setattr(LakeSpaceUserAdmin, "_last_logins", no_logins)
    for role in ("analyst", "reader"):
        await store.create(role)
    # A password change ends the user's sessions in the session store.
    async with FakeRedis(decode_responses=True) as redis:
        monkeypatch.setattr(session_store, "_redis", redis)
        yield LakeSpaceUserAdmin()


def _create(name="ana", roles=("reader",), default="analyst", **extra):
    return UserCreate(username=name, password=PASSWORD, granted_roles=list(roles),
                      default_role_mode="explicit", default_roles=[default], **extra)


async def test_a_user_is_created_listed_and_read_in_the_starrocks_shapes(admin) -> None:
    created = await admin.create(ADMIN, _create())
    assert created == {
        "username": "ana", "host": "%", "identity": "'ana'@'%'", "is_protected": False,
        "roles": ["analyst", "reader"], "default_roles": ["analyst"],
        "default_role_mode": "explicit", "auth_plugin": None, "auth_mode": "native_password",
        "password_enabled": True, "last_login": None, "properties": {},
        # The account lock and the revision a lock change is checked against.
        "locked": False, "lock_revision": 1,
    }
    listed = {u["username"]: u for u in await admin.list_users(ADMIN)}
    assert listed["ana"] == {**created, "last_login": "2026-12-06 09:00:00+00:00"}

    detail = await admin.detail(ADMIN, "ana")
    assert [g["name"] for g in detail["grants"]] == ["analyst", "reader"]
    assert await admin.grants(ADMIN, "ana") == [
        "GRANT ROLE analyst TO USER ana", "GRANT ROLE reader TO USER ana",
    ]
    assert (await admin.default_roles(ADMIN, "ana"))["roles"] == ["analyst"]
    assert (await admin.authentication(ADMIN, "ana"))["password_enabled"] is True
    with pytest.raises(UserAdminError, match="not found"):
        await admin.detail(ADMIN, "nobody")


async def test_an_update_is_one_transaction(admin, store) -> None:  # noqa: F811
    # ana starts with analyst only, so READER is a new grant.
    await admin.create(ADMIN, _create(roles=()))
    done = await admin.update(ADMIN, "ana", UserUpdate(
        granted_roles_add=["READER"], granted_roles_remove=["analyst"],
        default_role_mode="explicit", default_roles=["reader"], password="a new passphrase 8",
    ))
    assert done == ["GRANT ROLE reader", "SET DEFAULT ROLE reader", "REVOKE ROLE analyst",
                    "SET PASSWORD"]
    async with store.transaction(ADMIN) as connection:
        row = await LakeSpaceUserRepository(connection, ADMIN).user("ana")
    assert (row["roles"], row["default_role"], row["must_change_password"]) == (
        ["reader"], "reader", True
    )
    # Removing the default role without moving it is refused at commit, and
    # nothing of the update stays.
    with pytest.raises(MetadataIntegrityViolation):
        await admin.update(ADMIN, "ana", UserUpdate(
            granted_roles_add=["analyst"], granted_roles_remove=["reader"],
        ))
    async with store.transaction(ADMIN) as connection:
        assert (await LakeSpaceUserRepository(connection, ADMIN).user("ana"))["roles"] == [
            "reader"
        ]


async def test_reset_and_drop(admin, store) -> None:  # noqa: F811
    await admin.create(ADMIN, _create())
    async with store.transaction(ADMIN) as connection:
        repo = LakeSpaceUserRepository(connection, ADMIN)
        user = await repo.user("ana")
        # Not the creation password: a password may not repeat one of the last three.
        await repo.set_password("ana", "another passphrase 9",
                                expected_revision=int(user["revision"]),
                                must_change_password=False)
    session = await session_store.create(
        "ana", "", ["analyst"], default_role="analyst", active_role="analyst"
    )
    password = await admin.reset_password(ADMIN, "ana")
    assert len(password) == 16 and password.isalnum()
    # The reset ended the user's session, and sign-in is open again.
    assert await session_store.get(session) is None
    assert not (await session_store.credential_epoch("ana")).startswith("pending:")
    async with store.transaction(ADMIN) as connection:
        assert (await LakeSpaceUserRepository(connection, ADMIN).user("ana"))[
            "must_change_password"
        ] is True
    renewed = await session_store.create(
        "ana", "", ["analyst"], default_role="analyst", active_role="analyst",
        credential_epoch=await session_store.credential_epoch("ana"),
    )
    assert await session_store.get(renewed) is not None
    await admin.drop(ADMIN, "ana")
    assert await session_store.get(renewed) is None
    assert not (await session_store.credential_epoch("ana")).startswith("pending:")
    assert "ana" not in {u["username"] for u in await admin.list_users(ADMIN)}
    with pytest.raises(UserAdminError):
        await admin.drop(ADMIN, "ana")


async def test_lock_and_user_ddl_end_sessions_across_unlock_and_recreation(admin) -> None:
    caller = {
        "username": ADMIN.principal, "roles": ["ACCOUNTADMIN"],
        "active_role": "ACCOUNTADMIN", "session_id": ADMIN.session_id,
    }

    async def session():
        return await session_store.create(
            "ana", "", ["analyst"], default_role="analyst", active_role="analyst",
            credential_epoch=await session_store.credential_epoch("ana"),
        )

    created = await admin.create(ADMIN, _create())
    revision = created["lock_revision"]
    sid = await session()
    with pytest.raises(MetadataConflict):
        await set_account_lock(
            "ana", UserLockChange(locked=True, expected_revision=revision + 1), caller,
        )
    assert await session_store.get(sid) is not None
    locked = await set_account_lock(
        "ana", UserLockChange(locked=True, expected_revision=revision), caller,
    )
    assert await session_store.get(sid) is None
    await set_account_lock(
        "ana", UserLockChange(locked=False, expected_revision=locked["lock_revision"]), caller,
    )
    assert await session_store.get(sid) is None
    next_sid = await session()
    for disabled in (True, False):
        await apply_user_statement(
            UserStatement(action="set", name="ana", properties={"DISABLED": disabled}), ADMIN,
        )
        assert await session_store.get(next_sid) is None
    last_sid = await session()
    await apply_user_statement(UserStatement(action="drop", name="ana", properties={}), ADMIN)
    await admin.create(ADMIN, _create())
    assert await session_store.get(last_sid) is None
    assert await session_store.get(await session()) is not None


async def test_refusals(admin) -> None:
    with pytest.raises(PermissionError):
        await admin.create(ADMIN, _create(name="lakespace_admin"))
    with pytest.raises(UserAdminError, match="session properties"):
        await admin.create(ADMIN, _create(database="sales"))
    with pytest.raises(UserAdminError, match="no host"):
        await admin.create(ADMIN, _create(host="10.0.0.1"))
    with pytest.raises(PermissionError):
        await admin.reset_password(ADMIN, "root")
    with pytest.raises(MetadataPermissionDenied):
        await admin.create(person("pat", "analyst"), _create(name="pat2"))
    # The last unlocked accountadmin holder is never dropped.
    await admin.create(ADMIN, _create(name="ada", roles=(), default="accountadmin"))
    with pytest.raises(MetadataPermissionDenied):
        await admin.drop(ADMIN, "ada")


async def test_http_lock_revokes_access_and_renewal_across_unlock_and_drop(
    admin, monkeypatch,
) -> None:
    import secrets

    from fastapi import FastAPI
    from httpx import ASGITransport, AsyncClient

    from app.core.config import settings
    from app.core.exceptions import register_exception_handlers
    from app.core.security import create_access_token
    from app.modules.auth.router import router as auth_router
    from app.modules.users.router import router as users_router

    monkeypatch.setattr(settings, "SECRET_KEY", secrets.token_urlsafe(32))
    app = FastAPI()
    register_exception_handlers(app)
    app.include_router(auth_router, prefix="/api/v1/auth")
    app.include_router(users_router, prefix="/api/v1/users")

    async def headers(name, role):
        sid = await session_store.create(
            name, "", [role], default_role=role, active_role=role,
            credential_epoch=await session_store.credential_epoch(name),
        )
        return {"Authorization": "Bearer " + create_access_token(name, sid)}

    created = await admin.create(ADMIN, _create())
    operator = await headers(ADMIN.principal, ADMIN.active_role)
    original = await headers("ana", "analyst")
    target = "/api/v1/users/ana"
    sessions = "/api/v1/auth/profile/sessions"
    renew = "/api/v1/auth/renew"
    async with AsyncClient(transport=ASGITransport(app), base_url="http://test") as client:
        async def expired(auth):
            assert (await client.get(sessions, headers=auth)).status_code == 401
            assert (await client.post(renew, headers=auth)).status_code == 401

        assert (await client.get(sessions, headers=original)).status_code == 200
        issued = await client.post(renew, headers=original)
        assert issued.status_code == 200
        renewed = {"Authorization": "Bearer " + issued.json()["access_token"]}
        change = {"locked": True, "expected_revision": created["lock_revision"]}
        lock = target + "/account-lock"
        assert (await client.put(lock, json=change, headers=original)).status_code == 403
        locked = await client.put(lock, json=change, headers=operator)
        assert locked.status_code == 200
        await expired(original)
        await expired(renewed)
        unlock = {"locked": False, "expected_revision": locked.json()["lock_revision"]}
        assert (await client.put(lock, json=unlock, headers=operator)).status_code == 200
        await expired(original)
        fresh = await headers("ana", "analyst")
        assert (await client.get(sessions, headers=fresh)).status_code == 200
        assert (await client.delete(target, headers=operator)).status_code == 204
        await expired(fresh)
        await admin.create(ADMIN, _create())
        await expired(fresh)
        assert (await client.get(sessions, headers=operator)).status_code == 200
