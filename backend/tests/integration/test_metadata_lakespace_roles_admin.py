"""Role administration on the LakeSpace engine (``LakeSpaceRoleAdmin``) on PG18.

The users router sends its role endpoints here on LakeSpace. These tests drive
it as an administrator through the web login against the real policy and user
stores: roles listed with their flags, created and dropped, the hierarchy and
users as members in the StarRocks response shape, and the ACCOUNTADMIN guards
and the store's refusals. Privileges are listed through the caller's engine
session (``SHOW GRANTS TO ROLE``), stood in for here by a session that lists
none; their shape is tested in ``tests/unit/test_users_lakespace_privileges.py``
and the engine's answer in ``lakespace-gateway``.
"""

from __future__ import annotations

import pytest
from fakeredis.aioredis import FakeRedis

from app.core.metadata_db import MetadataIntegrityViolation, MetadataPermissionDenied
from app.core.redis import session_store
from app.modules.auth import session_roles
from app.modules.auth.user_store import LakeSpaceUserRepository
from app.modules.users import lakespace_roles
from app.modules.users.lakespace_roles import LakeSpaceRoleAdmin, RoleAdminError
from tests.integration.test_metadata_bootstrap import environment  # noqa: F401
from tests.integration.test_metadata_policy_roles import (  # noqa: F401
    ADMIN,
    person,
    store,
)

pytestmark = pytest.mark.metadata_pg


class _NoGrants:
    """The caller's engine session, listing no grants."""

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def cursor(self, dicts: bool = False):
        return self

    async def execute(self, sql: str) -> None:
        assert sql.startswith("SHOW GRANTS TO ROLE ")

    async def fetchall(self) -> list:
        return []


@pytest.fixture
async def admin(store, monkeypatch):  # noqa: F811
    web = await store.database("web")
    monkeypatch.setattr(lakespace_roles, "metadata_db", lambda: web)
    monkeypatch.setattr(lakespace_roles, "_caller_session", lambda actor: _NoGrants())
    # A revoked role is published to the holders' open sessions.
    monkeypatch.setattr(session_roles, "metadata_db", lambda: web)
    async with FakeRedis(decode_responses=True) as redis:
        monkeypatch.setattr(session_store, "_redis", redis)
        yield LakeSpaceRoleAdmin()


async def test_roles_are_created_listed_and_dropped(admin, store) -> None:  # noqa: F811
    assert await admin.create_role(ADMIN, " Analyst ") == "analyst"
    with pytest.raises(RoleAdminError, match="already exists"):
        await admin.create_role(ADMIN, "ANALYST")
    roles = {r["name"]: r for r in await admin.list_roles(ADMIN)}
    assert roles["accountadmin"] == {"name": "accountadmin", "is_builtin": True,
                                     "is_protected": True, "is_mutable": False}
    assert roles["analyst"] == {"name": "analyst", "is_builtin": False,
                                "is_protected": False, "is_mutable": True}

    await admin.drop_role(ADMIN, "Analyst")
    assert "analyst" not in {r["name"] for r in await admin.list_roles(ADMIN)}
    with pytest.raises(RoleAdminError, match="does not exist"):
        await admin.drop_role(ADMIN, "analyst")
    with pytest.raises(PermissionError):
        await admin.drop_role(ADMIN, "ACCOUNTADMIN")


async def test_members_are_users_and_the_hierarchy(admin, store) -> None:  # noqa: F811
    for role in ("reader", "analyst", "senior"):
        await admin.create_role(ADMIN, role)
    # GRANT reader TO ROLE analyst; GRANT analyst TO ROLE senior.
    await admin.add_member(ADMIN, "analyst", member_type="role", member="reader")
    await admin.add_member(ADMIN, "senior", member_type="role", member="analyst")
    async with store.transaction(ADMIN) as connection:
        await LakeSpaceUserRepository(connection, ADMIN).create_user(
            "ana", roles=["reader"], default_role="reader"
        )
    await admin.add_member(ADMIN, "analyst", member_type="user", member="ana")

    members = await admin.members(ADMIN, "ANALYST")
    assert members == {
        "users": [{"username": "ana", "host": "%", "identity": "'ana'@'%'"}],
        "nested_roles": ["reader"],
        "parent_roles": ["senior"],
    }
    detail = await admin.detail(ADMIN, "analyst")
    assert (detail["name"], detail["is_mutable"], detail["members"]) == (
        "analyst", True, members
    )
    with pytest.raises(MetadataIntegrityViolation):  # a cycle
        await admin.add_member(ADMIN, "reader", member_type="role", member="senior")
    with pytest.raises(PermissionError):
        await admin.add_member(ADMIN, "analyst", member_type="role", member="accountadmin")

    await admin.remove_member(ADMIN, "analyst", member_type="user", member="ana")
    await admin.remove_member(ADMIN, "senior", member_type="role", member="analyst")
    with pytest.raises(RoleAdminError):
        await admin.remove_member(ADMIN, "senior", member_type="role", member="analyst")
    members = await admin.members(ADMIN, "analyst")
    assert (members["users"], members["parent_roles"]) == ([], [])
    # A role a user still holds is not dropped, and the refusal says who holds it.
    with pytest.raises(RoleAdminError, match=r"still granted to 1 user \(.+\)\. Revoke it"):
        await admin.drop_role(ADMIN, "reader")


async def test_only_administrators_change_roles(admin, store) -> None:  # noqa: F811
    with pytest.raises(MetadataPermissionDenied):
        await admin.create_role(person("pat", "analyst"), "not_allowed")
    with pytest.raises(MetadataPermissionDenied):
        await admin.list_roles(person("pat", "analyst"))


_ROLES = "/api/v1/users/roles"
_MEMBERS = f"{_ROLES}/analyst/members"
_ASSIGN = "/api/v1/users/ana/roles"
_READER = {"member_type": "role", "member_name": "reader"}


@pytest.fixture
async def role_http(admin, store, monkeypatch):  # noqa: F811
    import secrets

    from fastapi import FastAPI
    from httpx import ASGITransport, AsyncClient

    from app.core.config import settings
    from app.core.exceptions import register_exception_handlers
    from app.core.security import create_access_token
    from app.modules.users.router import router

    monkeypatch.setattr(settings, "SECRET_KEY", secrets.token_urlsafe(32))
    app = FastAPI()
    register_exception_handlers(app)
    app.include_router(router, prefix="/api/v1/users")

    await store.create("reader")
    roles = ["accountadmin", "reader"]
    async with store.transaction() as connection:
        users = LakeSpaceUserRepository(connection, ADMIN)
        for name, grants in (("operator", roles), ("ana", ["reader"])):
            await users.create_user(
                name, roles=grants, default_role="reader",
                password=secrets.token_urlsafe(32), must_change_password=False,
            )

    async def headers(active):
        sid = await session_store.create(
            "operator", "", roles, active_role=active, default_role="reader",
            role_epoch=await session_store.role_epoch("operator"),
            credential_epoch=await session_store.credential_epoch("operator"),
        )
        return {"Authorization": "Bearer " + create_access_token("operator", sid)}

    async with AsyncClient(transport=ASGITransport(app), base_url="http://test") as client:
        yield client, await headers("accountadmin"), await headers("reader")


async def test_http_role_hierarchy_and_audit(role_http, store):  # noqa: F811
    client, operator, _ = role_http
    client.headers.update(operator)
    created = await client.post(_ROLES, json={"role_name": "Analyst"})
    assert created.status_code == 201 and created.json()["role"] == "analyst"
    listing = await client.get(_ROLES)
    assert listing.status_code == 200
    assert {r["name"] for r in listing.json()["roles"]} == set(await store.roles())

    assert (await client.post(_MEMBERS, json=_READER)).status_code == 201
    assert (await client.get(_MEMBERS)).json()["members"]["nested_roles"] == ["reader"]
    reader = await client.get(f"{_ROLES}/reader/members")
    assert reader.json()["members"]["parent_roles"] == ["analyst"]
    removed = await client.request("DELETE", _MEMBERS, json=_READER)
    assert removed.status_code == 200
    assert removed.json() == {"message": "Member revoked from role 'analyst'"}
    assert (await client.get(_MEMBERS)).json()["members"]["nested_roles"] == []
    assert (await client.delete(f"{_ROLES}/analyst")).status_code == 204
    assert "analyst" not in await store.roles()
    assert [(e["action"], e["user_name"]) for e in await store.events("analyst")] == [
        ("CREATE_ROLE", "operator"), ("GRANT_ROLE", "operator"),
        ("REVOKE_ROLE", "operator"), ("DROP_ROLE", "operator"),
    ]


async def test_http_user_role_aliases_share_membership_and_fence_the_holder(role_http, store):  # noqa: F811
    client, operator, _ = role_http
    client.headers.update(operator)
    await store.create("analyst")
    assigned = await client.post(_ASSIGN, json={"role": "analyst"})
    assert assigned.status_code == 201
    members = (await client.get(_MEMBERS)).json()["members"]
    assert [u["username"] for u in members["users"]] == ["ana"]
    assert (await client.delete(f"{_ROLES}/analyst")).status_code == 400

    sid = await session_store.create(
        "ana", "", ["analyst", "reader"], default_role="reader", active_role="analyst",
        role_epoch=await session_store.role_epoch("ana"),
    )
    assert (await client.delete(f"{_ASSIGN}/analyst")).status_code == 204
    assert (await client.get(_MEMBERS)).json()["members"]["users"] == []
    session = await session_store.get(sid)
    assert session["roles"] == ["reader"]
    assert session["active_role"] is None
    assert session["security_context_version"] == 2


async def test_http_invalid_role_changes_preserve_grants(role_http, store):  # noqa: F811
    client, operator, _ = role_http
    client.headers.update(operator)
    await store.create("analyst")
    revision = await store.revision()
    assert (await client.post(_ROLES, json={"role_name": "ANALYST"})).status_code == 400
    assert (await client.delete(f"{_ROLES}/missing")).status_code == 400
    assert (await client.get(f"{_ROLES}/%20/members")).status_code == 400
    assert (await client.post(_MEMBERS, json={"member_type": "role"})).status_code == 422
    assert (await client.request("DELETE", _MEMBERS, json=_READER)).status_code == 400
    assert (await client.post(_ASSIGN, json={"role": " "})).status_code == 400
    assert (await client.delete(f"{_ASSIGN}/analyst")).status_code == 400
    assert (await client.delete(f"{_ROLES}/AccountAdmin")).status_code == 403
    protected = {"member_type": "role", "member_name": "AccountAdmin"}
    assert (await client.post(_MEMBERS, json=protected)).status_code == 403
    assert await store.revision() == revision
    assert (await client.get(_MEMBERS)).json()["members"]["users"] == []


async def test_http_inactive_admin_and_stale_metadata_refuse_every_role_route(
    role_http, store,  # noqa: F811
):
    from uuid import uuid4

    client, operator, reader = role_http
    await store.create("analyst")
    await store.create("unused")
    await store.grant("reader", "analyst")
    assigned = await client.post(_ASSIGN, headers=operator, json={"role": "analyst"})
    assert assigned.status_code == 201
    revision = await store.revision()
    requests = [
        ("GET", _ROLES, None),
        ("POST", _ROLES, {"role_name": "writer"}),
        ("DELETE", f"{_ROLES}/unused", None),
        ("GET", _MEMBERS, None),
        ("POST", _MEMBERS, {"member_type": "role", "member_name": "unused"}),
        ("DELETE", _MEMBERS, _READER),
        ("POST", _ASSIGN, {"role": "unused"}),
        ("DELETE", f"{_ASSIGN}/analyst", None),
    ]
    for method, path, body in requests:
        response = await client.request(method, path, json=body, headers=reader)
        assert response.status_code == 403, (method, path)
        assert response.json()["type"] == "InsufficientRoleError"
    assert await store.revision() == revision

    change_epoch = "UPDATE lakespace_meta.deployment_state SET metadata_epoch=%s"
    await store.environment.admin.execute(change_epoch, (str(uuid4()),))
    try:
        for method, path, body in requests:
            response = await client.request(method, path, json=body, headers=operator)
            assert response.status_code == 503, (method, path)
            assert response.json() == {
                "type": "MetadataSchemaMismatch",
                "detail": "Metadata schema or epoch does not match this deployment",
            }
    finally:
        await store.environment.admin.execute(change_epoch, (store.epoch,))
    assert await store.revision() == revision
    assert "unused" in await store.roles()
    members = (await client.get(_MEMBERS, headers=operator)).json()["members"]
    assert members["nested_roles"] == ["reader"]
    assert [u["username"] for u in members["users"]] == ["ana"]
