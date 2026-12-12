"""Sessions re-read their roles in every process that serves requests, on PG17 (0140).

Only the web login reads the user store's tables (0065), but the query
process serves the worksheet, refreshes a session whose roles changed and
publishes a role statement run there. ``session_user_roles`` gives the user
themself or an administrator a user's default role and role names, nothing
else; ``users_reaching_role`` gives an administrator the users who reach a
role through the hierarchy. Both run on the web and query logins only, for a
USER actor; the query login still reads no user store table; the migration
reverses.
"""

from __future__ import annotations

from uuid import uuid4

import psycopg
import pytest

from app.core.metadata_migrations import migrate, revert
from tests.integration.test_metadata_admin_roles_any_case import _directory
from tests.integration.test_metadata_bootstrap import environment  # noqa: F401
from tests.integration.test_metadata_policy_roles import (  # noqa: F401
    ADMIN,
    READER,
    SECURITY,
    person,
    store,
)

pytestmark = pytest.mark.metadata_pg

MIGRATION = 140
QUERY = "lakespace_meta_query"
ROLES = "SELECT user_name, default_role, roles FROM lakespace_meta.session_user_roles(%s)"
REACHING = "SELECT user_name FROM lakespace_meta.users_reaching_role(%s)"


async def read(store, sql, params, actor=ADMIN, login=QUERY):  # noqa: F811
    async with store.environment.actor_transaction(login, actor) as connection:
        cursor = await connection.execute(sql, params)
        return await cursor.fetchall()


async def refused(store, sql, params, actor=ADMIN, login=QUERY):  # noqa: F811
    with pytest.raises(psycopg.Error) as caught:
        await read(store, sql, params, actor, login)
    assert caught.value.sqlstate == "42501", caught.value


async def user(store, name, default, roles):  # noqa: F811
    await store.raw(
        "INSERT INTO lakespace_meta.lakespace_users (user_name,default_role,created_by,updated_by) "
        "VALUES (%s,%s,'t','t')", (name, default))
    for role in roles:
        await store.raw(
            "INSERT INTO lakespace_meta.lakespace_user_roles (user_name,role_name,granted_by) "
            "VALUES (%s,%s,'t')", (name, role))


@pytest.fixture
async def people(store):  # noqa: F811
    # lead inherits analyst; head inherits lead.
    for role in ("analyst", "lead", "head", "other"):
        await store.create(role)
    await store.grant("analyst", "lead")
    await store.grant("lead", "head")
    await user(store, "ana", "analyst", ["analyst", "other"])
    await user(store, "bo", "lead", ["lead"])
    await user(store, "cy", "head", ["head"])
    await user(store, "di", "other", ["other"])
    return store


async def test_a_user_reads_their_own_roles_on_the_query_login(people):
    for login in (QUERY, "lakespace_meta_web"):
        # As a session refreshes: bound to the user's own default role.
        rows = await read(people, ROLES, ("ana",), person("ana", "analyst"), login)
        assert rows == [{"user_name": "ana", "default_role": "analyst",
                         "roles": ["analyst", "other"]}]
    # Even with an active role that is no longer granted.
    rows = await read(people, ROLES, ("ana",), person("ana", "head"))
    assert rows[0]["roles"] == ["analyst", "other"]


async def test_an_administrator_reads_anyone_and_a_missing_user_is_no_row(people):
    for actor in (ADMIN, SECURITY):
        assert (await read(people, ROLES, ("bo",), actor))[0]["roles"] == ["lead"]
    assert await read(people, ROLES, ("nobody",)) == []


async def test_nobody_else_reads_a_users_roles(people):
    # Another user, a service and the other logins are refused.
    await refused(people, ROLES, ("ana",), person("bo", "lead"))
    await refused(people, ROLES, ("ana",), READER)
    for login in ("lakespace_meta_proxy", "lakespace_meta_maintenance", "lakespace_meta_engine"):
        await refused(people, ROLES, ("ana",), person("ana", "analyst"), login)
    # The query login still reads no user store table.
    await refused(people, "SELECT user_name FROM lakespace_meta.lakespace_users", ())
    await refused(people, "SELECT role_name FROM lakespace_meta.lakespace_user_roles", ())


async def test_an_administrator_reads_who_reaches_a_role(people):
    names = [r["user_name"] for r in await read(people, REACHING, ("analyst",))]
    assert names == ["ana", "bo", "cy"]
    names = [r["user_name"] for r in await read(people, REACHING, ("LEAD",), SECURITY)]
    assert names == ["bo", "cy"]
    assert await read(people, REACHING, ("missing",)) == []
    # Not for anyone else, nor on another login.
    await refused(people, REACHING, ("analyst",), person("ana", "analyst"))
    await refused(people, REACHING, ("analyst",), READER)
    await refused(people, REACHING, ("analyst",), login="lakespace_meta_proxy")


async def test_the_migration_reverses(environment, tmp_path):  # noqa: F811
    directory = _directory(tmp_path, MIGRATION)
    await environment.bootstrap()
    migrator = environment.role_config("lakespace_meta_migrator")
    await migrate(migrator, app_version="d" * 40, directory=directory)
    await environment.admin.execute(
        "UPDATE lakespace_meta.deployment_state SET metadata_epoch=%s,maintenance=false",
        (str(uuid4()),))

    async def state():
        cursor = await environment.admin.execute(
            "SELECT to_regprocedure('lakespace_meta.session_user_roles(text)') IS NOT NULL "
            "AS roles, to_regprocedure('lakespace_meta.users_reaching_role(text)') "
            "IS NOT NULL AS reaching")
        return await cursor.fetchone()

    assert await state() == {"roles": True, "reaching": True}
    await environment.admin.execute("UPDATE lakespace_meta.deployment_state SET maintenance=true")
    assert (await revert(migrator, version=MIGRATION, directory=directory)).schema_version == (
        MIGRATION - 1)
    assert await state() == {"roles": False, "reaching": False}
