"""A task run's engine query id is renamed on PG17 (0142).

``config_task_runs.starrocks_query_id`` becomes ``engine_query_id``. The rows,
the length check and the task worker's column grant follow the column; the
reversal gives the old name back with the same rows.
"""

from __future__ import annotations

import pytest

from app.core.metadata_migrations import migrate, revert
from tests.integration.test_metadata_admin_roles_any_case import _directory
from tests.integration.test_metadata_bootstrap import environment  # noqa: F401

pytestmark = pytest.mark.metadata_pg

MIGRATION = 142


async def _rows(admin, sql, params=()):
    cursor = await admin.execute(sql, params)
    return await cursor.fetchall()


async def _column(admin) -> dict:
    """The query id column's name, check and the roles that may update it."""
    names = await _rows(
        admin,
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema='lakespace_meta' AND table_name='config_task_runs' "
        "AND column_name IN ('starrocks_query_id','engine_query_id')")
    (name,) = [row["column_name"] for row in names]
    checks = await _rows(
        admin,
        "SELECT pg_get_constraintdef(c.oid) AS definition FROM pg_constraint c "
        "WHERE c.conrelid='lakespace_meta.config_task_runs'::regclass AND c.contype='c' "
        "AND pg_get_constraintdef(c.oid) LIKE %s", (f"%{name}%",))
    updaters = await _rows(
        admin,
        "SELECT grantee FROM information_schema.column_privileges "
        "WHERE table_schema='lakespace_meta' AND table_name='config_task_runs' "
        "AND column_name=%s AND privilege_type='UPDATE' ORDER BY grantee", (name,))
    stored = await _rows(
        admin, f"SELECT id, {name} AS query_id FROM lakespace_meta.config_task_runs ORDER BY id")
    return {
        "name": name,
        "checks": [row["definition"] for row in checks],
        "updaters": [row["grantee"] for row in updaters],
        "rows": [(row["id"], row["query_id"]) for row in stored],
    }


async def test_the_query_id_column_is_renamed_and_the_migration_reverses(
    environment, tmp_path  # noqa: F811
):
    (tmp_path / "before").mkdir()
    (tmp_path / "after").mkdir()
    await environment.bootstrap()
    migrator = environment.role_config("lakespace_meta_migrator")
    await migrate(migrator, app_version="d" * 40,
                  directory=_directory(tmp_path / "before", MIGRATION - 1))
    # Written as before 0142, past the runtime guards.
    await environment.admin.execute("SET session_replication_role=replica")
    await environment.admin.execute(
        "INSERT INTO lakespace_meta.config_task_runs (id,state,starrocks_query_id) "
        "VALUES ('run-1','success','q-1'),('run-2','failed',NULL)")
    await environment.admin.execute("SET session_replication_role=origin")
    before = await _column(environment.admin)
    assert before["name"] == "starrocks_query_id" and before["checks"] and before["updaters"]

    directory = _directory(tmp_path / "after", MIGRATION)
    await migrate(migrator, app_version="d" * 40, directory=directory)
    after = await _column(environment.admin)
    assert after["name"] == "engine_query_id"
    assert after["rows"] == [("run-1", "q-1"), ("run-2", None)]
    assert len(after["checks"]) == len(before["checks"])
    assert all("engine_query_id" in check for check in after["checks"])
    assert after["updaters"] == before["updaters"]

    assert (await revert(migrator, version=MIGRATION, directory=directory)).schema_version == (
        MIGRATION - 1)
    assert await _column(environment.admin) == before
