"""0144: an agent's explicit business context, on the real PG17 fixture.

A legacy agent stores no context; an explicit one stores its pins as one JSON
object the owner changes through the governed update path. The column accepts
only an explicit context, and the migration reverses only while no agent has
one.
"""

from __future__ import annotations

import pytest

from app.core.metadata_db import MetadataIntegrityViolation, MetadataOperationFailed
from app.core.metadata_migrations import revert
from app.core.metadata_schema import MIGRATION_DIRECTORY, load_migrations
from tests.integration.test_metadata_agents import agents, create_agent  # noqa: F401
from tests.integration.test_metadata_bootstrap import environment  # noqa: F401

pytestmark = pytest.mark.metadata_pg
MIGRATION = 144

EXPLICIT = {
    "context_mode": "EXPLICIT",
    "ontology_pins": [{"ontology_id": "ont_sales", "release_id": "ont_rel_sales_0001"}],
    "semantic_views": [{"view_id": "view-sales", "version": 1}],
}


async def test_a_legacy_agent_stores_no_context_and_an_explicit_one_round_trips(agents):  # noqa: F811
    legacy = await create_agent(agents)
    assert legacy.get("agent_context") is None
    explicit = await create_agent(agents, name="Sales context", agent_context=EXPLICIT,
                                  semantic_view_ids=["view-sales"])
    async with agents.transaction(read_only=True) as (repo, _):
        stored = await repo.get_agent(explicit["agent_id"])
    assert stored["agent_context"] == EXPLICIT
    async with agents.transaction() as (repo, _):
        updated = await repo.update_agent(
            explicit["agent_id"], {"agent_context": None}, expected_config_revision="rev-0",
            snapshots=[])
    assert updated["agent_context"] is None


@pytest.mark.parametrize("value", [
    {"context_mode": "LEGACY"},
    {"context_mode": "EXPLICIT", "ontology_pins": {"ont_sales": "x"}},
    ["EXPLICIT"],
])
async def test_the_column_holds_only_an_explicit_context(agents, value):  # noqa: F811
    with pytest.raises(MetadataIntegrityViolation):
        await create_agent(agents, agent_context=value)


async def test_revert_is_refused_while_an_agent_has_an_explicit_context(
    agents, environment, tmp_path,  # noqa: F811
):
    explicit = await create_agent(agents, agent_context=EXPLICIT)
    (tmp_path / "rollback").mkdir()
    for path in MIGRATION_DIRECTORY.glob("*.sql"):
        (tmp_path / path.name).write_bytes(path.read_bytes())
    for path in (MIGRATION_DIRECTORY / "rollback").glob("*.sql"):
        (tmp_path / "rollback" / path.name).write_bytes(path.read_bytes())
    migrator = environment.role_config("lakespace_meta_migrator")
    await environment.admin.execute("UPDATE lakespace_meta.deployment_state SET maintenance=true")
    for later in range(len(load_migrations(tmp_path)), MIGRATION, -1):
        await revert(migrator, version=later, directory=tmp_path)
    with pytest.raises(MetadataOperationFailed):
        await revert(migrator, version=MIGRATION, directory=tmp_path)
    # Its owner clears the context through the governed path; then it reverts.
    await environment.admin.execute(
        "UPDATE lakespace_meta.deployment_state SET maintenance=false")
    async with agents.transaction() as (repo, _):
        await repo.update_agent(explicit["agent_id"], {"agent_context": None},
                                expected_config_revision="rev-0", snapshots=[])
    await environment.admin.execute("UPDATE lakespace_meta.deployment_state SET maintenance=true")
    result = await revert(migrator, version=MIGRATION, directory=tmp_path)
    assert result.schema_version == MIGRATION - 1
    cursor = await environment.admin.execute(
        "SELECT count(*) AS n FROM information_schema.columns WHERE table_schema="
        "'lakespace_meta' AND table_name='config_agents' AND column_name='agent_context'")
    assert (await cursor.fetchall()) == [{"n": 0}]
