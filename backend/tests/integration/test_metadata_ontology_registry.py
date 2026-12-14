"""Ontologies as release namespaces on the real PG17 fixture (0143).

The registry is ACCOUNTADMIN's; a record keeps its ontology, a concept and a
representation follow their parent's, a relation stays within one; releases
hold revisions of their own ontology, and each ontology moves its own alias,
published and rolled back by its steward roles. ``ont_legacy`` keeps the
``current`` alias and ACCOUNTADMIN-only release, and an upgrade rewrites no
row. The migration reverses only while no other ontology exists.
"""

from __future__ import annotations

from uuid import uuid4

import pytest
from psycopg.types.json import Jsonb

from app.core.metadata_db import (
    MetadataConflict,
    MetadataIntegrityViolation,
    MetadataOperationFailed,
    MetadataPermissionDenied,
)
from app.core.metadata_migrations import migrate, revert
from app.core.metadata_schema import MIGRATION_DIRECTORY
from app.modules.ontology.contracts import (
    Alias,
    Concept,
    ConceptKind,
    Domain,
    Ontology,
    Relation,
    RelationType,
    Release,
    ReleaseMember,
    manifest_hash,
)
from tests.integration.test_metadata_bootstrap import environment  # noqa: F401
from tests.integration.test_metadata_ontology import (  # noqa: F401
    ADMIN,
    actor,
    ontology,
)

pytestmark = pytest.mark.metadata_pg
MIGRATION = 143


def registry(slug, stewards=("SALES_STEWARD",), **changes):
    return Ontology(**{"id": f"ont_{slug}", "actor": actor(*ADMIN), "slug": slug,
                       "label": slug.title(), "steward_roles": list(stewards), **changes})


def domain(record_id, ontology_id=None, **changes):
    return Domain(**{"id": record_id, "actor": actor(*ADMIN),
                     "name": record_id.removeprefix("dom_"),
                     "steward_roles": ["SALES_STEWARD", "FINANCE_STEWARD"],
                     "ontology_id": ontology_id, **changes})


async def admin_save(ontology, kind, record, expected=0):  # noqa: F811
    async with ontology.transaction(name=ADMIN[0], role=ADMIN[1]) as (repo, _):
        return await repo.save(kind, record, expected_revision=expected)


async def importer_concept(ontology, record_id, domain_id, ontology_id):  # noqa: F811
    """Concepts normally arrive through an approved proposal; the importer
    writes them directly so the ontology rules can be checked on their own."""
    record = Concept(id=record_id, actor=actor(*ADMIN), domain_id=domain_id,
                     kind=ConceptKind.METRIC, slug=record_id, label=record_id,
                     definition="d", proposal_id="prp_x", ontology_id=ontology_id)
    await ontology.admin("UPDATE lakespace_meta.deployment_state SET maintenance=true")
    async with ontology.importer() as conn:
        await conn.execute(
            "INSERT INTO lakespace_meta.config_ontology_concepts (id,revision,operation_id,actor,"
            "active_role,security_context_version,payload,created_at) "
            "VALUES (%s,1,'op-import','admin-1','ACCOUNTADMIN',5,%s,clock_timestamp())",
            (record_id, Jsonb(record.model_dump(mode="json"))))
    await ontology.admin("UPDATE lakespace_meta.deployment_state SET maintenance=false")
    return record


async def two_ontologies(ontology):  # noqa: F811
    await admin_save(ontology, "registry", registry("sales"))
    await admin_save(ontology, "registry", registry("finance", ("FINANCE_STEWARD",)))
    await admin_save(ontology, "domains", domain("dom_sales", "ont_sales"))
    await admin_save(ontology, "domains", domain("dom_finance", "ont_finance"))


async def test_only_accountadmin_registers_an_ontology(ontology):  # noqa: F811
    with pytest.raises(MetadataPermissionDenied):
        async with ontology.transaction(name="sam", role="SALES_STEWARD") as (repo, _):
            await repo.save("registry", registry("sales"))
    saved = await admin_save(ontology, "registry", registry("sales"))
    assert saved.revision == 1
    with pytest.raises(MetadataIntegrityViolation):  # an ontology keeps its slug
        bad = saved.model_dump(mode="json") | {"slug": "other"}
        async with ontology.transaction(name=ADMIN[0], role=ADMIN[1]) as (_repo, conn):
            await conn.execute(
                "INSERT INTO lakespace_meta.config_ontology_registry "
                "(id,revision,operation_id,payload) VALUES ('ont_sales',2,'op-2',%s)",
                (Jsonb(bad | {"revision": 2}),))
    rows = await ontology.admin(
        "SELECT object_name FROM lakespace_meta.audit_log "
        "WHERE metadata_table='config_ontology_registry'")
    assert [row["object_name"] for row in rows] == ["ont_sales"]


async def test_a_record_belongs_to_one_registered_ontology(ontology):  # noqa: F811
    with pytest.raises(MetadataIntegrityViolation):  # not registered
        await admin_save(ontology, "domains", domain("dom_sales", "ont_sales"))
    await two_ontologies(ontology)
    rows = await ontology.admin(
        "SELECT id,ontology_id FROM lakespace_meta.config_ontology_domains ORDER BY id")
    assert [(row["id"], row["ontology_id"]) for row in rows] == [
        ("dom_finance", "ont_finance"), ("dom_sales", "ont_sales")]
    sales = await admin_save(ontology, "domains", domain("dom_sales", "ont_sales"))
    with pytest.raises(MetadataIntegrityViolation):  # a domain never moves
        await admin_save(ontology, "domains", domain(
            "dom_sales", "ont_finance", description="moved"), expected=sales.revision)
    with pytest.raises(MetadataIntegrityViolation):  # its parent is in its ontology
        await admin_save(ontology, "domains", domain(
            "dom_orders", "ont_sales", parent_id="dom_finance"))
    # A legacy domain still needs no registered ontology.
    assert (await admin_save(ontology, "domains", domain("dom_legacy"))).revision == 1


async def test_concepts_and_relations_stay_inside_their_ontology(ontology):  # noqa: F811
    await two_ontologies(ontology)
    await importer_concept(ontology, "cpt_booked", "dom_sales", "ont_sales")
    await importer_concept(ontology, "cpt_recognized", "dom_finance", "ont_finance")
    rows = await ontology.admin(
        "SELECT id,ontology_id FROM lakespace_meta.config_ontology_concepts ORDER BY id")
    assert {row["id"]: row["ontology_id"] for row in rows} == {
        "cpt_booked": "ont_sales", "cpt_recognized": "ont_finance"}

    async with ontology.transaction(name=ADMIN[0], role=ADMIN[1]) as (_repo, conn):
        cursor = await conn.execute(
            "SELECT lakespace_meta.ontology_of('config_ontology_concepts','cpt_booked') AS o")
        assert (await cursor.fetchone())["o"] == "ont_sales"

    relation = Relation(id="rel_x", actor=actor(*ADMIN), source_id="cpt_booked",
                        type=RelationType.RELATED_TO, target_id="cpt_recognized",
                        justification="j", proposal_id="prp_x", ontology_id="ont_sales")
    # The runtime guard refuses the cross-ontology relation before it looks
    # for an approved proposal.
    with pytest.raises(MetadataIntegrityViolation):
        await admin_save(ontology, "relations", relation)
    with pytest.raises(MetadataIntegrityViolation):  # nor can it pose as legacy
        await admin_save(ontology, "relations",
                         relation.model_copy(update={"ontology_id": None}))


async def test_a_steward_releases_only_their_ontology(ontology):  # noqa: F811
    await two_ontologies(ontology)
    sales = await admin_save(ontology, "domains", domain("dom_sales", "ont_sales"))
    member = ReleaseMember(kind="domain", id="dom_sales", revision=sales.revision,
                           fingerprint=sales.content_fingerprint())
    release = Release(id="ont_rel_sales_0001", actor=actor("sam", "SALES_STEWARD"),
                      ontology_id="ont_sales", hash_version=2, sequence=1, members=[member],
                      manifest_hash=manifest_hash([member], "ont_sales"))
    with pytest.raises(MetadataPermissionDenied):  # another ontology's steward
        async with ontology.transaction(name="fiona", role="FINANCE_STEWARD") as (repo, _):
            await repo.save("releases", release)
    finance = release.model_copy(update={"id": "ont_rel_finance_0001",
                                         "ontology_id": "ont_finance"})
    with pytest.raises(MetadataIntegrityViolation):  # members of another ontology
        async with ontology.transaction(name="fiona", role="FINANCE_STEWARD") as (repo, _):
            await repo.save("releases", finance)
    async with ontology.transaction(name="sam", role="SALES_STEWARD") as (repo, _):
        prepared = await repo.save("releases", release)

    alias = Alias(id="current:ont_sales", actor=actor("sam", "SALES_STEWARD"),
                  ontology_id="ont_sales", release_id=prepared.id, reason="Publish")
    with pytest.raises(MetadataIntegrityViolation):  # an alias carries its ontology's id
        async with ontology.transaction(name="sam", role="SALES_STEWARD") as (repo, _):
            await repo.save("aliases", alias.model_copy(update={"id": "current"}))
    with pytest.raises(MetadataPermissionDenied):  # the legacy alias stays ACCOUNTADMIN's
        async with ontology.transaction(name="sam", role="SALES_STEWARD") as (repo, _):
            await repo.save("aliases", alias.model_copy(
                update={"id": "current", "ontology_id": None}))
    with pytest.raises(MetadataIntegrityViolation):  # not to another ontology's release
        await admin_save(ontology, "aliases", alias.model_copy(update={
            "id": "current:ont_finance", "ontology_id": "ont_finance"}))
    async with ontology.transaction(name="sam", role="SALES_STEWARD") as (repo, _):
        await repo.save("aliases", alias)
        done = await repo.save("releases", prepared.model_copy(update={
            "status": "PUBLISHED", "publish_operation_id": "pub-00000001",
            "publish_digest": "p" * 64}), expected_revision=1)
    assert done.revision == 2
    rows = await ontology.admin(
        "SELECT id,ontology_id FROM lakespace_meta.config_ontology_heads h "
        "JOIN lakespace_meta.config_ontology_aliases a USING (id,revision) "
        "WHERE h.kind='config_ontology_aliases'")
    assert [(row["id"], row["ontology_id"]) for row in rows] == [
        ("current:ont_sales", "ont_sales")]


async def test_an_archived_ontology_is_not_released_by_its_stewards(ontology):  # noqa: F811
    await two_ontologies(ontology)
    sales = await admin_save(ontology, "registry", registry("sales"))
    await admin_save(ontology, "registry", registry("sales", status="ARCHIVED"),
                     expected=sales.revision)
    release = Release(id="ont_rel_sales_0001", actor=actor("sam", "SALES_STEWARD"),
                      ontology_id="ont_sales", hash_version=2, sequence=1, members=[],
                      manifest_hash="h" * 64)
    with pytest.raises(MetadataPermissionDenied):
        async with ontology.transaction(name="sam", role="SALES_STEWARD") as (repo, _):
            await repo.save("releases", release)


async def test_concurrent_publishes_of_one_ontology_have_one_winner(ontology):  # noqa: F811
    await two_ontologies(ontology)
    for number in (1, 2):
        await admin_save(ontology, "releases", Release(
            id=f"ont_rel_sales_000{number}", actor=actor(*ADMIN), ontology_id="ont_sales",
            hash_version=2, sequence=number, members=[], manifest_hash=str(number) * 64))
    import asyncio

    async def publish(number):
        async with ontology.transaction(name=ADMIN[0], role=ADMIN[1]) as (repo, _):
            await repo.lock_ontology("ont_sales")
            await repo.save("aliases", Alias(
                id="current:ont_sales", actor=actor(*ADMIN), ontology_id="ont_sales",
                release_id=f"ont_rel_sales_000{number}", reason="Publish"))

    results = await asyncio.gather(publish(1), publish(2), return_exceptions=True)
    assert sorted(type(item).__name__ for item in results) == ["MetadataConflict", "NoneType"]
    assert any(isinstance(item, MetadataConflict) for item in results)


def _directory(tmp_path, count):
    (tmp_path / "rollback").mkdir(exist_ok=True)
    for path in sorted(MIGRATION_DIRECTORY.glob("*.sql"))[:count]:
        (tmp_path / path.name).write_bytes(path.read_bytes())
    for path in (MIGRATION_DIRECTORY / "rollback").glob("*.sql"):
        (tmp_path / "rollback" / path.name).write_bytes(path.read_bytes())
    return tmp_path


async def test_an_upgrade_registers_legacy_and_rewrites_nothing(environment, tmp_path):  # noqa: F811
    directory = _directory(tmp_path, MIGRATION - 1)
    await environment.bootstrap()
    migrator = environment.role_config("lakespace_meta_migrator")
    await migrate(migrator, app_version="d" * 40, directory=directory)
    await environment.admin.execute(
        "UPDATE lakespace_meta.deployment_state SET metadata_epoch=%s,maintenance=true",
        (str(uuid4()),))
    legacy = domain("dom_sales").model_dump(mode="json")
    release = {"id": "ont_rel_0001", "revision": 1, "sequence": 1, "members": [],
               "manifest_hash": manifest_hash([]), "status": "PUBLISHED",
               "actor": legacy["actor"], "created_at": legacy["created_at"],
               "updated_at": legacy["updated_at"]}
    async with environment.importer() as conn:
        for table, record in (("domains", legacy), ("releases", release)):
            await conn.execute(
                f"INSERT INTO lakespace_meta.config_ontology_{table} (id,revision,operation_id,"
                "actor,active_role,security_context_version,payload,created_at) "
                "VALUES (%s,1,'op-1','admin-1','ACCOUNTADMIN',5,%s,clock_timestamp())",
                (record["id"], Jsonb(record)))
    before = await (await environment.admin.execute(
        "SELECT payload FROM lakespace_meta.config_ontology_domains")).fetchall()

    full = _directory(tmp_path, MIGRATION)
    result = await migrate(migrator, app_version="d" * 40, directory=full)
    assert result.schema_version == MIGRATION
    rows = await (await environment.admin.execute(
        "SELECT id,payload->>'slug' AS slug FROM lakespace_meta.config_ontology_registry"
    )).fetchall()
    assert [(row["id"], row["slug"]) for row in rows] == [("ont_legacy", "legacy")]
    after = await (await environment.admin.execute(
        "SELECT payload,ontology_id FROM lakespace_meta.config_ontology_domains")).fetchall()
    assert [row["payload"] for row in after] == [row["payload"] for row in before]
    assert [row["ontology_id"] for row in after] == ["ont_legacy"]
    # Run again: nothing pending, nothing added.
    assert (await migrate(migrator, app_version="d" * 40, directory=full)).applied_versions == ()
    count = await (await environment.admin.execute(
        "SELECT count(*) AS n FROM lakespace_meta.config_ontology_registry")).fetchone()
    assert count["n"] == 1

    # Reverts while only ont_legacy exists; the legacy rows stay as they were.
    assert (await revert(migrator, version=MIGRATION, directory=full)).schema_version == (
        MIGRATION - 1)
    kept = await (await environment.admin.execute(
        "SELECT payload FROM lakespace_meta.config_ontology_domains")).fetchall()
    assert [row["payload"] for row in kept] == [row["payload"] for row in before]


async def test_a_fresh_install_registers_nothing_and_revert_refuses_other_ontologies(
    ontology, tmp_path,  # noqa: F811
):
    rows = await ontology.admin("SELECT id FROM lakespace_meta.config_ontology_registry")
    assert rows == []
    await admin_save(ontology, "registry", registry("sales"))
    await ontology.admin("UPDATE lakespace_meta.deployment_state SET maintenance=true")
    migrator = ontology.environment.role_config("lakespace_meta_migrator")
    directory = _directory(tmp_path, 10_000)
    for later in range(len(sorted(MIGRATION_DIRECTORY.glob("*.sql"))), MIGRATION, -1):
        await revert(migrator, version=later, directory=directory)
    with pytest.raises(MetadataOperationFailed):  # the reversal's own refusal
        await revert(migrator, version=MIGRATION, directory=directory)
    rows = await ontology.admin("SELECT id FROM lakespace_meta.config_ontology_registry")
    assert [row["id"] for row in rows] == ["ont_sales"]
