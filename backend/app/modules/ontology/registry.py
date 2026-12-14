"""The ontology registry: independent release namespaces.

Each ontology has its own domains, releases and current pointer. ACCOUNTADMIN
creates and changes an ontology; its steward roles publish and roll back its
releases; its reader roles (none: every role) may see it. Every record
written before ontologies were separate belongs to ``ont_legacy``, which keeps
the deployment-wide ``current`` alias and stays ACCOUNTADMIN-only to release.
"""

from __future__ import annotations

from typing import Literal

from fastapi import HTTPException
from pydantic import Field

from app.modules.intelligence.contracts import Contract
from app.modules.ontology import access
from app.modules.ontology.contracts import LEGACY_ONTOLOGY, Actor, Ontology
from app.modules.ontology.repository import OntologyRepository, ontology_repository

#: Slugs no new ontology may take.
RESERVED_SLUGS = frozenset({"legacy", "current", "working"})
_SYSTEM = Actor(principal="lakespace-migration", active_role="ACCOUNTADMIN",
                security_context_version=1)


class OntologyCreate(Contract):
    slug: str = Field(min_length=1, max_length=40)
    label: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=2000)
    steward_roles: list[str] = Field(min_length=1, max_length=16)
    reader_roles: list[str] = Field(default_factory=list, max_length=64)


class OntologyUpdate(Contract):
    label: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=2000)
    steward_roles: list[str] = Field(min_length=1, max_length=16)
    reader_roles: list[str] = Field(default_factory=list, max_length=64)
    status: Literal["ACTIVE", "ARCHIVED"] = "ACTIVE"
    expected_revision: int = Field(ge=1)


def legacy_placeholder() -> Ontology:
    """``ont_legacy`` on a deployment that had no ontology records at 0143."""
    return Ontology(
        id=LEGACY_ONTOLOGY, actor=_SYSTEM, slug="legacy", label="Legacy ontology",
        description="Every ontology record written before ontologies were separate.",
        steward_roles=["ACCOUNTADMIN"],
    )


def ontology_view(ontology: Ontology, user: dict) -> dict:
    return {
        "id": ontology.id,
        "revision": ontology.revision,
        "slug": ontology.slug,
        "label": ontology.label,
        "description": ontology.description,
        "status": ontology.status,
        "legacy": ontology.id == LEGACY_ONTOLOGY,
        "steward_roles": ontology.steward_roles,
        "reader_roles": ontology.reader_roles,
        "can_release": access.releases_ontology(ontology, user),
        "updated_at": ontology.updated_at,
    }


class OntologyRegistryService:
    def __init__(self, repository: OntologyRepository = ontology_repository) -> None:
        self.repository = repository

    async def all(self) -> dict[str, Ontology]:
        found = {item.id: item for item in await self.repository.current("registry", Ontology)}
        found.setdefault(LEGACY_ONTOLOGY, legacy_placeholder())
        return found

    async def get(self, ontology_id: str) -> Ontology | None:
        if ontology_id == LEGACY_ONTOLOGY:
            stored = await self.repository.latest("registry", ontology_id, Ontology)
            return stored or legacy_placeholder()
        return await self.repository.latest("registry", ontology_id, Ontology)

    async def readable(self, ontology_id: str, user: dict) -> Ontology:
        """The ontology, or the same 404 as a missing one when the role may not see it."""
        ontology = await self.get(ontology_id)
        if not access.can_read_ontology(ontology, user):
            raise HTTPException(status_code=404, detail=access.NOT_FOUND)
        assert ontology is not None
        return ontology

    async def list(self, user: dict) -> list[dict]:
        visible = [
            item for item in (await self.all()).values() if access.can_read_ontology(item, user)
        ]
        return [
            ontology_view(item, user)
            for item in sorted(visible, key=lambda item: (item.id != LEGACY_ONTOLOGY, item.slug))
        ]

    async def create(self, body: OntologyCreate, user: dict) -> dict:
        await access.require_admin("CREATE", "ONTOLOGY", body.slug, user)
        if body.slug in RESERVED_SLUGS:
            raise HTTPException(status_code=422, detail=f"The slug {body.slug} is reserved")
        ontology = Ontology(id=f"ont_{body.slug}", actor=Actor.from_user(user),
                            **body.model_dump())
        existing = await self.repository.latest("registry", ontology.id, Ontology)
        if existing is not None:
            if existing.content_fingerprint() != ontology.content_fingerprint():
                raise HTTPException(status_code=409, detail="An ontology with this slug exists")
            return ontology_view(existing, user)
        async with access.governed(user):
            saved = await self.repository.save("registry", ontology)
            await access.audit("CREATE", "ONTOLOGY", saved.id, user)
        return ontology_view(saved, user)

    async def update(self, ontology_id: str, body: OntologyUpdate, user: dict) -> dict:
        await access.require_admin("UPDATE", "ONTOLOGY", ontology_id, user)
        current = await self.repository.latest("registry", ontology_id, Ontology)
        if current is None:
            raise HTTPException(status_code=404, detail=access.NOT_FOUND)
        if ontology_id == LEGACY_ONTOLOGY and body.status != "ACTIVE":
            raise HTTPException(status_code=422, detail="The legacy ontology stays active")
        updated = Ontology.model_validate({
            **current.model_dump(), **body.model_dump(exclude={"expected_revision"}),
            "actor": Actor.from_user(user),
        })
        async with access.governed(user):
            saved = await self.repository.save(
                "registry", updated, expected_revision=body.expected_revision,
            )
            await access.audit("UPDATE", "ONTOLOGY", saved.id, user)
        return ontology_view(saved, user)


ontology_registry = OntologyRegistryService()
