"""Draft concepts and bindings from published Semantic Views.

Bootstrapping only proposes. The diff lists every public metric of the chosen
views against the target domain's ontology: a metric with no concept becomes a
draft concept with a binding (``create``); one already bound there is left as
it is (``exists``); a name that already means something else, or that two of
the chosen views both use, is a ``collision`` a steward settles by hand and is
never drafted. The proposal holds only the ``create`` rows and goes through
the normal review: PENDING, then APPROVED by the domain's stewards, then
APPLIED. The same ``operation_id`` returns the same proposal.

Only the target domain's ontology is read, and only after the caller is
known to be allowed to read it.
"""

from __future__ import annotations

import re
from typing import Literal

from fastapi import HTTPException
from pydantic import Field, model_validator

from app.modules.intelligence.contracts import Contract
from app.modules.ontology import access
from app.modules.ontology.contracts import (
    Concept,
    ConceptBody,
    ConceptChange,
    ConceptKind,
    Domain,
    Proposal,
    Representation,
    RepresentationChange,
    ontology_of,
)
from app.modules.ontology.representations import public_metrics
from app.modules.ontology.stewardship import ProposalCreate, StewardshipService

MAX_METRICS = 100
MAX_VIEWS = 16


class BootstrapRequest(Contract):
    #: One view (the earlier request) or several.
    view_id: str | None = Field(default=None, min_length=1, max_length=128)
    view_ids: list[str] = Field(default_factory=list, max_length=MAX_VIEWS)
    domain_id: str = Field(min_length=1, max_length=64)
    operation_id: str = Field(min_length=8, max_length=64)

    @model_validator(mode="after")
    def views(self) -> BootstrapRequest:
        chosen = list(dict.fromkeys([*([self.view_id] if self.view_id else []),
                                     *self.view_ids]))
        if not chosen:
            raise ValueError("Choose at least one Semantic View")
        if len(chosen) > MAX_VIEWS:
            raise ValueError(f"Choose at most {MAX_VIEWS} Semantic Views")
        self.view_ids = chosen
        return self


class BootstrapPreview(Contract):
    view_ids: list[str] = Field(min_length=1, max_length=MAX_VIEWS)
    domain_id: str = Field(min_length=1, max_length=64)


Action = Literal["create", "exists", "collision"]


def slug_for(metric: str) -> str:
    words = [word for word in re.split(r"[^A-Za-z0-9]+", metric) if word]
    slug = "".join(word[:1].upper() + word[1:] for word in words) or "Metric"
    return (slug if slug[0].isalpha() else f"M{slug}")[:64]


async def _target(domain_id: str, user: dict, stewardship: StewardshipService) -> Domain:
    from app.modules.ontology.registry import OntologyRegistryService

    repository = stewardship.repository
    domain = await repository.latest("domains", domain_id, Domain)
    ontology_id = ontology_of(domain) if domain is not None else None
    ontology = (
        await OntologyRegistryService(repository).get(ontology_id) if ontology_id else None
    )
    if domain is None or not access.can_read_ontology(ontology, user):
        raise HTTPException(status_code=404, detail=access.NOT_FOUND)
    domains = {
        item.id: item
        for item in await repository.current("domains", Domain, ontology_id=ontology_id)
    }
    if not access.can_see(domain, domains, user) or domain.status != "ACTIVE":
        raise HTTPException(status_code=404, detail=access.NOT_FOUND)
    return domain


async def diff(
    view_ids: list[str], domain_id: str, user: dict, stewardship: StewardshipService,
) -> dict:
    """What bootstrapping these views into this domain would propose."""
    repository = stewardship.repository
    catalog = stewardship.catalog
    domain = await _target(domain_id, user, stewardship)
    ontology_id = ontology_of(domain)
    views = []
    for view_id in dict.fromkeys(view_ids):
        if not await catalog.visible(view_id, user):
            raise HTTPException(status_code=404, detail="Semantic View not found")
        view = await catalog.published(view_id)
        if view is None:
            raise HTTPException(
                status_code=409, detail="Publish each Semantic View before bootstrapping",
            )
        views.append(view)
    concepts = [
        item for item in await repository.current("concepts", Concept, ontology_id=ontology_id)
        if item.status == "APPROVED"
    ]
    bound = {
        (item.semantic.view_id, item.metric): item.concept_id
        for item in await repository.current(
            "representations", Representation, ontology_id=ontology_id,
        )
        if item.status == "VALIDATED"
    }
    names: dict[str, Concept] = {}
    for concept in concepts:
        if concept.domain_id == domain.id:
            for name in (concept.slug, concept.label, *concept.aliases):
                names.setdefault(name.casefold(), concept)
    rows: list[dict] = []
    claimed: dict[str, str] = {}
    for view in views:
        for name, claim in sorted(public_metrics(view.definition).items())[:MAX_METRICS]:
            slug = slug_for(name)
            row: dict = {
                "view_id": view.view_id, "view_name": view.name, "version": view.version,
                "metric": name, "slug": slug, "unit": claim.unit,
                "label": (name.replace("_", " ").strip().capitalize() or slug)[:200],
                "description": claim.description.strip(),
                "synonyms": list(claim.synonyms),
            }
            concept_id = bound.get((view.view_id, name))
            existing = names.get(slug.casefold()) or names.get(name.casefold())
            if concept_id is not None:
                row.update(action="exists", concept_id=concept_id,
                           reason="Already bound to an approved concept")
            elif existing is not None:
                row.update(action="collision", concept_id=existing.id,
                           reason=f"{existing.slug} already uses this name with another "
                           "binding; a steward decides whether it is the same meaning")
            elif slug.casefold() in claimed:
                row.update(action="collision",
                           reason=f"{claimed[slug.casefold()]} has a metric with the same "
                           "name; draft one of them by hand")
            else:
                row["action"] = "create"
                claimed[slug.casefold()] = view.name
            rows.append(row)
    counts = {action: sum(row["action"] == action for row in rows)
              for action in ("create", "exists", "collision")}
    return {"domain_id": domain.id, "ontology_id": ontology_id, "rows": rows,
            "counts": counts}


async def bootstrap(
    body: BootstrapRequest, user: dict, stewardship: StewardshipService,
) -> Proposal:
    preview = await diff(body.view_ids, body.domain_id, user, stewardship)
    taken = {
        name.casefold()
        for row in preview["rows"] if row["action"] != "create"
        for name in (row["slug"], row["metric"])
    }
    changes: list = []
    names: list[str] = []
    for row in preview["rows"]:
        if row["action"] != "create":
            continue
        taken.add(row["slug"].casefold())
        aliases = [
            alias for alias in dict.fromkeys([row["metric"], *row["synonyms"]])
            if alias.casefold() not in taken and alias.casefold() != row["slug"].casefold()
        ]
        taken.update(alias.casefold() for alias in aliases)
        index = len(changes)
        changes.append(ConceptChange(op="create", body=ConceptBody(
            domain_id=preview["domain_id"], kind=ConceptKind.METRIC, slug=row["slug"],
            label=row["label"],
            definition=(
                row["description"]
                or f"Draft from {row['view_name']}.{row['metric']}; a steward must describe "
                "its meaning."
            )[:8000],
            aliases=aliases[:32], unit=row["unit"],
        )))
        changes.append(RepresentationChange(
            op="create", concept_id=f"@{index}", view_id=row["view_id"], metric=row["metric"],
        ))
        names.append(f"{row['view_name']} v{row['version']}")
    if not changes:
        raise HTTPException(
            status_code=409,
            detail="Nothing to draft: every public metric of these views is already a concept "
            "here or collides with one",
        )
    sources = ", ".join(dict.fromkeys(names))
    collisions = preview["counts"]["collision"]
    proposal = await stewardship.create(
        ProposalCreate(
            title=f"Bootstrap from {sources}"[:200],
            rationale=(
                f"Draft concepts for the public metrics of {sources}. Review each definition "
                "before approving."
                + (f" {collisions} metric(s) collide with existing names and were left out."
                   if collisions else "")
            ),
            changes=changes,
            operation_id=body.operation_id,
        ),
        user,
        source="BOOTSTRAP",
    )
    await access.audit("BOOTSTRAP", "ONTOLOGY_PROPOSAL", proposal.id, user)
    return proposal
