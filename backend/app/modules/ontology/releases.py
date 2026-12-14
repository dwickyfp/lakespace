"""Immutable ontology releases and each ontology's current pointer.

A release is a manifest of exact revisions of one ontology. Publishing moves
that ontology's alias with a compare-and-swap; rolling back moves it to an
earlier published release of the same ontology. Neither deletes a revision,
so an old answer can still be traced to the meaning it used.

``ont_legacy`` keeps everything it had before ontologies were separate: the
``current`` alias, ``ont_rel_<seq>`` ids, v1 manifest hashes and
ACCOUNTADMIN-only release. Another ontology has ``current:<ontology id>``,
``ont_rel_<slug>_<seq>`` ids, a per-ontology sequence, v2 hashes that
include its id, and is released by ACCOUNTADMIN or one of its steward roles.
"""

from __future__ import annotations

import builtins

from fastapi import HTTPException
from pydantic import Field

from app.modules.intelligence.contracts import Contract, fingerprint, utc_now
from app.modules.ontology import access
from app.modules.ontology.contracts import (
    LEGACY_ONTOLOGY,
    Actor,
    Alias,
    Concept,
    Domain,
    Ontology,
    Relation,
    Release,
    ReleaseMember,
    Representation,
    alias_id,
    manifest_hash,
    ontology_of,
)
from app.modules.ontology.registry import OntologyRegistryService
from app.modules.ontology.relations import graph_issues
from app.modules.ontology.repository import OntologyRepository, ontology_repository
from app.modules.ontology.representations import (
    SemanticCatalog,
    SemanticViewCatalog,
    freshness,
)
from app.modules.ontology.stewardship import naming_issues


class ReleasePrepare(Contract):
    note: str = Field(default="", max_length=2000)


class AliasMove(Contract):
    reason: str = Field(min_length=1, max_length=2000)


class ReleasePublish(Contract):
    """A publish request: retried with the same operation id, it answers the
    first result; the base it expects must still be the ontology's current
    release."""

    operation_id: str = Field(min_length=8, max_length=64)
    expected_base_release_id: str | None = Field(default=None, max_length=64)


def _member(kind, record) -> ReleaseMember:
    return ReleaseMember(
        kind=kind, id=record.id, revision=record.revision,
        fingerprint=record.content_fingerprint(),
    )


def _stored(ontology_id: str) -> str | None:
    return None if ontology_id == LEGACY_ONTOLOGY else ontology_id


class ReleaseService:
    def __init__(
        self,
        repository: OntologyRepository = ontology_repository,
        catalog: SemanticCatalog | None = None,
    ) -> None:
        self.repository = repository
        self.catalog: SemanticCatalog = catalog or SemanticViewCatalog()
        self.registry = OntologyRegistryService(repository)

    async def alias(self, ontology_id: str = LEGACY_ONTOLOGY) -> Alias | None:
        return await self.repository.latest("aliases", alias_id(ontology_id), Alias)

    async def get(self, release_id: str, ontology_id: str | None = None) -> Release:
        """A release; with ``ontology_id``, only one of that ontology."""
        release = await self.repository.latest("releases", release_id, Release)
        if release is None or (ontology_id is not None and ontology_of(release) != ontology_id):
            raise HTTPException(status_code=404, detail=access.NOT_FOUND)
        return release

    async def list(self, ontology_id: str | None = LEGACY_ONTOLOGY) -> builtins.list[Release]:
        """One ontology's releases, newest first; ``None`` lists every ontology's."""
        if ontology_id is None:
            releases = await self.repository.current("releases", Release)
        else:
            releases = await self.repository.current(
                "releases", Release, ontology_id=ontology_id,
            )
        return sorted(releases, key=lambda item: item.sequence, reverse=True)

    async def _releaser(self, action: str, ontology_id: str, name: str, user: dict) -> Ontology:
        ontology = await self.registry.get(ontology_id)
        if ontology is None or not access.can_read_ontology(ontology, user):
            raise HTTPException(status_code=404, detail=access.NOT_FOUND)
        if not access.releases_ontology(ontology, user):
            raise await access.deny(
                action, "ONTOLOGY_RELEASE", name, user,
                "The active role does not release this ontology",
            )
        if ontology.status != "ACTIVE":
            raise HTTPException(status_code=409, detail="The ontology is archived")
        return ontology

    async def prepare(
        self, body: ReleasePrepare, user: dict, ontology_id: str = LEGACY_ONTOLOGY,
    ) -> Release:
        ontology = await self._releaser("PREPARE", ontology_id, "new", user)
        actor = Actor.from_user(user)
        alias = await self.alias(ontology_id)
        # Only this ontology's rows are read: selected on the stored column.
        domains = await self.repository.current("domains", Domain, ontology_id=ontology_id)
        concepts = await self.repository.current("concepts", Concept, ontology_id=ontology_id)
        relations = await self.repository.current("relations", Relation, ontology_id=ontology_id)
        representations = await self.repository.current(
            "representations", Representation, ontology_id=ontology_id,
        )

        issues: builtins.list[str] = []
        warnings: builtins.list[str] = []
        by_id = {item.id: item for item in domains}
        active_domains = [item for item in domains if item.status == "ACTIVE"]
        for domain in active_domains:
            if access.chain(domain, by_id) is None:
                issues.append(f"Domain {domain.name} has a missing or circular parent")
            elif any(item.status != "ACTIVE" for item in access.chain(domain, by_id) or []):
                issues.append(f"Domain {domain.name} sits under a retired domain")
        approved = {
            item.id: item for item in concepts
            if item.status == "APPROVED" and item.domain_id in by_id
            and by_id[item.domain_id].status == "ACTIVE"
        }
        for concept in concepts:
            if concept.status == "APPROVED" and concept.id not in approved:
                issues.append(f"Concept {concept.slug} belongs to a missing or retired domain")
        active_relations = [item for item in relations if item.status == "ACTIVE"]
        issues.extend(graph_issues(approved, active_relations))
        issues.extend(naming_issues(approved, by_id))
        bound: builtins.list[Representation] = []
        for item in representations:
            if item.status != "VALIDATED" or item.concept_id not in approved:
                continue
            state, _view, reason = await freshness(item, self.catalog)
            if state == "current":
                bound.append(item)
            else:
                warnings.append(
                    f"Binding of {approved[item.concept_id].slug} to {item.metric} left out: "
                    + (reason or "the view was republished; run the drift check")
                )

        from app.modules.ontology.lint import lint

        # Advice, never a block: a steward decides whether the wording or the formula is wrong.
        warnings.extend(
            f"Meaning check ({finding.rule}) {finding.concept}: {finding.message}"
            for finding in await lint(user, self.catalog, self.repository)
            if finding.concept_id in approved
        )

        members = [
            *(_member("domain", item) for item in active_domains),
            *(_member("concept", item) for item in approved.values()),
            *(_member("relation", item) for item in active_relations),
            *(_member("representation", item) for item in bound),
        ]
        legacy = ontology_id == LEGACY_ONTOLOGY
        digest = manifest_hash(members, ontology_id)
        current = (
            await self.repository.latest("releases", alias.release_id, Release) if alias else None
        )
        if current is not None and current.manifest_hash == digest:
            warnings.append("Nothing changed since the current release")
        existing = await self.list(ontology_id)
        sequence = (existing[0].sequence + 1) if existing else 1
        release = Release(
            id=f"ont_rel_{sequence:04d}" if legacy else f"ont_rel_{ontology.slug}_{sequence:04d}",
            actor=actor, ontology_id=_stored(ontology_id),
            hash_version=None if legacy else 2, sequence=sequence,
            base_release_id=alias.release_id if alias else None, members=members,
            manifest_hash=digest, status="BLOCKED" if issues else "PREPARED",
            issues=issues[:200], warnings=warnings[:200], note=body.note,
        )
        async with access.governed(user):
            saved = await self.repository.save("releases", release)
            await access.audit(
                "PREPARE", "ONTOLOGY_RELEASE", saved.id, user,
                status="SUCCESS" if not issues else "BLOCKED",
            )
        return saved

    async def _still_valid(self, release: Release) -> builtins.list[str]:
        problems: builtins.list[str] = []
        for member in release.members:
            if member.kind != "representation":
                continue
            record = await self.repository.revision(
                "representations", member.id, member.revision, Representation
            )
            if record is None:
                problems.append(f"Binding {member.id} is missing")
                continue
            state, _view, reason = await freshness(record, self.catalog)
            if state != "current":
                problems.append(reason or f"Binding {member.id} needs re-validation")
        return problems

    async def publish(
        self, release_id: str, user: dict, ontology_id: str = LEGACY_ONTOLOGY,
        body: ReleasePublish | None = None,
    ) -> Release:
        """Move the ontology's pointer to ``release_id`` and mark it published.

        The pointer, the published mark and the audit commit in one
        transaction that holds the ontology's release lock, so two publishes
        of one ontology never interleave and other ontologies are not blocked.
        """
        await self._releaser("PUBLISH", ontology_id, release_id, user)
        actor = Actor.from_user(user)
        request = fingerprint(body.model_dump(mode="json")) if body else None
        release = await self.get(release_id, ontology_id)
        if body is not None and release.publish_operation_id == body.operation_id:
            if release.publish_digest != request:
                raise HTTPException(
                    status_code=409, detail="This operation id was used for a different publish",
                )
            return release
        alias = await self.alias(ontology_id)
        if alias is None or alias.release_id != release.id:
            if release.status == "BLOCKED":
                raise HTTPException(status_code=422, detail={"issues": release.issues})
            if release.status == "PUBLISHED":
                raise HTTPException(
                    status_code=409,
                    detail="Release was published before; roll back to it instead",
                )
            problems = await self._still_valid(release)
            if problems:
                raise HTTPException(status_code=409, detail={"issues": problems[:50]})
        async with access.governed(user):
            await self.repository.lock_ontology(ontology_id)
            alias = await self.alias(ontology_id)
            current = alias.release_id if alias else None
            release = await self.get(release_id, ontology_id)
            if current == release.id:
                if release.status != "PUBLISHED":  # finish an interrupted publication
                    release = await self._mark_published(release, actor, body, request)
                return release
            if release.status == "PUBLISHED":
                raise HTTPException(
                    status_code=409, detail="Release was published before; roll back to it instead"
                )
            if body is not None and body.expected_base_release_id != current:
                raise HTTPException(
                    status_code=409, detail="The current release changed; prepare again"
                )
            if release.base_release_id != current:
                raise HTTPException(
                    status_code=409, detail="Another release was published; prepare again"
                )
            await self._move(alias, ontology_id, release.id, f"Publish {release.id}", actor)
            release = await self._mark_published(release, actor, body, request)
            await access.audit("PUBLISH", "ONTOLOGY_RELEASE", release.id, user)
        return release

    async def rollback(
        self, release_id: str, body: AliasMove, user: dict,
        ontology_id: str = LEGACY_ONTOLOGY,
    ) -> Alias:
        await self._releaser("ROLLBACK", ontology_id, release_id, user)
        actor = Actor.from_user(user)
        # A release of another ontology answers 404: rollback stays within one.
        release = await self.get(release_id, ontology_id)
        if release.status != "PUBLISHED":
            raise HTTPException(status_code=409, detail="Only a published release can be restored")
        async with access.governed(user):
            await self.repository.lock_ontology(ontology_id)
            alias = await self.alias(ontology_id)
            if alias is not None and alias.release_id == release.id:
                return alias
            moved = await self._move(alias, ontology_id, release.id, body.reason, actor)
            await access.audit("ROLLBACK", "ONTOLOGY_RELEASE", release.id, user)
        return moved

    async def _move(
        self, alias: Alias | None, ontology_id: str, release_id: str, reason: str, actor: Actor,
    ) -> Alias:
        return await self.repository.save(
            "aliases",
            Alias(
                id=alias_id(ontology_id), actor=actor, ontology_id=_stored(ontology_id),
                release_id=release_id,
                previous_release_id=alias.release_id if alias else None, reason=reason,
            ),
            expected_revision=alias.revision if alias else 0,
        )

    async def _mark_published(
        self, release: Release, actor: Actor, body: ReleasePublish | None, request: str | None,
    ) -> Release:
        update: dict = {"actor": actor, "status": "PUBLISHED", "published_at": utc_now()}
        if body is not None:
            update |= {"publish_operation_id": body.operation_id, "publish_digest": request}
        return await self.repository.save(
            "releases", release.model_copy(update=update), expected_revision=release.revision,
        )


release_service = ReleaseService()
