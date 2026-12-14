"""An agent's business context: which ontology releases and Semantic View
versions it answers from.

``LEGACY`` (or no context at all) is the path every agent had before: the
deployment's current ontology release and its bound views. ``EXPLICIT`` names
published releases of one or more ontologies and exact view versions; the
builder chooses them, the release manifest freezes them with their hashes,
and every run checks them again. Neither mode ever falls back to the other.

``EXPLICIT`` with no ontology pins is valid: the agent answers from its pinned
views only, with no ontology scope.
"""

from __future__ import annotations

from typing import Any, Literal

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.modules.ontology.contracts import ONTOLOGY_ID

ContextMode = Literal["LEGACY", "EXPLICIT"]
MAX_ONTOLOGY_PINS = 8
MAX_VIEW_PINS = 16


class OntologyPin(BaseModel):
    """A published release of one ontology. A client's hashes are ignored."""

    model_config = ConfigDict(extra="ignore")

    ontology_id: str = Field(pattern=ONTOLOGY_ID.pattern)
    release_id: str = Field(min_length=1, max_length=64)


class ViewPin(BaseModel):
    """One version of a Semantic View. A client's fingerprint is ignored."""

    model_config = ConfigDict(extra="ignore")

    view_id: str = Field(min_length=1, max_length=128)
    version: int = Field(ge=1)


class AgentContext(BaseModel):
    """The draft an agent's builder saves."""

    model_config = ConfigDict(extra="ignore")

    context_mode: ContextMode = "LEGACY"
    ontology_pins: list[OntologyPin] = Field(default_factory=list, max_length=MAX_ONTOLOGY_PINS)
    semantic_views: list[ViewPin] = Field(default_factory=list, max_length=MAX_VIEW_PINS)

    @model_validator(mode="after")
    def shape(self) -> AgentContext:
        if self.context_mode == "LEGACY" and (self.ontology_pins or self.semantic_views):
            raise ValueError("A legacy agent pins no ontology release or view version")
        ontologies = [pin.ontology_id for pin in self.ontology_pins]
        if len(set(ontologies)) != len(ontologies):
            raise ValueError("Pin one release per ontology")
        views = [pin.view_id for pin in self.semantic_views]
        if len(set(views)) != len(views):
            raise ValueError("Pin one version per Semantic View")
        return self

    @property
    def explicit(self) -> bool:
        return self.context_mode == "EXPLICIT"


def stored_context(value: Any) -> AgentContext | None:
    """The saved context, or ``None`` for a legacy agent (no context saved)."""
    if not value:
        return None
    context = AgentContext.model_validate(value)
    return context if context.explicit else None


def context_mode(agent: dict) -> ContextMode:
    return "EXPLICIT" if stored_context(agent.get("agent_context")) else "LEGACY"


async def _pinned_release(pin: OntologyPin, user: dict, *, status: int):
    """The published release a pin names, readable by the caller, or ``status``."""
    from app.modules.ontology import access
    from app.modules.ontology.contracts import ontology_of
    from app.modules.ontology.registry import ontology_registry
    from app.modules.ontology.releases import release_service

    ontology = await ontology_registry.get(pin.ontology_id)
    if ontology is None or not access.can_read_ontology(ontology, user):
        raise HTTPException(status, f"Ontology {pin.ontology_id} is unavailable")
    try:
        release = await release_service.get(pin.release_id)
    except HTTPException:
        release = None
    if release is None or ontology_of(release) != pin.ontology_id:
        raise HTTPException(
            status, f"Release {pin.release_id} is not a release of {pin.ontology_id}",
        )
    if release.status != "PUBLISHED":
        raise HTTPException(status, f"Release {pin.release_id} is not published")
    return release


async def _readable(ontology_id: str, user: dict) -> bool:
    from app.modules.ontology import access
    from app.modules.ontology.registry import ontology_registry

    ontology = await ontology_registry.get(ontology_id)
    # A missing ontology is not "unreadable": the pin itself is broken (409).
    return ontology is None or access.can_read_ontology(ontology, user)


async def _view_fingerprint(pin: ViewPin, user: dict, agent_id: str | None, *, status: int) -> str:
    from app.modules.intelligence.semantic_views import semantic_view_service

    try:
        view = await semantic_view_service.pin_version_for_agent(
            pin.view_id, pin.version, user, agent_id=agent_id,
        )
    except HTTPException as exc:
        raise HTTPException(status, f"Semantic View {pin.view_id} version {pin.version} is "
                            "unavailable") from exc
    return str(view["fingerprint"])


async def normalize_agent_context(
    fields: dict, *, provided: set[str], user: dict, agent_id: str | None = None,
) -> None:
    """Check a saved context at the API edge (422 when it cannot be used).

    An explicit agent's ``semantic_view_ids`` becomes exactly its pinned views,
    so view usage and access reviews keep reading the one binding column.
    """
    if "agent_context" not in provided:
        fields.pop("agent_context", None)
        return
    raw = fields.get("agent_context")
    try:
        context = AgentContext.model_validate(raw) if raw else None
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None
    if context is None or not context.explicit:
        fields["agent_context"] = None
        return
    for pin in context.ontology_pins:
        await _pinned_release(pin, user, status=422)
    for view in context.semantic_views:
        await _view_fingerprint(view, user, agent_id, status=422)
    fields["agent_context"] = context.model_dump(mode="json")
    fields["semantic_view_ids"] = [view.view_id for view in context.semantic_views]


async def freeze_agent_context(
    agent: dict, user: dict, *, withhold_unreadable: bool = False,
) -> dict | None:
    """The concrete pins a release manifest stores: each release's manifest
    hash and each view version's fingerprint, written by the server.

    ``withhold_unreadable`` (a run of an unreleased draft): a pinned ontology
    the caller may not read is left out, as a run of a release leaves it out,
    instead of stopping the run.
    """
    context = stored_context(agent.get("agent_context"))
    if context is None:
        return None
    pins = []
    for pin in sorted(context.ontology_pins, key=lambda item: item.ontology_id):
        if withhold_unreadable and not await _readable(pin.ontology_id, user):
            continue
        release = await _pinned_release(pin, user, status=409)
        pins.append({
            "ontology_id": pin.ontology_id, "release_id": release.id,
            "manifest_hash": release.manifest_hash,
            "hash_version": release.hash_version or 1,
        })
    views = []
    for view in sorted(context.semantic_views, key=lambda item: item.view_id):
        views.append({
            "view_id": view.view_id, "version": view.version,
            "fingerprint": await _view_fingerprint(
                view, user, agent.get("agent_id"), status=409,
            ),
        })
    return {"context_mode": "EXPLICIT", "ontology_pins": pins, "semantic_views": views}


async def verify_frozen_releases(frozen: dict) -> None:
    """Each pinned release is still published and unchanged (409 otherwise).

    Role-dependent checks (ontology readers, view access) belong to the run's
    scope, which is built for the caller of each turn.
    """
    from app.modules.ontology.contracts import ontology_of, release_hash_matches
    from app.modules.ontology.releases import release_service

    for pin in frozen.get("ontology_pins") or []:
        try:
            release = await release_service.get(pin["release_id"])
        except HTTPException:
            release = None
        if (
            release is None or release.status != "PUBLISHED"
            or ontology_of(release) != pin["ontology_id"]
            or release.manifest_hash != pin["manifest_hash"]
            or not release_hash_matches(release)
        ):
            raise HTTPException(409, "Pinned business ontology release is unavailable")
