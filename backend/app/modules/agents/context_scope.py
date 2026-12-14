"""The business context of one agent run.

Built once per run, after the caller is authorized and before the first
business-term hint, from the agent's release manifest (or, for an unreleased
draft, its saved pins frozen for this run). Every ontology read of the run
(the term hint, ``ontology_resolve``, ``ontology_explain``, ``semantic_query``)
uses the same scope, so they all see the same ontologies, releases and view
versions.

The scope is cached only on the run. :func:`checked_scope` checks it again
before a query, a resumed run and a stored result: a different caller, role or
security-context version builds it again for the caller as they are now.

A ``LEGACY`` scope records what a legacy agent uses (the deployment's current
release and bound views) and changes nothing about how it answers.
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import asdict, dataclass, field
from typing import Any, Literal

from fastapi import HTTPException

logger = logging.getLogger(__name__)

Surface = Literal["studio", "mission", "automation", "evaluation", "dataviz"]

#: The outcome of one governed business question.
TERMINAL_CODES = (
    "RESOLVED_DEFINITION",
    "CLARIFICATION_REQUIRED",
    "NO_GROUNDED_CONCEPT",
    "NO_AUTHORIZED_REPRESENTATION",
    "STALE_DEPENDENCY",
    "RECONCILIATION_REQUIRED",
    "CONTEXT_UNAVAILABLE",
    "NO_ROWS",
    "EXECUTION_FAILED",
    "EXECUTED",
)


@dataclass(frozen=True)
class ScopePin:
    ontology_id: str
    release_id: str
    manifest_hash: str
    slug: str
    label: str


@dataclass(frozen=True)
class ViewRef:
    view_id: str
    version: int
    fingerprint: str


@dataclass
class ContextScope:
    run_id: str
    actor: str
    active_role: str
    security_context_version: int
    context_mode: Literal["LEGACY", "EXPLICIT"]
    manifest_id: str | None
    manifest_hash: str | None
    pins: tuple[ScopePin, ...]
    effective_view_refs: tuple[ViewRef, ...]
    surface: Surface = "studio"
    purpose: str = "general"
    #: Pinned ontologies the caller may not read: left out of the scope.
    withheld: int = 0
    scope_hash: str = ""
    #: Clarification choices offered in this run, by choice id.
    choices: dict[str, dict[str, Any]] = field(default_factory=dict, compare=False)

    def __post_init__(self) -> None:
        if not self.scope_hash:
            self.scope_hash = scope_hash(self)

    @property
    def explicit(self) -> bool:
        return self.context_mode == "EXPLICIT"

    @property
    def view_ids(self) -> list[str]:
        return [ref.view_id for ref in self.effective_view_refs]

    def public(self) -> dict[str, Any]:
        """What a trace, the preview and an evaluation record may show."""
        return {
            "context_mode": self.context_mode,
            "scope_hash": self.scope_hash,
            "manifest_id": self.manifest_id,
            "ontologies": [
                {"ontology_id": pin.ontology_id, "release_id": pin.release_id,
                 "manifest_hash": pin.manifest_hash, "label": pin.label}
                for pin in self.pins
            ],
            "semantic_views": [asdict(ref) for ref in self.effective_view_refs],
            "withheld_ontologies": self.withheld,
            "surface": self.surface,
            "purpose": self.purpose,
        }


def scope_hash(scope: ContextScope) -> str:
    """Identity of what the run may read: caller, role, pins, views, purpose."""
    body = {
        "actor": scope.actor, "role": scope.active_role,
        "scv": scope.security_context_version, "mode": scope.context_mode,
        "manifest": scope.manifest_hash,
        "pins": [[pin.ontology_id, pin.release_id, pin.manifest_hash] for pin in scope.pins],
        "views": [[ref.view_id, ref.version, ref.fingerprint] for ref in scope.effective_view_refs],
        "surface": scope.surface, "purpose": scope.purpose,
    }
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
    return "scope/v1:" + hashlib.sha256(canonical.encode()).hexdigest()


def _identity(user: dict, role: str | None) -> tuple[str, str, int]:
    from app.modules.assistant.security import session_security

    security = session_security({**user, **({"active_role": role} if role else {})})
    return security.principal, security.active_role, security.security_context_version


async def build_scope(
    agent: dict,
    user: dict,
    *,
    run_id: str,
    manifest: dict | None = None,
    role: str | None = None,
    surface: Surface = "studio",
    purpose: str = "general",
) -> ContextScope:
    """The run's scope, as ``user`` under their active (or the given) role.

    Raises 409 when an explicit agent's pins cannot be used at all (a pinned
    release is gone or changed): the run must not answer from anything else.
    """
    from app.modules.agents.context import freeze_agent_context, stored_context
    from app.modules.ontology import access
    from app.modules.ontology.registry import ontology_registry

    actor, active_role, version = _identity(user, role)
    caller = {**user, "active_role": active_role}
    frozen = (manifest or {}).get("dependencies", {}).get("agent_context") if manifest else None
    if frozen is None and stored_context(agent.get("agent_context")) is not None:
        if manifest is not None:
            # A released agent whose manifest predates its context answers
            # as released (legacy) until a new release freezes the context.
            frozen = None
        else:
            draft = stored_context(agent.get("agent_context"))
            frozen = await freeze_agent_context(agent, caller, withhold_unreadable=True)
            if frozen is not None and draft is not None:
                frozen["withheld"] = len(draft.ontology_pins) - len(frozen["ontology_pins"])
    manifest_id = (manifest or {}).get("id")
    manifest_hash = (manifest or {}).get("fingerprint")
    if frozen is None:
        from app.modules.agents.semantic.access import bound_view_ids

        pins: list[ScopePin] = []
        try:
            alias = await _legacy_alias()
        except Exception as exc:  # noqa: BLE001 - legacy grounding reports it itself
            logger.info("Legacy ontology alias unreadable: %s", type(exc).__name__)
            alias = None
        if alias is not None:
            pins.append(ScopePin("ont_legacy", alias[0], alias[1], "legacy", "Legacy ontology"))
        views = tuple(
            ViewRef(str(item["view_id"]), int(item["version"]), str(item["fingerprint"]))
            for item in ((manifest or {}).get("dependencies", {}).get("semantic_views") or [])
        ) or tuple(ViewRef(view_id, 0, "") for view_id in bound_view_ids(agent))
        return ContextScope(
            run_id=run_id, actor=actor, active_role=active_role,
            security_context_version=version, context_mode="LEGACY",
            manifest_id=manifest_id, manifest_hash=manifest_hash, pins=tuple(pins),
            effective_view_refs=views, surface=surface, purpose=purpose,
        )
    readable: list[ScopePin] = []
    withheld = int(frozen.get("withheld") or 0)
    for pin in frozen.get("ontology_pins") or []:
        ontology = await ontology_registry.get(pin["ontology_id"])
        if ontology is None:
            raise HTTPException(409, "A pinned business ontology no longer exists")
        if not access.can_read_ontology(ontology, caller):
            withheld += 1
            continue
        readable.append(ScopePin(pin["ontology_id"], pin["release_id"], pin["manifest_hash"],
                                 ontology.slug, ontology.label))
    return ContextScope(
        run_id=run_id, actor=actor, active_role=active_role,
        security_context_version=version, context_mode="EXPLICIT",
        manifest_id=manifest_id, manifest_hash=manifest_hash, pins=tuple(readable),
        effective_view_refs=tuple(
            ViewRef(str(item["view_id"]), int(item["version"]), str(item["fingerprint"]))
            for item in frozen.get("semantic_views") or []
        ),
        surface=surface, purpose=purpose, withheld=withheld,
    )


async def _legacy_alias() -> tuple[str, str] | None:
    from app.modules.ontology.releases import release_service

    alias = await release_service.alias()
    if alias is None:
        return None
    release = await release_service.get(alias.release_id)
    return release.id, release.manifest_hash


async def checked_scope(context: Any, *, agent: dict | None = None) -> ContextScope | None:
    """The run's scope, built again if the caller or role changed since.

    Called before a query, when a run resumes and before a stored result is
    shown. ``None`` when the run has no scope (no agent).
    """
    scope: ContextScope | None = getattr(context, "context_scope", None)
    if scope is None:
        return None
    user = getattr(context, "user", None) or {}
    actor, role, version = _identity(user, getattr(context, "role", None))
    if (actor, role, version) == (
        scope.actor, scope.active_role, scope.security_context_version,
    ):
        return scope
    source = agent or getattr(context, "context_agent", None)
    if source is None:
        raise HTTPException(409, "The run's business context changed; start a new question")
    rebuilt = await build_scope(
        source, user, run_id=scope.run_id, manifest=getattr(context, "release_manifest", None),
        role=role, surface=scope.surface, purpose=scope.purpose,
    )
    context.context_scope = rebuilt
    return rebuilt


def choice_id(scope: ContextScope, thread_id: str | None, term: str, candidate: str) -> str:
    """A server-made id for one clarification choice.

    It is bound to the question's term, the thread and the scope hash, so a
    choice made in one scope or thread never selects anything in another.
    """
    body = "|".join((scope.scope_hash, thread_id or scope.run_id, term, candidate))
    return "choice/" + hashlib.sha256(body.encode()).hexdigest()[:24]
