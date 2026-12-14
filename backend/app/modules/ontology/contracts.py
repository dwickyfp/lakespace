"""Versioned, credential-free contracts for the Supernova Business Ontology.

The ontology is shared business meaning for the whole deployment. Unlike the
scoped Context Graph, its identifiers never contain a principal or a role:
who may *see* a concept is decided separately, by its domain.
"""

from __future__ import annotations

import re
import uuid
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any, ClassVar, Literal

from pydantic import (
    Field,
    SerializerFunctionWrapHandler,
    field_validator,
    model_serializer,
    model_validator,
)

from app.modules.intelligence.contracts import Contract, SemanticRef, fingerprint, utc_now

SLUG = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,63}$")
ROLE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.\-]{0,127}$")
CURRENT_ALIAS = "current"
#: Every record written before ontologies were separate (migration 0143).
LEGACY_ONTOLOGY = "ont_legacy"
ONTOLOGY_SLUG = re.compile(r"^[a-z][a-z0-9_]{0,39}$")
ONTOLOGY_ID = re.compile(r"^ont_[a-z][a-z0-9_]{0,39}$")


def alias_id(ontology_id: str | None) -> str:
    """The alias that names an ontology's current release.

    ``ont_legacy`` keeps the deployment-wide ``current`` alias, so its meaning
    is unchanged; another ontology moves ``current:<ontology id>``.
    """
    ontology = ontology_id or LEGACY_ONTOLOGY
    return CURRENT_ALIAS if ontology == LEGACY_ONTOLOGY else f"{CURRENT_ALIAS}:{ontology}"


def ontology_of(record: Any) -> str:
    """The ontology a record belongs to; a record without one is ``ont_legacy``."""
    return getattr(record, "ontology_id", None) or LEGACY_ONTOLOGY


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


class LaterFields(Contract):
    """Contract version 2 fields (frames 16-16f) are optional and, while unset,
    left out of every dump: stored payloads, content fingerprints, release
    manifests, proposal digests and the OSI export of a record written before
    them stay byte for byte the same."""

    LATER: ClassVar[frozenset[str]] = frozenset()

    @model_serializer(mode="wrap")
    def _omit_unset_later(self, handler: SerializerFunctionWrapHandler) -> Any:
        data = handler(self)
        if isinstance(data, dict):
            for name in self.LATER:
                if name in data and data[name] is None:
                    del data[name]
        return data


TABLE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){1,2}$")
COLUMN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
VERB = re.compile(r"^[a-z][a-z ]{0,38}[a-z]$")
Cardinality = Literal["1-1", "1-n", "n-1", "n-n"]
DomainIcon = Literal[
    "users",
    "receipt",
    "truck",
    "percent",
    "box",
    "wallet",
    "chart",
    "building",
    "globe",
    "tag",
]
DomainTone = Literal["lake", "green", "amber", "teal", "violet", "rose", "slate"]
#: The picture on a concept card (frame 16); the domain icons plus a few concept ones.
ConceptIcon = Literal[
    "users",
    "receipt",
    "truck",
    "percent",
    "box",
    "wallet",
    "chart",
    "building",
    "globe",
    "tag",
    "layers",
    "sigma",
    "package",
    "calendar",
    "store",
]


class TableRef(Contract):
    """A physical table (``database.table`` or ``catalog.database.table``) and its key."""

    table: str = Field(min_length=3, max_length=256)
    keys: list[str] = Field(min_length=1, max_length=4)

    @field_validator("table")
    @classmethod
    def valid_table(cls, value: str) -> str:
        if not TABLE.match(value):
            raise ValueError("Name a table as database.table")
        return value

    @field_validator("keys")
    @classmethod
    def valid_keys(cls, values: list[str]) -> list[str]:
        if any(not COLUMN.match(value) for value in values):
            raise ValueError("Key columns are letters, digits and underscores")
        if len({value.casefold() for value in values}) != len(values):
            raise ValueError("Key columns are unique")
        return values


class ConceptKind(StrEnum):
    TERM = "TERM"
    BUSINESS_ENTITY = "BUSINESS_ENTITY"
    METRIC = "METRIC"
    DIMENSION = "DIMENSION"
    MEASURE = "MEASURE"
    POLICY = "POLICY"
    GOAL = "GOAL"
    BUSINESS_EVENT_TYPE = "BUSINESS_EVENT_TYPE"
    ACTION_TYPE = "ACTION_TYPE"
    PROCESS = "PROCESS"


class Classification(StrEnum):
    INTERNAL = "INTERNAL"
    CONFIDENTIAL = "CONFIDENTIAL"
    RESTRICTED = "RESTRICTED"
    HIGHLY_SENSITIVE = "HIGHLY_SENSITIVE"


class Actor(Contract):
    """Who wrote a revision, taken from the authenticated session."""

    principal: str = Field(min_length=1, max_length=128)
    active_role: str = Field(min_length=1, max_length=128)
    security_context_version: int = Field(ge=1)

    @classmethod
    def from_user(cls, user: dict) -> Actor:
        from app.modules.assistant.security import session_security

        context = session_security(user)
        return cls(
            principal=context.principal,
            active_role=context.active_role,
            security_context_version=context.security_context_version,
        )


class OntologyRecord(Contract):
    id: str = Field(min_length=1, max_length=64)
    revision: int = Field(default=1, ge=1)
    actor: Actor
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)

    def content_fingerprint(self) -> str:
        return fingerprint(
            self.model_dump(mode="json", exclude={"revision", "actor", "created_at", "updated_at"})
        )


def _roles(values: list[str]) -> list[str]:
    cleaned = sorted({value.strip() for value in values if value.strip()})
    for value in cleaned:
        if not ROLE.match(value):
            raise ValueError(f"Invalid role name: {value}")
    return cleaned


def _ontology_id(value: str | None) -> str | None:
    """A record of ``ont_legacy`` stores no ontology id, so its payload,
    fingerprint and every hash over it stay as they were before 0143."""
    if value is None or value == LEGACY_ONTOLOGY:
        return None
    if not ONTOLOGY_ID.match(value):
        raise ValueError("Name an ontology by its id, such as ont_sales")
    return value


class OntologyMember(LaterFields):
    """The ontology a record belongs to, for good. Unset is ``ont_legacy``,
    which stores nothing, so a legacy payload, its fingerprint and every hash
    over it stay as they were before ontologies were separate."""

    LATER = frozenset({"ontology_id"})

    ontology_id: str | None = Field(default=None, max_length=64)

    @field_validator("ontology_id")
    @classmethod
    def valid_ontology(cls, value: str | None) -> str | None:
        return _ontology_id(value)


class Ontology(OntologyRecord):
    """An independent release namespace: its own domains, releases and pointer.

    ACCOUNTADMIN creates and changes it; its steward roles publish and roll
    back its releases; its reader roles (none: everyone) may see it.
    """

    slug: str = Field(min_length=1, max_length=40)
    label: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=2000)
    status: Literal["ACTIVE", "ARCHIVED"] = "ACTIVE"
    steward_roles: list[str] = Field(min_length=1, max_length=16)
    reader_roles: list[str] = Field(default_factory=list, max_length=64)

    @field_validator("slug")
    @classmethod
    def valid_slug(cls, value: str) -> str:
        if not ONTOLOGY_SLUG.match(value):
            raise ValueError("Ontology slugs are lowercase letters, digits and underscores")
        return value

    @field_validator("steward_roles", "reader_roles")
    @classmethod
    def clean_roles(cls, values: list[str]) -> list[str]:
        return _roles(values)

    @model_validator(mode="after")
    def id_from_slug(self):
        if self.id != f"ont_{self.slug}":
            raise ValueError("An ontology's id is ont_ followed by its slug")
        if not self.steward_roles:
            raise ValueError("An ontology needs at least one steward role")
        return self


class Domain(OntologyRecord, OntologyMember):
    LATER = frozenset({"icon", "tone", "ontology_id"})


    name: str = Field(min_length=1, max_length=64)
    parent_id: str | None = Field(default=None, max_length=64)
    description: str = Field(default="", max_length=2000)
    steward_roles: list[str] = Field(min_length=1, max_length=16)
    visibility_roles: list[str] = Field(default_factory=list, max_length=64)
    status: Literal["ACTIVE", "RETIRED"] = "ACTIVE"
    icon: DomainIcon | None = None
    tone: DomainTone | None = None

    @field_validator("steward_roles", "visibility_roles")
    @classmethod
    def clean_roles(cls, values: list[str]) -> list[str]:
        return _roles(values)


    @model_validator(mode="after")
    def has_steward(self):
        if not self.steward_roles:
            raise ValueError("A domain needs at least one steward role")
        return self

    @field_validator("name")
    @classmethod
    def slug_name(cls, value: str) -> str:
        if not SLUG.match(value):
            raise ValueError("Domain names are letters, digits and underscores")
        return value


class ConceptBody(LaterFields):
    """The business meaning a steward approves."""

    LATER = frozenset({"stands_for", "headline_label", "icon", "summary"})

    domain_id: str = Field(min_length=1, max_length=64)
    kind: ConceptKind
    slug: str = Field(min_length=1, max_length=64)
    label: str = Field(min_length=1, max_length=200)
    definition: str = Field(min_length=1, max_length=8000)
    aliases: list[str] = Field(default_factory=list, max_length=32)
    unit: str | None = Field(default=None, max_length=64)
    grain: str | None = Field(default=None, max_length=200)
    time_semantics: str | None = Field(default=None, max_length=500)
    exclusions: list[str] = Field(default_factory=list, max_length=32)
    classification: Classification = Classification.INTERNAL
    #: The table whose rows are this concept, and its key (frames 16a, 16d).
    stands_for: TableRef | None = None
    #: What the card's live figure is called, such as "Orders · 30 days" (frame 16).
    headline_label: str | None = Field(default=None, min_length=1, max_length=60)
    #: The card's picture (frame 16).
    icon: ConceptIcon | None = None
    #: A short line for the concept's card when the definition is longer (frames 16, 16e).
    summary: str | None = Field(default=None, min_length=1, max_length=120)

    @field_validator("slug")
    @classmethod
    def valid_slug(cls, value: str) -> str:
        if not SLUG.match(value):
            raise ValueError("Concept slugs are letters, digits and underscores")
        return value

    @field_validator("aliases")
    @classmethod
    def clean_aliases(cls, values: list[str]) -> list[str]:
        seen: dict[str, str] = {}
        for value in values:
            text = " ".join(value.split())
            if not text or len(text) > 200:
                raise ValueError("Aliases are 1-200 characters")
            seen.setdefault(text.casefold(), text)
        return sorted(seen.values(), key=str.casefold)


class Concept(OntologyRecord, ConceptBody, OntologyMember):
    """One approved version of a concept; every revision is immutable."""

    LATER = ConceptBody.LATER | {"ontology_id"}

    status: Literal["APPROVED", "DEPRECATED"] = "APPROVED"
    proposal_id: str = Field(min_length=1, max_length=64)


class RelationType(StrEnum):
    IS_A = "IS_A"
    HAS_PART = "HAS_PART"
    DERIVES = "DERIVES"
    MEASURES = "MEASURES"
    APPLIES_TO = "APPLIES_TO"
    EQUIVALENT_TO = "EQUIVALENT_TO"
    RELATED_TO = "RELATED_TO"
    AFFECTS_GOAL = "AFFECTS_GOAL"


def relation_id(source_id: str, relation: RelationType, target_id: str) -> str:
    if relation in {RelationType.EQUIVALENT_TO, RelationType.RELATED_TO}:
        source_id, target_id = sorted((source_id, target_id))
    return "rel_" + fingerprint([source_id, relation.value, target_id])[:32]


class RelationWording(LaterFields):
    """How a relation reads and joins (frames 16-16f): "Customer places Order,
    1-n", joined through a table on its keys. All optional."""

    LATER = frozenset({"verb", "cardinality", "join"})

    verb: str | None = Field(default=None, min_length=2, max_length=40)
    cardinality: Cardinality | None = None
    join: TableRef | None = None

    @field_validator("verb")
    @classmethod
    def valid_verb(cls, value: str | None) -> str | None:
        if value is not None and not VERB.match(value):
            raise ValueError("A relation verb is lowercase words, such as 'places'")
        return value


class Relation(OntologyRecord, RelationWording, OntologyMember):
    LATER = RelationWording.LATER | {"ontology_id"}

    source_id: str = Field(min_length=1, max_length=64)
    type: RelationType
    target_id: str = Field(min_length=1, max_length=64)
    justification: str = Field(min_length=1, max_length=2000)
    status: Literal["ACTIVE", "RETIRED"] = "ACTIVE"
    proposal_id: str = Field(min_length=1, max_length=64)


class Representation(OntologyRecord, OntologyMember):
    """A validated binding of a concept to one published semantic metric."""

    concept_id: str = Field(min_length=1, max_length=64)
    semantic: SemanticRef
    metric: str = Field(min_length=1, max_length=128)
    claim_fingerprint: str = Field(min_length=64, max_length=64)
    purpose: str = Field(default="general", min_length=1, max_length=64)
    unit: str | None = Field(default=None, max_length=64)
    status: Literal["VALIDATED", "STALE", "REVOKED"] = "VALIDATED"
    status_reason: str | None = Field(default=None, max_length=500)
    validated_at: datetime = Field(default_factory=utc_now)
    proposal_id: str = Field(min_length=1, max_length=64)


# --- proposals -------------------------------------------------------------


class ConceptChange(Contract):
    target: Literal["concept"] = "concept"
    op: Literal["create", "update", "deprecate"]
    concept_id: str = Field(default="", max_length=64)
    base_revision: int = Field(default=0, ge=0)
    body: ConceptBody | None = None

    @model_validator(mode="after")
    def shape(self):
        if self.op == "create":
            if self.base_revision or self.body is None:
                raise ValueError("Creating a concept needs a body and no base revision")
        elif not self.concept_id or not self.base_revision:
            raise ValueError("Changing a concept needs its id and base revision")
        if self.op == "update" and self.body is None:
            raise ValueError("Updating a concept needs the new body")
        if self.op == "deprecate" and self.body is not None:
            raise ValueError("Deprecating a concept takes no body")
        return self


class RelationChange(RelationWording):
    target: Literal["relation"] = "relation"
    op: Literal["create", "retire"]
    source_id: str = Field(min_length=1, max_length=64)
    type: RelationType
    target_id: str = Field(min_length=1, max_length=64)
    justification: str = Field(default="", max_length=2000)

    @model_validator(mode="after")
    def shape(self):
        if self.source_id == self.target_id:
            raise ValueError("A relation needs two different concepts")
        if self.op == "create" and not self.justification.strip():
            raise ValueError("A new relation needs a justification")
        return self


class RepresentationChange(Contract):
    target: Literal["representation"] = "representation"
    op: Literal["create", "revoke"]
    representation_id: str = Field(default="", max_length=64)
    base_revision: int = Field(default=0, ge=0)
    concept_id: str = Field(default="", max_length=64)
    view_id: str = Field(default="", max_length=128)
    metric: str = Field(default="", max_length=128)
    purpose: str = Field(default="general", min_length=1, max_length=64)

    @model_validator(mode="after")
    def shape(self):
        if self.op == "create" and not (self.concept_id and self.view_id and self.metric):
            raise ValueError("A representation needs a concept, a semantic view and a metric")
        if self.op == "revoke" and not (self.representation_id and self.base_revision):
            raise ValueError("Revoking a representation needs its id and base revision")
        return self


Change = Annotated[
    ConceptChange | RelationChange | RepresentationChange, Field(discriminator="target")
]


class Review(Contract):
    operation_id: str = Field(min_length=8, max_length=64)
    principal: str = Field(min_length=1, max_length=128)
    active_role: str = Field(min_length=1, max_length=128)
    domain_ids: list[str] = Field(max_length=32)
    decision: Literal["APPROVE", "REJECT"]
    rationale: str = Field(min_length=1, max_length=2000)
    at: datetime = Field(default_factory=utc_now)


class Proposal(OntologyRecord, OntologyMember):
    """Changes to domains of one ontology, applied once their stewards approve."""

    title: str = Field(min_length=1, max_length=200)
    rationale: str = Field(min_length=1, max_length=4000)
    source: Literal["USER", "BOOTSTRAP", "AGENT", "AUTOPILOT", "NEWS", "ENGINE"] = "USER"
    base_release_id: str | None = Field(default=None, max_length=64)
    changes: list[Change] = Field(min_length=1, max_length=200)
    domain_ids: list[str] = Field(min_length=1, max_length=32)
    submitter: str = Field(min_length=1, max_length=128)
    operation_id: str = Field(min_length=8, max_length=64)
    request_digest: str = Field(min_length=64, max_length=64)
    status: Literal["PENDING", "APPROVED", "APPLIED", "REJECTED", "WITHDRAWN"] = "PENDING"
    reviews: list[Review] = Field(default_factory=list, max_length=64)


# --- releases ----------------------------------------------------------------


class ReleaseMember(Contract):
    kind: Literal["domain", "concept", "relation", "representation"]
    id: str = Field(min_length=1, max_length=64)
    revision: int = Field(ge=1)
    fingerprint: str = Field(min_length=64, max_length=64)


class Release(OntologyRecord, OntologyMember):
    """An immutable manifest of exact revisions of one ontology.

    A release of ``ont_legacy`` keeps the v1 shape: a deployment-wide
    sequence and a manifest hash without the ontology. Any other ontology's
    release has a per-ontology sequence and a v2 hash that includes its id.
    """

    LATER = frozenset({
        "ontology_id", "hash_version", "publish_operation_id", "publish_digest",
    })

    #: 2 for a release that is not ``ont_legacy``; unset is v1.
    hash_version: Literal[2] | None = None
    #: The publish request that published it, for an idempotent retry.
    publish_operation_id: str | None = Field(default=None, min_length=8, max_length=64)
    publish_digest: str | None = Field(default=None, min_length=64, max_length=64)
    sequence: int = Field(ge=1)
    base_release_id: str | None = Field(default=None, max_length=64)
    members: list[ReleaseMember] = Field(max_length=20000)
    manifest_hash: str = Field(min_length=64, max_length=64)
    status: Literal["PREPARED", "BLOCKED", "PUBLISHED"] = "PREPARED"
    issues: list[str] = Field(default_factory=list, max_length=200)
    warnings: list[str] = Field(default_factory=list, max_length=200)
    note: str = Field(default="", max_length=2000)
    published_at: datetime | None = None


class Alias(OntologyRecord, OntologyMember):
    """Which release of an ontology is current. Moving it is an optimistic
    compare-and-swap; its id is :func:`alias_id` of the ontology."""

    release_id: str = Field(min_length=1, max_length=64)
    previous_release_id: str | None = Field(default=None, max_length=64)
    reason: str = Field(min_length=1, max_length=2000)


def manifest_hash(members: list[ReleaseMember], ontology_id: str | None = None) -> str:
    """v1 for ``ont_legacy`` (unchanged), v2 with the ontology id otherwise."""
    rows = sorted(
        (member.kind, member.id, member.revision, member.fingerprint) for member in members
    )
    ontology = ontology_id or LEGACY_ONTOLOGY
    if ontology == LEGACY_ONTOLOGY:
        return fingerprint(rows)
    return fingerprint(["ontology-manifest/v2", ontology, rows])


def release_hash_matches(release: Release) -> bool:
    """Recompute a release's manifest hash with the formula it was written with."""
    if release.hash_version == 2:
        return manifest_hash(release.members, release.ontology_id) == release.manifest_hash
    return manifest_hash(release.members) == release.manifest_hash
