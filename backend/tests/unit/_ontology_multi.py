"""Two independent ontologies that both call something "revenue".

``ont_commercial`` (Commercial, steward ``sales_steward``, open to every
role) defines Sales.BookedRevenue, bound to ``sales_sv.revenue``.
``ont_finance`` (Finance, steward ``finance_steward``, readers
``finance_analyst``) defines Ledger.RecognizedRevenue, bound to
``finance_sv.recognized_revenue``. Both have the alias "revenue", and each
ontology has published release 1. ``SALES_ONLY`` may read Commercial only.
"""

from __future__ import annotations

import copy
from types import SimpleNamespace

from app.modules.ontology import registry as registry_module
from app.modules.ontology import releases as releases_module
from app.modules.ontology import resolver as resolver_module
from app.modules.ontology.contracts import RepresentationChange
from app.modules.ontology.registry import OntologyCreate, OntologyRegistryService
from app.modules.ontology.releases import ReleasePrepare
from app.modules.ontology.service import DomainCreate
from tests.unit._ontology import ADMIN, ANALYST, FINANCE_STEWARD, SALES_STEWARD, definition, user
from tests.unit.test_business_ontology import World

SALES_ONLY = user("sally", "sales_only")
COMMERCIAL = "ont_commercial"
FINANCE = "ont_finance"


def finance_definition(*, expression: str = "SUM(sales.revenue) * 0.8") -> dict:
    value = definition()
    value["name"] = "finance_ledger"
    for metric in value["metrics"]:
        if metric["name"] == "revenue":
            metric["name"] = "recognized_revenue"
            metric["expression"] = expression
            metric["synonyms"] = []
    return value


class MultiWorld(World):
    async def ontologies(self, monkeypatch) -> None:
        self.registry = OntologyRegistryService(self.repository)
        monkeypatch.setattr(registry_module, "ontology_registry", self.registry)
        monkeypatch.setattr(releases_module, "release_service", self.releases)
        monkeypatch.setattr(resolver_module, "scoped_service", self.reads)
        self.catalog.publish("finance_sv", finance_definition())
        await self.registry.create(OntologyCreate(
            slug="commercial", label="Commercial", steward_roles=["sales_steward"],
        ), ADMIN)
        await self.registry.create(OntologyCreate(
            slug="finance", label="Finance", steward_roles=["finance_steward"],
            reader_roles=["finance_analyst"],
        ), ADMIN)
        self.sales_domain = (await self.reads.create_domain(DomainCreate(
            name="Sales", ontology_id=COMMERCIAL, steward_roles=["sales_steward"],
        ), ADMIN))["id"]
        self.ledger_domain = (await self.reads.create_domain(DomainCreate(
            name="Ledger", ontology_id=FINANCE, steward_roles=["finance_steward"],
        ), ADMIN))["id"]
        booked = await self.approved([
            self.concept(self.sales_domain, "BookedRevenue", label="Booked revenue",
                         unit="IDR", aliases=["revenue"],
                         definition="Orders booked in the month, before returns."),
            RepresentationChange(op="create", concept_id="@0", view_id="sales_sv",
                                 metric="revenue"),
        ], reviewers=(SALES_STEWARD,), submitter=ANALYST)
        recognized = await self.approved([
            self.concept(self.ledger_domain, "RecognizedRevenue", label="Recognized revenue",
                         unit="IDR", aliases=["revenue"],
                         definition="Revenue recognized in the ledger for the month."),
            RepresentationChange(op="create", concept_id="@0", view_id="finance_sv",
                                 metric="recognized_revenue"),
        ], reviewers=(FINANCE_STEWARD,), submitter=ANALYST)
        self.booked = self.concept_id(booked)
        self.recognized = self.concept_id(recognized)
        self.commercial_1 = await self.release_of(COMMERCIAL, SALES_STEWARD)
        self.finance_1 = await self.release_of(FINANCE, FINANCE_STEWARD)

    async def release_of(self, ontology_id: str, steward: dict):
        prepared = await self.releases.prepare(ReleasePrepare(note="pilot"), steward, ontology_id)
        assert prepared.status == "PREPARED", prepared.issues
        return await self.releases.publish(prepared.id, steward, ontology_id)

    def agent(self, *, pins=(COMMERCIAL, FINANCE), views=("sales_sv", "finance_sv"),
              agent_id="agent-revenue") -> dict:
        releases = {COMMERCIAL: self.commercial_1.id, FINANCE: self.finance_1.id}
        return {
            "agent_id": agent_id, "owner_name": "ana", "semantic_view_ids": list(views),
            "agent_context": {
                "context_mode": "EXPLICIT",
                "ontology_pins": [
                    {"ontology_id": item, "release_id": releases[item]} for item in pins
                ],
                "semantic_views": [{"view_id": item, "version": 1} for item in views],
            },
        }

    def models(self, views=("sales_sv", "finance_sv")):
        async def load():
            return [
                {"semantic_model_id": view, "name": view,
                 "definition": copy.deepcopy(self.catalog.history[(view, 1)].definition)}
                for view in views
            ]
        return load


class FakeViews:
    """``semantic_view_service`` for pins: the catalog's versions, as stored."""

    def __init__(self, catalog, hidden: dict[str, set[str]] | None = None) -> None:
        self.catalog = catalog
        self.hidden = hidden or {}

    async def pin_version_for_agent(self, view_id, version, user, *, agent_id=None):
        from fastapi import HTTPException

        found = self.catalog.history.get((view_id, version))
        if found is None or user.get("active_role") in self.hidden.get(view_id, set()):
            raise HTTPException(404, "Pinned Semantic View is unavailable or unauthorized")
        return {"id": view_id, "fingerprint": found.fingerprint, "version": version,
                "definition": found.definition}

    async def get_version_for_agent(self, view_id, version, fingerprint, user, *,
                                    agent_id=None):
        from fastapi import HTTPException

        found = await self.pin_version_for_agent(view_id, version, user, agent_id=agent_id)
        if found["fingerprint"] != fingerprint:
            raise HTTPException(409, "Pinned semantic definition has drifted")
        return {**found, "semantic_model_id": view_id, "name": view_id}


def run_context(user=ANALYST, **extra):
    values = {"user": user, "role": user["active_role"], "release_manifest": None,
              "ontology_release_id": None, "requested_semantic_view": None,
              "thread_id": "thread-1", "quality_facts": {}, **extra}
    return SimpleNamespace(**values)
