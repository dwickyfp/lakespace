"""Explicit agent context: pins, the run scope and the grounding gate.

Scenario matrix for multi-ontology Agent Context. Each test names the case it
covers; the fixture is two ontologies that both call something "revenue"
(see ``tests/unit/_ontology_multi.py``).
"""

from __future__ import annotations

import pytest
from fastapi import HTTPException

from app.modules.agents import context as context_module
from app.modules.agents.context import (
    AgentContext,
    freeze_agent_context,
    normalize_agent_context,
    verify_frozen_releases,
)
from app.modules.agents.context_scope import build_scope, checked_scope, choice_id
from app.modules.agents.tools.semantic_query import _terminal_code
from app.modules.assistant.tools import ToolOutcome
from app.modules.intelligence import semantic_views
from app.modules.ontology.grounding import ground_explicit, terminal_code
from app.modules.ontology.registry import OntologyUpdate
from tests.unit._ontology import ADMIN, ANALYST, FINANCE_STEWARD, SALES_STEWARD
from tests.unit._ontology_multi import (
    COMMERCIAL,
    FINANCE,
    SALES_ONLY,
    FakeViews,
    MultiWorld,
    finance_definition,
    run_context,
)


@pytest.fixture
async def world(monkeypatch):
    world = MultiWorld(monkeypatch)
    await world.domains()
    await world.ontologies(monkeypatch)
    world.views = FakeViews(world.catalog)
    monkeypatch.setattr(semantic_views, "semantic_view_service", world.views)
    return world


async def scoped(world, user=ANALYST, **agent):
    return await build_scope(world.agent(**agent), user, run_id="run-1")


async def grounded(world, question, user=ANALYST, *, choice=(), views=None, **agent):
    scope = await scoped(world, user, **agent)
    loaded = views or tuple(ref.view_id for ref in scope.effective_view_refs)
    result = await ground_explicit(question, run_context(user), scope, world.models(loaded),
                                   choice_ids=tuple(choice))
    return scope, result


# --- 1-6: saving and freezing the pins ---------------------------------------


async def test_01_a_legacy_context_pins_nothing():
    with pytest.raises(ValueError):
        AgentContext.model_validate({"context_mode": "LEGACY",
                                     "ontology_pins": [{"ontology_id": FINANCE,
                                                        "release_id": "r"}]})
    fields = {"agent_context": {"context_mode": "LEGACY"}}
    await normalize_agent_context(fields, provided={"agent_context"}, user=ANALYST)
    assert fields == {"agent_context": None}


async def test_02_saving_checks_every_pin_and_binds_exactly_the_pinned_views(world):
    fields = {"agent_context": world.agent()["agent_context"], "semantic_view_ids": ["other"]}
    await normalize_agent_context(fields, provided={"agent_context"}, user=ANALYST)
    assert fields["semantic_view_ids"] == ["sales_sv", "finance_sv"]
    assert fields["agent_context"]["context_mode"] == "EXPLICIT"


@pytest.mark.parametrize("case", ["duplicate", "wrong_ontology", "unpublished", "unreadable"])
async def test_03_an_unusable_pin_is_refused_on_save(world, case):
    context = world.agent()["agent_context"]
    user = ANALYST
    if case == "duplicate":
        context["ontology_pins"].append(dict(context["ontology_pins"][0]))
    elif case == "wrong_ontology":
        context["ontology_pins"][0]["release_id"] = world.finance_1.id
    elif case == "unpublished":
        prepared = await world.releases.prepare(
            context_module_release_prepare(), SALES_STEWARD, COMMERCIAL)
        context["ontology_pins"][0]["release_id"] = prepared.id
    else:
        user = SALES_ONLY  # may not read the Finance ontology it pins
    with pytest.raises(HTTPException) as refused:
        await normalize_agent_context({"agent_context": context},
                                      provided={"agent_context"}, user=user)
    assert refused.value.status_code == 422


def context_module_release_prepare():
    from app.modules.ontology.releases import ReleasePrepare

    return ReleasePrepare(note="draft")


async def test_04_a_release_manifest_freezes_hashes_and_fingerprints(world):
    frozen = await freeze_agent_context(world.agent(), ANALYST)
    assert [pin["ontology_id"] for pin in frozen["ontology_pins"]] == [COMMERCIAL, FINANCE]
    assert frozen["ontology_pins"][1]["manifest_hash"] == world.finance_1.manifest_hash
    assert frozen["ontology_pins"][1]["hash_version"] == 2
    assert {view["view_id"]: view["fingerprint"] for view in frozen["semantic_views"]} == {
        "finance_sv": world.catalog.history[("finance_sv", 1)].fingerprint,
        "sales_sv": world.catalog.history[("sales_sv", 1)].fingerprint,
    }


async def test_05_a_changed_release_hash_stops_the_run(world):
    frozen = await freeze_agent_context(world.agent(), ANALYST)
    await verify_frozen_releases(frozen)
    frozen["ontology_pins"][0]["manifest_hash"] = "sha256:" + "0" * 64
    with pytest.raises(HTTPException) as stopped:
        await verify_frozen_releases(frozen)
    assert stopped.value.status_code == 409


async def test_06_a_legacy_agent_configuration_and_fingerprint_are_unchanged():
    from app.modules.agents.versions import configuration

    legacy = configuration({"name": "Old", "semantic_view_ids": ["v"]})
    assert "agent_context" not in legacy
    assert "agent_context" not in configuration(
        {"name": "Old", "agent_context": {"context_mode": "LEGACY"}})
    explicit = configuration({"name": "New", "agent_context": {
        "context_mode": "EXPLICIT", "ontology_pins": [], "semantic_views": []}})
    assert explicit["agent_context"]["context_mode"] == "EXPLICIT"


# --- 7-10: the run scope -----------------------------------------------------


async def test_07_the_scope_carries_identity_pins_views_and_a_stable_hash(world):
    first = await scoped(world)
    again = await scoped(world)
    assert first.explicit and first.scope_hash == again.scope_hash
    assert [pin.ontology_id for pin in first.pins] == [COMMERCIAL, FINANCE]
    assert first.view_ids == ["finance_sv", "sales_sv"]
    public = first.public()
    assert "actor" not in public and public["withheld_ontologies"] == 0


async def test_08_an_ontology_the_role_may_not_read_is_left_out_of_the_scope(world):
    scope = await build_scope(
        world.agent(), SALES_ONLY, run_id="run-1",
        manifest={"id": "m-1", "fingerprint": "f",
                  "dependencies": {"agent_context": await freeze_agent_context(
                      world.agent(), ANALYST)}},
    )
    assert [pin.ontology_id for pin in scope.pins] == [COMMERCIAL]
    assert scope.withheld == 1


async def test_09_a_role_change_builds_the_scope_again(world):
    scope = await scoped(world)
    context = run_context(ANALYST, context_scope=scope, context_agent=world.agent())
    assert await checked_scope(context) is scope
    context.user = SALES_ONLY
    context.role = "sales_only"
    rebuilt = await checked_scope(context)
    assert rebuilt is not scope and rebuilt.scope_hash != scope.scope_hash
    assert context.context_scope is rebuilt


async def test_10_an_archived_pinned_ontology_is_not_read_by_its_readers(world):
    finance = await world.registry.get(FINANCE)
    await world.registry.update(FINANCE, OntologyUpdate(
        label="Finance", steward_roles=["finance_steward"], reader_roles=["finance_analyst"],
        status="ARCHIVED", expected_revision=finance.revision), ADMIN)
    scope = await build_scope(world.agent(), ANALYST, run_id="r", manifest={
        "id": "m", "fingerprint": "f", "dependencies": {"agent_context": {
            "context_mode": "EXPLICIT", "semantic_views": [],
            "ontology_pins": [{"ontology_id": FINANCE, "release_id": world.finance_1.id,
                               "manifest_hash": world.finance_1.manifest_hash}]}}})
    assert scope.pins == () and scope.withheld == 1


# --- 11-21: resolution and the gate --------------------------------------------


async def test_11_one_pinned_ontology_resolves_revenue_without_asking(world):
    _scope, result = await grounded(world, "revenue in January", pins=(COMMERCIAL,),
                                    views=("sales_sv",))
    assert terminal_code(result) == "RESOLVED_DEFINITION"
    assert result.view_id == "sales_sv" and list(result.required) == ["revenue"]
    provenance = result.provenance()
    assert provenance["concepts"][0]["ontology_id"] == COMMERCIAL
    assert provenance["concepts"][0]["release_id"] == world.commercial_1.id


async def test_12_two_pinned_definitions_ask_with_server_choices(world):
    scope, result = await grounded(world, "revenue in January")
    assert result.error_class == "CLARIFICATION_REQUIRED"
    (ambiguity,) = result.repair["ambiguities"]
    assert {item["ontology_id"] for item in ambiguity["candidates"]} == {COMMERCIAL, FINANCE}
    assert all(item["choice_id"] in scope.choices for item in ambiguity["candidates"])


async def test_13_a_server_choice_settles_the_term(world):
    scope = await scoped(world)
    finance = choice_id(scope, "thread-1", "revenue", world.recognized)
    _scope, result = await grounded(world, "revenue in January", choice=[finance])
    assert terminal_code(result) == "RESOLVED_DEFINITION"
    assert result.view_id == "finance_sv"


async def test_14_a_choice_from_another_thread_or_scope_selects_nothing(world):
    scope = await scoped(world)
    other_thread = choice_id(scope, "thread-2", "revenue", world.recognized)
    _scope, result = await grounded(world, "revenue in January", choice=[other_thread])
    assert result.error_class == "CLARIFICATION_REQUIRED"
    narrower = await scoped(world, pins=(FINANCE,), views=("finance_sv",))
    foreign = choice_id(narrower, "thread-1", "revenue", world.recognized)
    _scope, result = await grounded(world, "revenue in January", choice=[foreign])
    assert result.error_class == "CLARIFICATION_REQUIRED"


async def test_15_a_qualified_name_needs_no_question(world):
    _scope, result = await grounded(world, "Ledger RecognizedRevenue in January")
    assert terminal_code(result) == "RESOLVED_DEFINITION"
    assert result.view_id == "finance_sv"


async def test_16_naming_a_pinned_ontology_narrows_and_never_widens(world):
    _scope, narrowed = await grounded(world, "commercial revenue in January")
    assert narrowed.view_id == "sales_sv"
    # Finance is not pinned: naming it does not bring it in.
    _scope, kept = await grounded(world, "finance revenue in January", pins=(COMMERCIAL,),
                                  views=("sales_sv",))
    assert kept.view_id == "sales_sv"


async def test_17_no_approved_concept_named_stops_before_any_query(world):
    _scope, result = await grounded(world, "how many shoes did we sell")
    assert result.error_class == "NO_GROUNDED_CONCEPT"
    assert result.blocking and result.view_id is None


async def test_18_a_reader_without_any_pinned_ontology_gets_context_unavailable(world):
    _scope, result = await grounded(world, "revenue", SALES_ONLY, pins=(FINANCE,),
                                    views=("finance_sv",))
    assert result.error_class == "CONTEXT_UNAVAILABLE"


async def test_19_a_binding_outside_the_pinned_views_is_not_used(world):
    _scope, result = await grounded(world, "Ledger RecognizedRevenue", views=("sales_sv",))
    assert result.error_class == "NO_AUTHORIZED_REPRESENTATION"


async def test_20_a_stale_binding_reports_a_stale_dependency(world):
    world.catalog.publish("finance_sv", finance_definition(expression="SUM(sales.revenue)"))
    _scope, result = await grounded(world, "Ledger RecognizedRevenue")
    assert result.error_class == "STALE_DEPENDENCY"


async def test_21_metrics_from_two_views_need_reconciliation(world):
    _scope, result = await grounded(
        world, "Sales BookedRevenue versus Ledger RecognizedRevenue in January",
    )
    assert result.error_class == "RECONCILIATION_REQUIRED"


# --- 22-23: releases move on; terminal codes ---------------------------------


async def test_22_a_newer_release_does_not_move_a_pinned_agent(world):
    from app.modules.ontology.contracts import ConceptBody, ConceptChange
    from app.modules.ontology.service import DomainCreate

    billing = (await world.reads.create_domain(DomainCreate(
        name="Billing", ontology_id=FINANCE, steward_roles=["finance_steward"],
    ), ADMIN))["id"]
    await world.approved([ConceptChange(op="create", body=ConceptBody(
        domain_id=billing, kind="METRIC", slug="DeferredRevenue",
        label="Deferred revenue", definition="Billed, not yet recognized.",
        aliases=["revenue"]))], reviewers=(FINANCE_STEWARD,))
    newer = await world.release_of(FINANCE, FINANCE_STEWARD)
    assert newer.id != world.finance_1.id
    _scope, result = await grounded(world, "revenue", pins=(FINANCE,), views=("finance_sv",))
    # Release 1 knows one "revenue" in Finance; the newer one would ask.
    assert terminal_code(result) == "RESOLVED_DEFINITION"
    _scope, empty = await grounded(world, "revenue", pins=(), views=("sales_sv",))
    assert empty.status == "none" and not empty.blocking  # views only, no ontology


def test_23_terminal_codes_after_execution():
    assert _terminal_code(ToolOutcome(ok=True, summary="", data={"row_count": 3})) == "EXECUTED"
    assert _terminal_code(ToolOutcome(ok=True, summary="", data={"row_count": 0})) == "NO_ROWS"
    assert _terminal_code(ToolOutcome(ok=False, summary="", error="x",
                                      error_class="SEMANTIC_EXECUTION_ERROR")) == (
        "EXECUTION_FAILED")
    assert _terminal_code(ToolOutcome(ok=False, summary="", error="x",
                                      error_class="NO_GROUNDED_CONCEPT")) == (
        "NO_GROUNDED_CONCEPT")
    assert _terminal_code(ToolOutcome(ok=False, summary="", error="x",
                                      error_class="ONTOLOGY_UNAVAILABLE")) == (
        "CONTEXT_UNAVAILABLE")
    assert context_module.MAX_VIEW_PINS == 16


async def test_24_the_builder_preview_shows_scope_and_resolution_without_saving(world):
    from app.modules.agents.router import ContextPreviewRequest, preview_agent_context

    body = ContextPreviewRequest(agent_context=world.agent()["agent_context"],
                                 text="revenue in January")
    both = await preview_agent_context(body, user=ANALYST)
    assert both["resolution"]["code"] == "CLARIFICATION_REQUIRED"
    assert [item["ontology_id"] for item in both["scope"]["ontologies"]] == [COMMERCIAL, FINANCE]
    sales = await preview_agent_context(ContextPreviewRequest(
        agent_context=world.agent(pins=(COMMERCIAL,), views=("sales_sv",))["agent_context"],
        text="revenue in January"), user=ANALYST)
    assert sales["resolution"]["code"] == "RESOLVED_DEFINITION"
    assert sales["resolution"]["concepts"][0]["semantic_views"] == ["sales_sv"]
    legacy = await preview_agent_context(ContextPreviewRequest(
        agent_context={"context_mode": "LEGACY"}), user=ANALYST)
    assert legacy == {"scope": {"context_mode": "LEGACY"}, "resolution": None}
