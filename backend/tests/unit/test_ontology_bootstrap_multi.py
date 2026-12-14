"""Bootstrap P0: several views, a diff with collisions, idempotent proposals."""

from __future__ import annotations

import pytest
from fastapi import HTTPException

from app.modules.ontology.bootstrap import BootstrapRequest, bootstrap, diff
from app.modules.ontology.service import DomainCreate
from tests.unit._ontology import ADMIN, ANALYST, SALES_STEWARD, definition
from tests.unit._ontology_multi import COMMERCIAL, SALES_ONLY, MultiWorld


@pytest.fixture
async def world(monkeypatch):
    world = MultiWorld(monkeypatch)
    await world.domains()
    await world.ontologies(monkeypatch)
    world.orders = (await world.reads.create_domain(DomainCreate(
        name="Orders", ontology_id=COMMERCIAL, steward_roles=["sales_steward"],
    ), ADMIN))["id"]
    return world


async def test_the_diff_covers_every_view_and_marks_collisions(world):
    preview = await diff(["sales_sv", "finance_sv"], world.sales_domain, ANALYST,
                         world.stewardship)
    assert preview["ontology_id"] == COMMERCIAL
    by = {(row["view_id"], row["metric"]): row for row in preview["rows"]}
    assert by[("sales_sv", "revenue")]["action"] == "exists"
    # Both views have order_count: the first is drafted, the second collides.
    assert by[("sales_sv", "order_count")]["action"] == "create"
    assert by[("finance_sv", "order_count")]["action"] == "collision"
    assert by[("finance_sv", "recognized_revenue")]["action"] == "create"
    assert preview["counts"]["collision"] >= 1


async def test_a_name_with_another_meaning_collides(world):
    # other_sv has its own unbound "revenue"; in Sales, "revenue" already
    # names BookedRevenue (bound to sales_sv), so a steward must decide.
    world.catalog.publish("other_sv", {**definition(), "name": "other"})
    preview = await diff(["other_sv"], world.sales_domain, ANALYST, world.stewardship)
    revenue = next(row for row in preview["rows"] if row["metric"] == "revenue")
    assert revenue["action"] == "collision" and revenue["concept_id"] == world.booked
    # In another domain the same metric is drafted.
    elsewhere = await diff(["other_sv"], world.orders, ANALYST, world.stewardship)
    assert next(row for row in elsewhere["rows"] if row["metric"] == "revenue")["action"] == (
        "create")


async def test_bootstrap_proposes_only_creates_and_is_idempotent(world):
    request = BootstrapRequest(view_ids=["sales_sv", "finance_sv"], domain_id=world.orders,
                               operation_id="bootstrap-0001")
    first = await bootstrap(request, ANALYST, world.stewardship)
    again = await bootstrap(request, ANALYST, world.stewardship)
    assert first.id == again.id and first.status == "PENDING"
    metrics = [change.metric for change in first.changes if hasattr(change, "metric")]
    assert sorted(metrics) == sorted(set(metrics))  # no metric drafted twice
    assert first.ontology_id == COMMERCIAL
    reviewed = await world.review(first, SALES_STEWARD)
    assert reviewed.status == "APPLIED"


async def test_bootstrap_reads_nothing_of_an_ontology_the_caller_cannot_read(world):
    with pytest.raises(HTTPException) as hidden:
        await diff(["finance_sv"], world.ledger_domain, SALES_ONLY, world.stewardship)
    assert hidden.value.status_code == 404


def test_the_earlier_single_view_request_still_works():
    request = BootstrapRequest(view_id="sales_sv", domain_id="dom", operation_id="op-000001")
    assert request.view_ids == ["sales_sv"]
    with pytest.raises(ValueError):
        BootstrapRequest(domain_id="dom", operation_id="op-000001")
