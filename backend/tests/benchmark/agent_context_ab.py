"""A/B of the grounding gate: legacy agents against explicit agent context.

Deterministic: no model runs. The same questions go through the legacy gate
(``ground``: the deployment's current release, the agent's bound views) and the
explicit gate (``ground_explicit``: pinned releases and view versions). Both
worlds hold the same meaning: Sales.BookedRevenue (bound to ``sales_sv``) and
Ledger.RecognizedRevenue (bound to ``finance_sv``), both aliased "revenue".
In the legacy world they share ``ont_legacy``; in the explicit world they are
the ``ont_commercial`` and ``ont_finance`` ontologies.

Phase ``after_release``: a steward then publishes a release adding
Billing.DeferredRevenue, also aliased "revenue". A legacy agent moves to it
(``current``); a pinned agent does not.

Measured per mode: outcomes against the expected behaviour, how often the gate
asks or stops before any query, and gate latency (cold: first call after the
release cache is emptied; warm: the same call repeated). Run::

    UV_NO_SYNC=1 python -m tests.benchmark.agent_context_ab --repeat 20 --out <file>
"""

from __future__ import annotations

import argparse
import asyncio
import json
import platform
import statistics
import subprocess
import time
from typing import Any

import pytest

from app.modules.agents.context_scope import build_scope
from app.modules.ontology import grounding as grounding_module
from app.modules.ontology.contracts import ConceptBody, ConceptChange, RepresentationChange
from app.modules.ontology.grounding import ground, ground_explicit, terminal_code
from app.modules.ontology.resolver import ConceptResolver
from app.modules.ontology.service import DomainCreate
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

#: (category, question, agent, user, expected before, expected after the new
#: release). Expected values follow the explicit-mode contract: a concept slug
#: answered, "ASK", "RECON" (needs a reconciliation view) or "STOP" (no query).
_PERIODS = ("last month", "in January 2026", "month to date", "this quarter", "last week")
CASES: list[tuple[str, str, str, str, str, str]] = [
    *[("single_ontology", f"revenue {period} by city", "sales", "analyst",
       "BookedRevenue", "BookedRevenue") for period in _PERIODS],
    *[("single_ontology", f"revenue {period} by city", "finance", "analyst",
       "RecognizedRevenue", "RecognizedRevenue") for period in _PERIODS],
    *[("ambiguous_alias", f"revenue {period}", "both", "analyst", "ASK", "ASK")
      for period in _PERIODS],
    ("definitions", "Sales BookedRevenue last month", "both", "analyst",
     "BookedRevenue", "BookedRevenue"),
    ("definitions", "Ledger RecognizedRevenue last month", "both", "analyst",
     "RecognizedRevenue", "RecognizedRevenue"),
    ("definitions", "booked revenue in Jakarta", "both", "analyst",
     "BookedRevenue", "BookedRevenue"),
    ("definitions", "recognized revenue in Jakarta", "both", "analyst",
     "RecognizedRevenue", "RecognizedRevenue"),
    ("cross_ontology", "booked revenue versus recognized revenue last month", "both",
     "analyst", "RECON", "RECON"),
    ("cross_ontology", "Sales BookedRevenue and Ledger RecognizedRevenue by city", "both",
     "analyst", "RECON", "RECON"),
    ("access_revoked", "revenue last month by city", "both", "sales_only",
     "BookedRevenue", "BookedRevenue"),
    ("access_revoked", "revenue last month by city", "finance", "sales_only", "STOP", "STOP"),
    ("access_revoked", "recognized revenue in Jakarta", "finance", "sales_only",
     "STOP", "STOP"),
    ("no_business_term", "how many shoes last month", "sales", "analyst", "STOP", "STOP"),
    ("no_business_term", "how many shoes last month", "both", "analyst", "STOP", "STOP"),
    ("no_business_term", "top cities by visits", "finance", "analyst", "STOP", "STOP"),
    ("no_business_term", "list the sales channels", "sales", "analyst", "STOP", "STOP"),
    ("definitions", "what is recognized revenue", "finance", "analyst",
     "RecognizedRevenue", "RecognizedRevenue"),
    ("ambiguous_alias", "total revenue for Jakarta", "both", "analyst", "ASK", "ASK"),
]
AGENT_VIEWS = {"sales": ("sales_sv",), "finance": ("finance_sv",),
               "both": ("sales_sv", "finance_sv")}
AGENT_PINS = {"sales": (COMMERCIAL,), "finance": (FINANCE,), "both": (COMMERCIAL, FINANCE)}
USERS = {"analyst": ANALYST, "sales_only": SALES_ONLY}


def _p95(values: list[float]) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(0.95 * (len(ordered) - 1))))]


def outcome(result) -> str:
    code = terminal_code(result)
    if code == "CLARIFICATION_REQUIRED":
        return "ASK"
    if code == "RECONCILIATION_REQUIRED":
        return "RECON"
    if result.blocking or code != "RESOLVED_DEFINITION":
        return "STOP" if code in {"NO_GROUNDED_CONCEPT", "CONTEXT_UNAVAILABLE"} else code
    if not result.required:
        return "NO_CONCEPT_QUERY"  # a query runs with no official definition
    return next(iter(result.required.values()))["slug"]


class LegacyWorld(MultiWorld):
    """The same meaning in ``ont_legacy``, with Ledger readable by finance roles only."""

    async def build(self) -> None:
        self.catalog.publish("finance_sv", finance_definition())
        self.sales_domain = (await self.reads.create_domain(DomainCreate(
            name="Sales", steward_roles=["sales_steward"]), ADMIN))["id"]
        self.ledger_domain = (await self.reads.create_domain(DomainCreate(
            name="Ledger", steward_roles=["finance_steward"],
            visibility_roles=["finance_analyst", "finance_steward"]), ADMIN))["id"]
        await self.approved([
            self.concept(self.sales_domain, "BookedRevenue", label="Booked revenue",
                         unit="IDR", aliases=["revenue"]),
            RepresentationChange(op="create", concept_id="@0", view_id="sales_sv",
                                 metric="revenue"),
        ], reviewers=(SALES_STEWARD,))
        await self.approved([
            self.concept(self.ledger_domain, "RecognizedRevenue", label="Recognized revenue",
                         unit="IDR", aliases=["revenue"]),
            RepresentationChange(op="create", concept_id="@0", view_id="finance_sv",
                                 metric="recognized_revenue"),
        ], reviewers=(FINANCE_STEWARD,))
        await self.release()


async def add_deferred(world, ontology_id: str | None) -> None:
    extra = {"ontology_id": ontology_id} if ontology_id else {}
    billing = (await world.reads.create_domain(DomainCreate(
        name="Billing", steward_roles=["finance_steward"], **extra), ADMIN))["id"]
    await world.approved([ConceptChange(op="create", body=ConceptBody(
        domain_id=billing, kind="METRIC", slug="DeferredRevenue", label="Deferred revenue",
        definition="Billed, not yet recognized.", aliases=["revenue"]))],
        reviewers=(FINANCE_STEWARD,))
    if ontology_id:
        await world.release_of(ontology_id, FINANCE_STEWARD)
    else:
        await world.release()


async def legacy_call(world, question, agent, user):
    views = AGENT_VIEWS[agent]
    context = run_context(USERS[user], semantic_view_ids=list(views))
    return await ground(question, context, world.models(views),
                        resolver=world.resolver)


async def explicit_call(world, question, agent, user):
    record = world.agent(pins=AGENT_PINS[agent], views=AGENT_VIEWS[agent])
    record["agent_context"]["ontology_pins"] = [
        {"ontology_id": item, "release_id": world.pinned[item]} for item in AGENT_PINS[agent]
    ]
    scope = await build_scope(record, USERS[user], run_id="ab")
    views = tuple(ref.view_id for ref in scope.effective_view_refs)
    return await ground_explicit(question, run_context(USERS[user]), scope, world.models(views))


async def measure(world, call, phase: str, repeat: int) -> list[dict[str, Any]]:
    rows = []
    for category, question, agent, user, before, after in CASES:
        expected = before if phase == "before_release" else after
        world.reads._released.clear()  # cold: no cached release snapshot
        started = time.perf_counter()
        result = await call(world, question, agent, user)
        cold = (time.perf_counter() - started) * 1000
        warm = []
        for _ in range(repeat):
            started = time.perf_counter()
            await call(world, question, agent, user)
            warm.append((time.perf_counter() - started) * 1000)
        got = outcome(result)
        rows.append({"category": category, "question": question, "agent": agent,
                     "user": user, "expected": expected, "got": got,
                     "code": terminal_code(result), "correct": got == expected,
                     "cold_ms": round(cold, 3), "warm_ms_p50": round(statistics.median(warm), 3)})
    return rows


async def run(repeat: int) -> dict[str, Any]:
    patch = pytest.MonkeyPatch()
    try:
        from app.modules.intelligence import semantic_views

        legacy = LegacyWorld(patch)
        await legacy.build()
        legacy.resolver = ConceptResolver(legacy.reads)
        patch.setattr(grounding_module, "concept_resolver", legacy.resolver)

        explicit = MultiWorld(patch)
        await explicit.ontologies(patch)  # registry, ontologies, release 1 each
        explicit.pinned = {COMMERCIAL: explicit.commercial_1.id, FINANCE: explicit.finance_1.id}
        patch.setattr(semantic_views, "semantic_view_service", FakeViews(explicit.catalog))

        report: dict[str, Any] = {"phases": {}}
        for phase in ("before_release", "after_release"):
            if phase == "after_release":
                await add_deferred(legacy, None)
                await add_deferred(explicit, FINANCE)
            report["phases"][phase] = {
                "legacy": await measure(legacy, legacy_call, phase, repeat),
                "explicit": await measure(explicit, explicit_call, phase, repeat),
            }
        summary = {}
        for mode in ("legacy", "explicit"):
            rows = [row for phase in report["phases"].values() for row in phase[mode]]
            summary[mode] = {
                "n": len(rows),
                "correct": sum(row["correct"] for row in rows),
                "asked": sum(row["got"] == "ASK" for row in rows),
                "stopped_before_query": sum(row["got"] == "STOP" for row in rows),
                "query_without_definition": sum(row["got"] == "NO_CONCEPT_QUERY" for row in rows),
                "cold_ms_p50": round(statistics.median(row["cold_ms"] for row in rows), 3),
                "cold_ms_p95": round(_p95([row["cold_ms"] for row in rows]), 3),
                "warm_ms_p50": round(statistics.median(row["warm_ms_p50"] for row in rows), 3),
                "warm_ms_p95": round(_p95([row["warm_ms_p50"] for row in rows]), 3),
                "by_category": {
                    category: {
                        "n": sum(row["category"] == category for row in rows),
                        "correct": sum(row["correct"] for row in rows
                                       if row["category"] == category),
                    }
                    for category in dict.fromkeys(row["category"] for row in rows)
                },
            }
        report["summary"] = summary
        report["setup"] = {
            "model": "none (deterministic gate; no model call)",
            "repeat_warm": repeat,
            "commit": subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True,
                                     text=True, check=False).stdout.strip(),
            "python": platform.python_version(), "machine": platform.platform(),
            "store": "in-memory ontology repository and view catalog (unit doubles)",
        }
        return report
    finally:
        patch.undo()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat", type=int, default=20)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    from app.core.config import settings
    from tests.unit.conftest import UNIT_TEST_FERNET_KEY, UNIT_TEST_SECRET_KEY
    from tests.unit.gateway_syntax import use_loopback_defaults

    use_loopback_defaults()
    settings.FERNET_KEY = UNIT_TEST_FERNET_KEY
    settings.SECRET_KEY = UNIT_TEST_SECRET_KEY
    report = asyncio.run(run(args.repeat))
    with open(args.out, "w") as handle:
        json.dump(report, handle, indent=2)
    print(json.dumps(report["summary"], indent=2))


if __name__ == "__main__":
    main()
