"""Explicit agent context through ``semantic_query`` on a real gateway.

The gateway analyses and compiles the SQL (``requires_gateway``); the
statement execution is replaced by the fixture's rows, and every execution is
counted. Clock: 15 February 2026 12:00 Asia/Jakarta, so "last month" is
January 2026.

Fixture rows for January 2026: Sales booked revenue 120 (Jakarta 70),
Finance recognized revenue 80 (Jakarta 50). Both ontologies call their
concept "revenue".
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.modules.agents.context_scope import build_scope, choice_id
from app.modules.agents.tools.semantic_query import SemanticQueryTool
from app.modules.assistant.service import LoopContext
from app.modules.assistant.tools import ToolInvocation
from app.modules.intelligence import semantic_views
from tests.unit._ontology import ANALYST
from tests.unit._ontology_multi import COMMERCIAL, FINANCE, SALES_ONLY, FakeViews, MultiWorld
from tests.unit.test_semantic_llm_planner import answer_queries

#: SQL checks run as the caller on the unit gateway (recording fake session).
pytestmark = [pytest.mark.requires_gateway, pytest.mark.usefixtures("caller_sessions")]

#: 15 February 2026 12:00 in Asia/Jakarta (UTC+7).
CLOCK = datetime(2026, 2, 15, 5, tzinfo=UTC)
ROWS = {
    "revenue": [["Jakarta", 70], ["Bandung", 50]],
    "recognized_revenue": [["Jakarta", 50], ["Bandung", 30]],
}


def plan(metric: str) -> dict:
    return {
        "metrics": [metric], "dimensions": ["city"], "filters": [], "named_filters": [],
        "time": {"dimension": "sale_date", "grain": None, "range": "previous_month",
                 "compare": None},
        "order_by": [], "limit": None, "unresolved_concepts": [],
    }


@pytest.fixture
async def world(monkeypatch):
    world = MultiWorld(monkeypatch)
    await world.domains()
    await world.ontologies(monkeypatch)
    world.views = FakeViews(world.catalog)
    monkeypatch.setattr(semantic_views, "semantic_view_service", world.views)
    return world


def harness(monkeypatch, *plans):
    import app.modules.agents.semantic.literals as literals
    from app.modules.agents.repository import agent_repository
    from app.modules.query.service import query_service

    provider = SimpleNamespace(
        resolve=AsyncMock(return_value=SimpleNamespace(
            capabilities=SimpleNamespace(supports_json_schema=True))),
        complete=AsyncMock(side_effect=[{"content": json.dumps(item)} for item in plans]),
    )
    monkeypatch.setattr(agent_repository, "record_semantic_usage", AsyncMock())
    monkeypatch.setattr(literals, "search_literal_candidates", AsyncMock(return_value={}))

    async def execute(*_args, sql, **_kwargs):
        metric = "recognized_revenue" if "0.8" in sql else "revenue"
        return [SimpleNamespace(columns=["city", metric], rows=ROWS[metric],
                                row_count=len(ROWS[metric]), error=None)]

    executed = AsyncMock(side_effect=execute)
    monkeypatch.setattr(query_service, "execute_statements", executed)
    return SemanticQueryTool(provider=provider), provider, executed


async def ask(world, question, user=ANALYST, *, choice=None, legacy=False, **agent):
    record = world.agent(**agent)
    if legacy:
        record = {**record, "agent_context": None}
    scope = await build_scope(record, user, run_id="run-e2e")
    context = LoopContext(user_name=user["username"], user=dict(user), role=user["active_role"],
                          execution_now=CLOCK, execution_timezone="Asia/Jakarta",
                          agent_id=record["agent_id"], thread_id="thread-e2e",
                          semantic_view_ids=record["semantic_view_ids"],
                          context_scope=scope, context_agent=record)
    context.quality_facts = {}
    arguments = {"question": question, **({"choice_id": choice} if choice else {})}
    outcome = await world.tool.run(
        ToolInvocation(tool_call_id="q1", tool_name="semantic_query", arguments=arguments),
        context)
    return outcome, context, scope


async def test_e2e_1_sales_only_answers_booked_revenue_for_january(world, monkeypatch):
    world.tool, provider, executed = harness(monkeypatch, plan("revenue"))
    outcome, context, _scope = await ask(world, "revenue last month by city",
                                         pins=(COMMERCIAL,), views=("sales_sv",))
    assert outcome.ok, outcome.safe_detail
    assert outcome.metadata["terminal_code"] == "EXECUTED"
    statements = answer_queries(executed)
    assert len(statements) == 1
    sql = statements[0].kwargs["sql"]
    assert "2026-01-01" in sql and "2026-02-01" in sql  # January 2026 in Asia/Jakarta
    assert sum(row[1] for row in outcome.table["rows"]) == 120
    concept = outcome.evidence["business_context"]["concepts"][0]
    assert (concept["ontology_id"], concept["release_id"]) == (COMMERCIAL, world.commercial_1.id)


async def test_e2e_2_two_definitions_ask_and_run_nothing(world, monkeypatch):
    world.tool, provider, executed = harness(monkeypatch)
    outcome, context, _scope = await ask(world, "revenue last month by city")
    assert outcome.metadata["terminal_code"] == "CLARIFICATION_REQUIRED"
    provider.complete.assert_not_awaited()
    assert executed.await_count == 0


async def test_e2e_3_the_chosen_finance_definition_answers_80(world, monkeypatch):
    world.tool, provider, executed = harness(monkeypatch, plan("recognized_revenue"))
    scope = await build_scope(world.agent(), ANALYST, run_id="run-e2e")
    finance = choice_id(scope, "thread-e2e", "revenue", world.recognized)
    outcome, _context, _scope = await ask(world, "revenue last month by city", choice=finance)
    assert outcome.ok, outcome.safe_detail
    assert len(answer_queries(executed)) == 1
    assert "0.8" in answer_queries(executed)[0].kwargs["sql"]
    rows = {row[0]: row[1] for row in outcome.table["rows"]}
    assert rows["Jakarta"] == 50 and sum(rows.values()) == 80
    concept = outcome.evidence["business_context"]["concepts"][0]
    assert concept["ontology_id"] == FINANCE


async def test_e2e_4_no_business_term_runs_no_query(world, monkeypatch):
    world.tool, provider, executed = harness(monkeypatch)
    outcome, _context, _scope = await ask(world, "how many shoes last month")
    assert outcome.metadata["terminal_code"] == "NO_GROUNDED_CONCEPT"
    assert executed.await_count == 0 and provider.complete.await_count == 0


async def test_e2e_5_a_sales_only_role_never_sees_the_finance_meaning(world, monkeypatch):
    world.tool, provider, executed = harness(monkeypatch, plan("revenue"))
    outcome, _context, scope = await ask(world, "revenue last month by city", SALES_ONLY)
    assert scope.withheld == 1
    assert outcome.ok, outcome.safe_detail
    assert sum(row[1] for row in outcome.table["rows"]) == 120
    assert "0.8" not in answer_queries(executed)[0].kwargs["sql"]
