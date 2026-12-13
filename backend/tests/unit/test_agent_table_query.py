"""Agent table binding (frame 11a): the table_query tool and the data-access view."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError

from app.modules.agents import data_access
from app.modules.agents.registry import build_registry
from app.modules.agents.resources import ResourceBindings
from app.modules.agents.tools import table_query
from app.modules.agents.tools.table_query import TableQueryTool
from app.modules.assistant.tools import ToolInvocation

PHYSICAL = {
    "sales_db.refunds": ("refund_id", "order_id", "amount", "reason", "customer_email"),
    "sales_db.orders": ("order_id", "plan", "region"),
    "hr_db.salaries": ("person", "salary"),
}
BINDINGS = {"tables": [
    {"table": "sales_db.refunds",
     "columns": ["refund_id", "order_id", "amount", "reason", "customer_email"]},
]}
USER = {"username": "ana", "encrypted_password": "enc", "active_role": "SALES_READ",
        "roles": ["SALES_READ", "ANALYST"], "session_id": "s1"}


class Result:
    def __init__(self, columns, rows):
        self.columns = columns
        self.rows = rows
        self.row_count = len(rows)
        self.error = None
        self.truncated = False
        self.warnings = []


@pytest.fixture
def engine(monkeypatch):
    calls: list[dict[str, Any]] = []
    audits: list[dict[str, Any]] = []

    async def columns(user, name):
        return PHYSICAL.get(f"{name.database}.{name.table}", ())

    async def execute(**kwargs):
        calls.append(kwargs)
        # The engine applies the role's mask: the email arrives masked.
        return [Result(["refund_id", "customer_email"], [[1, "***"]])]

    async def audit(**kwargs):
        audits.append(kwargs)

    from app.modules.query import service

    monkeypatch.setattr(table_query, "table_columns", columns)
    monkeypatch.setattr(service.query_service, "execute_statements", execute)
    monkeypatch.setattr(table_query, "write_audit_log", audit)
    monkeypatch.setattr(table_query, "session_can_connect", lambda value: True, raising=False)
    return SimpleNamespace(calls=calls, audits=audits)


def run(sql: str):
    context = SimpleNamespace(user=dict(USER), audit_session_id="a1", last_result=None)
    tool = TableQueryTool(BINDINGS)
    return asyncio.run(tool.run(ToolInvocation(tool_call_id="c1", tool_name="table_query",
                                               arguments={"sql": sql}), context))


@pytest.mark.requires_gateway
@pytest.mark.parametrize(("sql", "reason"), [
    ("SELECT person FROM hr_db.salaries", "not a table this agent may use"),
    ("SELECT secret FROM sales_db.refunds", "not a column"),
    ("WITH x AS (SELECT person FROM hr_db.salaries) SELECT person FROM x",
     "not a table this agent may use"),
    ("SELECT amount FROM sales_db.refunds WHERE order_id IN "
     "(SELECT order_id FROM sales_db.orders)", "not a table this agent may use"),
    ("SELECT r.amount, o.plan FROM sales_db.refunds r JOIN sales_db.orders o "
     "ON r.order_id = o.order_id", "not a table this agent may use"),
    ("DELETE FROM sales_db.refunds", "Only one SELECT"),
    ("INSERT INTO sales_db.refunds VALUES (1, 1, 1, 'x', 'y')", "Only one SELECT"),
    ("SELECT amount FROM sales_db.refunds; SELECT reason FROM sales_db.refunds", ""),
])
def test_queries_outside_the_binding_never_run(engine, sql, reason):
    outcome = run(sql)
    assert outcome.ok is False
    assert reason in (outcome.error or "")
    assert engine.calls == []
    assert engine.audits[-1]["status"] == "DENIED"
    # The SQL is part of the answer even when it is refused.
    assert "SQL:" in outcome.summary


@pytest.mark.requires_gateway
def test_select_star_expands_only_to_bound_columns(engine, monkeypatch):
    narrow = {"tables": [{"table": "sales_db.refunds", "columns": ["refund_id", "amount"]}]}
    context = SimpleNamespace(user=dict(USER), audit_session_id="a1", last_result=None)
    outcome = asyncio.run(TableQueryTool(narrow).run(
        ToolInvocation(tool_call_id="c1", tool_name="table_query",
                       arguments={"sql": "SELECT * FROM sales_db.refunds"}), context))
    assert outcome.ok is False and "SELECT *" in (outcome.error or "")
    assert engine.calls == []
    assert run("SELECT * FROM sales_db.refunds").ok is True


class _BindingEngine:
    """The gateway's bound analysis of one SELECT, as the caller's session reports it."""

    def __init__(self, references):
        self.references = references
        self.opened: list[tuple[str, str, str]] = []
        self.asked: list[tuple[str, bool, bool]] = []

    def connect_as_caller(self, username, password, *, database=None, identity=None):
        from contextlib import asynccontextmanager

        from app.sql_frontend.analysis.effects import PlanEffects
        from app.sql_frontend.engine.analysis import (
            AnalyzedStatement,
            StatementAnalysis,
            TableReferences,
        )

        self.opened.append((username, password, identity.active_role))
        engine = self

        class Session:
            async def analyze(self, sql, *, bind=False, names=None, references=False):
                engine.asked.append((sql, bind, references))
                statement = AnalyzedStatement(
                    index=0, start=0, end=len(sql), line=1, column=1, kind="query",
                    effects=PlanEffects(reads_data=True), read_only=True,
                    transaction_control=False, session_state=False,
                    allowed_in_transaction=True, carries_secret=False, objects=(),
                    target=None, positional_parameters=0, named_parameters=(),
                    columns=None, error=None,
                    references=tuple(
                        TableReferences(table, columns)
                        for table, columns in engine.references
                    ),
                    functions=(),
                )
                return StatementAnalysis("sales_db", "public", (statement,), None)

        @asynccontextmanager
        async def opened():
            yield Session()

        return opened()


def test_runs_as_the_asking_role_and_shows_the_sql(engine, monkeypatch):
    sql = "SELECT refund_id, customer_email FROM sales_db.refunds"
    gateway = _BindingEngine(
        [("sales_db.public.refunds", ("refund_id", "customer_email"))]
    )
    monkeypatch.setattr("app.sql_frontend.engine.current_engine", lambda: gateway)
    outcome = run(sql)
    assert outcome.ok is True
    # The gateway bound it on the caller's own session, under the asking role.
    assert gateway.opened == [("ana", "", "SALES_READ")]
    assert gateway.asked == [(sql, True, True)]
    call = engine.calls[0]
    assert call["role"] == "SALES_READ" and call["username"] == "ana"
    assert call["max_rows"] == table_query.ASSISTANT_MAX_ROWS
    assert "```sql" in outcome.summary and "customer_email" in outcome.summary
    assert outcome.trace_detail["sql"]
    # The masked value comes back masked: nothing re-reads it another way.
    assert outcome.table["rows"] == [[1, "***"]]
    assert engine.audits[-1]["status"] == "SUCCESS"


def test_bound_tables_register_the_tool():
    names = set(build_registry(
        {"default_tools": [], "resource_bindings": BINDINGS}).names())
    assert "table_query" in names
    assert "table_query" not in set(build_registry(
        {"default_tools": [], "resource_bindings": {}}).names())


@pytest.mark.parametrize("binding", [
    {"table": "information_schema.tables", "columns": ["table_name"]},
    {"table": "refunds", "columns": ["amount"]},
    {"table": "sales_db.refunds", "columns": []},
    {"table": "sales_db.refunds", "columns": ["amount", "AMOUNT"]},
    {"table": "sales_db.refunds", "columns": ["amount; drop"]},
])
def test_invalid_bindings_are_refused(binding):
    with pytest.raises(ValidationError):
        ResourceBindings(tables=[binding])


def test_data_access_reports_masks_for_the_active_role(monkeypatch):
    async def masked(principal, role, table):
        assert role == "SALES_READ"
        return {"customer_email": "MASK"} if table == "sales_db.refunds" else {}

    view = {
        "name": "Refunds",
        "definition": {
            "name": "Refunds", "description": "Refunds by reason",
            "datasets": [{"name": "refunds", "source": "sales_db.refunds",
                          "fields": [{"name": "email", "expression": "customer_email"},
                                     {"name": "amount", "expression": "amount"}]}],
            "metrics": [{"name": "total", "expression": "SUM(amount)", "base_dataset": "refunds"},
                        {"name": "emails", "expression": "COUNT(DISTINCT email)",
                         "base_dataset": "refunds"}],
        },
    }

    async def active(view_id, user, agent_id=None):
        return view

    from app.modules.intelligence import semantic_views

    monkeypatch.setattr(data_access, "_masked", masked)
    monkeypatch.setattr(semantic_views.semantic_view_service, "get_active_for_agent", active)
    result = asyncio.run(data_access.agent_data_access(
        {"agent_id": "a1", "semantic_view_ids": ["sv1"], "resource_bindings": BINDINGS}, USER))
    assert result["role"] == "SALES_READ"
    assert result["tables"][0]["masked"] == ["customer_email"]
    assert result["views"][0]["metrics"] == 2
    assert result["views"][0]["readable_metrics"] == 1
