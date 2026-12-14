"""A caller's gateway session for SQL Workspace router tests, without a gateway.

``POST /query/execute`` and ``POST /query/explain`` run a worksheet on the
caller's gateway session (``app.modules.query.worksheet.run_worksheet``): the
session's ``prepare_worksheet`` analyses the whole script, then each statement
runs with ``execute_worksheet``. ``WorksheetEngine`` stands in for that
session so the router, the worksheet and the response contract run for real:

- the analysis gives each statement the kind and worksheet requirements the
  gateway gives it (a query reads; ``DROP`` asks for confirmation; ``INSERT``
  reports affected rows; ``USE`` changes the session's database;
  ``USE ROLE``/``SET ROLE`` switch roles), and a test can make the analysis
  refuse a statement with ``refuse``;
- every statement it is asked to run is recorded with the session's identity,
  role and database at that moment, and answered from ``respond`` (a query's
  one row, or the affected rows of a write, otherwise).

What the gateway decides from the catalog (binding, privileges, the data) is
the gateway end-to-end tests' to check.
"""

from __future__ import annotations

import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import pytest

from app.common.sql_guard import split_sql_statements, strip_sql_comments
from app.modules.query.repository import QueryResult
from app.sql_frontend.analysis.effects import PlanEffects
from app.sql_frontend.engine.analysis import (
    AnalysisError,
    AnalyzedStatement,
    StatementAnalysis,
    WorksheetRequirements,
)

#: The schema a gateway session is in when none was chosen.
DEFAULT_SCHEMA = "public"


@dataclass
class Ran:
    """One statement the worksheet asked the session to run."""

    sql: str
    principal: str
    role: str
    database: str | None
    schema: str | None
    max_rows: int | None
    affected_rows: bool


def _classify(text: str) -> dict[str, Any]:
    words = strip_sql_comments(text).split()
    first = words[0].upper() if words else ""
    second = words[1].upper() if len(words) > 1 else ""
    if first in {"USE", "SET"} and second == "ROLE" and len(words) > 2:
        return {"kind": "use role", "switch_role": words[2].rstrip(";"), "session_state": True}
    if first == "USE":
        return {"kind": "use", "session_state": True}
    if first == "EXPLAIN":
        return {"kind": "explain"}
    if first == "DROP":
        return {"kind": f"drop {second.lower()}", "read_only": False, "confirmation": True}
    if first in {"INSERT", "UPDATE", "DELETE", "MERGE", "COPY"}:
        return {"kind": first.lower(), "read_only": False, "affected_rows": True}
    if first in {"CREATE", "ALTER"}:
        return {"kind": f"{first.lower()} {second.lower()}", "read_only": False}
    return {"kind": "query"}


def statement(
    index: int,
    start: int,
    end: int,
    *,
    kind: str = "query",
    read_only: bool = True,
    confirmation: bool = False,
    affected_rows: bool = False,
    switch_role: str | None = None,
    session_state: bool = False,
    error: AnalysisError | None = None,
) -> AnalyzedStatement:
    """One statement as the gateway's worksheet analysis describes it."""
    return AnalyzedStatement(
        index=index, start=start, end=end, line=1, column=start + 1, kind=kind,
        effects=PlanEffects(), read_only=read_only, transaction_control=False,
        session_state=session_state, allowed_in_transaction=True, carries_secret=False,
        objects=(), target=None, positional_parameters=0, named_parameters=(),
        columns=None, error=error,
        worksheet=WorksheetRequirements(
            confirmation=confirmation, stage_export=False, affected_rows=affected_rows,
            switch_role=switch_role, refusal=None,
        ),
    )


def _default_answer(sql: str) -> QueryResult:
    words = strip_sql_comments(sql).split()
    first = words[0].upper() if words else ""
    if first in {"INSERT", "UPDATE", "DELETE", "MERGE", "COPY"}:
        return QueryResult(affected_rows=42, executed_sql=sql)
    if first in {"DROP", "USE", "CREATE", "ALTER"}:
        return QueryResult(affected_rows=0, executed_sql=sql)
    return QueryResult(columns=["x"], rows=[[1]], row_count=1, executed_sql=sql)


@dataclass
class WorksheetEngine:
    """The gateway as the worksheet sees it: what it analysed, opened and ran."""

    opened: list[tuple[str, str | None, Any]] = field(default_factory=list)
    prepared: list[str] = field(default_factory=list)
    executed: list[Ran] = field(default_factory=list)
    #: Query ids the engine reports for each statement it runs.
    query_ids: tuple[str, ...] = ()
    _refusals: list[tuple[re.Pattern[str], AnalysisError]] = field(default_factory=list)
    _answers: list[tuple[re.Pattern[str], Any]] = field(default_factory=list)

    name = "lakespace"

    def refuse(self, pattern: str, message: str, code: str = "LAKESPACE_OBJECT_NOT_FOUND",
               sqlstate: str = "42P01") -> None:
        """The analysis refuses statements matching ``pattern`` with ``message``."""
        self._refusals.insert(0, (
            re.compile(pattern, re.IGNORECASE | re.DOTALL),
            AnalysisError(code=code, sqlstate=sqlstate, message=message),
        ))

    def respond(self, pattern: str, answer: Any) -> None:
        """Answer statements matching ``pattern``: a ``QueryResult``, an
        exception to raise, or a callable taking the SQL. The latest wins."""
        self._answers.insert(0, (re.compile(pattern, re.IGNORECASE | re.DOTALL), answer))

    def statements(self) -> list[str]:
        return [ran.sql for ran in self.executed]

    def roles(self) -> list[str]:
        return [ran.role for ran in self.executed]

    def _answer(self, sql: str) -> QueryResult:
        for pattern, answer in self._answers:
            if pattern.search(sql):
                if callable(answer) and not isinstance(answer, type):
                    answer = answer(sql)
                if isinstance(answer, BaseException) or (
                    isinstance(answer, type) and issubclass(answer, BaseException)
                ):
                    raise answer
                return answer
        return _default_answer(sql)

    def connect_as_caller(self, username: str, password: str, *,
                          database: str | None = None, identity: Any = None) -> Any:
        del password
        self.opened.append((username, database, identity))
        return _session(self, identity, database)


@asynccontextmanager
async def _session(engine: WorksheetEngine, identity: Any,
                   database: str | None) -> AsyncIterator[_Session]:
    yield _Session(engine, identity, database)


class _Session:
    def __init__(self, engine: WorksheetEngine, identity: Any, database: str | None) -> None:
        self._engine = engine
        self._identity = identity
        self._database = database
        self._schema: str | None = DEFAULT_SCHEMA

    def _context(self, statements: tuple[AnalyzedStatement, ...] = ()) -> StatementAnalysis:
        return StatementAnalysis(
            database=self._database or "", schema=self._schema or "",
            statements=statements, error=None,
        )

    async def prepare_worksheet(self, sql: str, schema: str | None) -> StatementAnalysis:
        self._engine.prepared.append(sql)
        if schema:
            self._schema = schema
        encoded = sql.encode("utf-8")
        statements = []
        position = 0
        for index, text in enumerate(split_sql_statements(sql)):
            start = encoded.find(text.encode("utf-8"), position)
            assert start >= 0, f"statement {text!r} is not in the script"
            end = start + len(text.encode("utf-8"))
            position = end
            error = next(
                (refusal for pattern, refusal in self._engine._refusals if pattern.search(text)),
                None,
            )
            statements.append(statement(index, start, end, error=error, **_classify(text)))
        return self._context(tuple(statements))

    async def analyze(self, sql: str, **_kwargs: Any) -> StatementAnalysis:
        assert sql == "", "the worksheet asks the session only for its context"
        return self._context()

    async def execute_worksheet(self, sql: str, *, role: str, affected_rows: bool,
                                max_rows: int | None) -> QueryResult:
        from app.modules.query_autopilot.telemetry import EXECUTION

        self._engine.executed.append(Ran(
            sql=sql, principal=self._identity.principal, role=role, database=self._database,
            schema=self._schema, max_rows=max_rows, affected_rows=affected_rows,
        ))
        words = strip_sql_comments(sql).split()
        if len(words) == 2 and words[0].upper() == "USE":
            database, _, schema = words[1].rstrip(";").partition(".")
            self._database, self._schema = database, schema or DEFAULT_SCHEMA
        execution = EXECUTION.get()
        if execution is not None:
            execution.query_ids.extend(self._engine.query_ids)
        return self._engine._answer(sql)


def install(monkeypatch: pytest.MonkeyPatch, engine: WorksheetEngine | None = None,
            ) -> WorksheetEngine:
    """Run worksheets on ``engine`` (a new one by default) and return it."""
    from app.modules.query import worksheet

    engine = engine or WorksheetEngine()
    monkeypatch.setattr(worksheet, "current_engine", lambda: engine)
    return engine
