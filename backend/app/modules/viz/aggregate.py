"""Plan one governed aggregate SELECT over a dataset's authorized source query.

The engine plans it (``lakespace_sql::calc::aggregate``, the ``aggregate``
mode of ``AnalyzeCalculations``): only catalog-bound column names become
identifiers, always quoted, and every filter operand is a typed parameter slot,
so values never enter SQL text. This module sends the dataset's fields and the
chart's query and turns the engine's answer into the plan the dataset service
binds and runs.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from app.sql_frontend.errors import SemanticError
from app.sql_frontend.parameters import ParameterSpec, ParameterValue

from .contracts.datasets import DatasetField
from .contracts.filters import RelativeWindow
from .contracts.queries import DatasetQueryRequest, QueryColumn

if TYPE_CHECKING:
    from collections.abc import Callable

    from .calculated import Calculations


@dataclass
class AggregatePlan:
    sql: str
    columns: tuple[QueryColumn, ...]
    output_fields: tuple[DatasetField, ...]
    specs: list[ParameterSpec] = field(default_factory=list)
    values: list[tuple[str, ParameterValue]] = field(default_factory=list)


def _identifier(value: str) -> str:
    """Backtick-quote one identifier; refuse one that cannot be quoted."""
    if not value or "\x00" in value:
        raise SemanticError("Invalid catalog identifier")
    return "`" + value.replace("`", "``") + "`"


def _value(kind: str, value: Any) -> Any:
    if kind == "integer":
        return int(value)
    if kind == "decimal":
        return Decimal(str(value))
    if kind == "date":
        return date.fromisoformat(value)
    if kind == "timestamp":
        return datetime.fromisoformat(value)
    if kind == "boolean":
        return bool(value)
    return str(value)


def relative_bounds(window: RelativeWindow, now: datetime) -> tuple[date, date]:
    """Half-open local calendar bounds [start, end) for a relative window, from the engine."""
    from app.sql_frontend.engine.calculations import ask, request_body

    answer = ask(request_body("relative_bounds", window=window.model_dump(mode="json"),
                              now=now.isoformat()))
    error = answer.get("error")
    if isinstance(error, dict):
        raise SemanticError(str(error.get("message") or "The window cannot be read"))
    start, end = answer["bounds"]
    return date.fromisoformat(start), date.fromisoformat(end)


def plan_aggregate(
    inner_sql: str,
    fields: tuple[DatasetField, ...],
    request: DatasetQueryRequest,
    *,
    dataset_id: str,
    reserved_parameters: set[str],
    now: datetime | None = None,
    calculations: Calculations | None = None,
    quote: Callable[[str], str] = _identifier,
) -> AggregatePlan:
    """The engine's plan of one chart query over one dataset's source query."""
    from app.sql_frontend.engine.calculations import ask, request_body

    plan: dict[str, Any] = {
        "inner_sql": inner_sql,
        "fields": [item.model_dump(mode="json") for item in fields],
        "query": request.model_dump(mode="json"),
        "dataset_id": dataset_id,
        "reserved_parameters": sorted(reserved_parameters),
        "now": (now or datetime.now(UTC)).isoformat(),
        "quote": "double" if quote("q").startswith('"') else "backtick",
    }
    if calculations is not None:
        plan["calculations"] = calculations.scope()
    answer = ask(request_body("aggregate", plan=plan))
    error = answer.get("error")
    if isinstance(error, dict):
        raise SemanticError(str(error.get("message") or "The query cannot be planned"))
    planned = answer["aggregate"]
    result = AggregatePlan(
        sql=planned["sql"],
        columns=tuple(QueryColumn.model_validate(
            {key: value for key, value in item.items() if value is not None})
            for item in planned["columns"]),
        output_fields=tuple(DatasetField.model_validate(
            {key: value for key, value in item.items() if value is not None})
            for item in planned["output_fields"]),
    )
    for slot in planned["parameters"]:
        kind = slot["kind"]
        value = slot["value"]
        result.specs.append(ParameterSpec(slot["name"], kind, multiple=slot["multiple"],
                                          precision=slot["precision"], scale=slot["scale"]))
        result.values.append((slot["name"], tuple(_value(kind, item) for item in value)
                              if slot["multiple"] else _value(kind, value)))
    return result
