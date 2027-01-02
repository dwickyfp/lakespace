"""Dashboard calculated fields and what-if values in native queries (D5, D18).

A calculated field is written in LakeSpace's calculation language (``calc``), never
SQL. The engine (``lakespace_sql::calc``, the ``AnalyzeCalculations`` gateway
action) checks it against the dataset's fields and lowers it into one
expression over the dataset's authorized source query, so it runs inside the
same governed aggregate SELECT as any other measure: as the caller's role,
with row filters and masks applied by the engine. This module only names what
is in scope and reads the engine's answer.

Charts name a calculated field as ``calc:<name>``. The field itself lives on a
dashboard, so a query reaches it only through a dashboard the caller can read
(``DatasetQueryRequest.context``). What-if parameters reach formulas as typed
constants: their values are validated against the parameter's bounds and
lowered as numeric literals, never interpolated from text.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel

from app.sql_frontend.errors import SemanticError

from .contracts.charts import ChartDefinition, Measure
from .contracts.common import LogicalType
from .contracts.dashboards import CalculatedField, DashboardDefinition, WhatIfParameter
from .contracts.datasets import DatasetDefinition, DatasetField

#: How a chart or query names a dashboard calculated field.
CALC_PREFIX = "calc:"


class CalcError(ValueError):
    """A formula is invalid; ``start``/``end`` locate the offending text."""

    def __init__(self, message: str, start: int = 0, end: int = 0) -> None:
        super().__init__(message)
        self.message = message
        self.start = start
        self.end = max(end, start)


def _returns(rule: str) -> str:
    return {"number": "Number", "string": "Text", "boolean": "True or false", "date": "Date",
            "datetime": "Date and time"}.get(rule, "Any")


def function_catalog() -> list[dict[str, Any]]:
    """The formula editor's function reference, in catalog order, from the engine.

    ``returns`` is what each function returns, in the words the editor shows.
    """
    from app.sql_frontend.engine.calculations import ask, request_body

    return [
        {**item, "returns": _returns(str(item.get("returns") or ""))}
        for item in ask(request_body("catalog"))["catalog"]
    ]


def calc_name(field_id: str) -> str | None:
    """The calculated field a chart or query field ID names, if it names one."""
    return field_id[len(CALC_PREFIX):] if field_id.startswith(CALC_PREFIX) else None


@dataclass(frozen=True)
class CalcInfo:
    """What the engine read from one calculated field."""

    name: str
    data_type: str
    level: str
    references: list[str]


@dataclass(frozen=True)
class Checked:
    """A checked formula: what it returns and the fields it reads."""

    info: CalcInfo

    @property
    def returns(self) -> str:
        return {"number": "Number", "string": "Text", "boolean": "True or false", "date": "Date",
                "datetime": "Date and time"}.get(self.info.data_type, "Unknown")


def _info(item: dict[str, Any]) -> CalcInfo:
    return CalcInfo(str(item["name"]), str(item["data_type"]), str(item["level"]),
                    [str(name) for name in item.get("references") or ()])


class Calculations:
    """The calculated fields and what-if values one query of one dataset may use."""

    def __init__(
        self, fields: Iterable[DatasetField], calculations: Iterable[CalculatedField] = (),
        constants: Mapping[str, Decimal] | None = None,
    ) -> None:
        self.fields = {field.name: field for field in fields}
        self.formulas = {item.name: item.formula for item in calculations}
        self.constants = dict(constants or {})

    def scope(self) -> dict[str, Any]:
        """The fields, calculated fields and what-if values, as the engine reads them."""
        return {
            "fields": [{"name": field.name, "logical_type": field.logical_type,
                        "source_column": field.source_column} for field in self.fields.values()],
            "calculations": [{"name": name, "formula": formula}
                             for name, formula in self.formulas.items()],
            "constants": [{"name": name, "value": format(value, "f")}
                          for name, value in self.constants.items()],
        }

    def _ask(self, mode: str, **fields: Any) -> dict[str, Any]:
        from app.sql_frontend.engine.calculations import ask, request_body

        answer = ask(request_body(mode, **self.scope(), **fields))
        error = answer.get("error")
        if isinstance(error, dict):
            message = str(error.get("message") or "The calculation is invalid.")
            if error.get("kind") == "query":
                raise SemanticError(message)
            raise CalcError(message, int(error.get("start") or 0), int(error.get("end") or 0))
        return answer

    def check(self, formula: str, *, name: str | None = None) -> Checked:
        """Check one formula as it is written; ``name`` replaces that saved field."""
        return Checked(_info(self._ask("check", formula=formula, name=name)["checked"]))

    def check_all(self) -> dict[str, Checked]:
        return {item["name"]: Checked(_info(item)) for item in self._ask("check_all")["checked"]}

    def measure(self, name: str, aggregation: str) -> tuple[str, LogicalType]:
        """The SELECT expression for a calculated measure and its result type."""
        measure = self._ask("measure", name=name, aggregation=aggregation)["measure"]
        return str(measure["sql"]), measure["logical_type"]


def what_if_values(
    dashboard: DashboardDefinition, inputs: Mapping[str, Decimal],
) -> dict[str, Decimal]:
    """Each what-if parameter's value as formulas see it: the input, else its default.

    A value outside the parameter's bounds is refused; a percent reaches formulas
    as a fraction (20 → 0.2).
    """
    parameters = {item.parameter_id: item for item in dashboard.parameters
                  if isinstance(item, WhatIfParameter)}
    unknown = set(inputs) - set(parameters)
    if unknown:
        raise SemanticError("The query sets an unknown what-if parameter")
    values: dict[str, Decimal] = {}
    for name, parameter in parameters.items():
        value = inputs.get(name, Decimal(parameter.default.value))
        if not parameter.accepts(value):
            raise SemanticError(f"{parameter.title} is outside its range")
        values[name] = value / 100 if parameter.unit == "percent" else value
    return values


def dataset_calculations(
    dashboard: DashboardDefinition, dataset: DatasetDefinition,
    inputs: Mapping[str, Decimal] | None = None,
) -> Calculations:
    """The calculated fields a dashboard adds to one of its datasets."""
    return Calculations(
        dataset.fields,
        [item for item in dashboard.calculations if item.dataset_id == dataset.dataset_id],
        what_if_values(dashboard, inputs or {}),
    )


def chart_calculations(chart: ChartDefinition) -> set[str]:
    """The calculated fields a chart's measures name."""
    names: set[str] = set()
    stack: list[object] = [chart.encoding, *chart.table_calculations, *chart.annotations]
    if chart.top_n is not None:
        stack.append(chart.top_n)
    while stack:
        node = stack.pop()
        if isinstance(node, Measure):
            name = calc_name(node.field_id)
            if name is not None:
                names.add(name)
        elif isinstance(node, BaseModel):
            stack.extend(getattr(node, key) for key in type(node).model_fields)
        elif isinstance(node, tuple):
            stack.extend(node)
    return names


def validate_dashboard_calculations(
    dashboard: DashboardDefinition,
    datasets: Mapping[tuple[UUID, int], DatasetDefinition],
    charts: Mapping[tuple[UUID, int], ChartDefinition],
) -> None:
    """Every formula checks against its pinned dataset; every chart's ``calc:`` field exists."""
    pinned = {item.dataset_id: item.revision for item in dashboard.datasets}
    for dataset_id in {item.dataset_id for item in dashboard.calculations}:
        dataset = datasets.get((dataset_id, pinned[dataset_id]))
        if dataset is None:
            raise ValueError("A calculated field's dataset is not pinned by this dashboard")
        try:
            dataset_calculations(dashboard, dataset).check_all()
        except (CalcError, SemanticError) as error:
            raise ValueError(f"Calculated field is invalid: {error}") from None
    by_dataset: dict[UUID, set[str]] = {}
    for item in dashboard.calculations:
        by_dataset.setdefault(item.dataset_id, set()).add(item.name)
    for _, visual in dashboard.visuals():
        chart = charts[(visual.chart_ref.chart_id, visual.chart_ref.revision)]
        missing = chart_calculations(chart) - by_dataset.get(chart.dataset_id, set())
        if missing:
            raise ValueError(
                f"A visual uses a calculated field this dashboard lacks: {sorted(missing)[0]}")
