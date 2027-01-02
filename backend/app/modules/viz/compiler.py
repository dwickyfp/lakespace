"""Compile a worksheet specification into one SELECT, in the engine.

The LakeSpace engine (``lakespace_sql::calc::worksheet``, the ``worksheet``
mode of the ``AnalyzeCalculations`` gateway action) compiles the semantic
query built from the shelves, marks card, filters and calculated fields. A
view runs in this order, each step a layer of the query: the source as a
subquery; context filters; FIXED level-of-detail values; dimension filters;
INCLUDE/EXCLUDE level-of-detail values; aggregation to the view's
dimensions; measure filters; table calculations as window functions. A plain
view compiles to a single ``SELECT ... GROUP BY``.

This module sends the specification and the source's sampled columns and
reads the engine's answer; it keeps no copy of the calculation language. The
SQL runs under the caller's own session.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from app.common.sql_guard import split_sql_statements
from app.modules.viz.spec import Aggregation, FieldRef, FieldType, WorksheetSpec

SOURCE_CTE = "lakespace_source"

#: Source rows sampled to learn column types (and to seed the data pane).
PROBE_ROWS = 100

#: A sampled column's data type, as the calculation language names it.
DataType = str


class CompileError(ValueError):
    """The worksheet cannot be compiled safely."""


def quote_ident(name: str) -> str:
    """Backtick-quote an identifier, rejecting anything unquoteable."""
    if not name or "\x00" in name:
        raise CompileError(f"Field name cannot be used in SQL: {name!r}")
    return f"`{name.replace('`', '``')}`"


def infer_column_types(columns: list[str], rows: list[list[Any]]) -> dict[str, DataType]:
    """Data types of source columns from sampled values (first non-null wins)."""
    types: dict[str, DataType] = {}
    for index, column in enumerate(columns):
        detected: DataType = "unknown"
        for row in rows:
            value = row[index] if index < len(row) else None
            if value is None:
                continue
            if isinstance(value, bool):
                detected = "boolean"
            elif isinstance(value, (int, float, Decimal)):
                detected = "number"
            elif isinstance(value, datetime):
                detected = "datetime"
            elif isinstance(value, date):
                detected = "date"
            else:
                detected = "string"
            break
        types[column] = detected
    return types


def field_type_for(data_type: str) -> FieldType:
    if data_type == "number":
        return "quantitative"
    if data_type in {"date", "datetime"}:
        return "temporal"
    return "nominal"


@dataclass(frozen=True)
class WorksheetCalc:
    """What the engine read from one calculated field of the worksheet."""

    name: str
    data_type: str
    level: str
    references: list[str]
    role: str


@dataclass
class CompiledQuery:
    """The compiled statement plus the output fields it promises.

    ``spec`` is the worksheet as resolved: pills over aggregate calculations
    carry ``aggregation="agg"`` and every pill carries its real field type.
    ``ordered`` is true when the SQL order is meaningful to the view (table
    calculations run along it), so renderers must not re-sort.
    """

    sql: str
    output_fields: list[FieldRef] = field(default_factory=list)
    spec: WorksheetSpec | None = None
    ordered: bool = False
    calculations: dict[str, WorksheetCalc] = field(default_factory=dict)


def source_expression(spec: WorksheetSpec) -> str:
    """The source as a subquery expression, validated to be one statement."""
    source = spec.source
    if source.kind == "table":
        return f"SELECT * FROM {quote_ident(source.database)}.{quote_ident(source.table)}"
    if len(split_sql_statements(source.sql)) != 1:
        raise CompileError("A viz source must be exactly one SQL statement.")
    return f"({source.sql.strip()})"


def source_probe_sql(spec: WorksheetSpec, *, rows: int = 1) -> str:
    """A small probe used to learn the source's columns and types."""
    return f"SELECT * FROM {source_expression(spec)} AS {SOURCE_CTE} LIMIT {int(rows)}"


def validate_fields(spec: WorksheetSpec, known_columns: list[str]) -> None:
    """Reject a worksheet whose pills, filters, sorts or formulas name fields
    the source does not have."""
    compile_worksheet(spec, known_columns=known_columns)


def _pill(original: FieldRef | None, answered: Any) -> FieldRef | None:
    if original is None:
        return None
    return original.model_copy(update=dict(answered)) if isinstance(answered, dict) else original


def compile_worksheet(
    spec: WorksheetSpec,
    *,
    known_columns: list[str] | None = None,
    column_types: dict[str, DataType] | None = None,
) -> CompiledQuery:
    """Compile the worksheet to one SELECT, in the engine.

    ``known_columns``, when given, pins every referenced field to a real
    source column or calculated field; without it fields are still
    identifier-quoted, never raw. ``column_types`` (from a probe) lets
    formulas type-check against real data types.
    """
    from app.sql_frontend.engine.calculations import ask, request_body

    statements = 1
    if spec.source.kind == "sql":
        statements = len(split_sql_statements(spec.source.sql))
    worksheet = {
        "spec": spec.model_dump(mode="json"),
        "known_columns": known_columns,
        "column_types": dict(column_types or {}),
        "source_statements": statements,
    }
    answer = ask(request_body("worksheet", worksheet=worksheet))
    error = answer.get("error")
    if isinstance(error, dict):
        raise CompileError(str(error.get("message") or "The worksheet cannot be compiled."))
    compiled = answer["worksheet"]
    resolved = compiled["resolved"]
    marks = spec.marks.model_copy(
        update={
            name: _pill(getattr(spec.marks, name), resolved["marks"].get(name))
            for name in ("color", "size", "text", "detail", "angle")
        }
    )
    resolved_spec = spec.model_copy(
        update={
            "columns": [
                _pill(p, r) for p, r in zip(spec.columns, resolved["columns"], strict=True)
            ],
            "rows": [_pill(p, r) for p, r in zip(spec.rows, resolved["rows"], strict=True)],
            "marks": marks,
        }
    )
    calculations = {
        str(item["name"]): WorksheetCalc(
            str(item["name"]), str(item["data_type"]), str(item["level"]),
            [str(name) for name in item.get("references") or ()], str(item["role"]),
        )
        for item in compiled["calculations"]
    }
    return CompiledQuery(
        sql=str(compiled["sql"]),
        output_fields=[FieldRef.model_validate(item) for item in compiled["output_fields"]],
        spec=resolved_spec,
        ordered=bool(compiled["ordered"]),
        calculations=calculations,
    )


def to_vega_lite(spec: WorksheetSpec, rows: list[dict[str, Any]]) -> dict[str, Any]:
    """A sanitized Vega-Lite mirror of the worksheet, for replay paths that
    still speak Vega (persisted answers, exports)."""
    mark = spec.marks.type
    mark_map = {
        "bar": "bar",
        "line": "line",
        "area": "area",
        "circle": "circle",
        "square": "square",
        "tick": "tick",
        "pie": "arc",
        "text": "text",
    }
    measures = spec.measures() or [
        FieldRef(field="*", field_type="quantitative", aggregation="count")
    ]
    dimensions = spec.dimensions()

    def vega_type(pill: FieldRef) -> str:
        if pill.field_type == "temporal":
            return "temporal"
        if not pill.discrete or pill.is_measure:
            return "quantitative"
        return "nominal"

    def encoding_field(pill: FieldRef) -> dict[str, Any]:
        return {"field": pill.label, "type": vega_type(pill)}

    encoding: dict[str, Any] = {}
    if mark == "pie":
        encoding["theta"] = encoding_field(measures[0])
        if dimensions:
            encoding["color"] = {"field": dimensions[0].label, "type": "nominal"}
    elif mark == "text":
        if dimensions:
            encoding["x"] = {"field": dimensions[0].label, "type": "nominal"}
            if len(dimensions) > 1:
                encoding["y"] = {"field": dimensions[1].label, "type": "nominal"}
        else:
            encoding["x"] = {"field": measures[0].label, "type": "quantitative"}
        encoding["text"] = encoding_field(measures[0])
    else:
        if dimensions:
            encoding["x"] = {
                "field": dimensions[0].label,
                "type": "temporal"
                if dimensions[0].field_type == "temporal"
                else ("quantitative" if not dimensions[0].discrete else "nominal"),
            }
            encoding["y"] = encoding_field(measures[0])
        elif len(measures) > 1:
            encoding["x"] = encoding_field(measures[0])
            encoding["y"] = encoding_field(measures[1])
        else:
            encoding["x"] = {"field": measures[0].label, "type": "quantitative"}
            encoding["y"] = {
                "field": measures[0].label,
                "type": "quantitative",
                "aggregate": "count",
            }
    if spec.marks.color is not None and mark != "pie":
        encoding["color"] = encoding_field(spec.marks.color)
    if spec.marks.size is not None and mark != "pie":
        encoding["size"] = encoding_field(spec.marks.size)
    spec_out: dict[str, Any] = {
        "$schema": "https://vega-lite.github.io/schema/vega-lite/v5.json",
        "mark": mark_map.get(mark, "bar"),
        "width": "container",
        "data": {"values": rows},
        "encoding": encoding,
    }
    if spec.title:
        spec_out["title"] = spec.title
    return spec_out


__all__ = [
    "PROBE_ROWS",
    "SOURCE_CTE",
    "Aggregation",
    "CompileError",
    "CompiledQuery",
    "WorksheetCalc",
    "compile_worksheet",
    "field_type_for",
    "infer_column_types",
    "quote_ident",
    "source_expression",
    "source_probe_sql",
    "to_vega_lite",
    "validate_fields",
]
