"""The calculation language and the worksheet compiler, as the app sees them.

Both live in the engine (``lakespace_sql::calc``, the ``AnalyzeCalculations``
gateway action); the parser, tree and window-function unit tests are the
engine's own. These tests pin the contracts the editor and the compiler rely
on: positions on errors, evaluation levels, the order of operations, and that
user text never reaches SQL unquoted.
"""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.modules.viz.calculated import CalcError, Calculations, function_catalog
from app.modules.viz.compiler import (
    CompileError,
    compile_worksheet,
    infer_column_types,
    source_probe_sql,
)
from app.modules.viz.presmodel import PresModelError
from app.modules.viz.presmodel import build as build_presmodel
from app.modules.viz.service import SourceSchema, data_pane, viz_service
from app.modules.viz.spec import WorksheetSpec

COLUMNS = {
    "region": "string",
    "state": "string",
    "customer": "string",
    "order_date": "date",
    "sales": "number",
    "profit": "number",
}

USER = {
    "username": "analyst",
    "encrypted_password": "ciphertext",
    "session_id": "s1",
    "roles": ["analyst"],
    "active_role": "analyst",
}


def sheet(**body) -> WorksheetSpec:
    payload = {"source": {"kind": "sql", "sql": "SELECT * FROM sales"}, "marks": {"type": "bar"}}
    payload.update(body)
    return WorksheetSpec.model_validate(payload)


def pill(field: str, aggregation: str | None = None, **extra) -> dict:
    return {"field": field, "aggregation": aggregation, "discrete": aggregation is None, **extra}


def compile_sql(spec: WorksheetSpec) -> str:
    return compile_worksheet(spec, known_columns=list(COLUMNS), column_types=COLUMNS).sql


_LOGICAL = {"string": "string", "number": "decimal", "date": "date"}
FIELDS = [SimpleNamespace(name=name, logical_type=_LOGICAL[kind], source_column=name)
          for name, kind in COLUMNS.items()]


def check(formula: str, saved: dict[str, str] | None = None, name: str | None = None):
    """The engine's check of one formula, as the formula editor asks it."""
    calcs = [SimpleNamespace(name=key, formula=value) for key, value in (saved or {}).items()]
    return Calculations(FIELDS, calcs).check(formula, name=name).info


def analyze(formulas: dict[str, str]):
    """Every calculated field of a worksheet, as the engine's compiler reads it."""
    spec = sheet(columns=[pill("region")],
                 calculations=[{"name": key, "formula": value} for key, value in formulas.items()])
    return compile_worksheet(spec, known_columns=list(COLUMNS), column_types=COLUMNS).calculations


def lower(formula: str) -> str:
    """The SQL the engine's worksheet compiler selects for one formula."""
    calcs = [{"name": "f", "formula": formula}]
    try:
        sql = compile_sql(sheet(columns=[pill("f")], calculations=calcs))
    except CompileError as exc:
        if "only be used as a measure" not in str(exc):
            raise
        sql = compile_sql(sheet(rows=[pill("f", "agg")], calculations=calcs))
    match = re.match(
        r"SELECT (.*) AS `f` FROM \(SELECT \* FROM sales\) AS lakespace_source", sql, re.S
    )
    assert match is not None, sql
    return match.group(1)


# ── Syntax ─────────────────────────────────────────────────────


@pytest.mark.requires_gateway
@pytest.mark.parametrize(
    ("formula", "message", "span"),
    [
        ("", "empty", None),
        ("SUM([sales]", "close SUM", (11, 11)),
        ("[sales] +", "formula ended", None),
        ("'open", "never closed", (0, 5)),
        ("#2024/01/01#", "YYYY-MM-DD", (0, 12)),
        ("1 < 2 < 3", "chained", (6, 7)),
        ("IF 1 THEN 2", "END", None),
        ("CASE [a] ELSE 1 END", "WHEN", None),
        ("{FIXED [a] SUM([b])}", "':'", None),
        ("[sales] @ 2", "Unexpected character", (8, 9)),
        ("__COUNT_ROWS()", "reserved", (0, 12)),
        ("[]", "empty", (0, 2)),
    ],
)
def test_syntax_errors_name_the_problem_and_its_position(formula, message, span) -> None:
    with pytest.raises(CalcError, match=message) as info:
        check(formula)
    if span is not None:
        assert (info.value.start, info.value.end) == span


@pytest.mark.requires_gateway
def test_formulas_are_bounded() -> None:
    with pytest.raises(CalcError, match="at most"):
        check("1" * 9000)
    with pytest.raises(CalcError, match="nested too deeply"):
        check("(" * 80 + "1" + ")" * 80)


# ── Analyzer ───────────────────────────────────────────────────


@pytest.mark.requires_gateway
def test_levels_and_types_are_inferred() -> None:
    calcs = analyze(
        {
            "Margin": "SUM([profit]) / SUM([sales])",
            "Big": "[sales] > 100",
            "Label": "UPPER([region]) + '-' + [state]",
            "Run": "RUNNING_SUM([Total])",
            "Total": "SUM([sales])",
            "First": "{FIXED [customer] : MIN([order_date])}",
            "Shifted": "[order_date] + 7",
            "Age": "#2026-01-01# - [order_date]",
        },
    )
    assert (calcs["Margin"].level, calcs["Margin"].data_type, calcs["Margin"].role) == (
        "aggregate",
        "number",
        "measure",
    )
    assert (calcs["Big"].level, calcs["Big"].data_type, calcs["Big"].role) == (
        "row",
        "boolean",
        "dimension",
    )
    assert calcs["Label"].data_type == "string"
    assert calcs["Run"].level == "table"
    assert calcs["Run"].references == ["Total"]
    assert (calcs["First"].level, calcs["First"].data_type) == ("row", "date")
    assert calcs["Shifted"].data_type == "date"
    assert calcs["Age"].data_type == "number"


@pytest.mark.requires_gateway
@pytest.mark.parametrize(
    ("formula", "message"),
    [
        ("[sales] + SUM([sales])", "Cannot mix aggregate and non-aggregate"),
        ("SUM(SUM([sales]))", "already aggregated"),
        ("RUNNING_SUM([sales])", "works on aggregated values"),
        ("{FIXED [region] : [sales]}", "must be an aggregate"),
        ("{FIXED [region] : SUM({INCLUDE [state] : SUM([sales])})}", "cannot appear inside FIXED"),
        ("{FIXED {FIXED [region] : MIN([state])} : SUM([sales])}", "cannot itself be"),
        ("[region] + 1", "Cannot add text and a number"),
        ("[region] * 2", "needs numbers"),
        ("SUM([region])", "expects a number"),
        ("IF [sales] THEN 1 END", "must be true/false"),
        ("IF [sales] > 1 THEN 'a' ELSE 2 END", "same type"),
        ("[sales] = 'x'", "Cannot compare"),
        ("NOPE(1)", "Unknown function NOPE"),
        ("LEFT([region])", "LEFT is written"),
        ("DATEPART(month, [order_date])", "quoted text"),
        ("DATEPART('fortnight', [order_date])", "accepts"),
        ("LOOKUP(SUM([sales]), [sales])", "whole-number constant"),
        ("RANK(SUM([sales]), 'up')", "'asc' or 'desc'"),
        ("[ghost] + 1", "does not exist"),
        ("TOTAL(RUNNING_SUM(SUM([sales])))", "not another table calculation"),
        ("PERCENTILE([sales], [profit])", "constant between 0 and 1"),
    ],
)
def test_semantic_errors_explain_the_rule(formula, message) -> None:
    with pytest.raises(CompileError, match=message):
        analyze({"f": formula})


@pytest.mark.requires_gateway
def test_error_positions_point_into_the_formula() -> None:
    with pytest.raises(CalcError) as info:
        check("1 + [ghost]")
    assert (info.value.start, info.value.end) == (4, 11)


@pytest.mark.requires_gateway
def test_cycles_and_name_clashes_are_rejected() -> None:
    with pytest.raises(CompileError, match="cycle"):
        analyze({"a": "[b] + 1", "b": "[a] + 1"})
    with pytest.raises(CompileError, match="same name as a column"):
        analyze({"sales": "1"})
    with pytest.raises(CompileError, match="cannot start with"):
        analyze({"__lakespace_x": "1"})


@pytest.mark.requires_gateway
def test_check_formula_replaces_the_calculation_being_edited() -> None:
    saved = {"Margin": "SUM([profit]) / SUM([sales])", "Uses": "[Margin] * 100"}
    info = check("SUM([profit])", saved, name="Margin")
    assert info.level == "aggregate"
    with pytest.raises(CalcError, match="cycle"):
        check("[Uses] + 1", saved, name="Margin")


@pytest.mark.requires_gateway
def test_field_names_resolve_case_insensitively() -> None:
    calcs = analyze({"f": "SUM([SALES])"})
    assert calcs["f"].references == ["sales"]


@pytest.mark.requires_gateway
def test_catalog_documents_functions_and_lods() -> None:
    entries = {entry["name"]: entry for entry in function_catalog()}
    assert entries["RUNNING_SUM"]["kind"] == "table"
    assert entries["COUNTD"]["kind"] == "aggregate"
    assert entries["FIXED"]["kind"] == "lod"
    assert all(entry["description"] and entry["syntax"] for entry in entries.values())


# ── Lowering ───────────────────────────────────────────────────


@pytest.mark.requires_gateway
@pytest.mark.parametrize(
    ("formula", "sql"),
    [
        ("[region] + '-' + [state]", "CONCAT(CONCAT(`region`, '-'), `state`)"),
        ("[order_date] + 7", "DATE_ADD(DAY, 7, `order_date`)"),
        ("[order_date] - 2", "DATE_ADD(DAY, -(2), `order_date`)"),
        ("#2026-01-01# - [order_date]", "DATE_DIFF(DAY, `order_date`, CAST('2026-01-01' AS DATE))"),
        ("[sales] ^ 2", "POWER(`sales`, 2)"),
        ("ZN([profit])", "COALESCE(`profit`, 0)"),
        (
            "IIF([sales] > 1, 'a', 'b')",
            "(CASE WHEN (`sales` > 1) THEN 'a' WHEN NOT ((`sales` > 1)) THEN 'b' ELSE NULL END)",
        ),
        ("CONTAINS([region], 'as')", "CONTAINS(`region`, 'as')"),
        ("FIND([region], 'as')", "POSITION('as' IN `region`)"),
        (
            "FIND([region], 'as', 3)",
            "(CASE WHEN POSITION('as' IN SUBSTRING(`region`, 3)) = 0 THEN 0 "
            "ELSE POSITION('as' IN SUBSTRING(`region`, 3)) + 3 - 1 END)",
        ),
        ("LEN([region])", "LENGTH(`region`)"),
        ("MID([region], 2, 3)", "SUBSTRING(`region`, 2, 3)"),
        ("IFNULL([sales], 0)", "COALESCE(`sales`, 0)"),
        ("REGEXP_MATCH([region], 'a.')", "REGEXP_LIKE(`region`, 'a.')"),
        ("REGEXP_REPLACE([region], 'a', 'b')", "REGEXP_REPLACE(`region`, 'a', 'b', 'g')"),
        (
            "REGEXP_EXTRACT([region], 'a(.)')",
            "(CASE WHEN REGEXP_LIKE(`region`, 'a(.)') THEN REGEXP_REPLACE(`region`, "
            "CONCAT('(?s)^.*?(?:', 'a(.)', ').*$'), '${1}') END)",
        ),
        ("YEAR([order_date])", "DATE_PART(YEAR, `order_date`)"),
        ("DATEPART('month', [order_date])", "DATE_PART(MONTH, `order_date`)"),
        ("DATEPART('dayofyear', [order_date])", "CAST(TO_VARCHAR(`order_date`, '%j') AS BIGINT)"),
        ("DATENAME('weekday', [order_date])", "TO_VARCHAR(`order_date`, '%A')"),
        ("DATENAME('year', [order_date])", "CAST(DATE_PART(YEAR, `order_date`) AS VARCHAR)"),
        ("DIV(7, 2)", "CAST(TRUNC(7 / NULLIF(2, 0)) AS BIGINT)"),
        ("LOG([sales])", "LOG(10, `sales`)"),
        ("PI()", "CAST(3.141592653589793 AS DOUBLE)"),
        ("NOW()", "CURRENT_TIMESTAMP"),
        ("DATETIME([region])", "CAST(`region` AS TIMESTAMP)"),
        ("SPLIT([region], '-', 2)", "SPLIT_PART(`region`, '-', 2)"),
        (
            "DATEPART('weekday', [order_date])",
            "(CAST(TO_VARCHAR(`order_date`, '%w') AS BIGINT) + 1)",
        ),
        ("DATENAME('month', [order_date])", "TO_VARCHAR(`order_date`, '%B')"),
        ("DATETRUNC('quarter', [order_date])", "DATE_TRUNC(QUARTER, `order_date`)"),
        ("DATEADD('month', 3, [order_date])", "DATE_ADD(MONTH, 3, `order_date`)"),
        (
            "DATEDIFF('year', #2023-12-31#, [order_date])",
            "DATE_DIFF(YEAR, DATE_TRUNC(YEAR, CAST('2023-12-31' AS DATE)), "
            "DATE_TRUNC(YEAR, `order_date`))",
        ),
        (
            "DATEDIFF('quarter', [order_date], TODAY())",
            "DATE_DIFF(QUARTER, DATE_TRUNC(QUARTER, `order_date`), DATE_TRUNC(QUARTER, "
            "CURRENT_DATE))",
        ),
        (
            "MAKEDATE(2024, 2, 9)",
            "DATE_FROM_PARTS(CAST(2024 AS BIGINT), CAST(2 AS BIGINT), CAST(9 AS BIGINT))",
        ),
        ("INT([region])", "CAST(CAST(`region` AS DOUBLE) AS BIGINT)"),
        ("MAX([sales], [profit])", "GREATEST(`sales`, `profit`)"),
        ("MEDIAN([sales])", "PERCENTILE_CONT(CAST(`sales` AS DOUBLE), 0.5)"),
        ("COUNTD([customer])", "COUNT(DISTINCT `customer`)"),
        ("ATTR([region])", "(CASE WHEN MIN(`region`) = MAX(`region`) THEN MIN(`region`) END)"),
        ("LOG([sales], 2)", "(LN(`sales`) / LN(2))"),
        ("[region] IN ('a', 'b')", "(`region` IN ('a', 'b'))"),
        ("CASE [region] WHEN 'a' THEN 1 END", "(CASE `region` WHEN 'a' THEN 1 END)"),
        ("NOT ISNULL([sales]) AND TRUE", "((NOT (`sales` IS NULL)) AND TRUE)"),
        ("#2024-01-02 10:00:00#", "CAST('2024-01-02 10:00:00' AS TIMESTAMP)"),
    ],
)
def test_lowering_uses_engine_builtins(formula, sql) -> None:
    assert lower(formula) == sql
    assert _called_functions(sql) <= _CANONICAL_FUNCTIONS, sql


#: The LakeSpace function registry: one canonical name per function, and the
#: spellings the engine rejects (``engine/crates/lakespace-sql/src/functions.rs``).
_REGISTRY = (
    Path(__file__).resolve().parents[3] / "engine/crates/lakespace-sql/src/functions.rs"
).read_text()
_CANONICAL_FUNCTIONS = frozenset(
    re.findall(r'^\s*(?:scalar|unit|agg|window|stable|volatile)\("([A-Z_0-9]+)"\)', _REGISTRY, re.M)
) | {"CAST", "CASE"}
_REJECTED_SPELLINGS = frozenset(
    re.findall(r'^\s*\("([A-Z_0-9]+)", "[^"]*"\),', _REGISTRY, re.M)
)


def _called_functions(sql: str) -> set[str]:
    without_literals = re.sub(r"'(?:[^']|'')*'", "''", sql)
    return set(re.findall(r"\b([A-Z][A-Z_0-9]*)\(", without_literals))


def test_the_registry_was_read() -> None:
    assert {"DATE_ADD", "DATE_DIFF", "POSITION", "REGEXP_LIKE"} <= _CANONICAL_FUNCTIONS
    assert {"TIMESTAMPADD", "LOCATE", "STR_TO_DATE", "REGEXP_EXTRACT"} <= _REJECTED_SPELLINGS


@pytest.mark.requires_gateway
@pytest.mark.parametrize("formula", [
    "DATEPART('year', [order_date]) + DATEPART('weekday', [order_date])",
    "DATEPART('dayofyear', [order_date]) + DATEPART('hour', [order_date])",
    "DATENAME('month', [order_date]) + DATENAME('weekday', [order_date])",
    "DATEADD('quarter', 1, [order_date]) - DATETRUNC('week', [order_date])",
    "DATEDIFF('day', [order_date], NOW()) + DIV(7, 2) + PI() + LOG([sales])",
    "FIND([region], 'a', 2) + LEN(MID([region], 1, 2)) + LEN(IFNULL([region], 'x'))",
    "REGEXP_EXTRACT([region], '(a)') + REGEXP_REPLACE([region], 'a', 'b')",
    "STR(REGEXP_MATCH([region], 'a') AND CONTAINS([region], 'a') AND STARTSWITH([region], 'a'))",
    "MAKEDATE(2024, 1, 1) + 1",
    "STR(YEAR([order_date]) + QUARTER([order_date]) + MONTH([order_date]) + WEEK([order_date]) "
    "+ DAY([order_date]))",
])
def test_lowered_sql_names_only_canonical_functions(formula) -> None:
    called = _called_functions(lower(formula))
    assert not called & _REJECTED_SPELLINGS, called & _REJECTED_SPELLINGS
    assert called <= _CANONICAL_FUNCTIONS, called - _CANONICAL_FUNCTIONS


@pytest.mark.requires_gateway
def test_text_literals_cannot_escape_their_quotes() -> None:
    # A backslash is an ordinary character in LakeSpace SQL, so it is sent as it
    # is and cannot escape the closing quote; only the quote is doubled.
    assert lower("[region] = 'a\\'") == "(`region` = 'a\\')"
    assert lower("[region] = 'a\\b'") == "(`region` = 'a\\b')"
    assert lower("[region] = 'it''s'") == "(`region` = 'it''s')"


# ── Compiler ───────────────────────────────────────────────────


@pytest.mark.requires_gateway
def test_a_plain_view_with_calculations_stays_one_select() -> None:
    spec = sheet(
        columns=[pill("Tier"), pill("order_date", date_part="year")],
        rows=[pill("Margin", "agg")],
        calculations=[
            {"name": "Tier", "formula": "IF [sales] >= 100 THEN 'Big' ELSE 'Small' END"},
            {"name": "Margin", "formula": "SUM([profit]) / SUM([sales])"},
        ],
    )
    compiled = compile_worksheet(spec, known_columns=list(COLUMNS), column_types=COLUMNS)
    assert compiled.sql == (
        "SELECT (CASE WHEN (`sales` >= 100) THEN 'Big' ELSE 'Small' END) AS `Tier`, "
        "DATE_PART(YEAR, `order_date`) AS `year(order_date)`, "
        "(SUM(`profit`) / SUM(`sales`)) AS `Margin` "
        "FROM (SELECT * FROM sales) AS lakespace_source "
        "GROUP BY (CASE WHEN (`sales` >= 100) THEN 'Big' ELSE 'Small' END), "
        "DATE_PART(YEAR, `order_date`)"
    )
    resolved = compiled.spec
    assert resolved is not None
    assert resolved.rows[0].aggregation == "agg"
    assert resolved.columns[1].field_type == "ordinal"
    assert [f.label for f in compiled.output_fields] == ["Tier", "year(order_date)", "Margin"]
    assert compiled.ordered is False


@pytest.mark.requires_gateway
def test_continuous_dates_truncate_and_pills_can_use_any_aggregation() -> None:
    spec = sheet(
        columns=[pill("order_date", date_part="month", discrete=False)],
        rows=[pill("sales", "median"), pill("customer", "distinct_count"), pill("profit", "stdev")],
    )
    sql = compile_sql(spec)
    assert "DATE_TRUNC(MONTH, `order_date`) AS `month_trunc(order_date)`" in sql
    assert "PERCENTILE_CONT(CAST(`sales` AS DOUBLE), 0.5) AS `median(sales)`" in sql
    assert "COUNT(DISTINCT `customer`) AS `distinct_count(customer)`" in sql
    assert "STDDEV_SAMP(`profit`) AS `stdev(profit)`" in sql


@pytest.mark.requires_gateway
def test_fixed_runs_after_context_and_before_dimension_filters() -> None:
    spec = sheet(
        columns=[pill("region")],
        rows=[pill("RegionSales", "max")],
        calculations=[{"name": "RegionSales", "formula": "{FIXED [region] : SUM([sales])}"}],
        filters=[
            {"kind": "categorical", "field": "state", "values": ["NY"], "context": True},
            {"kind": "categorical", "field": "customer", "values": ["c1"]},
        ],
    )
    sql = compile_sql(spec)
    context = sql.index(
        "lakespace_context AS (SELECT * FROM lakespace_source WHERE (`state` IN ('NY')))"
    )
    fixed = sql.index(
        "lakespace_lod_0 AS (SELECT `region` AS `__lakespace_k0`, SUM(`sales`) AS `__lakespace_v` "
        "FROM "
        "lakespace_context GROUP BY `region`)"
    )
    joined = sql.index(
        "lakespace_rows_0 AS (SELECT lakespace_context.*, lakespace_lod_0.`__lakespace_v` AS "
        "`__lakespace_lod_0` FROM "
        "lakespace_context LEFT JOIN lakespace_lod_0 ON `region` IS NOT DISTINCT FROM "
        "lakespace_lod_0.`__lakespace_k0`)"
    )
    dimension = sql.index(
        "lakespace_filtered AS (SELECT * FROM lakespace_rows_0 WHERE (`customer` IN ('c1')))"
    )
    assert context < fixed < joined < dimension
    # MAX over a pure LOD reads each region's value once.
    assert (
        "SELECT DISTINCT `region` AS `__lakespace_g0`, `__lakespace_lod_0` AS `__lakespace_v` "
        "FROM lakespace_filtered"
        in sql
    )
    assert "MAX(`__lakespace_v`) AS `__lakespace_v`" in sql


@pytest.mark.requires_gateway
def test_include_and_exclude_follow_the_view_dimensions() -> None:
    spec = sheet(
        columns=[pill("region"), pill("order_date", date_part="year")],
        rows=[pill("PerCustomer", "agg"), pill("Share", "agg")],
        calculations=[
            {"name": "PerCustomer", "formula": "AVG({INCLUDE [customer] : SUM([sales])})"},
            {
                "name": "Share",
                "formula": "SUM([sales]) / SUM({EXCLUDE [order_date] : SUM([sales])})",
            },
        ],
        filters=[{"kind": "categorical", "field": "state", "values": ["NY"]}],
    )
    sql = compile_sql(spec)
    include = (
        "lakespace_lod_0 AS (SELECT `region` AS `__lakespace_k0`, DATE_PART(YEAR, `order_date`) AS "
        "`__lakespace_k1`, "
        "`customer` AS `__lakespace_k2`, SUM(`sales`) AS `__lakespace_v` FROM lakespace_filtered"
    )
    # EXCLUDE [order_date] drops YEAR([order_date]) from the view's level.
    exclude = (
        "lakespace_lod_1 AS (SELECT `region` AS `__lakespace_k0`, SUM(`sales`) AS `__lakespace_v` "
        "FROM lakespace_rows_0 GROUP BY `region`)"
    )
    assert include in sql
    assert exclude in sql
    # Pure LOD aggregates count each LOD group once, not once per row.
    assert (
        "SELECT DISTINCT `region` AS `__lakespace_g0`, "
        "DATE_PART(YEAR, `order_date`) AS `__lakespace_g1`, "
        "`customer` "
        "AS `__lakespace_g2`" in sql
    )


@pytest.mark.requires_gateway
def test_table_calculations_partition_by_unaddressed_dimensions() -> None:
    spec = sheet(
        columns=[pill("region"), pill("state")],
        rows=[pill("Rank", "agg"), pill("Pct", "agg")],
        calculations=[
            {"name": "Rank", "formula": "RANK(SUM([sales]))", "addressing": ["state"]},
            {"name": "Pct", "formula": "SUM([sales]) / TOTAL(SUM([sales]))"},
        ],
    )
    compiled = compile_worksheet(spec, known_columns=list(COLUMNS), column_types=COLUMNS)
    assert (
        "RANK() OVER (PARTITION BY `__lakespace_d0` ORDER BY `__lakespace_a0` DESC)" in compiled.sql
    )
    assert "SUM(`__lakespace_a0`) OVER () AS `__lakespace_t1`" in compiled.sql
    assert compiled.sql.endswith("ORDER BY `region`, `state`")
    assert compiled.ordered is True


@pytest.mark.requires_gateway
def test_nested_table_calculations_compute_in_layers() -> None:
    spec = sheet(
        columns=[pill("order_date", date_part="month")],
        rows=[pill("Smooth", "agg")],
        calculations=[
            {"name": "Run", "formula": "RUNNING_SUM(SUM([sales]))"},
            {"name": "Smooth", "formula": "WINDOW_AVG([Run], -1, 0)"},
        ],
    )
    sql = compile_sql(spec)
    assert (
        "lakespace_table_1 AS (SELECT lakespace_view.*, SUM(`__lakespace_a0`) OVER (ORDER BY "
        "`__lakespace_d0`"
        in sql
    )
    assert (
        "lakespace_table_2 AS (SELECT lakespace_table_1.*, AVG(`__lakespace_t0`) OVER (ORDER BY "
        "`__lakespace_d0` ROWS "
        "BETWEEN 1 PRECEDING AND CURRENT ROW)" in sql
    )


@pytest.mark.requires_gateway
def test_total_of_an_average_reaggregates_sums_and_counts() -> None:
    spec = sheet(
        columns=[pill("region")],
        rows=[pill("T", "agg")],
        calculations=[{"name": "T", "formula": "TOTAL(AVG([sales]))"}],
    )
    sql = compile_sql(spec)
    assert "(SUM(`__lakespace_a1`) OVER () / NULLIF(SUM(`__lakespace_a2`) OVER (), 0))" in sql
    with pytest.raises(CompileError, match="TOTAL supports"):
        compile_sql(
            sheet(
                columns=[pill("region")],
                rows=[pill("T", "agg")],
                calculations=[{"name": "T", "formula": "TOTAL(COUNTD([customer]))"}],
            )
        )


@pytest.mark.requires_gateway
def test_measure_filters_apply_after_aggregation() -> None:
    spec = sheet(
        columns=[pill("state")],
        rows=[pill("sales", "sum")],
        filters=[
            {"kind": "quantitative", "field": "sales", "aggregation": "sum", "min": 150},
            {"kind": "quantitative", "field": "Margin", "max": 0.5},
        ],
        calculations=[{"name": "Margin", "formula": "SUM([profit]) / SUM([sales])"}],
    )
    sql = compile_sql(spec)
    assert (
        "lakespace_measures AS (SELECT * FROM lakespace_view WHERE `__lakespace_a0` >= 150.0 AND "
        "(`__lakespace_a1` / "
        "`__lakespace_a0`) <= 0.5)" in sql
    )


@pytest.mark.requires_gateway
def test_compiler_rejects_misplaced_calculations() -> None:
    calcs = [
        {"name": "Margin", "formula": "SUM([profit]) / SUM([sales])"},
        {"name": "Run", "formula": "RUNNING_SUM(SUM([sales]))"},
        {"name": "Share", "formula": "SUM({INCLUDE [customer] : SUM([sales])})"},
        {"name": "First", "formula": "{FIXED [customer] : MIN([order_date])}"},
    ]
    cases = [
        (dict(columns=[pill("Margin")]), "can only be used as a measure"),
        (dict(columns=[pill("region")], rows=[pill("region", "sum")]), "needs a number"),
        (dict(columns=[pill("region")], rows=[pill("sales", "agg")]), "not an aggregate"),
        (
            dict(
                columns=[pill("region")],
                filters=[{"kind": "quantitative", "field": "Run", "min": 1}],
            ),
            "table calculation",
        ),
        (
            dict(
                columns=[pill("region")],
                filters=[{"kind": "categorical", "field": "Margin", "values": ["1"]}],
            ),
            "needs a range filter",
        ),
        (
            dict(
                columns=[pill("region")],
                filters=[
                    {
                        "kind": "relative_date",
                        "field": "First",
                        "range": "year_to_date",
                        "context": True,
                    }
                ],
            ),
            "cannot be a context filter",
        ),
        (dict(columns=[pill("ghost")]), "not a column"),
        (dict(columns=[pill("sales", date_part="year")]), "not a date"),
    ]
    for body, message in cases:
        with pytest.raises(CompileError, match=message):
            compile_sql(sheet(calculations=calcs, **body))


@pytest.mark.requires_gateway
def test_calculation_errors_name_the_field() -> None:
    with pytest.raises(CompileError, match=r"\[Bad\]: Unknown function NOPE"):
        compile_sql(
            sheet(columns=[pill("region")], calculations=[{"name": "Bad", "formula": "NOPE()"}])
        )


@pytest.mark.requires_gateway
def test_reserved_column_names_are_rejected() -> None:
    with pytest.raises(CompileError, match="cannot start with"):
        compile_worksheet(sheet(columns=[pill("__lakespace_d0")]), known_columns=["__lakespace_d0"])


@pytest.mark.requires_gateway
def test_without_known_columns_formula_fields_are_still_quoted() -> None:
    spec = sheet(
        columns=[pill("odd`name")],
        rows=[pill("M", "agg")],
        calculations=[{"name": "M", "formula": "SUM([x`y])"}],
    )
    sql = compile_worksheet(spec).sql
    assert "`odd``name`" in sql and "SUM(`x``y`)" in sql


def test_calculation_names_are_unique() -> None:
    with pytest.raises(ValueError, match="unique"):
        sheet(
            columns=[pill("region")],
            calculations=[{"name": "a", "formula": "1"}, {"name": "a", "formula": "2"}],
        )


def test_column_types_are_inferred_from_samples() -> None:
    from datetime import date, datetime
    from decimal import Decimal

    types = infer_column_types(
        ["a", "b", "c", "d", "e", "f", "g"],
        [
            [None, 1, Decimal("2"), date(2024, 1, 1), datetime(2024, 1, 1), True, "x"],
            [1, 2, 3, 4, 5, 6, 7],
        ],
    )
    assert types == {
        "a": "number",
        "b": "number",
        "c": "number",
        "d": "date",
        "e": "datetime",
        "f": "boolean",
        "g": "string",
    }
    assert source_probe_sql(sheet(columns=[pill("region")]), rows=100).endswith("LIMIT 100")


# ── Presentation model ─────────────────────────────────────────


def test_presmodel_derives_date_levels_in_memory() -> None:
    spec = sheet(
        columns=[pill("order_date", date_part="month", field_type="ordinal")],
        rows=[pill("sales", "median")],
    )
    model = build_presmodel(
        spec,
        ["order_date", "sales"],
        [["2024-01-03", 1], ["2024-01-20", 3], ["2024-02-01", 10], [None, 4]],
    )
    assert [column["name"] for column in model["columns"]] == ["month(order_date)", "median(sales)"]
    assert model["rows"] == [[None, 4.0], [1, 2.0], [2, 10.0]]
    assert model["axes"]["x"]["field"] == "month(order_date)"
    assert "median(sales)" not in model["totals"]

    weekly = build_presmodel(
        sheet(
            columns=[pill("order_date", date_part="week", discrete=False)],
            rows=[pill("sales", "sum")],
        ),
        ["order_date", "sales"],
        [["2024-01-03", 1], ["2024-01-04", 2]],
    )
    assert weekly["rows"] == [["2024-01-01", 3.0]]


def test_presmodel_keeps_engine_order_and_engine_table_calcs() -> None:
    spec = sheet(columns=[pill("region")], rows=[pill("Run", "agg")])
    model = build_presmodel(spec, ["region", "Run"], [["B", 5], ["A", 9]], preserve_order=True)
    assert model["rows"] == [["B", 5], ["A", 9]]
    assert model["totals"] == {}
    with pytest.raises(PresModelError, match="engine"):
        build_presmodel(spec, ["region", "sales"], [["A", 1]])


def test_presmodel_statistics_aggregations() -> None:
    spec = sheet(
        columns=[pill("region")],
        rows=[pill("sales", "stdev"), pill("sales", "varp"), pill("sales", "attr")],
    )
    model = build_presmodel(spec, ["region", "sales"], [["A", 1], ["A", 3]])
    stdev, varp, attr = model["rows"][0][1:]
    assert round(stdev, 4) == 1.4142 and varp == 1.0 and attr is None


# ── Service and routes ─────────────────────────────────────────


def _result(columns, rows):
    return SimpleNamespace(
        success=True, error=None, columns=columns, rows=rows, row_count=len(rows), elapsed_ms=1.0
    )


@pytest.mark.requires_gateway
@pytest.mark.asyncio
async def test_compute_returns_the_data_pane_and_resolved_spec(monkeypatch) -> None:
    calls: list[str] = []

    async def execute(sql, user, *, max_rows=500):
        calls.append(sql)
        if "LIMIT 100" in sql:
            return _result(["region", "sales"], [["East", 10.5]])
        return _result(["region", "Margin"], [["East", 0.25]])

    monkeypatch.setattr(viz_service, "_execute", execute)
    spec = sheet(
        columns=[pill("region")],
        rows=[pill("Margin", "agg")],
        calculations=[{"name": "Margin", "formula": "SUM([sales]) / 2"}],
    )
    computed = await viz_service.compute(spec, USER)
    assert computed.presmodel["rows"] == [["East", 0.25]]
    names = {(f["name"], f["kind"], f["role"]) for f in computed.fields}
    assert ("region", "column", "dimension") in names
    assert ("sales", "column", "measure") in names
    assert ("Margin", "calculation", "measure") in names
    assert computed.spec["rows"][0]["aggregation"] == "agg"
    assert len(calls) == 2


@pytest.mark.requires_gateway
def test_data_pane_lists_calculations_with_their_role() -> None:
    spec = sheet(
        columns=[pill("region")],
        calculations=[{"name": "Big", "formula": "[sales] > 1", "addressing": None}],
    )
    calcs = compile_worksheet(
        spec,
        known_columns=["region", "sales"],
        column_types={"region": "string", "sales": "number"},
    ).calculations
    pane = data_pane(
        SourceSchema(["region", "sales"], {"region": "string", "sales": "number"}), spec, calcs
    )
    assert pane[-1] == {
        "name": "Big",
        "kind": "calculation",
        "data_type": "boolean",
        "role": "dimension",
        "level": "row",
        "formula": "[sales] > 1",
        "addressing": None,
    }


def test_presmodel_orders_category_lines_by_name() -> None:
    spec = sheet(columns=[pill("region")], rows=[pill("sales", "sum")], marks={"type": "line"})
    model = build_presmodel(
        spec, ["region", "sum(sales)"], [["West", 1], ["East", 5], ["North", 2]]
    )
    assert [row[0] for row in model["rows"]] == ["East", "North", "West"]
