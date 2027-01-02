//! The calculation language of charts and dashboards (`lakespace_sql::calc`).

use lakespace_sql::calc::{Calculations, Constant, Field, Formula, syntax::parse};

fn field(name: &str, logical: &str, column: &str) -> Field {
    Field {
        name: name.into(),
        logical_type: logical.into(),
        source_column: column.into(),
    }
}

fn calculations(formulas: &[(&str, &str)]) -> Calculations {
    Calculations::new(
        vec![
            field("Sales", "decimal", "sales"),
            field("Region", "string", "region"),
            field("Order Date", "date", "order_date"),
        ],
        formulas
            .iter()
            .map(|(n, f)| Formula {
                name: (*n).into(),
                formula: (*f).into(),
            })
            .collect(),
        vec![Constant {
            name: "growth".into(),
            value: "-0.25".into(),
        }],
    )
    .expect("calculations")
}

#[test]
fn spans_are_counted_in_characters() {
    let error = parse("'é' + ").expect_err("incomplete");
    assert_eq!((error.start, error.end), (6, 6));
    assert_eq!(error.message, "Expected a value, but the formula ended.");
}

#[test]
fn identical_sub_expressions_are_one_node() {
    let a = parse("SUM([Sales])").expect("a");
    let b = parse("  SUM( [Sales] )").expect("b");
    assert_eq!(a, b);
}

#[test]
fn an_aggregate_measure_is_cast_to_decimal_and_a_constant_is_a_literal() {
    let c = calculations(&[("Profit", "SUM([Sales]) * [growth]")]);
    let (sql, logical) = c.measure("Profit", "agg").expect("measure");
    assert_eq!(sql, "CAST((SUM(`sales`) * (-0.25)) AS DECIMAL(38,9))");
    assert_eq!(logical, "decimal");
    assert!(c.measure("Profit", "sum").is_err());
}

#[test]
fn a_row_formula_is_aggregated_as_asked() {
    let c = calculations(&[("Label", "UPPER([Region])")]);
    assert_eq!(
        c.measure("Label", "count_distinct").expect("count").0,
        "COUNT(DISTINCT UPPER(`region`))"
    );
    assert_eq!(
        c.measure("Label", "sum").expect_err("text").0,
        "Sum and average require a number"
    );
}

#[test]
fn mixing_levels_and_cycles_are_refused_with_their_place() {
    let c = calculations(&[("A", "[B] + 1"), ("B", "[A] + 1")]);
    let error = c.check_all().expect_err("cycle");
    assert_eq!(
        error.message,
        "[A]: [B] has an error: Calculated fields reference each other in a cycle: A → B → A."
    );
    let mixed = calculations(&[])
        .check("SUM([Sales]) + [Sales]", None)
        .expect_err("mixed");
    assert!(
        mixed
            .message
            .starts_with("Cannot mix aggregate and non-aggregate values here.")
    );
    assert_eq!((mixed.start, mixed.end), (0, 22));
}

#[test]
fn a_table_calculation_belongs_on_the_visual() {
    let error = calculations(&[])
        .check("RUNNING_SUM(SUM([Sales]))", None)
        .expect_err("table");
    assert_eq!(
        error.message,
        "Table calculations are set on the visual, not in a calculated field."
    );
}

#[test]
fn month_shifts_keep_the_day_within_the_month() {
    use chrono::{DateTime, NaiveDate};
    use lakespace_sql::calc::aggregate::{RelativeWindow, relative_bounds};
    let window = |unit: &str, mode: &str, count: i64| RelativeWindow {
        unit: unit.into(),
        count,
        mode: mode.into(),
        timezone: "UTC".into(),
        week_start: "iso".into(),
        fiscal_start_month: 1,
    };
    let day = |y, m, d| NaiveDate::from_ymd_opt(y, m, d).expect("date");
    let leap = DateTime::parse_from_rfc3339("2024-02-29T12:00:00+00:00").expect("now");
    assert_eq!(
        relative_bounds(&window("year", "previous", 1), leap).expect("bounds"),
        (day(2023, 1, 1), day(2024, 1, 1))
    );
    assert_eq!(
        relative_bounds(&window("month", "rolling", 12), leap).expect("bounds"),
        (day(2023, 3, 1), day(2024, 3, 1))
    );
    let march = DateTime::parse_from_rfc3339("2024-03-31T12:00:00+00:00").expect("now");
    assert_eq!(
        relative_bounds(&window("month", "previous", 1), march).expect("bounds"),
        (day(2024, 2, 1), day(2024, 3, 1))
    );
}

fn worksheet(spec: serde_json::Value) -> Result<serde_json::Value, String> {
    use lakespace_sql::calc::worksheet::{Request, compile};
    let request: Request = serde_json::from_value(serde_json::json!({
        "spec": spec,
        "known_columns": ["region", "sales", "order_date"],
        "column_types": {"region": "string", "sales": "number", "order_date": "date"},
    }))
    .unwrap();
    compile(&request).map_err(|e| e.0)
}

#[test]
fn a_plain_worksheet_is_one_grouped_select() {
    let compiled = worksheet(serde_json::json!({
        "source": {"kind": "sql", "sql": "SELECT * FROM t"},
        "columns": [{"field": "region"}],
        "rows": [{"field": "sales", "aggregation": "sum"}],
        "filters": [{"kind": "categorical", "field": "region", "values": ["O'Neil"]}],
        "sort": [{"field": "sales", "direction": "desc"}],
        "limit": 5,
    }))
    .unwrap();
    assert_eq!(
        compiled["sql"],
        "SELECT `region`, SUM(`sales`) AS `sum(sales)` FROM (SELECT * FROM t) AS \
         lakespace_source WHERE (`region` IN ('O''Neil')) GROUP BY `region` ORDER BY \
         `sum(sales)` DESC LIMIT 5"
    );
    assert_eq!(compiled["ordered"], false);
    assert_eq!(
        compiled["resolved"]["rows"][0]["field_type"],
        "quantitative"
    );
}

#[test]
fn a_table_calculation_runs_over_the_aggregated_marks() {
    let compiled = worksheet(serde_json::json!({
        "source": {"kind": "sql", "sql": "SELECT * FROM t"},
        "columns": [{"field": "region"}],
        "rows": [{"field": "R", "aggregation": "agg"}],
        "calculations": [{"name": "R", "formula": "RUNNING_SUM(SUM([sales]))"}],
    }))
    .unwrap();
    assert_eq!(
        compiled["sql"],
        "WITH lakespace_source AS (SELECT * FROM (SELECT * FROM t) AS lakespace_src), \
         lakespace_view AS (SELECT `region` AS `__lakespace_d0`, SUM(`sales`) AS \
         `__lakespace_a0` FROM lakespace_source GROUP BY `region`), lakespace_table_1 AS \
         (SELECT lakespace_view.*, SUM(`__lakespace_a0`) OVER (ORDER BY `__lakespace_d0` ROWS \
         BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS `__lakespace_t0` FROM lakespace_view) \
         SELECT `__lakespace_d0` AS `region`, `__lakespace_t0` AS `R` FROM lakespace_table_1 \
         ORDER BY `region`"
    );
    assert_eq!(compiled["ordered"], true);
    assert_eq!(compiled["calculations"][0]["level"], "table");
}

#[test]
fn a_fixed_value_under_a_coarser_view_is_aggregated_once_per_group() {
    let compiled = worksheet(serde_json::json!({
        "source": {"kind": "sql", "sql": "SELECT * FROM t"},
        "columns": [{"field": "order_date", "date_part": "year"}],
        "rows": [{"field": "F", "aggregation": "sum"}],
        "calculations": [{"name": "F", "formula": "{FIXED [region] : SUM([sales])}"}],
    }))
    .unwrap();
    let sql = compiled["sql"].as_str().unwrap();
    assert!(sql.contains(
        "lakespace_pure_0 AS (SELECT `__lakespace_g0` AS `__lakespace_d0`, SUM(`__lakespace_v`) \
         AS `__lakespace_v` FROM (SELECT DISTINCT DATE_PART(YEAR, `order_date`) AS \
         `__lakespace_g0`, `region` AS `__lakespace_g1`, `__lakespace_lod_0` AS `__lakespace_v` \
         FROM lakespace_rows_0) AS lakespace_groups GROUP BY `__lakespace_g0`)"
    ));
    assert!(sql.ends_with("SELECT `__lakespace_d0` AS `year(order_date)`, `__lakespace_a0` AS `sum(F)` FROM lakespace_aggregated"));
}

#[test]
fn a_worksheet_names_the_field_it_cannot_read() {
    let error = worksheet(serde_json::json!({
        "source": {"kind": "sql", "sql": "x"},
        "columns": [{"field": "ghost"}],
    }))
    .unwrap_err();
    assert_eq!(error, "Field 'ghost' is not a column of this data source.");
}

fn node(formula: &str) -> lakespace_sql::calc::syntax::Node {
    parse(formula).unwrap()
}

#[test]
fn the_parser_reads_comments_dates_escapes_and_precedence() {
    use lakespace_sql::calc::syntax::Expr;
    assert_eq!(
        node("[Order Date] >= #2024-01-31# // trailing\n AND 'It''s' /* x */"),
        node("([Order Date] >= #2024-01-31#) AND 'It''s'")
    );
    assert_eq!(*node("[a]]b]").expr, Expr::Field("a]b".into()));
    assert_eq!(node("1 + 2 * 3 ^ 2"), node("1 + (2 * (3 ^ 2))"));
    assert_eq!(node("-2 ^ 2"), node("-(2 ^ 2)"));
    assert_eq!(node("sales"), node("[sales]"));
    assert_eq!(node("sum([sales])"), node("SUM([sales])"));
    match *node("IF [sales] > 10 THEN 'a' ELSEIF [sales] > 5 THEN 'b' ELSE 'c' END").expr {
        Expr::If {
            branches,
            otherwise,
        } => assert!(branches.len() == 2 && otherwise.is_some()),
        other => panic!("{other:?}"),
    }
    match *node("{ FIXED [region], [state] : SUM([sales]) }").expr {
        Expr::Lod { kind, dims, .. } => assert!(kind == "fixed" && dims.len() == 2),
        other => panic!("{other:?}"),
    }
    assert!(matches!(&*node("{SUM([sales])}").expr, Expr::Lod { kind, .. } if kind == "table"));
    assert!(
        matches!(&*node("{FIXED : SUM([sales])}").expr, Expr::Lod { dims, .. } if dims.is_empty())
    );
    match *node("[region] IN ('East', 'West')").expr {
        Expr::InList { options, .. } => assert_eq!(
            *options[1].expr,
            Expr::Literal {
                kind: "string".into(),
                value: "West".into()
            }
        ),
        other => panic!("{other:?}"),
    }
}

#[test]
fn window_functions_follow_partition_and_addressing() {
    use lakespace_sql::calc::lower::window_sql;
    let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
    let run = node("RUNNING_SUM(SUM([sales]))");
    assert_eq!(
        window_sql(&run, &s(&["`a`"]), &s(&["`p`"]), &s(&["`o`"])).unwrap(),
        "SUM(`a`) OVER (PARTITION BY `p` ORDER BY `o` ROWS BETWEEN UNBOUNDED PRECEDING AND \
         CURRENT ROW)"
    );
    assert_eq!(
        window_sql(&run, &s(&["`a`"]), &[], &[]).unwrap(),
        "SUM(`a`) OVER ()"
    );
    let window = node("WINDOW_AVG(SUM([sales]), -2, 0)");
    assert_eq!(
        window_sql(&window, &s(&["`a`", "-2", "0"]), &[], &s(&["`o`"])).unwrap(),
        "AVG(`a`) OVER (ORDER BY `o` ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)"
    );
    let reversed = node("WINDOW_SUM(SUM([sales]), 1, -1)");
    let error = window_sql(&reversed, &s(&["`a`"]), &[], &s(&["`o`"])).unwrap_err();
    assert!(error.message.contains("first <= last"), "{}", error.message);
    let lookup = node("LOOKUP(SUM([sales]), 2)");
    assert_eq!(
        window_sql(&lookup, &s(&["`a`", "2"]), &[], &s(&["`o`"])).unwrap(),
        "LEAD(`a`, 2) OVER (ORDER BY `o`)"
    );
    assert_eq!(
        window_sql(&lookup, &s(&["`a`", "2"]), &[], &[]).unwrap(),
        "NULL"
    );
    assert_eq!(
        window_sql(
            &node("LOOKUP(SUM([sales]), 0)"),
            &s(&["`a`", "0"]),
            &[],
            &[]
        )
        .unwrap(),
        "`a`"
    );
    assert_eq!(
        window_sql(
            &node("RANK_PERCENTILE(SUM([sales]))"),
            &s(&["`a`"]),
            &s(&["`p`"]),
            &[]
        )
        .unwrap(),
        "PERCENT_RANK() OVER (PARTITION BY `p` ORDER BY `a` ASC)"
    );
    assert_eq!(
        window_sql(&node("LAST()"), &[], &[], &s(&["`o`"])).unwrap(),
        "(COUNT(*) OVER () - ROW_NUMBER() OVER (ORDER BY `o`))"
    );
    assert_eq!(
        window_sql(&node("FIRST()"), &[], &[], &s(&["`o`"])).unwrap(),
        "(1 - ROW_NUMBER() OVER (ORDER BY `o`))"
    );
    assert_eq!(
        window_sql(&node("SIZE()"), &[], &s(&["`p`"]), &[]).unwrap(),
        "COUNT(*) OVER (PARTITION BY `p`)"
    );
    assert_eq!(
        window_sql(&node("INDEX()"), &[], &[], &[]).unwrap(),
        "ROW_NUMBER() OVER ()"
    );
}

#[test]
fn a_table_calculation_needs_a_view() {
    use lakespace_sql::calc::CalcError;
    use lakespace_sql::calc::analyzer::{Checker, Resolver};
    use lakespace_sql::calc::lower::{Host, Lowerer};
    struct Columns;
    impl Host for Columns {
        fn column(&mut self, name: &str) -> Result<String, CalcError> {
            Ok(format!("`{name}`"))
        }
    }
    let tree = node("RUNNING_SUM(SUM([sales]))");
    let mut resolver = Resolver::new(vec![("sales".into(), "number".into())], vec![], vec![]);
    let mut checker = Checker::new(&mut resolver);
    checker.check(&tree).unwrap();
    let types = checker.types;
    let error = Lowerer {
        types: &types,
        host: &mut Columns,
    }
    .sql(&tree)
    .unwrap_err();
    assert!(
        error.message.contains("only available on a view"),
        "{}",
        error.message
    );
}
