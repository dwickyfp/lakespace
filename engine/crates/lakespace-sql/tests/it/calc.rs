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
