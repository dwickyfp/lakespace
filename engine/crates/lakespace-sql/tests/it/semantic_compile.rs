//! The engine's semantic compiler: the SQL a plan compiles to, and the
//! rules that refuse a plan (fan-out, additivity, facts without a shared key).

use lakespace_sql::semantic_compile::{ErrorKind, Request, compile, validate};
use serde_json::{Value, json};

fn model() -> Value {
    json!({
        "fingerprint": "f".repeat(64),
        "datasets": [
            {"name": "orders", "source": "analytics.sales.orders", "fields": [
                {"name": "order_id", "dataset": "orders", "expression": "order_id", "kind": "dimension"},
                {"name": "region_id", "dataset": "orders", "expression": "region_id", "kind": "dimension"},
                {"name": "order_date", "dataset": "orders", "expression": "order_date", "kind": "dimension", "is_time": true},
                {"name": "amount", "dataset": "orders", "expression": "amount", "kind": "fact"}
            ]},
            {"name": "regions", "source": "analytics.sales.regions", "fields": [
                {"name": "region_id", "dataset": "regions", "expression": "region_id", "kind": "dimension"},
                {"name": "region", "dataset": "regions", "expression": "region", "kind": "dimension"},
                {"name": "population", "dataset": "regions", "expression": "population", "kind": "fact"}
            ]}
        ],
        "metrics": [
            {"name": "total_revenue", "expression": "SUM(amount)", "base_dataset": "orders", "additivity": "additive"},
            {"name": "order_count", "expression": "COUNT(order_id)", "base_dataset": "orders", "additivity": "additive"},
            {"name": "average_order", "expression": "total_revenue / order_count", "base_dataset": "orders",
             "additivity": "additive", "dependencies": ["total_revenue", "order_count"]},
            {"name": "population", "expression": "SUM(population)", "base_dataset": "regions", "additivity": "additive"},
            {"name": "buyers", "expression": "COUNT(DISTINCT order_id)", "base_dataset": "orders",
             "additivity": "non_additive"}
        ],
        "relationships": [
            {"name": "orders_region", "from_dataset": "orders", "to_dataset": "regions",
             "from_columns": ["region_id"], "to_columns": ["region_id"], "cardinality": "many_to_one"}
        ]
    })
}

fn request(plan: Value) -> Request {
    serde_json::from_value(json!({"model": model(), "plan": plan})).expect("request")
}

#[test]
fn a_metric_by_a_joined_dimension_groups_through_the_declared_relationship() {
    let compiled = compile(&request(json!({
        "metrics": ["total_revenue"], "dimensions": ["region"], "limit": 5
    })))
    .expect("compiles");
    assert_eq!(
        compiled.sql,
        "SELECT\n  `regions`.`region` AS `region`,\n  SUM(`orders`.`amount`) AS `total_revenue`\n\
         FROM `analytics`.`sales`.`orders` AS `orders`\n\
         LEFT JOIN `analytics`.`sales`.`regions` AS `regions` ON `orders`.`region_id` = `regions`.`region_id`\n\
         GROUP BY `regions`.`region`\nORDER BY `total_revenue` DESC\nLIMIT 5"
    );
    assert_eq!(compiled.relationship_path, ["orders_region"]);
}

#[test]
fn a_derived_metric_guards_its_divisor() {
    let compiled = compile(&request(json!({"metrics": ["average_order"]}))).expect("compiles");
    assert!(
        compiled.sql.contains(
            "((SUM(`orders`.`amount`)) / NULLIF((COUNT(`orders`.`order_id`)), 0)) AS `average_order`"
        ),
        "{}",
        compiled.sql
    );
}

#[test]
fn metrics_of_two_facts_are_aggregated_apart_then_joined_on_the_shared_key() {
    let compiled = compile(&request(json!({
        "metrics": ["total_revenue", "population"], "dimensions": ["region"]
    })))
    .expect("compiles");
    assert!(compiled.sql.starts_with("WITH f0 AS ("), "{}", compiled.sql);
    assert!(
        compiled
            .sql
            .contains("FULL OUTER JOIN f1 ON f0.`region` <=> f1.`region`"),
        "{}",
        compiled.sql
    );
}

#[test]
fn a_one_to_many_path_from_the_metric_is_refused_as_fanout() {
    let error = compile(&request(json!({
        "metrics": ["population"], "dimensions": ["orders.order_id"]
    })))
    .expect_err("fans out");
    assert_eq!(error.kind, ErrorKind::Fanout);
    assert_eq!(
        error.message,
        "Metric grain would fan out across relationship 'orders_region'."
    );
}

#[test]
fn a_non_additive_metric_refuses_dimensions_it_does_not_allow() {
    let error = compile(&request(
        json!({"metrics": ["buyers"], "dimensions": ["region"]}),
    ))
    .expect_err("non-additive");
    assert_eq!(error.kind, ErrorKind::Additivity);
    assert_eq!(
        error.message,
        "Metric 'buyers' is non-additive for the requested dimensions."
    );
}

#[test]
fn a_time_grain_and_range_become_a_truncation_and_half_open_bounds() {
    let compiled = compile(&request(json!({
        "metrics": ["total_revenue"],
        "time": {"dimension": "order_date", "grain": "month", "range": "2026-Q1"}
    })))
    .expect("compiles");
    assert!(
        compiled
            .sql
            .contains("DATE_TRUNC('month', `orders`.`order_date`) AS `order_date`"),
        "{}",
        compiled.sql
    );
    assert!(
        compiled.sql.contains(
            "WHERE `orders`.`order_date` >= '2026-01-01'\n  AND `orders`.`order_date` < '2026-04-01'"
        ),
        "{}",
        compiled.sql
    );
}

#[test]
fn a_comparison_keeps_both_periods_and_labels_them() {
    let compiled = compile(&request(json!({
        "metrics": ["total_revenue"],
        "time": {"dimension": "order_date", "range": "2026-03", "compare": "month_over_month"}
    })))
    .expect("compiles");
    assert!(
        compiled.sql.contains(
            "CASE WHEN `orders`.`order_date` >= '2026-03-01' THEN 'current_period' ELSE 'previous_period' END AS `comparison_period`"
        ),
        "{}",
        compiled.sql
    );
    assert!(compiled.sql.contains("'2026-02-01'"), "{}", compiled.sql);
}

#[test]
fn a_typed_calculation_wraps_the_aggregate() {
    let compiled = compile(&request(json!({
        "metrics": ["total_revenue", "order_count"],
        "calculations": [{"name": "per_order", "expression": {"op": "divide", "args": [
            {"op": "field", "field": "total_revenue"}, {"op": "field", "field": "order_count"}]}}]
    })))
    .expect("compiles");
    assert!(
        compiled.sql.starts_with(
            "SELECT q.*, (q.`total_revenue` / NULLIF(q.`order_count`, 0)) AS `per_order` FROM ("
        ),
        "{}",
        compiled.sql
    );
}

#[test]
fn validation_lists_every_reason_in_the_apps_words() {
    let request = request(json!({
        "metrics": ["missing"], "dimensions": ["amount"],
        "having": [{"metric": "other", "operator": "~", "value": "x"}]
    }));
    assert_eq!(
        validate(&request.model, &request.plan),
        [
            "Unknown metric 'missing'.",
            "Unknown dimension 'amount'.",
            "having uses 'other', which is not a selected metric.",
            "Unsupported having operator '~'.",
            "having compares a metric with a number.",
        ]
    );
}

#[test]
fn an_unsupported_range_names_the_grammar() {
    let error = compile(&request(json!({
        "metrics": ["total_revenue"], "time": {"dimension": "order_date", "range": "someday"}
    })))
    .expect_err("range");
    assert!(
        error
            .message
            .starts_with("Unsupported time range 'someday'. time.range grammar:"),
        "{}",
        error.message
    );
}

fn time(range: &str, compare: &str) -> lakespace_sql::semantic_compile::plan::Time {
    serde_json::from_value(json!({"dimension": "d", "range": range, "compare": compare}))
        .expect("time")
}

#[test]
fn a_day_pinned_across_a_dst_change_keeps_calendar_boundaries() {
    use lakespace_sql::semantic_compile::time::pin;
    let pinned = pin(
        "previous_day",
        None,
        "2026-03-30T12:00:00+02:00",
        "Europe/Berlin",
        1,
        0,
    )
    .expect("pinned");
    assert_eq!(pinned["current"]["start"], "2026-03-29T00:00:00+01:00");
    assert_eq!(pinned["current"]["end"], "2026-03-30T00:00:00+02:00");
    let comparison = pin(
        "previous_day",
        Some("previous_period"),
        "2026-03-30T12:00:00+02:00",
        "Europe/Berlin",
        1,
        0,
    )
    .expect("pinned");
    assert_eq!(comparison["warnings"], json!(["dst_duration_difference"]));
}

#[test]
fn a_pinned_range_needs_a_named_timezone() {
    use lakespace_sql::semantic_compile::time::pin;
    let refused = pin(
        "current_day",
        None,
        "2026-03-30T12:00:00+02:00",
        "Mars/Base",
        1,
        0,
    );
    assert!(refused.is_err());
}

#[test]
fn two_whole_months_compared_month_over_month_are_those_two_months() {
    use lakespace_sql::semantic_compile::time::harmonize;
    let shaped = harmonize(&time("2025-06-01..2025-07-31", "month_over_month"));
    assert_eq!(shaped.grain.as_deref(), Some("month"));
    assert_eq!(shaped.compare, None);
    let one = harmonize(&time("2025-07-01..2025-07-31", "month_over_month"));
    assert_eq!(one.range.as_deref(), Some("2025-07"));
    assert_eq!(one.compare.as_deref(), Some("month_over_month"));
    let weeks = harmonize(&time("last_8_weeks", "week_over_week"));
    assert_eq!(weeks.grain.as_deref(), Some("week"));
    assert_eq!(weeks.compare, None);
}

/// orders reaches regions directly and through stores: two totals.
fn diamond(preferred: bool) -> Request {
    let mut model = model();
    model["datasets"].as_array_mut().unwrap().push(json!(
        {"name": "stores", "source": "analytics.sales.stores", "fields": [
            {"name": "store_id", "dataset": "stores", "expression": "store_id", "kind": "dimension"},
            {"name": "region_id", "dataset": "stores", "expression": "region_id", "kind": "dimension"}
        ]}
    ));
    model["datasets"][0]["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!(
            {"name": "store_id", "dataset": "orders", "expression": "store_id", "kind": "dimension"}
        ));
    let relationships = model["relationships"].as_array_mut().unwrap();
    relationships.push(json!({"name": "orders_store", "from_dataset": "orders",
        "to_dataset": "stores", "from_columns": ["store_id"], "to_columns": ["store_id"],
        "cardinality": "many_to_one", "preferred": preferred}));
    relationships.push(json!({"name": "store_region", "from_dataset": "regions",
        "to_dataset": "stores", "from_columns": ["region_id"], "to_columns": ["region_id"],
        "cardinality": "one_to_many", "preferred": preferred}));
    serde_json::from_value(json!({"model": model,
        "plan": {"metrics": ["total_revenue"], "dimensions": ["region"]}}))
    .expect("request")
}

#[test]
fn two_safe_paths_of_different_lengths_are_ambiguous_until_the_model_picks_one() {
    let error = compile(&diamond(false)).unwrap_err();
    assert_eq!(error.kind, ErrorKind::Plan);
    assert!(
        error.message.starts_with("More than one relationship path"),
        "{}",
        error.message
    );
    let compiled = compile(&diamond(true)).expect("the preferred path compiles");
    assert_eq!(compiled.relationship_path, ["orders_store", "store_region"]);
}

#[test]
fn a_dimension_only_plan_starts_where_one_path_reaches_every_dataset() {
    let compiled = compile(&request(json!({
        "dimensions": ["region", "order_id"], "distinct": true
    })))
    .expect("compiles");
    assert!(
        compiled
            .sql
            .contains("FROM `analytics`.`sales`.`orders` AS `orders`"),
        "{}",
        compiled.sql
    );
}
