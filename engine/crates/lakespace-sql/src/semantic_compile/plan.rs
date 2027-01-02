//! A semantic plan as the app serializes it, and its validation against a model.

use std::collections::BTreeSet;

use serde::Deserialize;
use serde_json::Value;

use super::ir::{FieldKind, Model};

#[derive(Clone, Debug, Deserialize)]
pub struct Filter {
    pub field: String,
    pub operator: String,
    #[serde(default)]
    pub value: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Time {
    pub dimension: String,
    #[serde(default)]
    pub grain: Option<String>,
    #[serde(default)]
    pub range: Option<String>,
    #[serde(default)]
    pub compare: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Order {
    pub field: String,
    #[serde(default = "desc")]
    pub direction: String,
}

fn desc() -> String {
    "desc".to_owned()
}

#[derive(Clone, Debug, Deserialize)]
pub struct Unresolved {
    pub text: String,
    #[serde(default = "yes")]
    pub material: bool,
}

fn yes() -> bool {
    true
}

#[derive(Clone, Debug, Deserialize)]
pub struct Having {
    pub metric: String,
    pub operator: String,
    #[serde(default)]
    pub value: Value,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Transform {
    pub metric: String,
    pub kind: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct TopN {
    pub n: i64,
    pub partition_by: Vec<String>,
    pub metric: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Reading {
    pub text: String,
    pub metric: String,
    #[serde(default)]
    pub alternatives: Vec<String>,
}

/// Plan fields keep their JSON value where the app may send a value of the
/// wrong type: the compiler refuses it with the app's own message.
#[derive(Clone, Debug, Deserialize)]
pub struct Plan {
    #[serde(default)]
    pub metrics: Vec<String>,
    #[serde(default)]
    pub dimensions: Vec<String>,
    #[serde(default)]
    pub filters: Vec<Filter>,
    #[serde(default)]
    pub named_filters: Vec<String>,
    #[serde(default)]
    pub time: Option<Time>,
    #[serde(default)]
    pub order_by: Vec<Order>,
    #[serde(default)]
    pub limit: Option<i64>,
    #[serde(default)]
    pub unresolved_concepts: Vec<Unresolved>,
    #[serde(default)]
    pub having: Vec<Having>,
    #[serde(default)]
    pub transforms: Vec<Transform>,
    #[serde(default)]
    pub top_n_per_group: Option<TopN>,
    #[serde(default = "zero")]
    pub offset: Value,
    #[serde(default)]
    pub calculations: Vec<Value>,
    #[serde(default)]
    pub time_output: Option<String>,
    #[serde(default = "one")]
    pub fiscal_start_month: Value,
    #[serde(default = "zero")]
    pub week_start: Value,
    #[serde(default = "no")]
    pub distinct: Value,
    #[serde(default)]
    pub readings: Vec<Reading>,
    /// Datasets the query must join though no plan member names them: the
    /// datasets a `SEMANTIC_VIEW` WHERE clause reads. Never from a request.
    #[serde(skip)]
    pub(crate) join_datasets: Vec<String>,
}

impl Default for Plan {
    fn default() -> Self {
        Self {
            metrics: vec![],
            dimensions: vec![],
            filters: vec![],
            named_filters: vec![],
            time: None,
            order_by: vec![],
            limit: None,
            unresolved_concepts: vec![],
            having: vec![],
            transforms: vec![],
            top_n_per_group: None,
            offset: zero(),
            calculations: vec![],
            time_output: None,
            fiscal_start_month: one(),
            week_start: zero(),
            distinct: no(),
            readings: vec![],
            join_datasets: vec![],
        }
    }
}

fn zero() -> Value {
    Value::from(0)
}

fn one() -> Value {
    Value::from(1)
}

fn no() -> Value {
    Value::Bool(false)
}

/// A JSON integer (never a boolean or a float), as the app's `type(x) is int`.
pub(crate) fn int(value: &Value) -> Option<i64> {
    value.as_i64().filter(|_| value.is_i64() || value.is_u64())
}

impl Plan {
    pub(crate) fn offset(&self) -> i64 {
        int(&self.offset).unwrap_or(0)
    }

    pub(crate) fn fiscal_start_month(&self) -> i64 {
        int(&self.fiscal_start_month).unwrap_or(1)
    }

    pub(crate) fn week_start(&self) -> i64 {
        int(&self.week_start).unwrap_or(0)
    }

    pub(crate) fn distinct(&self) -> bool {
        self.distinct.as_bool().unwrap_or(false)
    }

    pub(crate) fn grain(&self) -> Option<&str> {
        self.time.as_ref().and_then(|t| t.grain.as_deref())
    }

    pub(crate) fn compare(&self) -> Option<&str> {
        self.time.as_ref().and_then(|t| t.compare.as_deref())
    }
}

pub const TRANSFORM_KINDS: [&str; 3] = ["share_of_total", "running_total", "rank"];
pub const HAVING_OPERATORS: [&str; 6] = ["=", "!=", ">", ">=", "<", "<="];
const FILTER_OPERATORS: [&str; 11] = [
    "=",
    "!=",
    ">",
    ">=",
    "<",
    "<=",
    "IN",
    "NOT IN",
    "LIKE",
    "IS NULL",
    "IS NOT NULL",
];
const COMPARISONS: [&str; 7] = [
    "none",
    "previous_period",
    "year_over_year",
    "quarter_over_quarter",
    "month_over_month",
    "week_over_week",
    "custom",
];

/// Python's `repr` of a string, as the app's messages quote names.
pub(crate) fn repr(value: &str) -> String {
    if value.contains('\'') && !value.contains('"') {
        format!("\"{value}\"")
    } else {
        let mut out = String::from("'");
        for c in value.chars() {
            match c {
                '\\' => out.push_str("\\\\"),
                '\'' => out.push_str("\\'"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                c => out.push(c),
            }
        }
        out.push('\'');
        out
    }
}

/// Every reason the plan does not fit the model, in the app's words.
pub fn validate(model: &Model, plan: &Plan) -> Vec<String> {
    let mut errors = vec![];
    match plan.distinct.as_bool() {
        None => errors.push("distinct must be a boolean.".to_owned()),
        Some(true)
            if plan.dimensions.is_empty()
                || !plan.metrics.is_empty()
                || !plan.calculations.is_empty()
                || !plan.transforms.is_empty()
                || !plan.having.is_empty()
                || plan.top_n_per_group.is_some() =>
        {
            errors.push("distinct requires a dimension-only projection.".to_owned());
        }
        Some(_) => {}
    }
    let unresolved: Vec<&str> = plan
        .unresolved_concepts
        .iter()
        .filter(|c| c.material)
        .map(|c| c.text.as_str())
        .collect();
    if !unresolved.is_empty() {
        errors.push(format!(
            "Unresolved material concepts: {}",
            unresolved.join(", ")
        ));
    }
    for name in &plan.metrics {
        if model.metric(name).is_none() {
            errors.push(format!("Unknown metric {}.", repr(name)));
        }
    }
    for name in &plan.dimensions {
        if model
            .field(name)
            .is_none_or(|f| f.kind != FieldKind::Dimension)
        {
            errors.push(format!("Unknown dimension {}.", repr(name)));
        }
    }
    for reading in &plan.readings {
        if !plan.metrics.contains(&reading.metric) {
            errors.push(format!(
                "The reading of {} names {}, which is not a selected metric.",
                repr(&reading.text),
                repr(&reading.metric)
            ));
        }
        for name in &reading.alternatives {
            if model.metric(name).is_none() {
                errors.push(format!("Unknown alternative metric {}.", repr(name)));
            }
        }
    }
    for item in &plan.filters {
        if model.field(&item.field).is_none() {
            errors.push(format!("Unknown filter field {}.", repr(&item.field)));
        }
        if !FILTER_OPERATORS.contains(&item.operator.as_str()) {
            errors.push(format!(
                "Unsupported filter operator {}.",
                repr(&item.operator)
            ));
        }
    }
    for name in &plan.named_filters {
        if model.named_filter(name).is_none() {
            errors.push(format!("Unknown named filter {}.", repr(name)));
        }
    }
    if let Some(time) = &plan.time {
        if model.field(&time.dimension).is_none() {
            errors.push(format!("Unknown time dimension {}.", repr(&time.dimension)));
        }
        if let Some(compare) = time.compare.as_deref().filter(|c| !c.is_empty())
            && !COMPARISONS.contains(&compare)
        {
            errors.push(format!("Unsupported time comparison {}.", repr(compare)));
        }
    }
    let selected: BTreeSet<&str> = plan.metrics.iter().map(String::as_str).collect();
    for condition in &plan.having {
        if !selected.contains(condition.metric.as_str()) {
            errors.push(format!(
                "having uses {}, which is not a selected metric.",
                repr(&condition.metric)
            ));
        }
        if !HAVING_OPERATORS.contains(&condition.operator.as_str()) {
            errors.push(format!(
                "Unsupported having operator {}.",
                repr(&condition.operator)
            ));
        }
        if !condition.value.is_number() {
            errors.push("having compares a metric with a number.".to_owned());
        }
    }
    for transform in &plan.transforms {
        if !selected.contains(transform.metric.as_str()) {
            errors.push(format!(
                "Transform uses {}, which is not a selected metric.",
                repr(&transform.metric)
            ));
        }
        if !TRANSFORM_KINDS.contains(&transform.kind.as_str()) {
            errors.push(format!("Unsupported transform {}.", repr(&transform.kind)));
        }
        if transform.kind == "running_total" && plan.grain().is_none_or(str::is_empty) {
            errors.push("running_total needs a time grain to order by.".to_owned());
        }
    }
    if let Some(top) = &plan.top_n_per_group {
        if !selected.contains(top.metric.as_str()) {
            errors.push("top_n_per_group ranks by a metric that is not selected.".to_owned());
        }
        let partition: BTreeSet<&str> = top.partition_by.iter().map(String::as_str).collect();
        let dimensions: BTreeSet<&str> = plan.dimensions.iter().map(String::as_str).collect();
        if top.partition_by.is_empty()
            || !(partition.is_subset(&dimensions) && partition.len() < dimensions.len())
        {
            errors.push(
                "top_n_per_group partitions by some, but not all, selected dimensions.".to_owned(),
            );
        }
    }
    errors
}
