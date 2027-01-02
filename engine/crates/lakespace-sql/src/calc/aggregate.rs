//! Plan one governed aggregate SELECT over a dataset's authorized source query.
//!
//! Only catalog-bound column names become identifiers, and they are always
//! quoted. Every filter operand is a typed parameter slot: values never enter
//! the SQL text. The app sends the dataset's fields and the chart's query; the
//! answer is the SQL, its columns and the parameter slots to bind.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Datelike, Duration, FixedOffset, NaiveDate, NaiveTime};
use chrono_tz::Tz;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{Calculations, Constant, Field, Formula, QueryError};
use crate::semantic_compile::time::zoned;

type Planned<T> = Result<T, QueryError>;

fn refuse<T>(message: &str) -> Planned<T> {
    Err(QueryError(message.to_owned()))
}

const NUMERIC: &[&str] = &["integer", "decimal", "float"];
const TEMPORAL: &[&str] = &["date", "timestamp"];

fn compare(op: &str) -> Option<&'static str> {
    Some(match op {
        "eq" => "=",
        "neq" => "<>",
        "lt" => "<",
        "lte" => "<=",
        "gt" => ">",
        "gte" => ">=",
        _ => return None,
    })
}

/// One dataset field as the query planner reads it.
#[derive(Clone, Debug, Deserialize)]
pub struct DatasetField {
    pub field_id: String,
    pub name: String,
    pub source_column: String,
    pub logical_type: String,
    #[serde(default)]
    pub physical_type: String,
    #[serde(default)]
    pub timezone: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Dimension {
    pub field_id: String,
    #[serde(default)]
    pub date_grain: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Measure {
    #[serde(default)]
    pub field_id: Option<String>,
    pub aggregation: String,
}

#[derive(Debug, Deserialize)]
pub struct Sort {
    pub column: String,
    #[serde(default = "ascending")]
    pub direction: String,
}

fn ascending() -> String {
    "asc".into()
}

#[derive(Debug, Deserialize)]
pub struct Binding {
    pub field_id: String,
    pub dataset_id: String,
    pub dataset_revision: i64,
}

#[derive(Debug, Deserialize)]
pub struct Scalar {
    #[serde(rename = "type")]
    pub kind: String,
    /// Text for most kinds, a number for floats and a boolean for booleans.
    pub value: Value,
}

#[derive(Debug, Deserialize)]
pub struct RelativeWindow {
    pub unit: String,
    #[serde(default = "one")]
    pub count: i64,
    #[serde(default = "rolling")]
    pub mode: String,
    #[serde(default = "utc")]
    pub timezone: String,
    #[serde(default = "iso_week")]
    pub week_start: String,
    #[serde(default = "january")]
    pub fiscal_start_month: u32,
}

fn one() -> i64 {
    1
}
fn rolling() -> String {
    "rolling".into()
}
fn utc() -> String {
    "UTC".into()
}
fn iso_week() -> String {
    "iso".into()
}
fn january() -> u32 {
    1
}

#[derive(Debug, Deserialize)]
pub struct Predicate {
    pub field: Binding,
    pub op: String,
    #[serde(default)]
    pub values: Vec<Scalar>,
    #[serde(default)]
    pub relative: Option<RelativeWindow>,
    #[serde(default = "row")]
    pub stage: String,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum Expression {
    Predicate(Box<Predicate>),
    And { children: Vec<Expression> },
    Or { children: Vec<Expression> },
    Not { child: Box<Expression> },
}

fn row() -> String {
    "row".into()
}

#[derive(Debug, Deserialize)]
pub struct FilterTree {
    pub expression: Expression,
}

#[derive(Debug, Deserialize)]
pub struct Query {
    pub revision: i64,
    #[serde(default)]
    pub dimensions: Vec<Dimension>,
    #[serde(default)]
    pub measures: Vec<Measure>,
    #[serde(default)]
    pub filters: Option<FilterTree>,
    #[serde(default)]
    pub sort: Vec<Sort>,
    pub limit: i64,
    #[serde(default)]
    pub offset: i64,
}

/// The calculated fields and what-if values a dashboard's query may use.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub fields: Vec<Field>,
    #[serde(default)]
    pub calculations: Vec<Formula>,
    #[serde(default)]
    pub constants: Vec<Constant>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub inner_sql: String,
    pub fields: Vec<DatasetField>,
    pub query: Query,
    pub dataset_id: String,
    #[serde(default)]
    pub reserved_parameters: Vec<String>,
    /// The planning clock, RFC 3339 with an offset.
    pub now: String,
    /// `backtick` or `double`: how dataset identifiers are quoted.
    #[serde(default = "backtick")]
    pub quote: String,
    #[serde(default)]
    pub calculations: Option<Scope>,
}

fn backtick() -> String {
    "backtick".into()
}

fn quote_with(style: &str, value: &str) -> Planned<String> {
    if value.is_empty() || value.contains('\0') {
        return refuse("Invalid catalog identifier");
    }
    Ok(if style == "double" {
        format!("\"{}\"", value.replace('"', "\"\""))
    } else {
        format!("`{}`", value.replace('`', "``"))
    })
}

fn decimal_type(field: &DatasetField) -> (i64, i64) {
    let text = field.physical_type.to_lowercase();
    if let Some((_, rest)) = text.split_once('(') {
        let parts: Vec<&str> = rest.trim_end_matches(')').split(',').collect();
        if let [p, s] = parts.as_slice()
            && let (Ok(p), Ok(s)) = (p.trim().parse::<i64>(), s.trim().parse::<i64>())
        {
            return (p, s);
        }
    }
    (38, 9)
}

fn measure_sql(
    field: Option<&DatasetField>,
    aggregation: &str,
    quote: &str,
) -> Planned<(String, String)> {
    let Some(field) = field else {
        return Ok(("COUNT(*)".into(), "integer".into()));
    };
    let column = quote_with(quote, &field.source_column)?;
    let kind = field.logical_type.as_str();
    if aggregation == "count" {
        return Ok((format!("COUNT({column})"), "integer".into()));
    }
    if aggregation == "count_distinct" {
        return Ok((format!("COUNT(DISTINCT {column})"), "integer".into()));
    }
    if aggregation == "min" || aggregation == "max" {
        if !NUMERIC.contains(&kind) && !TEMPORAL.contains(&kind) && kind != "string" {
            return refuse("This field cannot be ordered");
        }
        return Ok((
            format!("{}({column})", aggregation.to_uppercase()),
            kind.into(),
        ));
    }
    if !NUMERIC.contains(&kind) {
        return refuse("Sum and average require a numeric field");
    }
    let upper = aggregation.to_uppercase();
    if kind == "float" {
        return Ok((format!("CAST({upper}({column}) AS DOUBLE)"), "float".into()));
    }
    let scale = if kind == "decimal" {
        decimal_type(field).1
    } else {
        0
    };
    if aggregation == "sum" {
        // Widen before summing so integer totals cannot overflow BIGINT silently.
        return Ok((
            format!("CAST(SUM(CAST({column} AS DECIMAL(38,{scale}))) AS DECIMAL(38,{scale}))"),
            "decimal".into(),
        ));
    }
    let average = format!("AVG(CAST({column} AS DECIMAL(38,{scale})))");
    Ok((
        format!("CAST({average} AS DECIMAL(38,{}))", scale.max(6)),
        "decimal".into(),
    ))
}

fn dimension_sql(field: &DatasetField, grain: Option<&str>, quote: &str) -> Planned<String> {
    let column = quote_with(quote, &field.source_column)?;
    let Some(grain) = grain else {
        return Ok(column);
    };
    if !TEMPORAL.contains(&field.logical_type.as_str()) {
        return refuse("A date grain requires a date or timestamp field");
    }
    let truncated = format!("date_trunc('{grain}', {column})");
    Ok(if field.logical_type == "date" {
        format!("CAST({truncated} AS DATE)")
    } else {
        truncated
    })
}

fn shift_months(day: NaiveDate, months: i64) -> NaiveDate {
    let index = i64::from(day.year()) * 12 + i64::from(day.month0()) + months;
    let (year, month0) = (index.div_euclid(12), index.rem_euclid(12));
    let first = NaiveDate::from_ymd_opt(year as i32, month0 as u32 + 1, 1).expect("month");
    let last = first
        .checked_add_months(chrono::Months::new(1))
        .and_then(|d| d.pred_opt())
        .map_or(28, |d| d.day());
    NaiveDate::from_ymd_opt(year as i32, month0 as u32 + 1, day.day().min(last)).expect("day")
}

fn unit_months(unit: &str) -> i64 {
    match unit {
        "month" => 1,
        "quarter" => 3,
        _ => 12,
    }
}

fn unit_start(day: NaiveDate, window: &RelativeWindow) -> NaiveDate {
    match window.unit.as_str() {
        "day" => day,
        "week" => {
            let monday = i64::from(day.weekday().num_days_from_monday());
            let offset = if window.week_start == "iso" {
                monday
            } else {
                (monday + 1) % 7
            };
            day - Duration::days(offset)
        }
        unit => {
            let months = unit_months(unit);
            let shifted =
                (i64::from(day.month()) - i64::from(window.fiscal_start_month)).rem_euclid(12);
            let first = NaiveDate::from_ymd_opt(day.year(), day.month(), 1).expect("first");
            shift_months(first, -(shifted % months))
        }
    }
}

fn advance(start: NaiveDate, window: &RelativeWindow, count: i64) -> NaiveDate {
    match window.unit.as_str() {
        "day" => start + Duration::days(count),
        "week" => start + Duration::weeks(count),
        unit => shift_months(start, count * unit_months(unit)),
    }
}

fn zone(name: &str) -> Planned<Tz> {
    name.parse::<Tz>()
        .map_err(|_| QueryError("Unknown time zone".into()))
}

/// Half-open local calendar bounds `[start, end)` for a relative window.
pub fn relative_bounds(
    window: &RelativeWindow,
    now: DateTime<FixedOffset>,
) -> Planned<(NaiveDate, NaiveDate)> {
    let today = now.with_timezone(&zone(&window.timezone)?).date_naive();
    let current = unit_start(today, window);
    let tomorrow = today + Duration::days(1);
    Ok(match window.mode.as_str() {
        "previous" => (advance(current, window, -window.count), current),
        "to_date" => (current, tomorrow),
        // Rolling: the current partial unit plus count-1 complete units before it.
        _ => (advance(current, window, -(window.count - 1)), tomorrow),
    })
}

fn midnight(day: NaiveDate, zone_name: &str) -> Planned<String> {
    let at = zoned(zone(zone_name)?, day.and_time(NaiveTime::MIN));
    Ok(at.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, false))
}

/// A filter operand: its parameter kind, the value to bind, precision and scale.
struct Operand {
    kind: &'static str,
    value: Value,
    precision: Option<i64>,
    scale: Option<i64>,
}

/// The digits and scale of a decimal's text, as a decimal of that text has them.
fn decimal_shape(text: &str) -> Option<(usize, i64)> {
    let body = text.trim_start_matches(['-', '+']);
    let (mantissa, exponent) = match body.find(['e', 'E']) {
        Some(at) => (&body[..at], body[at + 1..].parse::<i64>().ok()?),
        None => (body, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if !(whole.chars().chain(fraction.chars())).all(|c| c.is_ascii_digit())
        || whole.is_empty() && fraction.is_empty()
    {
        return None;
    }
    let digits = format!("{whole}{fraction}");
    let digits = digits.trim_start_matches('0');
    let exponent = exponent - fraction.len() as i64;
    Some((digits.len().max(1), (-exponent).max(0)))
}

/// The value's text: a float as Python writes it (`repr`), so its digits and
/// scale are those the app's decimal of it has.
fn raw_text(value: &Value) -> Planned<String> {
    match value {
        Value::String(s) => Ok(s.clone()),
        Value::Bool(b) => Ok(b.to_string()),
        Value::Number(n) => Ok(match n.as_i64() {
            Some(i) if !n.is_f64() => i.to_string(),
            _ => crate::semantic_compile::compile::python_float(n.as_f64().unwrap_or(f64::NAN)),
        }),
        _ => refuse("Unsupported filter value"),
    }
}

fn operand(value: &Scalar) -> Planned<Operand> {
    let text = raw_text(&value.value)?;
    Ok(match value.kind.as_str() {
        "string" => Operand {
            kind: "string",
            value: json!(text),
            precision: None,
            scale: None,
        },
        "boolean" => Operand {
            kind: "boolean",
            value: json!(text == "true"),
            precision: None,
            scale: None,
        },
        "integer" => Operand {
            kind: "integer",
            value: json!(text),
            precision: None,
            scale: None,
        },
        "decimal" | "float" => {
            let Some((digits, scale)) = decimal_shape(&text) else {
                return refuse("Filter numbers must be finite");
            };
            if scale > 37 || digits > 38 {
                return refuse("Filter number exceeds 38 digits");
            }
            Operand {
                kind: "decimal",
                value: json!(text),
                precision: Some(38),
                scale: Some(scale),
            }
        }
        "date" => Operand {
            kind: "date",
            value: json!(text),
            precision: None,
            scale: None,
        },
        "timestamp" => Operand {
            kind: "timestamp",
            value: json!(text),
            precision: None,
            scale: None,
        },
        _ => return refuse("Unsupported filter value"),
    })
}

fn compatible(field: &DatasetField, kind: &str) -> bool {
    let logical = field.logical_type.as_str();
    if NUMERIC.contains(&logical) {
        return kind == "integer" || kind == "decimal";
    }
    if logical == "timestamp" {
        return kind == "timestamp" || kind == "date";
    }
    logical == kind
}

fn stages(node: &Expression, out: &mut BTreeSet<String>) {
    match node {
        Expression::And { children } | Expression::Or { children } => {
            children.iter().for_each(|c| stages(c, out))
        }
        Expression::Not { child } => stages(child, out),
        Expression::Predicate(p) => {
            out.insert(p.stage.clone());
        }
    }
}

fn stage_set(node: &Expression) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    stages(node, &mut out);
    out
}

const MIXED: &str = "A filter on totals cannot be combined with a row filter by OR or NOT";

/// The row part (WHERE) and the aggregate part (HAVING) of a filter tree.
fn split_stages(expression: &Expression) -> Planned<(Vec<&Expression>, Vec<&Expression>)> {
    let found = stage_set(expression);
    if found.contains("post_aggregate") {
        return refuse("Filters on calculated results are not supported in dataset queries");
    }
    let only = |s: &str| found.len() == 1 && found.contains(s);
    if only("row") {
        return Ok((vec![expression], vec![]));
    }
    if only("aggregate") {
        return Ok((vec![], vec![expression]));
    }
    let Expression::And { children } = expression else {
        return refuse(MIXED);
    };
    let (mut rows, mut totals) = (vec![], vec![]);
    for child in children {
        let kinds = stage_set(child);
        if kinds.len() == 1 && kinds.contains("row") {
            rows.push(child);
        } else if kinds.len() == 1 && kinds.contains("aggregate") {
            totals.push(child);
        } else {
            return refuse(MIXED);
        }
    }
    Ok((rows, totals))
}

struct Slot {
    name: String,
    kind: String,
    multiple: bool,
    precision: Option<i64>,
    scale: Option<i64>,
    value: Value,
}

struct Filters<'a> {
    fields: &'a BTreeMap<String, &'a DatasetField>,
    dataset_id: &'a str,
    revision: i64,
    reserved: BTreeSet<String>,
    counter: usize,
    now: DateTime<FixedOffset>,
    /// field_id -> (aggregate SQL, its output type) for each measure in the query.
    measures: &'a BTreeMap<String, Vec<(String, String)>>,
    quote: &'a str,
    slots: Vec<Slot>,
}

impl Filters<'_> {
    fn bind(
        &mut self,
        kind: &str,
        value: Value,
        precision: Option<i64>,
        scale: Option<i64>,
        multiple: bool,
    ) -> String {
        let mut name = format!("lakespace_q{}", self.counter);
        while self.reserved.contains(&name) {
            name.push('_');
        }
        self.counter += 1;
        self.reserved.insert(name.clone());
        self.slots.push(Slot {
            name: name.clone(),
            kind: kind.into(),
            multiple,
            precision,
            scale,
            value,
        });
        format!(":{name}")
    }

    fn value(&mut self, target: &DatasetField, value: &Scalar) -> Planned<String> {
        let mut o = operand(value)?;
        if !compatible(target, o.kind) {
            return refuse("Filter value type does not match its field");
        }
        if o.kind == "date" && target.logical_type == "timestamp" {
            let day = NaiveDate::parse_from_str(o.value.as_str().unwrap_or(""), "%Y-%m-%d")
                .map_err(|_| QueryError("Unsupported filter value".into()))?;
            o.value = json!(midnight(day, target.timezone.as_deref().unwrap_or("UTC"))?);
            o.kind = "timestamp";
        }
        Ok(self.bind(o.kind, o.value, o.precision, o.scale, false))
    }

    fn compile(&mut self, node: &Expression) -> Planned<String> {
        match node {
            Expression::And { children } | Expression::Or { children } => {
                let joiner = if matches!(node, Expression::And { .. }) {
                    " AND "
                } else {
                    " OR "
                };
                let parts = children
                    .iter()
                    .map(|c| self.compile(c))
                    .collect::<Planned<Vec<_>>>()?;
                Ok(format!("({})", parts.join(joiner)))
            }
            Expression::Not { child } => Ok(format!("(NOT {})", self.compile(child)?)),
            Expression::Predicate(p) => {
                self.predicate(&p.field, &p.op, &p.values, p.relative.as_ref(), &p.stage)
            }
        }
    }

    fn predicate(
        &mut self,
        binding: &Binding,
        op: &str,
        values: &[Scalar],
        relative: Option<&RelativeWindow>,
        stage: &str,
    ) -> Planned<String> {
        if stage != "row" && stage != "aggregate" {
            return refuse("Only row and total filters are supported in dataset queries");
        }
        if binding.dataset_id != self.dataset_id || binding.dataset_revision != self.revision {
            return refuse("Filter field belongs to another dataset revision");
        }
        let Some(&source) = self.fields.get(&binding.field_id) else {
            return refuse("Filter references an unknown field");
        };
        let mut target = source.clone();
        let mut column = quote_with(self.quote, &target.source_column)?;
        if stage == "aggregate" {
            // A filter on a total compares the measure as the chart computes it.
            let found = self
                .measures
                .get(&binding.field_id)
                .cloned()
                .unwrap_or_default();
            if found.is_empty() {
                return refuse("A filter on totals must use a measure shown in the query");
            }
            if found.len() > 1 {
                return refuse(
                    "This field is shown with more than one aggregation; filter one of them",
                );
            }
            let (expression, logical) = found[0].clone();
            column = expression;
            target.logical_type = logical;
            if !NUMERIC.contains(&target.logical_type.as_str()) {
                return refuse("Only numeric totals can be filtered");
            }
            if compare(op).is_none() && !matches!(op, "between" | "is_null" | "is_not_null") {
                return refuse("Totals can be compared, ranged or checked for no value");
            }
        }
        if op == "is_null" {
            return Ok(format!("({column} IS NULL)"));
        }
        if op == "is_not_null" {
            return Ok(format!("({column} IS NOT NULL)"));
        }
        if let Some(sql) = compare(op) {
            let value = values
                .first()
                .ok_or_else(|| QueryError("Incorrect number of filter operands".into()))?;
            return Ok(format!("({column} {sql} {})", self.value(&target, value)?));
        }
        match op {
            "between" => {
                let [low, high] = values else {
                    return refuse("Incorrect number of filter operands");
                };
                let low = self.value(&target, low)?;
                let high = self.value(&target, high)?;
                Ok(format!("({column} BETWEEN {low} AND {high})"))
            }
            "in" | "not_in" => {
                let converted = values.iter().map(operand).collect::<Planned<Vec<_>>>()?;
                let kinds: BTreeSet<&str> = converted.iter().map(|o| o.kind).collect();
                if kinds.len() != 1
                    || !compatible(&target, kinds.iter().next().copied().unwrap_or(""))
                {
                    return refuse("Filter value type does not match its field");
                }
                let kind = converted[0].kind;
                if kind == "date" && target.logical_type == "timestamp" {
                    return refuse("Timestamp members require timestamp values");
                }
                let mut precision = converted
                    .iter()
                    .map(|o| o.precision.unwrap_or(0))
                    .max()
                    .filter(|p| *p != 0);
                let scale = (kind == "decimal").then(|| {
                    converted
                        .iter()
                        .map(|o| o.scale.unwrap_or(0))
                        .max()
                        .unwrap_or(0)
                });
                if kind == "decimal" {
                    precision = Some(38);
                }
                let members: Vec<Value> = converted.into_iter().map(|o| o.value).collect();
                let slot = self.bind(kind, Value::Array(members), precision, scale, true);
                let negated = if op == "not_in" { "NOT IN" } else { "IN" };
                Ok(format!("({column} {negated} ({slot}))"))
            }
            "like_literal" => {
                if target.logical_type != "string" {
                    return refuse("Text matching requires a text field");
                }
                let raw = values
                    .first()
                    .map(|v| raw_text(&v.value))
                    .transpose()?
                    .unwrap_or_default();
                let escaped = raw
                    .replace('\\', "\\\\")
                    .replace('%', "\\%")
                    .replace('_', "\\_");
                let slot = self.bind("string", json!(format!("%{escaped}%")), None, None, false);
                Ok(format!("({column} LIKE {slot})"))
            }
            "relative_date" => {
                let Some(window) =
                    relative.filter(|_| TEMPORAL.contains(&target.logical_type.as_str()))
                else {
                    return refuse("Relative dates require a date or timestamp field");
                };
                let (start, end) = relative_bounds(window, self.now)?;
                let (low, high) = if target.logical_type == "date" {
                    (
                        self.bind("date", json!(start.to_string()), None, None, false),
                        self.bind("date", json!(end.to_string()), None, None, false),
                    )
                } else {
                    let low = midnight(start, &window.timezone)?;
                    let high = midnight(end, &window.timezone)?;
                    (
                        self.bind("timestamp", json!(low), None, None, false),
                        self.bind("timestamp", json!(high), None, None, false),
                    )
                };
                Ok(format!("({column} >= {low} AND {column} < {high})"))
            }
            _ => refuse("Unsupported filter operator"),
        }
    }
}

fn physical(logical: &str) -> String {
    match logical {
        "decimal" => "DECIMAL(38,9)".into(),
        "integer" => "BIGINT".into(),
        other => other.to_uppercase(),
    }
}

/// Plan the aggregate query of one chart over one dataset.
pub fn plan(request: &Request) -> Planned<Value> {
    let quote = request.quote.as_str();
    let now = DateTime::parse_from_rfc3339(&request.now)
        .map_err(|_| QueryError("The planning clock must include a timezone".into()))?;
    let by_id: BTreeMap<String, &DatasetField> = request
        .fields
        .iter()
        .map(|f| (f.field_id.clone(), f))
        .collect();
    let query = &request.query;
    let (mut select, mut columns, mut outputs, mut dimension_sql) =
        (vec![], vec![], vec![], vec![]);
    for (index, dimension) in query.dimensions.iter().enumerate() {
        let Some(source) = by_id.get(&dimension.field_id) else {
            return refuse("Query references an unknown field");
        };
        let key = format!("d{index}");
        dimension_sql.push(dimension_sql_of(source, dimension, quote)?);
        select.push(format!(
            "{} AS {}",
            dimension_sql[index],
            quote_with(quote, &key)?
        ));
        columns.push(json!({
            "key": key, "name": source.name, "logical_type": source.logical_type,
            "role": "dimension", "field_id": source.field_id, "date_grain": dimension.date_grain,
            "timezone": source.timezone,
        }));
        outputs.push(json!({
            "field_id": key, "name": key, "source_column": key,
            "logical_type": source.logical_type, "physical_type": source.physical_type,
            "semantic_role": "dimension", "nullable": true, "timezone": source.timezone,
        }));
    }
    let calculations = match &request.calculations {
        Some(scope) => Some(
            Calculations::new(
                scope.fields.clone(),
                scope.calculations.clone(),
                scope.constants.clone(),
            )
            .map_err(|e| QueryError(e.message))?,
        ),
        None => None,
    };
    let mut measures: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
    for (index, measure) in query.measures.iter().enumerate() {
        let key = format!("m{index}");
        if let Some(name) = measure
            .field_id
            .as_deref()
            .and_then(|f| f.strip_prefix("calc:"))
        {
            // A dashboard calculated field, lowered from its checked formula.
            let Some(calculations) = &calculations else {
                return refuse("A calculated field is read through its dashboard");
            };
            let (sql, logical) = calculations.measure(name, &measure.aggregation)?;
            select.push(format!("{sql} AS {}", quote_with(quote, &key)?));
            columns.push(json!({
                "key": key, "name": name, "logical_type": logical, "role": "measure",
                "field_id": measure.field_id, "aggregation": measure.aggregation,
            }));
            outputs.push(json!({
                "field_id": key, "name": key, "source_column": key, "logical_type": logical,
                "physical_type": physical(logical), "semantic_role": "measure", "nullable": true,
            }));
            continue;
        }
        if measure.aggregation == "agg" {
            return refuse("Only a calculated field aggregates by itself");
        }
        let source = match &measure.field_id {
            Some(id) => match by_id.get(id) {
                Some(f) => Some(*f),
                None => return refuse("Query references an unknown field"),
            },
            None => None,
        };
        let (expression, logical) = measure_sql(source, &measure.aggregation, quote)?;
        if let Some(source) = source {
            measures
                .entry(source.field_id.clone())
                .or_default()
                .push((expression.clone(), logical.clone()));
        }
        select.push(format!("{expression} AS {}", quote_with(quote, &key)?));
        let timezone = source
            .filter(|_| logical == "timestamp")
            .and_then(|s| s.timezone.clone());
        columns.push(json!({
            "key": key, "name": source.map_or("Rows", |s| s.name.as_str()),
            "logical_type": logical, "role": "measure",
            "field_id": source.map(|s| s.field_id.clone()), "aggregation": measure.aggregation,
            "timezone": timezone,
        }));
        outputs.push(json!({
            "field_id": key, "name": key, "source_column": key, "logical_type": logical,
            "physical_type": if logical == "decimal" { "DECIMAL(38,9)" } else { "BIGINT" },
            "semantic_role": "measure", "nullable": true, "timezone": timezone,
        }));
    }
    let mut filters = Filters {
        fields: &by_id,
        dataset_id: &request.dataset_id,
        revision: query.revision,
        reserved: request.reserved_parameters.iter().cloned().collect(),
        counter: 0,
        now,
        measures: &measures,
        quote,
        slots: vec![],
    };
    let (mut where_sql, mut having) = (String::new(), String::new());
    if let Some(tree) = &query.filters {
        let (rows, totals) = split_stages(&tree.expression)?;
        let joined = |filters: &mut Filters, items: &[&Expression]| -> Planned<String> {
            if let [only] = items {
                return filters.compile(only);
            }
            let parts = items
                .iter()
                .map(|c| filters.compile(c))
                .collect::<Planned<Vec<_>>>()?;
            Ok(format!("({})", parts.join(" AND ")))
        };
        if !rows.is_empty() {
            where_sql = format!("\nWHERE {}", joined(&mut filters, &rows)?);
        }
        if !totals.is_empty() {
            having = format!("\nHAVING {}", joined(&mut filters, &totals)?);
        }
    }
    let group = if query.dimensions.is_empty() {
        String::new()
    } else {
        format!("\nGROUP BY {}", dimension_sql.join(","))
    };
    let mut order_keys = vec![];
    for item in &query.sort {
        order_keys.push(format!(
            "{} {}",
            quote_with(quote, &item.column)?,
            item.direction.to_uppercase()
        ));
    }
    let explicit: BTreeSet<&str> = query.sort.iter().map(|s| s.column.as_str()).collect();
    for i in 0..query.dimensions.len() {
        let key = format!("d{i}");
        if !explicit.contains(key.as_str()) {
            order_keys.push(format!("{} ASC", quote_with(quote, &key)?));
        }
    }
    let order = if order_keys.is_empty() {
        String::new()
    } else {
        format!("\nORDER BY {}", order_keys.join(","))
    };
    let offset = if query.offset != 0 {
        format!(" OFFSET {}", query.offset)
    } else {
        String::new()
    };
    let sql = format!(
        "SELECT {}\nFROM ({}\n) AS {}{where_sql}{group}{having}{order}\nLIMIT {}{offset}",
        select.join(","),
        request.inner_sql,
        quote_with(quote, "lakespace_dataset")?,
        query.limit + 1,
    );
    let parameters: Vec<Value> = filters
        .slots
        .into_iter()
        .map(|s| {
            json!({"name": s.name, "kind": s.kind, "multiple": s.multiple,
                   "precision": s.precision, "scale": s.scale, "value": s.value})
        })
        .collect();
    Ok(json!({"sql": sql, "columns": columns, "output_fields": outputs, "parameters": parameters}))
}

fn dimension_sql_of(source: &DatasetField, dimension: &Dimension, quote: &str) -> Planned<String> {
    dimension_sql(source, dimension.date_grain.as_deref(), quote)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_month_shift_keeps_the_day_within_the_target_month() {
        let day = |y, m, d| NaiveDate::from_ymd_opt(y, m, d).expect("date");
        assert_eq!(shift_months(day(2024, 2, 29), -12), day(2023, 2, 28));
        assert_eq!(shift_months(day(2024, 2, 29), 12), day(2025, 2, 28));
        assert_eq!(shift_months(day(2024, 2, 29), 48), day(2028, 2, 29));
        assert_eq!(shift_months(day(2024, 1, 31), 1), day(2024, 2, 29));
        assert_eq!(shift_months(day(2023, 1, 31), 1), day(2023, 2, 28));
    }
}
