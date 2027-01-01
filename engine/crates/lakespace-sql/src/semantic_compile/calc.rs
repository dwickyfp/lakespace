//! Typed calculations over the compiler's aggregated result, never raw SQL.

use std::sync::LazyLock;

use regex::Regex;
use serde_json::{Map, Value};

use super::CompileError;

static NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z_][A-Za-z0-9_.]*$").expect("regex"));
static NUMBER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^-?\d+(?:\.\d+)?$").expect("regex"));

const OPS: [&str; 20] = [
    "field",
    "number",
    "add",
    "subtract",
    "multiply",
    "divide",
    "coalesce",
    "case",
    "eq",
    "ne",
    "gt",
    "ge",
    "lt",
    "le",
    "and",
    "or",
    "running_total",
    "moving_average",
    "rank",
    "dense_rank",
];

fn is_window_op(op: &str) -> bool {
    matches!(
        op,
        "running_total" | "moving_average" | "rank" | "dense_rank"
    )
}

fn invalid(message: &str) -> CompileError {
    CompileError::value(message)
}

struct OrderItem {
    field: String,
    direction: String,
}

struct Expression {
    op: String,
    field: Option<String>,
    value: Option<String>,
    args: Vec<Expression>,
    partition_by: Vec<String>,
    order_by: Vec<OrderItem>,
    preceding: Option<i64>,
}

fn object<'a>(value: &'a Value, allowed: &[&str]) -> Result<&'a Map<String, Value>, CompileError> {
    let map = value
        .as_object()
        .ok_or_else(|| invalid("Calculation parts must be objects"))?;
    if map.keys().any(|k| !allowed.contains(&k.as_str())) {
        return Err(invalid("Calculation has an unknown key"));
    }
    Ok(map)
}

fn name(value: &Value) -> Result<String, CompileError> {
    let text = value
        .as_str()
        .ok_or_else(|| invalid("Calculation names must be strings"))?;
    if text.chars().count() > 128 || !NAME.is_match(text) {
        return Err(invalid("Calculation name is not a valid field name"));
    }
    Ok(text.to_owned())
}

fn parse_order(value: &Value) -> Result<OrderItem, CompileError> {
    let map = object(value, &["field", "direction"])?;
    let field = name(map.get("field").unwrap_or(&Value::Null))?;
    let direction = match map.get("direction") {
        None => "asc".to_owned(),
        Some(Value::String(d)) if d == "asc" || d == "desc" => d.clone(),
        _ => {
            return Err(invalid(
                "Calculation ordering direction must be asc or desc",
            ));
        }
    };
    Ok(OrderItem { field, direction })
}

fn parse_expression(value: &Value) -> Result<Expression, CompileError> {
    let map = object(
        value,
        &[
            "op",
            "field",
            "value",
            "args",
            "partition_by",
            "order_by",
            "preceding",
        ],
    )?;
    let op = map
        .get("op")
        .and_then(Value::as_str)
        .filter(|op| OPS.contains(op))
        .ok_or_else(|| invalid("Unknown calculation operator"))?
        .to_owned();
    let field = match map.get("field") {
        None | Some(Value::Null) => None,
        Some(v) => Some(name(v)?),
    };
    let value = match map.get("value") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.chars().count() <= 40 => Some(s.clone()),
        _ => {
            return Err(invalid(
                "Calculation values are strings of at most 40 characters",
            ));
        }
    };
    let list = |key: &str, max: usize| -> Result<Vec<Value>, CompileError> {
        match map.get(key) {
            None => Ok(vec![]),
            Some(Value::Array(items)) if items.len() <= max => Ok(items.clone()),
            _ => Err(invalid("Calculation list is too long or not a list")),
        }
    };
    let args = list("args", 3)?
        .iter()
        .map(parse_expression)
        .collect::<Result<Vec<_>, _>>()?;
    let partition_by = list("partition_by", 12)?
        .iter()
        .map(name)
        .collect::<Result<Vec<_>, _>>()?;
    let order_by = list("order_by", 12)?
        .iter()
        .map(parse_order)
        .collect::<Result<Vec<_>, _>>()?;
    let preceding = match map.get("preceding") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_i64()
                .filter(|p| (0..=10000).contains(p) && !v.is_f64())
                .ok_or_else(|| invalid("Calculation frame must be 0 to 10000 rows"))?,
        ),
    };
    let expression = Expression {
        op,
        field,
        value,
        args,
        partition_by,
        order_by,
        preceding,
    };
    shape(&expression)?;
    Ok(expression)
}

fn shape(e: &Expression) -> Result<(), CompileError> {
    let window = is_window_op(&e.op);
    if !window && (!e.partition_by.is_empty() || !e.order_by.is_empty() || e.preceding.is_some()) {
        return Err(invalid(
            "Only window calculations accept ordering and a frame",
        ));
    }
    match e.op.as_str() {
        "field" => {
            if e.field.is_none() || e.value.is_some() || !e.args.is_empty() {
                return Err(invalid("Field calculations require exactly a field"));
            }
        }
        "number" => {
            let Some(value) = e.value.as_deref().filter(|v| !v.is_empty()) else {
                return Err(invalid(
                    "Number calculations require a finite decimal literal",
                ));
            };
            if e.field.is_some() || !e.args.is_empty() || !NUMBER.is_match(value) {
                return Err(invalid(
                    "Number calculations require a finite decimal literal",
                ));
            }
            if value.replace(['-', '.'], "").len() > 38 {
                return Err(invalid("Calculation literal exceeds DECIMAL precision"));
            }
        }
        op => {
            if e.field.is_some() || e.value.is_some() {
                return Err(invalid(
                    "Operators take arguments, not raw fields or values",
                ));
            }
            let arity = match op {
                "case" => 3,
                "rank" | "dense_rank" => 0,
                _ if window => 1,
                _ => 2,
            };
            if e.args.len() != arity {
                return Err(invalid("Invalid calculation arity"));
            }
        }
    }
    if window && e.order_by.is_empty() {
        return Err(invalid(
            "Window calculations require explicit stable ordering",
        ));
    }
    if e.op == "moving_average" && e.preceding.is_none() {
        return Err(invalid("Moving averages require a bounded frame"));
    }
    if matches!(e.op.as_str(), "rank" | "dense_rank") && e.preceding.is_some() {
        return Err(invalid("Ranking does not accept a frame"));
    }
    Ok(())
}

fn bounded(e: &Expression) -> Result<(), CompileError> {
    let mut pending = vec![(e, 1)];
    let mut count = 0;
    while let Some((expression, depth)) = pending.pop() {
        count += 1;
        if count > 64 || depth > 8 {
            return Err(invalid("Calculation exceeds supported complexity"));
        }
        pending.extend(expression.args.iter().map(|child| (child, depth + 1)));
    }
    Ok(())
}

fn quote(name: &str, columns: &[String]) -> Result<String, CompileError> {
    if !columns.iter().any(|c| c == name) || !NAME.is_match(name) {
        return Err(invalid("Calculation references an unselected field"));
    }
    Ok(format!("q.`{name}`"))
}

/// A decimal literal typed with its own precision and scale: inflating it to
/// 38 digits can make CASE/COALESCE promote two decimal branches to DOUBLE.
/// The literal is printed as a decimal prints it: no leading zeros.
fn number(value: &str) -> String {
    let negative = value.starts_with('-');
    let body = value.trim_start_matches('-');
    let (whole, fraction) = body.split_once('.').unwrap_or((body, ""));
    let whole = whole.trim_start_matches('0');
    let digits = format!("{whole}{fraction}");
    let significant = digits.trim_start_matches('0').len().max(1);
    let scale = fraction.len();
    let precision = significant.max(scale).max(1);
    let whole = if whole.is_empty() { "0" } else { whole };
    let sign = if negative { "-" } else { "" };
    let shown = if fraction.is_empty() {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}.{fraction}")
    };
    format!("CAST('{shown}' AS DECIMAL({precision},{scale}))")
}

fn sql(e: &Expression, columns: &[String], in_window: bool) -> Result<String, CompileError> {
    match e.op.as_str() {
        "field" => return quote(e.field.as_deref().unwrap_or_default(), columns),
        "number" => return Ok(number(e.value.as_deref().unwrap_or("0"))),
        _ => {}
    }
    let window = is_window_op(&e.op);
    if window && in_window {
        return Err(invalid("Window calculations cannot be nested"));
    }
    let args = e
        .args
        .iter()
        .map(|a| sql(a, columns, in_window || window))
        .collect::<Result<Vec<_>, _>>()?;
    let binary = match e.op.as_str() {
        "add" => Some("+"),
        "subtract" => Some("-"),
        "multiply" => Some("*"),
        "eq" => Some("="),
        "ne" => Some("!="),
        "gt" => Some(">"),
        "ge" => Some(">="),
        "lt" => Some("<"),
        "le" => Some("<="),
        "and" => Some("AND"),
        "or" => Some("OR"),
        _ => None,
    };
    if let Some(op) = binary {
        return Ok(format!("({} {op} {})", args[0], args[1]));
    }
    match e.op.as_str() {
        "divide" => return Ok(format!("({} / NULLIF({}, 0))", args[0], args[1])),
        "coalesce" => return Ok(format!("COALESCE({}, {})", args[0], args[1])),
        "case" => {
            return Ok(format!(
                "CASE WHEN {} THEN {} ELSE {} END",
                args[0], args[1], args[2]
            ));
        }
        _ => {}
    }
    let partitions = e
        .partition_by
        .iter()
        .map(|f| quote(f, columns))
        .collect::<Result<Vec<_>, _>>()?;
    let order = e
        .order_by
        .iter()
        .map(|o| {
            Ok(format!(
                "{} {}",
                quote(&o.field, columns)?,
                o.direction.to_uppercase()
            ))
        })
        .collect::<Result<Vec<_>, CompileError>>()?;
    let mut parts = vec![];
    if !partitions.is_empty() {
        parts.push(format!("PARTITION BY {}", partitions.join(", ")));
    }
    parts.push(format!("ORDER BY {}", order.join(", ")));
    if matches!(e.op.as_str(), "running_total" | "moving_average") {
        let start = e.preceding.map_or("UNBOUNDED PRECEDING".to_owned(), |p| {
            format!("{p} PRECEDING")
        });
        parts.push(format!("ROWS BETWEEN {start} AND CURRENT ROW"));
    }
    let function = match e.op.as_str() {
        "running_total" => "SUM",
        "moving_average" => "AVG",
        "rank" => "RANK",
        _ => "DENSE_RANK",
    };
    Ok(format!(
        "{function}({}) OVER ({})",
        args.join(", "),
        parts.join(" ")
    ))
}

/// Each calculation wraps the query once, over the columns before it.
pub(super) fn compile(
    mut query: String,
    columns: &[String],
    definitions: &[Value],
) -> Result<(String, Vec<String>), CompileError> {
    if definitions.len() > 16 {
        return Err(invalid("At most 16 local calculations are supported"));
    }
    let mut output = columns.to_vec();
    for definition in definitions {
        let map = object(definition, &["name", "expression"])?;
        let calc_name = name(map.get("name").unwrap_or(&Value::Null))?;
        let expression = parse_expression(map.get("expression").unwrap_or(&Value::Null))?;
        bounded(&expression)?;
        if output.contains(&calc_name) {
            return Err(invalid("Calculation name conflicts with a selected field"));
        }
        let text = sql(&expression, &output, false)?;
        query = format!("SELECT q.*, {text} AS `{calc_name}` FROM (\n{query}\n) q");
        output.push(calc_name);
    }
    Ok((query, output))
}
