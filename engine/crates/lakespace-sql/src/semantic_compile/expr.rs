//! Semantic expressions: qualified with their dataset, and derived metrics
//! expanded from the metrics they name. The structure comes from the
//! engine's own expression analysis ([`crate::expression`]).

use std::collections::BTreeSet;
use std::sync::LazyLock;

use regex::Regex;

use super::CompileError;
use super::ir::{Metric, Model};
use super::plan::repr;
use crate::expression::{ExpressionAnalysis, Refusal, analyze_expression};

const INVALID: &str = "Invalid or unbounded semantic expression.";
const REFUSED: &str = "Subqueries, variables, and windows are not semantic expressions.";
const COMMENT: &str = "Comments are not allowed in semantic expressions.";

/// The structure of a semantic expression, or why it is not one.
pub(super) fn parse(value: &str) -> Result<ExpressionAnalysis, CompileError> {
    if value.trim().is_empty() || value.chars().count() > 16000 {
        return Err(CompileError::plan(
            "Semantic expression is empty or too large.",
        ));
    }
    match analyze_expression(value) {
        Ok(Ok(analysis)) => Ok(analysis),
        Ok(Err(Refusal::Comment)) => Err(CompileError::plan(COMMENT)),
        Ok(Err(_)) => Err(CompileError::plan(REFUSED)),
        Err(_) => Err(CompileError::plan(INVALID)),
    }
}

/// A backquoted identifier: letters, digits, `_`, `$` and spaces, not
/// starting with a digit.
pub(super) fn quote_identifier(value: &str) -> Result<String, CompileError> {
    let bare = value
        .strip_prefix('`')
        .and_then(|v| v.strip_suffix('`'))
        .unwrap_or(value);
    let valid = !bare.is_empty()
        && bare
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '$' | ' '))
        && !bare.chars().next().is_some_and(|c| c.is_numeric());
    if !valid {
        return Err(CompileError::plan("Invalid semantic identifier."));
    }
    Ok(format!("`{bare}`"))
}

/// Every column reference qualified with its dataset; with a model, a
/// computed field is replaced by its own qualified expression.
pub(super) fn qualify(
    value: &str,
    dataset: &str,
    model: Option<&Model>,
) -> Result<String, CompileError> {
    let analysis = parse(value)?;
    let mut replacements = BTreeSet::new();
    for column in &analysis.columns {
        let (reference_dataset, reference_field, mut replacement) = match column.parts.as_slice() {
            [d, f] => (
                d.as_str(),
                f.as_str(),
                format!("{}.{}", quote_identifier(d)?, quote_identifier(f)?),
            ),
            [f] => (
                dataset,
                f.as_str(),
                format!("{}.{}", quote_identifier(dataset)?, quote_identifier(f)?),
            ),
            _ => {
                return Err(CompileError::plan(
                    "Semantic columns require a dataset and field.",
                ));
            }
        };
        if let Some(model) = model {
            let source = model.dataset(reference_dataset).ok_or_else(|| {
                CompileError::plan("Expression references an unavailable dataset.")
            })?;
            if let Some(field) = source.field(reference_field)
                && field.expression.trim_matches('`') != reference_field
            {
                replacement = format!("({})", qualify(&field.expression, reference_dataset, None)?);
            }
        }
        replacements.insert((column.bytes.start, column.bytes.end, replacement));
    }
    let mut out = value.to_owned();
    for (start, end, replacement) in replacements.into_iter().rev() {
        out.replace_range(start..end, &replacement);
    }
    Ok(out)
}

pub(super) fn referenced_datasets(
    value: &str,
    default: &str,
) -> Result<BTreeSet<String>, CompileError> {
    Ok(parse(value)?
        .columns
        .iter()
        .map(|c| {
            if c.parts.len() > 1 {
                c.parts[0].clone()
            } else {
                default.to_owned()
            }
        })
        .collect())
}

static ARITHMETIC: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9_+\-*/().\s]+$").expect("regex"));
static TOKEN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b[A-Za-z_][A-Za-z0-9_]*\b").expect("regex"));
static OPERAND: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*([A-Za-z_][A-Za-z0-9_]*|[0-9.]+)").expect("regex"));
const NUMERIC: [&str; 6] = ["integer", "decimal", "float", "double", "number", "numeric"];
const OPEN: char = '\u{1}';
const CLOSE: char = '\u{2}';

/// Marks every divisor so a zero denominator yields NULL: a name, a number
/// or a parenthesised group, wrapped in sentinels that become `NULLIF(d, 0)`.
fn guard_divisors(expression: &str) -> Result<String, CompileError> {
    let chars: Vec<char> = expression.chars().collect();
    let mut out = String::new();
    let mut index = 0;
    while index < chars.len() {
        let c = chars[index];
        out.push(c);
        index += 1;
        if c != '/' {
            continue;
        }
        out.push(' ');
        while index < chars.len() && chars[index].is_whitespace() {
            index += 1;
        }
        if index < chars.len() && chars[index] == '(' {
            let (mut depth, mut end) = (0i64, index);
            while end < chars.len() {
                depth += match chars[end] {
                    '(' => 1,
                    ')' => -1,
                    _ => 0,
                };
                end += 1;
                if depth == 0 {
                    break;
                }
            }
            if depth != 0 {
                return Err(CompileError::plan(
                    "Unbalanced parentheses in derived metric",
                ));
            }
            let inner: String = chars[index..end].iter().collect();
            out.push(OPEN);
            out.push_str(&guard_divisors(&inner)?);
            out.push(CLOSE);
            index = end;
            continue;
        }
        let rest: String = chars[index..].iter().collect();
        let Some(m) = OPERAND.captures(&rest) else {
            return Err(CompileError::plan(
                "Derived metric division needs a divisor",
            ));
        };
        out.push(OPEN);
        out.push_str(&m[1]);
        out.push(CLOSE);
        index += m[0].chars().count();
    }
    Ok(out)
}

fn numeric(datatype: Option<&str>) -> bool {
    datatype.is_none_or(|d| NUMERIC.contains(&d.to_lowercase().as_str()))
}

/// The metric's SQL: its own expression qualified, or for a derived metric
/// the arithmetic over the metrics it names, every divisor guarded.
pub(super) fn metric_expression(
    model: &Model,
    metric: &Metric,
    stack: &[&str],
) -> Result<String, CompileError> {
    if stack.contains(&metric.name.as_str()) {
        return Err(CompileError::plan("Derived metric dependency cycle"));
    }
    if metric.dependencies.is_empty() {
        return qualify(&metric.expression, &metric.base_dataset, Some(model));
    }
    if !numeric(metric.datatype.as_deref().filter(|d| !d.is_empty())) {
        return Err(CompileError::plan(
            "Derived metric output must have a numeric datatype",
        ));
    }
    if !ARITHMETIC.is_match(&metric.expression) {
        return Err(CompileError::plan(
            "Derived metrics support arithmetic over named metrics only",
        ));
    }
    let mut stack = stack.to_vec();
    stack.push(&metric.name);
    let mut dependencies = std::collections::BTreeMap::new();
    for name in &metric.dependencies {
        let child = model.metric(name).ok_or_else(|| {
            CompileError::plan(format!("Unknown derived metric dependency {}", repr(name)))
        })?;
        if child.base_dataset != metric.base_dataset {
            return Err(CompileError::plan(
                "Derived metrics must share a base dataset",
            ));
        }
        if !numeric(child.datatype.as_deref().filter(|d| !d.is_empty())) {
            return Err(CompileError::plan(format!(
                "Derived metric dependency {} is not numeric",
                repr(name)
            )));
        }
        dependencies.insert(name.clone(), metric_expression(model, child, &stack)?);
    }
    let guarded = guard_divisors(&metric.expression)?;
    let mut used = BTreeSet::new();
    let mut failure = None;
    let replaced = TOKEN.replace_all(&guarded, |caps: &regex::Captures<'_>| {
        let name = &caps[0];
        match dependencies.get(name) {
            Some(sql) => {
                used.insert(name.to_owned());
                format!("({sql})")
            }
            None => {
                failure.get_or_insert_with(|| {
                    CompileError::plan(format!(
                        "Unknown identifier in derived metric: {}",
                        repr(name)
                    ))
                });
                String::new()
            }
        }
    });
    if let Some(e) = failure {
        return Err(e);
    }
    let expression = replaced.replace(OPEN, "NULLIF(").replace(CLOSE, ", 0)");
    if used.len() != dependencies.len() {
        return Err(CompileError::plan(
            "Derived metric dependency is not used in its expression",
        ));
    }
    parse(&expression)?;
    Ok(format!("({expression})"))
}
