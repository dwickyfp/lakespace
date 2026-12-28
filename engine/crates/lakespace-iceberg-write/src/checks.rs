//! `CHECK` constraints: a boolean condition every row of a table meets.
//!
//! - **Kept with the table.** The table property [`CHECKS`] holds the
//!   constraints as JSON: each a name and a condition in SQL whose column
//!   names are quoted exactly. The session checks the condition's form
//!   (columns, operators and the few deterministic functions allowed) before
//!   it is stored.
//! - **Checked on every write.** [`crate::files::DataWriter`] evaluates each
//!   condition on every batch it writes, so no statement, load, pipeline or
//!   rewrite stores a row that breaks one. A condition that is `FALSE` fails
//!   the write; `NULL` passes, as in SQL. The error names the constraint,
//!   never a value.
//! - **Fenced against concurrent writers.** A transaction records the
//!   constraints it began under ([`crate::intent::Intent::base_checks`]); a
//!   commit attempt whose table now has other constraints aborts instead of
//!   landing rows that were written without them.
//! - **Existing rows first.** [`violations`] counts the live rows of a table
//!   that break a condition, so `ADD CONSTRAINT` refuses a table that already
//!   holds such a row.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::{DataType, Schema as ArrowSchema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::DFSchema;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use iceberg::table::Table;
use iceberg::{Error, ErrorKind, Result};
use serde::{Deserialize, Serialize};

/// The table property that holds a table's `CHECK` constraints.
pub const CHECKS: &str = "lakespace.checks";

/// One `CHECK` constraint as stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckRule {
    pub name: String,
    /// The condition in SQL, column names double-quoted.
    pub sql: String,
}

/// The constraints a table's properties hold, in the order they were added.
pub fn rules(props: &HashMap<String, String>) -> Result<Vec<CheckRule>> {
    match props.get(CHECKS) {
        None => Ok(vec![]),
        Some(text) => serde_json::from_str(text).map_err(|e| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("table property {CHECKS} is not valid: {e}"),
            )
        }),
    }
}

/// The property value for `rules`; `None` when there are none.
pub fn property(rules: &[CheckRule]) -> Option<String> {
    (!rules.is_empty()).then(|| serde_json::to_string(rules).expect("check rules serialize"))
}

/// A constraint ready to evaluate against one schema.
#[derive(Debug, Clone)]
pub struct Compiled {
    pub name: String,
    expr: Arc<dyn PhysicalExpr>,
}

/// Expression planning only: no tables, no configuration of its own.
static PLANNER: LazyLock<SessionContext> = LazyLock::new(SessionContext::new);

fn cannot_evaluate(name: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!("CHECK constraint {name} cannot be evaluated against the table's columns"),
    )
}

/// Plans each rule against `schema`. A rule that does not plan, or is not
/// boolean, fails: a write never goes ahead unchecked.
pub fn compile(rules: &[CheckRule], schema: &ArrowSchema) -> Result<Vec<Compiled>> {
    if rules.is_empty() {
        return Ok(vec![]);
    }
    let df_schema = DFSchema::try_from(schema.clone()).map_err(|e| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("CHECK constraints: the table schema: {e}"),
        )
    })?;
    rules
        .iter()
        .map(|rule| {
            let expr = PLANNER
                .parse_sql_expr(&rule.sql, &df_schema)
                .map_err(|_| cannot_evaluate(&rule.name))?;
            let expr = PLANNER
                .create_physical_expr(expr, &df_schema)
                .map_err(|_| cannot_evaluate(&rule.name))?;
            match expr.data_type(schema) {
                Ok(DataType::Boolean) | Ok(DataType::Null) => Ok(Compiled {
                    name: rule.name.clone(),
                    expr,
                }),
                _ => Err(cannot_evaluate(&rule.name)),
            }
        })
        .collect()
}

/// How many rows of `batch` break `check` (its condition is `FALSE`).
fn broken(batch: &RecordBatch, check: &Compiled) -> Result<usize> {
    let value = check
        .expr
        .evaluate(batch)
        .and_then(|v| v.into_array(batch.num_rows()))
        .map_err(|_| cannot_evaluate(&check.name))?;
    match value.data_type() {
        DataType::Boolean => Ok(value.as_boolean().false_count()),
        DataType::Null => Ok(0),
        _ => Err(cannot_evaluate(&check.name)),
    }
}

/// Fails when a row of `batch` breaks one of `checks`.
pub fn check(batch: &RecordBatch, checks: &[Compiled]) -> Result<()> {
    if batch.num_rows() == 0 {
        return Ok(());
    }
    for c in checks {
        if broken(batch, c)? > 0 {
            return Err(crate::values::refuse_check(&c.name));
        }
    }
    Ok(())
}

/// The live rows of `table`'s current snapshot (deletes applied) that break
/// `rule`.
pub async fn violations(table: &Table, rule: &CheckRule) -> Result<u64> {
    let live = crate::producer::live_files(table).await?;
    let mut count = 0u64;
    let mut compiled: Option<(Arc<ArrowSchema>, Compiled)> = None;
    for entry in &live.data {
        for batch in crate::files::read_live_rows(table, entry.file.file_path()).await? {
            if batch.num_rows() == 0 {
                continue;
            }
            let schema = batch.schema();
            let check = match &compiled {
                Some((s, c)) if *s == schema => c.clone(),
                _ => {
                    let c = compile(std::slice::from_ref(rule), &schema)?
                        .pop()
                        .ok_or_else(|| cannot_evaluate(&rule.name))?;
                    compiled = Some((schema.clone(), c.clone()));
                    c
                }
            };
            count += broken(&batch, &check)? as u64;
        }
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int32Array, StringArray};
    use datafusion::arrow::datatypes::Field;

    fn batch(n: Vec<Option<i32>>, s: Vec<Option<&str>>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("Amount", DataType::Int32, true),
                Field::new("code", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int32Array::from(n)),
                Arc::new(StringArray::from(s)),
            ],
        )
        .unwrap()
    }

    fn rule(name: &str, sql: &str) -> CheckRule {
        CheckRule {
            name: name.into(),
            sql: sql.into(),
        }
    }

    #[test]
    fn a_false_condition_fails_and_null_passes() {
        let b = batch(
            vec![Some(1), None, Some(5)],
            vec![Some("ab"), Some("abc"), None],
        );
        let ok = compile(
            &[
                rule("positive", r#""Amount" > 0"#),
                rule("short", r#"LENGTH("code") <= 3"#),
            ],
            &b.schema(),
        )
        .unwrap();
        check(&b, &ok).unwrap();
        let strict = compile(&[rule("small", r#""Amount" < 5"#)], &b.schema()).unwrap();
        let e = check(&b, &strict).unwrap_err();
        assert_eq!(
            crate::values::refusal(e.message()),
            Some((
                crate::values::Refusal::Check,
                "row breaks CHECK constraint small"
            ))
        );
    }

    #[test]
    fn a_rule_that_does_not_plan_or_is_not_boolean_is_refused() {
        let b = batch(vec![Some(1)], vec![Some("a")]);
        for sql in [r#""missing" > 0"#, r#""Amount" + 1"#] {
            let e = compile(&[rule("bad", sql)], &b.schema()).unwrap_err();
            assert!(e.message().contains("cannot be evaluated"), "{sql}: {e}");
        }
    }

    #[test]
    fn the_property_round_trips() {
        let rules = vec![rule("a", r#""x" > 0"#), rule("b", r#""y" IS NOT NULL"#)];
        let props = HashMap::from([(CHECKS.to_owned(), property(&rules).unwrap())]);
        assert_eq!(super::rules(&props).unwrap(), rules);
        assert_eq!(property(&[]), None);
        assert!(super::rules(&HashMap::new()).unwrap().is_empty());
    }
}
