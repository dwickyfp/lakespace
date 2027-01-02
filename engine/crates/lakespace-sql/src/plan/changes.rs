//! A stream pipeline's `APPLY CHANGES` (grammar/pipelines.md §7).
//!
//! The pipeline query returns change rows: each names a key, carries a
//! sequence value that orders the key's changes, and is an upsert unless
//! `APPLY AS DELETE WHEN` holds for it. The target is a fold of all of them
//! by key, and [`fold`] is that fold, as one plan over the query:
//!
//! 1. rows whose sequence is `NULL` are skipped;
//! 2. one change per key and sequence value: a delete over an upsert, then
//!    the row that sorts last by its other columns, so the result does not
//!    depend on the order rows arrive in;
//! 3. `SCD TYPE 1` keeps each key's latest change unless it is a delete;
//!    `SCD TYPE 2` keeps a version per change that starts one (the key's
//!    first change, the first after a delete, or one whose kept values
//!    differ from the change before it), valid from its sequence value to
//!    the next such change's, and drops deletes.
//!
//! The fold reads each key's changes in sequence order whatever order they
//! were written in, so a change that arrives late lands where it belongs.
//! Every window is partitioned by the key, so the fold of some keys' rows
//! equals the fold's rows for those keys: a run folds only the keys its
//! source changes touch.

use std::ops::Not;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::Column;
use datafusion::functions_window::expr_fn::{lag, lead, row_number};
use datafusion::logical_expr::{
    Expr, ExprFunctionExt, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator, SortExpr,
    binary_expr, lit,
};

use crate::ast::ApplyChanges;
use crate::error::{ErrorCode, LakeSpaceError, Result};

/// The column a `SCD TYPE 2` version starts at (its change's sequence).
pub const VALID_FROM: &str = "valid_from";
/// The column a `SCD TYPE 2` version ends at; `NULL` for a current one.
pub const VALID_TO: &str = "valid_to";

const DELETE: &str = "lakespace$delete";
const PICK: &str = "lakespace$pick";
const LATEST: &str = "lakespace$latest";
const PREVIOUS: &str = "lakespace$previous";
const PREVIOUS_DELETE: &str = "lakespace$previous_delete";

/// A recorded `APPLY CHANGES`, by column name.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ChangesSpec {
    pub keys: Vec<String>,
    pub sequence: String,
    /// The delete condition, as LakeSpace SQL over the query's columns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub except: Vec<String>,
    pub scd_type: u8,
}

impl ChangesSpec {
    pub fn new(c: &ApplyChanges) -> Self {
        Self {
            keys: c.keys.iter().map(super::ddl::column_name).collect(),
            sequence: super::ddl::column_name(&c.sequence),
            delete: c.delete.as_ref().map(|d| d.to_string()),
            except: c.except.iter().map(super::ddl::column_name).collect(),
            scd_type: c.scd_type,
        }
    }
}

impl std::fmt::Display for ChangesSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "KEYS ({}) SEQUENCE BY {}",
            self.keys.join(", "),
            self.sequence
        )?;
        if let Some(d) = &self.delete {
            write!(f, " APPLY AS DELETE WHEN {d}")?;
        }
        if !self.except.is_empty() {
            write!(f, " COLUMNS * EXCEPT ({})", self.except.join(", "))?;
        }
        write!(f, " STORED AS SCD TYPE {}", self.scd_type)
    }
}

fn invalid(message: String) -> LakeSpaceError {
    LakeSpaceError::new(ErrorCode::InvalidProperty, message)
}

fn engine(e: datafusion::error::DataFusionError) -> LakeSpaceError {
    super::engine_error(e)
}

/// The output positions of `spec`'s keys in `plan`, or why they are not
/// columns of it.
pub fn key_positions(plan: &LogicalPlan, spec: &ChangesSpec) -> Result<Vec<usize>> {
    let schema = plan.schema();
    spec.keys
        .iter()
        .map(|k| {
            schema
                .fields()
                .iter()
                .position(|f| f.name() == k)
                .ok_or_else(|| {
                    invalid(format!(
                        "the APPLY CHANGES key {k} is not a column of the pipeline query"
                    ))
                })
        })
        .collect()
}

/// The target rows of the change rows `plan` returns.
pub async fn fold(plan: &LogicalPlan, spec: &ChangesSpec) -> Result<LogicalPlan> {
    let names: Vec<String> = plan
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let known = |column: &str, what: &str| -> Result<()> {
        if names.iter().any(|n| n == column) {
            Ok(())
        } else {
            Err(invalid(format!(
                "the APPLY CHANGES {what} {column} is not a column of the pipeline query"
            )))
        }
    };
    if spec.keys.is_empty() {
        return Err(invalid("APPLY CHANGES needs at least one key".into()));
    }
    for k in &spec.keys {
        known(k, "key")?;
    }
    known(&spec.sequence, "sequence column")?;
    for c in &spec.except {
        known(c, "excepted column")?;
        if spec.keys.contains(c) || *c == spec.sequence {
            return Err(invalid(format!(
                "the APPLY CHANGES target keeps its key and sequence columns, so it cannot leave out {c}"
            )));
        }
    }
    if spec.keys.contains(&spec.sequence) {
        return Err(invalid(format!(
            "the APPLY CHANGES sequence column {} is also a key",
            spec.sequence
        )));
    }
    let kept: Vec<&String> = names.iter().filter(|n| !spec.except.contains(n)).collect();
    if spec.scd_type == 2 {
        for reserved in [VALID_FROM, VALID_TO] {
            if kept.iter().any(|n| *n == reserved) {
                return Err(invalid(format!(
                    "an SCD TYPE 2 target adds the column {reserved}, so the query cannot return it"
                ))
                .with_hint("rename it with AS, or leave it out with COLUMNS * EXCEPT"));
            }
        }
    }
    // Every column under its own name and one qualifier, which the delete
    // condition is compiled against.
    let plain: Vec<Expr> = plan
        .schema()
        .iter()
        .map(|(q, f)| Expr::Column(Column::new(q.cloned(), f.name())).alias(f.name()))
        .collect();
    let base = LogicalPlanBuilder::from(plan.clone())
        .project(plain)
        .and_then(|b| b.alias(super::dynamic::ROWS))
        .and_then(|b| b.build())
        .map_err(engine)?;
    let column = |name: &str| Expr::Column(Column::new(Some(super::dynamic::ROWS), name));
    let deleted = match &spec.delete {
        Some(condition) => {
            let rows: SchemaRef = Arc::new(base.schema().as_arrow().clone());
            let (expr, _) = super::dynamic::row_condition(condition, &rows)
                .await
                .map_err(|e| {
                    LakeSpaceError::new(
                        e.code,
                        format!(
                            "the APPLY AS DELETE condition does not compile: {}",
                            e.message
                        ),
                    )
                })?;
            datafusion::functions::expr_fn::coalesce(vec![expr, lit(false)])
        }
        None => lit(false),
    };
    let keys: Vec<Expr> = spec.keys.iter().map(|k| column(k)).collect();
    let sequence = column(&spec.sequence);
    let others: Vec<&String> = names
        .iter()
        .filter(|n| !spec.keys.contains(n) && **n != spec.sequence)
        .collect();
    let built = (|| -> datafusion::common::Result<LogicalPlan> {
        let mut with_delete: Vec<Expr> = names.iter().map(|n| column(n)).collect();
        with_delete.push(deleted.alias(DELETE));
        let changes = LogicalPlanBuilder::from(base)
            .filter(sequence.clone().is_not_null())?
            .project(with_delete)?
            .build()?;
        // One change per key and sequence value.
        let mut tie: Vec<SortExpr> = vec![col(DELETE).sort(false, true)];
        tie.extend(others.iter().map(|n| col(n.as_str()).sort(false, true)));
        let mut per_sequence = keys.clone();
        per_sequence.push(sequence.clone());
        let pick = row_number()
            .partition_by(unqualified(&per_sequence))
            .order_by(tie)
            .build()?
            .alias(PICK);
        let one = LogicalPlanBuilder::from(changes)
            .window([pick])?
            .filter(col(PICK).eq(lit(1u64)))?
            .build()?;
        let keys = unqualified(&keys);
        let sequence = col(spec.sequence.as_str());
        let by_sequence = |ascending: bool| vec![sequence.clone().sort(ascending, false)];
        let output: Vec<Expr> = kept.iter().map(|n| col(n.as_str())).collect();
        if spec.scd_type != 2 {
            let latest = row_number()
                .partition_by(keys)
                .order_by(by_sequence(false))
                .build()?
                .alias(LATEST);
            return LogicalPlanBuilder::from(one)
                .window([latest])?
                .filter(col(LATEST).eq(lit(1u64)).and(col(DELETE).not()))?
                .project(output)?
                .build();
        }
        // A change starts a version unless it repeats the version before it.
        let tracked: Vec<&String> = kept
            .iter()
            .copied()
            .filter(|n| !spec.keys.contains(n) && **n != spec.sequence)
            .collect();
        let mut windows = vec![
            lag(col(DELETE), Some(1), None)
                .partition_by(keys.clone())
                .order_by(by_sequence(true))
                .build()?
                .alias(PREVIOUS_DELETE),
        ];
        for (i, n) in tracked.iter().enumerate() {
            windows.push(
                lag(col(n.as_str()), Some(1), None)
                    .partition_by(keys.clone())
                    .order_by(by_sequence(true))
                    .build()?
                    .alias(format!("{PREVIOUS}{i}")),
            );
        }
        let unchanged = tracked
            .iter()
            .enumerate()
            .map(|(i, n)| {
                binary_expr(
                    col(n.as_str()),
                    Operator::IsNotDistinctFrom,
                    col(format!("{PREVIOUS}{i}")),
                )
            })
            .fold(col(PREVIOUS_DELETE).is_false(), Expr::and);
        let repeats = unchanged.and(col(DELETE).not());
        let starts = LogicalPlanBuilder::from(one)
            .window(windows)?
            .filter(repeats.not())?
            .build()?;
        let ends = lead(sequence.clone(), Some(1), None)
            .partition_by(keys)
            .order_by(by_sequence(true))
            .build()?
            .alias(VALID_TO);
        let mut versions = output;
        versions.push(sequence.clone().alias(VALID_FROM));
        versions.push(col(VALID_TO));
        LogicalPlanBuilder::from(starts)
            .window([ends])?
            .filter(col(DELETE).not())?
            .project(versions)?
            .build()
    })();
    let folded = built.map_err(engine)?;
    // The fold keeps the query's column types.
    for n in &kept {
        let before = plan
            .schema()
            .field_with_unqualified_name(n)
            .map_err(engine)?
            .data_type()
            .clone();
        let after = col(n.as_str()).get_type(folded.schema()).map_err(engine)?;
        if before != after {
            return Err(LakeSpaceError::new(
                ErrorCode::Internal,
                format!("APPLY CHANGES changed the type of {n}"),
            ));
        }
    }
    Ok(folded)
}

/// The column `name`, unqualified: names may hold dots.
fn col(name: impl Into<String>) -> Expr {
    Expr::Column(Column::new_unqualified(name))
}

/// The key columns of `keys` by name, for windows above the one qualifier.
fn unqualified(keys: &[Expr]) -> Vec<Expr> {
    keys.iter()
        .map(|k| match k {
            Expr::Column(c) => col(c.name.as_str()),
            other => other.clone(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::datasource::MemTable;

    /// Change rows (id, name, seq, op): late, repeated, tied, deleted and
    /// unsequenced changes.
    fn changes() -> RecordBatch {
        let rows: &[(i64, Option<&str>, Option<i64>, &str)] = &[
            (1, Some("a"), Some(1), "U"),
            (1, Some("b"), Some(3), "U"),
            (1, Some("c"), Some(2), "U"),
            (2, Some("x"), Some(1), "U"),
            (2, None, Some(2), "D"),
            (3, Some("p"), Some(1), "U"),
            (3, Some("p"), Some(2), "U"),
            (3, Some("q"), Some(4), "U"),
            (4, Some("m"), None, "U"),
            (5, Some("k"), Some(1), "U"),
            (5, Some("k"), Some(1), "U"),
            (6, Some("u"), Some(5), "U"),
            (6, Some("v"), Some(5), "D"),
            (7, Some("r"), Some(1), "U"),
            (7, None, Some(2), "D"),
            (7, Some("s"), Some(3), "U"),
        ];
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8, true),
                Field::new("seq", DataType::Int64, true),
                Field::new("op", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter(rows.iter().map(|r| r.1))),
                Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
            ],
        )
        .unwrap()
    }

    async fn folded(scd_type: u8) -> (Vec<String>, Vec<String>) {
        let session = crate::plan::LakeSpaceSession::new();
        let batch = changes();
        let table = MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap();
        session
            .context()
            .register_table("changes", Arc::new(table))
            .unwrap();
        let plan = session
            .context()
            .state()
            .create_logical_plan("SELECT c.id, c.name, c.seq, c.op FROM changes AS c")
            .await
            .unwrap();
        let spec = ChangesSpec {
            keys: vec!["id".into()],
            sequence: "seq".into(),
            delete: Some("op = 'D'".into()),
            except: vec!["op".into()],
            scd_type,
        };
        let plan = fold(&plan, &spec).await.unwrap();
        let names = plan
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let batches = session
            .context()
            .execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rows = vec![];
        for b in &batches {
            for r in 0..b.num_rows() {
                rows.push(
                    b.columns()
                        .iter()
                        .map(|c| {
                            if c.is_null(r) {
                                "NULL".to_owned()
                            } else {
                                array_value_to_string(c, r).unwrap()
                            }
                        })
                        .collect::<Vec<_>>()
                        .join("|"),
                );
            }
        }
        rows.sort();
        (names, rows)
    }

    #[tokio::test]
    async fn type_1_keeps_each_keys_latest_change_unless_it_deletes() {
        let (names, rows) = folded(1).await;
        assert_eq!(names, ["id", "name", "seq"]);
        // 1: the late change 2 loses to 3; 2 and 6 are deleted (a delete
        // wins a tie); 4 has no sequence; 5's repeat counts once; 7 comes
        // back after its delete.
        assert_eq!(rows, ["1|b|3", "3|q|4", "5|k|1", "7|s|3"]);
    }

    #[tokio::test]
    async fn type_2_keeps_a_version_per_change_that_starts_one() {
        let (names, rows) = folded(2).await;
        assert_eq!(names, ["id", "name", "seq", VALID_FROM, VALID_TO]);
        assert_eq!(
            rows,
            [
                // The late change 2 lands between 1 and 3.
                "1|a|1|1|2",
                "1|b|3|3|NULL",
                "1|c|2|2|3",
                // A delete ends the version.
                "2|x|1|1|2",
                // An unchanged change starts no version.
                "3|p|1|1|4",
                "3|q|4|4|NULL",
                "5|k|1|1|NULL",
                "7|r|1|1|2",
                "7|s|3|3|NULL",
            ]
        );
    }

    #[tokio::test]
    async fn the_clause_names_columns_of_the_query() {
        let session = crate::plan::LakeSpaceSession::new();
        let batch = changes();
        let table = MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap();
        session
            .context()
            .register_table("changes", Arc::new(table))
            .unwrap();
        let plan = session
            .context()
            .state()
            .create_logical_plan("SELECT id, name, seq, op FROM changes")
            .await
            .unwrap();
        let spec =
            |keys: &[&str], sequence: &str, except: &[&str], delete: Option<&str>| ChangesSpec {
                keys: keys.iter().map(|k| k.to_string()).collect(),
                sequence: sequence.into(),
                delete: delete.map(Into::into),
                except: except.iter().map(|k| k.to_string()).collect(),
                scd_type: 1,
            };
        for (bad, message) in [
            (spec(&["nope"], "seq", &[], None), "key nope"),
            (spec(&["id"], "when", &[], None), "sequence column when"),
            (spec(&["id"], "seq", &["id"], None), "cannot leave out id"),
            (spec(&["id"], "seq", &[], Some("op")), "not BOOLEAN"),
        ] {
            let e = fold(&plan, &bad).await.unwrap_err();
            assert!(e.message.contains(message), "{}", e.message);
        }
    }
}
