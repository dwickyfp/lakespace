//! A stream pipeline's `EXPECT` conditions (grammar/pipelines.md §7).
//!
//! Each condition is LakeSpace SQL over the result columns. It is compiled
//! once per run, against the target's columns and nothing else: the
//! compiler session holds no table but an empty one of those columns, so a
//! condition can read no other table. Every row the run would write is then
//! checked as it streams past:
//!
//! - a row whose condition is false fails the expectation; `NULL` passes,
//!   as a `CHECK` constraint's does;
//! - `keep` writes the row and counts it, `drop` leaves it out and counts
//!   it, `fail` fails the run before anything is committed.
//!
//! The counts of each run are recorded with its refresh and listed by
//! `SHOW PIPELINE EVENTS`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_expr::PhysicalExpr;
use lakespace_sql::error::{ErrorCode, LakeSpaceError, Result};
use lakespace_sql::plan::LakeSpaceSession;
use lakespace_sql::plan::dynamic::ExpectationSpec;

/// The table the conditions are compiled over.
const ROWS: &str = "lakespace_expected_rows";

/// What a failing row does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    Keep,
    Drop,
    Fail,
}

impl Action {
    fn parse(word: &str) -> Result<Self> {
        match word {
            "keep" => Ok(Action::Keep),
            "drop" => Ok(Action::Drop),
            "fail" => Ok(Action::Fail),
            other => Err(LakeSpaceError::new(
                ErrorCode::Internal,
                format!("a stream pipeline expectation has the unknown action {other}"),
            )),
        }
    }
}

struct Compiled {
    name: String,
    action: Action,
    condition: Arc<dyn PhysicalExpr>,
}

/// The compiled conditions of one run and the rows each has failed so far.
pub(crate) struct Expectations {
    compiled: Vec<Compiled>,
    failed: Mutex<BTreeMap<String, u64>>,
}

impl std::fmt::Debug for Expectations {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Expectations")
            .field(
                "names",
                &self.compiled.iter().map(|c| &c.name).collect::<Vec<_>>(),
            )
            .finish()
    }
}

fn refused(name: &str, e: &LakeSpaceError) -> LakeSpaceError {
    LakeSpaceError::new(
        e.code,
        format!("expectation {name} does not compile: {}", e.message),
    )
    .with_hint("an EXPECT condition reads only the pipeline's result columns")
}

impl Expectations {
    /// Compiles `specs` over rows of `output`. An empty list checks nothing.
    pub(crate) async fn compile(specs: &[ExpectationSpec], output: &SchemaRef) -> Result<Self> {
        let session = LakeSpaceSession::new();
        session
            .context()
            .register_table(
                ROWS,
                Arc::new(datafusion::catalog::empty::EmptyTable::new(output.clone())),
            )
            .map_err(lakespace_sql::plan::engine_error)?;
        let mut compiled = vec![];
        for spec in specs {
            let sql = format!("SELECT ({}) FROM {ROWS}", spec.condition);
            let statement = lakespace_sql::parse(&sql)
                .map_err(|e| refused(&spec.name, &e))?
                .pop()
                .ok_or_else(|| {
                    LakeSpaceError::new(ErrorCode::SyntaxError, "an empty EXPECT condition")
                })?;
            lakespace_sql::validate(&statement, &lakespace_sql::ValidationContext::default())
                .map_err(|e| refused(&spec.name, &e))?;
            let plan = session
                .plan(&statement)
                .await
                .map_err(|e| refused(&spec.name, &e))?;
            let LogicalPlan::Projection(projection) = &plan else {
                return Err(refused(
                    &spec.name,
                    &LakeSpaceError::new(ErrorCode::SyntaxError, "it is not one condition"),
                ));
            };
            let ([expr], LogicalPlan::TableScan(_)) =
                (projection.expr.as_slice(), projection.input.as_ref())
            else {
                return Err(refused(
                    &spec.name,
                    &LakeSpaceError::new(
                        ErrorCode::FeatureUnsupported,
                        "it reads more than the result row",
                    ),
                ));
            };
            let input = projection.input.schema();
            let condition = session
                .context()
                .state()
                .create_physical_expr(expr.clone(), input)
                .map_err(lakespace_sql::plan::engine_error)
                .map_err(|e| refused(&spec.name, &e))?;
            let ty = condition
                .data_type(output)
                .map_err(lakespace_sql::plan::engine_error)?;
            if ty != datafusion::arrow::datatypes::DataType::Boolean {
                return Err(refused(
                    &spec.name,
                    &LakeSpaceError::new(
                        ErrorCode::TypeMismatch,
                        format!("it is {ty}, not BOOLEAN"),
                    ),
                ));
            }
            compiled.push(Compiled {
                name: spec.name.clone(),
                action: Action::parse(&spec.action)?,
                condition,
            });
        }
        Ok(Self {
            compiled,
            failed: Mutex::new(BTreeMap::new()),
        })
    }

    /// `batch` without the rows a `drop` expectation fails, counting every
    /// failure; `LAKESPACE_CONSTRAINT_VIOLATION` when a `fail` one fails.
    pub(crate) fn check(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        if self.compiled.is_empty() || batch.num_rows() == 0 {
            return Ok(batch.clone());
        }
        let mut keep: Option<BooleanArray> = None;
        for c in &self.compiled {
            let value = c
                .condition
                .evaluate(batch)
                .and_then(|v| v.into_array(batch.num_rows()))
                .map_err(lakespace_sql::plan::engine_error)?;
            let value = value
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    LakeSpaceError::new(
                        ErrorCode::TypeMismatch,
                        "an EXPECT condition is not BOOLEAN",
                    )
                })?;
            // NULL passes; only false fails.
            let passed: BooleanArray = (0..value.len())
                .map(|i| Some(value.is_null(i) || value.value(i)))
                .collect();
            let failures = passed.false_count() as u64;
            if failures == 0 {
                continue;
            }
            if c.action == Action::Fail {
                return Err(LakeSpaceError::new(
                    ErrorCode::ConstraintViolation,
                    format!(
                        "{failures} result rows fail expectation {}; the run wrote nothing",
                        c.name
                    ),
                )
                .with_hint("fix the source rows, or give the expectation ON VIOLATION DROP ROW"));
            }
            *self
                .failed
                .lock()
                .expect("expectation counts")
                .entry(c.name.clone())
                .or_default() += failures;
            if c.action == Action::Drop {
                keep = Some(match keep {
                    None => passed,
                    Some(k) => datafusion::arrow::compute::and(&k, &passed)
                        .map_err(|e| lakespace_sql::plan::engine_error(e.into()))?,
                });
            }
        }
        match keep {
            None => Ok(batch.clone()),
            Some(k) => filter_record_batch(batch, &k)
                .map_err(|e| lakespace_sql::plan::engine_error(e.into())),
        }
    }

    /// Each expectation with its action and the rows it failed, in order.
    pub(crate) fn counts(&self) -> Vec<(String, &'static str, u64)> {
        let failed = self.failed.lock().expect("expectation counts");
        self.compiled
            .iter()
            .map(|c| {
                (
                    c.name.clone(),
                    match c.action {
                        Action::Keep => "keep",
                        Action::Drop => "drop",
                        Action::Fail => "fail",
                    },
                    failed.get(&c.name).copied().unwrap_or(0),
                )
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    fn spec(name: &str, condition: &str, action: &str) -> ExpectationSpec {
        ExpectationSpec {
            name: name.into(),
            condition: condition.into(),
            action: action.into(),
        }
    }

    fn rows() -> (SchemaRef, RecordBatch) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("city", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![Some(1), Some(-2), None, Some(4)])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("b"),
                    Some("c"),
                    None,
                ])),
            ],
        )
        .unwrap();
        (schema, batch)
    }

    fn run<F: std::future::Future<Output = ()> + Send + 'static>(f: F) {
        std::thread::Builder::new()
            .stack_size(64 << 20)
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(f)
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn drop_leaves_out_failing_rows_keep_counts_them_and_null_passes() {
        run(async {
            let (schema, batch) = rows();
            let e = Expectations::compile(
                &[
                    spec("positive", "id > 0", "drop"),
                    spec("named", "city IS NOT NULL", "keep"),
                ],
                &schema,
            )
            .await
            .unwrap();
            let out = e.check(&batch).unwrap();
            let ids = out.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            // -2 fails `positive`; NULL passes; 4 fails only `named`.
            assert_eq!(ids.iter().collect::<Vec<_>>(), [Some(1), None, Some(4)]);
            assert_eq!(
                e.counts(),
                [("positive".into(), "drop", 1), ("named".into(), "keep", 1)]
            );
            e.check(&batch).unwrap();
            assert_eq!(e.counts()[0].2, 2, "counts add up across batches");
        });
    }

    #[test]
    fn fail_refuses_the_rows_and_bad_conditions_do_not_compile() {
        run(async {
            let (schema, batch) = rows();
            let e = Expectations::compile(&[spec("positive", "id > 0", "fail")], &schema)
                .await
                .unwrap();
            let err = e.check(&batch).unwrap_err();
            assert_eq!(err.code, ErrorCode::ConstraintViolation);
            assert!(err.message.contains("positive"), "{}", err.message);
            for condition in [
                "missing > 0",
                "id + 1",
                "id IN (SELECT id FROM other_table)",
            ] {
                let err = Expectations::compile(&[spec("bad", condition, "drop")], &schema)
                    .await
                    .unwrap_err();
                assert!(
                    err.message.contains("expectation bad"),
                    "{condition}: {err:?}"
                );
            }
        });
    }
}
