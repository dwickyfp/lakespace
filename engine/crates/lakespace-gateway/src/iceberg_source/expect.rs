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
//!   it, `quarantine` leaves it out, counts it and sends it to its
//!   quarantine table, `fail` fails the run before anything is committed.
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
    Quarantine,
}

impl Action {
    fn parse(word: &str) -> Result<Self> {
        match word {
            "keep" => Ok(Action::Keep),
            "drop" => Ok(Action::Drop),
            "fail" => Ok(Action::Fail),
            "quarantine" => Ok(Action::Quarantine),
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
    /// For `quarantine`, the table the failing rows go to.
    quarantine: Option<String>,
}

/// The rows one run sends to one quarantine table, with the expectation
/// each failed.
pub(crate) struct Quarantined {
    pub table: String,
    pub expectation: String,
    pub rows: RecordBatch,
}

/// The compiled conditions of one run and the rows each has failed so far.
pub(crate) struct Expectations {
    compiled: Vec<Compiled>,
    failed: Mutex<BTreeMap<String, u64>>,
    quarantined: Mutex<Vec<Quarantined>>,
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
            let action = Action::parse(&spec.action)?;
            if (action == Action::Quarantine) != spec.quarantine.is_some() {
                return Err(LakeSpaceError::new(
                    ErrorCode::Internal,
                    format!("expectation {} has no quarantine table", spec.name),
                ));
            }
            compiled.push(Compiled {
                name: spec.name.clone(),
                action,
                condition,
                quarantine: spec.quarantine.clone(),
            });
        }
        Ok(Self {
            compiled,
            failed: Mutex::new(BTreeMap::new()),
            quarantined: Mutex::new(vec![]),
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
            if let (Action::Quarantine, Some(table)) = (c.action, &c.quarantine) {
                let failing = datafusion::arrow::compute::not(&passed)
                    .map_err(|e| lakespace_sql::plan::engine_error(e.into()))?;
                self.quarantined
                    .lock()
                    .expect("quarantined rows")
                    .push(Quarantined {
                        table: table.clone(),
                        expectation: c.name.clone(),
                        rows: filter_record_batch(batch, &failing)
                            .map_err(|e| lakespace_sql::plan::engine_error(e.into()))?,
                    });
            }
            if matches!(c.action, Action::Drop | Action::Quarantine) {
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

    /// The rows a `quarantine` expectation took out so far.
    pub(crate) fn take_quarantined(&self) -> Vec<Quarantined> {
        std::mem::take(&mut *self.quarantined.lock().expect("quarantined rows"))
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
                        Action::Quarantine => "quarantine",
                    },
                    failed.get(&c.name).copied().unwrap_or(0),
                )
            })
            .collect()
    }
}

/// The columns a quarantine table may have besides the result's: filled
/// with the expectation's name and the refresh's ID.
const EXPECTATION_COLUMN: &str = "expectation";
const RUN_COLUMN: &str = "run_id";

impl super::IcebergDdl {
    /// At `CREATE`: each quarantine table exists and can take the result's
    /// rows (every column it has that the result lacks, but `expectation`
    /// and `run_id`, allows NULL).
    pub(super) async fn check_quarantine_tables(
        &self,
        specs: &[ExpectationSpec],
        output: &SchemaRef,
    ) -> Result<()> {
        use lakespace_sql::plan::dml::TableWrite;
        for spec in specs {
            let Some(name) = &spec.quarantine else {
                continue;
            };
            let parts: Vec<&str> = name.splitn(3, '.').collect();
            let [db, schema, table] = parts.as_slice() else {
                return Err(LakeSpaceError::new(
                    ErrorCode::Internal,
                    "a quarantine table name is not database.schema.table",
                ));
            };
            let reference = datafusion::common::TableReference::full(*db, *schema, *table);
            let columns = self.insert_target(&reference).await?.ok_or_else(|| {
                LakeSpaceError::new(
                    ErrorCode::ObjectNotFound,
                    format!("quarantine table {name} does not exist"),
                )
                .with_hint("create the table first, with the pipeline's result columns")
            })?;
            for c in &columns {
                let known = output.field_with_name(&c.name).is_ok()
                    || c.name == EXPECTATION_COLUMN
                    || c.name == RUN_COLUMN;
                if !known && !c.nullable {
                    return Err(LakeSpaceError::new(
                        ErrorCode::ConstraintViolation,
                        format!(
                            "quarantine table {name} column {} is NOT NULL and the result has no such column",
                            c.name
                        ),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Appends each quarantine table's rows, as the refresh's owner role
    /// (`INSERT` on the table). A column of the result's name gets its
    /// value, `expectation` and `run_id` the expectation and the refresh;
    /// any other column must allow NULL. One append per table.
    pub(super) async fn write_quarantined(
        &self,
        session: &LakeSpaceSession,
        run_id: &str,
        quarantined: Vec<Quarantined>,
    ) -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, StringArray, new_null_array};
        use lakespace_sql::plan::dml::TableWrite;
        let mut by_table: BTreeMap<String, Vec<Quarantined>> = BTreeMap::new();
        for q in quarantined.into_iter().filter(|q| q.rows.num_rows() > 0) {
            by_table.entry(q.table.clone()).or_default().push(q);
        }
        for (name, parts) in by_table {
            let mut segments = name.splitn(3, '.');
            let (Some(db), Some(schema), Some(table)) =
                (segments.next(), segments.next(), segments.next())
            else {
                return Err(LakeSpaceError::new(
                    ErrorCode::Internal,
                    "a quarantine table name is not database.schema.table",
                ));
            };
            let reference = datafusion::common::TableReference::full(db, schema, table);
            session.authorize_refresh_insert(&reference).await?;
            let columns = self.insert_target(&reference).await?.ok_or_else(|| {
                LakeSpaceError::new(
                    ErrorCode::ObjectNotFound,
                    format!("quarantine table {name} does not exist"),
                )
            })?;
            let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(
                columns
                    .iter()
                    .map(|c| {
                        datafusion::arrow::datatypes::Field::new(
                            &c.name,
                            c.data_type.clone(),
                            c.nullable,
                        )
                    })
                    .collect::<Vec<_>>(),
            ));
            let mut batches = vec![];
            for part in &parts {
                let n = part.rows.num_rows();
                let mut values: Vec<ArrayRef> = vec![];
                for c in &columns {
                    let value: ArrayRef = if let Some(found) = part.rows.column_by_name(&c.name) {
                        datafusion::arrow::compute::cast(found, &c.data_type).map_err(|_| {
                            LakeSpaceError::new(
                                ErrorCode::TypeMismatch,
                                format!(
                                    "quarantine table {name} column {} cannot hold the result's values",
                                    c.name
                                ),
                            )
                        })?
                    } else if c.name == EXPECTATION_COLUMN || c.name == RUN_COLUMN {
                        let text = if c.name == EXPECTATION_COLUMN {
                            part.expectation.as_str()
                        } else {
                            run_id
                        };
                        datafusion::arrow::compute::cast(
                            &(Arc::new(StringArray::from(vec![text; n])) as ArrayRef),
                            &c.data_type,
                        )
                        .map_err(|e| lakespace_sql::plan::engine_error(e.into()))?
                    } else if c.nullable {
                        new_null_array(&c.data_type, n)
                    } else {
                        return Err(LakeSpaceError::new(
                            ErrorCode::ConstraintViolation,
                            format!(
                                "quarantine table {name} column {} is NOT NULL and the result has no such column",
                                c.name
                            ),
                        ));
                    };
                    values.push(value);
                }
                batches.push(
                    RecordBatch::try_new(schema.clone(), values)
                        .map_err(|e| lakespace_sql::plan::engine_error(e.into()))?,
                );
            }
            let stream: datafusion::execution::SendableRecordBatchStream = Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    schema,
                    futures::stream::iter(batches.into_iter().map(Ok)),
                ),
            );
            self.insert(&reference, false, stream, &[]).await?;
        }
        Ok(())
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
            quarantine: (action == "quarantine").then(|| "lake.s.bad_rows".into()),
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
    fn quarantine_takes_the_failing_rows_out_with_their_expectation() {
        run(async {
            let (schema, batch) = rows();
            let e = Expectations::compile(&[spec("positive", "id > 0", "quarantine")], &schema)
                .await
                .unwrap();
            let out = e.check(&batch).unwrap();
            assert_eq!(out.num_rows(), 3);
            let q = e.take_quarantined();
            assert_eq!(q.len(), 1);
            assert_eq!(
                (q[0].table.as_str(), q[0].expectation.as_str()),
                ("lake.s.bad_rows", "positive")
            );
            let ids = q[0]
                .rows
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(ids.iter().collect::<Vec<_>>(), [Some(-2)]);
            assert!(e.take_quarantined().is_empty(), "taken once");
            assert_eq!(e.counts(), [("positive".into(), "quarantine", 1)]);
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
