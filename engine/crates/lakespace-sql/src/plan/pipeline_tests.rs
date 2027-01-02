//! Tests of a stream pipeline (grammar/pipelines.md §7a): `CREATE [OR
//! REPLACE] TEST t FOR STREAM PIPELINE p AS <query>`, `DROP TEST`, `SHOW
//! TESTS`, `EXECUTE TESTS` and `CALL SYSTEM$PIPELINE_TEST_REPORT('p')`.
//!
//! - **What a test is.** A query kept with its pipeline. It passes when it
//!   returns no row; each row it returns is one violation. The query is kept
//!   with every table named in full, so it means the same from any session,
//!   and it is planned again at every run under the running role, so a test
//!   never carries its creator's rights.
//! - **When it runs.** `EXECUTE TESTS` runs every test of the pipeline as
//!   the caller. After each refresh that publishes a new snapshot, the
//!   gateway runs them as the pipeline's own role. Each run is recorded
//!   with its state and its number of violations, never a value it read;
//!   `SHOW PIPELINE EVENTS` lists the runs with kind `pipeline_test`.
//! - **Who may.** Ownership of the pipeline creates and drops a test;
//!   `OPERATE` runs them; `MONITOR` or `OPERATE` lists them and their JUnit
//!   report. The rows a test reads are governed as any query's.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Instant, SystemTime};

use arrow::array::{ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::common::TableReference;
use futures::StreamExt;
use sqlparser::ast::ObjectName;

use crate::ast::{Call, CallArgument, PipelineTest, PipelineTestAction, Statement};
use crate::error::{ErrorCode, LakeSpaceError, Result};

use super::{LakeSpaceSession, ddl, engine_error, policy, views};

/// The runs each test keeps.
pub const RUNS_KEPT: usize = 100;
/// The violating rows `EXECUTE TESTS` shows of each failed test.
const SAMPLE_ROWS: usize = 3;
/// The characters of one shown row.
const SAMPLE_CHARS: usize = 300;

/// A test as its pipeline keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineTestDefinition {
    /// As the test's identifier folds.
    pub name: String,
    /// The query, every table named in full.
    pub query: String,
    pub created_by_role: String,
    pub created_at: Option<SystemTime>,
}

/// One run of one test. Never a value the query read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineTestRun {
    pub run_id: String,
    /// The pipeline's object ID.
    pub pipeline_id: String,
    pub test: String,
    /// `manual` or `refresh`.
    pub trigger: String,
    /// `passed`, `failed` or `error`.
    pub state: String,
    /// The rows the query returned.
    pub violations: i64,
    /// Set when the state is `error`.
    pub error_code: Option<String>,
    pub run_as_role: String,
    pub started_at: SystemTime,
    pub duration_ms: i64,
}

/// What `EXECUTE TESTS` shows of one run beyond its record: a few violating
/// rows, or the error's message. Shown to the caller, never stored.
struct Shown {
    run: PipelineTestRun,
    sample: Option<String>,
    message: Option<String>,
}

fn not_found(target: &TableReference) -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::ObjectNotFound,
        format!("stream pipeline {target} does not exist"),
    )
}

fn test_not_found(name: &str, target: &TableReference) -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::ObjectNotFound,
        format!("test {name} of stream pipeline {target} does not exist"),
    )
}

fn micros(at: Option<SystemTime>) -> Option<i64> {
    at.and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
        .map(|d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

fn timestamps(values: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from(values).with_timezone("UTC"))
}

fn timestamp_field(name: &str) -> Field {
    Field::new(
        name,
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        true,
    )
}

/// One row of a result as `column=value, ...`, cut at [`SAMPLE_CHARS`].
fn shown_row(batch: &RecordBatch, row: usize) -> String {
    let options = FormatOptions::default().with_null("NULL");
    let mut out = String::new();
    for (i, field) in batch.schema().fields().iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        let value = ArrayFormatter::try_new(batch.column(i).as_ref(), &options)
            .map(|f| f.value(row).to_string())
            .unwrap_or_else(|_| "?".into());
        let _ = write!(out, "{}={value}", field.name());
        if out.chars().count() > SAMPLE_CHARS {
            break;
        }
    }
    if out.chars().count() > SAMPLE_CHARS {
        out = out.chars().take(SAMPLE_CHARS).collect::<String>() + "...";
    }
    out
}

/// `text` with `&`, `<`, `>` and `"` written as XML entities.
fn xml(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            c if c.is_control() => out.push(' '),
            c => out.push(c),
        }
    }
    out
}

/// The JUnit XML of the newest run of each of `tests`: a test never run is
/// skipped, a failed one fails, an error is an error.
pub fn junit_report(
    pipeline: &TableReference,
    tests: &[PipelineTestDefinition],
    newest: &HashMap<String, PipelineTestRun>,
) -> String {
    let suite = xml(&pipeline.to_string());
    let count = |state: &str| {
        tests
            .iter()
            .filter(|t| newest.get(&t.name).is_some_and(|r| r.state == state))
            .count()
    };
    let skipped = tests
        .iter()
        .filter(|t| !newest.contains_key(&t.name))
        .count();
    let seconds: f64 = tests
        .iter()
        .filter_map(|t| newest.get(&t.name))
        .map(|r| r.duration_ms as f64 / 1000.0)
        .sum();
    let mut out = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    let _ = writeln!(
        out,
        "<testsuite name=\"{suite}\" tests=\"{}\" failures=\"{}\" errors=\"{}\" skipped=\"{skipped}\" time=\"{seconds:.3}\">",
        tests.len(),
        count("failed"),
        count("error"),
    );
    for t in tests {
        let name = xml(&t.name);
        match newest.get(&t.name) {
            None => {
                let _ = writeln!(
                    out,
                    "  <testcase classname=\"{suite}\" name=\"{name}\" time=\"0.000\">\n    <skipped message=\"not run yet\"/>\n  </testcase>"
                );
            }
            Some(r) => {
                let time = r.duration_ms as f64 / 1000.0;
                match r.state.as_str() {
                    "failed" => {
                        let rows = if r.violations == 1 { "row" } else { "rows" };
                        let _ = writeln!(
                            out,
                            "  <testcase classname=\"{suite}\" name=\"{name}\" time=\"{time:.3}\">\n    <failure type=\"violations\" message=\"{} {rows} broke the test\"/>\n  </testcase>",
                            r.violations
                        );
                    }
                    "error" => {
                        let code = xml(r.error_code.as_deref().unwrap_or("LAKESPACE_INTERNAL"));
                        let _ = writeln!(
                            out,
                            "  <testcase classname=\"{suite}\" name=\"{name}\" time=\"{time:.3}\">\n    <error type=\"{code}\" message=\"the test query failed with {code}\"/>\n  </testcase>"
                        );
                    }
                    _ => {
                        let _ = writeln!(
                            out,
                            "  <testcase classname=\"{suite}\" name=\"{name}\" time=\"{time:.3}\"/>"
                        );
                    }
                }
            }
        }
    }
    out.push_str("</testsuite>\n");
    out
}

/// A stream pipeline's name written as text, as the report procedure takes
/// it.
fn object_name_text(text: &str) -> Result<ObjectName> {
    let bad = || {
        LakeSpaceError::new(
            ErrorCode::InvalidProperty,
            "SYSTEM$PIPELINE_TEST_REPORT takes a stream pipeline's name",
        )
    };
    let dialect = crate::dialect::LakeSpaceDialect::new();
    let mut parser = sqlparser::parser::Parser::new(&dialect)
        .try_with_sql(text)
        .map_err(|_| bad())?;
    let object = parser.parse_object_name(false).map_err(|_| bad())?;
    if parser.peek_token().token != sqlparser::tokenizer::Token::EOF {
        return Err(bad());
    }
    Ok(object)
}

/// The newest run of each test among `runs` (newest first).
fn newest_runs(runs: Vec<PipelineTestRun>) -> HashMap<String, PipelineTestRun> {
    let mut newest = HashMap::new();
    for run in runs {
        newest.entry(run.test.clone()).or_insert(run);
    }
    newest
}

impl LakeSpaceSession {
    /// The live stream pipeline `name` and its ID, once the role holds one
    /// of `privileges` on it.
    async fn tested_pipeline(
        &self,
        name: &ObjectName,
        privileges: &[policy::Privilege],
    ) -> Result<(Arc<dyn ddl::TableDdl>, TableReference, String)> {
        let target = self.full_name(name)?;
        let object = policy::Securable::DynamicTable(target.clone());
        let mut denied = None;
        let mut allowed = false;
        for p in privileges {
            match self.authorize(*p, &object).await {
                Ok(()) => {
                    allowed = true;
                    break;
                }
                Err(e) if e.code == ErrorCode::PermissionDenied => denied = Some(e),
                Err(e) => return Err(e),
            }
        }
        if !allowed {
            return Err(denied.unwrap_or_else(|| not_found(&target)));
        }
        let hook = self
            .table_ddl
            .clone()
            .ok_or_else(|| ddl::unsupported("stream pipeline tests"))?;
        let id = hook
            .dynamic_status(target.catalog().unwrap_or_default(), Some(&target))
            .await?
            .into_iter()
            .find(|row| row.pipeline.is_some())
            .map(|row| row.id)
            .ok_or_else(|| not_found(&target))?;
        Ok((hook, target, id))
    }

    /// `CREATE | DROP TEST`, `EXECUTE TESTS` and `SHOW TESTS`.
    pub(crate) async fn run_pipeline_test(&self, t: &PipelineTest) -> Result<Option<RecordBatch>> {
        use policy::Privilege::{Monitor, Operate, Ownership};
        match &t.action {
            PipelineTestAction::Create {
                name,
                query,
                or_replace,
                if_not_exists,
            } => {
                let (hook, target, id) = self.tested_pipeline(&t.pipeline, &[Ownership]).await?;
                let Statement::Query(query) = &**query else {
                    return Err(LakeSpaceError::new(
                        ErrorCode::InvalidProperty,
                        "a test is one query",
                    ));
                };
                let mut query = (**query).clone();
                let mut names = HashMap::new();
                for written in views::table_names(&query) {
                    names.insert(
                        written.to_string(),
                        views::object_name(&self.full_name(&written)?),
                    );
                }
                views::rename(&mut query, &names);
                let text = query.to_string();
                // Planned, not run: the query must mean something to its
                // creator now.
                self.sql(&text).await?;
                let name = ddl::column_name(name);
                let (_, role, _) = self.refresh_context()?;
                let exists = hook
                    .pipeline_tests(&target, &id)
                    .await?
                    .iter()
                    .any(|existing| existing.name == name);
                if exists && *if_not_exists {
                    return Ok(None);
                }
                if exists && !*or_replace {
                    return Err(LakeSpaceError::new(
                        ErrorCode::ObjectExists,
                        format!("test {name} of stream pipeline {target} already exists"),
                    )
                    .with_hint("use CREATE OR REPLACE TEST to change it"));
                }
                let definition = PipelineTestDefinition {
                    name,
                    query: text,
                    created_by_role: role,
                    created_at: None,
                };
                hook.create_pipeline_test(&target, &id, &definition, *or_replace)
                    .await?;
                Ok(None)
            }
            PipelineTestAction::Drop { name, if_exists } => {
                let (hook, target, id) = self.tested_pipeline(&t.pipeline, &[Ownership]).await?;
                let name = ddl::column_name(name);
                if !hook.drop_pipeline_test(&target, &id, &name).await? && !*if_exists {
                    return Err(test_not_found(&name, &target));
                }
                Ok(None)
            }
            PipelineTestAction::Execute => {
                let (hook, target, id) = self.tested_pipeline(&t.pipeline, &[Operate]).await?;
                let shown = self.run_tests(&*hook, &target, &id, "manual").await?;
                executed_batch(&shown).map(Some)
            }
            PipelineTestAction::Show => {
                let (hook, target, id) = self
                    .tested_pipeline(&t.pipeline, &[Monitor, Operate])
                    .await?;
                let tests = hook.pipeline_tests(&target, &id).await?;
                let runs = hook
                    .pipeline_test_runs(
                        target.catalog().unwrap_or_default(),
                        std::slice::from_ref(&id),
                        tests.len().saturating_mul(RUNS_KEPT),
                    )
                    .await?;
                shown_tests(&target, &tests, &newest_runs(runs)).map(Some)
            }
        }
    }

    /// `CALL SYSTEM$PIPELINE_TEST_REPORT('<pipeline>')`: the JUnit XML of
    /// the newest run of each test.
    pub(crate) async fn pipeline_test_report(&self, c: &Call) -> Result<RecordBatch> {
        let [CallArgument::String(name)] = c.arguments.as_slice() else {
            return Err(LakeSpaceError::new(
                ErrorCode::InvalidProperty,
                "SYSTEM$PIPELINE_TEST_REPORT takes the stream pipeline's name, as a string",
            ));
        };
        let object = object_name_text(name)?;
        use policy::Privilege::{Monitor, Operate};
        let (hook, target, id) = self.tested_pipeline(&object, &[Monitor, Operate]).await?;
        let tests = hook.pipeline_tests(&target, &id).await?;
        let runs = hook
            .pipeline_test_runs(
                target.catalog().unwrap_or_default(),
                std::slice::from_ref(&id),
                tests.len().saturating_mul(RUNS_KEPT),
            )
            .await?;
        let report = junit_report(&target, &tests, &newest_runs(runs));
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "report",
                DataType::Utf8,
                false,
            )])),
            vec![Arc::new(StringArray::from(vec![report]))],
        )
        .map_err(|e| engine_error(e.into()))
    }

    /// Runs the tests of the stream pipeline `target` (object ID
    /// `pipeline_id`) after a refresh published, as this session's role
    /// (the pipeline's), and records each run. Returns how many did not
    /// pass; a pipeline without tests costs one catalog read.
    pub async fn run_tests_after_refresh(
        &self,
        target: &TableReference,
        pipeline_id: &str,
    ) -> Result<usize> {
        let Some(hook) = self.table_ddl.clone() else {
            return Ok(0);
        };
        let shown = self
            .run_tests(&*hook, target, pipeline_id, "refresh")
            .await?;
        Ok(shown.iter().filter(|s| s.run.state != "passed").count())
    }

    /// Runs each test of the pipeline in turn and records the runs.
    async fn run_tests(
        &self,
        hook: &dyn ddl::TableDdl,
        target: &TableReference,
        id: &str,
        trigger: &str,
    ) -> Result<Vec<Shown>> {
        let tests = hook.pipeline_tests(target, id).await?;
        if tests.is_empty() {
            return Ok(vec![]);
        }
        let (_, role, _) = self.refresh_context()?;
        let mut shown = Vec::with_capacity(tests.len());
        for test in &tests {
            let started_at = SystemTime::now();
            let clock = Instant::now();
            let outcome = Box::pin(self.run_one_test(&test.query)).await;
            let duration_ms = i64::try_from(clock.elapsed().as_millis()).unwrap_or(i64::MAX);
            let (state, violations, error_code, sample, message) = match outcome {
                Ok((0, _)) => ("passed", 0, None, None, None),
                Ok((n, rows)) => ("failed", n, None, Some(rows.join("\n")), None),
                Err(e) => (
                    "error",
                    0,
                    Some(e.code.as_str().to_owned()),
                    None,
                    Some(e.message.clone()),
                ),
            };
            shown.push(Shown {
                run: PipelineTestRun {
                    run_id: uuid::Uuid::now_v7().to_string(),
                    pipeline_id: id.to_owned(),
                    test: test.name.clone(),
                    trigger: trigger.to_owned(),
                    state: state.to_owned(),
                    violations,
                    error_code,
                    run_as_role: role.clone(),
                    started_at,
                    duration_ms,
                },
                sample,
                message,
            });
        }
        let runs: Vec<PipelineTestRun> = shown.iter().map(|s| s.run.clone()).collect();
        hook.record_pipeline_test_runs(target, id, &runs).await?;
        Ok(shown)
    }

    /// The rows the test query returns, counted, and the first few shown.
    async fn run_one_test(&self, query: &str) -> Result<(i64, Vec<String>)> {
        let frame = self.sql(query).await?;
        let mut stream = frame.execute_stream().await.map_err(engine_error)?;
        let mut count = 0i64;
        let mut sample = vec![];
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(engine_error)?;
            for row in 0..batch.num_rows() {
                if sample.len() == SAMPLE_ROWS {
                    break;
                }
                sample.push(shown_row(&batch, row));
            }
            count = count.saturating_add(i64::try_from(batch.num_rows()).unwrap_or(i64::MAX));
        }
        Ok((count, sample))
    }
}

/// The rows of `EXECUTE TESTS`.
fn executed_batch(shown: &[Shown]) -> Result<RecordBatch> {
    let schema = Schema::new(vec![
        Field::new("test", DataType::Utf8, false),
        Field::new("state", DataType::Utf8, false),
        Field::new("violations", DataType::Int64, false),
        Field::new("sample", DataType::Utf8, true),
        Field::new("error_code", DataType::Utf8, true),
        Field::new("error_message", DataType::Utf8, true),
        Field::new("duration_ms", DataType::Int64, false),
        Field::new("run_id", DataType::Utf8, false),
    ]);
    let text = |f: &dyn Fn(&Shown) -> Option<String>| -> ArrayRef {
        Arc::new(StringArray::from(shown.iter().map(f).collect::<Vec<_>>()))
    };
    let columns: Vec<ArrayRef> = vec![
        text(&|s| Some(s.run.test.clone())),
        text(&|s| Some(s.run.state.clone())),
        Arc::new(Int64Array::from(
            shown.iter().map(|s| s.run.violations).collect::<Vec<_>>(),
        )),
        text(&|s| s.sample.clone()),
        text(&|s| s.run.error_code.clone()),
        text(&|s| s.message.clone()),
        Arc::new(Int64Array::from(
            shown.iter().map(|s| s.run.duration_ms).collect::<Vec<_>>(),
        )),
        text(&|s| Some(s.run.run_id.clone())),
    ];
    RecordBatch::try_new(Arc::new(schema), columns).map_err(|e| engine_error(e.into()))
}

/// The rows of `SHOW TESTS`: each test with its newest run.
fn shown_tests(
    target: &TableReference,
    tests: &[PipelineTestDefinition],
    newest: &HashMap<String, PipelineTestRun>,
) -> Result<RecordBatch> {
    let schema = Schema::new(vec![
        timestamp_field("created_on"),
        Field::new("name", DataType::Utf8, false),
        Field::new("pipeline", DataType::Utf8, false),
        Field::new("query", DataType::Utf8, false),
        Field::new("created_by_role", DataType::Utf8, false),
        Field::new("last_state", DataType::Utf8, true),
        Field::new("last_violations", DataType::Int64, true),
        Field::new("last_trigger", DataType::Utf8, true),
        timestamp_field("last_run_on"),
    ]);
    let last = |t: &PipelineTestDefinition| newest.get(&t.name);
    let text = |f: &dyn Fn(&PipelineTestDefinition) -> Option<String>| -> ArrayRef {
        Arc::new(StringArray::from(tests.iter().map(f).collect::<Vec<_>>()))
    };
    let columns: Vec<ArrayRef> = vec![
        timestamps(tests.iter().map(|t| micros(t.created_at)).collect()),
        text(&|t| Some(t.name.clone())),
        text(&|_| Some(target.to_string())),
        text(&|t| Some(t.query.clone())),
        text(&|t| Some(t.created_by_role.clone())),
        text(&|t| last(t).map(|r| r.state.clone())),
        Arc::new(Int64Array::from(
            tests
                .iter()
                .map(|t| last(t).map(|r| r.violations))
                .collect::<Vec<_>>(),
        )),
        text(&|t| last(t).map(|r| r.trigger.clone())),
        timestamps(
            tests
                .iter()
                .map(|t| micros(last(t).map(|r| r.started_at)))
                .collect(),
        ),
    ];
    RecordBatch::try_new(Arc::new(schema), columns).map_err(|e| engine_error(e.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(test: &str, state: &str, violations: i64) -> PipelineTestRun {
        PipelineTestRun {
            run_id: "r".into(),
            pipeline_id: "p".into(),
            test: test.into(),
            trigger: "manual".into(),
            state: state.into(),
            violations,
            error_code: (state == "error").then(|| "LAKESPACE_OBJECT_NOT_FOUND".into()),
            run_as_role: "r".into(),
            started_at: SystemTime::UNIX_EPOCH,
            duration_ms: 1500,
        }
    }

    fn test(name: &str) -> PipelineTestDefinition {
        PipelineTestDefinition {
            name: name.into(),
            query: "SELECT 1".into(),
            created_by_role: "r".into(),
            created_at: None,
        }
    }

    #[test]
    fn junit_counts_each_newest_run_and_escapes_names() {
        let tests = [test("ok"), test("bad<1>"), test("broken"), test("new")];
        let newest = newest_runs(vec![
            run("ok", "passed", 0),
            run("bad<1>", "failed", 3),
            run("broken", "error", 0),
            run("ok", "failed", 9),
        ]);
        let xml = junit_report(&TableReference::full("d", "s", "p"), &tests, &newest);
        assert!(
            xml.contains("tests=\"4\" failures=\"1\" errors=\"1\" skipped=\"1\" time=\"4.500\"")
        );
        assert!(xml.contains("name=\"bad&lt;1&gt;\""));
        assert!(xml.contains("message=\"3 rows broke the test\""));
        assert!(xml.contains("<error type=\"LAKESPACE_OBJECT_NOT_FOUND\""));
        assert!(xml.contains("<skipped message=\"not run yet\"/>"));
        assert!(xml.contains("<testcase classname=\"d.s.p\" name=\"ok\" time=\"1.500\"/>"));
    }
}
