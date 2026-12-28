//! `COPY INTO table [(columns)] FROM @stage[/path] property*`
//! (grammar/pipelines.md §2).
//!
//! - **Privileges.** `INSERT` on the table and `READ` on the stage (or
//!   their ownership), checked before any file is read; a stage the role
//!   may not see is `LAKESPACE_OBJECT_NOT_FOUND`.
//! - **Files.** The stage's files below the reference's path, narrowed by
//!   `PATTERN` (a regular expression that must match the whole path
//!   below the stage), at most [`MAX_FILES`] per statement. The statement's
//!   `FORMAT` applies, else the stage's; CSV, Parquet and JSON (one record
//!   per line) are read.
//! - **Each file once.** The load records the files it loaded in the same
//!   commit as their rows, keyed by stage, path, size and ETag
//!   ([`file_key`]). A file the table's history records is skipped, and so
//!   is a file whose status the history cannot tell because older
//!   snapshots expired; `FORCE = TRUE` loads both.
//! - **Columns.** By position onto the listed columns (all columns without
//!   a list), or by name with `MATCH_BY_NAME = TRUE`, cast to the column
//!   types; CSV values are read as text first. A column the files do not
//!   fill gets `NULL`.
//! - **One commit.** Every loaded file's rows commit as one snapshot, on
//!   the table version whose history was checked, after the stage is
//!   checked unchanged. `ON_ERROR = ABORT` (the default) fails the
//!   statement on the first error and commits nothing; `ON_ERROR =
//!   SKIP_FILE` leaves out each file with an error and reports it;
//!   `ON_ERROR = CONTINUE` leaves out each row whose value does not cast to
//!   its column or that leaves a `NOT NULL` column empty, counts it, and
//!   loads the rest of the file. A file that cannot be read at all is left
//!   out as under `SKIP_FILE`.
//! - The result has one row per file: `file`, `status` (`LOADED`,
//!   `PARTIALLY_LOADED`, `LOAD_FAILED`, `SKIPPED`), `rows_loaded`,
//!   `rows_skipped` and `note`.
//! - **History.** A load that read at least one file is recorded in the
//!   load history ([`super::loads`]) once it committed or failed, with
//!   where its first rejected row is (`ON_ERROR = CONTINUE` reads each file
//!   in order for that) but never a value.
//! - Not served yet: loading from a query over a stage, and the
//!   `SKIP_ROWS`, `ENCODING` and `STRIP_OUTER_ARRAY` format options.
//!   Unloading (`COPY INTO @stage`) is [`super::unload`].

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::TableReference;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::{
    ColumnarValue, Expr, LogicalPlan, LogicalPlanBuilder, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, TryCast, Volatility, col, lit, when,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::{CsvReadOptions, DataFrame, JsonReadOptions, ParquetReadOptions};
use futures::{StreamExt, TryStreamExt};
use sha2::{Digest, Sha256};
use sqlparser::ast::Ident;

use crate::ast::{Copy, CopySource, Property, PropertyValue};
use crate::error::{ErrorCode, LakeSpaceError, Result};

use super::dml::{InsertColumn, TableWrite};
use super::merge::MergeBase;
use super::stages::{self, FileFormat, FormatType, ResolvedStage, StageAccess, StagedFile};
use super::{LakeSpaceSession, engine_error, policy};

/// The most files one `COPY INTO` loads.
pub const MAX_FILES: usize = 1000;

/// A `COPY INTO` target as the store reads it, at one version.
#[derive(Debug, Clone)]
pub struct CopyTarget {
    /// The version the load commits on.
    pub base: MergeBase,
    pub columns: Vec<InsertColumn>,
    /// The [`file_key`]s that version's history records as loaded.
    pub loaded: BTreeSet<String>,
    /// When each of [`Self::loaded`] was last loaded, as far as the kept
    /// history tells (`CLEAN_SOURCE` waits its retention from then).
    pub loaded_at: std::collections::BTreeMap<String, SystemTime>,
    /// Whether the history reaches back to the table's first snapshot.
    pub complete: bool,
    /// When the oldest snapshot of the history was made.
    pub since: Option<SystemTime>,
}

/// The files a load wrote, known once its rows are read.
#[derive(Debug, Clone, Default)]
pub struct LoadedFiles(Arc<Mutex<Vec<String>>>);

impl LoadedFiles {
    /// The [`file_key`]s of the files whose rows were all read. Complete
    /// once the rows stream ends.
    pub fn keys(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn push(&self, key: String) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(key);
    }
}

/// The key a load records for a file: its stage's object ID, its path in
/// the stage, its size and its ETag, hashed (32 hex digits).
pub fn file_key(stage_id: &str, file: &StagedFile) -> String {
    let mut h = Sha256::new();
    for part in [
        stage_id,
        &file.path,
        &file.size.to_string(),
        file.etag.as_deref().unwrap_or(""),
    ] {
        h.update(part.as_bytes());
        h.update([0]);
    }
    h.finalize()[..16]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OnError {
    Abort,
    SkipFile,
    Continue,
}

/// The properties of a `COPY INTO` table.
#[derive(Debug)]
pub(super) struct Options {
    pattern: Option<String>,
    format: Option<FileFormat>,
    on_error: OnError,
    match_by_name: bool,
    force: bool,
    /// The most not yet loaded files one statement loads; the others wait
    /// for the next one (`MAX_FILES_PER_RUN`).
    pub(super) max_files: Option<usize>,
    /// Auto Loader: schema inference and evolution
    /// (`SCHEMA_EVOLUTION_MODE` and the options that go with it).
    pub(super) auto: Option<super::autoload::AutoLoad>,
    /// `CLEAN_SOURCE`: what becomes of a loaded file once its retention
    /// has passed.
    clean: Clean,
    /// `CLEAN_SOURCE_RETENTION`.
    clean_retention: std::time::Duration,
}

/// What `CLEAN_SOURCE` does with a file the table loaded.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Clean {
    Off,
    Delete,
    /// To this folder of the same stage.
    Move(String),
}

/// How long a loaded file stays before `CLEAN_SOURCE` removes or moves it,
/// unless `CLEAN_SOURCE_RETENTION` says otherwise.
pub const CLEAN_RETENTION: std::time::Duration = std::time::Duration::from_secs(30 * 86_400);

fn unsupported(what: &str) -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::FeatureUnsupported,
        format!("{what} is not served yet"),
    )
}

fn invalid(message: impl Into<String>) -> LakeSpaceError {
    LakeSpaceError::new(ErrorCode::InvalidProperty, message)
}

impl Options {
    pub(super) fn format(&self) -> Option<&FileFormat> {
        self.format.as_ref()
    }

    /// `PATTERN`, anchored to the whole path below the stage.
    pub(super) fn pattern(&self) -> Result<Option<regex::Regex>> {
        self.pattern
            .as_deref()
            .map(|p| {
                regex::Regex::new(&format!("^(?:{p})$"))
                    .map_err(|_| invalid("PATTERN is not a regular expression"))
            })
            .transpose()
    }
}

pub(super) fn options(properties: &[Property]) -> Result<Options> {
    let mut o = Options {
        pattern: None,
        format: None,
        on_error: OnError::Abort,
        match_by_name: false,
        force: false,
        max_files: None,
        auto: None,
        clean: Clean::Off,
        clean_retention: CLEAN_RETENTION,
    };
    let mut clean = None;
    let mut move_to = None;
    let mut retention = None;
    let mut auto = super::autoload::AutoOptions::default();
    let mut match_by_name = None;
    for p in properties {
        if auto.take(p)? {
            continue;
        }
        match (p.key.as_str(), &p.value) {
            ("PATTERN", PropertyValue::String(s)) => o.pattern = Some(s.clone()),
            ("FORMAT", PropertyValue::Nested(f)) => o.format = Some(stages::file_format(f)?),
            ("ON_ERROR", PropertyValue::Name(n)) => {
                o.on_error = match n.to_string().to_ascii_uppercase().as_str() {
                    "ABORT" => OnError::Abort,
                    "SKIP_FILE" => OnError::SkipFile,
                    "CONTINUE" => OnError::Continue,
                    other => {
                        return Err(invalid(format!(
                            "ON_ERROR is ABORT, SKIP_FILE or CONTINUE, not {other}"
                        )));
                    }
                }
            }
            ("MATCH_BY_NAME", PropertyValue::Boolean(b)) => match_by_name = Some(*b),
            ("FORCE", PropertyValue::Boolean(b)) => o.force = *b,
            ("CLEAN_SOURCE", PropertyValue::Name(n)) => {
                clean = Some(n.to_string().to_ascii_uppercase());
            }
            ("CLEAN_SOURCE_MOVE_TO", PropertyValue::String(path)) => {
                move_to =
                    Some(stages::stage_path(path)?.ok_or_else(|| {
                        invalid("CLEAN_SOURCE_MOVE_TO names a folder of the stage")
                    })?);
            }
            ("CLEAN_SOURCE_RETENTION", PropertyValue::Duration(d)) => {
                retention = Some(super::maintenance::seconds(d, "CLEAN_SOURCE_RETENTION")?);
            }
            ("MAX_FILES_PER_RUN", PropertyValue::Number(n)) => {
                o.max_files = Some(
                    n.parse::<usize>()
                        .ok()
                        .filter(|n| (1..=MAX_FILES).contains(n))
                        .ok_or_else(|| {
                            invalid(format!(
                                "MAX_FILES_PER_RUN is a number from 1 to {MAX_FILES}"
                            ))
                        })?,
                );
            }
            ("MAX_FILE_SIZE", _) => {
                return Err(invalid("MAX_FILE_SIZE applies to unloading only"));
            }
            (key, _) => return Err(invalid(format!("{key} is not a COPY INTO option here"))),
        }
    }
    o.auto = auto.finish()?;
    o.clean = match (clean.as_deref(), move_to) {
        (None | Some("OFF"), None) => Clean::Off,
        (Some("DELETE"), None) => Clean::Delete,
        (Some("MOVE"), Some(folder)) => Clean::Move(folder),
        (Some("MOVE"), None) => {
            return Err(invalid("CLEAN_SOURCE = MOVE needs CLEAN_SOURCE_MOVE_TO"));
        }
        (_, Some(_)) => {
            return Err(invalid(
                "CLEAN_SOURCE_MOVE_TO goes with CLEAN_SOURCE = MOVE",
            ));
        }
        (Some(other), None) => {
            return Err(invalid(format!(
                "CLEAN_SOURCE is OFF, DELETE or MOVE, not {other}"
            )));
        }
    };
    match (retention, &o.clean) {
        (Some(_), Clean::Off) => {
            return Err(invalid(
                "CLEAN_SOURCE_RETENTION goes with CLEAN_SOURCE = DELETE or MOVE",
            ));
        }
        (Some(r), _) => o.clean_retention = r,
        (None, _) => {}
    }
    o.match_by_name = match (match_by_name, &o.auto) {
        (Some(false), Some(_)) => {
            return Err(LakeSpaceError::new(
                ErrorCode::PropertyConflict,
                "SCHEMA_EVOLUTION_MODE matches columns by name; MATCH_BY_NAME = FALSE cannot be combined with it",
            ));
        }
        (_, Some(_)) => true,
        (by_name, None) => by_name.unwrap_or(false),
    };
    Ok(o)
}

/// Refuses the format options the reader does not serve.
pub(super) fn readable(f: &FileFormat) -> Result<()> {
    match f.format_type {
        FormatType::Avro | FormatType::Orc => {
            return Err(unsupported(&format!(
                "loading TYPE = {}",
                f.format_type.as_str()
            )));
        }
        FormatType::Csv | FormatType::Json | FormatType::Parquet => {}
    }
    if f.skip_rows.is_some_and(|n| n > 0) {
        return Err(unsupported("SKIP_ROWS"));
    }
    if f.encoding
        .as_deref()
        .is_some_and(|e| !matches!(e.to_ascii_uppercase().as_str(), "UTF8" | "UTF-8"))
    {
        return Err(unsupported("an ENCODING other than UTF8"));
    }
    if f.strip_outer_array == Some(true) {
        return Err(unsupported("STRIP_OUTER_ARRAY = TRUE"));
    }
    for (name, value) in [("DELIMITER", &f.delimiter), ("QUOTE", &f.quote)] {
        if value.as_ref().is_some_and(|v| v.len() != 1) {
            return Err(invalid(format!("{name} is one single-byte character")));
        }
    }
    Ok(())
}

/// What became of one file.
struct Outcome {
    path: String,
    status: &'static str,
    rows: Arc<AtomicU64>,
    /// Rows left out under `ON_ERROR = CONTINUE`.
    skipped: Arc<AtomicU64>,
    note: Arc<Mutex<Option<String>>>,
    /// The error code of a file that failed; the load history keeps it in
    /// place of the note, which may quote a value.
    code: Arc<Mutex<Option<&'static str>>>,
    /// The first row `ON_ERROR = CONTINUE` left out.
    first: Arc<Mutex<Option<Rejected>>>,
}

/// A row left out: its 1-based number among the file's data rows, the
/// target column and why.
#[derive(Debug, Clone)]
struct Rejected {
    row: u64,
    column: String,
    reason: String,
}

/// Why a row was left out, as `castable_rows` codes it.
const DOES_NOT_CAST: u8 = 1;
const EMPTY_NOT_NULL: u8 = 2;

impl Outcome {
    fn new(path: &str, status: &'static str, note: Option<String>) -> Self {
        Self {
            path: path.to_owned(),
            status,
            rows: Arc::default(),
            skipped: Arc::default(),
            note: Arc::new(Mutex::new(note)),
            code: Arc::default(),
            first: Arc::default(),
        }
    }

    /// The file's entry in the load log: never an engine message.
    fn logged(&self, failed: bool) -> super::loads::LoadFile {
        let (status, note) = self.report();
        let code = *self.code.lock().unwrap_or_else(|p| p.into_inner());
        let (status, note) = match (failed, status) {
            // Nothing of a failed load committed.
            (true, "SKIPPED") => ("SKIPPED", note),
            (true, _) => ("LOAD_FAILED", code.map(str::to_owned)),
            (false, "LOAD_FAILED") => (
                "LOAD_FAILED",
                Some(code.unwrap_or("LAKESPACE_INTERNAL").to_owned()),
            ),
            (false, status) => (status, note),
        };
        let counted = |n: &AtomicU64| if failed { 0 } else { n.load(Ordering::Relaxed) };
        super::loads::LoadFile {
            file: self.path.clone(),
            status: status.to_owned(),
            rows_loaded: counted(self.rows.as_ref()),
            rows_rejected: counted(self.skipped.as_ref()),
            note,
        }
    }

    fn note(&self) -> Option<String> {
        self.note
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// The reported status and note: a loaded file with an error failed,
    /// and one with skipped rows loaded in part.
    fn report(&self) -> (&'static str, Option<String>) {
        let note = self.note();
        let skipped = self.skipped.load(Ordering::Relaxed);
        match (self.status, note) {
            ("LOADED", Some(note)) => ("LOAD_FAILED", Some(note)),
            ("LOADED", None) if skipped > 0 => (
                "PARTIALLY_LOADED",
                Some(format!(
                    "{skipped} {} not cast to {} column or left a NOT NULL column empty",
                    if skipped == 1 { "row did" } else { "rows did" },
                    if skipped == 1 { "its" } else { "their" },
                )),
            ),
            (status, note) => (status, note),
        }
    }
}

fn result(outcomes: &[Outcome]) -> Result<RecordBatch> {
    let schema = Schema::new(vec![
        Field::new("file", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, false),
        Field::new("rows_loaded", DataType::Int64, false),
        Field::new("rows_skipped", DataType::Int64, false),
        Field::new("note", DataType::Utf8, true),
    ]);
    let reports: Vec<_> = outcomes.iter().map(Outcome::report).collect();
    let count = |n: fn(&Outcome) -> &AtomicU64| -> ArrayRef {
        Arc::new(Int64Array::from(
            outcomes
                .iter()
                .map(|o| n(o).load(Ordering::Relaxed) as i64)
                .collect::<Vec<_>>(),
        ))
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(
            outcomes.iter().map(|o| o.path.clone()).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            reports
                .iter()
                .map(|(status, _)| *status)
                .collect::<Vec<_>>(),
        )),
        count(|o| &o.rows),
        count(|o| &o.skipped),
        Arc::new(StringArray::from(
            reports
                .into_iter()
                .map(|(_, note)| note)
                .collect::<Vec<_>>(),
        )),
    ];
    RecordBatch::try_new(Arc::new(schema), columns).map_err(|e| engine_error(e.into()))
}

impl LakeSpaceSession {
    /// Runs `COPY INTO` a table and returns one row per file.
    pub(super) async fn run_copy(&self, copy: &Copy) -> Result<RecordBatch> {
        let Copy::Load {
            table,
            columns,
            from,
            properties,
        } = copy
        else {
            return Err(LakeSpaceError::new(
                ErrorCode::Internal,
                "a COPY INTO stage reached the load",
            ));
        };
        let CopySource::Stage(stage_ref) = from else {
            return Err(unsupported("COPY INTO from a query over a stage"));
        };
        let o = options(properties)?;
        let pattern = o.pattern()?;
        let reference = self.full_name(table)?;
        if o.auto.is_some() && !columns.is_empty() {
            return Err(unsupported("a column list with SCHEMA_EVOLUTION_MODE")
                .with_hint("the files' columns go to the table's by name"));
        }
        let hook = self.table_write.clone().ok_or_else(|| {
            LakeSpaceError::new(
                ErrorCode::FeatureUnsupported,
                format!("the database of {reference} does not take writes"),
            )
        })?;
        // Auto Loader makes a table that does not exist: the role then
        // needs CREATE on the schema, and owns the table it makes.
        let mut target = match o.auto {
            Some(_) => hook.copy_target(&reference).await?,
            None => None,
        };
        let insert = policy::Securable::Table(reference.clone());
        if o.auto.is_none() || target.is_some() {
            self.authorize(policy::Privilege::Insert, &insert).await?;
        }
        let stage = self.resolve_stage(stage_ref, StageAccess::Read).await?;
        if let Some(history) = &self.query_history {
            history.copy_from_stage(&stage.id);
        }
        let format = o
            .format
            .clone()
            .or_else(|| stage.format.clone())
            .ok_or_else(|| invalid("COPY INTO needs a FORMAT, from the statement or the stage"))?;
        readable(&format)?;
        if o.auto.is_some() {
            by_name_format(&format)?;
        }
        // CLEAN_SOURCE removes files: WRITE on the stage, checked first.
        let cleaning = match &o.clean {
            Clean::Off => None,
            clean => Some(self.clean_stage(stage_ref, &stage, clean).await?),
        };

        // The files below the reference, oldest first.
        let mut files: Vec<StagedFile> = self
            .stage_files(&stage)
            .await?
            .into_iter()
            .filter(|f| pattern.as_ref().is_none_or(|p| p.is_match(&f.path)))
            .collect();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        let store = self.open_stage_store(&stage).await?;

        match &o.auto {
            None => target = hook.copy_target(&reference).await?,
            Some(auto) if target.is_none() => {
                self.create_inferred_table(
                    &reference,
                    auto,
                    &store,
                    &files,
                    &format,
                    stage.path.as_deref(),
                )
                .await?;
                target = hook.copy_target(&reference).await?;
                self.authorize(policy::Privilege::Insert, &insert).await?;
            }
            Some(_) => {}
        }
        let mut target = target.ok_or_else(|| {
            LakeSpaceError::new(
                ErrorCode::ObjectNotFound,
                format!("table {reference} does not exist"),
            )
        })?;

        let mut outcomes = vec![];
        let mut loading = vec![];
        for f in &files {
            let key = file_key(&stage.id, f);
            let uncertain = !target.complete
                && f.last_modified
                    .is_none_or(|m| target.since.is_none_or(|since| m < since));
            if o.force {
                loading.push((f, key));
            } else if target.loaded.contains(&key) {
                outcomes.push(Outcome::new(
                    &f.path,
                    "SKIPPED",
                    Some("already loaded".into()),
                ));
            } else if uncertain {
                outcomes.push(Outcome::new(
                    &f.path,
                    "SKIPPED",
                    Some("whether it was loaded is no longer known; FORCE = TRUE loads it".into()),
                ));
            } else {
                loading.push((f, key));
            }
        }
        match o.max_files {
            Some(max) if loading.len() > max => {
                // The oldest first; the others wait for the next load.
                loading.sort_by(|(a, _), (b, _)| {
                    a.last_modified
                        .cmp(&b.last_modified)
                        .then_with(|| a.path.cmp(&b.path))
                });
                let waiting = loading.split_off(max);
                loading.sort_by(|(a, _), (b, _)| a.path.cmp(&b.path));
                self.leave_notice(format!(
                    "{} more {} wait for the next load (MAX_FILES_PER_RUN = {max})",
                    waiting.len(),
                    if waiting.len() == 1 { "file" } else { "files" }
                ));
            }
            None if loading.len() > MAX_FILES => {
                return Err(LakeSpaceError::new(
                    ErrorCode::ResourceExhausted,
                    format!(
                        "COPY INTO loads at most {MAX_FILES} files; the stage holds {} to load",
                        loading.len()
                    ),
                )
                .with_hint("narrow the files with a path or PATTERN, or set MAX_FILES_PER_RUN"));
            }
            _ => {}
        }
        // CLEAN_SOURCE: the files this table loaded in an earlier commit,
        // retention ago or more, that this statement does not load again.
        let now = SystemTime::now();
        let to_clean: Vec<&StagedFile> = match &cleaning {
            None => vec![],
            Some(_) => files
                .iter()
                .filter(|f| {
                    !loading.iter().any(|(l, _)| l.path == f.path)
                        && target
                            .loaded_at
                            .get(&file_key(&stage.id, f))
                            .and_then(|at| now.duration_since(*at).ok())
                            .is_some_and(|age| age >= o.clean_retention)
                })
                .collect(),
        };
        if loading.is_empty() {
            if let Some(cleaning) = &cleaning {
                self.clean_files(cleaning, &stage, &to_clean, &mut outcomes)
                    .await;
            }
            return result(&outcomes);
        }
        let started = SystemTime::now();
        let attempt = async {
            // Each file as its own plan; Auto Loader evolves the table first.
            let mut opened = vec![];
            for (f, key) in loading {
                let df = self.read_files(vec![store.location(f)], &format).await?;
                let mut df = null_if(df, &format)?;
                if let Some(auto) = &o.auto {
                    df = auto.with_partitions(df, f, stage.path.as_deref(), false, |k| {
                        auto.fills_partition(k, &target.columns, false)
                    })?;
                }
                opened.push((f, key, df));
            }
            if let Some(auto) = &o.auto {
                opened = self
                    .evolve(
                        &reference,
                        auto,
                        &o,
                        &format,
                        &hook,
                        &mut target,
                        opened,
                        &mut outcomes,
                    )
                    .await?;
            }
            let slots: Vec<usize> = if columns.is_empty() {
                (0..target.columns.len()).collect()
            } else {
                listed(&reference, &target.columns, columns)?
            };
            self.load_files(
                &o,
                &reference,
                &stage,
                &target,
                &slots,
                opened,
                &hook,
                &mut outcomes,
            )
            .await
        }
        .await;
        drop(store);
        outcomes.sort_by(|a, b| a.path.cmp(&b.path));
        let record = self.load_record(
            &reference,
            &stage,
            &outcomes,
            attempt.as_ref().err(),
            started,
        );
        let recorded = hook
            .record_load(reference.catalog().unwrap_or_default(), &record)
            .await;
        attempt?;
        if let Some(cleaning) = &cleaning {
            self.clean_files(cleaning, &stage, &to_clean, &mut outcomes)
                .await;
        }
        let batch = result(&outcomes)?;
        if recorded.is_err() {
            return with_warning(batch, super::loads::UNRECORDED);
        }
        Ok(batch)
    }

    /// The load's record ([`super::loads`]): never a value it read.
    fn load_record(
        &self,
        table: &TableReference,
        stage: &ResolvedStage,
        outcomes: &[Outcome],
        failure: Option<&LakeSpaceError>,
        started: SystemTime,
    ) -> super::loads::LoadRecord {
        let failed = failure.is_some();
        let files: Vec<_> = outcomes.iter().map(|o| o.logged(failed)).collect();
        let first_rejected = (!failed)
            .then(|| {
                outcomes.iter().find_map(|o| {
                    let first = o.first.lock().unwrap_or_else(|p| p.into_inner()).clone()?;
                    // A file that failed loaded none of its rows.
                    (o.report().0 == "PARTIALLY_LOADED").then_some((o, first))
                })
            })
            .flatten()
            .map(|(o, first)| super::loads::FirstRejected {
                file: o.path.clone(),
                row: first.row,
                column: first.column.clone(),
                reason: first.reason.clone(),
            });
        super::loads::LoadRecord {
            load_id: self
                .query_id()
                .unwrap_or_else(|| uuid::Uuid::now_v7().to_string()),
            table: table.clone(),
            stage: stage.name.clone(),
            user: self.user.clone().unwrap_or_default(),
            role: self.role.clone().unwrap_or_default(),
            run: self.task_run(),
            pipe: None,
            state: super::loads::LoadRecord::state_of(&files, failed).to_owned(),
            error_code: failure.map(|e| e.code.as_str().to_owned()),
            rows_loaded: files.iter().map(|f| f.rows_loaded).sum(),
            rows_rejected: files.iter().map(|f| f.rows_rejected).sum(),
            first_rejected,
            files,
            started_at: started,
            finished_at: SystemTime::now(),
        }
    }

    /// Commits the rows of the `opened` files as one snapshot; `outcomes`
    /// gains each file's.
    #[allow(clippy::too_many_arguments)]
    async fn load_files(
        &self,
        o: &Options,
        reference: &TableReference,
        stage: &ResolvedStage,
        target: &CopyTarget,
        slots: &[usize],
        opened: Vec<(&StagedFile, String, DataFrame)>,
        hook: &Arc<dyn TableWrite>,
        outcomes: &mut Vec<Outcome>,
    ) -> Result<()> {
        if opened.is_empty() {
            return Ok(());
        }
        let cluster = hook.cluster_keys(reference).await?;
        let loaded = LoadedFiles::default();
        let mut streams = vec![];
        for (f, key, df) in opened {
            let (plan, file_slots) = match &o.auto {
                Some(auto) => auto.file_plan(df, &target.columns, f)?,
                None => self.file_columns(df, &target.columns, slots, o.match_by_name, &f.path)?,
            };
            let outcome = Outcome::new(&f.path, "LOADED", None);
            let plan = match o.on_error {
                OnError::Continue => castable_rows(plan, &target.columns, &file_slots, &outcome)?,
                OnError::Abort | OnError::SkipFile => plan,
            };
            let ordered = o.on_error == OnError::Continue;
            let rows = self
                .shaped_rows(plan, None, &target.columns, &file_slots, ordered, &cluster)
                .await?;
            streams.push(FileRows {
                rows,
                key,
                count: outcome.rows.clone(),
                skipped: outcome.skipped.clone(),
                note: outcome.note.clone(),
                code: outcome.code.clone(),
                first: outcome.first.clone(),
            });
            outcomes.push(outcome);
        }
        let schema = Arc::new(Schema::new(
            target
                .columns
                .iter()
                .map(InsertColumn::field)
                .collect::<Vec<_>>(),
        ));
        let rows = chained(streams, o.on_error, loaded.clone());
        let check = self.stage_check(stage)?;
        let checked = rows.chain(futures::stream::once(check).filter_map(|r| async move {
            match r {
                Ok(()) => None,
                Err(e) => Some(Err(datafusion::error::DataFusionError::External(Box::new(
                    e,
                )))),
            }
        }));
        hook.copy(
            reference,
            &target.base,
            Box::pin(RecordBatchStreamAdapter::new(schema, checked)),
            &loaded,
        )
        .await
        .map(|_| ())
    }

    /// `CLEAN_SOURCE`: the stage resolved for `WRITE` (the privilege is
    /// checked now), after checking that it can take the change: an
    /// external stage is read-only, and `MOVE` goes to a folder outside the
    /// one the load reads, so a moved file is never loaded again.
    async fn clean_stage(
        &self,
        stage_ref: &crate::ast::StageRef,
        read: &ResolvedStage,
        clean: &Clean,
    ) -> Result<Cleaning> {
        if !matches!(read.location, stages::StageLocation::Internal { .. }) {
            return Err(unsupported("CLEAN_SOURCE on an external stage")
                .with_hint("an external stage's files are read-only in LakeSpace"));
        }
        if let Clean::Move(to) = clean {
            let Some(folder) = &read.path else {
                return Err(invalid(
                    "CLEAN_SOURCE = MOVE needs the load to read a folder of the stage, \
                     so the files it moves stay outside the load",
                ));
            };
            if to == folder || to.starts_with(&format!("{folder}/")) {
                return Err(invalid(format!(
                    "CLEAN_SOURCE_MOVE_TO {to} is inside the folder {folder} the load reads"
                )));
            }
        }
        let write = self.resolve_stage(stage_ref, StageAccess::Write).await?;
        Ok(Cleaning {
            write,
            clean: clean.clone(),
        })
    }

    /// Removes or moves `files`, which the table loaded, and says so in
    /// their outcome's note. The load has committed: a file that cannot be
    /// removed or moved stays where it is for the next load to try, and
    /// the statement's notice counts them.
    async fn clean_files(
        &self,
        cleaning: &Cleaning,
        read: &ResolvedStage,
        files: &[&StagedFile],
        outcomes: &mut [Outcome],
    ) {
        if files.is_empty() {
            return;
        }
        let mut done: Vec<(String, String)> = vec![];
        let mut failed = 0usize;
        let storage = self.stage_storage.clone();
        let cleaned = async {
            let storage = storage.ok_or_else(|| unsupported("removing the files of a stage"))?;
            let mut removable: Vec<(String, String)> = vec![];
            match &cleaning.clean {
                Clean::Off => return Ok(()),
                Clean::Delete => {
                    removable = files
                        .iter()
                        .map(|f| (f.path.clone(), "deleted".to_owned()))
                        .collect();
                }
                Clean::Move(to) => {
                    let source = self.stage_store(read).await?;
                    let target = self.stage_store(&cleaning.write).await?;
                    let folder = read.path.as_deref().unwrap_or_default();
                    for f in files {
                        let below = f
                            .path
                            .strip_prefix(&format!("{folder}/"))
                            .unwrap_or(&f.path);
                        let moved = format!("{to}/{below}");
                        match copy_file(&source, &target, &f.path, &moved).await {
                            Ok(()) => removable.push((f.path.clone(), format!("moved to {moved}"))),
                            Err(_) => failed += 1,
                        }
                    }
                }
            }
            if removable.is_empty() {
                return Ok(());
            }
            self.check_stage(&cleaning.write).await?;
            let paths: Vec<String> = removable.iter().map(|(p, _)| p.clone()).collect();
            storage.remove(&cleaning.write, &paths).await?;
            done = removable;
            Ok::<_, LakeSpaceError>(())
        }
        .await;
        if cleaned.is_err() {
            failed = files.len() - done.len();
        }
        for (path, what) in &done {
            if let Some(o) = outcomes.iter_mut().find(|o| &o.path == path) {
                let note = o.note().unwrap_or_default();
                *o.note.lock().unwrap_or_else(|p| p.into_inner()) = Some(
                    format!("{note}; {what}")
                        .trim_start_matches("; ")
                        .to_owned(),
                );
            }
        }
        if failed > 0 {
            self.leave_notice(format!(
                "{failed} loaded {} could not be cleaned (CLEAN_SOURCE); the next load tries again",
                if failed == 1 { "file" } else { "files" }
            ));
        }
    }

    /// The stage's store, registered with the session's runtime until the
    /// returned guard drops.
    pub(super) async fn open_stage_store(&self, stage: &ResolvedStage) -> Result<OpenStore> {
        let store = self.stage_store(stage).await?;
        let url = ObjectStoreUrl::parse(format!(
            "lakespace-stage://{}",
            uuid::Uuid::now_v7().simple()
        ))
        .map_err(engine_error)?;
        let runtime = self.ctx.runtime_env();
        runtime.register_object_store(url.as_ref(), store.store.clone());
        Ok(OpenStore {
            runtime,
            url,
            root: store.root,
        })
    }

    /// Auto Loader: creates `reference` from the columns of up to
    /// [`super::autoload::SAMPLE_FILES`] of `files`, oldest first, with the
    /// hints and the columns the load fills. Needs `CREATE` on the schema;
    /// the active role owns the table. A table another load made meanwhile
    /// is kept.
    pub(super) async fn create_inferred_table(
        &self,
        reference: &TableReference,
        auto: &super::autoload::AutoLoad,
        store: &OpenStore,
        files: &[StagedFile],
        format: &FileFormat,
        base: Option<&str>,
    ) -> Result<()> {
        self.authorize(
            policy::Privilege::Create,
            &policy::Securable::Schema {
                database: reference.catalog().unwrap_or_default().to_owned(),
                schema: reference.schema().unwrap_or_default().to_owned(),
            },
        )
        .await?;
        let ddl = self.table_ddl.clone().ok_or_else(|| {
            LakeSpaceError::new(
                ErrorCode::FeatureUnsupported,
                format!("the database of table {reference} does not take DDL"),
            )
        })?;
        let mut sample: Vec<&StagedFile> = files.iter().collect();
        sample.sort_by(|a, b| {
            a.last_modified
                .cmp(&b.last_modified)
                .then_with(|| a.path.cmp(&b.path))
        });
        sample.truncate(super::autoload::SAMPLE_FILES);
        let mut schemas = vec![];
        for f in sample {
            let df = self.read_inferring(store.location(f), format, auto).await?;
            let df = auto.with_partitions(df, f, base, auto.infer_types, |k| {
                auto.fills_partition(k, &[], true)
            })?;
            schemas.push(
                df.schema()
                    .fields()
                    .iter()
                    .map(|f| f.as_ref().clone())
                    .collect::<Vec<Field>>(),
            );
        }
        let columns = auto.table_columns(&schemas, format.format_type)?;
        let count = columns.len();
        let definition = super::ddl::NewTable {
            columns,
            partition_by: vec![],
            owner_role: self.role.clone(),
            comment: None,
            retention_days: None,
            parquet_compression: None,
            primary_key: vec![],
            cluster_by: vec![],
            checks: vec![],
        };
        match ddl.create_table(reference, &definition).await {
            Ok(created) => {
                self.leave_created(created);
                self.leave_notice(super::autoload::created_notice(reference, count));
                Ok(())
            }
            // Another load made it first: this one loads into it.
            Err(e) if e.code == ErrorCode::ObjectExists => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// A file read with its column types inferred: CSV values typed when
    /// `INFER_COLUMN_TYPES = TRUE`, else as [`Self::read_files`] reads it.
    async fn read_inferring(
        &self,
        location: String,
        format: &FileFormat,
        auto: &super::autoload::AutoLoad,
    ) -> Result<DataFrame> {
        if format.format_type == FormatType::Csv && auto.infer_types {
            let byte = |s: &Option<String>, d: u8| s.as_ref().map_or(d, |s| s.as_bytes()[0]);
            let csv = CsvReadOptions::new()
                .has_header(format.header.unwrap_or(false))
                .delimiter(byte(&format.delimiter, b','))
                .quote(byte(&format.quote, b'"'))
                .file_extension("");
            return self
                .ctx
                .read_csv(vec![location], csv)
                .await
                .map_err(engine_error);
        }
        self.read_files(vec![location], format).await
    }

    /// Auto Loader: the table takes what the `opened` files need before
    /// their rows load. Under `ADD_NEW_COLUMNS` it gains the file columns
    /// it lacks; under every mode the rescued data and metadata columns
    /// the load fills. `FAIL_ON_NEW_COLUMNS` fails each file with a column
    /// the table lacks, as `ON_ERROR` says. Adding columns needs `ALTER`
    /// on the table; `target` is read again after.
    #[allow(clippy::too_many_arguments)]
    async fn evolve<'f>(
        &self,
        reference: &TableReference,
        auto: &super::autoload::AutoLoad,
        o: &Options,
        format: &FileFormat,
        hook: &Arc<dyn TableWrite>,
        target: &mut CopyTarget,
        opened: Vec<(&'f StagedFile, String, DataFrame)>,
        outcomes: &mut Vec<Outcome>,
    ) -> Result<Vec<(&'f StagedFile, String, DataFrame)>> {
        use super::autoload::Evolution;
        let has = |columns: &[InsertColumn], name: &str| {
            columns.iter().any(|c| c.name.eq_ignore_ascii_case(name))
        };
        let mut adding: Vec<super::ddl::NewColumn> = auto
            .filled_columns()
            .into_iter()
            .filter(|c| !has(&target.columns, &c.name))
            .collect();
        let mut kept = vec![];
        // Columns the files' types widen, with their new type.
        let mut widening: Vec<(String, crate::types::LakeSpaceType)> = vec![];
        for (f, key, df) in opened {
            let fields: Vec<Field> = df
                .schema()
                .fields()
                .iter()
                .map(|f| f.as_ref().clone())
                .collect();
            let new = auto.new_columns(&fields, &target.columns);
            if auto.mode == Evolution::AddNewColumnsWithTypeWidening
                && auto.types_given(format.format_type)
            {
                for field in &fields {
                    let Some(column) = target.columns.iter().find(|t| {
                        !auto.reserved(&t.name) && t.name.eq_ignore_ascii_case(field.name())
                    }) else {
                        continue;
                    };
                    let (Some(from), to) = (
                        super::types::lakespace_type(&column.field()),
                        super::autoload::inferred_type(field),
                    ) else {
                        continue;
                    };
                    let wider = |a: &crate::types::LakeSpaceType,
                                 b: &crate::types::LakeSpaceType| {
                        a != b && super::ddl::promotable(&column.name, a, b).is_ok()
                    };
                    match widening.iter_mut().find(|(n, _)| *n == column.name) {
                        Some((_, current)) if wider(current, &to) => *current = to,
                        Some(_) => {}
                        None if wider(&from, &to) => widening.push((column.name.clone(), to)),
                        None => {}
                    }
                }
            }
            match auto.mode {
                Evolution::AddNewColumns | Evolution::AddNewColumnsWithTypeWidening => {
                    for field in new {
                        if !adding
                            .iter()
                            .any(|c| c.name.eq_ignore_ascii_case(field.name()))
                        {
                            adding.push(super::autoload::new_column(
                                field.name(),
                                auto.column_type(field, format.format_type),
                            ));
                        }
                    }
                }
                Evolution::FailOnNewColumns if !new.is_empty() => {
                    let names: Vec<&str> = new.iter().map(|f| f.name().as_str()).collect();
                    let e = LakeSpaceError::new(
                        ErrorCode::TypeMismatch,
                        format!(
                            "file {} has columns table {reference} does not have: {}",
                            f.path,
                            names.join(", ")
                        ),
                    )
                    .with_hint("add the columns to the table, or use SCHEMA_EVOLUTION_MODE = ADD_NEW_COLUMNS");
                    if o.on_error == OnError::Abort {
                        return Err(e);
                    }
                    let outcome = Outcome::new(&f.path, "LOAD_FAILED", Some(e.message.clone()));
                    *outcome.code.lock().unwrap_or_else(|p| p.into_inner()) = Some(e.code.as_str());
                    outcomes.push(outcome);
                    continue;
                }
                Evolution::Rescue | Evolution::FailOnNewColumns | Evolution::None => {}
            }
            kept.push((f, key, df));
        }
        if adding.is_empty() && widening.is_empty() {
            return Ok(kept);
        }
        self.authorize(
            policy::Privilege::Alter,
            &policy::Securable::Table(reference.clone()),
        )
        .await?;
        let ddl = self.table_ddl.clone().ok_or_else(|| {
            LakeSpaceError::new(
                ErrorCode::FeatureUnsupported,
                format!("the database of table {reference} does not take DDL"),
            )
        })?;
        for c in &adding {
            super::ddl::storable(&c.data_type)?;
            if let Err(e) = ddl
                .alter_table(reference, &super::ddl::TableChange::AddColumn(c.clone()))
                .await
            {
                // Another load may have added it first.
                let now = hook.copy_target(reference).await?;
                if !now.is_some_and(|t| has(&t.columns, &c.name)) {
                    return Err(e);
                }
            }
        }
        for (column, to) in &widening {
            ddl.alter_table(
                reference,
                &super::ddl::TableChange::SetDataType {
                    column: column.clone(),
                    to: to.clone(),
                },
            )
            .await?;
        }
        *target = hook.copy_target(reference).await?.ok_or_else(|| {
            LakeSpaceError::new(
                ErrorCode::ObjectNotFound,
                format!("table {reference} does not exist"),
            )
        })?;
        let mut changes = vec![];
        if !adding.is_empty() {
            changes.push(format!(
                "gained {} {}: {}",
                adding.len(),
                if adding.len() == 1 {
                    "column"
                } else {
                    "columns"
                },
                adding
                    .iter()
                    .map(|c| c.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        if !widening.is_empty() {
            changes.push(format!(
                "widened {}",
                widening
                    .iter()
                    .map(|(c, t)| format!("{c} to {t}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        self.leave_notice(format!("table {reference} {}", changes.join("; ")));
        Ok(kept)
    }

    /// Staged files as one plan: CSV columns read as text.
    pub(super) async fn read_files(
        &self,
        locations: Vec<String>,
        format: &FileFormat,
    ) -> Result<DataFrame> {
        let ctx = &self.ctx;
        match format.format_type {
            FormatType::Csv => {
                let byte = |s: &Option<String>, d: u8| s.as_ref().map_or(d, |s| s.as_bytes()[0]);
                let csv = || {
                    CsvReadOptions::new()
                        .has_header(format.header.unwrap_or(false))
                        .delimiter(byte(&format.delimiter, b','))
                        .quote(byte(&format.quote, b'"'))
                        .file_extension("")
                };
                let inferred = ctx
                    .read_csv(locations.clone(), csv())
                    .await
                    .map_err(engine_error)?;
                let text = Schema::new(
                    inferred
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| Field::new(f.name(), DataType::Utf8, true))
                        .collect::<Vec<_>>(),
                );
                ctx.read_csv(locations, csv().schema(&text))
                    .await
                    .map_err(engine_error)
            }
            FormatType::Parquet => ctx
                .read_parquet(locations, ParquetReadOptions::default().file_extension(""))
                .await
                .map_err(engine_error),
            FormatType::Json => ctx
                .read_json(locations, JsonReadOptions::default().file_extension(""))
                .await
                .map_err(engine_error),
            FormatType::Avro | FormatType::Orc => Err(unsupported("this format")),
        }
    }

    /// The plan of a file's columns, and the target column of each.
    fn file_columns(
        &self,
        df: DataFrame,
        target: &[InsertColumn],
        slots: &[usize],
        by_name: bool,
        path: &str,
    ) -> Result<(datafusion::logical_expr::LogicalPlan, Vec<usize>)> {
        let names: Vec<String> = df
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        if !by_name {
            if names.len() != slots.len() {
                return Err(LakeSpaceError::new(
                    ErrorCode::TypeMismatch,
                    format!(
                        "file {path} has {} columns; the COPY loads {}",
                        names.len(),
                        slots.len()
                    ),
                ));
            }
            return Ok((df.into_unoptimized_plan(), slots.to_vec()));
        }
        // By name: the file columns the table has, ignoring case.
        let mut kept = vec![];
        let mut file_slots = vec![];
        for name in &names {
            if let Some(i) = target
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(name))
                && slots.contains(&i)
            {
                if file_slots.contains(&i) {
                    return Err(LakeSpaceError::new(
                        ErrorCode::AmbiguousName,
                        format!("file {path} has column {name} twice"),
                    ));
                }
                kept.push(col(datafusion::common::Column::from_name(name.clone())));
                file_slots.push(i);
            }
        }
        if kept.is_empty() {
            return Err(LakeSpaceError::new(
                ErrorCode::ColumnNotFound,
                format!("file {path} has no column of the table"),
            ));
        }
        let df = df.select(kept).map_err(engine_error)?;
        Ok((df.into_unoptimized_plan(), file_slots))
    }

    /// A check, run once every row is read, that `stage` is unchanged.
    fn stage_check(
        &self,
        stage: &ResolvedStage,
    ) -> Result<impl std::future::Future<Output = Result<()>> + Send + 'static> {
        let catalog = self.stage_catalog()?;
        let stage = stage.clone();
        Ok(async move { stages::still_current(catalog.as_ref(), &stage).await })
    }
}

/// A stage's store registered with a session's runtime; dropping it
/// removes the registration.
pub(super) struct OpenStore {
    runtime: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    url: ObjectStoreUrl,
    root: datafusion::object_store::path::Path,
}

impl OpenStore {
    /// Where the plan reads `file`.
    pub(super) fn location(&self, file: &StagedFile) -> String {
        format!(
            "{}{}",
            self.url.as_str(),
            datafusion::object_store::path::Path::from(format!("{}/{}", self.root, file.path))
        )
    }
}

impl Drop for OpenStore {
    fn drop(&mut self) {
        let _ = self
            .runtime
            .object_store_registry
            .deregister_store(self.url.as_ref());
    }
}

/// The stage `CLEAN_SOURCE` changes, resolved for `WRITE`, and what it does.
struct Cleaning {
    write: ResolvedStage,
    clean: Clean,
}

/// Copies the stage file `from` (read with `source`) to `to` (written with
/// `target`), streaming it in parts.
async fn copy_file(
    source: &stages::StageStore,
    target: &stages::StageStore,
    from: &str,
    to: &str,
) -> Result<()> {
    use datafusion::object_store::{ObjectStoreExt, WriteMultipart};
    let failed = |_| {
        LakeSpaceError::new(
            ErrorCode::StorageUnavailable,
            format!("file {from} could not be moved to {to}"),
        )
    };
    let read = datafusion::object_store::path::Path::from(format!("{}/{from}", source.root));
    let written = datafusion::object_store::path::Path::from(format!("{}/{to}", target.root));
    let mut parts = source.store.get(&read).await.map_err(failed)?.into_stream();
    let upload = target.store.put_multipart(&written).await.map_err(failed)?;
    let mut writer = WriteMultipart::new(upload);
    while let Some(part) = parts.next().await {
        match part {
            Ok(bytes) => writer.write(&bytes),
            Err(e) => {
                let _ = writer.abort().await;
                return Err(failed(e));
            }
        }
    }
    writer.finish().await.map_err(failed)?;
    Ok(())
}

/// Auto Loader reads columns by name: a CSV file needs its header line.
pub(super) fn by_name_format(f: &FileFormat) -> Result<()> {
    if f.format_type == FormatType::Csv && f.header != Some(true) {
        return Err(invalid(
            "SCHEMA_EVOLUTION_MODE reads CSV columns by name; the FORMAT needs HEADER = TRUE",
        ));
    }
    Ok(())
}

/// The target column of each listed column.
fn listed(
    table: &TableReference,
    target: &[InsertColumn],
    columns: &[Ident],
) -> Result<Vec<usize>> {
    let mut slots = vec![];
    for c in columns {
        let i = target
            .iter()
            .position(|t| {
                if c.quote_style.is_some() {
                    t.name == c.value
                } else {
                    t.name.eq_ignore_ascii_case(&c.value)
                }
            })
            .ok_or_else(|| {
                LakeSpaceError::new(
                    ErrorCode::ColumnNotFound,
                    format!("table {table} has no column {}", c.value),
                )
            })?;
        if slots.contains(&i) {
            return Err(LakeSpaceError::new(
                ErrorCode::AmbiguousName,
                format!("column {} is named twice", target[i].name),
            ));
        }
        slots.push(i);
    }
    Ok(slots)
}

/// CSV text in `NULL_IF` reads as `NULL`.
pub(super) fn null_if(df: DataFrame, format: &FileFormat) -> Result<DataFrame> {
    let Some(values) = format.null_if.as_ref().filter(|v| !v.is_empty()) else {
        return Ok(df);
    };
    if format.format_type != FormatType::Csv {
        return Ok(df);
    }
    let exprs: Vec<Expr> = df
        .schema()
        .fields()
        .iter()
        .map(|f| {
            let c = col(datafusion::common::Column::from_name(f.name().clone()));
            when(
                c.clone()
                    .in_list(values.iter().map(|v| lit(v.clone())).collect(), false),
                lit(datafusion::common::ScalarValue::Utf8(None)),
            )
            .otherwise(c)
            .map(|e| e.alias(f.name()))
        })
        .collect::<datafusion::error::Result<_>>()
        .map_err(engine_error)?;
    df.select(exprs).map_err(engine_error)
}

/// `plan` without the rows that would not load: a value that does not cast
/// to its column, or no value for a `NOT NULL` column. `outcome` counts
/// them as they are read and keeps the first one's place, so the plan must
/// run as one partition (`shaped_rows` with `ordered`). A column with an
/// extension type (`VARIANT`) takes any value its conversion rule takes;
/// one it refuses fails the file.
fn castable_rows(
    plan: LogicalPlan,
    target: &[InsertColumn],
    slots: &[usize],
    outcome: &Outcome,
) -> Result<LogicalPlan> {
    // Per column: 0 when the value loads, else why it does not.
    let mut codes = vec![];
    for (column, slot) in plan.schema().columns().into_iter().zip(slots) {
        let t = &target[*slot];
        let value = Expr::Column(column);
        let casts = if t.extension.is_empty() {
            value.clone().is_null().or(Expr::TryCast(TryCast::new(
                Box::new(value.clone()),
                t.data_type.clone(),
            ))
            .is_not_null())
        } else {
            lit(true)
        };
        let mut code = if t.nullable {
            when(!casts, lit(DOES_NOT_CAST as i8))
        } else {
            when(value.is_null(), lit(EMPTY_NOT_NULL as i8)).when(!casts, lit(DOES_NOT_CAST as i8))
        };
        codes.push(code.otherwise(lit(0i8)).map_err(engine_error)?);
    }
    if codes.is_empty() {
        codes.push(lit(0i8));
    }
    let counted = ScalarUDF::new_from_impl(CountRejected {
        rejected: outcome.skipped.clone(),
        seen: Arc::default(),
        first: outcome.first.clone(),
        columns: slots
            .iter()
            .map(|s| {
                let t = &target[*s];
                (t.name.clone(), super::types::type_name(&t.field()))
            })
            .collect(),
        signature: Signature::variadic_any(Volatility::Volatile),
    });
    LogicalPlanBuilder::from(plan)
        .filter(counted.call(codes))
        .and_then(|b| b.build())
        .map_err(engine_error)
}

/// Takes each row's per-column codes, passes whether the row loads, counts
/// the rows it rejects and keeps the first one's place. Volatile, so the
/// filter that holds it runs once per row and is never pushed into a file
/// scan.
#[derive(Debug)]
struct CountRejected {
    rejected: Arc<AtomicU64>,
    /// Rows seen before this batch, for row numbers.
    seen: Arc<AtomicU64>,
    first: Arc<Mutex<Option<Rejected>>>,
    /// The target column of each argument: its name and SQL type.
    columns: Vec<(String, String)>,
    signature: Signature,
}

impl PartialEq for CountRejected {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.rejected, &other.rejected)
    }
}

impl Eq for CountRejected {}

impl std::hash::Hash for CountRejected {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.rejected).hash(state);
    }
}

impl ScalarUDFImpl for CountRejected {
    fn name(&self) -> &str {
        "lakespace$count_rejected"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::error::Result<ColumnarValue> {
        let rows = args.number_rows;
        let codes = args
            .args
            .iter()
            .map(|a| a.to_array(rows))
            .collect::<datafusion::error::Result<Vec<_>>>()?;
        let codes: Vec<&arrow::array::Int8Array> = codes
            .iter()
            .map(|c| c.as_primitive::<arrow::datatypes::Int8Type>())
            .collect();
        let seen = self.seen.fetch_add(rows as u64, Ordering::Relaxed);
        let mut verdict = Vec::with_capacity(rows);
        let mut rejected = 0u64;
        for row in 0..rows {
            let failed = codes
                .iter()
                .enumerate()
                .find(|(_, c)| c.is_null(row) || c.value(row) != 0);
            if let Some((arg, c)) = failed {
                rejected += 1;
                let mut first = self.first.lock().unwrap_or_else(|p| p.into_inner());
                if first.is_none() {
                    let (name, data_type) = self
                        .columns
                        .get(arg)
                        .cloned()
                        .unwrap_or_else(|| (format!("column {}", arg + 1), String::new()));
                    let empty = !c.is_null(row) && c.value(row) as u8 == EMPTY_NOT_NULL;
                    *first = Some(Rejected {
                        row: seen + row as u64 + 1,
                        column: name,
                        reason: if empty {
                            "is empty for a NOT NULL column".to_owned()
                        } else {
                            format!("does not cast to {data_type}")
                        },
                    });
                }
            }
            verdict.push(failed.is_none());
        }
        self.rejected.fetch_add(rejected, Ordering::Relaxed);
        Ok(ColumnarValue::Array(Arc::new(
            arrow::array::BooleanArray::from(verdict),
        )))
    }
}

/// One file's rows and where its outcome is kept.
struct FileRows {
    rows: SendableRecordBatchStream,
    key: String,
    count: Arc<AtomicU64>,
    skipped: Arc<AtomicU64>,
    note: Arc<Mutex<Option<String>>>,
    code: Arc<Mutex<Option<&'static str>>>,
    first: Arc<Mutex<Option<Rejected>>>,
}

/// The files' rows one file after another. A file whose rows are all read
/// joins `loaded`; under `SKIP_FILE` and `CONTINUE` a file with an error
/// gives no rows and keeps its error as its note.
fn chained(
    streams: Vec<FileRows>,
    on_error: OnError,
    loaded: LoadedFiles,
) -> impl futures::Stream<Item = datafusion::error::Result<RecordBatch>> + Send + 'static {
    futures::stream::iter(streams).flat_map(move |file| {
        let FileRows {
            rows,
            key,
            count,
            skipped,
            note,
            code,
            first,
        } = file;
        let loaded = loaded.clone();
        match on_error {
            OnError::Abort => rows
                .map_ok(move |b| {
                    count.fetch_add(b.num_rows() as u64, Ordering::Relaxed);
                    Some(b)
                })
                // Reached only when every row of the file was read.
                .chain(futures::stream::once(async move {
                    loaded.push(key);
                    Ok(None)
                }))
                .try_filter_map(|b| async move { Ok(b) })
                .boxed(),
            OnError::SkipFile | OnError::Continue => futures::stream::once(async move {
                match rows.try_collect::<Vec<RecordBatch>>().await {
                    Ok(batches) => {
                        count.fetch_add(
                            batches.iter().map(|b| b.num_rows() as u64).sum(),
                            Ordering::Relaxed,
                        );
                        loaded.push(key);
                        batches
                    }
                    Err(e) => {
                        let e = engine_error(e);
                        skipped.store(0, Ordering::Relaxed);
                        *first.lock().unwrap_or_else(|p| p.into_inner()) = None;
                        *code.lock().unwrap_or_else(|p| p.into_inner()) = Some(e.code.as_str());
                        *note.lock().unwrap_or_else(|p| p.into_inner()) = Some(e.message);
                        vec![]
                    }
                }
            })
            .flat_map(|batches| futures::stream::iter(batches.into_iter().map(Ok)))
            .boxed(),
        }
    })
}

/// `batch` carrying `warning` as its schema's warning, as a cut `SHOW` does.
fn with_warning(batch: RecordBatch, warning: &str) -> Result<RecordBatch> {
    let schema = Schema::new(batch.schema().fields().clone()).with_metadata(
        std::collections::HashMap::from([(
            super::discovery::WARNING.to_owned(),
            warning.to_owned(),
        )]),
    );
    batch
        .with_schema(Arc::new(schema))
        .map_err(|e| engine_error(e.into()))
}
