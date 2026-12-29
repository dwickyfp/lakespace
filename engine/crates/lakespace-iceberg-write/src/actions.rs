//! LakeSpace-internal write actions on top of the coordinator.
//!
//! - `insert_overwrite`: replace every live file with new rows.
//! - `delete_cow` / `update_cow`: copy-on-write rewrite of affected files.
//! - `delete_mor` / `update_mor`: RowDelta. On v3, deletion vectors (merged
//!   with any existing DV of the file); on v2, one position-delete file per
//!   affected data file. Updates also add the new row versions.
//! - `compact`: rewrite all live rows into new files (`replace`).
//! - `delete` / `update`: the mode the table's properties select.
//!
//! Every row-level change is checked against [`crate::row_level`] before
//! any file is written.
//! - MERGE ([`crate::merge`]) runs on the same two paths, with its inserts
//!   in the same commit.
//!
//! A statement that fails before COMMITTING (for example a predicate or
//! update error) aborts its transaction.
//!
//! Row lineage (v3): rows carried into a new file keep `_row_id`; rows that
//! did not change keep `_last_updated_sequence_number`; updated rows write it
//! as null so it inherits the commit's sequence number; new rows write both
//! as null and inherit the snapshot's row-id range.
//!
//! Rewrites run in the coordinator process (one file at a time); the
//! distributed path is the append exec. A change reads only the files whose
//! manifest statistics allow a row to match its condition (`prune`), and
//! streams each file's rows through the predicate, so it holds about one
//! batch of a file rather than the file. Design references: upstream
//! iceberg-rust PRs #3300 (overwrite), #2203/#2580/#2367 (DVs), #3401 (lineage).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use datafusion::arrow::array::{Array, AsArray, BooleanArray, new_null_array};
use datafusion::arrow::compute::{filter_record_batch, not};
use datafusion::arrow::datatypes::Int64Type;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::logical_expr::Expr;
use futures::{Stream, StreamExt, stream};
use iceberg::metadata_columns::{
    RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_COL_NAME_POS,
};
use iceberg::scan::FileScanTask;
use iceberg::spec::{FormatVersion, Operation, PartitionKey};
use iceberg::{Error, ErrorKind, Result};
use lakespace_iceberg::io_stats::{Counter, add};
use roaring::RoaringTreemap;

use crate::changes::ChangeSet;
use crate::dv::{self, DvInput};
use crate::files::{self, err};
use crate::producer::{Change, LiveEntry, LiveFiles, SpecFile, delete_key, live_files};
use crate::row_level::{self, RowLevelMode, RowLevelOp};
use crate::txn::{Begun, CommitReport, Coordinator, Txn};

/// The error of a DELETE or UPDATE that matched no row (nothing committed).
pub const NO_ROWS_MATCHED: &str = "no rows matched";

/// Selects rows of a batch (table columns plus `_pos` and, on v3, lineage).
pub type RowPredicate = Arc<dyn Fn(&RecordBatch) -> Result<BooleanArray> + Send + Sync>;
/// Returns the new version of the given (matching) rows, same columns.
pub type RowUpdate = Arc<dyn Fn(&RecordBatch) -> Result<RecordBatch> + Send + Sync>;

/// The rows of a matched batch that survive, and their new versions in
/// order; the other matched rows are deleted.
pub type RowRewrite =
    Arc<dyn Fn(&RecordBatch) -> Result<(BooleanArray, RecordBatch)> + Send + Sync>;

/// Rows added after the rewrite, from what the predicate saw (MERGE inserts).
pub(crate) type AfterRewrite = Box<dyn Iterator<Item = Result<RecordBatch>> + Send>;

/// One row-level change: which rows, how they change, and rows to add.
pub(crate) struct Dml {
    pub op: &'static str,
    pub pred: RowPredicate,
    /// `None` deletes the matched rows.
    pub update: Option<RowUpdate>,
    /// Instead of `update`: keeps some matched rows in a new version and
    /// deletes the rest.
    pub rewrite: Option<RowRewrite>,
    /// New rows for the same commit, computed after every file was split.
    pub after: Option<AfterRewrite>,
    pub write_base: Option<crate::producer::WriteBase>,
    pub observer: Option<Arc<dyn crate::merge::BeforeMergeCommit>>,
    /// The condition as a filter over the table's columns, implied by
    /// `pred`: files whose statistics show that no row satisfies it are not
    /// read. `None` reads every live file.
    pub prune: Option<Expr>,
}

impl Dml {
    fn plain(op: &'static str, pred: RowPredicate, update: Option<RowUpdate>) -> Self {
        Self {
            op,
            pred,
            update,
            rewrite: None,
            after: None,
            write_base: None,
            observer: None,
            prune: None,
        }
    }
}

/// Aborts `txn` when `r` failed (the transaction never reached COMMITTING).
pub(crate) async fn or_abort<T>(c: &Coordinator, txn: &mut Txn, r: Result<T>) -> Result<T> {
    if let Err(e) = &r {
        c.abort(txn, &format!("statement failed: {e}")).await?;
    }
    r
}

fn is_v3(txn: &Txn) -> bool {
    txn.base.metadata().format_version() >= FormatVersion::V3
}

/// Nulls `_last_updated_sequence_number`, so updated rows inherit the commit's.
fn mark_updated(batch: &RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    let Ok(i) = schema.index_of(RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER) else {
        return Ok(batch.clone());
    };
    let mut cols = batch.columns().to_vec();
    cols[i] = new_null_array(cols[i].data_type(), batch.num_rows());
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .map(|f| {
            if f.name() == RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER {
                Arc::new(f.as_ref().clone().with_nullable(true))
            } else {
                f.clone()
            }
        })
        .collect();
    RecordBatch::try_new(
        Arc::new(datafusion::arrow::datatypes::Schema::new(fields)),
        cols,
    )
    .map_err(err)
}

/// Delete files that must go when `data_file` is rewritten: its DV and any
/// position-delete file scoped to it.
fn file_scoped_deletes(live: &[LiveEntry], data_file: &str) -> Vec<String> {
    live.iter()
        .filter(|d| files::scoped_data_file(&d.file).as_deref() == Some(data_file))
        .map(|d| delete_key(&d.file))
        .collect()
}

/// What a row-level change does to the rows its predicate selects.
struct Changes<'a> {
    pred: &'a RowPredicate,
    update: Option<&'a RowUpdate>,
    rewrite: Option<&'a RowRewrite>,
}

/// The rows of `batch` the predicate selects.
fn selected(pred: &RowPredicate, batch: &RecordBatch) -> Result<BooleanArray> {
    let mask = pred(batch)?;
    if mask.null_count() > 0 {
        return Err(err(
            "predicate returned nulls; treat unknown as false explicitly",
        ));
    }
    Ok(mask)
}

/// The file positions (`_pos`) of `rows`.
fn positions(rows: &RecordBatch) -> Result<&[i64]> {
    let pos = rows
        .column_by_name(RESERVED_COL_NAME_POS)
        .ok_or_else(|| err("reader returned no _pos"))?;
    Ok(&pos.as_primitive::<Int64Type>().values()[..])
}

/// Rows of a file a copy-on-write rewrite holds while it looks for the
/// file's first match. Past this the rows are dropped, and read again once a
/// match shows the file is rewritten, so memory stays bounded by about this
/// much and one batch.
static HOLD_BYTES: AtomicUsize = AtomicUsize::new(64 * 1024 * 1024);

/// Sets how many bytes of unmatched rows a copy-on-write rewrite holds
/// before it reads them again (64 MiB); returns the previous value. Tests
/// lower it to take the second read.
#[doc(hidden)]
pub fn set_rewrite_hold_bytes(bytes: usize) -> usize {
    HOLD_BYTES.swap(bytes, AtomicOrdering::Relaxed)
}

/// The new data files of a statement, opened at their first row.
struct Output {
    name: String,
    lineage: bool,
    writer: Option<files::TableWriter>,
}

impl Output {
    fn new(name: String, lineage: bool) -> Self {
        Self {
            name,
            lineage,
            writer: None,
        }
    }

    async fn write(&mut self, c: &Coordinator, txn: &Txn, rows: &RecordBatch) -> Result<()> {
        if rows.num_rows() == 0 {
            return Ok(());
        }
        if self.writer.is_none() {
            self.writer = Some(c.local_writer(txn, &self.name, self.lineage).await?);
        }
        if let Some(writer) = &mut self.writer {
            writer.write(rows).await?;
        }
        Ok(())
    }

    async fn close(self) -> Result<Vec<SpecFile>> {
        let Some(writer) = self.writer else {
            return Ok(vec![]);
        };
        let spec_id = writer.spec_id();
        Ok(writer
            .close()
            .await?
            .into_iter()
            .map(|file| SpecFile { file, spec_id })
            .collect())
    }
}

/// Writes the rows of `batch` that `mask` keeps and the new versions of
/// those it selects, and records their change events.
async fn rewrite_batch(
    c: &Coordinator,
    txn: &Txn,
    events: &mut Option<ChangeSet>,
    out: &mut Output,
    changes: &Changes<'_>,
    batch: &RecordBatch,
    mask: &BooleanArray,
) -> Result<()> {
    let kept = filter_record_batch(batch, &not(mask).map_err(err)?).map_err(err)?;
    out.write(c, txn, &kept).await?;
    if mask.true_count() > 0 {
        let matched = filter_record_batch(batch, mask).map_err(err)?;
        let versions = rewrite_matched(
            events,
            std::slice::from_ref(&matched),
            changes.update,
            changes.rewrite,
        )?;
        for version in &versions {
            out.write(c, txn, version).await?;
        }
    }
    if let Some(events) = events {
        events.flush_if_full(c, txn).await?;
    }
    Ok(())
}

type SelectedRows = stream::BoxStream<'static, Result<(RecordBatch, BooleanArray)>>;

struct FileInput {
    task: FileScanTask,
    prepared: Option<SelectedRows>,
}

impl FileInput {
    fn rows(self, txn: &Txn, pred: &RowPredicate) -> Result<SelectedRows> {
        if let Some(rows) = self.prepared {
            return Ok(rows);
        }
        selected_rows(txn, self.task, pred)
    }
}

fn selected_rows(txn: &Txn, task: FileScanTask, pred: &RowPredicate) -> Result<SelectedRows> {
    let pred = pred.clone();
    let rows = files::stream_task_rows(&txn.base, task)?;
    Ok(rows
        .map(move |batch| {
            let batch = batch?;
            let mask = selected(&pred, &batch)?;
            Ok((batch, mask))
        })
        .boxed())
}

struct MutationPlan {
    txn: Txn,
    data: Vec<LiveEntry>,
    deletes: Vec<LiveEntry>,
    tasks: Vec<(usize, FileInput)>,
}

impl MutationPlan {
    /// Inspect at most one small candidate before opening either writer.
    /// Both writers consume the buffered masks and any remaining stream once.
    async fn sparse_change(&mut self, pred: &RowPredicate, op: RowLevelOp) -> Result<bool> {
        let md = self.txn.base.metadata();
        if md.properties().contains_key(op.property()) {
            // A property-only change need not advance the snapshot.
            let selected = row_level::mode_for(md, op)?;
            row_level::check(md, selected, &self.deletes)?;
            return Ok(selected == RowLevelMode::MergeOnRead);
        }
        let [(i, input)] = self.tasks.as_mut_slice() else {
            return Ok(false);
        };
        let file = &self.data[*i].file;
        let bytes = file.file_size_in_bytes();
        if !self.deletes.is_empty()
            || !md.default_partition_spec().is_unpartitioned()
            || self.data[*i].spec_id != md.default_partition_spec_id()
            || !(128 * 1024..=512 * 1024).contains(&bytes)
            || file.record_count() < 50_000
            || row_level::check(md, RowLevelMode::MergeOnRead, &self.deletes).is_err()
        {
            return Ok(false);
        }
        let budget = HOLD_BYTES
            .load(AtomicOrdering::Relaxed)
            .min(8 * 1024 * 1024);
        let mut rows = selected_rows(&self.txn, input.task.clone(), pred)?.fuse();
        let mut held = Vec::new();
        let (mut memory, mut count, mut matched) = (0usize, 0u64, 0u64);
        let sparse = loop {
            let Some(item) = rows.next().await else {
                break count == file.record_count()
                    && row_level::sparse_change(bytes, count, matched);
            };
            let (batch, mask) = item?;
            memory = memory
                .saturating_add(batch.get_array_memory_size())
                .saturating_add(mask.get_array_memory_size());
            count += batch.num_rows() as u64;
            matched += mask.true_count() as u64;
            held.push(Ok((batch, mask)));
            if memory > budget || matched > 100 {
                break false;
            }
        };
        input.prepared = Some(stream::iter(held).chain(rows).boxed());
        Ok(sparse)
    }
}

/// Copy-on-write of one live file: its rows stream through the predicate
/// into new files of the rows it keeps, in file order, each batch followed
/// by the new versions of the rows it matched. Returns `None` when no row
/// matched (the file stays), else the new files (none when every row was
/// deleted). The predicate sees each row once.
async fn rewrite_file(
    c: &Coordinator,
    txn: &Txn,
    events: &mut Option<ChangeSet>,
    input: FileInput,
    name: String,
    lineage: bool,
    changes: &Changes<'_>,
) -> Result<Option<Vec<SpecFile>>> {
    let task = input.task.clone();
    let mut rows = input.rows(txn, changes.pred)?;
    // The rows before the first match: held, or once they outgrow
    // HOLD_BYTES, only counted (with the last one's position).
    let mut held: Vec<RecordBatch> = Vec::new();
    let mut held_bytes = 0usize;
    let mut dropped: Option<(u64, Option<i64>)> = None;
    let (first, first_mask) = loop {
        let Some(batch) = rows.next().await else {
            return Ok(None);
        };
        let (batch, mask) = batch?;
        if mask.true_count() > 0 {
            break (batch, mask);
        }
        let last = positions(&batch)?.last().copied();
        if let Some((count, at)) = &mut dropped {
            *count += batch.num_rows() as u64;
            *at = last.or(*at);
            continue;
        }
        held_bytes += batch.get_array_memory_size();
        held.push(batch);
        if held_bytes > HOLD_BYTES.load(AtomicOrdering::Relaxed) {
            let count = held.iter().map(|b| b.num_rows() as u64).sum();
            let mut at = None;
            for b in &held {
                at = positions(b)?.last().copied().or(at);
            }
            dropped = Some((count, at));
            held = Vec::new();
        }
    };
    let mut out = Output::new(name, lineage);
    if let Some((count, at)) = dropped {
        // None of these rows matched: copy them unchanged from a second read
        // of the same file and deletes, checked by position.
        let mut again = files::stream_task_rows(&txn.base, task)?;
        let (mut left, mut seen) = (count, None);
        while left > 0 {
            let batch = again
                .next()
                .await
                .ok_or_else(|| err("a file returned fewer rows when read again"))??;
            let take = (batch.num_rows() as u64).min(left) as usize;
            let part = batch.slice(0, take);
            seen = positions(&part)?.last().copied().or(seen);
            out.write(c, txn, &part).await?;
            left -= take as u64;
        }
        if seen != at {
            return Err(err("a file returned other rows when read again"));
        }
    }
    for batch in held {
        out.write(c, txn, &batch).await?;
    }
    rewrite_batch(c, txn, events, &mut out, changes, &first, &first_mask).await?;
    while let Some(batch) = rows.next().await {
        let (batch, mask) = batch?;
        rewrite_batch(c, txn, events, &mut out, changes, &batch, &mask).await?;
    }
    Ok(Some(out.close().await?))
}

/// Merge-on-read of one live file: the positions of the rows it matched,
/// with their new versions written to `updated`. No kept row is held.
async fn match_file(
    c: &Coordinator,
    txn: &Txn,
    events: &mut Option<ChangeSet>,
    input: FileInput,
    updated: &mut Output,
    changes: &Changes<'_>,
) -> Result<RoaringTreemap> {
    let mut found = RoaringTreemap::new();
    let mut rows = input.rows(txn, changes.pred)?;
    while let Some(batch) = rows.next().await {
        let (batch, mask) = batch?;
        if mask.true_count() == 0 {
            continue;
        }
        let matched = filter_record_batch(&batch, &mask).map_err(err)?;
        found.extend(positions(&matched)?.iter().map(|p| *p as u64));
        let versions = rewrite_matched(
            events,
            std::slice::from_ref(&matched),
            changes.update,
            changes.rewrite,
        )?;
        for version in &versions {
            updated.write(c, txn, version).await?;
        }
        if let Some(events) = events {
            events.flush_if_full(c, txn).await?;
        }
    }
    Ok(found)
}

/// The live data files a change reads, by index into `data`, with their
/// scan tasks: every file unless its statistics show that no row satisfies
/// `prune` ([`crate::prune`]). One planning pass serves them all.
async fn candidates(
    txn: &Txn,
    data: &[LiveEntry],
    prune: Option<&Expr>,
) -> Result<Vec<(usize, FileScanTask)>> {
    let predicate = crate::prune::bind(prune, txn.base.metadata().current_schema());
    let wanted: Vec<usize> = (0..data.len())
        .filter(|&i| {
            predicate
                .as_ref()
                .is_none_or(|p| crate::prune::might_match(p, &data[i].file))
        })
        .collect();
    add(Counter::MutationFilesRead, wanted.len() as u64);
    add(
        Counter::MutationFilesPruned,
        (data.len() - wanted.len()) as u64,
    );
    if wanted.is_empty() {
        return Ok(vec![]);
    }
    let mut tasks = files::live_row_tasks(&txn.base).await?;
    wanted
        .into_iter()
        .map(|i| {
            let path = data[i].file.file_path();
            tasks
                .remove(path)
                .map(|task| (i, task))
                .ok_or_else(|| err(format!("{path}: expected one scan task, got 0")))
        })
        .collect()
}

async fn begin(
    c: &Coordinator,
    table: &str,
    op: &str,
    mode: RowLevelMode,
    base: Option<&crate::producer::WriteBase>,
) -> Result<(Txn, Vec<LiveEntry>, Vec<LiveEntry>)> {
    let mut txn = c.begin(table, op).await?;
    if let Some(base) = base {
        let checked = base.verify(&txn.base);
        or_abort(c, &mut txn, checked).await?;
    }
    let live = live_files(&txn.base).await;
    let live = or_abort(c, &mut txn, live).await?;
    let ok = row_level::check(txn.base.metadata(), mode, &live.deletes);
    or_abort(c, &mut txn, ok).await?;
    Ok((txn, live.data, live.deletes))
}

fn base_change(txn: &Txn, op: Operation) -> Change {
    Change {
        operation: Some(op),
        validate_deletes_after: Some(txn.base.metadata().last_sequence_number()),
        ..Default::default()
    }
}

/// Replaces every live file of the table with `batches`.
pub async fn insert_overwrite(
    c: &Coordinator,
    table: &str,
    batches: Vec<RecordBatch>,
) -> Result<CommitReport> {
    insert_overwrite_bound(c, table, batches, None).await
}

/// Refuses a table replaced between the gateway's binding and the writer's base.
pub async fn insert_overwrite_bound(
    c: &Coordinator,
    table: &str,
    batches: Vec<RecordBatch>,
    uuid: Option<&str>,
) -> Result<CommitReport> {
    insert_overwrite_stream(c, table, stream::iter(batches.into_iter().map(Ok)), uuid).await
}

/// Replaces every live file of the table with the rows of `batches`. The rows
/// are written to rolling data files as they arrive, so the input is never
/// held whole; one commit publishes them and removes the live files of the
/// transaction's base once the stream has ended. An error in the stream, or
/// a table replaced since the gateway bound it (`uuid`), aborts the
/// transaction: no snapshot, and the staged files are never referenced.
pub async fn insert_overwrite_stream(
    c: &Coordinator,
    table: &str,
    batches: impl Stream<Item = Result<RecordBatch>> + Send,
    uuid: Option<&str>,
) -> Result<CommitReport> {
    let (mut txn, data, deletes) = begin(
        c,
        table,
        "insert-overwrite",
        RowLevelMode::CopyOnWrite,
        None,
    )
    .await?;
    if uuid.is_some_and(|id| id != txn.base.metadata().uuid().to_string()) {
        c.abort(&mut txn, "overwrite target was replaced").await?;
        return Err(iceberg::Error::new(
            iceberg::ErrorKind::DataInvalid,
            "overwrite target was replaced",
        ));
    }
    write_refresh_batches(
        c,
        &mut txn,
        Some(LiveFiles { data, deletes }),
        batches,
        None,
    )
    .await
}

pub(crate) fn refresh_key(target: &str, occurrence: uuid::Uuid) -> String {
    format!("dynamic-refresh/{target}/{occurrence}")
}

/// Fences a late submitter if the lost run never registered a writer. An
/// existing writer remains under the coordinator's usual recovery protocol.
pub async fn reconcile_refresh(
    c: &Coordinator,
    table: &str,
    target: &str,
    occurrence: uuid::Uuid,
) -> Result<CommitReport> {
    let key = refresh_key(target, occurrence);
    match c.begin_idempotent(table, "dynamic-refresh", &key).await? {
        // A writer that stopped (a statement timeout, a lost lease, a
        // crash) leaves its intent OPEN or COMMITTING: resolve it from the
        // table, or the refresh stays uncertain forever.
        Begun::Existing(intent)
            if !matches!(
                intent.state,
                crate::intent::TxnState::Done | crate::intent::TxnState::Aborted
            ) =>
        {
            c.recover(&intent.txn_id).await
        }
        Begun::Existing(intent) => Ok(crate::txn::report(&intent, 0)),
        Begun::New(mut unstarted) => {
            c.abort(
                &mut unstarted,
                "refresh lease expired before writer registration",
            )
            .await?;
            Ok(crate::txn::report(&unstarted.intent, 0))
        }
    }
}

/// Publishes one durable refresh occurrence. Submitting the same occurrence
/// again observes its original writer intent and never starts a second write.
pub async fn refresh_overwrite(
    c: &Coordinator,
    table: &str,
    base: crate::producer::RefreshBase,
    occurrence: uuid::Uuid,
    batches: impl Stream<Item = Result<RecordBatch>> + Send,
) -> Result<CommitReport> {
    refresh_write(c, table, base, occurrence, batches, RefreshWrite::Overwrite).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RefreshWrite {
    Overwrite,
    Append,
}

pub async fn refresh_write(
    c: &Coordinator,
    table: &str,
    base: crate::producer::RefreshBase,
    occurrence: uuid::Uuid,
    batches: impl Stream<Item = Result<RecordBatch>> + Send,
    mode: RefreshWrite,
) -> Result<CommitReport> {
    let key = refresh_key(&base.table_uuid, occurrence);
    let mut txn = match c.begin_idempotent(table, "dynamic-refresh", &key).await? {
        Begun::New(txn) => txn,
        Begun::Existing(intent) => return Ok(crate::txn::report(&intent, 0)),
    };
    if txn.base.metadata().uuid().to_string() != base.table_uuid
        || txn.intent.base_schema_id != base.schema_id
        || txn.intent.base_snapshot_id != base.snapshot_id
    {
        c.abort(&mut txn, "the refresh target changed before publication")
            .await?;
        return Err(err("the refresh target changed before publication"));
    }
    let removed = if mode == RefreshWrite::Overwrite {
        let live = live_files(&txn.base).await;
        let live = or_abort(c, &mut txn, live).await?;
        let supported = row_level::check(
            txn.base.metadata(),
            RowLevelMode::CopyOnWrite,
            &live.deletes,
        );
        or_abort(c, &mut txn, supported).await?;
        Some(live)
    } else {
        None
    };
    write_refresh_batches(c, &mut txn, removed, batches, Some(base)).await
}

async fn write_refresh_batches(
    c: &Coordinator,
    txn: &mut Txn,
    removed: Option<LiveFiles>,
    batches: impl Stream<Item = Result<RecordBatch>> + Send,
    write_base: Option<crate::producer::WriteBase>,
) -> Result<CommitReport> {
    let operation = if removed.is_some() {
        Operation::Overwrite
    } else {
        Operation::Append
    };
    let mut change = base_change(txn, operation);
    change.write_base = write_base;
    let LiveFiles { data, deletes } = removed.unwrap_or_default();
    let written = async {
        let mut events = ChangeSet::for_table(txn.base.metadata())?;
        if let Some(events) = &mut events {
            for entry in &data {
                for batch in files::read_live_rows(&txn.base, entry.file.file_path()).await? {
                    events.deleted(&batch, false)?;
                    events.flush_if_full(c, txn).await?;
                }
            }
        }
        let mut writer = c.local_writer(txn, "overwrite", false).await?;
        let spec_id = writer.spec_id();
        futures::pin_mut!(batches);
        while let Some(batch) = batches.next().await {
            let batch = batch?;
            writer.write(&batch).await?;
            if let Some(events) = &mut events {
                events.inserted(&batch, false)?;
                events.flush_if_full(c, txn).await?;
            }
        }
        let files = writer
            .close()
            .await?
            .into_iter()
            .map(|file| SpecFile { file, spec_id })
            .collect();
        Ok((files, events))
    }
    .await;
    let (files, events) = or_abort(c, txn, written).await?;
    change.added_data = files;
    change.removed_data = data
        .iter()
        .map(|e| e.file.file_path().to_string())
        .collect();
    change.removed_deletes = deletes.iter().map(|e| delete_key(&e.file)).collect();
    publish(c, txn, events, &mut change).await?;
    c.commit(txn, change).await
}

/// Writes a tracked table's change record into `change`; aborts on failure.
async fn publish(
    c: &Coordinator,
    txn: &mut Txn,
    events: Option<ChangeSet>,
    change: &mut Change,
) -> Result<()> {
    if let Some(events) = events {
        let r = events.publish(c, txn, change).await;
        or_abort(c, txn, r).await?;
    }
    Ok(())
}

/// Records the matched rows of one file (and their new versions).
fn record_matched(
    events: &mut Option<ChangeSet>,
    matched: &[RecordBatch],
    updated: &[RecordBatch],
) -> Result<()> {
    let Some(events) = events else { return Ok(()) };
    let is_update = !updated.is_empty();
    for m in matched {
        events.deleted(m, is_update)?;
    }
    for u in updated {
        events.inserted(u, true)?;
    }
    Ok(())
}

/// The new versions of `matched` under `update` or `rewrite`, with their
/// change events. A rewrite records the rows it keeps as updates and the
/// others as deletes.
fn rewrite_matched(
    events: &mut Option<ChangeSet>,
    matched: &[RecordBatch],
    update: Option<&RowUpdate>,
    rewrite: Option<&RowRewrite>,
) -> Result<Vec<RecordBatch>> {
    let Some(rewrite) = rewrite else {
        let mut new_versions = Vec::new();
        if let Some(u) = update {
            for m in matched {
                new_versions.push(u(m).and_then(|b| mark_updated(&b))?);
            }
        }
        record_matched(events, matched, &new_versions)?;
        return Ok(new_versions);
    };
    let mut new_versions = Vec::new();
    for m in matched {
        let (kept, new) = rewrite(m)?;
        if kept.len() != m.num_rows()
            || kept.null_count() > 0
            || kept.true_count() != new.num_rows()
        {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "a row rewrite returned rows that do not match its input",
            ));
        }
        if let Some(events) = events {
            events.deleted(&filter_record_batch(m, &kept).map_err(err)?, true)?;
            let removed = not(&kept).map_err(err)?;
            events.deleted(&filter_record_batch(m, &removed).map_err(err)?, false)?;
            events.inserted(&new, true)?;
        }
        if new.num_rows() > 0 {
            new_versions.push(mark_updated(&new)?);
        }
    }
    Ok(new_versions)
}

/// Pull inserts only once matching is complete. The writer stays open
/// across batches so the input batch size does not set the file size.
async fn write_inserts(
    c: &Coordinator,
    txn: &Txn,
    events: &mut Option<ChangeSet>,
    after: Option<AfterRewrite>,
) -> Result<Vec<SpecFile>> {
    let mut output = Output::new("insert".into(), false);
    for batch in after.into_iter().flatten() {
        let batch = batch?;
        if let Some(events) = events {
            events.inserted(&batch, false)?;
        }
        output.write(c, txn, &batch).await?;
    }
    output.close().await
}

/// Copy-on-write DELETE (`update` = None) or UPDATE.
async fn rewrite_cow(c: &Coordinator, plan: MutationPlan, dml: Dml) -> Result<CommitReport> {
    let MutationPlan {
        mut txn,
        data,
        deletes,
        tasks,
    } = plan;
    let lineage = is_v3(&txn);
    let mut change = base_change(&txn, Operation::Overwrite);
    change.write_base = dml.write_base;
    let events = ChangeSet::for_table(txn.base.metadata());
    let mut events = or_abort(c, &mut txn, events).await?;
    let Dml {
        pred,
        update,
        rewrite,
        after,
        ..
    } = dml;
    let changes = Changes {
        pred: &pred,
        update: update.as_ref(),
        rewrite: rewrite.as_ref(),
    };
    for (i, task) in tasks {
        let written = rewrite_file(
            c,
            &txn,
            &mut events,
            task,
            format!("cow{i}"),
            lineage,
            &changes,
        )
        .await;
        let Some(written) = or_abort(c, &mut txn, written).await? else {
            continue;
        };
        change.added_data.extend(written);
        let entry = &data[i];
        let path = entry.file.file_path().to_string();
        change
            .removed_deletes
            .extend(file_scoped_deletes(&deletes, &path));
        change.removed_data.insert(path);
    }
    let inserted = Box::pin(write_inserts(c, &txn, &mut events, after)).await;
    change
        .added_data
        .extend(or_abort(c, &mut txn, inserted).await?);
    if change.removed_data.is_empty() && change.added_data.is_empty() {
        c.abort(&mut txn, NO_ROWS_MATCHED).await?;
        return Err(Error::new(ErrorKind::DataInvalid, NO_ROWS_MATCHED));
    }
    publish(c, &mut txn, events, &mut change).await?;
    commit_dml(c, &mut txn, change, dml.observer).await
}

/// DELETE in the mode the table's `write.delete.mode` selects.
pub async fn delete(c: &Coordinator, table: &str, pred: RowPredicate) -> Result<CommitReport> {
    let mode = table_mode(c, table, RowLevelOp::Delete).await?;
    run_dml(
        c,
        table,
        Dml::plain("delete", pred, None),
        mode == RowLevelMode::MergeOnRead,
    )
    .await
}

/// UPDATE in the mode the table's `write.update.mode` selects.
pub async fn update(
    c: &Coordinator,
    table: &str,
    pred: RowPredicate,
    update: RowUpdate,
) -> Result<CommitReport> {
    let mode = table_mode(c, table, RowLevelOp::Update).await?;
    run_dml(
        c,
        table,
        Dml::plain("update", pred, Some(update)),
        mode == RowLevelMode::MergeOnRead,
    )
    .await
}

/// A DELETE or UPDATE that a SQL session bound against one table version.
pub struct PinnedRowChange {
    /// The rows the statement changes.
    pub pred: RowPredicate,
    /// The new version of each matched row; `None` deletes them.
    pub update: Option<RowUpdate>,
    /// The statement's condition as a filter over the table's columns,
    /// implied by `pred`: files whose statistics show that no row satisfies
    /// it are not read or rewritten. `None` reads every live file.
    pub prune: Option<Expr>,
}

/// Runs `change` against `base`, honoring explicit operation modes,
/// as one transaction. A table that is no longer `base` is a conflict, and
/// `observer` records the client statement before the commit is dispatched.
/// Returns the report and the number of rows changed; a statement that
/// changes no row fails with [`NO_ROWS_MATCHED`] and commits nothing.
pub async fn change_rows_at(
    c: &Coordinator,
    table: &str,
    base: crate::producer::WriteBase,
    change: PinnedRowChange,
    observer: Option<Arc<dyn crate::merge::BeforeMergeCommit>>,
) -> Result<(CommitReport, u64)> {
    let loaded = c.load(&crate::txn::parse_ident(table)?).await?;
    base.verify(&loaded)?;
    let op = if change.update.is_some() {
        RowLevelOp::Update
    } else {
        RowLevelOp::Delete
    };
    let merge_on_read = row_level::mode_for(loaded.metadata(), op)? == RowLevelMode::MergeOnRead;
    let matched = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let pred: RowPredicate = {
        let (pred, matched) = (change.pred, matched.clone());
        Arc::new(move |b: &RecordBatch| {
            let mask = pred(b)?;
            matched.fetch_add(
                mask.true_count() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            Ok(mask)
        })
    };
    let adaptive =
        change.prune.is_some() && !loaded.metadata().properties().contains_key(op.property());
    let name = match (op, merge_on_read, adaptive) {
        (RowLevelOp::Update, true, _) => PINNED_UPDATE_MOR,
        (RowLevelOp::Update, false, true) => PINNED_UPDATE_ADAPTIVE,
        (RowLevelOp::Update, false, false) => PINNED_UPDATE_COW,
        (_, true, _) => PINNED_DELETE_MOR,
        (_, false, true) => PINNED_DELETE_ADAPTIVE,
        (_, false, false) => PINNED_DELETE_COW,
    };
    let report = run_dml(
        c,
        table,
        Dml {
            op: name,
            pred,
            update: change.update,
            rewrite: None,
            after: None,
            write_base: Some(base),
            observer,
            prune: change.prune,
        },
        merge_on_read,
    )
    .await?;
    Ok((report, matched.load(std::sync::atomic::Ordering::Relaxed)))
}

/// The intent operations of [`change_rows_at`], which the coordinator can
/// verify for a client statement.
pub(crate) const PINNED_MERGE_ADAPTIVE: &str = "merge-pinned-adaptive";
pub const PINNED_UPDATE_ADAPTIVE: &str = "update-pinned-adaptive";
pub const PINNED_UPDATE_COW: &str = "update-pinned-cow";
pub const PINNED_UPDATE_MOR: &str = "update-pinned-mor";
pub const PINNED_DELETE_ADAPTIVE: &str = "delete-pinned-adaptive";
pub const PINNED_DELETE_COW: &str = "delete-pinned-cow";
pub const PINNED_DELETE_MOR: &str = "delete-pinned-mor";

/// The changes an explicit SQL transaction staged for one table, bound
/// against one version of it.
pub struct PinnedRewrite {
    /// The rows the transaction changes.
    pub pred: RowPredicate,
    /// Which matched rows survive, and their new versions.
    pub rewrite: RowRewrite,
    /// Rows the transaction inserted, in their final versions.
    pub appended: Vec<RecordBatch>,
    /// Whether any statement updated rows: the table's update mode applies,
    /// else its delete mode.
    pub updates: bool,
}

/// Commits `change` against `base` as one snapshot, in the mode the table's
/// properties select. A table that is no longer `base` is a conflict, and
/// `observer` records the client statement before the commit is dispatched.
/// A transaction that changes and adds no row fails with
/// [`NO_ROWS_MATCHED`] and commits nothing.
pub async fn rewrite_rows_at(
    c: &Coordinator,
    table: &str,
    base: crate::producer::WriteBase,
    change: PinnedRewrite,
    observer: Option<Arc<dyn crate::merge::BeforeMergeCommit>>,
) -> Result<CommitReport> {
    let loaded = c.load(&crate::txn::parse_ident(table)?).await?;
    base.verify(&loaded)?;
    let op = if change.updates {
        RowLevelOp::Update
    } else {
        RowLevelOp::Delete
    };
    let merge_on_read = row_level::mode_for(loaded.metadata(), op)? == RowLevelMode::MergeOnRead;
    let appended = change.appended;
    run_dml(
        c,
        table,
        Dml {
            op: if merge_on_read {
                PINNED_REWRITE_MOR
            } else {
                PINNED_REWRITE_COW
            },
            pred: change.pred,
            update: None,
            rewrite: Some(change.rewrite),
            after: Some(Box::new(appended.into_iter().map(Ok))),
            write_base: Some(base),
            observer,
            // The staged changes are row functions without one condition.
            prune: None,
        },
        merge_on_read,
    )
    .await
}

/// The intent operations of [`rewrite_rows_at`].
pub const PINNED_REWRITE_COW: &str = "rewrite-pinned-cow";
pub const PINNED_REWRITE_MOR: &str = "rewrite-pinned-mor";

/// The mode `table`'s properties select for `op` (see [`row_level`]).
pub async fn table_mode(c: &Coordinator, table: &str, op: RowLevelOp) -> Result<RowLevelMode> {
    let t = c.load(&crate::txn::parse_ident(table)?).await?;
    row_level::mode_for(t.metadata(), op)
}

pub async fn delete_cow(c: &Coordinator, table: &str, pred: RowPredicate) -> Result<CommitReport> {
    run_dml(c, table, Dml::plain("delete-cow", pred, None), false).await
}

pub async fn update_cow(
    c: &Coordinator,
    table: &str,
    pred: RowPredicate,
    update: RowUpdate,
) -> Result<CommitReport> {
    run_dml(
        c,
        table,
        Dml::plain("update-cow", pred, Some(update)),
        false,
    )
    .await
}

/// Merge-on-read DELETE (`update` = None) or UPDATE: v3 deletion vectors, or
/// v2 position-delete files.
async fn row_delta(c: &Coordinator, plan: MutationPlan, dml: Dml) -> Result<CommitReport> {
    let MutationPlan {
        mut txn,
        data,
        deletes,
        tasks,
    } = plan;
    let Dml {
        pred,
        update,
        rewrite,
        after,
        ..
    } = dml;
    let v3 = is_v3(&txn);
    let io = c
        .file_io(&txn.intent.table, &txn.intent.write_prefix)
        .await?;
    let opts = files::WriteOptions::from_table(txn.base.metadata())?;
    let mut change = base_change(
        &txn,
        if update.is_some() || rewrite.is_some() || after.is_some() {
            Operation::Overwrite
        } else {
            Operation::Delete
        },
    );
    change.write_base = dml.write_base;
    let events = ChangeSet::for_table(txn.base.metadata());
    let mut events = or_abort(c, &mut txn, events).await?;
    let mut dvs = Vec::new();
    let changes = Changes {
        pred: &pred,
        update: update.as_ref(),
        rewrite: rewrite.as_ref(),
    };
    let mut updated = Output::new("mor-update".to_string(), v3);
    for (i, task) in tasks {
        let entry = &data[i];
        let found = match_file(c, &txn, &mut events, task, &mut updated, &changes).await;
        let found = or_abort(c, &mut txn, found).await?;
        if found.is_empty() {
            continue;
        }
        let path = entry.file.file_path();
        if !v3 {
            // v2: the reader already applied older deletes, so these positions
            // are all new; older position-delete files stay.
            let name = format!("pos-{}", uuid::Uuid::now_v7().simple());
            let md = txn.base.metadata();
            let spec = md.partition_spec_by_id(entry.spec_id).ok_or_else(|| {
                Error::new(
                    ErrorKind::DataInvalid,
                    format!("no partition spec {}", entry.spec_id),
                )
            })?;
            let partition = PartitionKey::new(
                spec.as_ref().clone(),
                md.current_schema().clone(),
                entry.file.partition().clone(),
            );
            for file in files::write_position_deletes(
                &io,
                &txn.intent.write_prefix,
                &name,
                path,
                Some(partition),
                &found,
                &opts,
            )
            .await?
            {
                change.added_deletes.push(SpecFile {
                    file,
                    spec_id: entry.spec_id,
                });
            }
            continue;
        }
        let mut positions = found;
        // One DV per data file: merge the live one and replace it.
        if let Some(old) = deletes.iter().find(|d| {
            d.file.file_format() == iceberg::spec::DataFileFormat::Puffin
                && d.file.referenced_data_file().as_deref() == Some(path)
        }) {
            positions |= dv::read(&io, &old.file).await?;
            change.removed_deletes.insert(delete_key(&old.file));
        }
        dvs.push(DvInput {
            data_file: path.to_string(),
            partition: entry.file.partition().clone(),
            partition_spec_id: entry.spec_id,
            positions,
        });
    }
    let updated = updated.close().await;
    let updated = or_abort(c, &mut txn, updated).await?;
    let inserted = Box::pin(write_inserts(c, &txn, &mut events, after)).await;
    let inserted = or_abort(c, &mut txn, inserted).await?;
    if dvs.is_empty() && change.added_deletes.is_empty() && inserted.is_empty() {
        c.abort(&mut txn, NO_ROWS_MATCHED).await?;
        return Err(Error::new(ErrorKind::DataInvalid, NO_ROWS_MATCHED));
    }
    if !dvs.is_empty() {
        let puffin = format!(
            "{}/dv-{}.puffin",
            txn.intent.write_prefix,
            uuid::Uuid::now_v7().simple()
        );
        change.added_deletes = dv::write_puffin(&io, &puffin, &dvs)
            .await?
            .into_iter()
            .zip(&dvs)
            .map(|(file, d)| SpecFile {
                file,
                spec_id: d.partition_spec_id,
            })
            .collect();
    }
    change.added_data = updated;
    change.added_data.extend(inserted);
    publish(c, &mut txn, events, &mut change).await?;
    commit_dml(c, &mut txn, change, dml.observer).await
}

pub async fn delete_mor(c: &Coordinator, table: &str, pred: RowPredicate) -> Result<CommitReport> {
    run_dml(c, table, Dml::plain("delete-mor", pred, None), true).await
}

pub async fn update_mor(
    c: &Coordinator,
    table: &str,
    pred: RowPredicate,
    update: RowUpdate,
) -> Result<CommitReport> {
    run_dml(c, table, Dml::plain("update-mor", pred, Some(update)), true).await
}

async fn commit_dml(
    c: &Coordinator,
    txn: &mut Txn,
    change: Change,
    observer: Option<Arc<dyn crate::merge::BeforeMergeCommit>>,
) -> Result<CommitReport> {
    let bound_merge = change.write_base.is_some();
    let result = c.commit_recorded(txn, change, observer).await;
    let Err(error) = result else { return result };
    if !bound_merge || txn.intent.state == crate::intent::TxnState::Open {
        return Err(error);
    }
    // A failed metadata write can have committed. Classify the durable
    // intent, including a known commit whose final cleanup failed.
    use crate::intent::TxnState;
    match c.store.get(&txn.intent.txn_id).await {
        Ok(intent) if matches!(intent.state, TxnState::Done | TxnState::Committed) => {
            Ok(crate::txn::report(&intent, 0))
        }
        Ok(intent) if matches!(intent.state, TxnState::Aborted | TxnState::Open) => Err(error),
        _ => Err(err(format!(
            "{}: {}",
            crate::merge::OUTCOME_UNKNOWN,
            txn.intent.txn_id
        ))),
    }
}

/// Runs a row-level change copy-on-write or merge-on-read.
// UPDATE, DELETE and MERGE can each suspend inside the full writer and
// commit pipeline. Keep that state out of every caller's async frame.
pub(crate) fn run_dml<'a>(
    c: &'a Coordinator,
    table: &'a str,
    dml: Dml,
    merge_on_read: bool,
) -> futures::future::BoxFuture<'a, Result<CommitReport>> {
    Box::pin(execute_dml(c, table, dml, merge_on_read))
}

async fn execute_dml(
    c: &Coordinator,
    table: &str,
    dml: Dml,
    merge_on_read: bool,
) -> Result<CommitReport> {
    let mode = if merge_on_read {
        RowLevelMode::MergeOnRead
    } else {
        RowLevelMode::CopyOnWrite
    };
    let (txn, data, deletes) = begin(c, table, dml.op, mode, dml.write_base.as_ref()).await?;
    execute_begun_dml(c, txn, data, deletes, dml, merge_on_read).await
}

/// [`execute_dml`] on a transaction its caller began, with the table's live
/// data and delete files at its base.
pub(crate) async fn execute_begun_dml(
    c: &Coordinator,
    mut txn: Txn,
    data: Vec<LiveEntry>,
    deletes: Vec<LiveEntry>,
    dml: Dml,
    merge_on_read: bool,
) -> Result<CommitReport> {
    let mode = if merge_on_read {
        RowLevelMode::MergeOnRead
    } else {
        RowLevelMode::CopyOnWrite
    };
    if matches!(
        dml.op,
        PINNED_UPDATE_COW | PINNED_UPDATE_MOR | PINNED_DELETE_COW | PINNED_DELETE_MOR
    ) {
        let op = if dml.update.is_some() {
            RowLevelOp::Update
        } else {
            RowLevelOp::Delete
        };
        let configured = row_level::mode_for(txn.base.metadata(), op);
        if or_abort(c, &mut txn, configured).await? != mode {
            return or_abort(
                c,
                &mut txn,
                Err(err("row-level mode changed before the transaction began")),
            )
            .await;
        }
    }
    let planned = candidates(&txn, &data, dml.prune.as_ref()).await;
    let tasks = or_abort(c, &mut txn, planned)
        .await?
        .into_iter()
        .map(|(i, task)| {
            (
                i,
                FileInput {
                    task,
                    prepared: None,
                },
            )
        })
        .collect();
    let mut plan = MutationPlan {
        txn,
        data,
        deletes,
        tasks,
    };
    let adaptive = match dml.op {
        PINNED_UPDATE_ADAPTIVE => Some(RowLevelOp::Update),
        PINNED_DELETE_ADAPTIVE => Some(RowLevelOp::Delete),
        PINNED_MERGE_ADAPTIVE => Some(RowLevelOp::Merge),
        _ => None,
    };
    let use_delta = if let Some(op) = adaptive {
        let choice = Box::pin(plan.sparse_change(&dml.pred, op)).await;
        or_abort(c, &mut plan.txn, choice).await?
    } else {
        merge_on_read
    };
    if use_delta {
        Box::pin(row_delta(c, plan, dml)).await
    } else {
        Box::pin(rewrite_cow(c, plan, dml)).await
    }
}

/// Rewrites every live row into new files, keeping row lineage unchanged.
pub async fn compact(c: &Coordinator, table: &str) -> Result<CommitReport> {
    let (mut txn, data, deletes) =
        begin(c, table, "compact", RowLevelMode::CopyOnWrite, None).await?;
    let lineage = is_v3(&txn);
    let mut rows = Vec::new();
    for entry in &data {
        rows.extend(files::read_live_rows(&txn.base, entry.file.file_path()).await?);
    }
    let mut change = base_change(&txn, Operation::Replace);
    change.added_data = c.write_local(&txn, "compact", lineage, rows).await?;
    change.removed_data = data
        .iter()
        .map(|e| e.file.file_path().to_string())
        .collect();
    change.removed_deletes = deletes.iter().map(|e| delete_key(&e.file)).collect();
    let refill = crate::compaction::refill_plan(
        change.removed_data.iter().map(String::as_str),
        change.added_data.iter().map(|f| &f.file),
    );
    let report = c.commit(&mut txn, change).await?;
    crate::compaction::refill_after_rewrite(c, table, refill).await;
    Ok(report)
}

/// Ids of a batch's `id` column, for tests.
pub fn ids(batches: &[RecordBatch]) -> BTreeSet<i64> {
    batches
        .iter()
        .flat_map(|b| {
            b.column_by_name("id")
                .map(|c| c.as_primitive::<Int64Type>().values().to_vec())
                .unwrap_or_default()
        })
        .collect()
}
