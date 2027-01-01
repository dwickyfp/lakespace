//! MERGE (M3-002; NOVA-TXN-002 TX2-006).
//!
//! `MERGE INTO target USING source ON target.k = source.k` with
//! `WHEN MATCHED THEN UPDATE | DELETE` and `WHEN NOT MATCHED THEN INSERT`,
//! as one Iceberg commit, copy-on-write or merge-on-read.
//!
//! Semantics, fixed and tested:
//! - Keys compare with SQL equality over one or more columns. A key with any
//!   NULL part matches nothing: its source row is "not matched" (inserted if
//!   the statement inserts) and its target row is untouched.
//! - A target row matched by more than one source row is a cardinality
//!   violation ([`MERGE_CARDINALITY`]); the transaction is aborted. Duplicate
//!   source keys that match no target row are each inserted.
//! - A source row that matches several target rows updates (or deletes) each
//!   of them.
//! - Without a WHEN MATCHED clause, matched target rows are not rewritten.
//! - Ordered conditional clauses ([`WhenMatched::Clauses`]): each matched
//!   row takes the first clause whose condition holds; a row no clause
//!   takes is not rewritten. An insert can be limited to the not-matched
//!   source rows whose [`Merge::insert_where`] column is true.
//! - `WHEN NOT MATCHED BY SOURCE` ([`Merge::when_not_matched_by_source`]):
//!   a target row that matches no source row (a NULL key included) is
//!   updated or deleted as that action says. Its functions read the target
//!   row only: the source batch they get has no columns. Every target file
//!   is read then, since no key range bounds the rows it changes.
//!
//! The source is held in memory; a distributed MERGE is later work. The
//! range of the source's keys limits the target files read: a file whose
//! statistics put every key outside it holds no matched row.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::BooleanBufferBuilder;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, UInt32Array};
use datafusion::arrow::compute::{cast, interleave_record_batch, take_record_batch};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::{Column, ScalarValue};
use datafusion::logical_expr::{Between, Expr, lit};
use iceberg::{Error, ErrorKind, Result};

use crate::actions::{Dml, RowPredicate, RowRewrite, RowUpdate, run_dml};
use crate::files::{self, err};
use crate::producer::WriteBase;
use crate::txn::{CommitReport, Coordinator, parse_ident};

/// Marker: a target row matched more than one source row.
pub const MERGE_CARDINALITY: &str = "LAKESPACE_MERGE_CARDINALITY_VIOLATION";
/// An interrupted MERGE can still commit. Its message carries the original transaction ID.
pub use crate::txn::OUTCOME_UNKNOWN;

/// Builds the new version of matched target rows from them and their source
/// rows (aligned row by row). Returns the target rows' columns.
pub type MergeUpdate = Arc<dyn Fn(&RecordBatch, &RecordBatch) -> Result<RecordBatch> + Send + Sync>;

/// For matched target rows and their source rows (aligned row by row): the
/// index of the first clause whose condition holds, per row, or `None` when
/// no clause applies and the row stays as it is.
pub type MergeChoose =
    Arc<dyn Fn(&RecordBatch, &RecordBatch) -> Result<Vec<Option<usize>>> + Send + Sync>;

/// The action of one conditional `WHEN MATCHED` clause.
pub enum MatchedClause {
    Update(MergeUpdate),
    Delete,
}

pub enum WhenMatched {
    Update(MergeUpdate),
    Delete,
    /// Ordered `WHEN MATCHED [AND <condition>]` clauses.
    Clauses {
        choose: MergeChoose,
        clauses: Vec<MatchedClause>,
    },
}

pub struct Merge {
    /// Key columns, by name, present in both target and source.
    pub on: Vec<String>,
    pub source: Vec<RecordBatch>,
    pub when_matched: Option<WhenMatched>,
    /// `WHEN NOT MATCHED THEN INSERT`: the source row's columns named for
    /// the target's, cast to its types. Other source columns are not written.
    pub insert_not_matched: bool,
    /// `WHEN NOT MATCHED AND <condition> THEN INSERT`: a boolean source
    /// column; only not-matched rows where it is true are inserted.
    pub insert_where: Option<String>,
    /// `WHEN NOT MATCHED BY SOURCE [AND <condition>] THEN UPDATE | DELETE`:
    /// what happens to target rows no source row matches. The functions
    /// get a source batch with no columns and the target rows' count.
    pub when_not_matched_by_source: Option<WhenMatched>,
    pub merge_on_read: bool,
}

/// `UPDATE SET c = source.c` for `columns`: the target rows with those
/// columns replaced by the source's (cast to the target's types).
pub fn set_from_source(columns: &[&str]) -> MergeUpdate {
    let columns: Vec<String> = columns.iter().map(|c| c.to_string()).collect();
    Arc::new(move |target: &RecordBatch, source: &RecordBatch| {
        let schema = target.schema();
        let mut cols = target.columns().to_vec();
        for c in &columns {
            let i = schema.index_of(c).map_err(err)?;
            let s = source
                .column_by_name(c)
                .ok_or_else(|| err(format!("source has no column '{c}'")))?;
            cols[i] = cast(s, schema.field(i).data_type()).map_err(err)?;
        }
        RecordBatch::try_new(schema, cols).map_err(err)
    })
}

/// `rows`' columns named for `target`'s, in its order and types.
fn as_target_rows(rows: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    let columns = target
        .fields()
        .iter()
        .map(|f| {
            let c = rows
                .column_by_name(f.name())
                .ok_or_else(|| err(format!("source has no column '{}'", f.name())))?;
            cast(c, f.data_type()).map_err(err)
        })
        .collect::<Result<Vec<ArrayRef>>>()?;
    RecordBatch::try_new(target.clone(), columns).map_err(err)
}

struct Keys {
    on: Vec<String>,
    types: Vec<DataType>,
    converter: RowConverter,
}

impl Keys {
    /// The key rows of `batch` and whether each key is fully non-null.
    fn of(&self, batch: &RecordBatch) -> Result<(Rows, Vec<bool>)> {
        let cols = self
            .on
            .iter()
            .zip(&self.types)
            .map(|(name, t)| {
                let c = batch
                    .column_by_name(name)
                    .ok_or_else(|| err(format!("no key column '{name}'")))?;
                cast(c, t).map_err(err)
            })
            .collect::<Result<Vec<ArrayRef>>>()?;
        let valid = (0..batch.num_rows())
            .map(|i| cols.iter().all(|c| c.is_valid(i)))
            .collect();
        Ok((self.converter.convert_columns(&cols).map_err(err)?, valid))
    }
}

/// The smallest and largest non-null value of `values`, for the types whose
/// order the target's file statistics share (see [`crate::prune`]).
pub(crate) fn value_range(values: &ArrayRef) -> Option<(ScalarValue, ScalarValue)> {
    use ScalarValue as S;
    use datafusion::arrow::compute::{
        max, max_string, max_string_view, min, min_string, min_string_view,
    };
    use datafusion::arrow::datatypes::{
        Date32Type, Decimal128Type, Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
        TimestampNanosecondType,
    };
    Some(match values.data_type() {
        DataType::Int32 => {
            let a = values.as_primitive::<Int32Type>();
            (S::Int32(Some(min(a)?)), S::Int32(Some(max(a)?)))
        }
        DataType::Int64 => {
            let a = values.as_primitive::<Int64Type>();
            (S::Int64(Some(min(a)?)), S::Int64(Some(max(a)?)))
        }
        DataType::Date32 => {
            let a = values.as_primitive::<Date32Type>();
            (S::Date32(Some(min(a)?)), S::Date32(Some(max(a)?)))
        }
        DataType::Decimal128(p, s) => {
            let a = values.as_primitive::<Decimal128Type>();
            (
                S::Decimal128(Some(min(a)?), *p, *s),
                S::Decimal128(Some(max(a)?), *p, *s),
            )
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let a = values.as_primitive::<TimestampMicrosecondType>();
            (
                S::TimestampMicrosecond(Some(min(a)?), tz.clone()),
                S::TimestampMicrosecond(Some(max(a)?), tz.clone()),
            )
        }
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            let a = values.as_primitive::<TimestampNanosecondType>();
            (
                S::TimestampNanosecond(Some(min(a)?), tz.clone()),
                S::TimestampNanosecond(Some(max(a)?), tz.clone()),
            )
        }
        DataType::Utf8 => {
            let a = values.as_string::<i32>();
            (
                S::Utf8(Some(min_string(a)?.to_string())),
                S::Utf8(Some(max_string(a)?.to_string())),
            )
        }
        DataType::LargeUtf8 => {
            let a = values.as_string::<i64>();
            (
                S::LargeUtf8(Some(min_string(a)?.to_string())),
                S::LargeUtf8(Some(max_string(a)?.to_string())),
            )
        }
        DataType::Utf8View => {
            let a = values.as_string_view();
            (
                S::Utf8View(Some(min_string_view(a)?.to_string())),
                S::Utf8View(Some(max_string_view(a)?.to_string())),
            )
        }
        _ => return None,
    })
}

struct Source {
    batches: Vec<RecordBatch>,
    ends: Vec<usize>,
}

impl Source {
    fn new(mut batches: Vec<RecordBatch>) -> Result<Self> {
        let first = batches
            .first()
            .ok_or_else(|| Error::new(ErrorKind::DataInvalid, "MERGE source is empty"))?;
        let schema = first.schema();
        let mut ends = Vec::with_capacity(batches.len());
        let mut rows = 0u32;
        for batch in &mut batches {
            // concat_batches used the first schema by position. Keep it even
            // when later inputs infer different nullability or field names.
            if batch.schema() != schema {
                *batch =
                    RecordBatch::try_new(schema.clone(), batch.columns().to_vec()).map_err(err)?;
            }
            rows = u32::try_from(batch.num_rows())
                .ok()
                .and_then(|n| rows.checked_add(n))
                .ok_or_else(|| err("MERGE source exceeds the 32-bit row index limit"))?;
            ends.push(rows as usize);
        }
        Ok(Self { batches, ends })
    }

    fn num_rows(&self) -> usize {
        *self.ends.last().unwrap()
    }

    // Global ordinals keep the match bitmap and index independent of batching.
    // Gather only from batches touched by this output window.
    fn take(&self, indices: &UInt32Array) -> Result<RecordBatch> {
        if self.batches.len() == 1 || indices.is_empty() {
            return take_record_batch(&self.batches[0], indices).map_err(err);
        }
        let first = indices.value(0) as usize;
        let batch = self.ends.partition_point(|&end| end <= first);
        let start = if batch == 0 { 0 } else { self.ends[batch - 1] };
        let end = self.ends[batch];
        if indices
            .values()
            .iter()
            .all(|&i| (start..end).contains(&(i as usize)))
        {
            let local =
                UInt32Array::from_iter_values(indices.values().iter().map(|&i| i - start as u32));
            return take_record_batch(&self.batches[batch], &local).map_err(err);
        }
        let mut slots = HashMap::new();
        let mut inputs = Vec::new();
        let mut positions = Vec::with_capacity(indices.len());
        for &row in indices.values() {
            let row = row as usize;
            let i = self.ends.partition_point(|&end| end <= row);
            let slot = *slots.entry(i).or_insert_with(|| {
                inputs.push(&self.batches[i]);
                inputs.len() - 1
            });
            let start = if i == 0 { 0 } else { self.ends[i - 1] };
            positions.push((slot, row - start));
        }
        interleave_record_batch(&inputs, &positions).map_err(err)
    }

    fn mask(&self, column: &str) -> Result<BooleanArray> {
        let mut flags = BooleanArray::builder(self.num_rows());
        for batch in &self.batches {
            let flag = batch
                .column_by_name(column)
                .ok_or_else(|| err(format!("source has no column '{column}'")))?;
            flags.append_array(cast(flag, &DataType::Boolean).map_err(err)?.as_boolean());
        }
        Ok(flags.finish())
    }
}

/// Each key column between its smallest and largest source value, as a
/// filter over the target. A target row outside it matches no source row
/// (keys compare as the target's values, and a NULL key matches nothing).
/// A key of another type adds no condition; `None` when none has one.
fn key_ranges(keys: &Keys, source: &Source) -> Result<Option<Expr>> {
    let mut ranges = Vec::new();
    for (name, ty) in keys.on.iter().zip(&keys.types) {
        let mut bounds: Option<(ScalarValue, ScalarValue)> = None;
        for batch in &source.batches {
            let values = batch
                .column_by_name(name)
                .ok_or_else(|| err(format!("no key column '{name}'")))?;
            if let Some((low, high)) = value_range(&cast(values, ty).map_err(err)?) {
                match &mut bounds {
                    None => bounds = Some((low, high)),
                    Some((min, max)) => {
                        if low < *min {
                            *min = low;
                        }
                        if high > *max {
                            *max = high;
                        }
                    }
                }
            }
        }
        if let Some((low, high)) = bounds {
            ranges.push(Expr::Between(Between::new(
                Box::new(Expr::Column(Column::new_unqualified(name))),
                false,
                Box::new(lit(low)),
                Box::new(lit(high)),
            )));
        }
    }
    Ok(ranges.into_iter().reduce(Expr::and))
}

struct SourceMatch {
    first: u32,
    count: u32,
}

// Arrow Row equality and hashing both use its encoded bytes. Borrow the
// target encoding for probes and own only one key per distinct source value.
fn source_index(keys: &Keys, source: &Source) -> Result<HashMap<Box<[u8]>, SourceMatch>> {
    let mut index = HashMap::new();
    let mut start = 0;
    for batch in &source.batches {
        let (rows, valid) = keys.of(batch)?;
        for (i, ok) in valid.into_iter().enumerate() {
            if ok {
                let row = rows.row(i);
                let entry = index.entry(Box::from(row.as_ref())).or_insert(SourceMatch {
                    first: (start + i) as u32,
                    count: 0,
                });
                entry.count += 1;
            }
        }
        start += batch.num_rows();
    }
    Ok(index)
}

struct State {
    keys: Keys,
    source: Source,
    choose: Option<MergeChoose>,
    /// The `WHEN NOT MATCHED BY SOURCE` action, as clauses.
    by_source: Option<(Option<MergeChoose>, Vec<MatchedClause>)>,
    index: HashMap<Box<[u8]>, SourceMatch>,
    matched: Mutex<Matches>,
}

struct Matches {
    source_indices: BooleanBufferBuilder,
    changed_targets: u64,
    inserted: u64,
}

impl State {
    fn lookup(&self, rows: &Rows, valid: &[bool], i: usize) -> Option<&SourceMatch> {
        if !valid[i] {
            return None;
        }
        self.index.get(rows.row(i).as_ref())
    }

    /// The source row of each row of `target`, which all matched.
    fn aligned(&self, target: &RecordBatch) -> Result<RecordBatch> {
        let (rows, valid) = self.keys.of(target)?;
        let idx = (0..target.num_rows())
            .map(|i| {
                self.lookup(&rows, &valid, i)
                    .map(|v| v.first)
                    .ok_or_else(|| err("matched row lost its source row"))
            })
            .collect::<Result<Vec<u32>>>()?;
        self.source.take(&UInt32Array::from(idx))
    }

    /// The clause each row of `target` (all matched) takes.
    fn chosen(&self, target: &RecordBatch) -> Result<Vec<Option<usize>>> {
        let choose = self
            .choose
            .as_ref()
            .ok_or_else(|| err("MERGE has no conditional clauses"))?;
        let chosen = choose(target, &self.aligned(target)?)?;
        if chosen.len() != target.num_rows() {
            return Err(err("a MERGE clause choice does not match its rows"));
        }
        Ok(chosen)
    }

    /// The `WHEN NOT MATCHED BY SOURCE` clause each row of `target` (none
    /// matched) takes.
    fn chosen_by_source(&self, target: &RecordBatch) -> Result<Vec<Option<usize>>> {
        let Some((choose, _)) = &self.by_source else {
            return Ok(vec![None; target.num_rows()]);
        };
        let Some(choose) = choose else {
            return Ok(vec![Some(0); target.num_rows()]);
        };
        let chosen = choose(target, &no_source(target.num_rows())?)?;
        if chosen.len() != target.num_rows() {
            return Err(err("a MERGE clause choice does not match its rows"));
        }
        Ok(chosen)
    }

    fn violation(n: usize) -> Error {
        Error::new(
            ErrorKind::DataInvalid,
            format!("{MERGE_CARDINALITY}: a target row matches {n} source rows"),
        )
    }
}

/// A source batch without columns for `rows` target rows: what the
/// `WHEN NOT MATCHED BY SOURCE` functions get.
fn no_source(rows: usize) -> Result<RecordBatch> {
    RecordBatch::try_new_with_options(
        Arc::new(datafusion::arrow::datatypes::Schema::empty()),
        vec![],
        &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(err)
}

/// `action` as ordered clauses and the choice among them: one clause taken
/// by every row when it has no conditions.
fn as_clauses(action: WhenMatched) -> (Option<MergeChoose>, Vec<MatchedClause>) {
    match action {
        WhenMatched::Update(f) => (None, vec![MatchedClause::Update(f)]),
        WhenMatched::Delete => (None, vec![MatchedClause::Delete]),
        WhenMatched::Clauses { choose, clauses } => (Some(choose), clauses),
    }
}

/// The rows of `target` that `chosen` keeps, and the new version of each,
/// from `clauses` applied with `source` (aligned with `target`): a row no
/// clause takes is kept as it is.
fn apply_clauses(
    target: &RecordBatch,
    source: &RecordBatch,
    chosen: &[Option<usize>],
    clauses: &[MatchedClause],
) -> Result<(Vec<bool>, RecordBatch)> {
    let mut pieces: Vec<RecordBatch> = vec![target.clone()];
    let mut at: Vec<(usize, usize)> = vec![];
    let mut kept = Vec::with_capacity(target.num_rows());
    let mut placed: Vec<Option<(usize, usize)>> = vec![None; target.num_rows()];
    for (k, clause) in clauses.iter().enumerate() {
        let rows: Vec<u32> = (0..chosen.len() as u32)
            .filter(|&i| chosen[i as usize] == Some(k))
            .collect();
        if rows.is_empty() {
            continue;
        }
        if let MatchedClause::Update(f) = clause {
            let index = UInt32Array::from(rows.clone());
            let source = if source.num_columns() == 0 {
                no_source(rows.len())?
            } else {
                take_record_batch(source, &index).map_err(err)?
            };
            let new = f(&take_record_batch(target, &index).map_err(err)?, &source)?;
            let piece = pieces.len();
            for (j, &i) in rows.iter().enumerate() {
                placed[i as usize] = Some((piece, j));
            }
            pieces.push(new);
        }
    }
    for (i, clause) in chosen.iter().enumerate() {
        match clause.map(|k| &clauses[k]) {
            Some(MatchedClause::Delete) => kept.push(false),
            Some(MatchedClause::Update(_)) => {
                kept.push(true);
                at.push(placed[i].ok_or_else(|| err("an updated row has no new version"))?);
            }
            // Chosen by no clause now: kept as it is.
            None => {
                kept.push(true);
                at.push((0, i));
            }
        }
    }
    let schema = pieces
        .get(1)
        .map(|b| b.schema())
        .unwrap_or_else(|| target.schema());
    let pieces = pieces
        .iter()
        .map(|b| as_target_rows(b, &schema))
        .collect::<Result<Vec<_>>>()?;
    let refs: Vec<&RecordBatch> = pieces.iter().collect();
    let new = interleave_record_batch(&refs, &at).map_err(err)?;
    Ok((kept, new))
}

/// The matched action, split for planning the rewrite.
enum Matched {
    /// One unconditional clause: an update, or a delete (`None`).
    Single(Option<MergeUpdate>),
    Clauses(Vec<MatchedClause>),
}
use Matched::{Clauses, Single};

/// Records a client statement's association with the OPEN intent, before
/// the coordinator can persist a recoverable change or dispatch a commit.
#[async_trait::async_trait]
pub trait BeforeMergeCommit: Send + Sync {
    async fn record(&self, writer: &Coordinator, txn_id: &str) -> Result<()>;
    /// The next durable write records a sendable attempt. Until then recovery
    /// sees OPEN, which cannot publish files.
    fn dispatching(&self, txn_id: &str);
}

/// Runs `m` against `table` as one transaction.
pub async fn merge(c: &Coordinator, table: &str, m: Merge) -> Result<CommitReport> {
    let (report, _) = merge_with_base(c, table, None, m, None).await?;
    Ok(report)
}

/// Runs a MERGE whose target was bound by the caller. Returns the committed
/// transaction and the total number of inserted, updated and deleted rows.
pub async fn merge_at(
    c: &Coordinator,
    table: &str,
    base: WriteBase,
    m: Merge,
) -> Result<(CommitReport, u64)> {
    merge_with_base(c, table, Some(base), m, None).await
}

/// A pinned MERGE associated with its client query before commit.
pub async fn merge_recorded(
    c: &Coordinator,
    table: &str,
    base: WriteBase,
    m: Merge,
    observer: Arc<dyn BeforeMergeCommit>,
) -> Result<(CommitReport, u64)> {
    merge_with_base(c, table, Some(base), m, Some(observer)).await
}

async fn merge_with_base(
    c: &Coordinator,
    table: &str,
    base: Option<WriteBase>,
    m: Merge,
    observer: Option<Arc<dyn BeforeMergeCommit>>,
) -> Result<(CommitReport, u64)> {
    if m.when_matched.is_none() && !m.insert_not_matched && m.when_not_matched_by_source.is_none() {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            "MERGE needs a WHEN MATCHED or a WHEN NOT MATCHED clause",
        ));
    }
    if m.on.is_empty() {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            "MERGE needs key columns",
        ));
    }
    // Key types come from the target table, so source keys compare as the
    // target's values.
    let t = c.load(&parse_ident(table)?).await?;
    let adaptive = base.is_some()
        && !m.merge_on_read
        && !m.insert_not_matched
        && m.when_not_matched_by_source.is_none()
        && matches!(m.when_matched, Some(WhenMatched::Delete))
        && !t
            .metadata()
            .properties()
            .contains_key(crate::row_level::RowLevelOp::Merge.property());
    let base = match base {
        Some(bound) => {
            bound.verify(&t)?;
            bound
        }
        None => WriteBase::from_table(&t),
    };
    let target_schema = files::arrow_schema(t.metadata().current_schema())?;
    let types =
        m.on.iter()
            .map(|k| {
                target_schema
                    .field_with_name(k)
                    .map(|f| f.data_type().clone())
                    .map_err(|_| err(format!("target has no key column '{k}'")))
            })
            .collect::<Result<Vec<_>>>()?;
    let converter = RowConverter::new(types.iter().map(|t| SortField::new(t.clone())).collect())
        .map_err(err)?;
    let keys = Keys {
        on: m.on.clone(),
        types,
        converter,
    };
    let source = Source::new(m.source)?;
    let by_source = m.when_not_matched_by_source.map(as_clauses);
    // Rows outside the source's key range are the ones a WHEN NOT MATCHED
    // BY SOURCE clause changes: every file is read.
    let prune = if by_source.is_some() {
        None
    } else {
        key_ranges(&keys, &source)?
    };
    let index = source_index(&keys, &source)?;
    let mut source_indices = BooleanBufferBuilder::new(source.num_rows());
    source_indices.advance(source.num_rows());
    let rewrite = m.when_matched.is_some();
    let (when_matched, choose) = match m.when_matched {
        Some(WhenMatched::Clauses { choose, clauses }) => (Some(Clauses(clauses)), Some(choose)),
        Some(WhenMatched::Update(f)) => (Some(Single(Some(f))), None),
        Some(WhenMatched::Delete) => (Some(Single(None)), None),
        None => (None, None),
    };
    let insert_mask = m
        .insert_where
        .as_ref()
        .map(|column| source.mask(column))
        .transpose()?;
    let state = Arc::new(State {
        keys,
        source,
        choose,
        by_source,
        index,
        matched: Mutex::new(Matches {
            source_indices,
            changed_targets: 0,
            inserted: 0,
        }),
    });

    // Matched target rows are selected for rewriting only when the
    // statement changes them; otherwise matches are only recorded.
    let pred: RowPredicate = {
        let state = state.clone();
        Arc::new(move |b: &RecordBatch| {
            let (rows, valid) = state.keys.of(b)?;
            let mut matched = state.matched.lock().unwrap();
            let mut mask = Vec::with_capacity(b.num_rows());
            let mut hits = vec![];
            let mut misses = vec![];
            for i in 0..b.num_rows() {
                match state.lookup(&rows, &valid, i) {
                    Some(src) => {
                        if src.count > 1 {
                            return Err(State::violation(src.count as usize));
                        }
                        matched.source_indices.set_bit(src.first as usize, true);
                        hits.push(i as u32);
                        mask.push(rewrite);
                    }
                    None => {
                        misses.push(i as u32);
                        mask.push(false);
                    }
                }
            }
            // Conditional clauses: only rows a clause takes are rewritten.
            if state.choose.is_some() && !hits.is_empty() {
                let rows = take_record_batch(b, &UInt32Array::from(hits.clone())).map_err(err)?;
                for (i, clause) in hits.iter().zip(state.chosen(&rows)?) {
                    mask[*i as usize] = clause.is_some();
                }
            }
            if state.by_source.is_some() && !misses.is_empty() {
                let rows = take_record_batch(b, &UInt32Array::from(misses.clone())).map_err(err)?;
                for (i, clause) in misses.iter().zip(state.chosen_by_source(&rows)?) {
                    mask[*i as usize] = clause.is_some();
                }
            }
            matched.changed_targets += mask.iter().filter(|m| **m).count() as u64;
            Ok(BooleanArray::from(mask))
        })
    };
    let (update, row_rewrite): (Option<RowUpdate>, Option<RowRewrite>) = match when_matched {
        // Rows matched and rows matched by no source row in one batch: each
        // part with its own action, then back in the batch's order.
        matched if state.by_source.is_some() => {
            let matched = matched.map(|m| match m {
                Single(Some(f)) => (None, vec![MatchedClause::Update(f)]),
                Single(None) => (None, vec![MatchedClause::Delete]),
                Clauses(clauses) => (state.choose.clone(), clauses),
            });
            let state = state.clone();
            let rewrite: RowRewrite = Arc::new(move |target: &RecordBatch| {
                let (rows, valid) = state.keys.of(target)?;
                let (mut hits, mut misses) = (vec![], vec![]);
                for i in 0..target.num_rows() {
                    if state.lookup(&rows, &valid, i).is_some() {
                        hits.push(i as u32);
                    } else {
                        misses.push(i as u32);
                    }
                }
                let mut kept = vec![true; target.num_rows()];
                let mut at: Vec<(usize, usize)> = (0..target.num_rows()).map(|i| (0, i)).collect();
                let mut pieces = vec![target.clone()];
                if let Some((choose, clauses)) = &matched
                    && !hits.is_empty()
                {
                    let rows =
                        take_record_batch(target, &UInt32Array::from(hits.clone())).map_err(err)?;
                    let source = state.aligned(&rows)?;
                    let chosen = match choose {
                        Some(choose) => choose(&rows, &source)?,
                        None => vec![Some(0); rows.num_rows()],
                    };
                    let (keep, new) = apply_clauses(&rows, &source, &chosen, clauses)?;
                    let piece = pieces.len();
                    let mut j = 0;
                    for (&i, keep) in hits.iter().zip(keep) {
                        kept[i as usize] = keep;
                        if keep {
                            at[i as usize] = (piece, j);
                            j += 1;
                        }
                    }
                    pieces.push(new);
                }
                if let Some((_, clauses)) = &state.by_source
                    && !misses.is_empty()
                {
                    let rows = take_record_batch(target, &UInt32Array::from(misses.clone()))
                        .map_err(err)?;
                    let chosen = state.chosen_by_source(&rows)?;
                    let (keep, new) =
                        apply_clauses(&rows, &no_source(rows.num_rows())?, &chosen, clauses)?;
                    let piece = pieces.len();
                    let mut j = 0;
                    for (&i, keep) in misses.iter().zip(keep) {
                        kept[i as usize] = keep;
                        if keep {
                            at[i as usize] = (piece, j);
                            j += 1;
                        }
                    }
                    pieces.push(new);
                }
                let at: Vec<(usize, usize)> = at
                    .into_iter()
                    .zip(&kept)
                    .filter(|(_, k)| **k)
                    .map(|(a, _)| a)
                    .collect();
                let schema = pieces
                    .get(1)
                    .map(|b| b.schema())
                    .unwrap_or_else(|| target.schema());
                let pieces = pieces
                    .iter()
                    .map(|b| as_target_rows(b, &schema))
                    .collect::<Result<Vec<_>>>()?;
                let refs: Vec<&RecordBatch> = pieces.iter().collect();
                let new = interleave_record_batch(&refs, &at).map_err(err)?;
                Ok((BooleanArray::from(kept), new))
            });
            (None, Some(rewrite))
        }
        Some(Single(Some(f))) => {
            let state = state.clone();
            let update: RowUpdate =
                Arc::new(move |target: &RecordBatch| f(target, &state.aligned(target)?));
            (Some(update), None)
        }
        Some(Clauses(clauses)) => {
            let state = state.clone();
            let rewrite: RowRewrite = Arc::new(move |target: &RecordBatch| {
                let chosen = state.chosen(target)?;
                let source = state.aligned(target)?;
                let (kept, new) = apply_clauses(target, &source, &chosen, &clauses)?;
                Ok((BooleanArray::from(kept), new))
            });
            (None, Some(rewrite))
        }
        Some(Single(None)) | None => (None, None),
    };
    let after = m
        .insert_not_matched
        .then(|| insert_batches(state.clone(), insert_mask, target_schema));
    let op = if adaptive && prune.is_some() {
        crate::actions::PINNED_MERGE_ADAPTIVE
    } else if m.merge_on_read {
        "merge-mor"
    } else {
        "merge-cow"
    };
    let report = run_dml(
        c,
        table,
        Dml {
            op,
            pred,
            update,
            rewrite: row_rewrite,
            after,
            write_base: Some(base),
            observer,
            prune,
        },
        m.merge_on_read,
    )
    .await?;
    let matched = state.matched.lock().unwrap();
    Ok((report, matched.changed_targets + matched.inserted))
}

const INSERT_BATCH_ROWS: usize = 8192;

fn insert_batches(
    state: Arc<State>,
    mask: Option<BooleanArray>,
    target: SchemaRef,
) -> crate::actions::AfterRewrite {
    let rows = state.source.num_rows();
    // Even an empty source must validate the target projection.
    Box::new(
        (0..rows.max(1))
            .step_by(INSERT_BATCH_ROWS)
            .map(move |start| {
                let end = (start + INSERT_BATCH_ROWS).min(rows);
                let indices = {
                    let mut matched = state.matched.lock().unwrap();
                    let indices = UInt32Array::from_iter_values(
                        (start..end)
                            .filter(|&i| !matched.source_indices.get_bit(i))
                            .filter(|&i| mask.as_ref().is_none_or(|m| m.is_valid(i) && m.value(i)))
                            .map(|i| i as u32),
                    );
                    matched.inserted += indices.len() as u64;
                    indices
                };
                let batch = state.source.take(&indices)?;
                as_target_rows(&batch, &target)
            }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;

    fn inputs(ids: Int64Array) -> (Keys, RecordBatch) {
        let keys = Keys {
            on: vec!["id".into()],
            types: vec![DataType::Int64],
            converter: RowConverter::new(vec![SortField::new(DataType::Int64)]).unwrap(),
        };
        let batch = RecordBatch::try_from_iter([("id", Arc::new(ids) as ArrayRef)]).unwrap();
        (keys, batch)
    }

    #[test]
    fn insert_windows_observe_late_matches_and_nullable_conditions() {
        let n = 2 * INSERT_BATCH_ROWS + 3;
        let (keys, source) = inputs(Int64Array::from_iter_values(0..n as i64));
        let schema = source.schema();
        let mut bits = BooleanBufferBuilder::new(n);
        bits.advance(n);
        let state = Arc::new(State {
            keys,
            source: Source::new(vec![source.slice(0, 19), source.slice(19, n - 19)]).unwrap(),
            choose: None,
            by_source: None,
            index: HashMap::new(),
            matched: Mutex::new(Matches {
                source_indices: bits,
                changed_targets: 0,
                inserted: 0,
            }),
        });
        let mask = BooleanArray::from_iter((0..n).map(|i| match i {
            0 => None,
            1 => Some(false),
            _ => Some(true),
        }));
        let batches = insert_batches(state.clone(), Some(mask), schema);
        state
            .matched
            .lock()
            .unwrap()
            .source_indices
            .set_bit(INSERT_BATCH_ROWS, true);
        let mut ids = Vec::new();
        for batch in batches {
            let batch = batch.unwrap();
            assert!(batch.num_rows() <= INSERT_BATCH_ROWS);
            ids.extend_from_slice(
                batch
                    .column(0)
                    .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                    .values(),
            );
        }
        assert_eq!(
            ids,
            (2..n as i64)
                .filter(|&i| i != INSERT_BATCH_ROWS as i64)
                .collect::<Vec<_>>()
        );
        assert_eq!(state.matched.lock().unwrap().inserted, (n - 3) as u64);
    }

    #[test]
    fn nulls_never_match_and_duplicates_count_only_for_probed_keys() {
        let (keys, source) = inputs(Int64Array::from(vec![
            None,
            Some(7),
            Some(-1),
            Some(7),
            None,
            Some(7),
        ]));
        let source = Source::new(vec![source.slice(0, 3), source.slice(3, 3)]).unwrap();
        let index = source_index(&keys, &source).unwrap();
        assert_eq!(index.len(), 2);
        let (_, target) = inputs(Int64Array::from(vec![Some(-1), None, Some(7), Some(8)]));
        let (rows, _) = keys.of(&target).unwrap();
        let single = &index[rows.row(0).as_ref()];
        assert_eq!((single.first, single.count), (2, 1));
        let duplicate = &index[rows.row(2).as_ref()];
        assert_eq!((duplicate.first, duplicate.count), (1, 3));
        assert!(!index.contains_key(rows.row(1).as_ref()));
        assert!(!index.contains_key(rows.row(3).as_ref()));
    }
    #[test]
    fn source_gathers_across_empty_batches_and_unions_key_bounds() {
        let (keys, a) = inputs(Int64Array::from(vec![Some(4), None, Some(9)]));
        let (_, b) = inputs(Int64Array::from(vec![-3, 12]));
        let source = Source::new(vec![
            a.slice(0, 0),
            a.clone(),
            a.slice(0, 0),
            b,
            a.slice(0, 0),
        ])
        .unwrap();
        let rows = source
            .take(&UInt32Array::from(vec![4, 0, 3, 1, 4]))
            .unwrap();
        let (keys2, expected) = inputs(Int64Array::from(vec![
            Some(12),
            Some(4),
            Some(-3),
            None,
            Some(12),
        ]));
        assert_eq!(rows, expected);
        assert_eq!(
            key_ranges(&keys, &source).unwrap(),
            key_ranges(&keys2, &Source::new(vec![expected]).unwrap()).unwrap()
        );
        assert!(Source::new(vec![]).is_err());
        assert!(
            Source::new(vec![
                a,
                RecordBatch::new_empty(Arc::new(datafusion::arrow::datatypes::Schema::empty()))
            ])
            .is_err()
        );
    }
}
