//! Delete-free ranges read through the decoded column cache.
//!
//! Decoding Parquet (decompressing pages and turning them into Arrow arrays)
//! is most of a warm scan's time once its bytes are in memory: a filter over
//! six million cached rows took 44 ms from Parquet and 7 ms from arrays
//! already decoded. With the cache on ([`io_cache::decoded_cache_on`]), a
//! delete-free range is read here instead of through DataFusion's
//! `ParquetSource`:
//!
//! - The range keeps the row groups DataFusion would give it (the first
//!   column's start offset, `StartOffset`) and drops those the scan's
//!   predicate excludes by their statistics, with DataFusion's own filter.
//! - Each projected column chunk of a kept row group comes from the cache, or
//!   is decoded whole (every row of the row group) through the same reader
//!   as the rest of the scan. A decoded chunk goes up as decoded and is
//!   compacted for the cache on the blocking pool, off the scan's path.
//! - The scan's predicate also drops rows of each row group before the
//!   payload columns are widened and sliced, evaluated on its own columns
//!   only (late materialization of cached chunks). It is the same
//!   deterministic Iceberg predicate `ParquetSource` uses as a row filter,
//!   and the scan's own filters still run above it, so dropping a row here
//!   never changes an answer. It stops once its trial shows it drops too few
//!   rows to pay for evaluating it twice. Page-level skipping does not apply
//!   to these ranges.
//! - Dynamic filters a parent pushed to the scan (a hash join's build-side
//!   keys, a TopK's bound) skip row groups by their statistics and drop rows
//!   of each row group before it goes up, with the values known when the
//!   range or row group is read. The operator that made them still applies
//!   them.
//!
//! Chunks are kept small: integers, and decimals of at most 18 digits as
//! their unscaled values, are kept in the narrowest integer type their values
//! fit (a TPC-H discount, 0.00 to 0.10, in one byte a row) and widened to the
//! scan's type when read (`widen`).
//!
//! The cache follows the data block cache's rules (`io_cache`): a file is
//! served only at the size its manifest records and only to a storage whose
//! credential covers it, a scan feeding a write adds nothing, and an entry
//! goes at the maximum age, when its table is dropped or its files are
//! deleted.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::parquet_read::FilterTrial;

use crate::parquet_read::PartitionIo;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, PrimitiveArray, RecordBatch, RecordBatchOptions,
};
use datafusion::arrow::compute::{
    CastOptions, cast, cast_with_options, concat, filter as filter_array, max as arrow_max,
    min as arrow_min,
};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Int8Type, Int16Type, Int32Type, Int64Type, SchemaRef,
};
use datafusion::common::ScalarValue;
use datafusion::common::parquet_config::RowGroupRangeAssignment;
use datafusion::datasource::listing::FileRange;
use datafusion::datasource::physical_plan::parquet::{
    ParquetAccessPlan, ParquetFileMetrics, RowGroupAccessPlanFilter,
};
use datafusion::error::{DataFusionError, Result};
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use datafusion::parquet::arrow::async_reader::{AsyncFileReader, ParquetRecordBatchStreamBuilder};
use datafusion::parquet::arrow::{ProjectionMask, parquet_to_arrow_schema};
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
use datafusion::physical_expr::{PhysicalExpr, conjunction_opt};
use datafusion::physical_expr_common::physical_expr::{is_volatile, snapshot_physical_expr};
use datafusion::physical_optimizer::pruning::{PruningPredicate, PruningPredicateBuilder};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{StreamExt, TryStreamExt, stream};

use crate::io_cache;
use crate::io_stats::{Counter, add};
use crate::parquet_read::FileIoReader;

mod fills;
mod split_filter;

/// One delete-free range.
#[derive(Debug, Clone)]
pub(crate) struct Range {
    pub path: String,
    pub size: u64,
    pub start: u64,
    pub length: u64,
}

/// A column a scan reads by field id ([`crate::parquet_read::mapped_by_id`]):
/// its id, and the value a data file written before the column was added
/// reads (its initial default, or null).
#[derive(Debug, Clone)]
pub(crate) struct ById {
    pub id: i32,
    pub default: Option<ScalarValue>,
}

struct Shared {
    file_io: PartitionIo,
    /// The output columns by field id, when names may have changed; `None`:
    /// found by name.
    by_id: Option<Arc<Vec<ById>>>,
    /// The table's columns as the scan reads them.
    table_schema: SchemaRef,
    /// The projected columns' names and types, in output order.
    output: SchemaRef,
    pruning: Option<PruningPredicate>,
    /// Dynamic filters over `table_schema`, for row group statistics.
    dynamic: Vec<Arc<dyn PhysicalExpr>>,
    /// The same filters over the output columns they read, for rows.
    dynamic_rows: Option<RowFilter>,
    /// The scan's predicate over the output columns it reads, for rows.
    static_rows: Option<RowFilter>,
    batch_size: usize,
    footer_hint: usize,
}

/// The rows of `ranges`, projected to `projection` of `table_schema`.
/// `dynamic` are dynamic filters over `table_schema`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn read(
    file_io: PartitionIo,
    ranges: Vec<Range>,
    table_schema: SchemaRef,
    projection: &[usize],
    by_id: Option<Arc<Vec<ById>>>,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    dynamic: Vec<Arc<dyn PhysicalExpr>>,
    trial: Arc<FilterTrial>,
    batch_size: usize,
    footer_hint: usize,
) -> Result<SendableRecordBatchStream> {
    let output = Arc::new(table_schema.project(projection)?);
    if by_id
        .as_ref()
        .is_some_and(|ids| ids.len() != projection.len())
    {
        return Err(DataFusionError::Internal(
            "a field id for every projected column".into(),
        ));
    }
    // A predicate reading a column the scan does not output, or one whose
    // value may change between evaluations, drops no rows here.
    let static_rows = predicate
        .as_ref()
        .filter(|p| !is_volatile(p))
        .and_then(|p| reassign_expr_columns(p.clone(), &output).ok())
        .map(|p| {
            RowFilter::new(
                p,
                &output,
                Arc::new(FilterTrial::default()),
                FilterKind::Static,
            )
        })
        .transpose()?;
    // A predicate the pruning rewrite cannot use prunes nothing.
    let pruning = predicate
        .and_then(|p| {
            PruningPredicateBuilder::new()
                .with_file_schema(table_schema.clone())
                .try_build(p)
                .ok()
        })
        .filter(|p| !p.always_true());
    // A filter reading a column the scan does not output drops no rows here.
    let dynamic_rows = conjunction_opt(
        dynamic
            .iter()
            .filter_map(|f| reassign_expr_columns(f.clone(), &output).ok()),
    )
    .map(|f| RowFilter::new(f, &output, trial, FilterKind::Dynamic))
    .transpose()?;
    let shared = Arc::new(Shared {
        file_io,
        by_id,
        table_schema,
        output: output.clone(),
        pruning,
        dynamic,
        dynamic_rows,
        static_rows,
        batch_size: batch_size.max(1),
        footer_hint,
    });
    let output_for_pieces = output.clone();
    let for_groups = shared.clone();
    let batches = stream::iter(ranges)
        .map(move |range| {
            let shared = shared.clone();
            async move { open_range(&shared, &range).await }
        })
        .buffered(RANGE_PREFETCH)
        .map_ok(move |opened| {
            let shared = for_groups.clone();
            let opened = Arc::new(opened);
            stream::iter(opened.kept.clone())
                .map(move |rg| {
                    let (shared, opened) = (shared.clone(), opened.clone());
                    async move { read_group(&shared, &opened, rg).await }
                })
                .buffered(GROUP_PREFETCH)
        })
        .try_flatten()
        .map_ok(move |pieces| {
            let output = output_for_pieces.clone();
            stream::iter(pieces.into_iter().map(move |piece| piece.widen(&output)))
        })
        .try_flatten();
    Ok(Box::pin(RecordBatchStreamAdapter::new(output, batches)))
}

/// The dynamic filters' current values as a statistics predicate; `None`
/// while they cannot skip anything (not built yet, or not usable).
fn dynamic_pruning(shared: &Shared) -> Result<Option<PruningPredicate>> {
    let snapshots = shared
        .dynamic
        .iter()
        .map(|f| snapshot_physical_expr(f.clone()))
        .collect::<Result<Vec<_>>>()?;
    Ok(conjunction_opt(snapshots)
        .and_then(|p| {
            PruningPredicateBuilder::new()
                .with_file_schema(shared.table_schema.clone())
                .try_build(p)
                .ok()
        })
        .filter(|p| !p.always_true()))
}

/// Which filter a [`RowFilter`] holds: its threshold and its counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilterKind {
    /// The scan's own predicate.
    Static,
    /// Dynamic filters a parent pushed to the scan.
    Dynamic,
}

impl FilterKind {
    /// The share of rows the filter must drop to stay after its trial.
    fn keep_dropping(self) -> f64 {
        match self {
            FilterKind::Static => KEEP_DROPPING_STATIC,
            FilterKind::Dynamic => KEEP_DROPPING,
        }
    }

    /// Counters of rows dropped, rows evaluated and time spent.
    fn counters(self) -> (Counter, Counter, Counter) {
        match self {
            FilterKind::Static => (
                Counter::StaticRowsPruned,
                Counter::StaticFilterRows,
                Counter::StaticFilterMicros,
            ),
            FilterKind::Dynamic => (
                Counter::DynamicRowsPruned,
                Counter::DynamicFilterRows,
                Counter::DynamicFilterMicros,
            ),
        }
    }
}

/// Filters over the output columns they read: they are evaluated on those
/// columns alone, before the others are widened, so the rows they drop are
/// never widened.
struct RowFilter {
    /// The conjunction, over `keys`.
    filter: Arc<dyn PhysicalExpr>,
    keys: SchemaRef,
    /// The output position of each of `keys`' columns.
    columns: Vec<usize>,
    trial: Arc<FilterTrial>,
    kind: FilterKind,
}

/// Rows a scan's dynamic filters are tried on, over all its partitions,
/// before the scan judges them.
const TRIAL_ROWS: u64 = 256 * 1024;
/// The share of rows a dynamic filter must drop to stay. Evaluating it costs
/// about as much as a row it drops saves (10-12 ns a row in TPC-H SF1, run
/// 49461610580: the join repeats the same hash lookup), so it pays only when
/// nearly every row drops. The threshold comes from that run's counters and
/// is judged by the next same-run A/B.
const KEEP_DROPPING: f64 = 0.99;
/// The same for the scan's predicate. Its rows are evaluated again by the
/// filter above the scan, but each row it drops here saves widening and
/// slicing every payload column and the filter's own copy, which is worth
/// more than one evaluation; half the rows is the break-even guess, judged
/// by the combined benchmark (PERFORMANCE_HISTORY round 15).
const KEEP_DROPPING_STATIC: f64 = 0.5;

impl RowFilter {
    fn new(
        filter: Arc<dyn PhysicalExpr>,
        output: &SchemaRef,
        trial: Arc<FilterTrial>,
        kind: FilterKind,
    ) -> Result<Self> {
        let mut columns: Vec<usize> = collect_columns(&filter).iter().map(|c| c.index()).collect();
        columns.sort_unstable();
        columns.dedup();
        let keys = Arc::new(output.project(&columns)?);
        Ok(Self {
            filter: reassign_expr_columns(filter, &keys)?,
            keys,
            columns,
            trial,
            kind,
        })
    }

    /// Whether the filter has been tried long enough and drops too few rows.
    fn not_worth_it(&self) -> bool {
        let seen = self.trial.seen.load(Ordering::Relaxed);
        seen >= TRIAL_ROWS
            && (self.trial.dropped.load(Ordering::Relaxed) as f64)
                < self.kind.keep_dropping() * seen as f64
    }

    /// The filter evaluated with its dictionary-kept string columns as they
    /// are kept: comparisons and IN lists look at each distinct value once.
    /// The other columns are widened. `None` when no column is a dictionary,
    /// or the filter cannot take one (it is then evaluated on plain strings).
    fn on_dictionaries(
        &self,
        current: &Arc<dyn PhysicalExpr>,
        arrays: &[ArrayRef],
        rows: usize,
    ) -> Option<ArrayRef> {
        use datafusion::arrow::datatypes::{Field, Schema};
        if !self
            .columns
            .iter()
            .any(|&i| matches!(arrays[i].data_type(), DataType::Dictionary(..)))
        {
            return None;
        }
        // A filter on one dictionary column: evaluated once per distinct
        // value (and once on a null, for rows without a value), then looked
        // up by each row's key. This holds for any deterministic expression
        // of that column, as the scan's predicate and dynamic filters are.
        if let [i] = self.columns[..]
            && let Some(dict) = arrays[i].as_any_dictionary_opt()
            && dict.values().data_type() == self.keys.field(0).data_type()
        {
            use datafusion::arrow::array::new_null_array;
            let distinct = dict.values().len();
            let values = concat(&[
                dict.values().as_ref(),
                new_null_array(dict.values().data_type(), 1).as_ref(),
            ])
            .ok()?;
            let values = RecordBatch::try_new(self.keys.clone(), vec![values]).ok()?;
            let per_value = current
                .evaluate(&values)
                .ok()?
                .into_array(distinct + 1)
                .ok()?;
            if per_value.data_type() != &DataType::Boolean {
                return None;
            }
            let keep: ArrayRef = Arc::new(by_key(dict, per_value.as_boolean_opt()?)?);
            return (keep.len() == rows).then_some(keep);
        }
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut keys = Vec::with_capacity(self.columns.len());
        for (field, &i) in self.keys.fields().iter().zip(&self.columns) {
            let array = match arrays[i].data_type() {
                DataType::Dictionary(_, value) if value.as_ref() == field.data_type() => {
                    arrays[i].clone()
                }
                _ => widen(arrays[i].clone(), field.data_type()).ok()?,
            };
            fields.push(Field::new(
                field.name(),
                array.data_type().clone(),
                field.is_nullable(),
            ));
            keys.push(array);
        }
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            keys,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .ok()?;
        let keep = current.evaluate(&batch).ok()?.into_array(rows).ok()?;
        (keep.data_type() == &DataType::Boolean && keep.len() == rows).then_some(keep)
    }

    /// Which of the `rows` rows of `arrays` (cached chunks, in output
    /// order) the filters' current value keeps (a null is not kept, as in
    /// a filter); `None` while it keeps every row.
    fn keep(
        &self,
        arrays: &[ArrayRef],
        output: &SchemaRef,
        rows: usize,
    ) -> Result<Option<BooleanArray>> {
        if self.not_worth_it() {
            return Ok(None);
        }
        let current = snapshot_physical_expr(self.filter.clone())?;
        if let Some(literal) = current.downcast_ref::<Literal>()
            && literal.value() == &ScalarValue::Boolean(Some(true))
        {
            return Ok(None);
        }
        let started = std::time::Instant::now();
        let split = split_filter::Split {
            keys: &self.keys,
            columns: &self.columns,
        }
        .keep(&current, arrays, rows)?;
        let keep = match split.map(|k| Arc::new(k) as ArrayRef) {
            Some(keep) => keep,
            None => match self.on_dictionaries(&current, arrays, rows) {
                Some(keep) => keep,
                None => {
                    let keys = self
                        .columns
                        .iter()
                        .map(|&i| widen(arrays[i].clone(), output.field(i).data_type()))
                        .collect::<Result<Vec<_>>>()?;
                    let batch = RecordBatch::try_new_with_options(
                        self.keys.clone(),
                        keys,
                        &RecordBatchOptions::new().with_row_count(Some(rows)),
                    )?;
                    current.evaluate(&batch)?.into_array(rows)?
                }
            },
        };
        let (_, evaluated, micros) = self.kind.counters();
        add(evaluated, rows as u64);
        add(micros, started.elapsed().as_micros() as u64);
        let keep = keep.as_boolean_opt().ok_or_else(|| {
            DataFusionError::Internal(format!(
                "a row filter returned {} instead of booleans",
                keep.data_type()
            ))
        })?;
        let kept = keep.true_count();
        self.trial.seen.fetch_add(rows as u64, Ordering::Relaxed);
        self.trial
            .dropped
            .fetch_add((rows - kept) as u64, Ordering::Relaxed);
        Ok((kept < rows).then(|| keep.clone()))
    }
}

fn parquet(e: datafusion::parquet::errors::ParquetError) -> DataFusionError {
    DataFusionError::ParquetError(Box::new(e))
}

/// `array` as the cache keeps it: integers, and decimals of at most 18
/// digits (their unscaled values), in the narrowest integer type their
/// values fit; anything else as decoded.
fn compact(array: ArrayRef) -> ArrayRef {
    let ints: ArrayRef = match array.data_type() {
        DataType::Decimal128(p, _) if *p <= 18 => return compact_decimal(&array),
        DataType::Int32 => {
            // Reduce at the stored width. Widening the entire column just
            // to find two bounds would allocate eight bytes per row.
            let values = array.as_primitive::<Int32Type>();
            let low = arrow_min(values).unwrap_or_default();
            let high = arrow_max(values).unwrap_or_default();
            let target = if low >= i32::from(i8::MIN) && high <= i32::from(i8::MAX) {
                DataType::Int8
            } else if low >= i32::from(i16::MIN) && high <= i32::from(i16::MAX) {
                DataType::Int16
            } else {
                return array;
            };
            return cast(&array, &target).unwrap_or(array);
        }
        DataType::Int64 => array.clone(),
        DataType::Utf8 => return dictionary(array),
        _ => return array,
    };
    let as64 = match cast(&ints, &DataType::Int64) {
        Ok(a) => a,
        Err(_) => return ints,
    };
    let values = as64.as_primitive::<Int64Type>();
    let (low, high) = match (arrow_min(values), arrow_max(values)) {
        (Some(low), Some(high)) => (low, high),
        _ => (0, 0),
    };
    let narrowest = [
        (i64::from(i8::MIN), i64::from(i8::MAX), DataType::Int8),
        (i64::from(i16::MIN), i64::from(i16::MAX), DataType::Int16),
        (i64::from(i32::MIN), i64::from(i32::MAX), DataType::Int32),
    ]
    .into_iter()
    .find(|(min, max, _)| low >= *min && high <= *max)
    .map(|(_, _, t)| t)
    .unwrap_or(DataType::Int64);
    if &narrowest == ints.data_type() {
        return ints;
    }
    cast(&as64, &narrowest).unwrap_or(ints)
}

/// A decimal of at most 18 digits as its unscaled values in the narrowest
/// integer type they fit: the bounds read from the decoded values, then one
/// pass writing the narrow values, without an eight-byte copy in between.
fn compact_decimal(array: &ArrayRef) -> ArrayRef {
    use datafusion::arrow::datatypes::ArrowPrimitiveType;
    let decimals = array.as_primitive::<Decimal128Type>();
    let (low, high) = match (arrow_min(decimals), arrow_max(decimals)) {
        (Some(low), Some(high)) => (low, high),
        _ => (0, 0),
    };
    fn narrow<T: ArrowPrimitiveType>(
        decimals: &PrimitiveArray<Decimal128Type>,
        to: fn(i128) -> T::Native,
    ) -> ArrayRef {
        Arc::new(decimals.unary::<_, T>(to))
    }
    // Every value lies within [low, high], so each `as` below is exact.
    let fits = |min: i128, max: i128| low >= min && high <= max;
    if fits(i128::from(i8::MIN), i128::from(i8::MAX)) {
        narrow::<Int8Type>(decimals, |v| v as i8)
    } else if fits(i128::from(i16::MIN), i128::from(i16::MAX)) {
        narrow::<Int16Type>(decimals, |v| v as i16)
    } else if fits(i128::from(i32::MIN), i128::from(i32::MAX)) {
        narrow::<Int32Type>(decimals, |v| v as i32)
    } else {
        narrow::<Int64Type>(decimals, |v| v as i64)
    }
}

/// Distinct values a string chunk may have to be kept as a dictionary.
const DICTIONARY_VALUES: usize = 256;

/// A string chunk with few distinct values (a TPC-H ship mode, brand or
/// market segment) kept as a dictionary of them with one-byte keys: a filter
/// on it compares each distinct value once and maps the keys
/// ([`RowFilter::keep`]), instead of comparing every row's bytes, and it
/// takes about a byte a row. Any other string chunk is kept as it is.
fn dictionary(array: ArrayRef) -> ArrayRef {
    use datafusion::arrow::array::StringDictionaryBuilder;
    use datafusion::arrow::datatypes::UInt8Type;
    // One pass: each value is hashed once into the builder, which refuses
    // the 257th distinct value (the key no longer fits a byte), and the
    // chunk is then kept as it was decoded.
    let strings = array.as_string::<i32>();
    let mut builder = StringDictionaryBuilder::<UInt8Type>::with_capacity(
        strings.len(),
        DICTIONARY_VALUES,
        DICTIONARY_VALUES * 16,
    );
    for value in strings.iter() {
        match value {
            Some(v) => {
                if builder.append(v).is_err() {
                    return array;
                }
            }
            None => builder.append_null(),
        }
    }
    Arc::new(builder.finish())
}

/// Each row's answer looked up by its dictionary key in `per_value`, the
/// answer for each of the dictionary's values with one more slot last for a
/// row without a key. A null answer is false: the row is dropped, as a filter
/// drops it. One table lookup a row, written 64 rows at a time, instead of
/// widening the keys and gathering the answers. `None` for a key type the
/// cache does not keep.
fn by_key(
    dict: &dyn datafusion::arrow::array::AnyDictionaryArray,
    per_value: &BooleanArray,
) -> Option<BooleanArray> {
    use datafusion::arrow::buffer::BooleanBuffer;
    use datafusion::arrow::datatypes::{UInt8Type, UInt16Type, UInt32Type};
    let distinct = dict.values().len();
    if per_value.len() != distinct + 1 {
        return None;
    }
    let answer = |i: usize| per_value.is_valid(i) && per_value.value(i);
    let on_null = answer(distinct);
    let keys = dict.keys();
    let rows = keys.len();
    // A key past the dictionary, which a valid array never has, is false.
    fn wide<K: datafusion::arrow::datatypes::ArrowPrimitiveType>(
        keys: &dyn Array,
        truth: &[bool],
        on_null: bool,
    ) -> Option<BooleanBuffer>
    where
        K::Native: TryInto<usize>,
    {
        let keys = keys.as_primitive_opt::<K>()?;
        let values = keys.values();
        let at = |i: usize| -> bool {
            values[i]
                .try_into()
                .ok()
                .and_then(|k: usize| truth.get(k).copied())
                .unwrap_or(false)
        };
        Some(match keys.nulls() {
            None => BooleanBuffer::collect_bool(keys.len(), at),
            Some(nulls) => BooleanBuffer::collect_bool(keys.len(), |i| {
                if nulls.is_valid(i) { at(i) } else { on_null }
            }),
        })
    }
    let bits = match keys.data_type() {
        DataType::UInt8 => {
            // Every byte indexes the table, so the lookup has no bounds test.
            let mut truth = [false; 256];
            for (i, t) in truth.iter_mut().enumerate().take(distinct) {
                *t = answer(i);
            }
            let keys = keys.as_primitive_opt::<UInt8Type>()?;
            let values = keys.values();
            match keys.nulls() {
                None => BooleanBuffer::collect_bool(rows, |i| truth[values[i] as usize]),
                Some(nulls) => BooleanBuffer::collect_bool(rows, |i| {
                    if nulls.is_valid(i) {
                        truth[values[i] as usize]
                    } else {
                        on_null
                    }
                }),
            }
        }
        other => {
            let truth: Vec<bool> = (0..distinct).map(answer).collect();
            match other {
                DataType::UInt16 => wide::<UInt16Type>(keys, &truth, on_null)?,
                DataType::UInt32 => wide::<UInt32Type>(keys, &truth, on_null)?,
                DataType::Int32 => wide::<Int32Type>(keys, &truth, on_null)?,
                _ => return None,
            }
        }
    };
    (bits.len() == rows).then(|| BooleanArray::new(bits, None))
}

/// A kept chunk as the scan reads it ([`compact`] undone, then cast).
fn widen(array: ArrayRef, to: &DataType) -> Result<ArrayRef> {
    if array.data_type() == to {
        return Ok(array);
    }
    let started = std::time::Instant::now();
    let result = widen_numeric(array, to);
    let kind = if matches!(to, DataType::Decimal128(..)) {
        Counter::DecodedDecimalWidenNanos
    } else {
        Counter::DecodedOtherWidenNanos
    };
    add(kind, started.elapsed().as_nanos() as u64);
    result
}

fn widen_numeric(array: ArrayRef, to: &DataType) -> Result<ArrayRef> {
    if to == &DataType::Utf8
        && let Some(strings) = expand_dictionary(&array)
    {
        return Ok(strings);
    }
    if let Some(width) = to.primitive_width() {
        add(Counter::DecodedWidenBytes, (width * array.len()) as u64);
    }
    if let DataType::Decimal128(p, s) = to
        && array.data_type().is_integer()
    {
        // Straight from the kept width to i128, without an Int64 copy.
        let wide: PrimitiveArray<Decimal128Type> = match array.data_type() {
            DataType::Int8 => array.as_primitive::<Int8Type>().unary(i128::from),
            DataType::Int16 => array.as_primitive::<Int16Type>().unary(i128::from),
            DataType::Int32 => array.as_primitive::<Int32Type>().unary(i128::from),
            DataType::Int64 => array.as_primitive::<Int64Type>().unary(i128::from),
            _ => cast(&array, &DataType::Int64)?
                .as_primitive::<Int64Type>()
                .unary(i128::from),
        };
        return Ok(Arc::new(wide.with_precision_and_scale(*p, *s)?));
    }
    Ok(cast_with_options(
        &array,
        to,
        &CastOptions {
            safe: false,
            ..Default::default()
        },
    )?)
}

/// A kept string dictionary ([`dictionary`]) as plain strings: each row's
/// value bytes copied straight from the dictionary into one buffer. The
/// general cast goes through a `take` per row, which costs a scan more than
/// the filter on the dictionary saved.
fn expand_dictionary(array: &ArrayRef) -> Option<ArrayRef> {
    use datafusion::arrow::array::{DictionaryArray, StringArray};
    use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use datafusion::arrow::datatypes::UInt8Type;
    let dict = array
        .as_any()
        .downcast_ref::<DictionaryArray<UInt8Type>>()?;
    let values = dict.values().as_string_opt::<i32>()?;
    if values.null_count() > 0 {
        return None;
    }
    let keys = dict.keys().values();
    let value_offsets = values.value_offsets();
    let value_bytes = values.value_data();
    let distinct = values.len();
    if distinct == 0 {
        return None;
    }
    // A null row's key is not read for its value, but it may hold any byte;
    // it is read as the first value, whose bytes the null mask hides.
    let at = |k: u8| {
        if (k as usize) < distinct {
            k as usize
        } else {
            0
        }
    };
    let width = |k: usize| (value_offsets[k + 1] - value_offsets[k]) as usize;
    let uniform = (1..distinct)
        .all(|k| width(k) == width(0))
        .then(|| width(0));
    let (offsets, bytes): (Vec<i32>, Vec<u8>) = match uniform {
        // Flags and codes of one byte: a lookup per row.
        Some(1) => {
            let mut table = [0u8; 256];
            for (k, slot) in table.iter_mut().enumerate().take(distinct) {
                *slot = value_bytes[value_offsets[k] as usize];
            }
            let rows = i32::try_from(keys.len()).ok()?;
            (
                (0..=rows).collect(),
                keys.iter().map(|&k| table[k as usize]).collect(),
            )
        }
        Some(w) => {
            let rows = i32::try_from(keys.len()).ok()?;
            let w32 = i32::try_from(w).ok()?;
            rows.checked_mul(w32)?;
            let mut bytes = Vec::with_capacity(keys.len() * w);
            for &k in keys.iter() {
                let start = value_offsets[at(k)] as usize;
                bytes.extend_from_slice(&value_bytes[start..start + w]);
            }
            ((0..=rows).map(|i| i * w32).collect(), bytes)
        }
        None => {
            let total: usize = keys.iter().map(|&k| width(at(k))).sum();
            i32::try_from(total).ok()?;
            let mut offsets = Vec::with_capacity(keys.len() + 1);
            let mut bytes = Vec::with_capacity(total);
            offsets.push(0i32);
            for &k in keys.iter() {
                let k = at(k);
                let start = value_offsets[k] as usize;
                bytes.extend_from_slice(&value_bytes[start..start + width(k)]);
                offsets.push(bytes.len() as i32);
            }
            (offsets, bytes)
        }
    };
    let strings = StringArray::try_new(
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        bytes.into(),
        dict.keys().nulls().cloned(),
    )
    .ok()?;
    Some(Arc::new(strings))
}

/// One output batch of a range, its columns still as the cache keeps them
/// (zero-copy slices of the cached chunks). It is widened only when the scan
/// yields it, so the widened columns are written just before the next
/// operator reads them, in batch-sized buffers, rather than a whole row
/// group's at once.
struct Piece {
    arrays: Vec<ArrayRef>,
    rows: usize,
}

impl Piece {
    fn widen(self, output: &SchemaRef) -> Result<RecordBatch> {
        let arrays = self
            .arrays
            .into_iter()
            .zip(output.fields())
            .map(|(a, field)| widen(a, field.data_type()))
            .collect::<Result<Vec<ArrayRef>>>()?;
        Ok(RecordBatch::try_new_with_options(
            output.clone(),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(self.rows)),
        )?)
    }
}

// A static row filter has already been rebound to the projected, stable
// fields. Only enable string bounds for one unambiguous Iceberg field.
// DataFusion checks the footer order and masks legacy signed statistics.
fn same_string_key(
    keys: &SchemaRef,
    file: &datafusion::parquet::schema::types::SchemaDescriptor,
) -> bool {
    use datafusion::parquet::{
        arrow::PARQUET_FIELD_ID_META_KEY,
        basic::{LogicalType, Repetition},
    };
    let [key] = keys.fields().as_ref() else {
        return false;
    };
    if key.data_type() != &DataType::Utf8 {
        return false;
    }
    let Some(id) = key
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|v| v.parse::<i32>().ok())
        .filter(|id| *id > 0)
    else {
        return false;
    };
    let mut matches = file.root_schema().get_fields().iter().filter(|f| {
        let info = f.get_basic_info();
        f.name() == key.name() || (info.has_id() && info.id() == id)
    });
    let Some(field) = matches.next() else {
        return false;
    };
    let info = field.get_basic_info();
    matches.next().is_none()
        && field.name() == key.name()
        && field.is_primitive()
        && info.has_repetition()
        && info.repetition()
            == if key.is_nullable() {
                Repetition::OPTIONAL
            } else {
                Repetition::REQUIRED
            }
        && info.has_id()
        && info.id() == id
        && matches!(info.logical_type_ref(), Some(LogicalType::String))
}

/// One range with its footer read and its row groups chosen: the kept row
/// groups are read by [`read_group`], a few at a time.
struct Opened {
    range: Range,
    metadata: Arc<datafusion::parquet::file::metadata::ParquetMetaData>,
    schema_descr: datafusion::parquet::schema::types::SchemaDescPtr,
    kept: Vec<usize>,
    /// Each output column's index in the file; `None` for one the file was
    /// written without.
    columns: Vec<Option<usize>>,
    /// For each output column the file lacks, the value it reads.
    absent: Vec<Option<ScalarValue>>,
    file_key: Option<(Arc<str>, u64, u64)>,
    scope: io_cache::Scope,
    /// The file's Arrow reader metadata, built by the first row group that
    /// decodes.
    decode_meta: std::sync::OnceLock<ArrowReaderMetadata>,
}

/// Row groups of one range read at once: the next one's bytes are fetched
/// while the current one is decoded and filtered, so a cold scan does not
/// wait on the object store between row groups.
const GROUP_PREFETCH: usize = 3;
/// Ranges of one partition opened at once: the next range's footer is read
/// while the current one's row groups go up.
const RANGE_PREFETCH: usize = 2;

/// The pieces of `range` in order, its row groups read one after another
/// (tests; [`read`] pipelines them).
#[cfg(test)]
async fn range_batches(shared: &Shared, range: &Range) -> Result<Vec<Piece>> {
    let opened = open_range(shared, range).await?;
    let mut out = Vec::new();
    for &rg in &opened.kept {
        out.extend(read_group(shared, &opened, rg).await?);
    }
    Ok(out)
}

/// Reads `range`'s footer and keeps the row groups the range owns that the
/// scan's predicate and dynamic filters cannot skip.
async fn open_range(shared: &Shared, range: &Range) -> Result<Opened> {
    let mut footer = FileIoReader::new(
        shared.file_io.clone(),
        range.path.clone(),
        range.size,
        Some(shared.footer_hint),
    );
    let metadata = footer.get_metadata(None).await.map_err(parquet)?;
    let schema_descr = metadata.file_metadata().schema_descr_ptr();
    let groups = metadata.row_groups();
    let mapping = columns_of(shared, &schema_descr, &range.path)?;

    // The row groups DataFusion's reader would give this range.
    let mut filter = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(groups.len()));
    let (start, end) = crate::parquet_read::byte_range(range.start, range.length)?;
    filter.prune_by_range(
        groups,
        &FileRange { start, end },
        RowGroupRangeAssignment::StartOffset,
    );
    let plan = filter.build();
    let in_range = plan.row_group_indexes().len();
    let mut filter = RowGroupAccessPlanFilter::new(plan);
    // Statistics are matched to columns by name: a file whose columns do
    // not all hold the scan's names and types is read without skipping.
    if let Some(pruning) = shared.pruning.as_ref().filter(|_| mapping.same) {
        let metrics = ExecutionPlanMetricsSet::new();
        let metrics = ParquetFileMetrics::new(0, &range.path, &metrics);
        if shared
            .static_rows
            .as_ref()
            .is_some_and(|r| same_string_key(&r.keys, &schema_descr))
        {
            filter.prune_by_statistics_with_metadata(
                &shared.table_schema,
                &metadata,
                pruning,
                &metrics,
            );
        } else {
            filter.prune_by_statistics(
                &shared.table_schema,
                &schema_descr,
                groups,
                pruning,
                &metrics,
            );
        }
    }
    let plan = filter.build();
    let after_static = plan.row_group_indexes().len();
    add(Counter::RowGroupsPruned, (in_range - after_static) as u64);
    let mut filter = RowGroupAccessPlanFilter::new(plan);
    if mapping.same
        && let Some(pruning) = dynamic_pruning(shared)?
    {
        let metrics = ExecutionPlanMetricsSet::new();
        filter.prune_by_statistics(
            &shared.table_schema,
            &schema_descr,
            groups,
            &pruning,
            &ParquetFileMetrics::new(0, &range.path, &metrics),
        );
    }
    let kept = filter.build().row_group_indexes();
    add(
        Counter::RowGroupsPrunedDynamic,
        (after_static - kept.len()) as u64,
    );

    let covers = io_cache::covers(shared.file_io.io.config());
    let file_key = covers
        .as_ref()
        .and_then(|c| io_cache::decoded_file(c, &range.path));
    let kept = kept.to_vec();
    Ok(Opened {
        range: range.clone(),
        scope: io_cache::scope(shared.file_io.io.config()),
        metadata,
        schema_descr,
        kept,
        columns: mapping.columns,
        absent: mapping.absent,
        file_key,
        decode_meta: std::sync::OnceLock::new(),
    })
}

struct Mapping {
    columns: Vec<Option<usize>>,
    absent: Vec<Option<ScalarValue>>,
    /// Every output column is in the file under its own name and type, and
    /// no other column of the file has one of their names.
    same: bool,
}

/// Where each output column is in a data file: by name for a table whose
/// names never changed (`parquet_read::eligible`), else by field id, with
/// the columns the file was written without read as their default.
fn columns_of(
    shared: &Shared,
    schema_descr: &datafusion::parquet::schema::types::SchemaDescriptor,
    path: &str,
) -> Result<Mapping> {
    let roots = schema_descr.root_schema().get_fields();
    let output = shared.output.fields();
    let Some(ids) = &shared.by_id else {
        let columns = output
            .iter()
            .map(|f| {
                roots
                    .iter()
                    .position(|r| r.name() == f.name())
                    .map(Some)
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "column {} is not in data file {path}",
                            f.name()
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        return Ok(Mapping {
            absent: vec![None; columns.len()],
            columns,
            same: true,
        });
    };
    if !roots.iter().all(|r| r.get_basic_info().has_id()) {
        return Err(DataFusionError::Internal(format!(
            "data file {path} has columns without field ids, and the table's names changed"
        )));
    }
    let file = parquet_to_arrow_schema(schema_descr, None).map_err(parquet)?;
    let mut same = true;
    let mut columns = Vec::with_capacity(ids.len());
    let mut absent = Vec::with_capacity(ids.len());
    for (f, by) in output.iter().zip(ids.iter()) {
        let at = roots.iter().position(|r| r.get_basic_info().id() == by.id);
        match at {
            Some(i) => {
                same &= roots[i].name() == f.name() && file.field(i).data_type() == f.data_type();
                absent.push(None);
            }
            None => {
                same = false;
                absent.push(Some(match &by.default {
                    Some(value) => value.clone(),
                    None => ScalarValue::try_from(f.data_type())?,
                }));
            }
        }
        same &= roots
            .iter()
            .all(|r| r.name() != f.name() || r.get_basic_info().id() == by.id);
        columns.push(at);
    }
    Ok(Mapping {
        columns,
        absent,
        same,
    })
}

/// How long a scan waits for another scan decoding the same chunks before
/// it decodes them itself.
const FILL_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

/// The pieces of row group `rg` of an opened range: each projected column
/// from the decoded cache or decoded whole and kept, then the scan's
/// predicate and dynamic filters drop rows before the batches go up.
async fn read_group(shared: &Shared, opened: &Opened, rg: usize) -> Result<Vec<Piece>> {
    // A row group served from the cache never waits on storage, so a scan
    // of cached chunks never returns to the runtime by itself: one worker
    // thread could run several partitions' scans in turn while the others
    // sat idle (a fully cached GROUP BY took 140, 250, 380 or 500 ms by
    // how many partitions shared a thread). Yielding once per row group
    // lets idle workers take the other partitions.
    tokio::task::yield_now().await;
    let (range, metadata, schema_descr) = (&opened.range, &opened.metadata, &opened.schema_descr);
    let (columns, file_key) = (opened.columns.as_slice(), &opened.file_key);
    // Columns the file was written without are one value, never read.
    let groups = metadata.row_groups();
    let mut out = Vec::new();
    let rows = groups[rg].num_rows() as usize;
    if rows == 0 {
        return Ok(out);
    }
    let key = |column: usize| {
        file_key
            .as_ref()
            .map(|(k, size, generation)| (k.clone(), *size, rg as u32, column as u32, *generation))
    };
    let mut arrays: Vec<Option<ArrayRef>> = columns
        .iter()
        .zip(&opened.absent)
        .map(|(c, absent)| match (c, absent) {
            (Some(c), _) => Ok(key(*c).and_then(|k| io_cache::decoded_get(&k))),
            (None, Some(value)) => value.to_array_of_size(rows).map(Some),
            (None, None) => Err(DataFusionError::Internal(
                "a column neither in the file nor defaulted".into(),
            )),
        })
        .collect::<Result<_>>()?;

    let mut missing: Vec<usize> = columns
        .iter()
        .zip(&arrays)
        .filter(|(_, a)| a.is_none())
        .filter_map(|(c, _)| *c)
        .collect();
    missing.sort_unstable();
    missing.dedup();
    // A waiter receives no data or error from another request. After
    // notification it probes its own eligible keys, then reads any misses.
    let mut leader = None;
    if let Some(&first) = missing.first()
        && let Some(chunk) = key(first)
    {
        match fills::claim(opened.scope, chunk, &missing) {
            // The fill table is full: decode without a shared turn.
            None => add(Counter::DecodedFillUnshared, 1),
            Some(turn) => {
                let waited = matches!(turn, fills::Turn::Wait(_));
                match turn {
                    fills::Turn::Read(guard) => leader = Some(guard),
                    fills::Turn::Wait(mut done) => {
                        add(Counter::DecodedFillWaits, 1);
                        let started = std::time::Instant::now();
                        // A paused upstream consumer may stop polling the leader.
                        if tokio::time::timeout(FILL_WAIT, done.changed())
                            .await
                            .is_err()
                        {
                            add(Counter::DecodedFillWaitTimeouts, 1);
                        }
                        add(
                            Counter::DecodedFillWaitMicros,
                            started.elapsed().as_micros() as u64,
                        );
                    }
                }
                for (slot, c) in arrays.iter_mut().zip(columns) {
                    if slot.is_none()
                        && let Some(c) = c
                    {
                        *slot = key(*c).and_then(|k| io_cache::decoded_recheck(&k));
                    }
                }
                missing.retain(|c| {
                    columns
                        .iter()
                        .zip(&arrays)
                        .any(|(col, a)| *col == Some(*c) && a.is_none())
                });
                if waited && !missing.is_empty() {
                    add(Counter::DecodedFillWaitMisses, 1);
                }
            }
        }
    }
    let hits = arrays
        .iter()
        .zip(columns)
        .filter(|(a, c)| c.is_some() && a.is_some())
        .count();
    add(Counter::DecodedCacheHits, hits as u64);
    add(
        if hits == 0 {
            Counter::DecodedColdGroups
        } else if missing.is_empty() {
            Counter::DecodedFullGroups
        } else {
            Counter::DecodedPartialGroups
        },
        1,
    );
    if !missing.is_empty() {
        add(Counter::DecodedCacheMisses, missing.len() as u64);
        let read_started = std::time::Instant::now();
        add(Counter::RowsDecoded, rows as u64);
        let meta = match opened.decode_meta.get() {
            Some(m) => m.clone(),
            None => {
                let file = parquet_to_arrow_schema(
                    schema_descr,
                    metadata.file_metadata().key_value_metadata(),
                )
                .map_err(parquet)?;
                let options = ArrowReaderOptions::new().with_schema(Arc::new(file));
                let m = ArrowReaderMetadata::try_new(metadata.clone(), options).map_err(parquet)?;
                opened.decode_meta.get_or_init(|| m).clone()
            }
        };
        let reader = FileIoReader::new(
            shared.file_io.clone(),
            range.path.clone(),
            range.size,
            Some(shared.footer_hint),
        )
        .with_metadata(metadata.clone());
        let decoded: Vec<RecordBatch> =
            ParquetRecordBatchStreamBuilder::new_with_metadata(reader, meta)
                .with_row_groups(vec![rg])
                .with_projection(ProjectionMask::roots(schema_descr, missing.clone()))
                .with_batch_size(rows)
                .build()
                .map_err(parquet)?
                .try_collect()
                .await
                .map_err(parquet)?;
        add(
            Counter::DecodedReadMicros,
            read_started.elapsed().as_micros() as u64,
        );
        // The query reads the columns as decoded: widening a compacted copy
        // back would only undo the compaction. The cache keeps them
        // compacted, done on the blocking pool so the scan goes on; the
        // fill's notification waits for it, so a waiting scan finds them.
        let mut fills = Vec::with_capacity(missing.len());
        for (i, &column) in missing.iter().enumerate() {
            let parts: Vec<&dyn Array> = decoded.iter().map(|b| b.column(i).as_ref()).collect();
            let array = match parts.as_slice() {
                [one] => datafusion::arrow::array::make_array(one.to_data()),
                _ => concat(&parts)?,
            };
            if array.len() != rows {
                return Err(DataFusionError::Internal(format!(
                    "row group {rg} of {} decoded {} rows of {rows}",
                    range.path,
                    array.len()
                )));
            }
            for (slot, _) in arrays
                .iter_mut()
                .zip(columns)
                .filter(|(slot, c)| slot.is_none() && **c == Some(column))
            {
                *slot = Some(array.clone());
            }
            if let Some(k) = key(column) {
                fills.push((k, array));
            }
        }
        let path = range.path.clone();
        let fill = move || {
            let compact_started = std::time::Instant::now();
            for (k, array) in fills {
                io_cache::decoded_put(&path, k, compact(array));
            }
            add(
                Counter::DecodedCompactMicros,
                compact_started.elapsed().as_micros() as u64,
            );
            drop(leader);
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn_blocking(fill)),
            Err(_) => fill(),
        }
    } else {
        drop(leader);
    }
    let mut arrays: Vec<ArrayRef> = arrays
        .into_iter()
        .map(|a| a.expect("every column decoded or cached"))
        .collect();
    let mut rows = rows;
    // The scan's predicate first: it holds no state to wait for and
    // usually drops more than a join's keys.
    for row_filter in [&shared.static_rows, &shared.dynamic_rows]
        .into_iter()
        .flatten()
    {
        if rows == 0 {
            break;
        }
        if let Some(keep) = row_filter.keep(&arrays, &shared.output, rows)? {
            let kept = keep.true_count();
            add(row_filter.kind.counters().0, (rows - kept) as u64);
            arrays = arrays
                .iter()
                .map(|a| filter_array(a.as_ref(), &keep))
                .collect::<std::result::Result<_, _>>()?;
            rows = kept;
        }
    }
    add(Counter::RowsOut, rows as u64);
    let mut offset = 0;
    while offset < rows {
        let n = shared.batch_size.min(rows - offset);
        out.push(Piece {
            arrays: arrays.iter().map(|a| a.slice(offset, n)).collect(),
            rows: n,
        });
        offset += n;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Decimal128Array, Int32Array, Int64Array, StringArray};
    use datafusion::arrow::compute::concat_batches;

    /// Tests that read the process-wide fill counters run one at a time.
    static FILL_COUNTERS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn concurrent_cold_scans_share_the_decoded_chunk() {
        let _counters = FILL_COUNTERS.lock().await;
        use datafusion::parquet::arrow::ArrowWriter;
        use iceberg::io::{FileIOBuilder, MemoryStorageFactory};
        use std::collections::HashSet;
        let path = "memory://warehouse/overlap/file.parquet";
        let file_io = FileIOBuilder::new(Arc::new(MemoryStorageFactory))
            .with_prop(io_cache::COVERS_PROP, "memory://warehouse/overlap")
            .build();
        let n = 131_072;
        let array = Int64Array::from_iter_values(0..n);
        let batch = RecordBatch::try_from_iter([("id", Arc::new(array) as ArrayRef)]).unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();
        let size = data.len() as u64;
        file_io
            .new_output(path)
            .unwrap()
            .write(data.into())
            .await
            .unwrap();
        io_cache::note_data_file(path, size);
        let shared = Arc::new(Shared {
            file_io: PartitionIo {
                io: file_io,
                bytes: Arc::default(),
                vended: None,
                by_name: None,
            },
            by_id: None,
            table_schema: batch.schema(),
            output: batch.schema(),
            pruning: None,
            dynamic: vec![],
            dynamic_rows: None,
            static_rows: None,
            batch_size: n as usize,
            footer_hint: 65536,
        });
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let jobs = (0..8).map(|_| {
            let shared = shared.clone();
            let barrier = barrier.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                range_batches(
                    &shared,
                    &Range {
                        path: path.into(),
                        size,
                        start: 0,
                        length: size,
                    },
                )
                .await
                .unwrap()
            })
        });
        let scans = futures::future::try_join_all(jobs).await.unwrap();
        // The scan that decoded the chunk reads it as decoded; every other
        // scan waited for the one compacted copy the cache keeps, so no scan
        // decoded it a second time.
        let mut decoded = 0;
        let mut kept = HashSet::new();
        for pieces in &scans {
            assert_eq!(pieces.len(), 1);
            let array = &pieces[0].arrays[0];
            if array.data_type() == &DataType::Int64 {
                decoded += 1;
            } else {
                kept.insert(array.to_data().buffers()[0].as_ptr());
            }
            assert_eq!(
                cast(array, &DataType::Int64).unwrap().as_ref(),
                batch.column(0).as_ref()
            );
        }
        io_cache::evict_file(path);
        assert_eq!((decoded, kept.len()), (1, 1));
    }

    /// A table whose schema evolved: the file calls field 1 `old` as an
    /// int and field 2 a float, the table calls them `x` (long) and `f`
    /// (double), and fields 3 and 4 came after the file. Each is found by
    /// its id, promoted, or read as its default or null, and the predicate
    /// on the renamed column still drops rows, though not by statistics.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn evolved_columns_are_found_by_field_id() {
        use datafusion::arrow::array::{Float32Array, Float64Array};
        use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
        use datafusion::logical_expr::Operator;
        use datafusion::parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};
        use iceberg::io::{FileIOBuilder, MemoryStorageFactory};
        let id = |f: Field, n: i32| {
            f.with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), n.to_string())])
        };
        let file_schema = Arc::new(ArrowSchema::new(vec![
            id(Field::new("old", DataType::Int32, true), 1),
            id(Field::new("f", DataType::Float32, true), 2),
        ]));
        let batch = RecordBatch::try_new(
            file_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
                Arc::new(Float32Array::from(vec![0.5, 1.5, 2.5])) as ArrayRef,
            ],
        )
        .unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), file_schema, None).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();
        let size = data.len() as u64;
        let path = "memory://warehouse/evolved/file.parquet";
        let file_io = FileIOBuilder::new(Arc::new(MemoryStorageFactory)).build();
        file_io
            .new_output(path)
            .unwrap()
            .write(data.into())
            .await
            .unwrap();
        let table = Arc::new(ArrowSchema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
            Field::new("c", DataType::Utf8, true),
            Field::new("n", DataType::Int32, true),
        ]));
        let by_id = vec![
            ById {
                id: 1,
                default: None,
            },
            ById {
                id: 2,
                default: None,
            },
            ById {
                id: 3,
                default: Some(ScalarValue::Utf8(Some("d".into()))),
            },
            ById {
                id: 4,
                default: None,
            },
        ];
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("x", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
        ));
        let stream = read(
            PartitionIo {
                io: file_io,
                bytes: Arc::default(),
                vended: None,
                by_name: None,
            },
            vec![Range {
                path: path.into(),
                size,
                start: 0,
                length: size,
            }],
            table.clone(),
            &[0, 1, 2, 3],
            Some(Arc::new(by_id)),
            Some(predicate),
            vec![],
            Arc::new(FilterTrial::default()),
            1024,
            65536,
        )
        .unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        let out = concat_batches(&table, &batches).unwrap();
        assert_eq!(
            out.column(0).as_ref(),
            &Int64Array::from(vec![2, 3]) as &dyn Array
        );
        assert_eq!(
            out.column(1).as_ref(),
            &Float64Array::from(vec![1.5, 2.5]) as &dyn Array
        );
        assert_eq!(
            out.column(2).as_ref(),
            &StringArray::from(vec!["d", "d"]) as &dyn Array
        );
        assert_eq!(out.column(3).null_count(), 2);
    }

    /// A file without field ids cannot be read by id.
    #[tokio::test]
    async fn a_file_without_field_ids_is_refused_when_names_changed() {
        use datafusion::parquet::arrow::ArrowWriter;
        use iceberg::io::{FileIOBuilder, MemoryStorageFactory};
        let batch =
            RecordBatch::try_from_iter([("a", Arc::new(Int32Array::from(vec![1])) as ArrayRef)])
                .unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();
        let size = data.len() as u64;
        let path = "memory://warehouse/noids/file.parquet";
        let file_io = FileIOBuilder::new(Arc::new(MemoryStorageFactory)).build();
        file_io
            .new_output(path)
            .unwrap()
            .write(data.into())
            .await
            .unwrap();
        let stream = read(
            PartitionIo {
                io: file_io,
                bytes: Arc::default(),
                vended: None,
                by_name: None,
            },
            vec![Range {
                path: path.into(),
                size,
                start: 0,
                length: size,
            }],
            batch.schema(),
            &[0],
            Some(Arc::new(vec![ById {
                id: 1,
                default: None,
            }])),
            None,
            vec![],
            Arc::new(FilterTrial::default()),
            1024,
            65536,
        )
        .unwrap();
        let error = stream
            .try_collect::<Vec<RecordBatch>>()
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("without field ids"), "{error}");
    }

    /// One cold row group read by `sessions` scans started together: the
    /// fill counters and how many times the row group was decoded. Every scan
    /// gets the right rows whether it led, waited or read alone.
    async fn cold_sessions(sessions: usize) -> [u64; 5] {
        use datafusion::parquet::arrow::ArrowWriter;
        use iceberg::io::{FileIOBuilder, MemoryStorageFactory};
        let path = format!("memory://warehouse/sessions{sessions}/file.parquet");
        let file_io = FileIOBuilder::new(Arc::new(MemoryStorageFactory))
            .with_prop(
                io_cache::COVERS_PROP,
                format!("memory://warehouse/sessions{sessions}"),
            )
            .build();
        let n = 262_144;
        let ids = Int64Array::from_iter_values((0..n).map(|i| i * 7919 % 1_000_003));
        let batch = RecordBatch::try_from_iter([("id", Arc::new(ids) as ArrayRef)]).unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();
        let size = data.len() as u64;
        file_io
            .new_output(&path)
            .unwrap()
            .write(data.into())
            .await
            .unwrap();
        io_cache::note_data_file(&path, size);
        let shared = Arc::new(Shared {
            file_io: PartitionIo {
                io: file_io,
                bytes: Arc::default(),
                vended: None,
                by_name: None,
            },
            by_id: None,
            table_schema: batch.schema(),
            output: batch.schema(),
            pruning: None,
            dynamic: vec![],
            dynamic_rows: None,
            static_rows: None,
            batch_size: n as usize,
            footer_hint: 65536,
        });
        let counters = [
            Counter::DecodedFillWaits,
            Counter::DecodedFillWaitTimeouts,
            Counter::DecodedFillWaitMisses,
            Counter::DecodedFillUnshared,
            Counter::RowsDecoded,
        ];
        let before = counters.map(crate::io_stats::get);
        let barrier = Arc::new(tokio::sync::Barrier::new(sessions));
        let jobs = (0..sessions).map(|_| {
            let (shared, barrier, path) = (shared.clone(), barrier.clone(), path.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                let range = Range {
                    path,
                    size,
                    start: 0,
                    length: size,
                };
                range_batches(&shared, &range).await.unwrap()
            })
        });
        for pieces in futures::future::try_join_all(jobs).await.unwrap() {
            let rows: usize = pieces.iter().map(|p| p.rows).sum();
            assert_eq!(rows, n as usize);
            let got = cast(&pieces[0].arrays[0], &DataType::Int64).unwrap();
            assert_eq!(got.as_ref(), batch.column(0).as_ref());
        }
        io_cache::evict_file(&path);
        let after = counters.map(crate::io_stats::get);
        let d = |i: usize| after[i] - before[i];
        [d(0), d(1), d(2), d(3), d(4) / n as u64]
    }

    /// STAB-1: how often concurrent cold scans end up decoding a chunk
    /// themselves. Up to 256 waiters share one leader's decode; past that a
    /// scan decodes alone (`decoded_fill_unshared`). With 32 waiters, 64
    /// and 128 sessions decoded the chunk 8 times. Run with `--nocapture`
    /// for the table.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn many_sessions_share_one_decode_up_to_the_waiter_limit() {
        let _counters = FILL_COUNTERS.lock().await;
        eprintln!("sessions waits timeouts wait_misses unshared decodes");
        for sessions in [1, 8, 32, 64, 128, 256] {
            let [waits, timeouts, misses, unshared, decodes] = cold_sessions(sessions).await;
            eprintln!("{sessions} {waits} {timeouts} {misses} {unshared} {decodes}");
            // Nothing here fails or stalls, so a waiter always finds the
            // leader's chunks.
            assert_eq!((timeouts, misses), (0, 0), "{sessions} sessions");
            // Only the leader and the scans that found no shared turn
            // decode; the rest wait or hit the cache.
            assert!(
                decodes >= 1 && decodes <= 1 + unshared,
                "{sessions}: {decodes}"
            );
            assert!(waits < sessions as u64, "{sessions}: {waits}");
            assert_eq!((unshared, decodes), (0, 1), "{sessions} sessions");
        }
    }

    #[test]
    fn a_filter_that_drops_too_few_rows_stops_after_its_trial() {
        use datafusion::arrow::datatypes::{Field, Schema};
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};

        let output: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("other", DataType::Int64, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let rows = 64 * 1024;
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows as i64));
        let arrays = vec![ids.clone(), ids];
        // Drops 1 row in 10: below the share a filter must drop.
        let filter = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 1)),
            Operator::GtEq,
            lit(rows as i64 / 10),
        ));
        let trial = Arc::new(FilterTrial::default());
        let row_filter =
            RowFilter::new(filter.clone(), &output, trial.clone(), FilterKind::Dynamic).unwrap();
        let mut evaluated = 0;
        while row_filter.keep(&arrays, &output, rows).unwrap().is_some() {
            evaluated += rows as u64;
            assert!(evaluated <= TRIAL_ROWS, "evaluated past its trial");
        }
        assert_eq!(evaluated, TRIAL_ROWS);
        // Another partition of the same scan shares the trial: it does not
        // evaluate the filter at all.
        let other = RowFilter::new(filter, &output, trial, FilterKind::Dynamic).unwrap();
        assert!(other.keep(&arrays, &output, rows).unwrap().is_none());

        // One that drops most rows stays.
        let filter = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 1)),
            Operator::Lt,
            lit(10_i64),
        ));
        let row_filter =
            RowFilter::new(filter, &output, Arc::default(), FilterKind::Dynamic).unwrap();
        for _ in 0..2 * TRIAL_ROWS / rows as u64 {
            let keep = row_filter.keep(&arrays, &output, rows).unwrap().unwrap();
            assert_eq!(keep.true_count(), 10);
        }
    }

    /// The scan's own predicate stays at a lower share of dropped rows than
    /// a dynamic filter: one that drops 6 rows in 10 keeps running past its
    /// trial, one that drops 1 in 10 stops.
    #[test]
    fn the_scan_predicate_stays_while_it_drops_half_the_rows() {
        use datafusion::arrow::datatypes::{Field, Schema};
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};

        let output: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let rows = 64 * 1024;
        let arrays: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(0..rows as i64))];
        let drops = |share: i64| {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("id", 0)),
                Operator::GtEq,
                lit(rows as i64 * share / 10),
            )) as Arc<dyn PhysicalExpr>
        };
        let most = RowFilter::new(drops(6), &output, Arc::default(), FilterKind::Static).unwrap();
        for _ in 0..2 * TRIAL_ROWS / rows as u64 {
            assert!(most.keep(&arrays, &output, rows).unwrap().is_some());
        }
        let few = RowFilter::new(drops(1), &output, Arc::default(), FilterKind::Static).unwrap();
        let mut evaluated = 0;
        while few.keep(&arrays, &output, rows).unwrap().is_some() {
            evaluated += rows as u64;
        }
        assert_eq!(evaluated, TRIAL_ROWS);
        // A dynamic filter dropping 6 in 10 stops after its trial.
        let dynamic =
            RowFilter::new(drops(6), &output, Arc::default(), FilterKind::Dynamic).unwrap();
        let mut evaluated = 0;
        while dynamic.keep(&arrays, &output, rows).unwrap().is_some() {
            evaluated += rows as u64;
        }
        assert_eq!(evaluated, TRIAL_ROWS);
    }

    #[test]
    fn narrow_decimals_widen_to_the_scan_type() {
        let decimal: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(12_345), None, Some(-7)])
                .with_precision_and_scale(15, 2)
                .unwrap(),
        );
        let kept = compact(decimal.clone());
        assert_eq!(kept.data_type(), &DataType::Int16);
        assert!(kept.get_array_memory_size() < decimal.get_array_memory_size());
        assert_eq!(&widen(kept, decimal.data_type()).unwrap(), &decimal);

        let large: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(i128::from(i64::MAX)), Some(i128::from(i64::MIN))])
                .with_precision_and_scale(18, 0)
                .unwrap(),
        );
        let kept = compact(large.clone());
        assert_eq!(kept.data_type(), &DataType::Int64);
        assert_eq!(&widen(kept, large.data_type()).unwrap(), &large);

        // More than 18 digits stays as it is.
        let wide: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(1)])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        );
        assert_eq!(compact(wide.clone()).data_type(), wide.data_type());
    }

    #[test]
    fn int32_bounds_ignore_nulls_and_values_outside_the_slice() {
        for (values, target) in [
            (vec![], DataType::Int8),
            (vec![None, None], DataType::Int8),
            (vec![Some(-128), None, Some(127)], DataType::Int8),
            (vec![Some(-129), None], DataType::Int16),
            (vec![Some(128)], DataType::Int16),
            (vec![Some(-32768), None, Some(32767)], DataType::Int16),
            (vec![Some(-32769)], DataType::Int32),
            (vec![Some(32768)], DataType::Int32),
            (vec![Some(i32::MIN), None, Some(i32::MAX)], DataType::Int32),
        ] {
            let len = values.len();
            let padded = Int32Array::from_iter(
                [Some(i32::MIN)]
                    .into_iter()
                    .chain(values)
                    .chain([Some(i32::MAX)]),
            );
            let input: ArrayRef = Arc::new(padded.slice(1, len));
            let kept = compact(input.clone());
            assert_eq!(kept.data_type(), &target);
            if target == DataType::Int32 {
                assert!(Arc::ptr_eq(&kept, &input));
            }
            assert_eq!(&widen(kept, &DataType::Int32).unwrap(), &input);
        }
    }

    #[test]
    fn integers_keep_the_narrowest_type_and_widen_back() {
        for (values, narrow) in [
            (vec![Some(0_i64), Some(10), None], DataType::Int8),
            (vec![Some(-200_i64), Some(7)], DataType::Int16),
            (vec![Some(6_000_000_i64), Some(1)], DataType::Int32),
            (vec![Some(i64::MAX), Some(1)], DataType::Int64),
            (vec![None, None], DataType::Int8),
        ] {
            let array: ArrayRef = Arc::new(Int64Array::from(values));
            let kept = compact(array.clone());
            assert_eq!(kept.data_type(), &narrow);
            assert_eq!(&widen(kept, &DataType::Int64).unwrap(), &array);
        }
        let int32: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), Some(70_000)]));
        let kept = compact(int32.clone());
        assert_eq!(kept.data_type(), &DataType::Int32);
        let small: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), Some(7)]));
        assert_eq!(
            &widen(compact(small.clone()), &DataType::Int32).unwrap(),
            &small
        );
        // Strings with few distinct values become a dictionary and widen
        // back to the same strings; the rest are kept as decoded.
        let text: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None, Some("b")]));
        let kept = compact(text.clone());
        assert!(matches!(kept.data_type(), DataType::Dictionary(..)));
        assert_eq!(&widen(kept.clone(), &DataType::Utf8).unwrap(), &text);
        // A piece is a slice of the cached chunk.
        assert_eq!(
            &widen(kept.slice(1, 2), &DataType::Utf8).unwrap(),
            &text.slice(1, 2)
        );
        // Values of one width, and of several.
        for values in [
            vec![Some("MAIL"), Some("SHIP"), None, Some("MAIL")],
            vec![Some("AIR"), None, Some("REG AIR"), Some(""), Some("AIR")],
        ] {
            let text: ArrayRef = Arc::new(StringArray::from(values));
            let kept = compact(text.clone());
            assert!(matches!(kept.data_type(), DataType::Dictionary(..)));
            assert_eq!(&widen(kept.clone(), &DataType::Utf8).unwrap(), &text);
            assert_eq!(
                &widen(kept.slice(1, 3), &DataType::Utf8).unwrap(),
                &text.slice(1, 3)
            );
        }
        let many: ArrayRef = Arc::new(StringArray::from(
            (0..300).map(|i| i.to_string()).collect::<Vec<_>>(),
        ));
        assert_eq!(compact(many).data_type(), &DataType::Utf8);
    }

    #[test]
    fn filters_on_dictionary_chunks_match_plain_strings() {
        use datafusion::arrow::datatypes::{Field, Schema};
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column, InListExpr, lit};
        let modes: ArrayRef = Arc::new(StringArray::from(vec![
            Some("MAIL"),
            Some("SHIP"),
            None,
            Some("AIR"),
            Some("MAIL"),
        ]));
        let output = Arc::new(Schema::new(vec![Field::new("mode", DataType::Utf8, true)]));
        let column = Arc::new(Column::new("mode", 0)) as Arc<dyn PhysicalExpr>;
        let filters: Vec<Arc<dyn PhysicalExpr>> = vec![
            Arc::new(BinaryExpr::new(column.clone(), Operator::Eq, lit("MAIL"))),
            Arc::new(
                InListExpr::try_new(
                    column.clone(),
                    vec![lit("SHIP"), lit("AIR")],
                    false,
                    &output,
                )
                .unwrap(),
            ),
        ];
        for filter in filters {
            let plain = RowFilter::new(
                filter.clone(),
                &output,
                Arc::new(FilterTrial::default()),
                FilterKind::Static,
            )
            .unwrap();
            let expected = plain
                .keep(std::slice::from_ref(&modes), &output, 5)
                .unwrap();
            let kept = compact(modes.clone());
            assert!(matches!(kept.data_type(), DataType::Dictionary(..)));
            let on_dictionary = plain
                .on_dictionaries(
                    &snapshot_physical_expr(filter).unwrap(),
                    std::slice::from_ref(&kept),
                    5,
                )
                .expect("evaluated on the dictionary");
            // As a filter: a row kept only where the plain answer is true.
            let expected = expected.unwrap();
            let kept = BooleanArray::from_iter(expected.iter().map(|k| Some(k == Some(true))));
            assert_eq!(on_dictionary.as_boolean(), &kept, "{on_dictionary:?}");
        }
    }

    #[test]
    fn key_lookup_answers_each_row_and_drops_unknown_answers() {
        use datafusion::arrow::array::{DictionaryArray, UInt8Array};
        use datafusion::arrow::datatypes::UInt8Type;
        let values: ArrayRef = Arc::new(StringArray::from(vec!["AIR", "MAIL", "SHIP"]));
        let keys = UInt8Array::from(vec![Some(0), Some(2), None, Some(1), Some(2)]);
        let dict = DictionaryArray::<UInt8Type>::try_new(keys, values).unwrap();
        // One answer per value, then the answer for a row without a value.
        let per_value = BooleanArray::from(vec![Some(true), None, Some(true), Some(false)]);
        let keep = by_key(&dict, &per_value).unwrap();
        assert_eq!(
            keep,
            BooleanArray::from(vec![true, true, false, false, true])
        );
        let on_null = BooleanArray::from(vec![false, false, false, true]);
        assert_eq!(
            by_key(&dict, &on_null).unwrap(),
            BooleanArray::from(vec![false, false, true, false, false])
        );
        // An answer list of the wrong length is not used.
        assert!(by_key(&dict, &BooleanArray::from(vec![true])).is_none());
    }

    #[test]
    fn strings_with_more_distinct_values_than_a_byte_stay_plain() {
        let few: ArrayRef = Arc::new(StringArray::from(
            (0..1000)
                .map(|i| (i % 7 != 3).then(|| format!("v{}", i % 5)))
                .collect::<Vec<_>>(),
        ));
        let kept = dictionary(few.clone());
        assert!(matches!(kept.data_type(), DataType::Dictionary(..)));
        assert_eq!(widen(kept, &DataType::Utf8).unwrap().as_ref(), few.as_ref());
        let exactly: ArrayRef = Arc::new(StringArray::from(
            (0..256).map(|i| format!("v{i}")).collect::<Vec<_>>(),
        ));
        assert!(matches!(
            dictionary(exactly).data_type(),
            DataType::Dictionary(..)
        ));
        let many: ArrayRef = Arc::new(StringArray::from(
            (0..257).map(|i| format!("v{i}")).collect::<Vec<_>>(),
        ));
        let kept = dictionary(many.clone());
        assert_eq!(kept.data_type(), &DataType::Utf8);
        assert_eq!(kept.as_ref(), many.as_ref());
    }

    #[test]
    fn decimals_narrow_in_one_pass_and_widen_back_exactly() {
        let cases: [(Vec<Option<i128>>, DataType); 4] = [
            (vec![Some(0), Some(10), None, Some(-128)], DataType::Int8),
            (vec![Some(127), Some(-129), None], DataType::Int16),
            (
                vec![Some(40_000), None, Some(-2_147_483_648)],
                DataType::Int32,
            ),
            (
                vec![Some(999_999_999_999_999_999), Some(-1), None],
                DataType::Int64,
            ),
        ];
        for (values, narrow) in cases {
            let decimals: ArrayRef = Arc::new(
                Decimal128Array::from(values)
                    .with_precision_and_scale(18, 2)
                    .unwrap(),
            );
            let kept = compact(decimals.clone());
            assert_eq!(kept.data_type(), &narrow);
            assert_eq!(kept.null_count(), decimals.null_count());
            let back = widen(kept, decimals.data_type()).unwrap();
            assert_eq!(back.as_ref(), decimals.as_ref());
        }
        let all_null: ArrayRef = Arc::new(
            Decimal128Array::from(vec![None::<i128>, None])
                .with_precision_and_scale(12, 2)
                .unwrap(),
        );
        let kept = compact(all_null.clone());
        assert_eq!(
            widen(kept, all_null.data_type()).unwrap().as_ref(),
            all_null.as_ref()
        );
    }
}

#[cfg(test)]
mod string_pruning;
