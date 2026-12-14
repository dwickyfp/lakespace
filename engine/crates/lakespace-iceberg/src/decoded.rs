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
//!   as the rest of the scan, then kept.
//! - Rows are not filtered here: the scan's filters run above it, as they do
//!   after `ParquetSource`. Page-level skipping does not apply to these
//!   ranges.
//!
//! Chunks are kept small: a string column whose pages are all
//! dictionary-encoded stays a dictionary, and a decimal of at most 18 digits
//! is kept as 64-bit integers; both are widened to the scan's types when
//! read (`widen`).
//!
//! The cache follows the data block cache's rules (`io_cache`): a file is
//! served only at the size its manifest records and only to a storage whose
//! credential covers it, a scan feeding a write adds nothing, and an entry
//! goes at the maximum age, when its table is dropped or its files are
//! deleted.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Int64Array, RecordBatch, RecordBatchOptions,
};
use datafusion::arrow::compute::{CastOptions, cast_with_options, concat};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Field, FieldRef, Int64Type, Schema as ArrowSchema, SchemaRef,
};
use datafusion::common::parquet_config::RowGroupRangeAssignment;
use datafusion::datasource::listing::FileRange;
use datafusion::datasource::physical_plan::parquet::{
    ParquetAccessPlan, ParquetFileMetrics, RowGroupAccessPlanFilter,
};
use datafusion::error::{DataFusionError, Result};
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use datafusion::parquet::arrow::async_reader::{AsyncFileReader, ParquetRecordBatchStreamBuilder};
use datafusion::parquet::arrow::{ProjectionMask, parquet_to_arrow_schema};
use datafusion::parquet::basic::{Encoding, PageType};
use datafusion::parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::pruning::{PruningPredicate, PruningPredicateBuilder};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{StreamExt, TryStreamExt, stream};
use iceberg::io::FileIO;

use crate::io_cache;
use crate::io_stats::{Counter, add};
use crate::parquet_read::FileIoReader;

/// One delete-free range.
#[derive(Debug, Clone)]
pub(crate) struct Range {
    pub path: String,
    pub size: u64,
    pub start: u64,
    pub length: u64,
}

struct Shared {
    file_io: FileIO,
    /// The table's columns as the scan reads them.
    table_schema: SchemaRef,
    /// The projected columns' names and types, in output order.
    output: SchemaRef,
    pruning: Option<PruningPredicate>,
    batch_size: usize,
    footer_hint: usize,
}

/// The rows of `ranges`, projected to `projection` of `table_schema`.
pub(crate) fn read(
    file_io: FileIO,
    ranges: Vec<Range>,
    table_schema: SchemaRef,
    projection: &[usize],
    predicate: Option<Arc<dyn PhysicalExpr>>,
    batch_size: usize,
    footer_hint: usize,
) -> Result<SendableRecordBatchStream> {
    let output = Arc::new(table_schema.project(projection)?);
    // A predicate the pruning rewrite cannot use prunes nothing.
    let pruning = predicate
        .and_then(|p| {
            PruningPredicateBuilder::new()
                .with_file_schema(table_schema.clone())
                .try_build(p)
                .ok()
        })
        .filter(|p| !p.always_true());
    let shared = Arc::new(Shared {
        file_io,
        table_schema,
        output: output.clone(),
        pruning,
        batch_size: batch_size.max(1),
        footer_hint,
    });
    let batches = stream::iter(ranges)
        .then(move |range| {
            let shared = shared.clone();
            async move { range_batches(&shared, &range).await }
        })
        .map_ok(|batches| stream::iter(batches.into_iter().map(Ok)))
        .try_flatten();
    Ok(Box::pin(RecordBatchStreamAdapter::new(output, batches)))
}

fn parquet(e: datafusion::parquet::errors::ParquetError) -> DataFusionError {
    DataFusionError::ParquetError(Box::new(e))
}

/// Whether every data page of `chunk` is dictionary-encoded; `false` when
/// the footer does not say.
fn all_dictionary(chunk: &ColumnChunkMetaData) -> bool {
    let dictionary =
        |e: Encoding| matches!(e, Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY);
    if chunk.dictionary_page_offset().is_none() {
        return false;
    }
    if let Some(stats) = chunk.page_encoding_stats() {
        return stats
            .iter()
            .filter(|s| matches!(s.page_type, PageType::DATA_PAGE | PageType::DATA_PAGE_V2))
            .all(|s| dictionary(s.encoding));
    }
    chunk.page_encoding_stats_mask().is_some_and(|mask| {
        mask.is_only(Encoding::PLAIN_DICTIONARY) || mask.is_only(Encoding::RLE_DICTIONARY)
    })
}

/// The file's schema as the reader decodes it: a top-level string column
/// whose pages are all dictionary-encoded in every row group as a
/// dictionary, other strings as `Utf8View` (the type the scan declares).
fn decode_schema(file: &ArrowSchema, metadata: &ParquetMetaData) -> ArrowSchema {
    let roots = metadata
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields();
    let fields: Vec<FieldRef> = file
        .fields()
        .iter()
        .map(|f| {
            let string = matches!(f.data_type(), DataType::Utf8 | DataType::LargeUtf8);
            // A primitive root column's leaf index is its position among the
            // leaves: count the leaves before it.
            let leaf = roots
                .iter()
                .position(|r| r.name() == f.name() && r.is_primitive())
                .map(|i| roots[..i].iter().map(|r| leaves(r)).sum::<usize>());
            let dictionary = string
                && leaf.is_some_and(|leaf| {
                    metadata
                        .row_groups()
                        .iter()
                        .all(|rg| all_dictionary(rg.column(leaf)))
                });
            if dictionary {
                Arc::new(
                    Field::new(
                        f.name(),
                        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                        f.is_nullable(),
                    )
                    .with_metadata(f.metadata().clone()),
                )
            } else {
                crate::declared::string_view(f.clone())
            }
        })
        .collect();
    ArrowSchema::new_with_metadata(fields, file.metadata().clone())
}

/// The leaf columns under `t`.
fn leaves(t: &datafusion::parquet::schema::types::Type) -> usize {
    if t.is_primitive() {
        1
    } else {
        t.get_fields().iter().map(|f| leaves(f)).sum()
    }
}

/// `array` as the cache keeps it: a decimal of at most 18 digits as 64-bit
/// integers (its unscaled values), anything else as decoded.
fn compact(array: ArrayRef) -> ArrayRef {
    match array.data_type() {
        DataType::Decimal128(p, _) if *p <= 18 => {
            let narrow: Int64Array = array
                .as_primitive::<Decimal128Type>()
                .unary::<_, Int64Type>(|v| v as i64);
            Arc::new(narrow)
        }
        _ => array,
    }
}

/// A kept chunk as the scan reads it ([`compact`] undone, then cast).
fn widen(array: ArrayRef, to: &DataType) -> Result<ArrayRef> {
    if array.data_type() == to {
        return Ok(array);
    }
    if let (DataType::Int64, DataType::Decimal128(p, s)) = (array.data_type(), to) {
        let wide = array
            .as_primitive::<Int64Type>()
            .unary::<_, Decimal128Type>(i128::from)
            .with_precision_and_scale(*p, *s)?;
        return Ok(Arc::new(wide));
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

async fn range_batches(shared: &Shared, range: &Range) -> Result<Vec<RecordBatch>> {
    let mut footer = FileIoReader::new(
        shared.file_io.clone(),
        range.path.clone(),
        range.size,
        Some(shared.footer_hint),
    );
    let metadata = footer.get_metadata(None).await.map_err(parquet)?;
    let schema_descr = metadata.file_metadata().schema_descr_ptr();
    let groups = metadata.row_groups();

    // The row groups DataFusion's reader would give this range.
    let mut filter = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(groups.len()));
    filter.prune_by_range(
        groups,
        &FileRange {
            start: range.start as i64,
            end: (range.start + range.length) as i64,
        },
        RowGroupRangeAssignment::StartOffset,
    );
    let plan = filter.build();
    let in_range = plan.row_group_indexes().len();
    let mut filter = RowGroupAccessPlanFilter::new(plan);
    if let Some(pruning) = &shared.pruning {
        let metrics = ExecutionPlanMetricsSet::new();
        filter.prune_by_statistics(
            &shared.table_schema,
            &schema_descr,
            groups,
            pruning,
            &ParquetFileMetrics::new(0, &range.path, &metrics),
        );
    }
    let kept = filter.build().row_group_indexes();
    add(Counter::RowGroupsPruned, (in_range - kept.len()) as u64);

    // Each output column's index in the file, by name: these ranges come
    // from tables whose names never changed (`parquet_read::eligible`).
    let roots = schema_descr.root_schema().get_fields();
    let columns = shared
        .output
        .fields()
        .iter()
        .map(|f| {
            roots
                .iter()
                .position(|r| r.name() == f.name())
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "column {} is not in data file {}",
                        f.name(),
                        range.path
                    ))
                })
        })
        .collect::<Result<Vec<usize>>>()?;
    let covers = io_cache::covers(shared.file_io.config());
    let file_key = covers
        .as_ref()
        .and_then(|c| io_cache::decoded_file(c, &range.path));

    let mut out = Vec::new();
    let mut decode_meta: Option<ArrowReaderMetadata> = None;
    for rg in kept {
        let rows = groups[rg].num_rows() as usize;
        if rows == 0 {
            continue;
        }
        let key = |column: usize| {
            file_key
                .as_ref()
                .map(|(k, size)| (k.clone(), *size, rg as u32, column as u32))
        };
        let mut arrays: Vec<Option<ArrayRef>> = columns
            .iter()
            .map(|&c| key(c).and_then(|k| io_cache::decoded_get(&k)))
            .collect();
        let hits = arrays.iter().filter(|a| a.is_some()).count();
        add(Counter::DecodedCacheHits, hits as u64);
        let mut missing: Vec<usize> = columns
            .iter()
            .zip(&arrays)
            .filter(|(_, a)| a.is_none())
            .map(|(&c, _)| c)
            .collect();
        missing.sort_unstable();
        missing.dedup();
        if !missing.is_empty() {
            add(Counter::DecodedCacheMisses, missing.len() as u64);
            add(Counter::RowsDecoded, rows as u64);
            let meta = match &decode_meta {
                Some(m) => m.clone(),
                None => {
                    let file = parquet_to_arrow_schema(
                        &schema_descr,
                        metadata.file_metadata().key_value_metadata(),
                    )
                    .map_err(parquet)?;
                    let options = ArrowReaderOptions::new()
                        .with_schema(Arc::new(decode_schema(&file, &metadata)));
                    let m =
                        ArrowReaderMetadata::try_new(metadata.clone(), options).map_err(parquet)?;
                    decode_meta = Some(m.clone());
                    m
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
                    .with_projection(ProjectionMask::roots(&schema_descr, missing.clone()))
                    .with_batch_size(rows)
                    .build()
                    .map_err(parquet)?
                    .try_collect()
                    .await
                    .map_err(parquet)?;
            for (i, &column) in missing.iter().enumerate() {
                let parts: Vec<&dyn Array> = decoded.iter().map(|b| b.column(i).as_ref()).collect();
                let array = compact(match parts.as_slice() {
                    [one] => datafusion::arrow::array::make_array(one.to_data()),
                    _ => concat(&parts)?,
                });
                if array.len() != rows {
                    return Err(DataFusionError::Internal(format!(
                        "row group {rg} of {} decoded {} rows of {rows}",
                        range.path,
                        array.len()
                    )));
                }
                for (slot, _) in arrays
                    .iter_mut()
                    .zip(&columns)
                    .filter(|(slot, c)| slot.is_none() && **c == column)
                {
                    *slot = Some(array.clone());
                }
                if let Some(k) = key(column) {
                    io_cache::decoded_put(&range.path, k, array);
                }
            }
        }
        let arrays = arrays
            .into_iter()
            .zip(shared.output.fields())
            .map(|(a, field)| {
                widen(
                    a.expect("every column decoded or cached"),
                    field.data_type(),
                )
            })
            .collect::<Result<Vec<ArrayRef>>>()?;
        let batch = RecordBatch::try_new_with_options(
            shared.output.clone(),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?;
        add(Counter::RowsOut, rows as u64);
        let mut offset = 0;
        while offset < rows {
            let n = shared.batch_size.min(rows - offset);
            out.push(batch.slice(offset, n));
            offset += n;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Decimal128Array, DictionaryArray, StringViewArray};
    use datafusion::arrow::datatypes::Int32Type;

    #[test]
    fn narrow_decimals_and_dictionaries_widen_to_the_scan_types() {
        let decimal: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(12_345), None, Some(-7)])
                .with_precision_and_scale(15, 2)
                .unwrap(),
        );
        let kept = compact(decimal.clone());
        assert_eq!(kept.data_type(), &DataType::Int64);
        assert!(kept.get_array_memory_size() < decimal.get_array_memory_size());
        assert_eq!(&widen(kept, decimal.data_type()).unwrap(), &decimal);

        // More than 18 digits stays as it is.
        let wide: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(1)])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        );
        assert_eq!(compact(wide.clone()).data_type(), wide.data_type());

        let dictionary: ArrayRef = Arc::new(
            vec![Some("R"), None, Some("A"), Some("R")]
                .into_iter()
                .collect::<DictionaryArray<Int32Type>>(),
        );
        let read = widen(compact(dictionary), &DataType::Utf8View).unwrap();
        assert_eq!(
            read.as_ref(),
            &StringViewArray::from(vec![Some("R"), None, Some("A"), Some("R")]) as &dyn Array
        );
    }
}
