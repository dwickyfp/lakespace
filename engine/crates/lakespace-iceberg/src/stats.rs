//! Table statistics for the optimizer, from manifest metadata only.
//!
//! The planner already reads the snapshot's data manifests. Each live data
//! file's entry carries its record count, size, null counts and column
//! bounds. Summed over the files a scan keeps after pruning, they give
//! DataFusion row counts and min/max/null counts, so it can order joins and
//! pick build sides as it does for plain Parquet.
//!
//! The figures are `Inexact` unless the caller says the scan returns every
//! row of every kept file (no delete files, no predicate, no limit, no file
//! list). Then the row count and the null counts are `Exact`, and so are the
//! bounds of integer, date, timestamp, decimal and boolean columns when every
//! file has them: DataFusion's `aggregate_statistics` rule then answers
//! `COUNT(*)`, `COUNT(col)`, `MIN` and `MAX` without scanning. String and
//! binary bounds may be truncated and float bounds ignore NaN, so they stay
//! `Inexact`. This takes a writer's integer bounds as the column's actual
//! minimum and maximum, as Iceberg Java, iceberg-rust and Spark write them
//! and as Iceberg's own Spark aggregate pushdown reads them.
//!
//! Distinct counts come from the table's statistics file (Puffin), whose
//! Theta-sketch blobs carry an `ndv` property per column, as Iceberg Java,
//! Spark and LakeSpace's own statistics refresh write them. The file of the
//! scanned snapshot is used, else the nearest ancestor's: rows added since
//! make the estimate low, never wrong in kind, and it is always `Inexact`
//! and at most the scan's row count. DataFusion uses it to estimate join
//! and aggregate output sizes.
//!
//! `total_byte_size` stays absent on purpose: given a byte size, DataFusion's
//! join selection compares it against its byte threshold instead of its row
//! threshold, and manifest sizes are compressed bytes, which would make every
//! table look small enough to broadcast.

use std::collections::HashMap;

use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, ScalarValue, Statistics};
use iceberg::spec::{DataFile, Datum, PrimitiveLiteral, TableMetadata};

/// The statistics one live data file's manifest entry carries.
#[derive(Debug, Clone, Default)]
pub struct FileStats {
    pub record_count: u64,
    pub file_size: u64,
    pub null_counts: HashMap<i32, u64>,
    pub lower: HashMap<i32, Datum>,
    pub upper: HashMap<i32, Datum>,
}

impl FileStats {
    pub fn from_data_file(file: &DataFile) -> Self {
        Self {
            record_count: file.record_count(),
            file_size: file.file_size_in_bytes(),
            null_counts: file.null_value_counts().clone(),
            lower: file.lower_bounds().clone(),
            upper: file.upper_bounds().clone(),
        }
    }
}

/// The blob type of a Theta sketch in an Iceberg statistics file.
const THETA_BLOB: &str = "apache-datasketches-theta-v1";
/// The blob property holding a column's distinct-value estimate.
const NDV_PROPERTY: &str = "ndv";
/// How many ancestors of the scanned snapshot are searched for a statistics
/// file.
const NDV_ANCESTORS: usize = 64;

/// Distinct-value estimates by field id, from the statistics file of
/// `snapshot_id` or of its nearest ancestor that has one. Empty when none
/// has, or for blobs that are not single-column Theta sketches with a
/// readable `ndv`.
pub fn snapshot_ndv(metadata: &TableMetadata, snapshot_id: i64) -> HashMap<i32, u64> {
    let mut id = Some(snapshot_id);
    for _ in 0..NDV_ANCESTORS {
        let Some(current) = id else { break };
        let Some(snapshot) = metadata.snapshot_by_id(current) else {
            break;
        };
        if let Some(file) = metadata.statistics_for_snapshot(current) {
            let mut estimates = HashMap::new();
            for blob in &file.blob_metadata {
                let [field] = blob.fields.as_slice() else {
                    continue;
                };
                if blob.r#type != THETA_BLOB
                    || blob.snapshot_id != current
                    || blob.sequence_number != snapshot.sequence_number()
                {
                    continue;
                }
                let estimate = blob
                    .properties
                    .get(NDV_PROPERTY)
                    .and_then(|v| v.parse::<u64>().ok());
                // Conflicting sketches must not depend on their order in the file.
                estimates
                    .entry(*field)
                    .and_modify(|prior| {
                        if *prior != estimate {
                            *prior = None;
                        }
                    })
                    .or_insert(estimate);
            }
            return estimates
                .into_iter()
                .filter_map(|(field, n)| Some((field, n?)))
                .collect();
        }
        id = snapshot.parent_snapshot_id();
    }
    HashMap::new()
}

/// Converts an Iceberg bound to the scalar of the column's Arrow type, or
/// `None` for types the optimizer would not use (or that do not match).
pub fn scalar(datum: &Datum, arrow: &DataType) -> Option<ScalarValue> {
    Some(match (datum.literal(), arrow) {
        (PrimitiveLiteral::Boolean(v), DataType::Boolean) => ScalarValue::Boolean(Some(*v)),
        (PrimitiveLiteral::Int(v), DataType::Int32) => ScalarValue::Int32(Some(*v)),
        (PrimitiveLiteral::Int(v), DataType::Date32) => ScalarValue::Date32(Some(*v)),
        (PrimitiveLiteral::Long(v), DataType::Int64) => ScalarValue::Int64(Some(*v)),
        (
            PrimitiveLiteral::Long(v),
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, tz),
        ) => ScalarValue::TimestampMicrosecond(Some(*v), tz.clone()),
        (PrimitiveLiteral::Float(v), DataType::Float32) => ScalarValue::Float32(Some(v.0)),
        (PrimitiveLiteral::Double(v), DataType::Float64) => ScalarValue::Float64(Some(v.0)),
        (PrimitiveLiteral::String(v), DataType::Utf8) => ScalarValue::Utf8(Some(v.clone())),
        (PrimitiveLiteral::String(v), DataType::LargeUtf8) => {
            ScalarValue::LargeUtf8(Some(v.clone()))
        }
        (PrimitiveLiteral::String(v), DataType::Utf8View) => ScalarValue::Utf8View(Some(v.clone())),
        (PrimitiveLiteral::Int128(v), DataType::Decimal128(p, s)) => {
            ScalarValue::Decimal128(Some(*v), *p, *s)
        }
        _ => return None,
    })
}

fn fold(
    acc: Option<Option<ScalarValue>>,
    next: Option<ScalarValue>,
    keep: std::cmp::Ordering,
) -> Option<Option<ScalarValue>> {
    // `None`: nothing seen yet; `Some(None)`: some file had no usable bound.
    match (acc, next) {
        (_, None) | (Some(None), _) => Some(None),
        (None, Some(v)) => Some(Some(v)),
        (Some(Some(a)), Some(v)) => match v.partial_cmp(&a) {
            Some(o) if o == keep => Some(Some(v)),
            Some(_) => Some(Some(a)),
            None => Some(None),
        },
    }
}

/// Whether a bound of this type is the column's exact minimum or maximum:
/// not a possibly truncated string or binary, not a float that skips NaN.
fn exact_bounds(arrow: &DataType) -> bool {
    matches!(
        arrow,
        DataType::Boolean
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Timestamp(_, _)
            | DataType::Decimal128(_, _)
    )
}

/// Statistics of a scan over `files`, for the columns of `schema` whose
/// Iceberg field ids are `field_ids` (same order). `exact`: the scan
/// returns every row of every file in `files`, nothing more or less. `ndv`:
/// distinct-value estimates by field id ([`snapshot_ndv`]).
pub fn scan_statistics(
    schema: &SchemaRef,
    field_ids: &[i32],
    files: &[&FileStats],
    exact: bool,
    ndv: &HashMap<i32, u64>,
) -> Statistics {
    let rows: u64 = files.iter().map(|f| f.record_count).sum();
    let columns = schema
        .fields()
        .iter()
        .zip(field_ids)
        .map(|(field, id)| {
            let mut nulls: Option<u64> = Some(0);
            let (mut min, mut max) = (None, None);
            for f in files {
                nulls = match (nulls, f.null_counts.get(id)) {
                    (Some(n), Some(c)) => Some(n + c),
                    _ => None,
                };
                min = fold(
                    min,
                    f.lower.get(id).and_then(|d| scalar(d, field.data_type())),
                    std::cmp::Ordering::Less,
                );
                max = fold(
                    max,
                    f.upper.get(id).and_then(|d| scalar(d, field.data_type())),
                    std::cmp::Ordering::Greater,
                );
            }
            let bounds_exact = exact && exact_bounds(field.data_type());
            let bound = |v: Option<Option<ScalarValue>>| match v.flatten() {
                Some(s) if bounds_exact => Precision::Exact(s),
                Some(s) => Precision::Inexact(s),
                None => Precision::Absent,
            };
            ColumnStatistics {
                null_count: match nulls {
                    Some(n) if !files.is_empty() && exact => Precision::Exact(n as usize),
                    Some(n) if !files.is_empty() => Precision::Inexact(n as usize),
                    _ => Precision::Absent,
                },
                min_value: bound(min),
                max_value: bound(max),
                distinct_count: match ndv.get(id) {
                    Some(&n) if n > 0 && rows > 0 => Precision::Inexact(n.min(rows) as usize),
                    _ => Precision::Absent,
                },
                ..ColumnStatistics::new_unknown()
            }
        })
        .collect();
    Statistics {
        num_rows: if exact {
            Precision::Exact(rows as usize)
        } else {
            Precision::Inexact(rows as usize)
        },
        // Absent on purpose; see the module documentation.
        total_byte_size: Precision::Absent,
        column_statistics: columns,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{Field, Schema};

    use super::*;

    fn file(rows: u64, lo: i64, hi: i64, nulls: u64) -> FileStats {
        FileStats {
            record_count: rows,
            file_size: 1,
            null_counts: HashMap::from([(1, nulls)]),
            lower: HashMap::from([(1, Datum::long(lo)), (2, Datum::string("b"))]),
            upper: HashMap::from([(1, Datum::long(hi)), (2, Datum::string("y"))]),
        }
    }

    /// Table metadata with snapshots 1 and its child 2; snapshot 1 has a
    /// statistics file with a Theta blob for field 1 (ndv 42), a blob of
    /// another type for field 2 and a two-column blob.
    fn metadata_with_statistics() -> TableMetadata {
        serde_json::from_str(
            r#"{
              "format-version": 2,
              "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
              "location": "s3://bucket/t",
              "last-sequence-number": 2,
              "last-updated-ms": 1602638573590,
              "last-column-id": 2,
              "current-schema-id": 0,
              "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "x", "required": true, "type": "long"},
                {"id": 2, "name": "y", "required": true, "type": "long"}]}],
              "default-spec-id": 0,
              "partition-specs": [{"spec-id": 0, "fields": []}],
              "last-partition-id": 999,
              "default-sort-order-id": 0,
              "sort-orders": [{"order-id": 0, "fields": []}],
              "properties": {},
              "current-snapshot-id": 2,
              "snapshots": [
                {"snapshot-id": 1, "timestamp-ms": 1602638573590, "sequence-number": 1,
                 "summary": {"operation": "append"}, "manifest-list": "s3://bucket/t/m1.avro",
                 "schema-id": 0},
                {"snapshot-id": 2, "parent-snapshot-id": 1, "timestamp-ms": 1602638573591,
                 "sequence-number": 2, "summary": {"operation": "append"},
                 "manifest-list": "s3://bucket/t/m2.avro", "schema-id": 0}],
              "snapshot-log": [],
              "metadata-log": [],
              "refs": {"main": {"snapshot-id": 2, "type": "branch"}},
              "statistics": [{
                "snapshot-id": 1,
                "statistics-path": "s3://bucket/t/stats.puffin",
                "file-size-in-bytes": 100,
                "file-footer-size-in-bytes": 50,
                "blob-metadata": [
                  {"type": "apache-datasketches-theta-v1", "snapshot-id": 1,
                   "sequence-number": 1, "fields": [1], "properties": {"ndv": "42"}},
                  {"type": "something-else", "snapshot-id": 1,
                   "sequence-number": 1, "fields": [2], "properties": {"ndv": "7"}},
                  {"type": "apache-datasketches-theta-v1", "snapshot-id": 1,
                   "sequence-number": 1, "fields": [1, 2], "properties": {"ndv": "9"}}]}]
            }"#,
        )
        .unwrap()
    }

    #[test]
    fn ndv_comes_from_the_snapshot_or_its_nearest_ancestor() {
        let metadata = metadata_with_statistics();
        let expected = HashMap::from([(1, 42)]);
        assert_eq!(snapshot_ndv(&metadata, 1), expected);
        assert_eq!(snapshot_ndv(&metadata, 2), expected);
        assert!(snapshot_ndv(&metadata, 99).is_empty());
    }

    #[test]
    fn foreign_malformed_and_conflicting_sketches_are_unknown() {
        for key in ["snapshot-id", "sequence-number", "properties", "conflict"] {
            let mut json = serde_json::to_value(metadata_with_statistics()).unwrap();
            let blobs = json["statistics"][0]["blob-metadata"]
                .as_array_mut()
                .unwrap();
            match key {
                "conflict" => {
                    let mut other = blobs[0].clone();
                    other["properties"]["ndv"] = "7".into();
                    blobs.push(other);
                }
                "properties" => blobs[0]["properties"]["ndv"] = "invalid".into(),
                _ => blobs[0][key] = 2.into(),
            }
            let metadata = serde_json::from_value(json).unwrap();
            assert!(snapshot_ndv(&metadata, 1).is_empty(), "{key}");
            assert!(snapshot_ndv(&metadata, 2).is_empty(), "{key}");
        }
    }

    #[test]
    fn ndv_is_inexact_and_at_most_the_row_count() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let (a, b) = (file(10, 5, 50, 1), file(20, -3, 40, 2));
        let ndv = HashMap::from([(1, 12), (2, 1_000)]);
        let s = scan_statistics(&schema, &[1, 2], &[&a, &b], true, &ndv);
        assert_eq!(
            s.column_statistics[0].distinct_count,
            Precision::Inexact(12)
        );
        assert_eq!(
            s.column_statistics[1].distinct_count,
            Precision::Inexact(30)
        );
        let none = scan_statistics(&schema, &[1, 2], &[], false, &ndv);
        assert_eq!(none.column_statistics[0].distinct_count, Precision::Absent);
    }

    #[test]
    fn sums_rows_and_nulls_and_folds_bounds() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("extra", DataType::Int32, true),
        ]));
        let (a, b) = (file(10, 5, 50, 1), file(20, -3, 40, 2));
        let s = scan_statistics(&schema, &[1, 2, 3], &[&a, &b], false, &HashMap::new());
        assert_eq!(s.num_rows, Precision::Inexact(30));
        let id = &s.column_statistics[0];
        assert_eq!(id.null_count, Precision::Inexact(3));
        assert_eq!(
            id.min_value,
            Precision::Inexact(ScalarValue::Int64(Some(-3)))
        );
        assert_eq!(
            id.max_value,
            Precision::Inexact(ScalarValue::Int64(Some(50)))
        );
        let name = &s.column_statistics[1];
        assert_eq!(
            name.min_value,
            Precision::Inexact(ScalarValue::Utf8(Some("b".into())))
        );
        // No null counts for `name`; nothing at all for `extra`.
        assert_eq!(name.null_count, Precision::Absent);
        assert_eq!(s.column_statistics[2].min_value, Precision::Absent);
    }

    #[test]
    fn a_file_without_a_bound_makes_the_bound_unknown() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let a = file(10, 5, 50, 0);
        let mut b = file(10, 1, 9, 0);
        b.lower.clear();
        let s = scan_statistics(&schema, &[1], &[&a, &b], true, &HashMap::new());
        assert_eq!(s.column_statistics[0].min_value, Precision::Absent);
        assert_eq!(
            s.column_statistics[0].max_value,
            Precision::Exact(ScalarValue::Int64(Some(50)))
        );
    }

    #[test]
    fn a_whole_scan_is_exact_except_string_and_float_bounds() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("price", DataType::Float64, true),
        ]));
        let (mut a, mut b) = (file(10, 5, 50, 1), file(20, -3, 40, 2));
        for f in [&mut a, &mut b] {
            f.null_counts.insert(2, 0);
            f.lower.insert(3, Datum::double(1.5));
            f.upper.insert(3, Datum::double(9.5));
        }
        let s = scan_statistics(&schema, &[1, 2, 3], &[&a, &b], true, &HashMap::new());
        assert_eq!(s.num_rows, Precision::Exact(30));
        let id = &s.column_statistics[0];
        assert_eq!(id.null_count, Precision::Exact(3));
        assert_eq!(id.min_value, Precision::Exact(ScalarValue::Int64(Some(-3))));
        assert_eq!(id.max_value, Precision::Exact(ScalarValue::Int64(Some(50))));
        let name = &s.column_statistics[1];
        assert_eq!(name.null_count, Precision::Exact(0));
        assert_eq!(
            name.max_value,
            Precision::Inexact(ScalarValue::Utf8(Some("y".into())))
        );
        assert_eq!(
            s.column_statistics[2].max_value,
            Precision::Inexact(ScalarValue::Float64(Some(9.5)))
        );
    }

    #[test]
    fn mismatched_types_are_not_converted() {
        assert!(scalar(&Datum::long(1), &DataType::Int32).is_none());
        assert_eq!(
            scalar(&Datum::date(3), &DataType::Date32),
            Some(ScalarValue::Date32(Some(3)))
        );
    }

    #[test]
    fn no_files_means_zero_rows_and_unknown_columns() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let s = scan_statistics(&schema, &[1], &[], false, &HashMap::new());
        assert_eq!(s.num_rows, Precision::Inexact(0));
        assert_eq!(
            scan_statistics(&schema, &[1], &[], true, &HashMap::new()).num_rows,
            Precision::Exact(0)
        );
        assert_eq!(s.column_statistics[0].null_count, Precision::Absent);
    }
}
