//! Clustering keys (`CLUSTER BY`): how well a table's files are clustered,
//! and the row order a clustering rewrite writes.
//!
//! The keys are the table property [`CLUSTER_PROPERTY`]: the Iceberg field
//! ids of one to [`MAX_KEYS`] columns, in order. Field ids, not names, so a
//! renamed column stays a key; a dropped column is no longer one.
//!
//! **Overlap and depth.** Two data files of one partition overlap when their
//! column bounds overlap on every key. A file's depth is one plus the files
//! it overlaps; a perfectly clustered partition has depth 1 everywhere.
//! Files written by the same clustering run ([`run_of`]) are ordered by the
//! run itself and never count as overlapping each other, so clustering
//! converges: a later run rewrites only files that new writes overlap.
//!
//! **Order.** One key: rows sorted by it. Two to four keys: rows sorted by
//! their position on a Hilbert curve over the keys' ranks, so each written
//! file covers a compact box of the key space and filters on any one key
//! prune.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use datafusion::arrow::array::{ArrayRef, UInt32Array};
use datafusion::arrow::compute::{SortOptions, rank};
use iceberg::spec::{Datum, PrimitiveType, TableMetadata, Type};
use iceberg::{Error, ErrorKind, Result};

use crate::producer::LiveEntry;

/// The table property holding the clustering keys' field ids (`3,5`).
pub const CLUSTER_PROPERTY: &str = "lakespace.cluster-by";
/// The most clustering keys a table can have.
pub const MAX_KEYS: usize = 4;
/// File names written by clustering run `<id>` start `cluster-<id>`.
pub const RUN_PREFIX: &str = "cluster-";
/// Pairs of files compared at most when measuring overlap; past it the
/// measure is reported as a lower bound (`exact: false`).
const MAX_COMPARISONS: u64 = 20_000_000;

/// The clustering keys of a table: field id and current column name, in
/// key order. Empty when the table is not clustered.
pub fn keys(md: &TableMetadata) -> Vec<(i32, String)> {
    let Some(value) = md.properties().get(CLUSTER_PROPERTY) else {
        return vec![];
    };
    let schema = md.current_schema();
    value
        .split(',')
        .filter_map(|id| id.trim().parse::<i32>().ok())
        .filter_map(|id| schema.name_by_field_id(id).map(|n| (id, n.to_string())))
        .collect()
}

/// The property value for keys `ids`.
pub fn property(ids: &[i32]) -> String {
    ids.iter().map(i32::to_string).collect::<Vec<_>>().join(",")
}

/// Whether a column of type `ty` can be a clustering key: a top-level
/// column of a type with a total order and column bounds.
pub fn can_cluster(ty: &Type) -> bool {
    matches!(
        ty,
        Type::Primitive(
            PrimitiveType::Boolean
                | PrimitiveType::Int
                | PrimitiveType::Long
                | PrimitiveType::Float
                | PrimitiveType::Double
                | PrimitiveType::Decimal { .. }
                | PrimitiveType::Date
                | PrimitiveType::Time
                | PrimitiveType::Timestamp
                | PrimitiveType::Timestamptz
                | PrimitiveType::TimestampNs
                | PrimitiveType::TimestamptzNs
                | PrimitiveType::String
                | PrimitiveType::Uuid
        )
    )
}

/// Field ids of `columns` as clustering keys of a table with `md`'s current
/// schema. Refuses an unknown, repeated or unsortable column, and more than
/// [`MAX_KEYS`].
pub fn resolve(md: &TableMetadata, columns: &[String]) -> Result<Vec<i32>> {
    let invalid = |m: String| Error::new(ErrorKind::DataInvalid, m);
    if columns.is_empty() || columns.len() > MAX_KEYS {
        return Err(invalid(format!(
            "a table clusters by one to {MAX_KEYS} columns"
        )));
    }
    let schema = md.current_schema();
    let top: Vec<i32> = schema.as_struct().fields().iter().map(|f| f.id).collect();
    let mut ids = Vec::with_capacity(columns.len());
    for c in columns {
        let field = schema
            .as_struct()
            .fields()
            .iter()
            .find(|f| &f.name == c)
            .ok_or_else(|| invalid(format!("no column {c} to cluster by")))?;
        if !top.contains(&field.id) || !can_cluster(&field.field_type) {
            return Err(invalid(format!(
                "column {c} cannot be a clustering key: its type has no order"
            )));
        }
        if ids.contains(&field.id) {
            return Err(invalid(format!("column {c} is named twice")));
        }
        ids.push(field.id);
    }
    Ok(ids)
}

/// The clustering run that wrote the file at `path`, if any.
pub fn run_of(path: &str) -> Option<&str> {
    let name = path.rsplit('/').next()?;
    let rest = name.strip_prefix(RUN_PREFIX)?;
    let id = rest.get(..32)?;
    id.bytes().all(|b| b.is_ascii_hexdigit()).then_some(id)
}

/// How well the live data files are clustered on keys `ids`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Overlap {
    pub files: u64,
    /// Files that overlap at least one other file of their partition.
    pub overlapping: u64,
    /// Mean and largest depth over the files.
    pub average_depth: f64,
    pub max_depth: u64,
    /// `false` when the comparison budget ran out: the counts are lower
    /// bounds.
    pub exact: bool,
    /// The overlapping files' paths.
    pub overlapping_paths: BTreeSet<String>,
}

/// One file's bounds on each key; `None` where the file has no bound
/// (it may hold any value).
struct Bounds<'a> {
    path: &'a str,
    run: Option<&'a str>,
    lower: Vec<Option<&'a Datum>>,
    upper: Vec<Option<&'a Datum>>,
}

fn le(a: Option<&Datum>, b: Option<&Datum>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => a.partial_cmp(b).is_none_or(|o| o != Ordering::Greater),
        _ => true,
    }
}

impl Bounds<'_> {
    fn overlaps(&self, other: &Bounds<'_>) -> bool {
        (0..self.lower.len())
            .all(|k| le(self.lower[k], other.upper[k]) && le(other.lower[k], self.upper[k]))
    }
}

/// Measures `data` (live data files) on keys `ids`.
pub fn overlap(data: &[LiveEntry], ids: &[i32]) -> Overlap {
    let mut out = Overlap {
        files: data.len() as u64,
        exact: true,
        ..Overlap::default()
    };
    if ids.is_empty() || data.is_empty() {
        out.average_depth = if data.is_empty() { 0.0 } else { 1.0 };
        out.max_depth = u64::from(!data.is_empty());
        return out;
    }
    let mut partitions: BTreeMap<(i32, String), Vec<Bounds<'_>>> = BTreeMap::new();
    for e in data {
        let path = e.file.file_path();
        partitions
            .entry((e.spec_id, format!("{:?}", e.file.partition())))
            .or_default()
            .push(Bounds {
                path,
                run: run_of(path),
                lower: ids.iter().map(|id| e.file.lower_bounds().get(id)).collect(),
                upper: ids.iter().map(|id| e.file.upper_bounds().get(id)).collect(),
            });
    }
    let mut budget = MAX_COMPARISONS;
    let mut depth_sum = 0u64;
    for (_, mut boxes) in partitions {
        // By the first key's lower bound (no bound first): a file can only
        // overlap the files after it that start before it ends.
        boxes.sort_by(|a, b| match (a.lower[0], b.lower[0]) {
            (None, None) => Ordering::Equal,
            (None, _) => Ordering::Less,
            (_, None) => Ordering::Greater,
            (Some(x), Some(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
        });
        let mut depth = vec![1u64; boxes.len()];
        for i in 0..boxes.len() {
            for j in i + 1..boxes.len() {
                if !le(boxes[j].lower[0], boxes[i].upper[0]) {
                    break;
                }
                if budget == 0 {
                    out.exact = false;
                    break;
                }
                budget -= 1;
                let same_run = boxes[i].run.is_some() && boxes[i].run == boxes[j].run;
                if !same_run && boxes[i].overlaps(&boxes[j]) {
                    depth[i] += 1;
                    depth[j] += 1;
                }
            }
        }
        for (b, d) in boxes.iter().zip(&depth) {
            depth_sum += d;
            out.max_depth = out.max_depth.max(*d);
            if *d > 1 {
                out.overlapping += 1;
                out.overlapping_paths.insert(b.path.to_string());
            }
        }
    }
    out.average_depth = depth_sum as f64 / out.files as f64;
    out
}

/// The first key's lower bound of `e`, for ordering files before grouping.
pub(crate) fn first_lower<'a>(e: &'a LiveEntry, ids: &[i32]) -> Option<&'a Datum> {
    ids.first().and_then(|id| e.file.lower_bounds().get(id))
}

/// Row order along a Hilbert curve over `columns` (two to four, one row
/// per value): each column's values are replaced by their rank, scaled to
/// `64 / columns` bits, and rows are sorted by the curve index of their
/// ranks. Nulls rank first.
pub fn hilbert_order(columns: &[ArrayRef]) -> Result<UInt32Array> {
    let dims = columns.len();
    if !(2..=MAX_KEYS).contains(&dims) {
        return Err(Error::new(
            ErrorKind::Unexpected,
            "a Hilbert order needs two to four columns",
        ));
    }
    let rows = columns[0].len();
    let bits = (64 / dims as u32).min(32);
    let top = if bits == 32 {
        u64::from(u32::MAX)
    } else {
        (1u64 << bits) - 1
    };
    let options = Some(SortOptions {
        descending: false,
        nulls_first: true,
    });
    let ranks = columns
        .iter()
        .map(|c| {
            rank(c.as_ref(), options)
                .map_err(|e| Error::new(ErrorKind::Unexpected, format!("ranking a key: {e}")))
        })
        .collect::<Result<Vec<_>>>()?;
    let most = rows.max(1) as u64;
    let mut keyed: Vec<(u64, u32)> = (0..rows)
        .map(|r| {
            let mut x: Vec<u64> = ranks
                .iter()
                .map(|rk| u64::from(rk[r]).saturating_sub(1) * top / most)
                .collect();
            (hilbert_index(&mut x, bits), r as u32)
        })
        .collect();
    keyed.sort_by_key(|(h, r)| (*h, *r));
    Ok(UInt32Array::from_iter_values(
        keyed.into_iter().map(|(_, r)| r),
    ))
}

/// The index along an `x.len()`-dimensional Hilbert curve of `bits` bits per
/// axis of the point `x` (Skilling, "Programming the Hilbert curve", 2004).
/// `x` is overwritten.
fn hilbert_index(x: &mut [u64], bits: u32) -> u64 {
    let n = x.len();
    let m = 1u64 << (bits - 1);
    // Inverse undo.
    let mut q = m;
    while q > 1 {
        let p = q - 1;
        for i in 0..n {
            if x[i] & q != 0 {
                x[0] ^= p;
            } else {
                let t = (x[0] ^ x[i]) & p;
                x[0] ^= t;
                x[i] ^= t;
            }
        }
        q >>= 1;
    }
    // Gray encode.
    for i in 1..n {
        x[i] ^= x[i - 1];
    }
    let mut t = 0;
    let mut q = m;
    while q > 1 {
        if x[n - 1] & q != 0 {
            t ^= q - 1;
        }
        q >>= 1;
    }
    for v in x.iter_mut() {
        *v ^= t;
    }
    // Interleave the transposed bits, most significant first.
    let mut h = 0u64;
    for b in (0..bits).rev() {
        for v in x.iter() {
            h = (h << 1) | ((v >> b) & 1);
        }
    }
    h
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};

    use super::*;

    #[test]
    fn consecutive_curve_points_are_neighbours() {
        for (dims, bits) in [(2usize, 4u32), (3, 3), (4, 2)] {
            let side = 1u64 << bits;
            let cells = side.pow(dims as u32);
            let mut by_index = vec![None; cells as usize];
            for c in 0..cells {
                let point: Vec<u64> = (0..dims).map(|d| (c / side.pow(d as u32)) % side).collect();
                let h = hilbert_index(&mut point.clone(), bits) as usize;
                assert!(by_index[h].is_none(), "{dims}d: two cells share index {h}");
                by_index[h] = Some(point);
            }
            for w in by_index.windows(2) {
                let (a, b) = (w[0].as_ref().unwrap(), w[1].as_ref().unwrap());
                let distance: u64 = a.iter().zip(b).map(|(x, y)| x.abs_diff(*y)).sum();
                assert_eq!(distance, 1, "{dims}d: {a:?} -> {b:?}");
            }
        }
    }

    #[test]
    fn hilbert_order_keeps_nearby_rows_together() {
        // A 4 x 4 grid of (x, y) given in row order: the curve visits each
        // quadrant whole before the next.
        let (mut xs, mut ys) = (vec![], vec![]);
        for y in 0..4i64 {
            for x in 0..4i64 {
                xs.push(x);
                ys.push(format!("{y}"));
            }
        }
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(xs.clone())),
            Arc::new(StringArray::from(ys.clone())),
        ];
        let order = hilbert_order(&columns).unwrap();
        let quadrant = |r: u32| {
            (
                xs[r as usize] / 2,
                ys[r as usize].parse::<i64>().unwrap() / 2,
            )
        };
        let visited: Vec<(i64, i64)> = order.values().iter().map(|r| quadrant(*r)).collect();
        for q in visited.chunks(4) {
            assert!(q.iter().all(|c| *c == q[0]), "{visited:?}");
        }
        assert!(hilbert_order(&columns[..1]).is_err());
    }

    fn file(path: &str, bounds: &[(i32, i64, i64)]) -> LiveEntry {
        use iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat, Struct};
        let lower = bounds
            .iter()
            .map(|(id, lo, _)| (*id, Datum::long(*lo)))
            .collect();
        let upper = bounds
            .iter()
            .map(|(id, _, hi)| (*id, Datum::long(*hi)))
            .collect();
        LiveEntry {
            file: DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(path.to_string())
                .file_format(DataFileFormat::Parquet)
                .partition(Struct::empty())
                .partition_spec_id(0)
                .record_count(10)
                .file_size_in_bytes(100)
                .lower_bounds(lower)
                .upper_bounds(upper)
                .build()
                .unwrap(),
            spec_id: 0,
            snapshot_id: 1,
            sequence_number: 1,
            file_sequence_number: 1,
        }
    }

    #[test]
    fn overlap_and_depth_follow_the_key_ranges() {
        // One key: [0,10] [5,15] [20,30] [25,40] [26,27]; [25,40] holds [26,27].
        let data = vec![
            file("a", &[(1, 0, 10)]),
            file("b", &[(1, 5, 15)]),
            file("c", &[(1, 20, 30)]),
            file("d", &[(1, 25, 40)]),
            file("e", &[(1, 26, 27)]),
        ];
        let o = overlap(&data, &[1]);
        assert!(o.exact);
        assert_eq!(o.overlapping, 5);
        assert_eq!(o.max_depth, 3);
        assert_eq!(o.average_depth, (2 + 2 + 3 + 3 + 3) as f64 / 5.0);
        // Disjoint ranges: depth 1.
        let sorted = vec![file("a", &[(1, 0, 9)]), file("b", &[(1, 10, 19)])];
        let o = overlap(&sorted, &[1]);
        assert_eq!((o.overlapping, o.max_depth, o.average_depth), (0, 1, 1.0));
        // Two keys: overlapping on one key only is no overlap.
        let boxes = vec![
            file("a", &[(1, 0, 10), (2, 0, 10)]),
            file("b", &[(1, 0, 10), (2, 11, 20)]),
            file("c", &[(1, 5, 6), (2, 5, 6)]),
        ];
        let o = overlap(&boxes, &[1, 2]);
        assert_eq!(
            o.overlapping_paths,
            BTreeSet::from(["a".into(), "c".into()])
        );
        // A file without bounds on a key may hold anything.
        let unknown = vec![file("a", &[(1, 0, 10)]), file("b", &[])];
        assert_eq!(overlap(&unknown, &[1]).overlapping, 2);
        // Files of one clustering run never overlap each other.
        let id = "0123456789abcdef0123456789abcdef";
        let run = vec![
            file(
                &format!("t/{RUN_PREFIX}{id}-w0-00000.parquet"),
                &[(1, 0, 10)],
            ),
            file(
                &format!("t/{RUN_PREFIX}{id}-w0-00001.parquet"),
                &[(1, 10, 20)],
            ),
        ];
        assert_eq!(overlap(&run, &[1]).overlapping, 0);
    }

    #[test]
    fn runs_are_read_from_file_names() {
        let id = "0123456789abcdef0123456789abcdef";
        assert_eq!(
            run_of(&format!("s3://b/t/data/{RUN_PREFIX}{id}-w0-00001.parquet")),
            Some(id)
        );
        assert_eq!(run_of("s3://b/t/data/compact-w0-00001.parquet"), None);
        assert_eq!(run_of("s3://b/t/data/cluster-xyz.parquet"), None);
    }
}
