//! `VECTOR` values and the vector distance functions (grammar/query.md §3.6,
//! FEAT-24).
//!
//! **What.** `VECTOR(FLOAT, n)` and `VECTOR(INT, n)` hold exactly `n`
//! numbers, for example an embedding. `VECTOR_COSINE_SIMILARITY`,
//! `VECTOR_L2_DISTANCE`, `VECTOR_INNER_PRODUCT` and `VECTOR_L1_DISTANCE`
//! compare two vectors, or two `ARRAY`s of numbers, of one length. A cast to
//! `VECTOR` checks the length and that no element is `NULL`.
//!
//! **Why here.** The four distances are the inner loop of a similarity
//! search (`ORDER BY VECTOR_COSINE_SIMILARITY(e, q) DESC LIMIT k`), so they
//! read the list's values buffer in place: `REAL` and `DOUBLE` elements are
//! not cast, a constant query vector is read once per batch rather than
//! copied to every row, and sums are in `DOUBLE`.
//!
//! **How.**
//! - `NULL` in gives `NULL`; so does a `NULL` element, and the cosine
//!   similarity of a zero vector.
//! - Two lengths that differ are `LAKESPACE_INVALID_PROPERTY`.
//! - When a `DOUBLE` sum overflows, cosine and L2 are computed again on the
//!   vectors scaled by their largest element, which gives the same answer.
//! - `TO_VECTOR` (the cast) takes an `ARRAY` of numbers or the text of a
//!   JSON array. A wrong length, a `NULL` element, a non-finite `FLOAT` or a
//!   non-integer `INT` is `LAKESPACE_INVALID_CAST`; `TRY_CAST` gives `NULL`.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Float32Builder, Float64Array, Int32Builder, ListBuilder,
};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef, Float32Type, Float64Type};
use datafusion::common::{Result as DfResult, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

use crate::error::{ErrorCode, LakeSpaceError};

use super::semantics::lakespace;
use super::types::is_variant;

/// The internal name of the cast to `VECTOR`: `TO_VECTOR(value, n, int, try)`.
pub(crate) const TO_VECTOR: &str = "lakespace$to_vector";

fn fail(code: ErrorCode, message: impl Into<String>) -> datafusion::error::DataFusionError {
    lakespace(LakeSpaceError::new(code, message))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Op {
    CosineSimilarity,
    L2Distance,
    InnerProduct,
    L1Distance,
}

impl Op {
    const ALL: [Op; 4] = [
        Op::CosineSimilarity,
        Op::L2Distance,
        Op::InnerProduct,
        Op::L1Distance,
    ];

    fn canonical(self) -> &'static str {
        match self {
            Op::CosineSimilarity => "VECTOR_COSINE_SIMILARITY",
            Op::L2Distance => "VECTOR_L2_DISTANCE",
            Op::InnerProduct => "VECTOR_INNER_PRODUCT",
            Op::L1Distance => "VECTOR_L1_DISTANCE",
        }
    }

    fn name(self) -> &'static str {
        match self {
            Op::CosineSimilarity => "lakespace$vector_cosine_similarity",
            Op::L2Distance => "lakespace$vector_l2_distance",
            Op::InnerProduct => "lakespace$vector_inner_product",
            Op::L1Distance => "lakespace$vector_l1_distance",
        }
    }

    fn shown(self) -> String {
        self.canonical().to_lowercase()
    }
}

/// The internal name a vector distance function is registered under.
pub(crate) fn internal_name(canonical: &str) -> Option<&'static str> {
    Op::ALL
        .into_iter()
        .find(|op| op.canonical() == canonical)
        .map(Op::name)
}

/// The scalar functions this module registers on a LakeSpace session.
pub(crate) fn udfs() -> Vec<ScalarUDF> {
    let mut out: Vec<ScalarUDF> = Op::ALL
        .into_iter()
        .map(|op| {
            ScalarUDF::new_from_impl(Distance {
                op,
                signature: Signature::any(2, Volatility::Immutable),
            })
        })
        .collect();
    out.push(ScalarUDF::new_from_impl(ToVector {
        signature: Signature::any(4, Volatility::Immutable),
    }));
    out
}

fn element(t: &DataType) -> Option<&DataType> {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            Some(f.data_type())
        }
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Distance {
    op: Op,
    signature: Signature,
}

impl ScalarUDFImpl for Distance {
    fn name(&self) -> &str {
        self.op.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        datafusion::common::internal_err!("return_field_from_args is used")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let name = self.op.shown();
        if args.arg_fields.len() != 2 {
            return Err(fail(
                ErrorCode::SyntaxError,
                format!("{name} takes 2 argument(s)"),
            ));
        }
        for f in args.arg_fields {
            let t = f.data_type();
            if t.is_null() {
                continue;
            }
            if is_variant(f) {
                return Err(lakespace(
                    LakeSpaceError::new(
                        ErrorCode::TypeMismatch,
                        format!("{name} takes VECTORs or ARRAYs of numbers"),
                    )
                    .with_hint("cast a VARIANT array first, as v::ARRAY(DOUBLE)"),
                ));
            }
            match element(t) {
                Some(e) if e.is_numeric() || e.is_null() => {}
                _ => {
                    return Err(fail(
                        ErrorCode::TypeMismatch,
                        format!("{name} takes VECTORs or ARRAYs of numbers"),
                    ));
                }
            }
        }
        Ok(Arc::new(Field::new(name, DataType::Float64, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let a = Side::of(&args.args[0], rows)?;
        let b = Side::of(&args.args[1], rows)?;
        let out = distances(self.op, &a, &b, rows)?;
        // Two constant arguments give one constant answer.
        if a.scalar && b.scalar {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?));
        }
        Ok(ColumnarValue::Array(out))
    }
}

/// The numbers of one argument's lists.
enum Values {
    F32(arrow::buffer::ScalarBuffer<f32>),
    F64(arrow::buffer::ScalarBuffer<f64>),
}

/// One argument, read in place: each row is a range of `values`.
struct Side {
    values: Values,
    /// The element nulls, when there are any.
    elem_nulls: Option<NullBuffer>,
    /// Row `r`'s start and length in `values`; a constant has one row.
    ranges: Vec<(usize, usize)>,
    /// Row validity; `None` when every row is present.
    nulls: Option<NullBuffer>,
    /// Every row is the first.
    scalar: bool,
}

impl Side {
    fn of(arg: &ColumnarValue, rows: usize) -> DfResult<Side> {
        let (array, scalar) = match arg {
            ColumnarValue::Array(a) => (a.clone(), false),
            ColumnarValue::Scalar(s) => (s.to_array_of_size(1)?, true),
        };
        let n = if scalar { 1 } else { rows.min(array.len()) };
        if array.data_type().is_null() {
            return Ok(Side {
                values: Values::F64(Vec::<f64>::new().into()),
                elem_nulls: None,
                ranges: vec![(0, 0); n],
                nulls: Some(NullBuffer::new_null(n)),
                scalar,
            });
        }
        let (values, ranges): (ArrayRef, Vec<(usize, usize)>) = match array.data_type() {
            DataType::List(_) => {
                let l = array.as_list::<i32>();
                let o = l.value_offsets();
                (
                    l.values().clone(),
                    (0..n)
                        .map(|r| (o[r] as usize, (o[r + 1] - o[r]) as usize))
                        .collect(),
                )
            }
            DataType::LargeList(_) => {
                let l = array.as_list::<i64>();
                let o = l.value_offsets();
                (
                    l.values().clone(),
                    (0..n)
                        .map(|r| (o[r] as usize, (o[r + 1] - o[r]) as usize))
                        .collect(),
                )
            }
            DataType::FixedSizeList(_, k) => {
                let l = array.as_fixed_size_list();
                let k = *k as usize;
                (l.values().clone(), (0..n).map(|r| (r * k, k)).collect())
            }
            other => {
                return Err(fail(
                    ErrorCode::TypeMismatch,
                    format!("expected a VECTOR, found {other}"),
                ));
            }
        };
        let values = match values.data_type() {
            DataType::Float32 | DataType::Float64 => values,
            // Integers, decimals and untyped NULL elements: only the values
            // buffer is cast, not the lists.
            _ => cast(&values, &DataType::Float64)?,
        };
        let elem_nulls = values.logical_nulls().filter(|n| n.null_count() > 0);
        let values = match values.data_type() {
            DataType::Float32 => Values::F32(values.as_primitive::<Float32Type>().values().clone()),
            _ => Values::F64(values.as_primitive::<Float64Type>().values().clone()),
        };
        Ok(Side {
            values,
            elem_nulls,
            ranges,
            nulls: array.logical_nulls().filter(|n| n.null_count() > 0),
            scalar,
        })
    }

    fn row(&self, r: usize) -> usize {
        if self.scalar { 0 } else { r }
    }

    fn is_null(&self, r: usize) -> bool {
        let r = self.row(r);
        self.nulls.as_ref().is_some_and(|n| n.is_null(r))
    }

    fn range(&self, r: usize) -> (usize, usize) {
        self.ranges[self.row(r)]
    }

    fn has_null_element(&self, (start, len): (usize, usize)) -> bool {
        self.elem_nulls
            .as_ref()
            .is_some_and(|n| len > 0 && n.slice(start, len).null_count() > 0)
    }
}

trait Num: Copy {
    fn f(self) -> f64;
}

impl Num for f32 {
    #[inline(always)]
    fn f(self) -> f64 {
        f64::from(self)
    }
}

impl Num for f64 {
    #[inline(always)]
    fn f(self) -> f64 {
        self
    }
}

fn distances(op: Op, a: &Side, b: &Side, rows: usize) -> DfResult<ArrayRef> {
    let n = if a.scalar && b.scalar { 1 } else { rows };
    let mut out = Vec::with_capacity(n);
    let mut valid = Vec::with_capacity(n);
    for r in 0..n {
        if a.is_null(r) || b.is_null(r) {
            out.push(0.0);
            valid.push(false);
            continue;
        }
        let (ra, rb) = (a.range(r), b.range(r));
        if ra.1 != rb.1 {
            return Err(fail(
                ErrorCode::InvalidProperty,
                format!(
                    "{} takes vectors of the same length, got {} and {}",
                    op.shown(),
                    ra.1,
                    rb.1
                ),
            ));
        }
        if a.has_null_element(ra) || b.has_null_element(rb) {
            out.push(0.0);
            valid.push(false);
            continue;
        }
        let v = match (&a.values, &b.values) {
            (Values::F32(x), Values::F32(y)) => one(op, slice(x, ra), slice(y, rb)),
            (Values::F32(x), Values::F64(y)) => one(op, slice(x, ra), slice(y, rb)),
            (Values::F64(x), Values::F32(y)) => one(op, slice(x, ra), slice(y, rb)),
            (Values::F64(x), Values::F64(y)) => one(op, slice(x, ra), slice(y, rb)),
        };
        match v {
            Some(v) => {
                out.push(v);
                valid.push(true);
            }
            None => {
                out.push(0.0);
                valid.push(false);
            }
        }
    }
    let nulls = NullBuffer::from(valid);
    let nulls = (nulls.null_count() > 0).then_some(nulls);
    Ok(Arc::new(Float64Array::new(out.into(), nulls)))
}

fn slice<T>(values: &[T], (start, len): (usize, usize)) -> &[T] {
    &values[start..start + len]
}

/// The distance between two vectors of one length; `None` for the cosine
/// similarity of a zero vector.
#[inline]
fn one<A: Num, B: Num>(op: Op, x: &[A], y: &[B]) -> Option<f64> {
    match op {
        Op::InnerProduct => Some(fold(x, y, |s, p, q| s + p * q)),
        Op::L1Distance => Some(fold(x, y, |s, p, q| s + (p - q).abs())),
        Op::L2Distance => {
            let d = fold(x, y, |s, p, q| s + (p - q) * (p - q));
            if d.is_finite() {
                return Some(d.sqrt());
            }
            // Scale both by the largest element: |x - y| = s * |x/s - y/s|.
            let s = max_abs(x).max(max_abs(y));
            if !(s.is_finite() && s > 0.0) {
                return Some(d.sqrt());
            }
            let d = fold(x, y, |acc, p, q| {
                let e = p / s - q / s;
                acc + e * e
            });
            Some(s * d.sqrt())
        }
        Op::CosineSimilarity => {
            let (mut dot, mut xx, mut yy) = squares(x, y, 1.0, 1.0);
            if !(dot.is_finite() && xx.is_finite() && yy.is_finite()) {
                // Cosine does not change when a vector is scaled.
                let (sx, sy) = (max_abs(x), max_abs(y));
                if sx > 0.0 && sy > 0.0 && sx.is_finite() && sy.is_finite() {
                    (dot, xx, yy) = squares(x, y, 1.0 / sx, 1.0 / sy);
                }
            }
            if xx == 0.0 || yy == 0.0 {
                return None;
            }
            Some((dot / (xx.sqrt() * yy.sqrt())).clamp(-1.0, 1.0))
        }
    }
}

/// `f` over the pairs, in eight independent sums so the loop vectorizes.
#[inline(always)]
fn fold<A: Num, B: Num>(x: &[A], y: &[B], f: impl Fn(f64, f64, f64) -> f64) -> f64 {
    const L: usize = 8;
    let mut acc = [0.0f64; L];
    let chunks = x.len() / L;
    for c in 0..chunks {
        let i = c * L;
        for k in 0..L {
            acc[k] = f(acc[k], x[i + k].f(), y[i + k].f());
        }
    }
    let mut tail = 0.0;
    for i in chunks * L..x.len() {
        tail = f(tail, x[i].f(), y[i].f());
    }
    acc.iter().sum::<f64>() + tail
}

/// The dot product and both sums of squares, in eight independent lanes so
/// the loop vectorizes.
#[inline(always)]
fn squares<A: Num, B: Num>(x: &[A], y: &[B], sx: f64, sy: f64) -> (f64, f64, f64) {
    const L: usize = 8;
    let (mut dot, mut xx, mut yy) = ([0.0f64; L], [0.0f64; L], [0.0f64; L]);
    let chunks = x.len() / L;
    for c in 0..chunks {
        let i = c * L;
        for k in 0..L {
            let (p, q) = (x[i + k].f() * sx, y[i + k].f() * sy);
            dot[k] += p * q;
            xx[k] += p * p;
            yy[k] += q * q;
        }
    }
    let (mut d, mut a, mut b) = (0.0, 0.0, 0.0);
    for i in chunks * L..x.len() {
        let (p, q) = (x[i].f() * sx, y[i].f() * sy);
        d += p * q;
        a += p * p;
        b += q * q;
    }
    (
        dot.iter().sum::<f64>() + d,
        xx.iter().sum::<f64>() + a,
        yy.iter().sum::<f64>() + b,
    )
}

fn max_abs<A: Num>(x: &[A]) -> f64 {
    x.iter().fold(0.0f64, |m, v| m.max(v.f().abs()))
}

/// The cast to `VECTOR(T, n)`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToVector {
    signature: Signature,
}

/// `n`, whether the elements are `INT`, and whether a bad value is `NULL`.
fn to_vector_args(args: &[Option<&ScalarValue>]) -> DfResult<(usize, bool, bool)> {
    let bad = || datafusion::common::internal_datafusion_err!("to_vector takes constant settings");
    let n = match args.get(1).copied().flatten() {
        Some(ScalarValue::Int64(Some(n))) => usize::try_from(*n).map_err(|_| bad())?,
        _ => return Err(bad()),
    };
    let flag = |i: usize| match args.get(i).copied().flatten() {
        Some(ScalarValue::Boolean(Some(b))) => Ok(*b),
        _ => Err(bad()),
    };
    Ok((n, flag(2)?, flag(3)?))
}

fn vector_item(int: bool) -> FieldRef {
    Arc::new(Field::new_list_field(
        if int {
            DataType::Int32
        } else {
            DataType::Float32
        },
        true,
    ))
}

impl ScalarUDFImpl for ToVector {
    fn name(&self) -> &str {
        TO_VECTOR
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        datafusion::common::internal_err!("return_field_from_args is used")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let (_, int, _) = to_vector_args(args.scalar_arguments)?;
        let source = args.arg_fields[0].data_type();
        let ok = source.is_null()
            || matches!(
                source,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
            || element(source).is_some_and(|e| e.is_numeric() || e.is_null());
        if !ok || is_variant(&args.arg_fields[0]) {
            return Err(lakespace(
                LakeSpaceError::new(
                    ErrorCode::TypeMismatch,
                    "a VECTOR is made from an ARRAY of numbers or the text of a JSON array",
                )
                .with_hint("cast a VARIANT array first, as v::ARRAY(DOUBLE)"),
            ));
        }
        Ok(Arc::new(Field::new(
            "to_vector",
            DataType::List(vector_item(int)),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let settings: Vec<Option<ScalarValue>> = args
            .args
            .iter()
            .map(|a| match a {
                ColumnarValue::Scalar(s) => Some(s.clone()),
                ColumnarValue::Array(_) => None,
            })
            .collect();
        let refs: Vec<Option<&ScalarValue>> = settings.iter().map(Option::as_ref).collect();
        let (n, int, lenient) = to_vector_args(&refs)?;
        let rows = args.number_rows;
        let source = args.args[0].to_array(rows)?;
        let out = if int {
            build(
                &source,
                n,
                lenient,
                Int32Builder::new(),
                vector_item(true),
                |v| v.fract() == 0.0 && v >= f64::from(i32::MIN) && v <= f64::from(i32::MAX),
                |b, v| b.append_value(v as i32),
            )?
        } else {
            build(
                &source,
                n,
                lenient,
                Float32Builder::new(),
                vector_item(false),
                |v| (v as f32).is_finite(),
                |b, v| b.append_value(v as f32),
            )?
        };
        Ok(ColumnarValue::Array(out))
    }
}

fn bad_vector(n: usize) -> datafusion::error::DataFusionError {
    fail(
        ErrorCode::InvalidCast,
        format!("the value is not a VECTOR of {n} numbers"),
    )
}

/// The numbers of row `r` of `source`: `None` for `NULL`, an error for a
/// value that is not a list of numbers.
fn numbers(source: &dyn Array, r: usize) -> Result<Option<Vec<Option<f64>>>, ()> {
    if source.is_null(r) || source.data_type().is_null() {
        return Ok(None);
    }
    let text = match source.data_type() {
        DataType::Utf8 => Some(source.as_string::<i32>().value(r)),
        DataType::LargeUtf8 => Some(source.as_string::<i64>().value(r)),
        DataType::Utf8View => Some(source.as_string_view().value(r)),
        _ => None,
    };
    if let Some(text) = text {
        let parsed: Vec<serde_json::Value> = serde_json::from_str(text).map_err(|_| ())?;
        return parsed
            .into_iter()
            .map(|v| match v {
                serde_json::Value::Null => Ok(None),
                v => v.as_f64().map(Some).ok_or(()),
            })
            .collect::<Result<Vec<_>, ()>>()
            .map(Some);
    }
    let list: ArrayRef = match source.data_type() {
        DataType::List(_) => source.as_list::<i32>().value(r),
        DataType::LargeList(_) => source.as_list::<i64>().value(r),
        DataType::FixedSizeList(..) => source.as_fixed_size_list().value(r),
        _ => return Err(()),
    };
    let list = cast(&list, &DataType::Float64).map_err(|_| ())?;
    let list = list.as_primitive::<Float64Type>();
    Ok(Some(list.iter().collect()))
}

fn build<B: arrow::array::ArrayBuilder>(
    source: &ArrayRef,
    n: usize,
    lenient: bool,
    items: B,
    item: FieldRef,
    accepts: impl Fn(f64) -> bool,
    append: impl Fn(&mut B, f64),
) -> DfResult<ArrayRef> {
    let mut out = ListBuilder::with_capacity(items, source.len()).with_field(item);
    for r in 0..source.len() {
        let row = match numbers(source.as_ref(), r) {
            Ok(None) => {
                out.append_null();
                continue;
            }
            Ok(Some(row)) => Some(row),
            Err(()) => None,
        };
        // The whole row is checked before any of it is appended.
        let good = row.filter(|row| row.len() == n && row.iter().all(|v| v.is_some_and(&accepts)));
        match good {
            Some(row) => {
                for v in row.into_iter().flatten() {
                    append(out.values(), v);
                }
                out.append(true);
            }
            None if lenient => out.append_null(),
            None => return Err(bad_vector(n)),
        }
    }
    Ok(Arc::new(out.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::ListArray;
    use datafusion::config::ConfigOptions;

    fn embeddings(rows: usize, dim: usize) -> ArrayRef {
        let mut b = ListBuilder::new(Float32Builder::with_capacity(rows * dim));
        for r in 0..rows {
            for k in 0..dim {
                b.values()
                    .append_value(((r * 31 + k * 7) % 97) as f32 / 97.0);
            }
            b.append(true);
        }
        Arc::new(b.finish())
    }

    fn call(udf: &ScalarUDF, args: Vec<ColumnarValue>, rows: usize) -> ArrayRef {
        let arg_fields: Vec<FieldRef> = args
            .iter()
            .map(|a| Arc::new(Field::new("a", a.data_type(), true)))
            .collect();
        let return_field = udf
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &vec![None; args.len()],
            })
            .unwrap();
        udf.invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows: rows,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        })
        .unwrap()
        .into_array(rows)
        .unwrap()
    }

    /// Agrees with DataFusion's cosine distance, and (run with `--ignored
    /// --release`) times both on 768-dimension `REAL` embeddings against a
    /// constant query vector: the A/B for this module's kernels.
    #[test]
    fn cosine_matches_datafusion() {
        check_against_datafusion(2_000, 16);
    }

    #[test]
    #[ignore = "timing; run with --release"]
    fn cosine_against_datafusion_timing() {
        check_against_datafusion(100_000, 768);
    }

    fn check_against_datafusion(rows: usize, dim: usize) {
        let data = embeddings(rows, dim);
        let query = ScalarValue::List(Arc::new(
            embeddings(1, dim).as_list::<i32>().clone() as ListArray
        ));
        let ours = ScalarUDF::new_from_impl(Distance {
            op: Op::CosineSimilarity,
            signature: Signature::any(2, Volatility::Immutable),
        });
        let theirs = datafusion::functions_nested::cosine_distance::cosine_distance_udf();
        let args = || {
            vec![
                ColumnarValue::Array(data.clone()),
                ColumnarValue::Scalar(query.clone()),
            ]
        };
        // DataFusion coerces both sides to lists of DOUBLE before it runs.
        let coerced = || {
            let t = DataType::List(Arc::new(Field::new_list_field(DataType::Float64, true)));
            vec![
                ColumnarValue::Array(cast(&data, &t).unwrap()),
                ColumnarValue::Scalar(query.cast_to(&t).unwrap()),
            ]
        };
        let start = std::time::Instant::now();
        let a = call(&ours, args(), rows);
        let ours_time = start.elapsed();
        // The cast is part of DataFusion's plan, so it is timed with it.
        let start = std::time::Instant::now();
        let b = call(&theirs, coerced(), rows);
        let theirs_time = start.elapsed();
        eprintln!(
            "cosine over {rows} x {dim}: LakeSpace {ours_time:?}, DataFusion {theirs_time:?}"
        );
        let (a, b) = (
            a.as_primitive::<Float64Type>(),
            b.as_primitive::<Float64Type>(),
        );
        for r in 0..rows {
            assert!((a.value(r) - (1.0 - b.value(r))).abs() < 1e-9, "row {r}");
        }
    }
}
