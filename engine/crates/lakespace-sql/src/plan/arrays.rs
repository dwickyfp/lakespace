//! Snowflake's array and vector functions (batch 6 of the Snowflake function
//! backlog) on typed `ARRAY(T)` values. A `VARIANT` holding an array is cast
//! first (`v::ARRAY(T)`).
//!
//! The functions are registered under `lakespace$` names: DataFusion has
//! functions of the same names with other semantics (1-based positions, set
//! instead of multiset operations), and a plan sent to executors names its
//! functions.
//!
//! - Positions are 0-based; a negative position counts from the end (`-1`
//!   is the last element).
//! - Elements compare `NULL`-safe: a `NULL` element matches a `NULL`.
//! - `ARRAY_EXCEPT` and `ARRAY_INTERSECTION` are multiset operations (a
//!   value present `n` and `m` times is kept `n - m` and `min(n, m)` times),
//!   in the order of the first array.
//! - `ARRAYS_ZIP` and `ARRAYS_TO_OBJECT` return `VARIANT`s, as Snowflake does.
//! - The vector functions take arrays of numbers of the same length;
//!   `VECTOR_NORMALIZE` of a zero vector is `NULL`.
//!
//! Errors never quote the value that failed.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array, ListArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef, Float64Type, Int64Type};
use datafusion::common::{Result as DfResult, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use parquet_variant::{Variant, VariantBuilderExt};
use parquet_variant_compute::{VariantArray, VariantArrayBuilder, cast_to_variant};

use crate::error::{ErrorCode, LakeSpaceError};

use super::semantics::lakespace;
use super::types::{is_variant, variant_field};

/// The most elements `ARRAY_GENERATE_RANGE` and `ARRAY_REPEAT` produce in
/// one array.
const MAX_ELEMENTS: i64 = 10_000_000;

/// The scalar functions this module registers on a LakeSpace session.
pub(crate) fn udfs() -> Vec<ScalarUDF> {
    Op::ALL
        .into_iter()
        .map(|op| {
            ScalarUDF::new_from_impl(ArrayFn {
                op,
                signature: Signature::variadic_any(Volatility::Immutable),
            })
        })
        .collect()
}

/// The internal name a Snowflake array function is registered under.
pub(crate) fn internal_name(canonical: &str) -> Option<&'static str> {
    Op::ALL
        .into_iter()
        .find(|op| op.snowflake() == canonical)
        .map(Op::name)
}

fn fail(code: ErrorCode, message: impl Into<String>) -> datafusion::error::DataFusionError {
    lakespace(LakeSpaceError::new(code, message))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Op {
    Compact,
    Except,
    Intersection,
    Overlap,
    Flatten,
    GenerateRange,
    Insert,
    Max,
    Min,
    Position,
    Prepend,
    Remove,
    RemoveAt,
    Repeat,
    Reverse,
    Zip,
    ToObject,
    InnerProduct,
    L1Distance,
    Normalize,
    Truncate,
}

impl Op {
    const ALL: [Op; 21] = [
        Op::Compact,
        Op::Except,
        Op::Intersection,
        Op::Overlap,
        Op::Flatten,
        Op::GenerateRange,
        Op::Insert,
        Op::Max,
        Op::Min,
        Op::Position,
        Op::Prepend,
        Op::Remove,
        Op::RemoveAt,
        Op::Repeat,
        Op::Reverse,
        Op::Zip,
        Op::ToObject,
        Op::InnerProduct,
        Op::L1Distance,
        Op::Normalize,
        Op::Truncate,
    ];

    /// The Snowflake name, as the registry spells it.
    fn snowflake(self) -> &'static str {
        match self {
            Op::Compact => "ARRAY_COMPACT",
            Op::Except => "ARRAY_EXCEPT",
            Op::Intersection => "ARRAY_INTERSECTION",
            Op::Overlap => "ARRAYS_OVERLAP",
            Op::Flatten => "ARRAY_FLATTEN",
            Op::GenerateRange => "ARRAY_GENERATE_RANGE",
            Op::Insert => "ARRAY_INSERT",
            Op::Max => "ARRAY_MAX",
            Op::Min => "ARRAY_MIN",
            Op::Position => "ARRAY_POSITION",
            Op::Prepend => "ARRAY_PREPEND",
            Op::Remove => "ARRAY_REMOVE",
            Op::RemoveAt => "ARRAY_REMOVE_AT",
            Op::Repeat => "ARRAY_REPEAT",
            Op::Reverse => "ARRAY_REVERSE",
            Op::Zip => "ARRAYS_ZIP",
            Op::ToObject => "ARRAYS_TO_OBJECT",
            Op::InnerProduct => "VECTOR_INNER_PRODUCT",
            Op::L1Distance => "VECTOR_L1_DISTANCE",
            Op::Normalize => "VECTOR_NORMALIZE",
            Op::Truncate => "VECTOR_TRUNCATE",
        }
    }

    fn name(self) -> &'static str {
        match self {
            Op::Compact => "lakespace$array_compact",
            Op::Except => "lakespace$array_except",
            Op::Intersection => "lakespace$array_intersection",
            Op::Overlap => "lakespace$arrays_overlap",
            Op::Flatten => "lakespace$array_flatten",
            Op::GenerateRange => "lakespace$array_generate_range",
            Op::Insert => "lakespace$array_insert",
            Op::Max => "lakespace$array_max",
            Op::Min => "lakespace$array_min",
            Op::Position => "lakespace$array_position",
            Op::Prepend => "lakespace$array_prepend",
            Op::Remove => "lakespace$array_remove",
            Op::RemoveAt => "lakespace$array_remove_at",
            Op::Repeat => "lakespace$array_repeat",
            Op::Reverse => "lakespace$array_reverse",
            Op::Zip => "lakespace$arrays_zip",
            Op::ToObject => "lakespace$arrays_to_object",
            Op::InnerProduct => "lakespace$vector_inner_product",
            Op::L1Distance => "lakespace$vector_l1_distance",
            Op::Normalize => "lakespace$vector_normalize",
            Op::Truncate => "lakespace$vector_truncate",
        }
    }

    /// The lowercase Snowflake name, for messages.
    fn shown(self) -> String {
        self.snowflake().to_lowercase()
    }

    /// The argument counts, and which arguments are arrays.
    fn shape(self) -> (&'static [usize], &'static [usize]) {
        match self {
            Op::Compact | Op::Flatten | Op::Max | Op::Min | Op::Reverse | Op::Normalize => {
                (&[1], &[0])
            }
            Op::Except | Op::Intersection | Op::Overlap | Op::ToObject => (&[2], &[0, 1]),
            Op::InnerProduct | Op::L1Distance => (&[2], &[0, 1]),
            Op::GenerateRange => (&[2, 3], &[]),
            Op::Insert => (&[3], &[0]),
            Op::Position => (&[2], &[1]),
            Op::Prepend | Op::Remove | Op::RemoveAt | Op::Truncate => (&[2], &[0]),
            Op::Repeat => (&[2], &[]),
            Op::Zip => (&[], &[]),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ArrayFn {
    op: Op,
    signature: Signature,
}

/// The element field of an array type.
fn element(t: &DataType) -> Option<&FieldRef> {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Some(f),
        _ => None,
    }
}

fn list_of(t: &DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", t.clone(), true)))
}

fn is_number(t: &DataType) -> bool {
    t.is_numeric() || t.is_null()
}

impl ArrayFn {
    fn check(&self, fields: &[FieldRef]) -> DfResult<()> {
        let name = self.op.shown();
        let (arity, arrays) = self.op.shape();
        let arity_ok = if self.op == Op::Zip {
            !fields.is_empty()
        } else {
            arity.contains(&fields.len())
        };
        if !arity_ok {
            return Err(fail(
                ErrorCode::SyntaxError,
                format!("{name} takes {} argument(s)", arity.last().unwrap_or(&1)),
            ));
        }
        let all: Vec<usize> = if self.op == Op::Zip {
            (0..fields.len()).collect()
        } else {
            arrays.to_vec()
        };
        for &i in &all {
            let f = &fields[i];
            if f.data_type().is_null() {
                continue;
            }
            if is_variant(f) || element(f.data_type()).is_none() {
                return Err(lakespace(
                    LakeSpaceError::new(ErrorCode::TypeMismatch, format!("{name} takes ARRAYs"))
                        .with_hint("cast a VARIANT array first, as v::ARRAY(type)"),
                ));
            }
        }
        let elem = |i: usize| element(fields[i].data_type()).map(|f| f.data_type().clone());
        let integer = |i: usize| {
            let t = fields[i].data_type();
            t.is_integer() || t.is_null()
        };
        let wrong = |what: &str| fail(ErrorCode::TypeMismatch, format!("{name} takes {what}"));
        match self.op {
            Op::Flatten => {
                if let Some(t) = elem(0)
                    && !t.is_null()
                    && element(&t).is_none()
                {
                    return Err(wrong("an ARRAY of ARRAYs"));
                }
            }
            Op::GenerateRange if !(0..fields.len()).all(integer) => {
                return Err(wrong("integers"));
            }
            Op::Insert if !integer(1) => return Err(wrong("an integer position")),
            Op::RemoveAt | Op::Truncate if !integer(1) => {
                return Err(wrong("an integer position"));
            }
            Op::Repeat if !integer(1) => return Err(wrong("an integer count")),
            Op::ToObject => {
                if let Some(t) = elem(0)
                    && !matches!(
                        t,
                        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Null
                    )
                {
                    return Err(wrong("an ARRAY of VARCHAR keys"));
                }
            }
            Op::InnerProduct | Op::L1Distance | Op::Normalize | Op::Truncate => {
                let n = if self.op == Op::InnerProduct || self.op == Op::L1Distance {
                    2
                } else {
                    1
                };
                if !(0..n).all(|i| elem(i).is_none_or(|t| is_number(&t))) {
                    return Err(wrong("ARRAYs of numbers"));
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn return_type_of(&self, fields: &[FieldRef]) -> DataType {
        let first = fields[0].data_type();
        let elem0 = || {
            element(first)
                .map(|f| f.data_type().clone())
                .unwrap_or(DataType::Null)
        };
        match self.op {
            Op::Compact
            | Op::Except
            | Op::Intersection
            | Op::Insert
            | Op::Prepend
            | Op::Remove
            | Op::RemoveAt
            | Op::Reverse
            | Op::Truncate => list_of(&elem0()),
            Op::Flatten => match element(&elem0()) {
                Some(f) => list_of(f.data_type()),
                None => list_of(&DataType::Null),
            },
            Op::Max | Op::Min => elem0(),
            Op::Overlap => DataType::Boolean,
            Op::GenerateRange => list_of(&DataType::Int64),
            Op::Position => DataType::Int64,
            Op::Repeat => list_of(first),
            Op::Zip | Op::ToObject => variant_field("").data_type().clone(),
            Op::InnerProduct | Op::L1Distance => DataType::Float64,
            Op::Normalize => list_of(&DataType::Float64),
        }
    }
}

impl ScalarUDFImpl for ArrayFn {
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
        let fields = args.arg_fields;
        self.check(fields)?;
        let name = self.op.shown();
        Ok(Arc::new(match self.op {
            Op::Zip | Op::ToObject => variant_field(&name),
            _ => Field::new(name, self.return_type_of(fields), true),
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let arrays: Vec<ArrayRef> = args
            .args
            .iter()
            .map(|a| a.to_array(rows))
            .collect::<DfResult<_>>()?;
        let out_type = args.return_field.data_type().clone();
        let out = match self.op {
            Op::Zip => zip(&arrays, rows)?,
            Op::ToObject => to_object(&arrays, rows)?,
            Op::GenerateRange => generate_range(&arrays, rows)?,
            Op::Repeat => repeat(&arrays, rows, &out_type)?,
            Op::InnerProduct | Op::L1Distance => distance(self.op, &arrays, rows)?,
            _ => per_row(self.op, &arrays, rows, &out_type)?,
        };
        Ok(ColumnarValue::Array(out))
    }
}

/// An array argument as a `ListArray` of `t`'s elements (a `NULL`-typed
/// argument becomes all `NULL`).
fn lists(a: &ArrayRef, t: &DataType) -> DfResult<ListArray> {
    Ok(cast(a, t)?.as_list::<i32>().clone())
}

/// The elements of row `r` of `list`.
fn row(list: &ListArray, r: usize) -> DfResult<Vec<ScalarValue>> {
    let v = list.value(r);
    (0..v.len())
        .map(|i| ScalarValue::try_from_array(&v, i))
        .collect()
}

/// An array of lists from rows of elements; `None` is a `NULL` array.
fn build_lists(rows: Vec<Option<Vec<ScalarValue>>>, item: &DataType) -> DfResult<ArrayRef> {
    let null = ScalarValue::try_from(list_of(item))?;
    let values: Vec<ScalarValue> = rows
        .into_iter()
        .map(|r| match r {
            Some(elements) => ScalarValue::List(ScalarValue::new_list_nullable(&elements, item)),
            None => null.clone(),
        })
        .collect();
    if values.is_empty() {
        return Ok(arrow::array::new_empty_array(&list_of(item)));
    }
    ScalarValue::iter_to_array(values)
}

/// A position from the front (0-based, negative from the end), if it falls
/// inside `0..=len` (`len` when `end_ok`).
fn position(pos: i64, len: usize) -> Option<usize> {
    let len = len as i64;
    let at = if pos < 0 { len + pos } else { pos };
    (at >= 0).then_some(at as usize)
}

fn int_column(a: &ArrayRef) -> DfResult<Int64Array> {
    Ok(cast(a, &DataType::Int64)?
        .as_primitive::<Int64Type>()
        .clone())
}

/// A value argument as `t` (the array's element type).
fn values_as(a: &ArrayRef, t: &DataType) -> DfResult<ArrayRef> {
    if a.data_type() == t || t.is_null() {
        Ok(a.clone())
    } else {
        Ok(cast(a, t)?)
    }
}

fn counts(values: &[ScalarValue]) -> HashMap<&ScalarValue, usize> {
    let mut out = HashMap::new();
    for v in values {
        *out.entry(v).or_insert(0) += 1;
    }
    out
}

/// The functions that map each row on its own.
fn per_row(op: Op, arrays: &[ArrayRef], rows: usize, out_type: &DataType) -> DfResult<ArrayRef> {
    let array_arg = match op {
        Op::Position => 1,
        _ => 0,
    };
    let list_type = match op {
        Op::Max | Op::Min | Op::Position | Op::Overlap => {
            match element(arrays[array_arg].data_type()) {
                Some(f) => list_of(f.data_type()),
                None => list_of(&DataType::Null),
            }
        }
        Op::Flatten => match element(arrays[0].data_type()) {
            Some(f) => list_of(f.data_type()),
            None => list_of(&list_of(&DataType::Null)),
        },
        Op::Normalize => list_of(&DataType::Float64),
        _ => out_type.clone(),
    };
    let item = element(&list_type)
        .map(|f| f.data_type().clone())
        .unwrap_or(DataType::Null);
    let first = lists(&arrays[array_arg], &list_type)?;
    let name = op.shown();
    match op {
        Op::Max | Op::Min => {
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                let pick = if first.is_null(r) {
                    None
                } else {
                    row(&first, r)?
                        .into_iter()
                        .filter(|v| !v.is_null())
                        .reduce(|a, b| {
                            let keep_b = match a.partial_cmp(&b) {
                                Some(o) => (op == Op::Max) == o.is_lt(),
                                None => false,
                            };
                            if keep_b { b } else { a }
                        })
                };
                out.push(match pick {
                    Some(v) => v,
                    None => ScalarValue::try_from(&item)?,
                });
            }
            if out.is_empty() {
                return Ok(arrow::array::new_empty_array(&item));
            }
            return ScalarValue::iter_to_array(out);
        }
        Op::Position => {
            let wanted = values_as(&arrays[0], &item)?;
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if first.is_null(r) {
                    out.push(None);
                    continue;
                }
                let v = ScalarValue::try_from_array(&wanted, r)?;
                out.push(
                    row(&first, r)?
                        .iter()
                        .position(|e| *e == v)
                        .map(|p| p as i64),
                );
            }
            return Ok(Arc::new(Int64Array::from(out)));
        }
        Op::Overlap => {
            let second = lists(&arrays[1], &list_type)?;
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if first.is_null(r) || second.is_null(r) {
                    out.push(None);
                    continue;
                }
                let a: HashSet<ScalarValue> = row(&first, r)?.into_iter().collect();
                out.push(Some(row(&second, r)?.iter().any(|v| a.contains(v))));
            }
            return Ok(Arc::new(BooleanArray::from(out)));
        }
        _ => {}
    }
    let second = match op {
        Op::Except | Op::Intersection => Some(lists(&arrays[1], &list_type)?),
        _ => None,
    };
    let value = match op {
        Op::Insert => Some(values_as(&arrays[2], &item)?),
        Op::Prepend | Op::Remove => Some(values_as(&arrays[1], &item)?),
        _ => None,
    };
    let pos = match op {
        Op::Insert | Op::RemoveAt | Op::Truncate => Some(int_column(&arrays[1])?),
        _ => None,
    };
    let mut out: Vec<Option<Vec<ScalarValue>>> = Vec::with_capacity(rows);
    for r in 0..rows {
        if first.is_null(r) || second.as_ref().is_some_and(|s| s.is_null(r)) {
            out.push(None);
            continue;
        }
        let elements = row(&first, r)?;
        let result = match op {
            Op::Compact => Some(elements.into_iter().filter(|v| !v.is_null()).collect()),
            Op::Reverse => Some(elements.into_iter().rev().collect()),
            Op::Except | Op::Intersection => {
                let other = row(second.as_ref().expect("two arrays"), r)?;
                let mut left = counts(&other);
                let mut kept = Vec::new();
                for v in elements {
                    let slot = left.get_mut(&v);
                    let matched = match slot {
                        Some(n) if *n > 0 => {
                            *n -= 1;
                            true
                        }
                        _ => false,
                    };
                    if matched == (op == Op::Intersection) {
                        kept.push(v);
                    }
                }
                Some(kept)
            }
            Op::Flatten => {
                let mut flat = Vec::new();
                let mut null = false;
                for v in elements {
                    match v {
                        ScalarValue::List(l) if !l.is_null(0) => {
                            let inner = l.value(0);
                            for i in 0..inner.len() {
                                flat.push(ScalarValue::try_from_array(&inner, i)?);
                            }
                        }
                        _ => null = true,
                    }
                }
                (!null).then_some(flat)
            }
            Op::Prepend => {
                let v = ScalarValue::try_from_array(value.as_ref().expect("value"), r)?;
                let mut e = Vec::with_capacity(elements.len() + 1);
                e.push(v);
                e.extend(elements);
                Some(e)
            }
            Op::Remove => {
                let v = ScalarValue::try_from_array(value.as_ref().expect("value"), r)?;
                (!v.is_null()).then(|| elements.into_iter().filter(|e| *e != v).collect())
            }
            Op::Insert => {
                let p = pos.as_ref().expect("position");
                if p.is_null(r) {
                    None
                } else {
                    let at = position(p.value(r), elements.len()).ok_or_else(|| {
                        fail(
                            ErrorCode::InvalidProperty,
                            "array_insert was given a negative position before the start of the array",
                        )
                    })?;
                    if at as i64 > MAX_ELEMENTS {
                        return Err(fail(
                            ErrorCode::InvalidProperty,
                            format!("array_insert takes a position below {MAX_ELEMENTS}"),
                        ));
                    }
                    let v = ScalarValue::try_from_array(value.as_ref().expect("value"), r)?;
                    let mut e = elements;
                    if at > e.len() {
                        e.resize(at, ScalarValue::try_from(&item)?);
                    }
                    e.insert(at, v);
                    Some(e)
                }
            }
            Op::RemoveAt => {
                let p = pos.as_ref().expect("position");
                if p.is_null(r) {
                    None
                } else {
                    let mut e = elements;
                    if let Some(at) = position(p.value(r), e.len())
                        && at < e.len()
                    {
                        e.remove(at);
                    }
                    Some(e)
                }
            }
            Op::Truncate => {
                let p = pos.as_ref().expect("dimension");
                if p.is_null(r) {
                    None
                } else {
                    let n = p.value(r);
                    if n < 1 || n as usize > elements.len() {
                        return Err(fail(
                            ErrorCode::InvalidProperty,
                            format!("{name} takes a dimension from 1 to the vector's length"),
                        ));
                    }
                    Some(elements.into_iter().take(n as usize).collect())
                }
            }
            Op::Normalize => {
                let xs: Option<Vec<f64>> = elements
                    .iter()
                    .map(|v| match v {
                        ScalarValue::Float64(x) => *x,
                        _ => None,
                    })
                    .collect();
                xs.and_then(|xs| {
                    let norm = xs.iter().map(|x| x * x).sum::<f64>().sqrt();
                    (norm > 0.0 && norm.is_finite()).then(|| {
                        xs.iter()
                            .map(|x| ScalarValue::Float64(Some(x / norm)))
                            .collect()
                    })
                })
            }
            _ => unreachable!("handled above"),
        };
        out.push(result);
    }
    let out_item = element(out_type)
        .map(|f| f.data_type().clone())
        .unwrap_or(DataType::Null);
    build_lists(out, &out_item)
}

fn generate_range(arrays: &[ArrayRef], rows: usize) -> DfResult<ArrayRef> {
    let start = int_column(&arrays[0])?;
    let stop = int_column(&arrays[1])?;
    let step = arrays.get(2).map(int_column).transpose()?;
    let mut out = Vec::with_capacity(rows);
    for r in 0..rows {
        if start.is_null(r) || stop.is_null(r) || step.as_ref().is_some_and(|s| s.is_null(r)) {
            out.push(None);
            continue;
        }
        let (a, b) = (start.value(r) as i128, stop.value(r) as i128);
        let s = step.as_ref().map_or(1, |s| s.value(r)) as i128;
        if s == 0 {
            return Err(fail(
                ErrorCode::InvalidProperty,
                "array_generate_range takes a step that is not 0",
            ));
        }
        let count = if (s > 0 && a < b) || (s < 0 && a > b) {
            ((b - a).abs() + s.abs() - 1) / s.abs()
        } else {
            0
        };
        if count > MAX_ELEMENTS as i128 {
            return Err(fail(
                ErrorCode::InvalidProperty,
                format!("array_generate_range makes at most {MAX_ELEMENTS} elements"),
            ));
        }
        out.push(Some(
            (0..count)
                .map(|k| ScalarValue::Int64(Some((a + k * s) as i64)))
                .collect(),
        ));
    }
    build_lists(out, &DataType::Int64)
}

fn repeat(arrays: &[ArrayRef], rows: usize, out_type: &DataType) -> DfResult<ArrayRef> {
    let item = element(out_type)
        .map(|f| f.data_type().clone())
        .unwrap_or(DataType::Null);
    let count = int_column(&arrays[1])?;
    let mut out = Vec::with_capacity(rows);
    for r in 0..rows {
        if count.is_null(r) {
            out.push(None);
            continue;
        }
        let n = count.value(r).max(0);
        if n > MAX_ELEMENTS {
            return Err(fail(
                ErrorCode::InvalidProperty,
                format!("array_repeat makes at most {MAX_ELEMENTS} elements"),
            ));
        }
        let v = ScalarValue::try_from_array(&arrays[0], r)?;
        out.push(Some(vec![v; n as usize]));
    }
    build_lists(out, &item)
}

fn floats(a: &ArrayRef) -> DfResult<ListArray> {
    lists(a, &list_of(&DataType::Float64))
}

fn distance(op: Op, arrays: &[ArrayRef], rows: usize) -> DfResult<ArrayRef> {
    let (a, b) = (floats(&arrays[0])?, floats(&arrays[1])?);
    let name = op.shown();
    let mut out = Vec::with_capacity(rows);
    for r in 0..rows {
        if a.is_null(r) || b.is_null(r) {
            out.push(None);
            continue;
        }
        let (x, y) = (a.value(r), b.value(r));
        if x.len() != y.len() {
            return Err(fail(
                ErrorCode::InvalidProperty,
                format!("{name} takes vectors of the same length"),
            ));
        }
        if x.null_count() > 0 || y.null_count() > 0 {
            out.push(None);
            continue;
        }
        let (x, y) = (
            x.as_primitive::<Float64Type>(),
            y.as_primitive::<Float64Type>(),
        );
        let pairs = x.values().iter().zip(y.values().iter());
        out.push(Some(match op {
            Op::InnerProduct => pairs.map(|(p, q)| p * q).sum(),
            _ => pairs.map(|(p, q)| (p - q).abs()).sum(),
        }));
    }
    Ok(Arc::new(Float64Array::from(out)))
}

/// The elements of an array column as variants, by position in its values.
fn element_variants(list: &ListArray) -> DfResult<VariantArray> {
    Ok(cast_to_variant(list.values().as_ref())?)
}

fn zip(arrays: &[ArrayRef], rows: usize) -> DfResult<ArrayRef> {
    let lists: Vec<ListArray> = arrays
        .iter()
        .map(|a| {
            let t = match element(a.data_type()) {
                Some(f) => list_of(f.data_type()),
                None => list_of(&DataType::Null),
            };
            lists(a, &t)
        })
        .collect::<DfResult<_>>()?;
    let variants: Vec<VariantArray> = lists
        .iter()
        .map(element_variants)
        .collect::<DfResult<_>>()?;
    let keys: Vec<String> = (1..=lists.len()).map(|i| format!("${i}")).collect();
    let mut out = VariantArrayBuilder::new(rows);
    for r in 0..rows {
        if lists.iter().any(|l| l.is_null(r)) {
            out.append_null();
            continue;
        }
        let longest = lists.iter().map(|l| l.value_length(r)).max().unwrap_or(0) as usize;
        let mut list = out.new_list();
        for k in 0..longest.max(1) {
            let mut obj = list.new_object();
            for (j, l) in lists.iter().enumerate() {
                let start = l.value_offsets()[r] as usize;
                let len = l.value_length(r) as usize;
                let at = start + k;
                if k < len && !variants[j].is_null(at) {
                    obj.insert(&keys[j], variants[j].value(at));
                } else if longest > 0 {
                    obj.insert(&keys[j], Variant::Null);
                }
            }
            obj.finish();
        }
        list.finish();
    }
    Ok(Arc::new(out.build().into_inner()))
}

fn to_object(arrays: &[ArrayRef], rows: usize) -> DfResult<ArrayRef> {
    let keys = lists(&arrays[0], &list_of(&DataType::Utf8))?;
    let value_type = match element(arrays[1].data_type()) {
        Some(f) => list_of(f.data_type()),
        None => list_of(&DataType::Null),
    };
    let values = lists(&arrays[1], &value_type)?;
    let variants = element_variants(&values)?;
    let key_strings = keys.values().as_string::<i32>().clone();
    let mut out = VariantArrayBuilder::new(rows);
    for r in 0..rows {
        if keys.is_null(r) || values.is_null(r) {
            out.append_null();
            continue;
        }
        if keys.value_length(r) != values.value_length(r) {
            return Err(fail(
                ErrorCode::InvalidProperty,
                "arrays_to_object takes key and value arrays of the same length",
            ));
        }
        let (ks, vs) = (
            keys.value_offsets()[r] as usize,
            values.value_offsets()[r] as usize,
        );
        let mut seen = HashSet::new();
        let mut obj = out.try_new_object()?;
        for i in 0..keys.value_length(r) as usize {
            if key_strings.is_null(ks + i) {
                continue;
            }
            let key = key_strings.value(ks + i);
            if !seen.insert(key) {
                return Err(fail(
                    ErrorCode::ConstraintViolation,
                    "arrays_to_object has the same key twice",
                ));
            }
            if variants.is_null(vs + i) {
                obj.insert(key, Variant::Null);
            } else {
                obj.insert(key, variants.value(vs + i));
            }
        }
        obj.finish();
    }
    Ok(Arc::new(out.build().into_inner()))
}

#[cfg(test)]
mod tests {
    use super::position;

    #[test]
    fn positions_count_from_either_end() {
        assert_eq!(position(0, 3), Some(0));
        assert_eq!(position(-1, 3), Some(2));
        assert_eq!(position(-3, 3), Some(0));
        assert_eq!(position(-4, 3), None);
        assert_eq!(position(5, 3), Some(5));
    }
}
