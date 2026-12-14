//! Snowflake's array and vector functions (batch 6 of the Snowflake function
//! backlog) on typed `ARRAY(T)` values and on `VARIANT`s holding arrays.
//!
//! - A `VARIANT` array argument is read as an array of `VARIANT` elements, as
//!   Snowflake's `ARRAY` is; a function given one returns its array as a
//!   `VARIANT`. Elements compare as `=` compares variants (`1` equals `1.0`).
//!   A `VARIANT` that is not an array is refused; a JSON `null` element is a
//!   `NULL` element. The vector functions take typed arrays only.
//! - `ARRAY_MAX` and `ARRAY_MIN` return a `VARIANT`, as Snowflake does. Among
//!   `VARIANT` elements of different kinds the order is `ORDER BY`'s:
//!   booleans, numbers, text, dates and times.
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
use super::types::{VARIANT_STORAGE, is_variant, variant_field};
use super::variant_order::{append_canonical, rank};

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

    /// The arguments that are values compared with or put into the array.
    fn value_args(self) -> &'static [usize] {
        match self {
            Op::Position => &[0],
            Op::Prepend | Op::Remove => &[1],
            Op::Insert => &[2],
            _ => &[],
        }
    }

    fn is_vector(self) -> bool {
        matches!(
            self,
            Op::InnerProduct | Op::L1Distance | Op::Normalize | Op::Truncate
        )
    }

    /// Whether the function returns an array of the input's elements.
    fn returns_elements(self) -> bool {
        matches!(
            self,
            Op::Compact
                | Op::Except
                | Op::Intersection
                | Op::Insert
                | Op::Prepend
                | Op::Remove
                | Op::RemoveAt
                | Op::Reverse
                | Op::Flatten
        )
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
            if is_variant(f) && !self.op.is_vector() {
                continue;
            }
            if is_variant(f) || element(f.data_type()).is_none() {
                return Err(lakespace(
                    LakeSpaceError::new(ErrorCode::TypeMismatch, format!("{name} takes ARRAYs"))
                        .with_hint("cast a VARIANT array first, as v::ARRAY(type)"),
                ));
            }
        }
        let elem = |i: usize| {
            if is_variant(&fields[i]) {
                None
            } else {
                element(fields[i].data_type()).map(|f| f.data_type().clone())
            }
        };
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

    /// Whether an array argument is a `VARIANT`: the arrays are then read as
    /// arrays of `VARIANT` elements and an array result is a `VARIANT`.
    fn variant_mode(&self, fields: &[FieldRef]) -> bool {
        let (_, arrays) = self.op.shape();
        match self.op {
            Op::Zip | Op::ToObject => false,
            _ => arrays
                .iter()
                .any(|&i| fields.get(i).is_some_and(|f| is_variant(f))),
        }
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
            Op::Max | Op::Min => variant_field("").data_type().clone(),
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
        let variant_out = matches!(self.op, Op::Zip | Op::ToObject | Op::Max | Op::Min)
            || (self.variant_mode(fields) && self.op.returns_elements());
        Ok(Arc::new(if variant_out {
            variant_field(&name)
        } else {
            Field::new(name, self.return_type_of(fields), true)
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let mut arrays: Vec<ArrayRef> = args
            .args
            .iter()
            .map(|a| a.to_array(rows))
            .collect::<DfResult<_>>()?;
        let fields = &args.arg_fields;
        let name = self.op.shown();
        let variant_mode = self.variant_mode(fields);
        if variant_mode {
            for &i in self.op.shape().1 {
                arrays[i] = Arc::new(variant_lists(&arrays[i], is_variant(&fields[i]), &name)?);
            }
            for &i in self.op.value_args() {
                arrays[i] = canonical_variants(&arrays[i], is_variant(&fields[i]))?;
            }
        }
        if matches!(self.op, Op::Zip | Op::ToObject) {
            for (i, f) in fields.iter().enumerate() {
                if is_variant(f) {
                    arrays[i] = Arc::new(variant_lists(&arrays[i], true, &name)?);
                }
            }
        }
        let out = match self.op {
            Op::Zip => zip(&arrays, rows)?,
            Op::ToObject => to_object(&arrays, rows)?,
            Op::GenerateRange => generate_range(&arrays, rows)?,
            Op::Repeat => repeat(&arrays, rows, args.return_field.data_type())?,
            Op::InnerProduct | Op::L1Distance => distance(self.op, &arrays, rows)?,
            Op::Max | Op::Min if variant_mode => variant_extreme(self.op, &arrays[0], rows)?,
            Op::Max | Op::Min => {
                let typed = per_row(self.op, &arrays, rows, &DataType::Null)?;
                variant_column_of(&typed)?
            }
            Op::Flatten if variant_mode => variant_flatten(&arrays[0], rows)?,
            _ if variant_mode && self.op.returns_elements() => {
                let internal = list_of(&VARIANT_STORAGE);
                let lists = per_row(self.op, &arrays, rows, &internal)?;
                list_to_variant(lists.as_list::<i32>())?
            }
            _ => per_row(self.op, &arrays, rows, args.return_field.data_type())?,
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
    if list.values().data_type() == &*VARIANT_STORAGE {
        return Ok(VariantArray::try_new(list.values().as_ref())?);
    }
    Ok(cast_to_variant(list.values().as_ref())?)
}

/// A built variant column in the storage type `VARIANT` columns have.
fn finish_variants(b: VariantArrayBuilder) -> DfResult<ArrayRef> {
    let array: ArrayRef = Arc::new(b.build().into_inner());
    Ok(if array.data_type() == &*VARIANT_STORAGE {
        array
    } else {
        cast(&array, &VARIANT_STORAGE)?
    })
}

/// A column of values as canonical variants (`NULL` and JSON `null` are
/// `NULL`), so equal values compare equal.
fn canonical_variants(a: &ArrayRef, variant: bool) -> DfResult<ArrayRef> {
    let mut out = VariantArrayBuilder::new(a.len());
    if a.data_type().is_null() {
        for _ in 0..a.len() {
            out.append_null();
        }
        return finish_variants(out);
    }
    let values = if variant {
        VariantArray::try_new(a.as_ref())?
    } else {
        cast_to_variant(a.as_ref())?
    };
    for i in 0..values.len() {
        match (!values.is_null(i)).then(|| values.value(i)) {
            None | Some(Variant::Null) => out.append_null(),
            Some(v) => append_canonical(&mut out, v)?,
        }
    }
    finish_variants(out)
}

/// An array argument as a list of canonical variant elements: a `VARIANT`
/// holding an array, or a typed array.
fn variant_lists(a: &ArrayRef, variant: bool, name: &str) -> DfResult<ListArray> {
    let rows = a.len();
    let mut offsets = Vec::with_capacity(rows + 1);
    offsets.push(0i32);
    let mut valid = Vec::with_capacity(rows);
    let mut out = VariantArrayBuilder::new(rows);
    let mut count = 0i32;
    fn push(out: &mut VariantArrayBuilder, v: Option<Variant<'_, '_>>) -> DfResult<()> {
        match v {
            None | Some(Variant::Null) => out.append_null(),
            Some(v) => append_canonical(out, v)?,
        }
        Ok(())
    }
    if a.data_type().is_null() {
        valid.resize(rows, false);
        offsets.resize(rows + 1, 0);
    } else if variant {
        let values = VariantArray::try_new(a.as_ref())?;
        for r in 0..rows {
            match (!values.is_null(r)).then(|| values.value(r)) {
                None | Some(Variant::Null) => valid.push(false),
                Some(Variant::List(l)) => {
                    for v in l.iter() {
                        push(&mut out, Some(v))?;
                        count += 1;
                    }
                    valid.push(true);
                }
                Some(_) => {
                    return Err(lakespace(
                        LakeSpaceError::new(
                            ErrorCode::TypeMismatch,
                            format!("{name} takes ARRAYs; a VARIANT argument is not an array"),
                        )
                        .with_hint("check the value with IS_ARRAY first"),
                    ));
                }
            }
            offsets.push(count);
        }
    } else {
        let t = match element(a.data_type()) {
            Some(f) => list_of(f.data_type()),
            None => list_of(&DataType::Null),
        };
        let list = lists(a, &t)?;
        let elements = element_variants(&list)?;
        let o = list.value_offsets();
        for r in 0..rows {
            if !list.is_null(r) {
                for i in o[r] as usize..o[r + 1] as usize {
                    push(&mut out, (!elements.is_null(i)).then(|| elements.value(i)))?;
                    count += 1;
                }
            }
            valid.push(!list.is_null(r));
            offsets.push(count);
        }
    }
    let values = finish_variants(out)?;
    Ok(ListArray::try_new(
        Arc::new(Field::new("item", VARIANT_STORAGE.clone(), true)),
        arrow::buffer::OffsetBuffer::new(offsets.into()),
        values,
        Some(arrow::buffer::NullBuffer::from(valid)),
    )?)
}

/// A list of variant elements as one `VARIANT` array per row.
fn list_to_variant(list: &ListArray) -> DfResult<ArrayRef> {
    let values = element_variants(list)?;
    let mut out = VariantArrayBuilder::new(list.len());
    let o = list.value_offsets();
    for r in 0..list.len() {
        if list.is_null(r) {
            out.append_null();
            continue;
        }
        let mut l = out.new_list();
        for i in o[r] as usize..o[r + 1] as usize {
            if values.is_null(i) {
                l.append_value(Variant::Null);
            } else {
                l.append_value(values.value(i));
            }
        }
        l.finish();
    }
    finish_variants(out)
}

/// Typed values as a `VARIANT` column.
fn variant_column_of(a: &ArrayRef) -> DfResult<ArrayRef> {
    canonical_variants(a, false)
}

/// A number's value, for ordering.
fn number(v: &Variant<'_, '_>) -> Option<f64> {
    match v {
        Variant::Int8(_) | Variant::Int16(_) | Variant::Int32(_) | Variant::Int64(_) => {
            v.as_int64().map(|n| n as f64)
        }
        Variant::Decimal4(d) => Some(f64::from(d.integer()) / 10f64.powi(i32::from(d.scale()))),
        Variant::Decimal8(d) => Some(d.integer() as f64 / 10f64.powi(i32::from(d.scale()))),
        Variant::Decimal16(d) => Some(d.integer() as f64 / 10f64.powi(i32::from(d.scale()))),
        Variant::Float(f) => Some(f64::from(*f)),
        Variant::Double(f) => Some(*f),
        _ => None,
    }
}

/// `ORDER BY`'s order of two variants: by kind, then numbers by value and
/// text, booleans, dates and times by their own order. Other values of one
/// kind (binary, arrays, objects) are not ordered among themselves.
fn variant_order(a: &Variant<'_, '_>, b: &Variant<'_, '_>) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    rank(a).cmp(&rank(b)).then_with(|| {
        if let (Some(x), Some(y)) = (number(a), number(b)) {
            return x.partial_cmp(&y).unwrap_or(Ordering::Equal);
        }
        if let (Some(x), Some(y)) = (a.as_string(), b.as_string()) {
            return x.cmp(y);
        }
        match (a, b) {
            (Variant::BooleanFalse | Variant::BooleanTrue, _) => {
                matches!(a, Variant::BooleanTrue).cmp(&matches!(b, Variant::BooleanTrue))
            }
            (Variant::Date(x), Variant::Date(y)) => x.cmp(y),
            (Variant::Time(x), Variant::Time(y)) => x.cmp(y),
            (Variant::TimestampMicros(x), Variant::TimestampMicros(y))
            | (Variant::TimestampNanos(x), Variant::TimestampNanos(y)) => x.cmp(y),
            (Variant::TimestampNtzMicros(x), Variant::TimestampNtzMicros(y))
            | (Variant::TimestampNtzNanos(x), Variant::TimestampNtzNanos(y)) => x.cmp(y),
            _ => Ordering::Equal,
        }
    })
}

/// `ARRAY_MAX` / `ARRAY_MIN` of lists of variant elements.
fn variant_extreme(op: Op, a: &ArrayRef, rows: usize) -> DfResult<ArrayRef> {
    let list = a.as_list::<i32>();
    let values = element_variants(list)?;
    let o = list.value_offsets();
    let mut out = VariantArrayBuilder::new(rows);
    for r in 0..rows {
        let mut best: Option<Variant<'_, '_>> = None;
        if !list.is_null(r) {
            for i in o[r] as usize..o[r + 1] as usize {
                if values.is_null(i) {
                    continue;
                }
                let v = values.value(i);
                let better = best.as_ref().is_none_or(|b| {
                    let o = variant_order(&v, b);
                    if op == Op::Max { o.is_gt() } else { o.is_lt() }
                });
                if better {
                    best = Some(v);
                }
            }
        }
        match best {
            Some(v) => out.append_value(v),
            None => out.append_null(),
        }
    }
    finish_variants(out)
}

/// `ARRAY_FLATTEN` of lists of variant elements: each element must be an
/// array (a `NULL` element makes the result `NULL`).
fn variant_flatten(a: &ArrayRef, rows: usize) -> DfResult<ArrayRef> {
    let list = a.as_list::<i32>();
    let values = element_variants(list)?;
    let o = list.value_offsets();
    let mut out = VariantArrayBuilder::new(rows);
    for r in 0..rows {
        let range = o[r] as usize..o[r + 1] as usize;
        if list.is_null(r) || range.clone().any(|i| values.is_null(i)) {
            out.append_null();
            continue;
        }
        let mut flat = out.new_list();
        for i in range {
            match values.value(i) {
                Variant::List(inner) => {
                    for v in inner.iter() {
                        flat.append_value(v);
                    }
                }
                _ => {
                    return Err(fail(
                        ErrorCode::TypeMismatch,
                        "array_flatten takes an ARRAY of ARRAYs",
                    ));
                }
            }
        }
        flat.finish();
    }
    finish_variants(out)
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

/// A list of variant keys as a list of text; a key that is not text is refused.
fn variant_keys(list: &ListArray) -> DfResult<ListArray> {
    let values = element_variants(list)?;
    let keys: arrow::array::StringArray = (0..values.len())
        .map(|i| {
            if values.is_null(i) {
                return Ok(None);
            }
            match values.value(i).as_string() {
                Some(s) => Ok(Some(s.to_string())),
                None => Err(fail(
                    ErrorCode::TypeMismatch,
                    "arrays_to_object takes an ARRAY of VARCHAR keys",
                )),
            }
        })
        .collect::<DfResult<_>>()?;
    Ok(ListArray::try_new(
        Arc::new(Field::new("item", DataType::Utf8, true)),
        list.offsets().clone(),
        Arc::new(keys),
        list.nulls().cloned(),
    )?)
}

fn to_object(arrays: &[ArrayRef], rows: usize) -> DfResult<ArrayRef> {
    let keys = if arrays[0].data_type() == &list_of(&VARIANT_STORAGE) {
        variant_keys(arrays[0].as_list::<i32>())?
    } else {
        lists(&arrays[0], &list_of(&DataType::Utf8))?
    };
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
