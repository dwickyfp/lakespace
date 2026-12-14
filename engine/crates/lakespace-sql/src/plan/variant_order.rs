//! How `VARIANT` values compare, group and sort (grammar/query.md §3.2).
//!
//! A variant is stored as a metadata dictionary and a value. Two encodings of
//! one value can differ: the dictionary of a value taken out of a larger
//! one keeps the larger one's keys, and `1`, `1.0` and a 64-bit `1` are
//! different encodings of one number. Comparing the bytes would call equal
//! values different. So:
//!
//! - `=`, `<>`, `IS [NOT] DISTINCT FROM`, `IN`, `GROUP BY`, `DISTINCT`
//!   (also in an aggregate) and join keys compare
//!   [`lakespace$variant_key`](VariantKey): the value re-encoded with a
//!   dictionary of its own keys and each number in its smallest exact form.
//! - A variant compared with a value of another type is cast to that type
//!   first, as `CAST` does: `v:qty = 3` reads `v:qty` as a number and fails
//!   when it is not one.
//! - `ORDER BY` a variant sorts by kind (booleans, numbers, text, dates and
//!   times, binary, arrays, objects, then JSON `null`), then numbers by value
//!   and other values by their JSON text.
//! - `<`, `<=`, `>` and `>=` between two variants are refused with a hint to
//!   cast them.

use std::sync::{Arc, LazyLock};

use arrow::array::{Array, ArrayRef, Int8Array};
use arrow::datatypes::{DataType, Field, FieldRef};
use arrow::error::ArrowError;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, DFSchema, Result as DfResult, ScalarValue};
use datafusion::logical_expr::expr::{AggregateFunction, InList, Sort as SortExpr};
use datafusion::logical_expr::{
    Aggregate, BinaryExpr, ColumnarValue, Distinct, Expr, ExprSchemable, LogicalPlan, Operator,
    Projection, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Sort,
    Volatility,
};
use parquet_variant::{
    ObjectFieldBuilder, Variant, VariantBuilderExt, VariantDecimal4, VariantDecimal8,
    VariantDecimal16,
};
use parquet_variant_compute::{VariantArray, VariantArrayBuilder};

use crate::error::{ErrorCode, LakeSpaceError};

use super::semantics::lakespace;
use super::types::{VARIANT_STORAGE, is_variant, variant_field};
use super::variant::{one_array, variant_cast};

/// `lakespace$variant_key(v)`: `v` in its canonical encoding.
pub(crate) static VARIANT_KEY: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
    Arc::new(ScalarUDF::new_from_impl(VariantKey {
        signature: Signature::any(1, Volatility::Immutable),
    }))
});

/// `lakespace$variant_rank(v)`: the kind of `v` as its place in a sort.
pub(crate) static VARIANT_RANK: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
    Arc::new(ScalarUDF::new_from_impl(VariantRank {
        signature: Signature::any(1, Volatility::Immutable),
    }))
});

/// The functions a plan carries for variant comparisons.
pub(crate) fn internal() -> Vec<ScalarUDF> {
    vec![VARIANT_KEY.as_ref().clone(), VARIANT_RANK.as_ref().clone()]
}

fn key(e: Expr) -> Expr {
    VARIANT_KEY.call(vec![e])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct VariantKey {
    signature: Signature,
}

impl ScalarUDFImpl for VariantKey {
    fn name(&self) -> &str {
        "lakespace$variant_key"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(VARIANT_STORAGE.clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let nullable = args.arg_fields.first().is_none_or(|f| f.is_nullable());
        Ok(Arc::new(variant_field(self.name()).with_nullable(nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let input = one_array(&args)?;
        let variants = VariantArray::try_new(input.as_ref())?;
        let mut out = VariantArrayBuilder::new(variants.len());
        for i in 0..variants.len() {
            if variants.is_null(i) {
                out.append_null();
            } else {
                canonical(&mut out, variants.value(i))?;
            }
        }
        let array: ArrayRef = Arc::new(out.build().into_inner());
        Ok(ColumnarValue::Array(
            if array.data_type() == &*VARIANT_STORAGE {
                array
            } else {
                arrow::compute::cast(&array, &VARIANT_STORAGE)?
            },
        ))
    }
}

/// Appends `v` to `out` in its canonical encoding, the one `=` and
/// `GROUP BY` compare: equal values get equal bytes.
pub(super) fn append_canonical(
    out: &mut VariantArrayBuilder,
    v: Variant<'_, '_>,
) -> Result<(), ArrowError> {
    canonical(out, v)
}

/// Appends `v` to `b` with each object's keys in order, as the encoding
/// keeps them, and each number in its smallest exact form.
fn canonical<B: VariantBuilderExt>(b: &mut B, v: Variant<'_, '_>) -> Result<(), ArrowError> {
    match v {
        Variant::Object(o) => {
            let mut object = b.try_new_object()?;
            for (name, value) in o.iter() {
                canonical(&mut ObjectFieldBuilder::new(name, &mut object), value)?;
            }
            object.finish();
        }
        Variant::List(l) => {
            let mut list = b.try_new_list()?;
            for value in l.iter() {
                canonical(&mut list, value)?;
            }
            list.finish();
        }
        Variant::Int8(_) | Variant::Int16(_) | Variant::Int32(_) | Variant::Int64(_) => {
            b.append_value(integer(v.as_int64().unwrap_or_default()));
        }
        Variant::Decimal4(d) => b.append_value(decimal(i128::from(d.integer()), d.scale())),
        Variant::Decimal8(d) => b.append_value(decimal(i128::from(d.integer()), d.scale())),
        Variant::Decimal16(d) => b.append_value(decimal(d.integer(), d.scale())),
        Variant::Float(f) => b.append_value(double(f64::from(f))),
        Variant::Double(f) => b.append_value(double(f)),
        other => b.append_value(other),
    }
    Ok(())
}

fn integer(n: i64) -> Variant<'static, 'static> {
    if let Ok(n) = i8::try_from(n) {
        Variant::Int8(n)
    } else if let Ok(n) = i16::try_from(n) {
        Variant::Int16(n)
    } else if let Ok(n) = i32::try_from(n) {
        Variant::Int32(n)
    } else {
        Variant::Int64(n)
    }
}

/// An exact number without trailing zeros; a whole one is an integer.
fn decimal(mut n: i128, mut scale: u8) -> Variant<'static, 'static> {
    while scale > 0 && n % 10 == 0 {
        n /= 10;
        scale -= 1;
    }
    if scale == 0
        && let Ok(n) = i64::try_from(n)
    {
        return integer(n);
    }
    if let Ok(i) = i32::try_from(n)
        && let Ok(d) = VariantDecimal4::try_new(i, scale)
    {
        return Variant::Decimal4(d);
    }
    if let Ok(i) = i64::try_from(n)
        && let Ok(d) = VariantDecimal8::try_new(i, scale)
    {
        return Variant::Decimal8(d);
    }
    VariantDecimal16::try_new(n, scale).map_or(Variant::Null, Variant::Decimal16)
}

/// A whole double that an integer holds exactly is that integer.
fn double(f: f64) -> Variant<'static, 'static> {
    const EXACT: f64 = 9_007_199_254_740_992.0; // 2^53
    if f.fract() == 0.0 && f.abs() <= EXACT {
        integer(f as i64)
    } else {
        Variant::Double(if f == 0.0 { 0.0 } else { f })
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct VariantRank {
    signature: Signature,
}

/// The place of a kind of value in `ORDER BY`.
pub(super) fn rank(v: &Variant<'_, '_>) -> i8 {
    match v {
        Variant::BooleanFalse | Variant::BooleanTrue => 0,
        Variant::Int8(_)
        | Variant::Int16(_)
        | Variant::Int32(_)
        | Variant::Int64(_)
        | Variant::Decimal4(_)
        | Variant::Decimal8(_)
        | Variant::Decimal16(_)
        | Variant::Float(_)
        | Variant::Double(_) => 1,
        Variant::String(_) | Variant::ShortString(_) | Variant::Uuid(_) => 2,
        Variant::Date(_)
        | Variant::Time(_)
        | Variant::TimestampMicros(_)
        | Variant::TimestampNtzMicros(_)
        | Variant::TimestampNanos(_)
        | Variant::TimestampNtzNanos(_) => 3,
        Variant::Binary(_) => 4,
        Variant::List(_) => 5,
        Variant::Object(_) => 6,
        Variant::Null => 7,
    }
}

impl ScalarUDFImpl for VariantRank {
    fn name(&self) -> &str {
        "lakespace$variant_rank"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Int8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let input = one_array(&args)?;
        let variants = VariantArray::try_new(input.as_ref())?;
        let ranks: Int8Array = (0..variants.len())
            .map(|i| (!variants.is_null(i)).then(|| rank(&variants.value(i))))
            .collect();
        Ok(ColumnarValue::Array(Arc::new(ranks)))
    }
}

fn field_of(e: &Expr, schema: &DFSchema) -> Option<FieldRef> {
    e.to_field(schema).ok().map(|(_, f)| f)
}

fn variant_in(e: &Expr, schema: &DFSchema) -> bool {
    field_of(e, schema).is_some_and(|f| is_variant(&f))
}

/// `e`, a variant, as a value of `other`'s type, for a comparison with it.
fn cast_to(e: Expr, other: &Field) -> Expr {
    // Text is read as `VARCHAR` reads it. A number is read without losing
    // its fraction: `v:q > 2` with `v:q` 2.5 is true.
    let ty = match other.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
        t if t.is_integer() => DataType::Decimal128(38, 10),
        DataType::Decimal32(_, s)
        | DataType::Decimal64(_, s)
        | DataType::Decimal128(_, s)
        | DataType::Decimal256(_, s) => DataType::Decimal128(38, (*s).max(10)),
        DataType::Float16 | DataType::Float32 => DataType::Float64,
        t => t.clone(),
    };
    let target = Arc::new(Field::new("", ty, true));
    variant_cast(target, false).call(vec![e])
}

fn is_null(e: &Expr, schema: &DFSchema) -> bool {
    matches!(e, Expr::Literal(ScalarValue::Null, _))
        || field_of(e, schema).is_some_and(|f| f.data_type() == &DataType::Null)
}

/// Rewrites one comparison or `IN` that has a variant operand.
pub(crate) fn compare(expr: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(
                op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
            ) =>
        {
            let (lv, rv) = (variant_in(&left, schema), variant_in(&right, schema));
            let (left, right) = match (lv, rv) {
                (false, false) => {
                    return Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
                        left,
                        op,
                        right,
                    })));
                }
                (true, true) => {
                    if !matches!(
                        op,
                        Operator::Eq
                            | Operator::NotEq
                            | Operator::IsDistinctFrom
                            | Operator::IsNotDistinctFrom
                    ) {
                        return Err(no_order());
                    }
                    (key(*left), key(*right))
                }
                (true, false) if is_null(&right, schema) => (*left, *right),
                (false, true) if is_null(&left, schema) => (*left, *right),
                (true, false) => match field_of(&right, schema) {
                    Some(f) => (cast_to(*left, &f), *right),
                    None => (*left, *right),
                },
                (false, true) => match field_of(&left, schema) {
                    Some(f) => (*left, cast_to(*right, &f)),
                    None => (*left, *right),
                },
            };
            Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(left),
                op,
                Box::new(right),
            ))))
        }
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) if variant_in(&expr, schema) => {
            let items: Vec<bool> = list.iter().map(|e| variant_in(e, schema)).collect();
            let (expr, list) = if items.iter().all(|v| *v) {
                (key(*expr), list.into_iter().map(key).collect())
            } else if let Some(f) = list
                .iter()
                .zip(&items)
                .find(|(e, v)| !**v && !is_null(e, schema))
                .and_then(|(e, _)| field_of(e, schema))
            {
                let list = list
                    .into_iter()
                    .zip(items)
                    .map(|(e, v)| if v { cast_to(e, &f) } else { e })
                    .collect();
                (cast_to(*expr, &f), list)
            } else {
                return Ok(Transformed::no(Expr::InList(InList {
                    expr,
                    list,
                    negated,
                })));
            };
            Ok(Transformed::yes(Expr::InList(InList::new(
                Box::new(expr),
                list,
                negated,
            ))))
        }
        other => Ok(Transformed::no(other)),
    }
}

fn no_order() -> datafusion::error::DataFusionError {
    lakespace(
        LakeSpaceError::new(
            ErrorCode::TypeMismatch,
            "VARIANT values are not ordered against each other",
        )
        .with_hint("cast both sides to one type, such as v:qty::NUMBER < w:qty::NUMBER"),
    )
}

/// Keys the variant groups, distinct rows, distinct aggregate arguments,
/// join keys and sort keys of `plan`; each keeps its output name.
pub(crate) fn key_plan(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| match node {
        LogicalPlan::Aggregate(a) => {
            let schema = a.input.schema().clone();
            let mut changed = false;
            let group = a
                .group_expr
                .into_iter()
                .map(|e| {
                    if variant_in(&e, &schema) {
                        changed = true;
                        let (q, name) = e.qualified_name();
                        key(e).alias_qualified(q, name)
                    } else {
                        e
                    }
                })
                .collect();
            let aggr = a
                .aggr_expr
                .into_iter()
                .map(|e| distinct_args(e, &schema, &mut changed))
                .collect();
            let plan = LogicalPlan::Aggregate(Aggregate::try_new(a.input, group, aggr)?);
            Ok(if changed {
                Transformed::yes(plan)
            } else {
                Transformed::no(plan)
            })
        }
        LogicalPlan::Distinct(Distinct::All(input))
            if input.schema().fields().iter().any(|f| is_variant(f)) =>
        {
            let exprs = input
                .schema()
                .iter()
                .map(|(q, f)| {
                    let c = Expr::Column(Column::new(q.cloned(), f.name()));
                    if is_variant(f) {
                        key(c).alias_qualified(q.cloned(), f.name())
                    } else {
                        c
                    }
                })
                .collect();
            let keyed = LogicalPlan::Projection(Projection::try_new(exprs, input)?);
            Ok(Transformed::yes(LogicalPlan::Distinct(Distinct::All(
                Arc::new(keyed),
            ))))
        }
        LogicalPlan::Sort(s) if s.expr.iter().any(|e| variant_in(&e.expr, s.input.schema())) => {
            let schema = s.input.schema().clone();
            let mut sorts = vec![];
            for e in s.expr {
                if !variant_in(&e.expr, &schema) {
                    sorts.push(e);
                    continue;
                }
                let number = Arc::new(Field::new("", DataType::Float64, true));
                let text = super::variant::to_json(e.expr.clone());
                for by in [
                    VARIANT_RANK.call(vec![e.expr.clone()]),
                    variant_cast(number, true).call(vec![e.expr.clone()]),
                    text,
                ] {
                    sorts.push(SortExpr::new(by, e.asc, e.nulls_first));
                }
            }
            Ok(Transformed::yes(LogicalPlan::Sort(Sort {
                expr: sorts,
                input: s.input,
                fetch: s.fetch,
            })))
        }
        LogicalPlan::Join(mut j)
            if j.on.iter().any(|(l, r)| {
                variant_in(l, j.left.schema()) || variant_in(r, j.right.schema())
            }) =>
        {
            let (ls, rs) = (j.left.schema().clone(), j.right.schema().clone());
            j.on =
                j.on.into_iter()
                    .map(|(l, r)| match (variant_in(&l, &ls), variant_in(&r, &rs)) {
                        (true, true) => (key(l), key(r)),
                        (true, false) => match field_of(&r, &rs) {
                            Some(f) => (cast_to(l, &f), r),
                            None => (l, r),
                        },
                        (false, true) => match field_of(&l, &ls) {
                            Some(f) => (l, cast_to(r, &f)),
                            None => (l, r),
                        },
                        (false, false) => (l, r),
                    })
                    .collect();
            Ok(Transformed::yes(LogicalPlan::Join(j)))
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|t| t.data)
}

/// An aggregate over `DISTINCT` variants counts canonical values; its
/// output keeps the name the plan above reads.
fn distinct_args(e: Expr, schema: &DFSchema, changed: &mut bool) -> Expr {
    let (q, name) = e.qualified_name();
    let inner = match &e {
        Expr::Alias(a) => a.expr.as_ref(),
        other => other,
    };
    let Expr::AggregateFunction(AggregateFunction { func, params }) = inner else {
        return e;
    };
    if !params.distinct || !params.args.iter().any(|a| variant_in(a, schema)) {
        return e;
    }
    *changed = true;
    let mut params = params.clone();
    params.args = params
        .args
        .into_iter()
        .map(|a| if variant_in(&a, schema) { key(a) } else { a })
        .collect();
    Expr::AggregateFunction(AggregateFunction {
        func: func.clone(),
        params,
    })
    .alias_qualified(q, name)
}
