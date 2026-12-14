//! Snowflake's aggregate and window functions that DataFusion does not have
//! (batch 5 of the Snowflake function backlog). The others lower to
//! DataFusion's aggregates and windows (`plan/functions.rs`).
//!
//! Aggregates (each also a window function over a partition):
//! - `MODE(x)`: the most frequent non-`NULL` value; of tied values the
//!   smallest (Snowflake returns any one).
//! - `SKEW(x)` and `KURTOSIS(x)`: sample skewness and excess kurtosis with
//!   Snowflake's formulas, from central moments merged without cancellation
//!   (Pébay, 2008). `NULL` below 3 (4) values or with no spread.
//! - `APPROX_TOP_K(x [, k [, counters]])`: a `VARIANT` array of
//!   `[value, count]` pairs, most frequent first (ties by value). Counts are
//!   exact while the distinct values fit in `counters`; past that the
//!   rarest are dropped, so the result is an estimate.
//! - `ARRAY_UNIQUE_AGG(x)`: the distinct non-`NULL` values, sorted; an empty
//!   array when there are none. `ARRAY_UNION_AGG(array)`: each value as
//!   often as it appears in the one array holding it most often (Snowflake's
//!   multiset union), sorted; `NULL` arrays and elements are skipped.
//!
//! Window functions (`ORDER BY` required, no frame):
//! - `CONDITIONAL_CHANGE_EVENT(x)`: from 0, plus one on each row whose value
//!   differs from the row before; a `NULL` on either side is no change.
//! - `INTERPOLATE_FFILL(x)` and `INTERPOLATE_BFILL(x)`: a `NULL` takes the
//!   previous (next) non-`NULL` value; `NULL` when there is none.
//! - `INTERPOLATE_LINEAR(x, key)`: a `NULL` between two values is
//!   interpolated linearly in the `ORDER BY` key (a number, date or
//!   timestamp, passed as the second argument by the lowering); `DOUBLE`.
//!
//! Errors never quote the value that failed.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array, ListArray, UInt32Array};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{Result as DfResult, ScalarValue};
use datafusion::logical_expr::function::{
    AccumulatorArgs, PartitionEvaluatorArgs, StateFieldsArgs, WindowUDFFieldArgs,
};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, PartitionEvaluator, Signature, Volatility,
    WindowUDF, WindowUDFImpl,
};
use parquet_variant::VariantBuilderExt;
use parquet_variant_compute::{VariantArray, VariantArrayBuilder, cast_to_variant};

use crate::error::{ErrorCode, LakeSpaceError};

use super::semantics::lakespace;
use super::types::variant_field;

/// The aggregate functions this module registers on a LakeSpace session.
pub(crate) fn udafs() -> Vec<AggregateUDF> {
    [
        Agg::Mode,
        Agg::Skew,
        Agg::Kurtosis,
        Agg::ApproxTopK,
        Agg::Unique,
        Agg::Union,
    ]
    .into_iter()
    .map(|kind| {
        AggregateUDF::new_from_impl(Aggregate {
            kind,
            signature: Signature::variadic_any(Volatility::Immutable),
        })
    })
    .collect()
}

/// The window functions this module registers on a LakeSpace session.
pub(crate) fn udwfs() -> Vec<WindowUDF> {
    [Win::ChangeEvent, Win::Ffill, Win::Bfill, Win::Linear]
        .into_iter()
        .map(|kind| {
            WindowUDF::new_from_impl(Window {
                kind,
                signature: Signature::variadic_any(Volatility::Immutable),
            })
        })
        .collect()
}

fn fail(code: ErrorCode, message: impl Into<String>) -> datafusion::error::DataFusionError {
    lakespace(LakeSpaceError::new(code, message))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Agg {
    Mode,
    Skew,
    Kurtosis,
    ApproxTopK,
    Unique,
    Union,
}

impl Agg {
    fn name(self) -> &'static str {
        match self {
            Agg::Mode => "mode",
            Agg::Skew => "skew",
            Agg::Kurtosis => "kurtosis",
            Agg::ApproxTopK => "approx_top_k",
            Agg::Unique => "array_unique_agg",
            Agg::Union => "array_union_agg",
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Aggregate {
    kind: Agg,
    signature: Signature,
}

fn list_of(t: &DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", t.clone(), true)))
}

impl Aggregate {
    /// The type the counted values have.
    fn element(&self, input: &DataType) -> DataType {
        match (self.kind, input) {
            (Agg::Union, DataType::List(f) | DataType::LargeList(f)) => f.data_type().clone(),
            _ => input.clone(),
        }
    }

    fn check(&self, fields: &[FieldRef]) -> DfResult<()> {
        let name = self.kind.name();
        let arity: &[usize] = match self.kind {
            Agg::ApproxTopK => &[1, 2, 3],
            _ => &[1],
        };
        if !arity.contains(&fields.len()) {
            return Err(fail(
                ErrorCode::SyntaxError,
                format!("{name} takes {} argument(s)", arity[arity.len() - 1]),
            ));
        }
        let t = fields[0].data_type();
        let ok = match self.kind {
            Agg::Skew | Agg::Kurtosis => t.is_numeric() || t.is_null(),
            Agg::Union => matches!(t, DataType::List(_) | DataType::LargeList(_)),
            _ => true,
        };
        if !ok {
            let what = match self.kind {
                Agg::Skew | Agg::Kurtosis => "a number",
                _ => "an ARRAY",
            };
            return Err(fail(
                ErrorCode::TypeMismatch,
                format!("{name} takes {what}"),
            ));
        }
        if fields[1..]
            .iter()
            .any(|f| !f.data_type().is_integer() && !f.data_type().is_null())
        {
            return Err(fail(
                ErrorCode::TypeMismatch,
                format!("{name} takes integers for k and counters"),
            ));
        }
        Ok(())
    }
}

impl AggregateUDFImpl for Aggregate {
    fn name(&self) -> &str {
        self.kind.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(match self.kind {
            Agg::Mode => arg_types[0].clone(),
            Agg::Skew | Agg::Kurtosis => DataType::Float64,
            Agg::ApproxTopK => variant_field("").data_type().clone(),
            Agg::Unique | Agg::Union => list_of(&self.element(&arg_types[0])),
        })
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> DfResult<FieldRef> {
        self.check(arg_fields)?;
        let name = self.kind.name();
        Ok(Arc::new(match self.kind {
            Agg::Mode => arg_fields[0]
                .as_ref()
                .clone()
                .with_name(name)
                .with_nullable(true),
            Agg::ApproxTopK => variant_field(name),
            _ => {
                let types: Vec<DataType> =
                    arg_fields.iter().map(|f| f.data_type().clone()).collect();
                Field::new(name, self.return_type(&types)?, true)
            }
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DfResult<Vec<FieldRef>> {
        let field =
            |n: &str, t: DataType| Arc::new(Field::new(format!("{}[{n}]", args.name), t, true));
        Ok(match self.kind {
            Agg::Skew | Agg::Kurtosis => ["n", "mean", "m2", "m3", "m4"]
                .iter()
                .map(|n| field(n, DataType::Float64))
                .collect(),
            _ => {
                let element = self.element(args.input_fields[0].data_type());
                vec![
                    field("values", list_of(&element)),
                    field("counts", list_of(&DataType::UInt64)),
                    field("limit", DataType::UInt64),
                    field("k", DataType::UInt64),
                ]
            }
        })
    }

    fn accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        Ok(match self.kind {
            Agg::Skew | Agg::Kurtosis => Box::new(Moments {
                kurtosis: self.kind == Agg::Kurtosis,
                m: [0.0; 5],
            }),
            _ => Box::new(Counts {
                kind: self.kind,
                element: self.element(args.expr_fields[0].data_type()),
                counts: HashMap::new(),
                k: None,
                limit: None,
            }),
        })
    }
}

/// Count, mean and the sums of the 2nd to 4th powers of the deviations.
#[derive(Debug)]
struct Moments {
    kurtosis: bool,
    m: [f64; 5],
}

/// Merges the moments of two sets (Pébay, 2008).
fn merge_moments(a: [f64; 5], b: [f64; 5]) -> [f64; 5] {
    let [na, ma, m2a, m3a, m4a] = a;
    let [nb, mb, m2b, m3b, m4b] = b;
    if nb == 0.0 {
        return a;
    }
    if na == 0.0 {
        return b;
    }
    let n = na + nb;
    let d = mb - ma;
    let (d2, d3, d4) = (d * d, d * d * d, d * d * d * d);
    let m2 = m2a + m2b + d2 * na * nb / n;
    let m3 = m3a + m3b + d3 * na * nb * (na - nb) / (n * n) + 3.0 * d * (na * m2b - nb * m2a) / n;
    let m4 = m4a
        + m4b
        + d4 * na * nb * (na * na - na * nb + nb * nb) / (n * n * n)
        + 6.0 * d2 * (na * na * m2b + nb * nb * m2a) / (n * n)
        + 4.0 * d * (na * m3b - nb * m3a) / n;
    [n, ma + d * nb / n, m2, m3, m4]
}

impl Accumulator for Moments {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        let x = cast(&values[0], &DataType::Float64)?;
        for x in x.as_primitive::<Float64Type>().iter().flatten() {
            self.m = merge_moments(self.m, [1.0, x, 0.0, 0.0, 0.0]);
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        let cols: Vec<_> = states
            .iter()
            .map(|s| s.as_primitive::<Float64Type>().clone())
            .collect();
        for i in 0..cols[0].len() {
            if cols[0].is_null(i) {
                continue;
            }
            let other = [0, 1, 2, 3, 4].map(|c| cols[c].value(i));
            self.m = merge_moments(self.m, other);
        }
        Ok(())
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        Ok(self
            .m
            .iter()
            .map(|v| ScalarValue::Float64(Some(*v)))
            .collect())
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        let [n, _, m2, m3, m4] = self.m;
        let needed = if self.kurtosis { 4.0 } else { 3.0 };
        let k2 = m2 / (n - 1.0);
        if n < needed || k2 <= 0.0 || !k2.is_finite() {
            return Ok(ScalarValue::Float64(None));
        }
        let value = if self.kurtosis {
            n * (n + 1.0) / ((n - 1.0) * (n - 2.0) * (n - 3.0)) * m4 / (k2 * k2)
                - 3.0 * (n - 1.0) * (n - 1.0) / ((n - 2.0) * (n - 3.0))
        } else {
            n * n / ((n - 1.0) * (n - 2.0)) * (m3 / n) / k2.powf(1.5)
        };
        Ok(ScalarValue::Float64(Some(value)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

/// Value counts for MODE, APPROX_TOP_K and the array aggregates.
#[derive(Debug)]
struct Counts {
    kind: Agg,
    element: DataType,
    counts: HashMap<ScalarValue, u64>,
    k: Option<u64>,
    limit: Option<u64>,
}

const TOP_K_MAX: i64 = 100_000;

impl Counts {
    fn add(&mut self, value: ScalarValue, n: u64) {
        let slot = self.counts.entry(value).or_insert(0);
        if self.kind == Agg::Union {
            *slot = (*slot).max(n);
        } else {
            *slot += n;
        }
    }

    /// The entries by count, most frequent first, ties by value.
    fn ranked(&self) -> Vec<(&ScalarValue, u64)> {
        let mut out: Vec<_> = self.counts.iter().map(|(v, c)| (v, *c)).collect();
        out.sort_by(|a, b| {
            b.1.cmp(&a.1)
                .then_with(|| a.0.partial_cmp(b.0).unwrap_or(std::cmp::Ordering::Equal))
        });
        out
    }

    /// Keeps APPROX_TOP_K's counters bounded.
    fn trim(&mut self) {
        let Some(limit) = self.limit else { return };
        if self.kind == Agg::ApproxTopK && self.counts.len() as u64 > 2 * limit {
            let keep: Vec<(ScalarValue, u64)> = self
                .ranked()
                .into_iter()
                .take(limit as usize)
                .map(|(v, c)| (v.clone(), c))
                .collect();
            self.counts = keep.into_iter().collect();
        }
    }

    fn sorted_values(&self) -> Vec<&ScalarValue> {
        let mut values: Vec<_> = self.counts.keys().collect();
        values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        values
    }

    fn read_k(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        if self.kind != Agg::ApproxTopK || self.k.is_some() {
            return Ok(());
        }
        let first = |i: usize| -> DfResult<Option<i64>> {
            let Some(a) = values.get(i) else {
                return Ok(None);
            };
            let a = cast(a, &DataType::Int64)?;
            Ok(a.as_primitive::<arrow::datatypes::Int64Type>()
                .iter()
                .flatten()
                .next())
        };
        let k = first(1)?.unwrap_or(1);
        if !(1..=TOP_K_MAX).contains(&k) {
            return Err(fail(
                ErrorCode::InvalidProperty,
                "approx_top_k takes k from 1 to 100000",
            ));
        }
        let counters = first(2)?.unwrap_or((10 * k).clamp(1000, TOP_K_MAX));
        if !(k..=TOP_K_MAX).contains(&counters) {
            return Err(fail(
                ErrorCode::InvalidProperty,
                "approx_top_k takes counters from k to 100000",
            ));
        }
        self.k = Some(k as u64);
        self.limit = Some(counters as u64);
        Ok(())
    }
}

impl Accumulator for Counts {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        self.read_k(values)?;
        let input = &values[0];
        if self.kind == Agg::Union {
            let lists = cast(input, &list_of(&self.element))?;
            for list in lists.as_list::<i32>().iter().flatten() {
                let mut local: HashMap<ScalarValue, u64> = HashMap::new();
                for i in 0..list.len() {
                    if !list.is_null(i) {
                        *local
                            .entry(ScalarValue::try_from_array(&list, i)?)
                            .or_insert(0) += 1;
                    }
                }
                for (v, n) in local {
                    self.add(v, n);
                }
            }
        } else {
            for i in 0..input.len() {
                if !input.is_null(i) {
                    self.add(ScalarValue::try_from_array(input, i)?, 1);
                }
            }
        }
        self.trim();
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        let (values, counts) = (states[0].as_list::<i32>(), states[1].as_list::<i32>());
        let limits = cast(&states[2], &DataType::Int64)?;
        let ks = cast(&states[3], &DataType::Int64)?;
        let (limits, ks) = (
            limits.as_primitive::<arrow::datatypes::Int64Type>(),
            ks.as_primitive::<arrow::datatypes::Int64Type>(),
        );
        for row in 0..values.len() {
            if values.is_null(row) {
                continue;
            }
            if !ks.is_null(row) && self.k.is_none() {
                self.k = Some(ks.value(row) as u64);
                self.limit = Some(limits.value(row) as u64);
            }
            let (v, c) = (values.value(row), counts.value(row));
            let c = cast(&c, &DataType::UInt64)?;
            let c = c.as_primitive::<arrow::datatypes::UInt64Type>();
            for i in 0..v.len() {
                self.add(ScalarValue::try_from_array(&v, i)?, c.value(i));
            }
        }
        self.trim();
        Ok(())
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        let (values, counts): (Vec<ScalarValue>, Vec<ScalarValue>) = self
            .counts
            .iter()
            .map(|(v, c)| (v.clone(), ScalarValue::UInt64(Some(*c))))
            .unzip();
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list_nullable(&values, &self.element)),
            ScalarValue::List(ScalarValue::new_list_nullable(&counts, &DataType::UInt64)),
            ScalarValue::UInt64(self.limit),
            ScalarValue::UInt64(self.k),
        ])
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        match self.kind {
            Agg::Mode => match self.ranked().first() {
                Some((v, _)) => Ok((*v).clone()),
                None => ScalarValue::try_from(&self.element),
            },
            Agg::Unique => {
                let values: Vec<ScalarValue> = self.sorted_values().into_iter().cloned().collect();
                Ok(ScalarValue::List(ScalarValue::new_list_nullable(
                    &values,
                    &self.element,
                )))
            }
            Agg::Union => {
                let mut values = Vec::new();
                for v in self.sorted_values() {
                    for _ in 0..self.counts[v] {
                        values.push(v.clone());
                    }
                }
                Ok(ScalarValue::List(ScalarValue::new_list_nullable(
                    &values,
                    &self.element,
                )))
            }
            _ => {
                let k = self.k.unwrap_or(1) as usize;
                let top: Vec<(ScalarValue, u64)> = self
                    .ranked()
                    .into_iter()
                    .take(k)
                    .map(|(v, c)| (v.clone(), c))
                    .collect();
                let mut out = VariantArrayBuilder::new(1);
                if top.is_empty() {
                    out.append_null();
                } else {
                    let values = ScalarValue::iter_to_array(top.iter().map(|(v, _)| v.clone()))?;
                    let variants: VariantArray = cast_to_variant(values.as_ref())?;
                    let mut list = out.new_list();
                    for (i, (_, count)) in top.iter().enumerate() {
                        let mut pair = list.new_list();
                        pair.append_value(variants.value(i));
                        pair.append_value(*count as i64);
                        pair.finish();
                    }
                    list.finish();
                }
                let array: ArrayRef = Arc::new(out.build().into_inner());
                ScalarValue::try_from_array(&array, 0)
            }
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .counts
                .keys()
                .map(|k| k.size() + std::mem::size_of::<u64>())
                .sum::<usize>()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Win {
    ChangeEvent,
    Ffill,
    Bfill,
    Linear,
}

impl Win {
    fn name(self) -> &'static str {
        match self {
            Win::ChangeEvent => "conditional_change_event",
            Win::Ffill => "interpolate_ffill",
            Win::Bfill => "interpolate_bfill",
            Win::Linear => "interpolate_linear",
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Window {
    kind: Win,
    signature: Signature,
}

impl WindowUDFImpl for Window {
    fn name(&self) -> &str {
        self.kind.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        _args: PartitionEvaluatorArgs,
    ) -> DfResult<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(Evaluator { kind: self.kind }))
    }

    fn field(&self, args: WindowUDFFieldArgs) -> DfResult<FieldRef> {
        let fields = args.input_fields();
        let name = self.kind.name();
        let arity = if self.kind == Win::Linear { 2 } else { 1 };
        if fields.len() != arity {
            return Err(fail(
                ErrorCode::SyntaxError,
                format!("{name} takes one argument"),
            ));
        }
        let t = match self.kind {
            Win::ChangeEvent => DataType::Int64,
            Win::Linear => {
                let key = fields[1].data_type();
                let key_ok = key.is_numeric()
                    || matches!(
                        key,
                        DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)
                    );
                if !fields[0].data_type().is_numeric() || !key_ok {
                    return Err(fail(
                        ErrorCode::TypeMismatch,
                        format!("{name} takes a number, ordered by a number, date or timestamp"),
                    ));
                }
                DataType::Float64
            }
            _ => {
                return Ok(Arc::new(
                    fields[0]
                        .as_ref()
                        .clone()
                        .with_name(args.name())
                        .with_nullable(true),
                ));
            }
        };
        Ok(Arc::new(Field::new(args.name(), t, true)))
    }
}

#[derive(Debug)]
struct Evaluator {
    kind: Win,
}

/// An ORDER BY key as a number: days for dates, the unit for timestamps.
fn key_numbers(a: &ArrayRef) -> DfResult<Vec<Option<f64>>> {
    let a = match a.data_type() {
        DataType::Date32 => cast(a, &DataType::Int32)?,
        DataType::Date64 | DataType::Timestamp(..) => cast(a, &DataType::Int64)?,
        _ => a.clone(),
    };
    let x = cast(&a, &DataType::Float64)?;
    Ok(x.as_primitive::<Float64Type>().iter().collect())
}

impl PartitionEvaluator for Evaluator {
    fn evaluate_all(&mut self, values: &[ArrayRef], num_rows: usize) -> DfResult<ArrayRef> {
        let x = &values[0];
        Ok(match self.kind {
            Win::ChangeEvent => {
                let mut count = 0i64;
                let mut out = Vec::with_capacity(num_rows);
                for i in 0..num_rows {
                    if i > 0 && !x.is_null(i) && !x.is_null(i - 1) {
                        let (a, b) = (
                            ScalarValue::try_from_array(x, i - 1)?,
                            ScalarValue::try_from_array(x, i)?,
                        );
                        if a != b {
                            count += 1;
                        }
                    }
                    out.push(count);
                }
                Arc::new(Int64Array::from(out))
            }
            Win::Ffill | Win::Bfill => {
                let mut take: Vec<Option<u32>> = vec![None; num_rows];
                let mut last = None;
                let order: Box<dyn Iterator<Item = usize>> = if self.kind == Win::Ffill {
                    Box::new(0..num_rows)
                } else {
                    Box::new((0..num_rows).rev())
                };
                for i in order {
                    if !x.is_null(i) {
                        last = Some(i as u32);
                    }
                    take[i] = last;
                }
                arrow::compute::take(x.as_ref(), &UInt32Array::from(take), None)?
            }
            Win::Linear => {
                let y = cast(x, &DataType::Float64)?;
                let y = y.as_primitive::<Float64Type>();
                let t = key_numbers(&values[1])?;
                let known: Vec<usize> = (0..num_rows)
                    .filter(|&i| !y.is_null(i) && t[i].is_some())
                    .collect();
                let mut out: Vec<Option<f64>> = (0..num_rows)
                    .map(|i| (!y.is_null(i)).then(|| y.value(i)))
                    .collect();
                for pair in known.windows(2) {
                    let (a, b) = (pair[0], pair[1]);
                    let (Some(ta), Some(tb)) = (t[a], t[b]) else {
                        continue;
                    };
                    let (ya, yb) = (y.value(a), y.value(b));
                    for (i, slot) in out.iter_mut().enumerate().take(b).skip(a + 1) {
                        if slot.is_none() {
                            *slot = Some(match t[i] {
                                Some(ti) if tb != ta => ya + (yb - ya) * (ti - ta) / (tb - ta),
                                Some(_) => ya,
                                None => continue,
                            });
                        }
                    }
                }
                Arc::new(arrow::array::Float64Array::from(out))
            }
        })
    }
}

/// A LakeSpace aggregate by name, for the plan codecs.
pub(crate) fn udaf(name: &str) -> Option<Arc<AggregateUDF>> {
    udafs()
        .into_iter()
        .chain(element_wise())
        .find(|f| f.name() == name)
        .map(Arc::new)
}

/// A LakeSpace window function by name, for the plan codecs.
pub(crate) fn udwf(name: &str) -> Option<Arc<WindowUDF>> {
    udwfs().into_iter().find(|f| f.name() == name).map(Arc::new)
}

#[cfg(test)]
mod tests {
    use super::merge_moments;

    #[test]
    fn merged_moments_equal_one_pass() {
        let xs = [1.0, 2.0, 2.0, 2.0, 2.0, 10.0, -3.5];
        let one = xs
            .iter()
            .fold([0.0; 5], |m, &x| merge_moments(m, [1.0, x, 0.0, 0.0, 0.0]));
        let (a, b) = xs.split_at(3);
        let half = |s: &[f64]| {
            s.iter()
                .fold([0.0; 5], |m, &x| merge_moments(m, [1.0, x, 0.0, 0.0, 0.0]))
        };
        let two = merge_moments(half(a), half(b));
        for (x, y) in one.iter().zip(two) {
            assert!((x - y).abs() < 1e-9, "{x} {y}");
        }
    }
}

/// The element-wise aggregates over arrays: `ARRAY_SUM` and `VECTOR_SUM`,
/// `VECTOR_MIN`, `VECTOR_MAX` and `VECTOR_AVG`. `ARRAY_SUM` is registered as
/// `lakespace$array_sum`: DataFusion's `array_sum` is a scalar function.
pub(crate) fn element_wise() -> Vec<AggregateUDF> {
    [Each::Sum, Each::VectorSum, Each::Min, Each::Max, Each::Avg]
        .into_iter()
        .map(|each| {
            AggregateUDF::new_from_impl(ElementWise {
                each,
                signature: Signature::any(1, Volatility::Immutable),
            })
        })
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Each {
    Sum,
    VectorSum,
    Min,
    Max,
    Avg,
}

impl Each {
    fn name(self) -> &'static str {
        match self {
            Each::Sum => "lakespace$array_sum",
            Each::VectorSum => "vector_sum",
            Each::Min => "vector_min",
            Each::Max => "vector_max",
            Each::Avg => "vector_avg",
        }
    }

    fn shown(self) -> &'static str {
        match self {
            Each::Sum => "array_sum",
            other => other.name(),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ElementWise {
    each: Each,
    signature: Signature,
}

impl ElementWise {
    /// The result's element type: `DOUBLE` for an average or a decimal
    /// input, the input's element type otherwise.
    fn item(&self, input: &DataType) -> DfResult<DataType> {
        let name = self.each.shown();
        let elem = match input {
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
                f.data_type().clone()
            }
            DataType::Null => DataType::Float64,
            _ => {
                return Err(fail(
                    ErrorCode::TypeMismatch,
                    format!("{name} takes an ARRAY of numbers"),
                ));
            }
        };
        if !(elem.is_numeric() || elem.is_null()) {
            return Err(fail(
                ErrorCode::TypeMismatch,
                format!("{name} takes an ARRAY of numbers"),
            ));
        }
        Ok(
            if self.each == Each::Avg || !(elem.is_integer() || elem.is_floating()) {
                DataType::Float64
            } else {
                elem
            },
        )
    }
}

impl AggregateUDFImpl for ElementWise {
    fn name(&self) -> &str {
        self.each.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(list_of(&self.item(&arg_types[0])?))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DfResult<Vec<FieldRef>> {
        let field =
            |n: &str, t: DataType| Arc::new(Field::new(format!("{}[{n}]", args.name), t, true));
        Ok(vec![
            field("values", list_of(&DataType::Float64)),
            field("counts", list_of(&DataType::UInt64)),
        ])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        Ok(Box::new(Positions {
            each: self.each,
            item: self.item(args.expr_fields[0].data_type())?,
            values: None,
            counts: vec![],
        }))
    }
}

/// Per position: the running sum, minimum or maximum, and how many values.
#[derive(Debug)]
struct Positions {
    each: Each,
    item: DataType,
    values: Option<Vec<Option<f64>>>,
    counts: Vec<u64>,
}

impl Positions {
    fn add(&mut self, xs: &[Option<f64>], ns: &[u64]) -> DfResult<()> {
        let values = match &mut self.values {
            Some(v) => v,
            None => {
                self.values = Some(vec![None; xs.len()]);
                self.counts = vec![0; xs.len()];
                self.values.as_mut().expect("just set")
            }
        };
        if values.len() != xs.len() {
            return Err(fail(
                ErrorCode::InvalidProperty,
                format!("{} takes arrays of the same length", self.each.shown()),
            ));
        }
        for (i, x) in xs.iter().enumerate() {
            let Some(x) = x else { continue };
            values[i] = Some(match (values[i], self.each) {
                (None, _) => *x,
                (Some(v), Each::Min) => v.min(*x),
                (Some(v), Each::Max) => v.max(*x),
                (Some(v), _) => v + x,
            });
            self.counts[i] += ns[i];
        }
        Ok(())
    }
}

impl Accumulator for Positions {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        let lists = cast(&values[0], &list_of(&DataType::Float64))?;
        for list in lists.as_list::<i32>().iter().flatten() {
            let xs: Vec<Option<f64>> = list.as_primitive::<Float64Type>().iter().collect();
            let ones: Vec<u64> = xs.iter().map(|x| u64::from(x.is_some())).collect();
            self.add(&xs, &ones)?;
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        let (values, counts) = (states[0].as_list::<i32>(), states[1].as_list::<i32>());
        for r in 0..values.len() {
            if values.is_null(r) {
                continue;
            }
            let xs: Vec<Option<f64>> = values
                .value(r)
                .as_primitive::<Float64Type>()
                .iter()
                .collect();
            let ns: Vec<u64> = counts
                .value(r)
                .as_primitive::<arrow::datatypes::UInt64Type>()
                .iter()
                .map(|n| n.unwrap_or(0))
                .collect();
            self.add(&xs, &ns)?;
        }
        Ok(())
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        let Some(values) = &self.values else {
            return Ok(vec![
                ScalarValue::try_from(list_of(&DataType::Float64))?,
                ScalarValue::try_from(list_of(&DataType::UInt64))?,
            ]);
        };
        let xs: Vec<ScalarValue> = values.iter().map(|x| ScalarValue::Float64(*x)).collect();
        let ns: Vec<ScalarValue> = self
            .counts
            .iter()
            .map(|n| ScalarValue::UInt64(Some(*n)))
            .collect();
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list_nullable(&xs, &DataType::Float64)),
            ScalarValue::List(ScalarValue::new_list_nullable(&ns, &DataType::UInt64)),
        ])
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        let Some(values) = &self.values else {
            return ScalarValue::try_from(list_of(&self.item));
        };
        let xs: Vec<Option<f64>> = values
            .iter()
            .zip(&self.counts)
            .map(|(x, n)| match self.each {
                Each::Avg => x.map(|s| s / *n as f64),
                _ => *x,
            })
            .collect();
        let floats: ArrayRef = Arc::new(arrow::array::Float64Array::from(xs));
        let typed = cast(&floats, &self.item)?;
        if typed.null_count() != floats.null_count() {
            return Err(fail(
                ErrorCode::NumericOutOfRange,
                format!(
                    "{} has a result that does not fit {}",
                    self.each.shown(),
                    self.item
                ),
            ));
        }
        Ok(ScalarValue::List(Arc::new(ListArray::new(
            Arc::new(Field::new("item", self.item.clone(), true)),
            arrow::buffer::OffsetBuffer::from_lengths([typed.len()]),
            typed,
            None,
        ))))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.values.as_ref().map_or(0, |v| v.len() * 16)
            + self.counts.len() * 8
    }
}
