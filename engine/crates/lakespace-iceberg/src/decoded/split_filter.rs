//! A row filter evaluated one conjunct at a time on the chunks as the cache
//! keeps them ([`super::compact`]).
//!
//! The whole conjunction used to be evaluated on widened columns: a TPC-H
//! discount kept in one byte a row was first copied into a sixteen-byte
//! decimal per row, then compared. Here the filter is split at its `AND`s:
//!
//! - A comparison of a kept integer column (an integer, or a decimal of at
//!   most 18 digits kept as its unscaled value) with a literal compares at
//!   the kept width, the literal brought into the column's unscaled domain.
//!   A literal outside the kept type's range answers every row at once.
//! - A comparison of two columns kept with the same type compares them as
//!   they are kept.
//! - Any conjunct of one dictionary-kept string column is evaluated once
//!   per distinct value and looked up by each row's key.
//! - Every other conjunct is evaluated last, on its columns widened, and
//!   only on the rows the others kept when they kept few.
//!
//! A row is kept only when every conjunct is true for it: a null answer
//! drops the row, as a filter does. Each conjunct is the same deterministic
//! expression the whole filter is, so splitting it never changes which rows
//! are kept.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Datum, PrimitiveArray, RecordBatch, RecordBatchOptions,
    Scalar, UInt32Array, new_null_array,
};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::kernels::cmp;
use datafusion::arrow::compute::{cast, concat, filter as filter_array, take};
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Field, Int8Type, Int16Type, Int32Type, Int64Type, Schema,
    SchemaRef, UInt32Type,
};
use datafusion::common::ScalarValue;
use datafusion::error::Result;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::utils::{collect_columns, split_conjunction};

use super::widen;

/// When the conjuncts evaluated first keep at most this share of the rows,
/// the rest are evaluated on those rows alone.
const NARROW_REST: f64 = 0.25;

/// A filter over `keys`: the columns it reads, kept in output positions
/// `columns` of the arrays it is evaluated on.
pub(super) struct Split<'a> {
    pub keys: &'a SchemaRef,
    pub columns: &'a [usize],
}

impl Split<'_> {
    /// Which of `rows` rows of `arrays` the filter `current` keeps, nulls
    /// already dropped; `None` when the filter does not split into anything
    /// cheaper than evaluating it whole.
    pub(super) fn keep(
        &self,
        current: &Arc<dyn PhysicalExpr>,
        arrays: &[ArrayRef],
        rows: usize,
    ) -> Result<Option<BooleanArray>> {
        let conjuncts = split_conjunction(current);
        let mut answered: Vec<BooleanArray> = Vec::new();
        let mut rest: Vec<&Arc<dyn PhysicalExpr>> = Vec::new();
        for conjunct in &conjuncts {
            match self.cheap(conjunct, arrays, rows)? {
                Some(keep) if keep.len() == rows => answered.push(keep),
                _ => rest.push(conjunct),
            }
        }
        if answered.is_empty() {
            return Ok(None);
        }
        let mut keep = answered
            .iter()
            .map(|k| k.values().clone())
            .reduce(|a, b| &a & &b)
            .unwrap_or_else(|| BooleanBuffer::new_set(rows));
        if rest.is_empty() {
            return Ok(Some(BooleanArray::new(keep, None)));
        }
        let kept = keep.count_set_bits();
        if kept == 0 {
            return Ok(Some(BooleanArray::new(keep, None)));
        }
        let narrow = (kept as f64) <= NARROW_REST * rows as f64;
        let survivors = BooleanArray::new(keep.clone(), None);
        for conjunct in rest {
            let partial = if narrow {
                // Evaluated on the kept rows only, then put back in place.
                let on_kept = self.widened(conjunct, arrays, kept, Some(&survivors))?;
                let mut bits = on_kept.values().iter();
                let placed: BooleanBuffer = keep
                    .iter()
                    .map(|k| k && bits.next().unwrap_or(false))
                    .collect();
                placed
            } else {
                self.widened(conjunct, arrays, rows, None)?.values().clone()
            };
            keep = &keep & &partial;
        }
        Ok(Some(BooleanArray::new(keep, None)))
    }

    /// `conjunct` evaluated on its columns widened, over the rows `on`
    /// keeps (every row without it), nulls dropped.
    fn widened(
        &self,
        conjunct: &Arc<dyn PhysicalExpr>,
        arrays: &[ArrayRef],
        rows: usize,
        on: Option<&BooleanArray>,
    ) -> Result<BooleanArray> {
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut columns = Vec::with_capacity(self.columns.len());
        let reads: Vec<usize> = collect_columns(conjunct)
            .iter()
            .map(|c| c.index())
            .collect();
        for (k, field) in self.keys.fields().iter().enumerate() {
            let array = if reads.contains(&k) {
                let kept = match on {
                    Some(on) => filter_array(arrays[self.columns[k]].as_ref(), on)?,
                    None => arrays[self.columns[k]].clone(),
                };
                widen(kept, field.data_type())?
            } else {
                // Not read by this conjunct: a placeholder of the right type.
                new_null_array(field.data_type(), rows)
            };
            fields.push(Field::new(field.name(), field.data_type().clone(), true));
            columns.push(array);
        }
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?;
        let answer = conjunct.evaluate(&batch)?.into_array(rows)?;
        let answer = answer.as_boolean_opt().ok_or_else(|| {
            datafusion::error::DataFusionError::Internal(format!(
                "a row filter conjunct returned {} instead of booleans",
                answer.data_type()
            ))
        })?;
        Ok(definite(answer))
    }

    /// `conjunct` answered on the kept chunks without widening them, nulls
    /// dropped; `None` when it has no such form.
    fn cheap(
        &self,
        conjunct: &Arc<dyn PhysicalExpr>,
        arrays: &[ArrayRef],
        rows: usize,
    ) -> Result<Option<BooleanArray>> {
        if let Some(keep) = self.on_dictionary(conjunct, arrays, rows) {
            return Ok(Some(keep));
        }
        let Some(binary) = conjunct.downcast_ref::<BinaryExpr>() else {
            return Ok(None);
        };
        // `a AND b` and `a OR b` of cheap parts (a TPC-H Q19 OR of ranges):
        // their answers combined bit by bit. Nulls are already false, which
        // is the same for keeping a row: an unknown OR false keeps nothing,
        // an unknown OR true keeps the row either way.
        if matches!(binary.op(), Operator::And | Operator::Or) {
            let Some(left) = self.cheap(binary.left(), arrays, rows)? else {
                return Ok(None);
            };
            let Some(right) = self.cheap(binary.right(), arrays, rows)? else {
                return Ok(None);
            };
            let values = if binary.op() == &Operator::And {
                left.values() & right.values()
            } else {
                left.values() | right.values()
            };
            return Ok(Some(BooleanArray::new(values, None)));
        }
        let Some(op) = Comparison::of(binary.op()) else {
            return Ok(None);
        };
        let (left, right) = (binary.left(), binary.right());
        match (
            left.downcast_ref::<Column>(),
            right.downcast_ref::<Column>(),
            left.downcast_ref::<Literal>(),
            right.downcast_ref::<Literal>(),
        ) {
            (Some(c), None, None, Some(l)) => self.column_literal(c, op, l.value(), arrays),
            (None, Some(c), Some(l), None) => self.column_literal(c, op.flip(), l.value(), arrays),
            (Some(a), Some(b), None, None) => self.two_columns(a, op, b, arrays),
            _ => Ok(None),
        }
    }

    /// A conjunct of one dictionary-kept string column, evaluated once per
    /// distinct value (and once on a null) and looked up by each row's key.
    fn on_dictionary(
        &self,
        conjunct: &Arc<dyn PhysicalExpr>,
        arrays: &[ArrayRef],
        rows: usize,
    ) -> Option<BooleanArray> {
        let reads = collect_columns(conjunct);
        let [column] = reads.iter().collect::<Vec<_>>()[..] else {
            return None;
        };
        let k = column.index();
        let array = arrays.get(*self.columns.get(k)?)?;
        let dict = array.as_any_dictionary_opt()?;
        let field = self.keys.field(k);
        if dict.values().data_type() != field.data_type() {
            return None;
        }
        let distinct = dict.values().len();
        let values = concat(&[
            dict.values().as_ref(),
            new_null_array(dict.values().data_type(), 1).as_ref(),
        ])
        .ok()?;
        // The conjunct reads only column `k`: the others are placeholders.
        let columns: Vec<ArrayRef> = self
            .keys
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| {
                if i == k {
                    values.clone()
                } else {
                    new_null_array(f.data_type(), distinct + 1)
                }
            })
            .collect();
        let fields: Vec<Field> = self
            .keys
            .fields()
            .iter()
            .map(|f| Field::new(f.name(), f.data_type().clone(), true))
            .collect();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).ok()?;
        let per_value = conjunct
            .evaluate(&batch)
            .ok()?
            .into_array(distinct + 1)
            .ok()?;
        let per_value = definite(per_value.as_boolean_opt()?);
        let keys = cast(dict.keys(), &DataType::UInt32).ok()?;
        let keys = keys.as_primitive::<UInt32Type>();
        let at: UInt32Array = keys
            .iter()
            .map(|key| Some(key.unwrap_or(distinct as u32)))
            .collect();
        let keep = take(&per_value, &at, None).ok()?;
        (keep.len() == rows).then(|| definite(keep.as_boolean()))
    }

    /// `column op literal` at the column's kept width.
    fn column_literal(
        &self,
        column: &Column,
        op: Comparison,
        literal: &ScalarValue,
        arrays: &[ArrayRef],
    ) -> Result<Option<BooleanArray>> {
        let k = column.index();
        let (Some(&at), Some(field)) = (self.columns.get(k), self.keys.fields().get(k)) else {
            return Ok(None);
        };
        let kept = &arrays[at];
        let output = field.data_type();
        if literal.is_null() {
            // A comparison with null is never true.
            return Ok(Some(BooleanArray::new(
                BooleanBuffer::new_unset(kept.len()),
                None,
            )));
        }
        if kept.data_type() == output && output.is_primitive() {
            // Kept as the scan reads it (a date, a float): compare directly.
            if &literal.data_type() != output {
                return Ok(None);
            }
            return op.apply(kept, &literal.to_scalar()?).map(Some);
        }
        if !kept.data_type().is_integer() {
            return Ok(None);
        }
        let Some(value) = unscaled(literal, output) else {
            return Ok(None);
        };
        match kept.data_type() {
            DataType::Int8 => op.narrow::<Int8Type>(kept, value),
            DataType::Int16 => op.narrow::<Int16Type>(kept, value),
            DataType::Int32 => op.narrow::<Int32Type>(kept, value),
            DataType::Int64 => op.narrow::<Int64Type>(kept, value),
            _ => Ok(None),
        }
    }

    /// `a op b` for two columns the scan reads with the same type, compared
    /// as kept (both brought to the wider kept integer type when they differ).
    fn two_columns(
        &self,
        a: &Column,
        op: Comparison,
        b: &Column,
        arrays: &[ArrayRef],
    ) -> Result<Option<BooleanArray>> {
        let (Some(&ia), Some(&ib)) = (self.columns.get(a.index()), self.columns.get(b.index()))
        else {
            return Ok(None);
        };
        if self.keys.field(a.index()).data_type() != self.keys.field(b.index()).data_type() {
            return Ok(None);
        }
        let (left, right) = (&arrays[ia], &arrays[ib]);
        if left.data_type() == right.data_type() && left.data_type().is_primitive() {
            return op.apply(left, right).map(Some);
        }
        if !(left.data_type().is_integer() && right.data_type().is_integer()) {
            return Ok(None);
        }
        let wider = [left.data_type(), right.data_type()]
            .into_iter()
            .max_by_key(|t| t.primitive_width().unwrap_or(8))
            .cloned()
            .unwrap_or(DataType::Int64);
        let (left, right) = (cast(left, &wider)?, cast(right, &wider)?);
        op.apply(&left, &right).map(Some)
    }
}

/// `literal` as an unscaled value of a column the scan reads as `output`
/// (an integer, or a decimal kept as its unscaled value); `None` when it is
/// not one exactly.
fn unscaled(literal: &ScalarValue, output: &DataType) -> Option<i128> {
    match (literal, output) {
        (ScalarValue::Decimal128(Some(v), _, ls), DataType::Decimal128(p, s)) if *p <= 18 => {
            let (ls, s) = (i32::from(*ls), i32::from(*s));
            if ls == s {
                Some(*v)
            } else if ls < s {
                v.checked_mul(10i128.checked_pow(u32::try_from(s - ls).ok()?)?)
            } else {
                let unit = 10i128.checked_pow(u32::try_from(ls - s).ok()?)?;
                // A literal finer than the column's scale is not one of its
                // values: left to the widened comparison.
                (v % unit == 0).then(|| v / unit)
            }
        }
        (ScalarValue::Int8(Some(v)), t) if t.is_integer() && literal.data_type() == *t => {
            Some(i128::from(*v))
        }
        (ScalarValue::Int16(Some(v)), t) if t.is_integer() && literal.data_type() == *t => {
            Some(i128::from(*v))
        }
        (ScalarValue::Int32(Some(v)), t) if t.is_integer() && literal.data_type() == *t => {
            Some(i128::from(*v))
        }
        (ScalarValue::Int64(Some(v)), t) if t.is_integer() && literal.data_type() == *t => {
            Some(i128::from(*v))
        }
        _ => None,
    }
}

/// `answer` with every null as false: a filter drops a row it cannot decide.
fn definite(answer: &BooleanArray) -> BooleanArray {
    match answer.nulls() {
        Some(nulls) => BooleanArray::new(answer.values() & nulls.inner(), None),
        None => BooleanArray::new(answer.values().clone(), None),
    }
}

/// The six comparisons a filter splits into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Comparison {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl Comparison {
    fn of(op: &Operator) -> Option<Self> {
        Some(match op {
            Operator::Eq => Comparison::Eq,
            Operator::NotEq => Comparison::NotEq,
            Operator::Lt => Comparison::Lt,
            Operator::LtEq => Comparison::LtEq,
            Operator::Gt => Comparison::Gt,
            Operator::GtEq => Comparison::GtEq,
            _ => return None,
        })
    }

    /// The same comparison with its sides swapped.
    fn flip(self) -> Self {
        match self {
            Comparison::Lt => Comparison::Gt,
            Comparison::LtEq => Comparison::GtEq,
            Comparison::Gt => Comparison::Lt,
            Comparison::GtEq => Comparison::LtEq,
            same => same,
        }
    }

    fn apply(self, left: &dyn Datum, right: &dyn Datum) -> Result<BooleanArray> {
        let answer = match self {
            Comparison::Eq => cmp::eq(left, right)?,
            Comparison::NotEq => cmp::neq(left, right)?,
            Comparison::Lt => cmp::lt(left, right)?,
            Comparison::LtEq => cmp::lt_eq(left, right)?,
            Comparison::Gt => cmp::gt(left, right)?,
            Comparison::GtEq => cmp::gt_eq(left, right)?,
        };
        Ok(definite(&answer))
    }

    /// `kept op value`, `kept` an integer chunk of type `T`: at that width
    /// when `value` fits it, else the same answer for every non-null row.
    fn narrow<T>(self, kept: &ArrayRef, value: i128) -> Result<Option<BooleanArray>>
    where
        T: ArrowPrimitiveType,
        T::Native: TryFrom<i128>,
    {
        if let Ok(native) = T::Native::try_from(value) {
            let scalar = Scalar::new(PrimitiveArray::<T>::new(vec![native].into(), None));
            return self.apply(kept, &scalar).map(Some);
        }
        // Above every value the type holds when it is positive, below when
        // it is negative.
        let above = value > 0;
        let every = match self {
            Comparison::Eq => false,
            Comparison::NotEq => true,
            Comparison::Lt | Comparison::LtEq => above,
            Comparison::Gt | Comparison::GtEq => !above,
        };
        let values = if every {
            match kept.nulls() {
                Some(nulls) => nulls.inner().clone(),
                None => BooleanBuffer::new_set(kept.len()),
            }
        } else {
            BooleanBuffer::new_unset(kept.len())
        };
        Ok(Some(BooleanArray::new(values, None)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Date32Array, Decimal128Array, Int8Array, StringArray};
    use datafusion::physical_expr::expressions::{BinaryExpr, col, lit};

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("discount", DataType::Decimal128(15, 2), true),
            Field::new("ship", DataType::Date32, true),
            Field::new("receipt", DataType::Date32, true),
            Field::new("mode", DataType::Utf8, true),
        ]))
    }

    fn and(a: Arc<dyn PhysicalExpr>, b: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(a, Operator::And, b))
    }

    fn cmp_expr(
        a: Arc<dyn PhysicalExpr>,
        op: Operator,
        b: Arc<dyn PhysicalExpr>,
    ) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(a, op, b))
    }

    /// The kept chunks: discount in one byte a row, mode as a dictionary.
    fn kept() -> (Vec<ArrayRef>, Vec<ArrayRef>) {
        let discount: Vec<Option<i128>> = vec![Some(4), Some(5), Some(6), None, Some(7), Some(9)];
        let widened: ArrayRef = Arc::new(
            Decimal128Array::from(discount.clone())
                .with_precision_and_scale(15, 2)
                .unwrap(),
        );
        let narrow: ArrayRef = Arc::new(Int8Array::from(
            discount
                .iter()
                .map(|v| v.map(|v| v as i8))
                .collect::<Vec<_>>(),
        ));
        let ship: ArrayRef = Arc::new(Date32Array::from(vec![10, 11, 12, 13, 14, 15]));
        let receipt: ArrayRef = Arc::new(Date32Array::from(vec![
            Some(11),
            Some(11),
            Some(15),
            Some(12),
            None,
            Some(20),
        ]));
        let modes: ArrayRef = Arc::new(StringArray::from(vec![
            Some("MAIL"),
            Some("SHIP"),
            Some("MAIL"),
            Some("AIR"),
            None,
            Some("SHIP"),
        ]));
        let dict = cast(
            &modes,
            &DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8)),
        )
        .unwrap();
        (
            vec![narrow, ship.clone(), receipt.clone(), dict],
            vec![widened, ship, receipt, modes],
        )
    }

    /// The filter evaluated whole on widened columns, nulls dropped.
    fn whole(filter: &Arc<dyn PhysicalExpr>, widened: &[ArrayRef]) -> Vec<bool> {
        let batch = RecordBatch::try_new(schema(), widened.to_vec()).unwrap();
        let answer = filter.evaluate(&batch).unwrap().into_array(6).unwrap();
        definite(answer.as_boolean())
            .iter()
            .map(|v| v.unwrap())
            .collect()
    }

    fn split(filter: &Arc<dyn PhysicalExpr>, kept: &[ArrayRef]) -> Option<Vec<bool>> {
        let keys = schema();
        let columns = [0, 1, 2, 3];
        Split {
            keys: &keys,
            columns: &columns,
        }
        .keep(filter, kept, 6)
        .unwrap()
        .map(|k| k.iter().map(|v| v.unwrap()).collect())
    }

    fn decimal(v: i128, scale: i8) -> Arc<dyn PhysicalExpr> {
        lit(ScalarValue::Decimal128(Some(v), 15, scale))
    }

    #[test]
    fn a_split_filter_keeps_the_rows_the_whole_one_keeps() {
        let s = schema();
        let (kept, widened) = kept();
        let discount = col("discount", &s).unwrap();
        let ship = col("ship", &s).unwrap();
        let receipt = col("receipt", &s).unwrap();
        let mode = col("mode", &s).unwrap();
        let in_list = datafusion::physical_expr::expressions::in_list(
            mode.clone(),
            vec![lit("MAIL"), lit("AIR")],
            &false,
            &s,
        )
        .unwrap();
        let filters: Vec<Arc<dyn PhysicalExpr>> = vec![
            // Q6's shape: a range on the one-byte discount and the date.
            and(
                and(
                    cmp_expr(discount.clone(), Operator::GtEq, decimal(5, 2)),
                    cmp_expr(discount.clone(), Operator::LtEq, decimal(7, 2)),
                ),
                cmp_expr(
                    ship.clone(),
                    Operator::Lt,
                    lit(ScalarValue::Date32(Some(14))),
                ),
            ),
            // The literal on the left.
            cmp_expr(decimal(6, 2), Operator::Gt, discount.clone()),
            // Outside the kept byte: every non-null row, then none.
            cmp_expr(discount.clone(), Operator::Lt, decimal(100_000, 2)),
            cmp_expr(discount.clone(), Operator::Gt, decimal(100_000, 2)),
            cmp_expr(discount.clone(), Operator::NotEq, decimal(-100_000, 2)),
            // A null literal is never true.
            cmp_expr(
                discount.clone(),
                Operator::Eq,
                lit(ScalarValue::Decimal128(None, 15, 2)),
            ),
            // Q12's shape: two dates, an IN list on the dictionary.
            and(
                cmp_expr(ship.clone(), Operator::Lt, receipt.clone()),
                in_list,
            ),
            // Q19's shape: an OR of ranges, beside a dictionary test.
            and(
                cmp_expr(mode.clone(), Operator::NotEq, lit("AIR")),
                Arc::new(BinaryExpr::new(
                    and(
                        cmp_expr(discount.clone(), Operator::GtEq, decimal(4, 2)),
                        cmp_expr(discount.clone(), Operator::LtEq, decimal(5, 2)),
                    ),
                    Operator::Or,
                    cmp_expr(ship.clone(), Operator::Gt, receipt.clone()),
                )),
            ),
            // A conjunct with no cheap form, after cheap ones.
            and(
                cmp_expr(discount.clone(), Operator::GtEq, decimal(5, 2)),
                Arc::new(datafusion::physical_expr::expressions::IsNullExpr::new(
                    receipt.clone(),
                )),
            ),
        ];
        for filter in &filters {
            assert_eq!(
                split(filter, &kept),
                Some(whole(filter, &widened)),
                "{filter}"
            );
        }
        // Literals at another scale than the column's: a coarser one is
        // rescaled, a finer one is not one of its values.
        let column = DataType::Decimal128(15, 2);
        assert_eq!(
            unscaled(&ScalarValue::Decimal128(Some(1), 15, 1), &column),
            Some(10)
        );
        assert_eq!(
            unscaled(&ScalarValue::Decimal128(Some(500), 15, 4), &column),
            Some(5)
        );
        assert_eq!(
            unscaled(&ScalarValue::Decimal128(Some(55), 15, 3), &column),
            None
        );
        // Nothing cheap in it: left to the whole evaluation.
        let only_rest: Arc<dyn PhysicalExpr> = Arc::new(
            datafusion::physical_expr::expressions::IsNullExpr::new(receipt),
        );
        assert_eq!(split(&only_rest, &kept), None);
    }
}
