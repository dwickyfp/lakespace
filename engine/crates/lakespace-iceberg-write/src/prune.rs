//! Candidate files of a row-level change (M01).
//!
//! An UPDATE, DELETE or MERGE reads and rewrites only the live data files
//! whose manifest statistics allow one of their rows to match. A file is
//! skipped only when its column bounds or null counts prove that no row can
//! satisfy the condition; a skipped file is neither read nor rewritten.
//!
//! A wrongly skipped file would lose a change without an error, so every
//! rule keeps the file when in doubt:
//!
//! - The condition becomes an Iceberg predicate through the scan's
//!   conversion ([`lakespace_iceberg::filters`]): a literal converts only
//!   when its type is the column's Iceberg type exactly, a part that does not
//!   convert drops out of an `AND` (the predicate gets weaker), and `OR` and
//!   `NOT` convert only whole. Floating-point columns are never used.
//! - Bounds are inclusive. A missing bound, null count or value count, a
//!   bound of another type (an older file written before a type promotion),
//!   or an operator other than a comparison, `IN`, `IS NULL` or
//!   `IS NOT NULL` keeps the file.
//! - The predicate is bound to the transaction's base schema by field ID, so
//!   a file written before a column existed has no statistics for it and is
//!   kept.
//!
//! The row predicate still decides every row of a file that is read; this
//! only decides which files are read.

use std::cmp::Ordering;

use datafusion::logical_expr::Expr;
use iceberg::expr::{Bind, BoundPredicate, PredicateOperator};
use iceberg::spec::{DataFile, Datum, NestedField, PrimitiveType, SchemaRef, Type};

/// The condition as a predicate over `schema`'s field IDs, or `None` when no
/// part of it can skip a file.
pub(crate) fn bind(condition: Option<&Expr>, schema: &SchemaRef) -> Option<BoundPredicate> {
    let predicate = lakespace_iceberg::filters::to_predicate(
        std::slice::from_ref(condition?),
        schema.as_ref(),
    )?;
    let bound = predicate.bind(schema.clone(), true).ok()?.rewrite_not();
    (!matches!(bound, BoundPredicate::AlwaysTrue)).then_some(bound)
}

/// Whether a row of `file` can satisfy `predicate`: `true` unless the
/// file's statistics prove that none can.
pub(crate) fn might_match(predicate: &BoundPredicate, file: &DataFile) -> bool {
    match predicate {
        BoundPredicate::AlwaysTrue => true,
        BoundPredicate::AlwaysFalse => false,
        BoundPredicate::And(e) => {
            let [a, b] = e.inputs();
            might_match(a, file) && might_match(b, file)
        }
        BoundPredicate::Or(e) => {
            let [a, b] = e.inputs();
            might_match(a, file) || might_match(b, file)
        }
        // `rewrite_not` leaves none; one that remains decides nothing.
        BoundPredicate::Not(_) => true,
        BoundPredicate::Unary(u) => unary(u.op(), u.term().field(), file),
        BoundPredicate::Binary(b) => binary(b.op(), b.term().field(), b.literal(), file),
        BoundPredicate::Set(s) => {
            s.op() != PredicateOperator::In || in_set(s.term().field(), s.literals(), file)
        }
    }
}

/// Types whose bounds order values as SQL compares them. Floating point is
/// left out (NaN orders differently), as are binary and nested types.
fn ordered(field: &NestedField) -> bool {
    matches!(
        field.field_type.as_ref(),
        Type::Primitive(
            PrimitiveType::Boolean
                | PrimitiveType::Int
                | PrimitiveType::Long
                | PrimitiveType::Decimal { .. }
                | PrimitiveType::Date
                | PrimitiveType::Timestamp
                | PrimitiveType::Timestamptz
                | PrimitiveType::TimestampNs
                | PrimitiveType::TimestamptzNs
                | PrimitiveType::String
        )
    )
}

/// Every value of the column in `file` is null (both counts are known).
fn only_nulls(file: &DataFile, id: i32) -> bool {
    match (
        file.value_counts().get(&id),
        file.null_value_counts().get(&id),
    ) {
        (Some(values), Some(nulls)) => values == nulls,
        _ => false,
    }
}

fn unary(op: PredicateOperator, field: &NestedField, file: &DataFile) -> bool {
    match op {
        PredicateOperator::IsNull => file.null_value_counts().get(&field.id) != Some(&0),
        PredicateOperator::NotNull => !only_nulls(file, field.id),
        _ => true,
    }
}

/// `bound` compared with `literal`, when both are known and comparable.
fn cmp(bound: Option<&Datum>, literal: &Datum) -> Option<Ordering> {
    bound?.partial_cmp(literal)
}

fn binary(op: PredicateOperator, field: &NestedField, literal: &Datum, file: &DataFile) -> bool {
    use Ordering::{Equal, Greater, Less};
    use PredicateOperator as Op;
    if !matches!(
        op,
        Op::LessThan | Op::LessThanOrEq | Op::GreaterThan | Op::GreaterThanOrEq | Op::Eq
    ) || !ordered(field)
    {
        return true;
    }
    let id = field.id;
    // A comparison with NULL is never true.
    if only_nulls(file, id) {
        return false;
    }
    let lower = cmp(file.lower_bounds().get(&id), literal);
    let upper = cmp(file.upper_bounds().get(&id), literal);
    match op {
        Op::LessThan => !matches!(lower, Some(Greater | Equal)),
        Op::LessThanOrEq => lower != Some(Greater),
        Op::GreaterThan => !matches!(upper, Some(Less | Equal)),
        Op::GreaterThanOrEq => upper != Some(Less),
        Op::Eq => lower != Some(Greater) && upper != Some(Less),
        _ => true,
    }
}

fn in_set<'a>(
    field: &NestedField,
    literals: impl IntoIterator<Item = &'a Datum>,
    file: &DataFile,
) -> bool {
    if !ordered(field) {
        return true;
    }
    let id = field.id;
    if only_nulls(file, id) {
        return false;
    }
    let lower = file.lower_bounds().get(&id);
    let upper = file.upper_bounds().get(&id);
    let mut any = false;
    for literal in literals {
        any = true;
        let below = cmp(lower, literal) == Some(Ordering::Greater);
        let above = cmp(upper, literal) == Some(Ordering::Less);
        if !below && !above {
            return true;
        }
    }
    // An empty list decides nothing here.
    !any
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::{Expr, col, lit};
    use iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat, Schema, Struct};

    use super::*;

    const ID: i32 = 1;
    const NAME: i32 = 2;
    const PRICE: i32 = 3;
    const DAY: i32 = 4;
    const SCORE: i32 = 5;
    const NOTE: i32 = 6;

    fn schema() -> SchemaRef {
        Arc::new(
            Schema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    NestedField::required(ID, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(NAME, "name", Type::Primitive(PrimitiveType::String))
                        .into(),
                    NestedField::optional(
                        PRICE,
                        "price",
                        Type::Primitive(PrimitiveType::Decimal {
                            precision: 10,
                            scale: 2,
                        }),
                    )
                    .into(),
                    NestedField::optional(DAY, "day", Type::Primitive(PrimitiveType::Date)).into(),
                    NestedField::optional(SCORE, "score", Type::Primitive(PrimitiveType::Double))
                        .into(),
                    NestedField::optional(NOTE, "note", Type::Primitive(PrimitiveType::String))
                        .into(),
                ])
                .build()
                .unwrap(),
        )
    }

    /// Statistics of one column of a test file.
    #[derive(Default, Clone)]
    struct Col {
        lower: Option<Datum>,
        upper: Option<Datum>,
        values: Option<u64>,
        nulls: Option<u64>,
    }

    fn range(lower: Datum, upper: Datum) -> Col {
        Col {
            lower: Some(lower),
            upper: Some(upper),
            values: Some(10),
            nulls: Some(0),
        }
    }

    fn file(cols: &[(i32, Col)]) -> DataFile {
        let mut lower = HashMap::new();
        let mut upper = HashMap::new();
        let mut values = HashMap::new();
        let mut nulls = HashMap::new();
        for (id, c) in cols {
            if let Some(v) = &c.lower {
                lower.insert(*id, v.clone());
            }
            if let Some(v) = &c.upper {
                upper.insert(*id, v.clone());
            }
            if let Some(v) = c.values {
                values.insert(*id, v);
            }
            if let Some(v) = c.nulls {
                nulls.insert(*id, v);
            }
        }
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("f.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .record_count(10)
            .file_size_in_bytes(100)
            .lower_bounds(lower)
            .upper_bounds(upper)
            .value_counts(values)
            .null_value_counts(nulls)
            .build()
            .unwrap()
    }

    /// Ids 10..=20.
    fn ids() -> DataFile {
        file(&[(ID, range(Datum::long(10), Datum::long(20)))])
    }

    /// Whether `condition` keeps `f`; `None` when it cannot prune at all.
    fn keeps(condition: Expr, f: &DataFile) -> Option<bool> {
        bind(Some(&condition), &schema()).map(|p| might_match(&p, f))
    }

    #[test]
    fn comparisons_use_inclusive_bounds() {
        let f = ids();
        assert_eq!(keeps(col("id").eq(lit(10i64)), &f), Some(true));
        assert_eq!(keeps(col("id").eq(lit(20i64)), &f), Some(true));
        assert_eq!(keeps(col("id").eq(lit(9i64)), &f), Some(false));
        assert_eq!(keeps(col("id").eq(lit(21i64)), &f), Some(false));
        assert_eq!(keeps(col("id").lt(lit(10i64)), &f), Some(false));
        assert_eq!(keeps(col("id").lt(lit(11i64)), &f), Some(true));
        assert_eq!(keeps(col("id").lt_eq(lit(10i64)), &f), Some(true));
        assert_eq!(keeps(col("id").lt_eq(lit(9i64)), &f), Some(false));
        assert_eq!(keeps(col("id").gt(lit(20i64)), &f), Some(false));
        assert_eq!(keeps(col("id").gt(lit(19i64)), &f), Some(true));
        assert_eq!(keeps(col("id").gt_eq(lit(20i64)), &f), Some(true));
        assert_eq!(keeps(col("id").gt_eq(lit(21i64)), &f), Some(false));
        // Literal on the left.
        assert_eq!(keeps(lit(5i64).gt(col("id")), &f), Some(false));
        assert_eq!(keeps(lit(15i64).gt(col("id")), &f), Some(true));
    }

    #[test]
    fn not_equal_and_between() {
        let f = ids();
        assert_eq!(keeps(col("id").not_eq(lit(15i64)), &f), Some(true));
        // A file holding only the excluded value is still kept: NOT EQUAL
        // never prunes.
        let one = file(&[(ID, range(Datum::long(15), Datum::long(15)))]);
        assert_eq!(keeps(col("id").not_eq(lit(15i64)), &one), Some(true));
        assert_eq!(
            keeps(col("id").between(lit(21i64), lit(30i64)), &f),
            Some(false)
        );
        assert_eq!(
            keeps(col("id").between(lit(20i64), lit(30i64)), &f),
            Some(true)
        );
        assert_eq!(
            keeps(col("id").not_between(lit(0i64), lit(100i64)), &f),
            Some(false)
        );
        assert_eq!(
            keeps(col("id").not_between(lit(0i64), lit(15i64)), &f),
            Some(true)
        );
    }

    #[test]
    fn in_lists() {
        let f = ids();
        assert_eq!(
            keeps(col("id").in_list(vec![lit(1i64), lit(30i64)], false), &f),
            Some(false)
        );
        assert_eq!(
            keeps(col("id").in_list(vec![lit(1i64), lit(20i64)], false), &f),
            Some(true)
        );
        // NOT IN never prunes.
        assert_eq!(
            keeps(col("id").in_list(vec![lit(15i64)], true), &f),
            Some(true)
        );
    }

    #[test]
    fn or_needs_both_sides_to_fail() {
        let f = ids();
        let miss = col("id").lt(lit(5i64));
        let hit = col("id").eq(lit(12i64));
        assert_eq!(keeps(miss.clone().or(hit), &f), Some(true));
        assert_eq!(keeps(miss.or(col("id").gt(lit(25i64))), &f), Some(false));
        // An OR with a side that cannot convert prunes nothing.
        let unknown = col("score").gt(lit(1.0f64));
        assert_eq!(keeps(col("id").lt(lit(5i64)).or(unknown), &f), None);
    }

    #[test]
    fn and_keeps_what_it_can_use() {
        let f = ids();
        let unknown = col("score").gt(lit(1.0f64));
        assert_eq!(
            keeps(col("id").lt(lit(5i64)).and(unknown.clone()), &f),
            Some(false)
        );
        assert_eq!(keeps(col("id").eq(lit(15i64)).and(unknown), &f), Some(true));
    }

    #[test]
    fn not_is_pushed_down_or_dropped() {
        let f = ids();
        // NOT (id < 30) = id >= 30: outside.
        assert_eq!(
            keeps(Expr::Not(Box::new(col("id").lt(lit(30i64)))), &f),
            Some(false)
        );
        // NOT (id = 15) = id <> 15: never prunes.
        assert_eq!(
            keeps(Expr::Not(Box::new(col("id").eq(lit(15i64)))), &f),
            Some(true)
        );
        // NOT (id > 100 OR id < 0) = id <= 100 AND id >= 0: inside.
        let inner = col("id").gt(lit(100i64)).or(col("id").lt(lit(0i64)));
        assert_eq!(keeps(Expr::Not(Box::new(inner)), &f), Some(true));
        // NOT over a part that cannot convert is not used at all.
        let inner = col("id").gt(lit(5i64)).and(col("score").gt(lit(1.0f64)));
        assert_eq!(keeps(Expr::Not(Box::new(inner)), &f), None);
    }

    #[test]
    fn missing_bounds_keep_the_file() {
        let none = file(&[]);
        assert_eq!(keeps(col("id").eq(lit(1i64)), &none), Some(true));
        assert_eq!(keeps(col("name").is_null(), &none), Some(true));
        assert_eq!(keeps(col("name").is_not_null(), &none), Some(true));
        // One bound: only that side can prune.
        let lower_only = file(&[(
            ID,
            Col {
                lower: Some(Datum::long(10)),
                ..Col::default()
            },
        )]);
        assert_eq!(keeps(col("id").lt(lit(10i64)), &lower_only), Some(false));
        assert_eq!(keeps(col("id").gt(lit(1000i64)), &lower_only), Some(true));
        let upper_only = file(&[(
            ID,
            Col {
                upper: Some(Datum::long(20)),
                ..Col::default()
            },
        )]);
        assert_eq!(keeps(col("id").gt(lit(20i64)), &upper_only), Some(false));
        assert_eq!(keeps(col("id").lt(lit(-5i64)), &upper_only), Some(true));
    }

    #[test]
    fn null_counts() {
        let no_nulls = file(&[(NAME, range(Datum::string("a"), Datum::string("m")))]);
        assert_eq!(keeps(col("name").is_null(), &no_nulls), Some(false));
        assert_eq!(keeps(col("name").is_not_null(), &no_nulls), Some(true));
        let all_null = file(&[(
            NAME,
            Col {
                values: Some(10),
                nulls: Some(10),
                ..Col::default()
            },
        )]);
        assert_eq!(keeps(col("name").is_null(), &all_null), Some(true));
        assert_eq!(keeps(col("name").is_not_null(), &all_null), Some(false));
        // A comparison with NULL is never true.
        assert_eq!(keeps(col("name").eq(lit("a")), &all_null), Some(false));
        let some_null = file(&[(
            NAME,
            Col {
                lower: Some(Datum::string("a")),
                upper: Some(Datum::string("m")),
                values: Some(10),
                nulls: Some(3),
            },
        )]);
        assert_eq!(keeps(col("name").is_null(), &some_null), Some(true));
        assert_eq!(keeps(col("name").eq(lit("z")), &some_null), Some(false));
        // A required column holds no NULL.
        assert_eq!(keeps(col("id").is_null(), &ids()), Some(false));
    }

    #[test]
    fn strings_compare_bytewise() {
        let f = file(&[(NAME, range(Datum::string("apple"), Datum::string("melon")))]);
        assert_eq!(keeps(col("name").eq(lit("apple")), &f), Some(true));
        assert_eq!(keeps(col("name").eq(lit("melon")), &f), Some(true));
        assert_eq!(keeps(col("name").eq(lit("melons")), &f), Some(false));
        assert_eq!(keeps(col("name").eq(lit("Zebra")), &f), Some(false));
        assert_eq!(keeps(col("name").eq(lit("banana")), &f), Some(true));
        assert_eq!(keeps(col("name").lt(lit("apple")), &f), Some(false));
        // LIKE 'x%' is not used to skip files.
        assert_eq!(keeps(col("name").like(lit("zz%")), &f), Some(true));
    }

    #[test]
    fn decimals_and_dates() {
        let price = |v: i128| lit(ScalarValue::Decimal128(Some(v), 10, 2));
        let f = file(&[(
            PRICE,
            range(
                Datum::decimal_from_str("1.50").unwrap(),
                Datum::decimal_from_str("9.99").unwrap(),
            ),
        )]);
        assert_eq!(keeps(col("price").eq(price(150)), &f), Some(true));
        assert_eq!(keeps(col("price").eq(price(999)), &f), Some(true));
        assert_eq!(keeps(col("price").eq(price(149)), &f), Some(false));
        assert_eq!(keeps(col("price").gt(price(999)), &f), Some(false));
        // Another scale does not convert, so it prunes nothing.
        let other = lit(ScalarValue::Decimal128(Some(15), 10, 1));
        assert_eq!(keeps(col("price").eq(other), &f), None);

        let day = |d: i32| lit(ScalarValue::Date32(Some(d)));
        let f = file(&[(DAY, range(Datum::date(19_000), Datum::date(19_030)))]);
        assert_eq!(keeps(col("day").eq(day(19_000)), &f), Some(true));
        assert_eq!(keeps(col("day").lt(day(19_000)), &f), Some(false));
        assert_eq!(keeps(col("day").gt_eq(day(19_031)), &f), Some(false));
        assert_eq!(keeps(col("day").gt_eq(day(19_030)), &f), Some(true));
    }

    #[test]
    fn mismatched_or_unordered_types_keep_the_file() {
        // An older file written while the column was an int.
        let promoted = file(&[(ID, range(Datum::int(10), Datum::int(20)))]);
        assert_eq!(keeps(col("id").eq(lit(100i64)), &promoted), Some(true));
        // A literal of another type does not convert.
        assert_eq!(keeps(col("id").eq(lit(100i32)), &ids()), None);
        // Floating point is never used.
        assert_eq!(keeps(col("score").gt(lit(1.0f64)), &ids()), None);
        // Statistics of another column decide nothing about this one.
        let other = file(&[(NOTE, range(Datum::string("a"), Datum::string("b")))]);
        assert_eq!(keeps(col("name").eq(lit("z")), &other), Some(true));
    }

    #[test]
    fn conditions_that_cannot_prune() {
        assert!(bind(None, &schema()).is_none());
        assert!(bind(Some(&lit(true)), &schema()).is_none());
        assert!(bind(Some(&col("missing").eq(lit(1i64))), &schema()).is_none());
        // `id % 7 = 0` is not a column comparison.
        let modulo = (col("id") % lit(7i64)).eq(lit(0i64));
        assert!(bind(Some(&modulo), &schema()).is_none());
    }
}
