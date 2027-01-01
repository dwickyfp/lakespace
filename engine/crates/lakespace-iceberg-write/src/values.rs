//! Values a column's type refuses on write (ADR-002 §2):
//!
//! - a `MAP` key that appears twice in one map, at any depth (Arrow maps
//!   cannot hold a `NULL` key at all);
//! - a `SMALLINT` value outside its range, and a `VARCHAR(n)` value longer
//!   than `n` characters. Iceberg stores these as `int` and `string`; the
//!   declared type is kept by field ID in the table property
//!   [`DECLARED_TYPES`], so it follows renames and changes with the schema.
//!
//! Every data file the writer produces is checked, so no statement, load or
//! rewrite stores such a value. A row that already holds one, written by
//! another engine, fails a rewrite of its file with the same error.

use std::collections::HashSet;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, MapArray};
use datafusion::arrow::datatypes::{DataType, Field, Float32Type, Float64Type, Int32Type};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{RowConverter, SortField};
use iceberg::{Error, ErrorKind, Result};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

/// Marks a value its column's type refuses. The message names the column
/// and the rule, never the value.
pub const INVALID_VALUE: &str = "LAKESPACE_INVALID_VALUE";

pub use lakespace_iceberg::declared::{
    DECLARED_TYPES, Declared, DeclaredTypes, declared_property, declared_types,
};

/// Why a value was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// A `MAP` repeats a key.
    DuplicateKey,
    /// A number outside its declared type.
    OutOfRange,
    /// A string longer than its declared length.
    TooLong,
    /// A row that breaks a `CHECK` constraint ([`crate::checks`]).
    Check,
    /// A `GEOGRAPHY` value that is not WKB in longitude and latitude.
    Geography,
    /// A `VECTOR` value of the wrong length, with a `NULL` or non-finite
    /// element.
    Vector,
}

impl Refusal {
    fn tag(self) -> &'static str {
        match self {
            Refusal::DuplicateKey => "key",
            Refusal::OutOfRange => "range",
            Refusal::TooLong => "length",
            Refusal::Check => "check",
            Refusal::Geography => "geography",
            Refusal::Vector => "vector",
        }
    }
}

fn refuse(refusal: Refusal, column: &str, rule: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!(
            "{INVALID_VALUE}[{}]: column {column}: {rule}",
            refusal.tag()
        ),
    )
}

/// The refusal of a writer error message, and its text after the marker.
pub fn refusal(message: &str) -> Option<(Refusal, &str)> {
    let rest = message.strip_prefix(INVALID_VALUE)?.strip_prefix('[')?;
    let (tag, text) = rest.split_once(']')?;
    let refusal = [
        Refusal::DuplicateKey,
        Refusal::OutOfRange,
        Refusal::TooLong,
        Refusal::Check,
        Refusal::Geography,
        Refusal::Vector,
    ]
    .into_iter()
    .find(|r| r.tag() == tag)?;
    Some((refusal, text.trim_start_matches(':').trim()))
}

/// A row that breaks the `CHECK` constraint `name`. Names the constraint,
/// never the row.
pub(crate) fn refuse_check(name: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!(
            "{INVALID_VALUE}[{}]: row breaks CHECK constraint {name}",
            Refusal::Check.tag()
        ),
    )
}

/// Checks every column of `batch`, whose fields carry their Iceberg field
/// IDs, against the column types and `declared`.
pub fn check(batch: &RecordBatch, declared: &DeclaredTypes) -> Result<()> {
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        check_array(field.name(), field, column.as_ref(), declared)?;
    }
    Ok(())
}

fn field_id(field: &Field) -> Option<i32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)?
        .parse()
        .ok()
}

fn check_array(
    column: &str,
    field: &Field,
    array: &dyn Array,
    declared: &DeclaredTypes,
) -> Result<()> {
    if let Some(d) = field_id(field).and_then(|id| declared.get(&id)) {
        check_declared(column, *d, array)?;
    }
    match array.data_type() {
        DataType::Map(entries, _) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Ok(());
            };
            let map = array.as_map();
            check_keys(column, map)?;
            check_array(column, &kv[0], map.keys().as_ref(), declared)?;
            check_array(column, &kv[1], map.values().as_ref(), declared)
        }
        DataType::List(item) => check_array(
            column,
            item,
            array.as_list::<i32>().values().as_ref(),
            declared,
        ),
        DataType::LargeList(item) => check_array(
            column,
            item,
            array.as_list::<i64>().values().as_ref(),
            declared,
        ),
        DataType::FixedSizeList(item, _) => {
            check_array(column, item, array.as_fixed_size_list().values(), declared)
        }
        DataType::Struct(fields) => fields
            .iter()
            .zip(array.as_struct().columns())
            .try_for_each(|(f, c)| check_array(column, f, c.as_ref(), declared)),
        _ => Ok(()),
    }
}

fn check_declared(column: &str, declared: Declared, array: &dyn Array) -> Result<()> {
    match declared {
        Declared::SmallInt => {
            let Some(values) = array.as_primitive_opt::<Int32Type>() else {
                return Ok(());
            };
            let range = i32::from(i16::MIN)..=i32::from(i16::MAX);
            if values.iter().flatten().any(|v| !range.contains(&v)) {
                return Err(refuse(
                    Refusal::OutOfRange,
                    column,
                    "a value is out of range for SMALLINT",
                ));
            }
        }
        Declared::Geography => {
            let valid = |b: &[u8]| geography_wkb(b);
            let ok = match array.data_type() {
                DataType::Binary => array.as_binary::<i32>().iter().flatten().all(valid),
                DataType::LargeBinary => array.as_binary::<i64>().iter().flatten().all(valid),
                DataType::BinaryView => array.as_binary_view().iter().flatten().all(valid),
                _ => true,
            };
            if !ok {
                return Err(refuse(
                    Refusal::Geography,
                    column,
                    "a value is not a GEOGRAPHY (WKB in longitude and latitude)",
                ));
            }
        }
        Declared::Vector { int, dim } => {
            if !vector_rows(array, dim as usize, int) {
                return Err(refuse(
                    Refusal::Vector,
                    column,
                    &format!(
                        "a value is not a {declared}: it needs exactly {dim} numbers, none NULL"
                    ),
                ));
            }
        }
        Declared::Varchar(n) => {
            let n = n as usize;
            // A string of at most n bytes has at most n characters.
            let long = |s: &str| s.len() > n && s.chars().count() > n;
            let too_long = match array.data_type() {
                DataType::Utf8 => array.as_string::<i32>().iter().flatten().any(long),
                DataType::LargeUtf8 => array.as_string::<i64>().iter().flatten().any(long),
                DataType::Utf8View => array.as_string_view().iter().flatten().any(long),
                _ => false,
            };
            if too_long {
                return Err(refuse(
                    Refusal::TooLong,
                    column,
                    &format!("a value is longer than VARCHAR({n})"),
                ));
            }
        }
    }
    Ok(())
}

/// Whether every present row of a list column has `dim` elements, none
/// `NULL`, and (for `FLOAT`) none infinite or NaN.
fn vector_rows(array: &dyn Array, dim: usize, int: bool) -> bool {
    let (values, offsets): (&ArrayRef, Vec<(usize, usize)>) = match array.data_type() {
        DataType::List(_) => {
            let l = array.as_list::<i32>();
            let o = l.value_offsets();
            (
                l.values(),
                (0..l.len())
                    .filter(|&r| l.is_valid(r))
                    .map(|r| (o[r] as usize, o[r + 1] as usize))
                    .collect(),
            )
        }
        DataType::LargeList(_) => {
            let l = array.as_list::<i64>();
            let o = l.value_offsets();
            (
                l.values(),
                (0..l.len())
                    .filter(|&r| l.is_valid(r))
                    .map(|r| (o[r] as usize, o[r + 1] as usize))
                    .collect(),
            )
        }
        _ => return true,
    };
    let finite = |i: usize| match values.data_type() {
        DataType::Float32 => values.as_primitive::<Float32Type>().value(i).is_finite(),
        DataType::Float64 => values.as_primitive::<Float64Type>().value(i).is_finite(),
        _ => true,
    };
    offsets.into_iter().all(|(start, end)| {
        end - start == dim && (start..end).all(|i| values.is_valid(i) && (int || finite(i)))
    })
}

/// Whether `b` is WKB whose every coordinate is a longitude (−180..180) and
/// latitude (−90..90): what the engine's `GEOGRAPHY` functions write.
fn geography_wkb(b: &[u8]) -> bool {
    use geo::CoordsIter;
    let Ok(wkb) = wkb::reader::read_wkb(b) else {
        return false;
    };
    let Some(g) = geo_traits::to_geo::ToGeoGeometry::try_to_geometry(&wkb) else {
        return false;
    };
    g.coords_iter()
        .all(|c| (-180.0..=180.0).contains(&c.x) && (-90.0..=90.0).contains(&c.y))
}

fn check_keys(column: &str, map: &MapArray) -> Result<()> {
    let keys = map.keys();
    let offsets = map.value_offsets();
    let converter = RowConverter::new(vec![SortField::new(keys.data_type().clone())])
        .map_err(|e| Error::new(ErrorKind::Unexpected, e.to_string()))?;
    let rows = converter
        .convert_columns(std::slice::from_ref(keys))
        .map_err(|e| Error::new(ErrorKind::Unexpected, e.to_string()))?;
    // Entries of a NULL map are not values; only live maps are checked.
    for i in (0..map.len()).filter(|&i| map.is_valid(i)) {
        let (start, end) = (offsets[i] as usize, offsets[i + 1] as usize);
        let mut seen = HashSet::with_capacity(end - start);
        if !(start..end).all(|k| seen.insert(rows.row(k))) {
            return Err(refuse(
                Refusal::DuplicateKey,
                column,
                "a MAP has a duplicate key",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::arrow::array::{
        ArrayRef, Int32Array, Int32Builder, ListArray, ListBuilder, MapBuilder, StringArray,
        StringBuilder, StructArray,
    };
    use datafusion::arrow::datatypes::Schema;

    use super::*;

    type Maps = MapBuilder<StringBuilder, Int32Builder>;

    /// One map per row; `None` is a NULL map.
    fn maps(rows: &[Option<&[(&str, i32)]>]) -> Maps {
        let mut b = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        for row in rows {
            match row {
                None => b.append(false).unwrap(),
                Some(entries) => {
                    for (k, v) in *entries {
                        b.keys().append_value(k);
                        b.values().append_value(*v);
                    }
                    b.append(true).unwrap();
                }
            }
        }
        b
    }

    fn with_id(field: Field, id: i32) -> Field {
        field.with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())])
    }

    fn batch(column: ArrayRef) -> RecordBatch {
        let field = with_id(Field::new("m", column.data_type().clone(), true), 1);
        RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![column]).unwrap()
    }

    fn none() -> DeclaredTypes {
        DeclaredTypes::new()
    }

    fn rule(r: Result<()>) -> String {
        r.unwrap_err().message().to_string()
    }

    #[test]
    fn distinct_non_null_keys_pass_and_the_same_key_may_repeat_across_maps() {
        let ok = maps(&[
            Some(&[("a", 1), ("b", 2)]),
            Some(&[("a", 3)]),
            Some(&[]),
            None,
        ])
        .finish();
        check(&batch(Arc::new(ok)), &none()).unwrap();
    }

    #[test]
    fn a_duplicate_key_fails_naming_the_column_not_the_value() {
        let mut dup = maps(&[Some(&[("a", 1)]), Some(&[("k", 1), ("k", 2)])]);
        let message = rule(check(&batch(Arc::new(dup.finish())), &none()));
        assert_eq!(
            message,
            "LAKESPACE_INVALID_VALUE[key]: column m: a MAP has a duplicate key"
        );
        assert_eq!(
            refusal(&message),
            Some((Refusal::DuplicateKey, "column m: a MAP has a duplicate key"))
        );
    }

    #[test]
    fn maps_inside_lists_and_structs_are_checked() {
        let mut list = ListBuilder::new(maps(&[]));
        list.values().keys().append_value("x");
        list.values().values().append_value(1);
        list.values().keys().append_value("x");
        list.values().values().append_value(2);
        list.values().append(true).unwrap();
        list.append(true);
        let list = list.finish();
        assert!(rule(check(&batch(Arc::new(list.clone())), &none())).contains("duplicate key"));

        let inner: ArrayRef = Arc::new(list);
        let s = StructArray::from(vec![(
            Arc::new(Field::new("l", inner.data_type().clone(), true)),
            inner,
        )]);
        assert!(rule(check(&batch(Arc::new(s)), &none())).contains("duplicate key"));
    }

    #[test]
    fn a_slice_checks_only_its_own_maps() {
        let m = maps(&[Some(&[("k", 1), ("k", 2)]), Some(&[("a", 1)])]).finish();
        check(&batch(Arc::new(m.slice(1, 1))), &none()).unwrap();
    }

    #[test]
    fn geography_columns_take_only_wkb_in_longitude_and_latitude() {
        use datafusion::arrow::array::BinaryArray;
        let declared = DeclaredTypes::from([(1, Declared::Geography)]);
        let point = |x: f64, y: f64| {
            let mut out = vec![1u8, 1, 0, 0, 0];
            out.extend_from_slice(&x.to_le_bytes());
            out.extend_from_slice(&y.to_le_bytes());
            out
        };
        let good = BinaryArray::from(vec![Some(point(106.8, -6.2).as_slice()), None]);
        check(&batch(Arc::new(good)), &declared).unwrap();
        let far = point(200.0, 0.0);
        for bad in [b"not wkb".as_slice(), far.as_slice()] {
            let message = rule(check(
                &batch(Arc::new(BinaryArray::from(vec![Some(bad)]))),
                &declared,
            ));
            assert_eq!(refusal(&message).map(|(r, _)| r), Some(Refusal::Geography));
        }
    }

    #[test]
    fn vector_columns_take_only_their_length_without_nulls() {
        use datafusion::arrow::array::ListArray;
        use datafusion::arrow::datatypes::Float32Type;
        let declared = DeclaredTypes::from([(1, Declared::Vector { int: false, dim: 2 })]);
        let good = ListArray::from_iter_primitive::<Float32Type, _, _>(vec![
            Some(vec![Some(1.0), Some(2.0)]),
            None,
        ]);
        check(&batch(Arc::new(good)), &declared).unwrap();
        for bad in [
            vec![Some(vec![Some(1.0)])],
            vec![Some(vec![Some(1.0), None])],
            vec![Some(vec![Some(1.0), Some(f32::NAN)])],
        ] {
            let list = ListArray::from_iter_primitive::<Float32Type, _, _>(bad);
            let message = rule(check(&batch(Arc::new(list)), &declared));
            assert_eq!(refusal(&message).map(|(r, _)| r), Some(Refusal::Vector));
        }
    }

    #[test]
    fn smallint_columns_take_only_its_range() {
        let declared = DeclaredTypes::from([(1, Declared::SmallInt)]);
        let fits = Int32Array::from(vec![Some(-32768), None, Some(32767)]);
        check(&batch(Arc::new(fits)), &declared).unwrap();
        for bad in [32768, -32769] {
            let message = rule(check(
                &batch(Arc::new(Int32Array::from(vec![1, bad]))),
                &declared,
            ));
            assert_eq!(
                refusal(&message),
                Some((
                    Refusal::OutOfRange,
                    "column m: a value is out of range for SMALLINT"
                ))
            );
        }
        // Another field ID is not declared.
        check(
            &batch(Arc::new(Int32Array::from(vec![70000]))),
            &DeclaredTypes::from([(2, Declared::SmallInt)]),
        )
        .unwrap();
    }

    #[test]
    fn varchar_n_counts_characters_not_bytes() {
        let declared = DeclaredTypes::from([(1, Declared::Varchar(3))]);
        // Three characters in six bytes fit; four do not.
        check(
            &batch(Arc::new(StringArray::from(vec![
                Some("éèê"),
                None,
                Some("abc"),
            ]))),
            &declared,
        )
        .unwrap();
        let message = rule(check(
            &batch(Arc::new(StringArray::from(vec!["abcd"]))),
            &declared,
        ));
        assert_eq!(
            refusal(&message),
            Some((
                Refusal::TooLong,
                "column m: a value is longer than VARCHAR(3)"
            ))
        );
        let view = datafusion::arrow::array::StringViewArray::from(vec!["éèêë"]);
        assert!(rule(check(&batch(Arc::new(view)), &declared)).contains("VARCHAR(3)"));
    }

    #[test]
    fn declared_types_inside_a_list_are_found_by_their_field_id() {
        let item = Arc::new(with_id(Field::new("element", DataType::Utf8, true), 7));
        let list = ListArray::new(
            item,
            datafusion::arrow::buffer::OffsetBuffer::from_lengths([2]),
            Arc::new(StringArray::from(vec!["ok", "too long"])),
            None,
        );
        let declared = DeclaredTypes::from([(7, Declared::Varchar(4))]);
        assert!(rule(check(&batch(Arc::new(list)), &declared)).contains("VARCHAR(4)"));
    }

    #[test]
    fn the_property_round_trips_and_a_bad_one_refuses_every_write() {
        let declared = DeclaredTypes::from([(3, Declared::SmallInt), (12, Declared::Varchar(20))]);
        let text = declared_property(&declared).unwrap();
        assert_eq!(text, r#"{"12":"VARCHAR(20)","3":"SMALLINT"}"#);
        let props = HashMap::from([(DECLARED_TYPES.to_string(), text)]);
        assert_eq!(declared_types(&props).unwrap(), declared);
        assert_eq!(declared_property(&DeclaredTypes::new()), None);
        assert!(declared_types(&HashMap::new()).unwrap().is_empty());
        for bad in [
            r#"{"x":"SMALLINT"}"#,
            r#"{"3":"TINYINT"}"#,
            r#"{"3":"VARCHAR(0)"}"#,
            "[",
        ] {
            let props = HashMap::from([(DECLARED_TYPES.to_string(), bad.to_string())]);
            assert!(declared_types(&props).is_err(), "{bad}");
        }
    }
}
