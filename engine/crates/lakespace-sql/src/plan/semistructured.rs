//! Snowflake's semi-structured functions of batch 6 of the Snowflake function
//! backlog, on `VARIANT`.
//!
//! - `AS_<type>(v)` returns the value when the variant holds that type and
//!   `NULL` otherwise; nothing is converted between types. `AS_DECIMAL(v
//!   [, precision [, scale]])` takes whole and decimal numbers (not floats),
//!   rounding to the scale (default `NUMBER(38, 0)`); a value that does not
//!   fit is `LAKESPACE_NUMERIC_OUT_OF_RANGE`. `AS_INTEGER` takes whole
//!   numbers, `AS_DOUBLE` floats.
//! - `CHECK_JSON(text)` is `NULL` for valid JSON (or `NULL`) and otherwise
//!   the parser's message, which gives a position but never the text. A
//!   `VARIANT` holding a string is checked; another variant is valid.
//! - `GET_IGNORE_CASE(object, key)` returns the value of `key`, matched
//!   exactly first and then ignoring case (the first in key order).
//! - `OBJECT_PICK(object, key, ...)` or `OBJECT_PICK(object, keys_array)`
//!   keeps the listed keys; a missing key is ignored.
//! - `STRIP_NULL_VALUE(v)` turns a JSON `null` into SQL `NULL`.
//!
//! Errors never quote the value that failed.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, StringArray, StringBuilder};
use arrow::compute::CastOptions;
use arrow::compute::{cast, nullif};
use arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use arrow::util::display::FormatOptions;
use datafusion::common::{Result as DfResult, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use parquet_variant::Variant;
use parquet_variant_compute::{GetOptions, VariantArray, VariantArrayBuilder, variant_get};

use crate::error::{ErrorCode, LakeSpaceError};

use super::object::rebuild;
use super::semantics::lakespace;
use super::types::{is_variant, variant_field};
use super::variant::one_array;

/// The functions this module registers on a LakeSpace session.
pub(crate) fn udfs() -> Vec<ScalarUDF> {
    Op::ALL
        .into_iter()
        .map(|op| {
            ScalarUDF::new_from_impl(Semi {
                op,
                signature: Signature::variadic_any(Volatility::Immutable),
            })
        })
        .collect()
}

fn fail(code: ErrorCode, message: impl Into<String>) -> datafusion::error::DataFusionError {
    lakespace(LakeSpaceError::new(code, message))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Op {
    AsArray,
    AsObject,
    AsBinary,
    AsBoolean,
    AsVarchar,
    AsDate,
    AsDecimal,
    AsDouble,
    AsInteger,
    AsTime,
    AsTimestampNtz,
    AsTimestampTz,
    CheckJson,
    GetIgnoreCase,
    ObjectPick,
    StripNullValue,
}

impl Op {
    const ALL: [Op; 16] = [
        Op::AsArray,
        Op::AsObject,
        Op::AsBinary,
        Op::AsBoolean,
        Op::AsVarchar,
        Op::AsDate,
        Op::AsDecimal,
        Op::AsDouble,
        Op::AsInteger,
        Op::AsTime,
        Op::AsTimestampNtz,
        Op::AsTimestampTz,
        Op::CheckJson,
        Op::GetIgnoreCase,
        Op::ObjectPick,
        Op::StripNullValue,
    ];

    fn name(self) -> &'static str {
        match self {
            Op::AsArray => "as_array",
            Op::AsObject => "as_object",
            Op::AsBinary => "as_binary",
            Op::AsBoolean => "as_boolean",
            Op::AsVarchar => "as_varchar",
            Op::AsDate => "as_date",
            Op::AsDecimal => "as_decimal",
            Op::AsDouble => "as_double",
            Op::AsInteger => "as_integer",
            Op::AsTime => "as_time",
            Op::AsTimestampNtz => "as_timestamp_ntz",
            Op::AsTimestampTz => "as_timestamp_tz",
            Op::CheckJson => "check_json",
            Op::GetIgnoreCase => "get_ignore_case",
            Op::ObjectPick => "object_pick",
            Op::StripNullValue => "strip_null_value",
        }
    }

    fn is_as(self) -> bool {
        !matches!(
            self,
            Op::CheckJson | Op::GetIgnoreCase | Op::ObjectPick | Op::StripNullValue
        )
    }

    /// Whether `AS_<type>` takes the value `v`.
    fn holds(self, v: &Variant) -> bool {
        use Variant as V;
        match self {
            Op::AsArray => matches!(v, V::List(_)),
            Op::AsObject => matches!(v, V::Object(_)),
            Op::AsBinary => matches!(v, V::Binary(_)),
            Op::AsBoolean => matches!(v, V::BooleanTrue | V::BooleanFalse),
            Op::AsVarchar => matches!(v, V::String(_) | V::ShortString(_)),
            Op::AsDate => matches!(v, V::Date(_)),
            Op::AsDecimal => matches!(
                v,
                V::Int8(_)
                    | V::Int16(_)
                    | V::Int32(_)
                    | V::Int64(_)
                    | V::Decimal4(_)
                    | V::Decimal8(_)
                    | V::Decimal16(_)
            ),
            Op::AsDouble => matches!(v, V::Float(_) | V::Double(_)),
            Op::AsInteger => match v {
                V::Int8(_) | V::Int16(_) | V::Int32(_) | V::Int64(_) => true,
                V::Decimal4(d) => d.scale() == 0,
                V::Decimal8(d) => d.scale() == 0,
                V::Decimal16(d) => d.scale() == 0,
                _ => false,
            },
            Op::AsTime => matches!(v, V::Time(_)),
            Op::AsTimestampNtz => matches!(v, V::TimestampNtzMicros(_) | V::TimestampNtzNanos(_)),
            Op::AsTimestampTz => matches!(v, V::TimestampMicros(_) | V::TimestampNanos(_)),
            _ => false,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Semi {
    op: Op,
    signature: Signature,
}

fn is_string(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Null
    )
}

/// An integer literal argument.
fn literal_int(args: &ReturnFieldArgs, i: usize) -> Option<Option<i64>> {
    args.scalar_arguments.get(i).map(|s| match s {
        Some(v) => v.cast_to(&DataType::Int64).ok().and_then(|v| match v {
            ScalarValue::Int64(x) => x,
            _ => None,
        }),
        None => None,
    })
}

impl Semi {
    /// The result type of `AS_<type>`.
    fn target(&self, args: &ReturnFieldArgs) -> DfResult<DataType> {
        Ok(match self.op {
            Op::AsBinary => DataType::Binary,
            Op::AsBoolean => DataType::Boolean,
            Op::AsVarchar => DataType::Utf8,
            Op::AsDate => DataType::Date32,
            Op::AsDouble => DataType::Float64,
            Op::AsInteger => DataType::Int64,
            Op::AsTime => DataType::Time64(TimeUnit::Microsecond),
            Op::AsTimestampNtz => DataType::Timestamp(TimeUnit::Microsecond, None),
            Op::AsTimestampTz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Op::AsDecimal => {
                let wrong = || {
                    fail(
                        ErrorCode::InvalidProperty,
                        "as_decimal takes a precision from 1 to 38 and a scale from 0 to the precision, as literals",
                    )
                };
                let precision = match literal_int(args, 1) {
                    None => 38,
                    Some(Some(p)) if (1..=38).contains(&p) => p,
                    _ => return Err(wrong()),
                };
                let scale = match literal_int(args, 2) {
                    None => 0,
                    Some(Some(s)) if (0..=precision).contains(&s) => s,
                    _ => return Err(wrong()),
                };
                DataType::Decimal128(precision as u8, scale as i8)
            }
            _ => variant_field("").data_type().clone(),
        })
    }
}

impl ScalarUDFImpl for Semi {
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
        let f = args.arg_fields;
        let name = self.op.name();
        let arity_ok = match self.op {
            Op::AsDecimal => (1..=3).contains(&f.len()),
            Op::GetIgnoreCase => f.len() == 2,
            Op::ObjectPick => f.len() >= 2,
            _ => f.len() == 1,
        };
        if !arity_ok {
            return Err(fail(
                ErrorCode::SyntaxError,
                format!("{name} was given the wrong number of arguments"),
            ));
        }
        let variant_first = is_variant(&f[0]) || f[0].data_type().is_null();
        let ok = match self.op {
            Op::CheckJson => variant_first || is_string(f[0].data_type()),
            Op::GetIgnoreCase => variant_first && is_string(f[1].data_type()),
            Op::ObjectPick => {
                variant_first
                    && (f[1..].iter().all(|k| is_string(k.data_type()))
                        || (f.len() == 2
                            && matches!(f[1].data_type(), DataType::List(item)
                                if is_string(item.data_type()))))
            }
            Op::AsDecimal => variant_first && f[1..].iter().all(|a| a.data_type().is_integer()),
            _ => variant_first,
        };
        if !ok {
            let wants = match self.op {
                Op::CheckJson => "a VARCHAR or a VARIANT",
                Op::GetIgnoreCase => "a VARIANT object and a VARCHAR key",
                Op::ObjectPick => "a VARIANT object and VARCHAR keys or an ARRAY of them",
                Op::AsDecimal => "a VARIANT and integer precision and scale",
                _ => "a VARIANT",
            };
            return Err(lakespace(
                LakeSpaceError::new(ErrorCode::TypeMismatch, format!("{name} takes {wants}"))
                    .with_hint(format!("use {name}(PARSE_JSON(text)) for JSON text")),
            ));
        }
        Ok(Arc::new(match self.op {
            Op::CheckJson => Field::new(name, DataType::Utf8, true),
            Op::AsArray
            | Op::AsObject
            | Op::GetIgnoreCase
            | Op::ObjectPick
            | Op::StripNullValue => variant_field(name),
            _ => Field::new(name, self.target(&args)?, true),
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let out: ArrayRef = match self.op {
            Op::CheckJson => check_json(&args)?,
            Op::GetIgnoreCase => get_ignore_case(&args, rows)?,
            Op::ObjectPick => pick(&args, rows)?,
            _ => {
                let input = one_array(&args)?;
                if input.data_type().is_null() {
                    return Ok(ColumnarValue::Array(arrow::array::new_null_array(
                        args.return_field.data_type(),
                        rows,
                    )));
                }
                let variants = VariantArray::try_new(input.as_ref())?;
                let drop: BooleanArray = (0..rows)
                    .map(|i| {
                        let keep = !variants.is_null(i) && {
                            let v = variants.value(i);
                            if self.op == Op::StripNullValue {
                                !matches!(v, Variant::Null)
                            } else {
                                self.op.holds(&v)
                            }
                        };
                        Some(!keep)
                    })
                    .collect();
                let kept = nullif(&input, &drop)?;
                if !self.op.is_as() || matches!(self.op, Op::AsArray | Op::AsObject) {
                    kept
                } else {
                    read_as(&kept, args.return_field.clone())?
                }
            }
        };
        Ok(ColumnarValue::Array(out))
    }
}

/// The kept variants as `target`; a value that does not fit is an error.
fn read_as(kept: &ArrayRef, target: FieldRef) -> DfResult<ArrayRef> {
    let options = GetOptions::new()
        .with_as_type(Some(target.clone()))
        .with_cast_options(CastOptions {
            safe: true,
            format_options: FormatOptions::default(),
        });
    let out = variant_get(kept, options)?;
    if out.null_count() != kept.null_count() {
        return Err(fail(
            ErrorCode::NumericOutOfRange,
            format!(
                "a value does not fit {}",
                match target.data_type() {
                    DataType::Decimal128(p, s) => format!("NUMBER({p}, {s})"),
                    other => other.to_string(),
                }
            ),
        ));
    }
    Ok(out)
}

fn check_json(args: &ScalarFunctionArgs) -> DfResult<ArrayRef> {
    let input = one_array(args)?;
    let variant = args.arg_fields.first().is_some_and(|f| is_variant(f));
    let mut out = StringBuilder::new();
    let message = |text: &str| -> Option<String> {
        serde_json::from_str::<serde_json::Value>(text)
            .err()
            .map(|e| json_error(text, &e))
    };
    if variant {
        let variants = VariantArray::try_new(input.as_ref())?;
        for i in 0..variants.len() {
            let m = (!variants.is_null(i))
                .then(|| match variants.value(i) {
                    Variant::String(s) => message(s),
                    Variant::ShortString(s) => message(s.as_str()),
                    _ => None,
                })
                .flatten();
            out.append_option(m);
        }
    } else {
        let text: StringArray = cast(&input, &DataType::Utf8)?.as_string::<i32>().clone();
        for t in text.iter() {
            out.append_option(t.and_then(message));
        }
    }
    Ok(Arc::new(out.finish()))
}

/// A JSON parse error in Snowflake's form, `<what>, pos <n>`, with the
/// 1-based character position. A closing bracket where a value belongs is
/// `misplaced }` (or `]`), as Snowflake words it; other errors keep the
/// parser's wording.
fn json_error(text: &str, e: &serde_json::Error) -> String {
    let lines: Vec<&str> = text.split('\n').collect();
    let before: usize = lines
        .iter()
        .take(e.line().saturating_sub(1))
        .map(|l| l.len() + 1)
        .sum();
    let mut at = (before + e.column().saturating_sub(1)).min(text.len());
    while !text.is_char_boundary(at) {
        at -= 1;
    }
    let pos = text[..at].chars().count() + 1;
    let what = match text[at..].chars().next() {
        Some(c @ ('}' | ']')) if e.is_syntax() => format!("misplaced {c}"),
        _ => {
            let full = e.to_string();
            match full.rfind(" at line ") {
                Some(i) => full[..i].to_string(),
                None => full,
            }
        }
    };
    format!("{what}, pos {pos}")
}

fn strings(a: &ArrayRef) -> DfResult<StringArray> {
    Ok(cast(a, &DataType::Utf8)?.as_string::<i32>().clone())
}

fn variants_of(args: &ScalarFunctionArgs) -> DfResult<Option<VariantArray>> {
    let input = one_array(args)?;
    if input.data_type().is_null() {
        return Ok(None);
    }
    Ok(Some(VariantArray::try_new(input.as_ref())?))
}

fn get_ignore_case(args: &ScalarFunctionArgs, rows: usize) -> DfResult<ArrayRef> {
    let keys = strings(&args.args[1].to_array(rows)?)?;
    let mut out = VariantArrayBuilder::new(rows);
    let Some(objects) = variants_of(args)? else {
        for _ in 0..rows {
            out.append_null();
        }
        return Ok(Arc::new(out.build().into_inner()));
    };
    for r in 0..rows {
        if objects.is_null(r) || keys.is_null(r) {
            out.append_null();
            continue;
        }
        let key = keys.value(r);
        if key.is_empty() {
            return Err(fail(
                ErrorCode::InvalidProperty,
                "get_ignore_case takes a key that is not empty",
            ));
        }
        let Variant::Object(o) = objects.value(r) else {
            out.append_null();
            continue;
        };
        let lower = key.to_lowercase();
        let found = o.get(key).or_else(|| {
            o.iter()
                .find(|(k, _)| k.to_lowercase() == lower)
                .map(|(_, v)| v)
        });
        match found {
            Some(v) => out.append_variant(v),
            None => out.append_null(),
        }
    }
    Ok(Arc::new(out.build().into_inner()))
}

fn pick(args: &ScalarFunctionArgs, rows: usize) -> DfResult<ArrayRef> {
    let keys: Vec<ArrayRef> = args.args[1..]
        .iter()
        .map(|a| a.to_array(rows))
        .collect::<DfResult<_>>()?;
    let one_list = keys.len() == 1 && matches!(keys[0].data_type(), DataType::List(_));
    let mut out = VariantArrayBuilder::new(rows);
    let Some(objects) = variants_of(args)? else {
        for _ in 0..rows {
            out.append_null();
        }
        return Ok(Arc::new(out.build().into_inner()));
    };
    let lists = if one_list {
        Some(
            cast(
                &keys[0],
                &DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            )?
            .as_list::<i32>()
            .clone(),
        )
    } else {
        None
    };
    let columns: Vec<StringArray> = if one_list {
        vec![]
    } else {
        keys.iter().map(strings).collect::<DfResult<_>>()?
    };
    for r in 0..rows {
        if objects.is_null(r) || lists.as_ref().is_some_and(|l| l.is_null(r)) {
            out.append_null();
            continue;
        }
        let wanted: HashSet<String> = match &lists {
            Some(l) => {
                let v = l.value(r);
                let s = v.as_string::<i32>();
                s.iter().flatten().map(str::to_string).collect()
            }
            None => columns
                .iter()
                .filter(|c| !c.is_null(r))
                .map(|c| c.value(r).to_string())
                .collect(),
        };
        rebuild(
            &mut out,
            &objects.value(r),
            &|k| !wanted.contains(k),
            None,
            "object_pick",
        )?;
    }
    Ok(Arc::new(out.build().into_inner()))
}
