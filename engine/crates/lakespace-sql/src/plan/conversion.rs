//! Snowflake's conversion functions that are not a plain cast (batch 3 of
//! the Snowflake function backlog): `TO_BOOLEAN`, `TRY_TO_BOOLEAN`,
//! `TO_ARRAY` and `TO_OBJECT`. `TO_VARIANT`, `TO_DOUBLE`, `TO_UUID` and
//! `TO_BINARY` lower to casts and the decoders of `plan/strings.rs`
//! (`plan/functions.rs`).
//!
//! - `TO_BOOLEAN` reads text, numbers, booleans and variants: the words
//!   `true`, `t`, `yes`, `y`, `on`, `1` and `false`, `f`, `no`, `n`, `off`,
//!   `0` in any case, and any number but 0 as true; other text and a NaN or
//!   infinite float fail. `TRY_TO_BOOLEAN` takes text only and returns `NULL`
//!   for other words.
//! - `TO_ARRAY` returns an `ARRAY` as it is and wraps any other value in a
//!   one-element array; `NULL` stays `NULL`. On a `VARIANT` the result is a
//!   variant holding an array (a variant array as it is), and a JSON `null`
//!   is `NULL`.
//! - `TO_OBJECT` takes a variant holding an object; a JSON `null` is `NULL`,
//!   any other value fails.
//!
//! Errors never quote the value that failed.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, ListArray};
use arrow::buffer::OffsetBuffer;
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::Result as DfResult;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use parquet_variant::{Variant, VariantBuilderExt};
use parquet_variant_compute::{VariantArray, VariantArrayBuilder};

use crate::error::{ErrorCode, LakeSpaceError};

use super::semantics::lakespace;
use super::types::{is_variant, variant_field};
use super::variant::one_array;

/// The functions this module registers on a LakeSpace session.
pub(crate) fn udfs() -> Vec<ScalarUDF> {
    vec![
        ScalarUDF::new_from_impl(ToBoolean::new(false)),
        ScalarUDF::new_from_impl(ToBoolean::new(true)),
        ScalarUDF::new_from_impl(ToArray::default()),
        ScalarUDF::new_from_impl(ToObject::default()),
    ]
}

fn fail(code: ErrorCode, message: impl Into<String>) -> datafusion::error::DataFusionError {
    lakespace(LakeSpaceError::new(code, message))
}

fn is_text(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

/// A Snowflake boolean word, in any case.
fn word(s: &str) -> Option<bool> {
    const TRUE: [&str; 6] = ["true", "t", "yes", "y", "on", "1"];
    const FALSE: [&str; 6] = ["false", "f", "no", "n", "off", "0"];
    if TRUE.iter().any(|w| s.eq_ignore_ascii_case(w)) {
        Some(true)
    } else if FALSE.iter().any(|w| s.eq_ignore_ascii_case(w)) {
        Some(false)
    } else {
        None
    }
}

/// `TO_BOOLEAN(x)` and `TRY_TO_BOOLEAN(text)`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToBoolean {
    safe: bool,
    signature: Signature,
}

impl ToBoolean {
    fn new(safe: bool) -> Self {
        ToBoolean {
            safe,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    fn not_boolean(&self) -> datafusion::error::DataFusionError {
        fail(
            ErrorCode::InvalidCast,
            format!("{} got text that is not a boolean word", self.name()),
        )
    }

    fn read_float(&self, x: f64) -> DfResult<bool> {
        if x.is_finite() {
            Ok(x != 0.0)
        } else {
            Err(fail(
                ErrorCode::InvalidCast,
                format!("{} cannot convert a NaN or infinite number", self.name()),
            ))
        }
    }

    fn read_text(&self, s: Option<&str>) -> DfResult<Option<bool>> {
        match s.map(word) {
            None => Ok(None),
            Some(Some(b)) => Ok(Some(b)),
            Some(None) if self.safe => Ok(None),
            Some(None) => Err(self.not_boolean()),
        }
    }

    fn read_variant(&self, v: Variant) -> DfResult<Option<bool>> {
        Ok(Some(match v {
            Variant::Null => return Ok(None),
            Variant::BooleanTrue => true,
            Variant::BooleanFalse => false,
            Variant::Int8(x) => x != 0,
            Variant::Int16(x) => x != 0,
            Variant::Int32(x) => x != 0,
            Variant::Int64(x) => x != 0,
            Variant::Decimal4(d) => d.integer() != 0,
            Variant::Decimal8(d) => d.integer() != 0,
            Variant::Decimal16(d) => d.integer() != 0,
            Variant::Float(x) => self.read_float(f64::from(x))?,
            Variant::Double(x) => self.read_float(x)?,
            Variant::String(s) => return self.read_text(Some(s)),
            Variant::ShortString(s) => return self.read_text(Some(s.as_str())),
            _ => {
                return Err(fail(
                    ErrorCode::InvalidCast,
                    format!(
                        "{} takes a variant holding a boolean, a number or text",
                        self.name()
                    ),
                ));
            }
        }))
    }
}

impl ScalarUDFImpl for ToBoolean {
    fn name(&self) -> &str {
        if self.safe {
            "try_to_boolean"
        } else {
            "to_boolean"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let field = &args.arg_fields[0];
        let t = field.data_type();
        let accepted = if self.safe {
            is_text(t) || t.is_null()
        } else {
            is_text(t)
                || t.is_null()
                || t.is_numeric()
                || matches!(t, DataType::Boolean)
                || is_variant(field)
        };
        if !accepted {
            let takes = if self.safe {
                "text"
            } else {
                "text, a number, a boolean or a variant"
            };
            return Err(fail(
                ErrorCode::TypeMismatch,
                format!("{} takes {takes}", self.name()),
            ));
        }
        Ok(Arc::new(Field::new(self.name(), DataType::Boolean, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let input = one_array(&args)?;
        let t = input.data_type().clone();
        let out: BooleanArray = match &t {
            DataType::Boolean => input.as_boolean().clone(),
            DataType::Null => BooleanArray::new_null(input.len()),
            t if is_text(t) => {
                let text = cast(&input, &DataType::Utf8)?;
                text.as_string::<i32>()
                    .iter()
                    .map(|s| self.read_text(s))
                    .collect::<DfResult<_>>()?
            }
            DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                let x = cast(&input, &DataType::Float64)?;
                x.as_primitive::<arrow::datatypes::Float64Type>()
                    .iter()
                    .map(|x| x.map(|x| self.read_float(x)).transpose())
                    .collect::<DfResult<_>>()?
            }
            DataType::Struct(_) => {
                let variants = VariantArray::try_new(input.as_ref())?;
                (0..variants.len())
                    .map(|i| {
                        if variants.is_null(i) {
                            Ok(None)
                        } else {
                            self.read_variant(variants.value(i))
                        }
                    })
                    .collect::<DfResult<_>>()?
            }
            // Decimals: true unless the unscaled value is 0.
            DataType::Decimal128(..) => input
                .as_primitive::<arrow::datatypes::Decimal128Type>()
                .iter()
                .map(|x| x.map(|x| x != 0))
                .collect(),
            DataType::Decimal256(..) => input
                .as_primitive::<arrow::datatypes::Decimal256Type>()
                .iter()
                .map(|x| x.map(|x| x != arrow::datatypes::i256::ZERO))
                .collect(),
            // Integers: true unless 0.
            _ => cast(&input, &DataType::Boolean)?.as_boolean().clone(),
        };
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// `TO_ARRAY(x)`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToArray {
    signature: Signature,
}

impl Default for ToArray {
    fn default() -> Self {
        ToArray {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ToArray {
    fn name(&self) -> &str {
        "to_array"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(match &arg_types[0] {
            t @ (DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)) => {
                t.clone()
            }
            t => DataType::List(Arc::new(Field::new("item", t.clone(), true))),
        })
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let field = &args.arg_fields[0];
        if is_variant(field) {
            return Ok(Arc::new(variant_field(self.name())));
        }
        let t = match field.data_type() {
            t @ (DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)) => {
                t.clone()
            }
            _ => DataType::List(Arc::new(
                field.as_ref().clone().with_name("item").with_nullable(true),
            )),
        };
        Ok(Arc::new(Field::new(self.name(), t, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let input = one_array(&args)?;
        let returns = args.return_field.data_type().clone();
        // A variant: the plan returns the variant storage struct.
        if matches!(returns, DataType::Struct(_))
            && matches!(input.data_type(), DataType::Struct(_))
        {
            let variants = VariantArray::try_new(input.as_ref())?;
            let mut out = VariantArrayBuilder::new(variants.len());
            for i in 0..variants.len() {
                if variants.is_null(i) {
                    out.append_null();
                    continue;
                }
                match variants.value(i) {
                    Variant::Null => out.append_null(),
                    v @ Variant::List(_) => out.append_variant(v),
                    v => {
                        let mut list = out.new_list();
                        list.append_value(v);
                        list.finish();
                    }
                }
            }
            return Ok(ColumnarValue::Array(Arc::new(out.build().into_inner())));
        }
        if input.data_type() == &returns {
            return Ok(ColumnarValue::Array(input));
        }
        let DataType::List(item) = &returns else {
            return Err(fail(
                ErrorCode::Internal,
                "to_array planned an unexpected result type",
            ));
        };
        // One element per row, the row's value; a NULL row is a NULL array.
        let offsets = OffsetBuffer::<i32>::from_lengths(std::iter::repeat_n(1, input.len()));
        let nulls = input.logical_nulls();
        let values: ArrayRef = if input.data_type() == item.data_type() {
            input
        } else {
            cast(&input, item.data_type())?
        };
        let out = ListArray::try_new(item.clone(), offsets, values, nulls)?;
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// `TO_OBJECT(variant)`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToObject {
    signature: Signature,
}

impl Default for ToObject {
    fn default() -> Self {
        ToObject {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ToObject {
    fn name(&self) -> &str {
        "to_object"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(variant_field("").data_type().clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let field = &args.arg_fields[0];
        if !is_variant(field) && !field.data_type().is_null() {
            return Err(lakespace(
                LakeSpaceError::new(
                    ErrorCode::TypeMismatch,
                    "to_object takes a VARIANT argument",
                )
                .with_hint("use to_object(PARSE_JSON(text)) for JSON text"),
            ));
        }
        Ok(Arc::new(variant_field(self.name())))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let input = one_array(&args)?;
        if input.data_type().is_null() {
            let mut out = VariantArrayBuilder::new(input.len());
            out.append_nulls(input.len());
            return Ok(ColumnarValue::Array(Arc::new(out.build().into_inner())));
        }
        let variants = VariantArray::try_new(input.as_ref())?;
        let mut out = VariantArrayBuilder::new(variants.len());
        for i in 0..variants.len() {
            if variants.is_null(i) {
                out.append_null();
                continue;
            }
            match variants.value(i) {
                Variant::Null => out.append_null(),
                v @ Variant::Object(_) => out.append_variant(v),
                _ => {
                    return Err(fail(
                        ErrorCode::InvalidCast,
                        "to_object takes a variant holding an object",
                    ));
                }
            }
        }
        Ok(ColumnarValue::Array(Arc::new(out.build().into_inner())))
    }
}

#[cfg(test)]
mod tests {
    use super::word;

    #[test]
    fn boolean_words_follow_snowflake() {
        for w in ["true", "T", "Yes", "y", "ON", "1"] {
            assert_eq!(word(w), Some(true), "{w}");
        }
        for w in ["false", "F", "No", "n", "OFF", "0"] {
            assert_eq!(word(w), Some(false), "{w}");
        }
        for w in ["", " true", "2", "Not valid", "tru"] {
            assert_eq!(word(w), None, "{w}");
        }
    }
}
