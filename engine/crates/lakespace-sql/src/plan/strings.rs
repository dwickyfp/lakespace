//! String, binary and regular-expression functions from Snowflake (batch 2
//! of the Snowflake function backlog) that DataFusion does not provide in
//! Snowflake's form. The lowering pass in [`super::functions`] fills every
//! optional argument with its default, so each internal function here has a
//! fixed number of arguments:
//!
//! - `CHR(n)` (`CHAR`): the character of a Unicode code point; 0 is the NUL
//!   character; a negative or invalid code point fails.
//! - `OCTET_LENGTH(x)`, `BIT_LENGTH(x)`: the bytes (bits) of a string's UTF-8
//!   form or of a binary value.
//! - `TRANSLATE(s, from, to)`: each character of `from` becomes the character
//!   of `to` at the same place, or is removed when `to` is shorter; a `to`
//!   longer than `from` fails.
//! - `BASE64_ENCODE(x [, max_line_length [, alphabet]])`: standard base64 with
//!   `=` padding; a line break after every `max_line_length` characters (0:
//!   none); `alphabet` replaces `+`, `/` and `=` in that order.
//!   `BASE64_DECODE_STRING`, `BASE64_DECODE_BINARY` `(s [, alphabet])` and their
//!   `TRY_` forms: line breaks are skipped, padding is required, and a decoded
//!   string must be UTF-8; the `TRY_` forms return `NULL` instead of failing.
//! - `HEX_ENCODE(x [, case])`: upper case (1, the default) or lower case (0).
//!   `HEX_DECODE_STRING`, `HEX_DECODE_BINARY` and their `TRY_` forms take
//!   either case.
//! - `MD5_NUMBER_UPPER64(x)`, `MD5_NUMBER_LOWER64(x)`: the high or low 64 bits
//!   of the MD5 digest as an unsigned number, `DECIMAL(20, 0)`.
//! - `SOUNDEX(s)`, `SOUNDEX_P123(s)`: American Soundex, a letter and three
//!   digits. Characters other than ASCII letters are skipped. `SOUNDEX`
//!   drops a second letter coded like the first (`Pfister` is `P236`);
//!   `SOUNDEX_P123` keeps it (`P123`). No letter gives an empty string.
//! - `STRTOK_TO_ARRAY(s [, delimiters])`: the non-empty tokens between any of
//!   the delimiter characters (default a space), as an `ARRAY(VARCHAR)`.
//! - `REGEXP_INSTR(s, pattern [, position [, occurrence [, option [,
//!   parameters [, group]]]]])` and `REGEXP_SUBSTR_ALL(s, pattern [, position
//!   [, occurrence [, parameters [, group]]]])`: Snowflake's arguments.
//!   Positions count characters from 1; `parameters` takes `c`, `i`, `m`, `e`
//!   and `s`; with `e` or a group the result is that group (1 by default),
//!   and a pattern without groups ignores `e`. `REGEXP_INSTR` returns 0 when
//!   there is no such match, the start (`option` 0) or the position after the
//!   end (`option` 1). `REGEXP_SUBSTR_ALL` returns the matches from the
//!   `occurrence`th on, `NULL` for a group the pattern does not have.
//! - `PARSE_URL(s [, permissive])`: the JSON text of an object with
//!   `fragment`, `host`, `parameters`, `path`, `port`, `query` and `scheme`;
//!   the lowering wraps it in `PARSE_JSON`. A URL without a scheme fails, or
//!   with `permissive` 1 gives `{"error": ...}`.
//!
//! `NULL` in any argument gives `NULL`. Error messages never contain the
//! values that failed.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, Decimal128Builder, Int64Builder, ListBuilder,
    StringBuilder,
};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field};
use base64::Engine as _;
use base64::alphabet::Alphabet;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use datafusion::common::Result as DfResult;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use regex::{Regex, RegexBuilder};

use crate::error::{ErrorCode, LakeSpaceError};

use super::semantics::lakespace;

/// The internal function each operation is registered under.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Op {
    Chr,
    OctetLength,
    BitLength,
    Translate,
    Base64Encode,
    Base64Decode { binary: bool, try_: bool },
    HexEncode,
    HexDecode { binary: bool, try_: bool },
    Md5Number { upper: bool },
    Soundex { p123: bool },
    StrtokToArray,
    RegexpInstr,
    RegexpSubstrAll,
    ParseUrl,
}

const ALL: &[Op] = &[
    Op::Chr,
    Op::OctetLength,
    Op::BitLength,
    Op::Translate,
    Op::Base64Encode,
    Op::Base64Decode {
        binary: false,
        try_: false,
    },
    Op::Base64Decode {
        binary: true,
        try_: false,
    },
    Op::Base64Decode {
        binary: false,
        try_: true,
    },
    Op::Base64Decode {
        binary: true,
        try_: true,
    },
    Op::HexEncode,
    Op::HexDecode {
        binary: false,
        try_: false,
    },
    Op::HexDecode {
        binary: true,
        try_: false,
    },
    Op::HexDecode {
        binary: false,
        try_: true,
    },
    Op::HexDecode {
        binary: true,
        try_: true,
    },
    Op::Md5Number { upper: true },
    Op::Md5Number { upper: false },
    Op::Soundex { p123: false },
    Op::Soundex { p123: true },
    Op::StrtokToArray,
    Op::RegexpInstr,
    Op::RegexpSubstrAll,
    Op::ParseUrl,
];

impl Op {
    /// The internal name, `lakespace$` and the canonical name in lower case.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Op::Chr => "lakespace$chr",
            Op::OctetLength => "lakespace$octet_length",
            Op::BitLength => "lakespace$bit_length",
            Op::Translate => "lakespace$translate",
            Op::Base64Encode => "lakespace$base64_encode",
            Op::Base64Decode {
                binary: false,
                try_: false,
            } => "lakespace$base64_decode_string",
            Op::Base64Decode {
                binary: true,
                try_: false,
            } => "lakespace$base64_decode_binary",
            Op::Base64Decode {
                binary: false,
                try_: true,
            } => "lakespace$try_base64_decode_string",
            Op::Base64Decode {
                binary: true,
                try_: true,
            } => "lakespace$try_base64_decode_binary",
            Op::HexEncode => "lakespace$hex_encode",
            Op::HexDecode {
                binary: false,
                try_: false,
            } => "lakespace$hex_decode_string",
            Op::HexDecode {
                binary: true,
                try_: false,
            } => "lakespace$hex_decode_binary",
            Op::HexDecode {
                binary: false,
                try_: true,
            } => "lakespace$try_hex_decode_string",
            Op::HexDecode {
                binary: true,
                try_: true,
            } => "lakespace$try_hex_decode_binary",
            Op::Md5Number { upper: true } => "lakespace$md5_number_upper64",
            Op::Md5Number { upper: false } => "lakespace$md5_number_lower64",
            Op::Soundex { p123: false } => "lakespace$soundex",
            Op::Soundex { p123: true } => "lakespace$soundex_p123",
            Op::StrtokToArray => "lakespace$strtok_to_array",
            Op::RegexpInstr => "lakespace$regexp_instr",
            Op::RegexpSubstrAll => "lakespace$regexp_substr_all",
            Op::ParseUrl => "lakespace$parse_url",
        }
    }

    /// The internal function for a canonical name.
    pub(crate) fn of(canonical: &str) -> Option<Op> {
        let internal = format!("lakespace${}", canonical.to_ascii_lowercase());
        ALL.iter().copied().find(|op| op.name() == internal)
    }

    fn arity(self) -> usize {
        match self {
            Op::Chr
            | Op::OctetLength
            | Op::BitLength
            | Op::HexDecode { .. }
            | Op::Md5Number { .. }
            | Op::Soundex { .. } => 1,
            Op::Base64Decode { .. } | Op::HexEncode | Op::StrtokToArray | Op::ParseUrl => 2,
            Op::Translate | Op::Base64Encode => 3,
            Op::RegexpSubstrAll => 6,
            Op::RegexpInstr => 7,
        }
    }

    fn returns(self) -> DataType {
        match self {
            Op::OctetLength | Op::BitLength | Op::RegexpInstr => DataType::Int64,
            Op::Base64Decode { binary: true, .. } | Op::HexDecode { binary: true, .. } => {
                DataType::Binary
            }
            Op::Md5Number { .. } => DataType::Decimal128(20, 0),
            Op::StrtokToArray | Op::RegexpSubstrAll => {
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
            }
            _ => DataType::Utf8,
        }
    }

    /// The canonical name, for messages.
    fn public(self) -> &'static str {
        self.name().trim_start_matches("lakespace$")
    }
}

pub(crate) fn udfs() -> Vec<ScalarUDF> {
    ALL.iter()
        .map(|&op| {
            ScalarUDF::new_from_impl(StringFunction {
                op,
                signature: Signature::any(op.arity(), Volatility::Immutable),
            })
        })
        .collect()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct StringFunction {
    op: Op,
    signature: Signature,
}

fn fail(code: ErrorCode, message: impl Into<String>) -> datafusion::error::DataFusionError {
    lakespace(LakeSpaceError::new(code, message))
}

/// `a` as `to`, failing with a message that names the function, not the value.
fn as_type(a: &ArrayRef, to: &DataType, op: Op, wants: &str) -> DfResult<ArrayRef> {
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(a, to, &options).map_err(|_| {
        fail(
            ErrorCode::TypeMismatch,
            format!("{} takes {wants}", op.public()),
        )
    })
}

/// Each value as text (`None` for NULL).
fn texts(a: &ArrayRef, op: Op) -> DfResult<Vec<Option<String>>> {
    let a = as_type(a, &DataType::Utf8, op, "text")?;
    Ok(a.as_string::<i32>()
        .iter()
        .map(|v| v.map(str::to_owned))
        .collect())
}

/// Each value's bytes: a string's UTF-8 form or a binary value.
fn bytes(a: &ArrayRef, op: Op) -> DfResult<Vec<Option<Vec<u8>>>> {
    let a = match a.data_type() {
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            as_type(a, &DataType::Binary, op, "text or binary")?
        }
        DataType::FixedSizeBinary(_) => as_type(a, &DataType::Binary, op, "text or binary")?,
        _ => {
            let text = as_type(a, &DataType::Utf8, op, "text or binary")?;
            as_type(&text, &DataType::Binary, op, "text or binary")?
        }
    };
    Ok(a.as_binary::<i32>()
        .iter()
        .map(|v| v.map(<[u8]>::to_vec))
        .collect())
}

fn integers(a: &ArrayRef, op: Op) -> DfResult<Vec<Option<i64>>> {
    let a = as_type(a, &DataType::Int64, op, "a number")?;
    Ok(a.as_primitive::<arrow::datatypes::Int64Type>()
        .iter()
        .collect())
}

impl ScalarUDFImpl for StringFunction {
    fn name(&self) -> &str {
        self.op.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(self.op.returns())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let a: Vec<ArrayRef> = args
            .args
            .iter()
            .map(|v| v.to_array(rows))
            .collect::<DfResult<_>>()?;
        let op = self.op;
        let out: ArrayRef = match op {
            Op::Chr => {
                let mut b = StringBuilder::new();
                for code in integers(&a[0], op)? {
                    match code {
                        None => b.append_null(),
                        Some(code) => b.append_value(chr(code)?.to_string()),
                    }
                }
                Arc::new(b.finish())
            }
            Op::OctetLength | Op::BitLength => {
                let scale = if op == Op::BitLength { 8 } else { 1 };
                let mut b = Int64Builder::new();
                for v in bytes(&a[0], op)? {
                    b.append_option(v.map(|v| v.len() as i64 * scale));
                }
                Arc::new(b.finish())
            }
            Op::Translate => {
                let (s, from, to) = (texts(&a[0], op)?, texts(&a[1], op)?, texts(&a[2], op)?);
                let mut b = StringBuilder::new();
                for i in 0..rows {
                    match (&s[i], &from[i], &to[i]) {
                        (Some(s), Some(from), Some(to)) => b.append_value(translate(s, from, to)?),
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            Op::Base64Encode => {
                let (x, width, alphabet) =
                    (bytes(&a[0], op)?, integers(&a[1], op)?, texts(&a[2], op)?);
                let mut b = StringBuilder::new();
                for i in 0..rows {
                    match (&x[i], width[i], &alphabet[i]) {
                        (Some(x), Some(width), Some(alphabet)) => {
                            b.append_value(base64_encode(x, width, alphabet)?)
                        }
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            Op::Base64Decode { binary, try_ } => {
                let (x, alphabet) = (texts(&a[0], op)?, texts(&a[1], op)?);
                let decoded = (0..rows).map(|i| match (&x[i], &alphabet[i]) {
                    (Some(x), Some(alphabet)) => {
                        base64_decode(x, alphabet).map(Some).or_else(|e| {
                            if try_ && e.0 != ErrorCode::InvalidProperty {
                                Ok(None)
                            } else {
                                Err(fail(e.0, e.1))
                            }
                        })
                    }
                    _ => Ok(None),
                });
                decoded_array(decoded, binary, try_, op)?
            }
            Op::HexEncode => {
                let (x, case) = (bytes(&a[0], op)?, integers(&a[1], op)?);
                let mut b = StringBuilder::new();
                for i in 0..rows {
                    match (&x[i], case[i]) {
                        (Some(x), Some(1)) => b.append_value(hex_encode(x, true)),
                        (Some(x), Some(0)) => b.append_value(hex_encode(x, false)),
                        (Some(_), Some(_)) => {
                            return Err(fail(
                                ErrorCode::InvalidProperty,
                                "hex_encode takes case 1 (upper) or 0 (lower)",
                            ));
                        }
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            Op::HexDecode { binary, try_ } => {
                let x = texts(&a[0], op)?;
                let decoded = x.into_iter().map(|x| match x {
                    None => Ok(None),
                    Some(x) => match hex_decode(x.trim()) {
                        Some(v) => Ok(Some(v)),
                        None if try_ => Ok(None),
                        None => Err(fail(
                            ErrorCode::InvalidCast,
                            format!("{} takes hexadecimal digits in pairs", op.public()),
                        )),
                    },
                });
                decoded_array(decoded, binary, try_, op)?
            }
            Op::Md5Number { upper } => {
                let mut b = Decimal128Builder::new();
                for digest in bytes(&a[0], op)? {
                    match digest {
                        None => b.append_null(),
                        Some(d) if d.len() == 16 => {
                            let half: [u8; 8] = if upper {
                                d[..8].try_into().unwrap_or_default()
                            } else {
                                d[8..].try_into().unwrap_or_default()
                            };
                            b.append_value(i128::from(u64::from_be_bytes(half)));
                        }
                        Some(_) => {
                            return Err(fail(ErrorCode::Internal, "an MD5 digest has 16 bytes"));
                        }
                    }
                }
                Arc::new(b.finish().with_precision_and_scale(20, 0)?)
            }
            Op::Soundex { p123 } => {
                let mut b = StringBuilder::new();
                for s in texts(&a[0], op)? {
                    match s {
                        None => b.append_null(),
                        Some(s) => b.append_value(soundex(&s, p123)),
                    }
                }
                Arc::new(b.finish())
            }
            Op::StrtokToArray => {
                let (s, delimiters) = (texts(&a[0], op)?, texts(&a[1], op)?);
                let mut b = ListBuilder::new(StringBuilder::new());
                for i in 0..rows {
                    match (&s[i], &delimiters[i]) {
                        (Some(s), Some(d)) => {
                            for token in s.split(|c| d.contains(c)).filter(|t| !t.is_empty()) {
                                b.values().append_value(token);
                            }
                            b.append(true);
                        }
                        _ => b.append(false),
                    }
                }
                Arc::new(b.finish())
            }
            Op::RegexpInstr | Op::RegexpSubstrAll => regexp(op, &a, rows)?,
            Op::ParseUrl => {
                let (s, permissive) = (texts(&a[0], op)?, integers(&a[1], op)?);
                let mut b = StringBuilder::new();
                for i in 0..rows {
                    match (&s[i], permissive[i]) {
                        (Some(s), Some(permissive)) => match parse_url(s) {
                            Ok(object) => b.append_value(object.to_string()),
                            Err(problem) if permissive == 1 => {
                                b.append_value(serde_json::json!({ "error": problem }).to_string())
                            }
                            Err(problem) if permissive == 0 => {
                                return Err(fail(
                                    ErrorCode::InvalidCast,
                                    format!("Error parsing URL: {problem}"),
                                ));
                            }
                            Err(_) => {
                                return Err(fail(
                                    ErrorCode::InvalidProperty,
                                    "parse_url takes permissive 0 or 1",
                                ));
                            }
                        },
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
        };
        Ok(ColumnarValue::Array(out))
    }
}

/// Decoded bytes as `BINARY`, or as text that must be UTF-8.
fn decoded_array(
    values: impl Iterator<Item = DfResult<Option<Vec<u8>>>>,
    binary: bool,
    try_: bool,
    op: Op,
) -> DfResult<ArrayRef> {
    if binary {
        let mut b = BinaryBuilder::new();
        for v in values {
            b.append_option(v?);
        }
        return Ok(Arc::new(b.finish()));
    }
    let mut b = StringBuilder::new();
    for v in values {
        match v?.map(String::from_utf8) {
            None => b.append_null(),
            Some(Ok(s)) => b.append_value(s),
            Some(Err(_)) if try_ => b.append_null(),
            Some(Err(_)) => {
                return Err(fail(
                    ErrorCode::InvalidCast,
                    format!("{} decoded bytes that are not UTF-8 text", op.public()),
                ));
            }
        }
    }
    Ok(Arc::new(b.finish()))
}

fn hex_encode(x: &[u8], upper: bool) -> String {
    let digits: &[u8; 16] = if upper {
        b"0123456789ABCDEF"
    } else {
        b"0123456789abcdef"
    };
    x.iter()
        .flat_map(|b| {
            [
                digits[(b >> 4) as usize] as char,
                digits[(b & 15) as usize] as char,
            ]
        })
        .collect()
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    let s = s.as_bytes();
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let digit = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    s.chunks(2)
        .map(|p| Some(digit(p[0])? << 4 | digit(p[1])?))
        .collect()
}

fn chr(code: i64) -> DfResult<char> {
    u32::try_from(code)
        .ok()
        .and_then(char::from_u32)
        .ok_or_else(|| fail(ErrorCode::InvalidProperty, "invalid character code in chr"))
}

fn translate(s: &str, from: &str, to: &str) -> DfResult<String> {
    let from: Vec<char> = from.chars().collect();
    let to: Vec<char> = to.chars().collect();
    if to.len() > from.len() {
        return Err(fail(
            ErrorCode::InvalidProperty,
            "translate's target alphabet is longer than its source alphabet",
        ));
    }
    Ok(s.chars()
        .filter_map(|c| match from.iter().position(|f| *f == c) {
            Some(i) => to.get(i).copied(),
            None => Some(c),
        })
        .collect())
}

/// Snowflake's alphabet argument: up to three ASCII characters replacing
/// `+`, `/` and `=`.
fn alphabet(spec: &str) -> Result<[u8; 3], (ErrorCode, String)> {
    let mut out = *b"+/=";
    if spec.len() > 3 || !spec.is_ascii() {
        return Err((
            ErrorCode::InvalidProperty,
            "a base64 alphabet is at most three ASCII characters".into(),
        ));
    }
    for (i, c) in spec.bytes().enumerate() {
        out[i] = c;
    }
    let standard = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    if standard.iter().any(|c| out.contains(c))
        || out[0] == out[1]
        || out[2] == out[0]
        || out[2] == out[1]
    {
        return Err((
            ErrorCode::InvalidProperty,
            "a base64 alphabet needs three characters that are not letters or digits and differ"
                .into(),
        ));
    }
    Ok(out)
}

fn engine(alphabet: [u8; 3]) -> Result<GeneralPurpose, (ErrorCode, String)> {
    let mut chars = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789".to_vec();
    chars.extend_from_slice(&alphabet[..2]);
    let alphabet = std::str::from_utf8(&chars)
        .ok()
        .and_then(|s| Alphabet::new(s).ok())
        .ok_or((
            ErrorCode::InvalidProperty,
            "a base64 alphabet needs printable characters".into(),
        ))?;
    Ok(GeneralPurpose::new(
        &alphabet,
        GeneralPurposeConfig::new()
            .with_encode_padding(false)
            .with_decode_padding_mode(DecodePaddingMode::Indifferent),
    ))
}

fn base64_encode(x: &[u8], width: i64, spec: &str) -> DfResult<String> {
    if width < 0 {
        return Err(fail(
            ErrorCode::InvalidProperty,
            "base64_encode takes a max_line_length of 0 or more",
        ));
    }
    let chars = alphabet(spec).map_err(|(c, m)| fail(c, m))?;
    let mut text = engine(chars).map_err(|(c, m)| fail(c, m))?.encode(x);
    while text.len() % 4 != 0 {
        text.push(chars[2] as char);
    }
    if width == 0 {
        return Ok(text);
    }
    let lines: Vec<&str> = text
        .as_bytes()
        .chunks(width as usize)
        .map(|c| std::str::from_utf8(c).unwrap_or_default())
        .collect();
    Ok(lines.join("\n"))
}

fn base64_decode(x: &str, spec: &str) -> Result<Vec<u8>, (ErrorCode, String)> {
    let chars = alphabet(spec)?;
    let mut body: Vec<u8> = x.bytes().filter(|c| !matches!(c, b'\n' | b'\r')).collect();
    if !body.len().is_multiple_of(4) {
        return Err((ErrorCode::InvalidCast, "base64 text must be padded".into()));
    }
    while body.last() == Some(&chars[2]) {
        body.pop();
    }
    engine(chars)?
        .decode(&body)
        .map_err(|_| (ErrorCode::InvalidCast, "the text is not base64".into()))
}

/// American Soundex; see the module documentation.
fn soundex(s: &str, p123: bool) -> String {
    fn code(c: u8) -> u8 {
        match c {
            b'B' | b'F' | b'P' | b'V' => b'1',
            b'C' | b'G' | b'J' | b'K' | b'Q' | b'S' | b'X' | b'Z' => b'2',
            b'D' | b'T' => b'3',
            b'L' => b'4',
            b'M' | b'N' => b'5',
            b'R' => b'6',
            b'H' | b'W' => b'-',
            _ => b'0',
        }
    }
    let mut letters = s
        .bytes()
        .filter(u8::is_ascii_alphabetic)
        .map(|c| c.to_ascii_uppercase());
    let Some(first) = letters.next() else {
        return String::new();
    };
    let mut out = vec![first];
    let mut last = if p123 { b'0' } else { code(first) };
    for c in letters {
        match code(c) {
            // H and W separate nothing: the code before them stays.
            b'-' => {}
            b'0' => last = b'0',
            d if d == last => {}
            d => {
                out.push(d);
                last = d;
                if out.len() == 4 {
                    break;
                }
            }
        }
    }
    out.resize(4, b'0');
    String::from_utf8(out).unwrap_or_default()
}

/// Snowflake's regular-expression parameters as a compiled pattern and
/// whether a group is extracted.
fn compile(pattern: &str, parameters: &str, op: Op) -> DfResult<(Regex, bool)> {
    let mut b = RegexBuilder::new(pattern);
    let mut extract = false;
    for p in parameters.chars() {
        match p {
            'c' => {
                b.case_insensitive(false);
            }
            'i' => {
                b.case_insensitive(true);
            }
            'm' => {
                b.multi_line(true);
            }
            's' => {
                b.dot_matches_new_line(true);
            }
            'e' => extract = true,
            _ => {
                return Err(fail(
                    ErrorCode::InvalidProperty,
                    format!("{} takes the parameters c, i, m, e and s", op.public()),
                ));
            }
        }
    }
    let re = b.build().map_err(|_| {
        fail(
            ErrorCode::InvalidProperty,
            format!("{} takes a valid regular expression", op.public()),
        )
    })?;
    Ok((re, extract))
}

/// `REGEXP_INSTR` and `REGEXP_SUBSTR_ALL`. Arguments: subject, pattern,
/// position, occurrence, [option,] parameters, group (0: none given).
fn regexp(op: Op, a: &[ArrayRef], rows: usize) -> DfResult<ArrayRef> {
    let instr = op == Op::RegexpInstr;
    let (subject, pattern) = (texts(&a[0], op)?, texts(&a[1], op)?);
    let (position, occurrence) = (integers(&a[2], op)?, integers(&a[3], op)?);
    let option = if instr {
        integers(&a[4], op)?
    } else {
        vec![Some(0); rows]
    };
    let rest = if instr { 5 } else { 4 };
    let (parameters, group) = (texts(&a[rest], op)?, integers(&a[rest + 1], op)?);
    let mut compiled: HashMap<(String, String), (Regex, bool)> = HashMap::new();
    let mut numbers = Int64Builder::new();
    let mut lists = ListBuilder::new(StringBuilder::new());
    for i in 0..rows {
        let (Some(s), Some(p), Some(pos), Some(occ), Some(opt), Some(params), Some(g)) = (
            &subject[i],
            &pattern[i],
            position[i],
            occurrence[i],
            option[i],
            &parameters[i],
            group[i],
        ) else {
            numbers.append_null();
            lists.append(false);
            continue;
        };
        if pos < 1 || occ < 1 || g < 0 || !matches!(opt, 0 | 1) {
            return Err(fail(
                ErrorCode::InvalidProperty,
                format!(
                    "{} takes a position and an occurrence of 1 or more{}",
                    op.public(),
                    if instr {
                        " and an option of 0 or 1"
                    } else {
                        ""
                    }
                ),
            ));
        }
        let key = (p.clone(), params.clone());
        if !compiled.contains_key(&key) {
            let value = compile(p, params, op)?;
            compiled.insert(key.clone(), value);
        }
        let (re, extract) = &compiled[&key];
        let groups = re.captures_len() - 1;
        // A group given or `e`: that group, the first by default; a pattern
        // without groups ignores `e`.
        let wanted = if g > 0 {
            Some(g as usize)
        } else if *extract && groups > 0 {
            Some(1)
        } else {
            None
        };
        if wanted.is_some_and(|w| w > groups) {
            numbers.append_null();
            lists.append(false);
            continue;
        }
        // The byte offset of character `pos` (1-based).
        let start = s
            .char_indices()
            .map(|(b, _)| b)
            .chain(std::iter::once(s.len()))
            .nth((pos - 1) as usize);
        let mut found: Vec<Option<(usize, usize)>> = Vec::new();
        if let Some(mut at) = start {
            while at <= s.len() {
                let Some(caps) = re.captures_at(s, at) else {
                    break;
                };
                let whole = caps
                    .get(0)
                    .map(|m| (m.start(), m.end()))
                    .unwrap_or((at, at));
                found.push(match wanted {
                    Some(w) => caps.get(w).map(|m| (m.start(), m.end())),
                    None => Some(whole),
                });
                // An empty match moves on by one character.
                at = if whole.1 > whole.0 {
                    whole.1
                } else {
                    match s[whole.1..].chars().next() {
                        Some(c) => whole.1 + c.len_utf8(),
                        None => break,
                    }
                };
            }
        }
        let from = (occ - 1) as usize;
        if instr {
            let at = found.get(from).copied().flatten().map(|(b, e)| {
                let byte = if opt == 0 { b } else { e };
                s[..byte].chars().count() as i64 + 1
            });
            numbers.append_value(at.unwrap_or(0));
        } else {
            for m in found.iter().skip(from) {
                match m {
                    Some((b, e)) => lists.values().append_value(&s[*b..*e]),
                    None => lists.values().append_null(),
                }
            }
            lists.append(true);
        }
    }
    Ok(if instr {
        Arc::new(numbers.finish())
    } else {
        Arc::new(lists.finish())
    })
}

/// A URL as Snowflake's `PARSE_URL` object, or the reason it is not one.
fn parse_url(s: &str) -> Result<serde_json::Value, &'static str> {
    use serde_json::{Map, Value};
    let colon = s.find(':').ok_or("scheme not specified")?;
    let scheme = &s[..colon];
    let valid = scheme
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic())
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
    if !valid {
        return Err("scheme not specified");
    }
    let rest = &s[colon + 1..];
    let (rest, fragment) = match rest.split_once('#') {
        Some((r, f)) => (r, Some(f)),
        None => (rest, None),
    };
    let (rest, query) = match rest.split_once('?') {
        Some((r, q)) => (r, Some(q)),
        None => (rest, None),
    };
    let (host, port, path) = match rest.strip_prefix("//") {
        Some(after) => {
            let (authority, path) = match after.split_once('/') {
                Some((a, p)) => (a, Some(p)),
                None => (after, None),
            };
            // A port is the digits after the last colon past any user info.
            let tail = authority.rfind('@').map_or(0, |i| i + 1);
            let (host, port) = match authority[tail..].rfind(':') {
                Some(i)
                    if authority[tail + i + 1..]
                        .chars()
                        .all(|c| c.is_ascii_digit()) =>
                {
                    (
                        &authority[..tail + i],
                        Some(&authority[tail + i + 1..]).filter(|p| !p.is_empty()),
                    )
                }
                _ => (authority, None),
            };
            (Some(host), port, path)
        }
        None => (None, None, Some(rest)),
    };
    let parameters = query.map(|q| {
        let mut m = Map::new();
        for pair in q.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            m.insert(k.to_owned(), Value::String(v.to_owned()));
        }
        Value::Object(m)
    });
    let text = |v: Option<&str>| v.map_or(Value::Null, |v| Value::String(v.to_owned()));
    let mut object = Map::new();
    object.insert("fragment".into(), text(fragment));
    object.insert("host".into(), text(host));
    object.insert("parameters".into(), parameters.unwrap_or(Value::Null));
    object.insert("path".into(), text(path));
    object.insert("port".into(), text(port));
    object.insert("query".into(), text(query));
    object.insert("scheme".into(), Value::String(scheme.to_owned()));
    Ok(Value::Object(object))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn soundex_follows_snowflake_examples() {
        for (s, p123, want) in [
            ("Marks", false, "M620"),
            ("Marx", false, "M620"),
            ("I love rock and roll music.", false, "I416"),
            ("I leave a rock wherever I go.", false, "I416"),
            ("Pfister", false, "P236"),
            ("Pfister", true, "P123"),
            ("LLoyd", false, "L300"),
            ("Lloyd", true, "L430"),
            ("Marsha", false, "M620"),
            ("Marcia", false, "M620"),
            ("", false, ""),
            ("42", false, ""),
            ("Ashcraft", false, "A261"),
        ] {
            assert_eq!(soundex(s, p123), want, "{s} {p123}");
        }
    }

    #[test]
    fn base64_follows_snowflake_examples() {
        assert_eq!(base64_encode(b"Snowflake", 0, "").unwrap(), "U25vd2ZsYWtl");
        assert_eq!(base64_encode(b"HELLO", 0, "").unwrap(), "SEVMTE8=");
        assert_eq!(base64_encode(b"HELP", 0, "").unwrap(), "SEVMUA==");
        assert_eq!(
            base64_encode("Snowflake ❄❄❄ Snowman ☃☃☃".as_bytes(), 32, "$").unwrap(),
            "U25vd2ZsYWtlIOKdhOKdhOKdhCBTbm93\nbWFuIOKYg$KYg$KYgw=="
        );
        let v = "ABCDEFGHIJKLMNOPQRSTUVWXYZ!@#$%^&*()abcdefghijklmnopqrstuvwzyz1234567890[]{};:,./<>?-=~";
        let encoded = base64_encode(v.as_bytes(), 0, "$").unwrap();
        assert_eq!(
            encoded,
            "QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVohQCMkJV4mKigpYWJjZGVmZ2hpamtsbW5vcHFyc3R1dnd6eXoxMjM0NTY3ODkwW117fTs6LC4vPD4/LT1$"
        );
        assert_eq!(base64_decode(&encoded, "$").unwrap(), v.as_bytes());
        let wrapped = base64_encode("Snowflake ❄❄❄ Snowman ☃☃☃".as_bytes(), 32, "$").unwrap();
        assert_eq!(
            base64_decode(&wrapped, "$").unwrap(),
            "Snowflake ❄❄❄ Snowman ☃☃☃".as_bytes()
        );
        assert!(base64_decode("127", "").is_err());
        assert!(alphabet("ab").is_err());
        assert!(alphabet("++").is_err());
    }

    #[test]
    fn urls_follow_snowflake_examples() {
        let parsed = |s| parse_url(s).unwrap().to_string();
        assert_eq!(
            parsed("mailto:abc@xyz.com"),
            r#"{"fragment":null,"host":null,"parameters":null,"path":"abc@xyz.com","port":null,"query":null,"scheme":"mailto"}"#
        );
        assert_eq!(
            parsed("https://www.snowflake.com/"),
            r#"{"fragment":null,"host":"www.snowflake.com","parameters":null,"path":"","port":null,"query":null,"scheme":"https"}"#
        );
        assert_eq!(
            parsed("http://USER:PASS@EXAMPLE.INT:4345/HELLO.PHP?USER=1"),
            r#"{"fragment":null,"host":"USER:PASS@EXAMPLE.INT","parameters":{"USER":"1"},"path":"HELLO.PHP","port":"4345","query":"USER=1","scheme":"http"}"#
        );
        assert_eq!(
            parse_url("example.int/hello.php?user=12#nofragment"),
            Err("scheme not specified")
        );
    }

    #[test]
    fn translate_and_chr() {
        assert_eq!(translate("peña", "ñ", "n").unwrap(), "pena");
        assert_eq!(translate("❄a❄bX❄dYZ❄", "XYZ❄", "cef").unwrap(), "abcdef");
        assert!(translate("a", "a", "bc").is_err());
        assert_eq!(chr(8364).unwrap(), '€');
        assert_eq!(chr(0).unwrap(), '\0');
        assert!(chr(-1).is_err());
        assert!(chr(999_999_999_999).is_err());
    }
}
