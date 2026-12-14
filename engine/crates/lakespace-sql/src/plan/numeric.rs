//! Snowflake's numeric, bitwise, conditional and data generation functions
//! that DataFusion does not have under Snowflake's meaning (batch 4 of the
//! Snowflake function backlog). The trigonometric functions, `CBRT`, `COT`,
//! `DEGREES`, `RADIANS` and `PI` are DataFusion's; `BOOLAND`, `BOOLOR`,
//! `BOOLXOR`, `BOOLNOT`, `REGR_VALX`, `REGR_VALY` and `SQUARE` lower to
//! expressions (`plan/functions.rs`).
//!
//! - `GREATEST_IGNORE_NULLS` and `LEAST_IGNORE_NULLS` are DataFusion's
//!   `greatest` and `least`, which skip `NULL`s (LakeSpace's `GREATEST` and
//!   `LEAST` do not).
//! - `FACTORIAL(n)` takes an integer from 0 to 33 and returns
//!   `DECIMAL(38, 0)`.
//! - `WIDTH_BUCKET(x, min, max, n)`: 0 below `min`, `n + 1` at or above
//!   `max`, buckets of equal width between; a `min` above `max` counts down.
//! - The bit functions take integers (other numbers are rounded to one) and
//!   return `BIGINT`: 64-bit, where Snowflake's shifts return 128 bits.
//!   `GETBIT` takes positions 0 to 127; a position past 63 reads the sign.
//!   `BINARY` arguments and the `padside` argument are not supported yet.
//! - `UNIFORM`, `NORMAL`, `ZIPF` and `RANDSTR` are a pure function of their
//!   `gen` argument: a constant gives the same value on every row, `RANDOM()`
//!   a new one. The value for a given `gen` is LakeSpace's own (SplitMix64),
//!   not Snowflake's.
//!
//! Errors never quote the value that failed.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Decimal128Array, Float64Array, Int64Array, StringBuilder,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef, Float64Type, Int64Type};
use datafusion::common::Result as DfResult;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

use crate::error::{ErrorCode, LakeSpaceError};

use super::semantics::lakespace;

/// The functions this module registers on a LakeSpace session.
pub(crate) fn udfs() -> Vec<ScalarUDF> {
    let mut out = vec![
        ScalarUDF::new_from_impl(IgnoreNulls {
            name: "greatest_ignore_nulls",
            inner: datafusion::functions::core::greatest(),
        }),
        ScalarUDF::new_from_impl(IgnoreNulls {
            name: "least_ignore_nulls",
            inner: datafusion::functions::core::least(),
        }),
    ];
    out.extend(Op::ALL.into_iter().map(|op| {
        ScalarUDF::new_from_impl(Numeric {
            op,
            signature: Signature::variadic_any(Volatility::Immutable),
        })
    }));
    out
}

fn fail(code: ErrorCode, message: impl Into<String>) -> datafusion::error::DataFusionError {
    lakespace(LakeSpaceError::new(code, message))
}

/// DataFusion's `greatest` or `least` under another name.
#[derive(Debug, PartialEq, Eq, Hash)]
struct IgnoreNulls {
    name: &'static str,
    inner: Arc<ScalarUDF>,
}

impl ScalarUDFImpl for IgnoreNulls {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let field = self.inner.return_field_from_args(args)?;
        Ok(Arc::new(field.as_ref().clone().with_name(self.name)))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DfResult<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Op {
    Factorial,
    WidthBucket,
    BitAnd,
    BitOr,
    BitXor,
    BitNot,
    ShiftLeft,
    ShiftRight,
    GetBit,
    Uniform,
    Normal,
    Zipf,
    Randstr,
}

impl Op {
    const ALL: [Op; 13] = [
        Op::Factorial,
        Op::WidthBucket,
        Op::BitAnd,
        Op::BitOr,
        Op::BitXor,
        Op::BitNot,
        Op::ShiftLeft,
        Op::ShiftRight,
        Op::GetBit,
        Op::Uniform,
        Op::Normal,
        Op::Zipf,
        Op::Randstr,
    ];

    fn name(self) -> &'static str {
        match self {
            Op::Factorial => "factorial",
            Op::WidthBucket => "width_bucket",
            Op::BitAnd => "bitand",
            Op::BitOr => "bitor",
            Op::BitXor => "bitxor",
            Op::BitNot => "bitnot",
            Op::ShiftLeft => "bitshiftleft",
            Op::ShiftRight => "bitshiftright",
            Op::GetBit => "getbit",
            Op::Uniform => "uniform",
            Op::Normal => "normal",
            Op::Zipf => "zipf",
            Op::Randstr => "randstr",
        }
    }

    fn arity(self) -> usize {
        match self {
            Op::Factorial | Op::BitNot => 1,
            Op::WidthBucket => 4,
            Op::Uniform | Op::Normal | Op::Zipf => 3,
            _ => 2,
        }
    }

    fn is_bitwise(self) -> bool {
        matches!(
            self,
            Op::BitAnd | Op::BitOr | Op::BitXor | Op::BitNot | Op::ShiftLeft | Op::ShiftRight
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Numeric {
    op: Op,
    signature: Signature,
}

fn is_integer(t: &DataType) -> bool {
    t.is_integer() || matches!(t, DataType::Decimal128(_, 0) | DataType::Decimal256(_, 0))
}

impl Numeric {
    fn takes(&self, what: &str) -> datafusion::error::DataFusionError {
        fail(
            ErrorCode::TypeMismatch,
            format!("{} takes {what}", self.op.name()),
        )
    }

    fn out_of_range(&self, what: &str) -> datafusion::error::DataFusionError {
        fail(
            ErrorCode::InvalidProperty,
            format!("{} {what}", self.op.name()),
        )
    }

    /// Integers, other numbers rounded to the nearest one.
    fn integers(&self, a: &ArrayRef) -> DfResult<Int64Array> {
        let t = a.data_type();
        if t.is_null() || t.is_integer() {
            return Ok(cast(a, &DataType::Int64)?
                .as_primitive::<Int64Type>()
                .clone());
        }
        let x = cast(a, &DataType::Float64)?;
        x.as_primitive::<Float64Type>()
            .iter()
            .map(|x| {
                x.map(|x| {
                    let r = x.round();
                    if r.is_finite() && r >= i64::MIN as f64 && r < i64::MAX as f64 {
                        Ok(r as i64)
                    } else {
                        Err(self.out_of_range("got a number outside BIGINT"))
                    }
                })
                .transpose()
            })
            .collect()
    }

    fn floats(a: &ArrayRef) -> DfResult<Float64Array> {
        Ok(cast(a, &DataType::Float64)?
            .as_primitive::<Float64Type>()
            .clone())
    }

    /// The `gen` argument as a 64-bit seed.
    fn seeds(a: &ArrayRef) -> DfResult<Vec<Option<u64>>> {
        let t = a.data_type();
        if t.is_null() || t.is_integer() {
            let x = cast(a, &DataType::Int64)?;
            return Ok(x
                .as_primitive::<Int64Type>()
                .iter()
                .map(|x| x.map(|x| x as u64))
                .collect());
        }
        Ok(Self::floats(a)?
            .iter()
            .map(|x| x.map(f64::to_bits))
            .collect())
    }
}

/// SplitMix64: a small, well-mixed generator; one stream per seed.
struct Stream(u64);

impl Stream {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in [0, 1).
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 * (1.0 / (1u64 << 53) as f64)
    }
}

/// Zipf sampling by rejection-inversion (Hörmann and Derflinger, 1996), as
/// Apache Commons RNG implements it; O(1) memory for any `n`.
struct Zipf {
    s: f64,
    n: f64,
    h_x1: f64,
    h_n: f64,
    cut: f64,
}

fn helper1(x: f64) -> f64 {
    if x.abs() > 1e-8 {
        x.ln_1p() / x
    } else {
        1.0 - x * (0.5 - x * (1.0 / 3.0 - 0.25 * x))
    }
}

fn helper2(x: f64) -> f64 {
    if x.abs() > 1e-8 {
        x.exp_m1() / x
    } else {
        1.0 + x * 0.5 * (1.0 + x / 3.0 * (1.0 + 0.25 * x))
    }
}

impl Zipf {
    fn new(s: f64, n: i64) -> Self {
        let mut z = Zipf {
            s,
            n: n as f64,
            h_x1: 0.0,
            h_n: 0.0,
            cut: 0.0,
        };
        z.h_x1 = z.h_integral(1.5) - 1.0;
        z.h_n = z.h_integral(z.n + 0.5);
        z.cut = 2.0 - z.h_integral_inv(z.h_integral(2.5) - z.h(2.0));
        z
    }

    fn h(&self, x: f64) -> f64 {
        (-self.s * x.ln()).exp()
    }

    fn h_integral(&self, x: f64) -> f64 {
        let log_x = x.ln();
        helper2((1.0 - self.s) * log_x) * log_x
    }

    fn h_integral_inv(&self, x: f64) -> f64 {
        let t = (x * (1.0 - self.s)).max(-1.0);
        (helper1(t) * x).exp()
    }

    fn sample(&self, rng: &mut Stream) -> i64 {
        loop {
            let u = self.h_n + rng.unit() * (self.h_x1 - self.h_n);
            let x = self.h_integral_inv(u);
            let k = (x + 0.5).floor().clamp(1.0, self.n);
            if k - x <= self.cut || u >= self.h_integral(k + 0.5) - self.h(k) {
                return k as i64;
            }
        }
    }
}

const ALPHABET: &[u8; 62] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
const RANDSTR_MAX: i64 = 16 * 1024 * 1024;
const ZIPF_MAX: i64 = 16_777_215;

impl ScalarUDFImpl for Numeric {
    fn name(&self) -> &str {
        self.op.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(match self.op {
            Op::Factorial => DataType::Decimal128(38, 0),
            Op::Normal => DataType::Float64,
            Op::Randstr => DataType::Utf8,
            Op::Uniform if !(is_integer(&arg_types[0]) && is_integer(&arg_types[1])) => {
                DataType::Float64
            }
            _ => DataType::Int64,
        })
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let types: Vec<DataType> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let op = self.op;
        if op.is_bitwise() && types.len() == 3 && op != Op::BitNot {
            return Err(fail(
                ErrorCode::FeatureUnsupported,
                format!("{} with padside is not supported yet", op.name()),
            ));
        }
        if types.len() != op.arity() {
            return Err(fail(
                ErrorCode::SyntaxError,
                format!("{} takes {} arguments", op.name(), op.arity()),
            ));
        }
        if op.is_bitwise()
            && types.iter().any(|t| {
                matches!(
                    t,
                    DataType::Binary | DataType::LargeBinary | DataType::BinaryView
                )
            })
        {
            return Err(lakespace(
                LakeSpaceError::new(
                    ErrorCode::FeatureUnsupported,
                    format!("{} on BINARY values is not supported yet", op.name()),
                )
                .with_hint("use integers"),
            ));
        }
        let numeric = |t: &DataType| t.is_numeric() || t.is_null();
        match op {
            Op::Factorial if !(is_integer(&types[0]) || types[0].is_null()) => {
                return Err(self.takes("an integer"));
            }
            _ if !types.iter().all(numeric) => return Err(self.takes("numbers")),
            _ => {}
        }
        Ok(Arc::new(Field::new(
            op.name(),
            self.return_type(&types)?,
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let a: Vec<ArrayRef> = args
            .args
            .iter()
            .map(|c| c.to_array(rows))
            .collect::<DfResult<_>>()?;
        let out: ArrayRef = match self.op {
            Op::Factorial => {
                let n = self.integers(&a[0])?;
                let out: Decimal128Array = n
                    .iter()
                    .map(|n| {
                        n.map(|n| {
                            if (0..=33).contains(&n) {
                                Ok((1..=n as i128).product::<i128>())
                            } else {
                                Err(self.out_of_range("takes an integer from 0 to 33"))
                            }
                        })
                        .transpose()
                    })
                    .collect::<DfResult<_>>()?;
                Arc::new(out.with_precision_and_scale(38, 0)?)
            }
            Op::WidthBucket => {
                let (x, lo, hi) = (
                    Self::floats(&a[0])?,
                    Self::floats(&a[1])?,
                    Self::floats(&a[2])?,
                );
                let n = self.integers(&a[3])?;
                let out: Int64Array = (0..rows)
                    .map(|i| {
                        if x.is_null(i) || lo.is_null(i) || hi.is_null(i) || n.is_null(i) {
                            return Ok(None);
                        }
                        let (x, lo, hi, n) = (x.value(i), lo.value(i), hi.value(i), n.value(i));
                        if n <= 0 {
                            return Err(self.out_of_range("takes a positive number of buckets"));
                        }
                        if lo == hi || !lo.is_finite() || !hi.is_finite() || x.is_nan() {
                            return Err(
                                self.out_of_range("takes finite, different bounds and a number")
                            );
                        }
                        let (from, to, x) = if lo < hi { (lo, hi, x) } else { (-lo, -hi, -x) };
                        Ok(Some(if x < from {
                            0
                        } else if x >= to {
                            n + 1
                        } else {
                            let b = ((x - from) * n as f64 / (to - from)).floor() as i64 + 1;
                            b.clamp(1, n)
                        }))
                    })
                    .collect::<DfResult<_>>()?;
                Arc::new(out)
            }
            Op::BitNot => Arc::new(arrow::compute::kernels::bitwise::bitwise_not(
                &self.integers(&a[0])?,
            )?),
            Op::BitAnd | Op::BitOr | Op::BitXor => {
                let (x, y) = (self.integers(&a[0])?, self.integers(&a[1])?);
                use arrow::compute::kernels::bitwise as b;
                Arc::new(match self.op {
                    Op::BitAnd => b::bitwise_and(&x, &y)?,
                    Op::BitOr => b::bitwise_or(&x, &y)?,
                    _ => b::bitwise_xor(&x, &y)?,
                })
            }
            Op::ShiftLeft | Op::ShiftRight | Op::GetBit => {
                let (x, n) = (self.integers(&a[0])?, self.integers(&a[1])?);
                let out: Int64Array = x
                    .iter()
                    .zip(n.iter())
                    .map(|(x, n)| match (x, n) {
                        (Some(x), Some(n)) => {
                            let limit = if self.op == Op::GetBit { 127 } else { i64::MAX };
                            if !(0..=limit).contains(&n) {
                                return Err(self.out_of_range(if self.op == Op::GetBit {
                                    "takes a bit position from 0 to 127"
                                } else {
                                    "takes a shift of 0 or more bits"
                                }));
                            }
                            let wide = i128::from(x);
                            Ok(Some(match self.op {
                                Op::ShiftLeft if n >= 64 => 0,
                                Op::ShiftLeft => x.wrapping_shl(n as u32),
                                Op::ShiftRight => (wide >> n.min(127)) as i64,
                                _ => ((wide >> n) & 1) as i64,
                            }))
                        }
                        _ => Ok(None),
                    })
                    .collect::<DfResult<_>>()?;
                Arc::new(out)
            }
            Op::Uniform | Op::Normal | Op::Zipf => {
                let seeds = Self::seeds(&a[2])?;
                let ints = self
                    .return_type(&[a[0].data_type().clone(), a[1].data_type().clone()])?
                    == DataType::Int64;
                let (p, q) = (Self::floats(&a[0])?, Self::floats(&a[1])?);
                let (pi, qi) = if ints || self.op == Op::Zipf {
                    (Some(self.integers(&a[0])?), Some(self.integers(&a[1])?))
                } else {
                    (None, None)
                };
                let mut floats: Vec<Option<f64>> = Vec::new();
                let mut integers: Vec<Option<i64>> = Vec::new();
                for (i, seed) in seeds.into_iter().enumerate() {
                    let (Some(seed), false, false) = (seed, p.is_null(i), q.is_null(i)) else {
                        floats.push(None);
                        integers.push(None);
                        continue;
                    };
                    let mut rng = Stream(seed);
                    match self.op {
                        Op::Uniform if ints => {
                            let (a, b) = (
                                pi.as_ref().map_or(0, |v| v.value(i)),
                                qi.as_ref().map_or(0, |v| v.value(i)),
                            );
                            let (lo, hi) = (i128::from(a.min(b)), i128::from(a.max(b)));
                            let span = (hi - lo + 1) as f64;
                            let k = (rng.unit() * span).floor() as i128;
                            integers.push(Some((lo + k.min(hi - lo)) as i64));
                        }
                        Op::Uniform => {
                            let (lo, hi) = (p.value(i), q.value(i));
                            floats.push(Some(lo + rng.unit() * (hi - lo)));
                        }
                        Op::Normal => {
                            let (u1, u2) = (1.0 - rng.unit(), rng.unit());
                            let z =
                                (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos();
                            floats.push(Some(p.value(i) + q.value(i) * z));
                        }
                        _ => {
                            let (s, n) = (p.value(i), qi.as_ref().map_or(0, |v| v.value(i)));
                            if !(1..=ZIPF_MAX).contains(&n) {
                                return Err(self.out_of_range("takes N from 1 to 16777215"));
                            }
                            if !(s.is_finite() && s > 0.0) {
                                return Err(self.out_of_range("takes a positive exponent"));
                            }
                            integers.push(Some(Zipf::new(s, n).sample(&mut rng)));
                        }
                    }
                }
                if matches!(self.op, Op::Normal) || (self.op == Op::Uniform && !ints) {
                    Arc::new(Float64Array::from(floats))
                } else {
                    Arc::new(Int64Array::from(integers))
                }
            }
            Op::Randstr => {
                let (len, seeds) = (self.integers(&a[0])?, Self::seeds(&a[1])?);
                let mut out = StringBuilder::new();
                for (len, seed) in len.iter().zip(seeds) {
                    let (Some(len), Some(seed)) = (len, seed) else {
                        out.append_null();
                        continue;
                    };
                    if !(0..=RANDSTR_MAX).contains(&len) {
                        return Err(self.out_of_range("takes a length from 0 to 16777216"));
                    }
                    let mut rng = Stream(seed);
                    let s: String = (0..len)
                        .map(|_| ALPHABET[(rng.unit() * 62.0) as usize % 62] as char)
                        .collect();
                    out.append_value(s);
                }
                Arc::new(out.finish())
            }
        };
        Ok(ColumnarValue::Array(out))
    }
}

#[cfg(test)]
mod tests {
    use super::{Stream, Zipf};

    #[test]
    fn zipf_stays_in_range_and_favours_small_ranks() {
        let z = Zipf::new(1.0, 10);
        let mut counts = [0u32; 11];
        let mut rng = Stream(1234);
        for _ in 0..20_000 {
            let k = z.sample(&mut rng);
            assert!((1..=10).contains(&k));
            counts[k as usize] += 1;
        }
        // Rank 1 is about twice as frequent as rank 2 for s = 1.
        let ratio = f64::from(counts[1]) / f64::from(counts[2]);
        assert!((1.8..2.2).contains(&ratio), "{ratio}");
        assert!(counts[1] > counts[10] * 8);
    }

    #[test]
    fn a_seed_gives_one_stream() {
        let (mut a, mut b) = (Stream(7), Stream(7));
        assert_eq!(a.next(), b.next());
        let u = Stream(1).unit();
        assert!((0.0..1.0).contains(&u));
    }
}
