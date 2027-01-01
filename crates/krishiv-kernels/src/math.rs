// SPDX-License-Identifier: Apache-2.0
//! Spark's math functions: the `double` functions (`sqrt`, `exp`, `ln`,
//! the trigonometric family, `pow`, `atan2`, `hypot`, `log`, ...), `round` /
//! `bround` / `ceil` / `floor` on every numeric type, `pmod`, and
//! `greatest` / `least`.
//!
//! # Floating-point bits
//!
//! Spark runs the `double` functions on the JVM, whose `Math.*` calls are
//! JIT intrinsics on some CPUs and fdlibm's `StrictMath` elsewhere. `sin`,
//! `cos`, `tan` (and `cot`, `csc`, `sec`, their reciprocals) follow the JVM
//! per CPU, bit for bit: on x86-64 they are the intrinsics' Intel LIBM routines
//! (`math/unsafe_trig.rs`), on aarch64 `math/aarch64_trig.rs` (`tan`:
//! `libm`'s); other CPUs use `libm`'s. The other
//! functions use pure-Rust implementations (the `libm` crate, plus the fdlibm
//! ports of `math/fdlibm.rs` where `libm` differs) and give the same result
//! on every CPU. Measured against Spark 4.0-4.2 on 280 random inputs per
//! function, they are bit-identical for `sqrt`, `cbrt`, `exp`, `expm1`,
//! `log2`, `log1p`, `log10` (one input in 145 differs), `ln` (fdlibm's `log`,
//! which Spark's `Log` calls through `StrictMath`), `asin`, `acos`, `atan`,
//! `sinh`, `cosh`, `tanh`, `asinh`, `acosh`, `atanh`, `hypot`, `pow` and
//! `atan2` (fdlibm's, checked on 1,756 inputs in `tests/atan2_goldens.rs`).
//!
//! # Domains
//!
//! `ln`, `log2`, `log10` and `log` return NULL for arguments at or below
//! zero (and `log1p` at or below -1), as Hive does; everything else follows
//! IEEE (`sqrt(-1)` is NaN).
//!
//! `asinh` and `acosh` follow the context's [`SparkVersion`]
//! (see [`UnaryFn::apply`]).

// Built on every CPU under test, so that the answers are checked everywhere.
#[cfg(any(test, target_arch = "aarch64"))]
mod aarch64_trig;
mod extremum;
mod fdlibm;
mod pmod;
mod round;
mod unsafe_trig;

use arrow_array::types::Float64Type;
use arrow_array::{Array, Float64Array};

pub use extremum::{
    Extremum, extremum_bool, extremum_bytes, extremum_float, extremum_nested, extremum_primitive,
};
pub use pmod::{pmod_decimal, pmod_float, pmod_integral};
pub(crate) use round::negation_rounded;
pub use round::{
    DecimalRounding, RoundMode, ceil_floor_to_long, ceil_floor_to_long_checked, round_decimal,
    round_decimal_any, round_decimal_type, round_f32, round_f64, round_integral,
};

use crate::dispatch::KernelCtx;
use crate::error::KernelError;
use crate::ops::Operand;
use crate::version::SparkVersion;

/// A function from `double` to `double`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum UnaryFn {
    /// `sqrt`
    Sqrt,
    /// `cbrt`
    Cbrt,
    /// `exp`
    Exp,
    /// `expm1`
    Expm1,
    /// `ln` (NULL at or below 0)
    Ln,
    /// `log2` (NULL at or below 0)
    Log2,
    /// `log10` (NULL at or below 0)
    Log10,
    /// `log1p` (NULL at or below -1)
    Log1p,
    /// `sin`
    Sin,
    /// `cos`
    Cos,
    /// `tan`
    Tan,
    /// `asin`
    Asin,
    /// `acos`
    Acos,
    /// `atan`
    Atan,
    /// `sinh`
    Sinh,
    /// `cosh`
    Cosh,
    /// `tanh`
    Tanh,
    /// `asinh`
    Asinh,
    /// `acosh`
    Acosh,
    /// `atanh`
    Atanh,
    /// `cot`
    Cot,
    /// `csc`
    Csc,
    /// `sec`
    Sec,
    /// `degrees`
    Degrees,
    /// `radians`
    Radians,
    /// `rint`: round half to even
    Rint,
    /// `signum` / `sign`
    Signum,
}

impl UnaryFn {
    /// The result for `x` under Spark `version`; `None` is NULL.
    ///
    /// Spark 4.0 and 4.1 compute `asinh` and `acosh` as `log(x +
    /// sqrt(x*x +- 1))` (which loses every digit of `asinh(x)` for large
    /// negative `x`, giving `-inf`); Spark 4.2 uses accurate versions.
    #[must_use]
    pub fn apply(self, x: f64, version: SparkVersion) -> Option<f64> {
        Some(match self {
            Self::Sqrt => x.sqrt(),
            Self::Cbrt => fdlibm::cbrt(x),
            Self::Exp => fdlibm::exp(x),
            Self::Expm1 => fdlibm::expm1(x),
            Self::Ln => return (x > 0.0 || x.is_nan()).then(|| fdlibm::log(x)),
            Self::Log2 => return (x > 0.0 || x.is_nan()).then(|| fdlibm::log(x) / LN_2),
            Self::Log10 => return (x > 0.0 || x.is_nan()).then(|| fdlibm::log10(x)),
            Self::Log1p => return (x > -1.0 || x.is_nan()).then(|| fdlibm::log1p(x)),
            Self::Sin => unsafe_trig::sin(x),
            Self::Cos => unsafe_trig::cos(x),
            Self::Tan => unsafe_trig::tan(x),
            Self::Asin => libm::asin(x),
            Self::Acos => libm::acos(x),
            Self::Atan => libm::atan(x),
            Self::Sinh => fdlibm::sinh(x),
            Self::Cosh => fdlibm::cosh(x),
            Self::Tanh => fdlibm::tanh(x),
            Self::Asinh if version < SparkVersion::V4_2 => {
                if x == f64::NEG_INFINITY {
                    x
                } else {
                    fdlibm::log(x + (x * x + 1.0).sqrt())
                }
            }
            Self::Asinh => asinh(x),
            // Below 1 Spark's formula gives NaN, also for a large negative `x`, where the same
            // arithmetic here would cancel to `log(0)`.
            Self::Acosh if version < SparkVersion::V4_2 && x < 1.0 => f64::NAN,
            Self::Acosh if version < SparkVersion::V4_2 => fdlibm::log(x + (x * x - 1.0).sqrt()),
            Self::Acosh => fdlibm::acosh(x),
            Self::Atanh => 0.5 * (fdlibm::log1p(x) - fdlibm::log1p(-x)),
            Self::Cot => 1.0 / unsafe_trig::tan(x),
            Self::Csc => 1.0 / unsafe_trig::sin(x),
            Self::Sec => 1.0 / unsafe_trig::cos(x),
            Self::Degrees => x * RADIANS_TO_DEGREES,
            Self::Radians => x * DEGREES_TO_RADIANS,
            Self::Rint => x.round_ties_even(),
            Self::Signum => {
                if x == 0.0 || x.is_nan() {
                    x
                } else {
                    x.signum()
                }
            }
        })
    }
}

/// Spark 4.2's `asinh` (`s_asinh.c`'s formula over `StrictMath`).
fn asinh(x: f64) -> f64 {
    let ax = x.abs();
    let w = if !ax.is_finite() || ax < 1.0 / f64::from(1_u32 << 28) {
        return x;
    } else if ax > f64::from(1_u32 << 28) {
        fdlibm::log(ax) + fdlibm::log(2.0)
    } else if ax > 2.0 {
        fdlibm::log(2.0 * ax + 1.0 / ((x * x + 1.0).sqrt() + ax))
    } else {
        let t = x * x;
        fdlibm::log1p(ax + t / (1.0 + (1.0 + t).sqrt()))
    };
    w.copysign(x)
}

/// `ln(2)`, the divisor of Spark's `log2` (`ln(x) / ln(2)`).
const LN_2: f64 = std::f64::consts::LN_2;
/// `Math.toDegrees`' factor (JDK 21).
const RADIANS_TO_DEGREES: f64 = 57.295_779_513_082_32;
/// `Math.toRadians`' factor (JDK 21).
const DEGREES_TO_RADIANS: f64 = 0.017_453_292_519_943_295;

/// Java's `StrictMath.log(x)` (fdlibm's `log`), bit for bit: for callers
/// that reproduce a JVM algorithm calling it, such as `nextGaussian`.
/// No Hive domain rule: `strict_log(0.0)` is `-inf`, a negative `x` NaN.
#[must_use]
pub fn strict_log(x: f64) -> f64 {
    fdlibm::log(x)
}

/// `f(x)` over a column; NULL where `x` is NULL or `f` has no value.
#[must_use]
pub fn unary(f: UnaryFn, x: &Float64Array, ctx: &KernelCtx) -> Float64Array {
    let version = ctx.spark_version();
    x.iter()
        .map(|v| v.and_then(|v| f.apply(v, version)))
        .collect()
}

/// A function of two `double`s.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum BinaryFn {
    /// `pow(x, y)` / `power`
    Pow,
    /// `atan2(y, x)`
    Atan2,
    /// `hypot(x, y)`
    Hypot,
    /// `log(base, x)`: `ln(x) / ln(base)`, NULL unless both are positive
    Log,
}

impl BinaryFn {
    /// The result for `(l, r)`; `None` is NULL.
    #[must_use]
    pub fn apply(self, l: f64, r: f64) -> Option<f64> {
        Some(match self {
            Self::Pow => fdlibm::pow(l, r),
            // Spark calls `atan2(y + 0.0, x + 0.0)`: both -0.0 become +0.0.
            Self::Atan2 => fdlibm::atan2(l + 0.0, r + 0.0),
            Self::Hypot => fdlibm::hypot(l, r),
            Self::Log => {
                if l <= 0.0 || r <= 0.0 {
                    return None;
                }
                fdlibm::log(r) / fdlibm::log(l)
            }
        })
    }
}

/// `f(l, r)` over two operands; NULL where an operand is NULL or `f` has no
/// value.
///
/// # Errors
/// `INTERNAL_ERROR` if two columns differ in length.
pub fn binary(
    f: BinaryFn,
    l: Operand<'_, Float64Type>,
    r: Operand<'_, Float64Type>,
) -> Result<Float64Array, KernelError> {
    let at = |o: Operand<'_, Float64Type>, i: usize| match o {
        Operand::Array(a) => a.is_valid(i).then(|| a.value(i)),
        Operand::Scalar(v) => v,
    };
    let len = match (l, r) {
        (Operand::Array(a), Operand::Array(b)) if a.len() != b.len() => {
            return Err(KernelError::internal(format!(
                "math operands differ in length: {} vs {}",
                a.len(),
                b.len()
            )));
        }
        (Operand::Array(a), _) | (_, Operand::Array(a)) => a.len(),
        (Operand::Scalar(_), Operand::Scalar(_)) => 1,
    };
    Ok((0..len)
        .map(|i| match (at(l, i), at(r, i)) {
            (Some(a), Some(b)) => f.apply(a, b),
            _ => None,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::{SparkVersion, UnaryFn};

    #[test]
    fn acosh_of_a_large_negative_number_is_nan_on_every_version() {
        for version in [SparkVersion::V4_0, SparkVersion::V4_1, SparkVersion::V4_2] {
            let result = UnaryFn::Acosh.apply(-2_147_483_648.0, version);
            assert!(result.is_some_and(f64::is_nan), "{version:?}: {result:?}");
        }
    }
}
