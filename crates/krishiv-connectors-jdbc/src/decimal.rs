// SPDX-License-Identifier: Apache-2.0
//! The part of Scala's `BigDecimal` (`MathContext.DECIMAL128`) that Spark's partition stride uses.
//! Every operation rounds to 34 significant digits, half even, which changes where some strides
//! fall, so plain integer arithmetic does not give Spark's clauses.

use arrow_buffer::i256;

const PRECISION: u32 = 34;

/// `mantissa * 10^-scale`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Decimal {
    mantissa: i256,
    scale: u32,
}

#[derive(Clone, Copy)]
enum Mode {
    HalfEven,
    HalfUp,
}

fn ten_to(power: u32) -> Option<i256> {
    let mut value = i256::ONE;
    for _ in 0..power {
        value = value.checked_mul(i256::from_i128(10))?;
    }
    Some(value)
}

fn digits(mut value: i256) -> u32 {
    let ten = i256::from_i128(10);
    let mut count = 1;
    loop {
        value = value.wrapping_div(ten);
        if value == i256::ZERO {
            return count;
        }
        count += 1;
    }
}

/// `value / 10^drop`, rounded on the magnitude. `inexact` says that something non-zero was already
/// cut off below `value`.
fn cut(value: i256, drop: u32, mode: Mode, inexact: bool) -> i256 {
    // Past the largest power of ten that fits, every value is below half a unit.
    let Some(unit) = ten_to(drop) else {
        return i256::ZERO;
    };
    if drop == 0 {
        return value;
    }
    let quotient = value.wrapping_div(unit);
    let rest = value.wrapping_rem(unit).wrapping_abs();
    let half = unit.wrapping_div(i256::from_i128(2));
    let odd = quotient.wrapping_rem(i256::from_i128(2)) != i256::ZERO;
    let up = rest > half || (rest == half && (inexact || odd || matches!(mode, Mode::HalfUp)));
    if !up {
        quotient
    } else if value < i256::ZERO {
        quotient.wrapping_sub(i256::ONE)
    } else {
        quotient.wrapping_add(i256::ONE)
    }
}

impl Decimal {
    pub(crate) fn integer(value: i64) -> Self {
        Self {
            mantissa: i256::from_i128(i128::from(value)),
            scale: 0,
        }
    }

    fn round(mantissa: i256, scale: u32, inexact: bool) -> Option<Self> {
        let drop = digits(mantissa).saturating_sub(PRECISION);
        Some(Self {
            mantissa: cut(mantissa, drop, Mode::HalfEven, inexact),
            scale: scale.checked_sub(drop)?,
        })
    }

    fn at_scale(self, scale: u32) -> Option<i256> {
        self.mantissa
            .checked_mul(ten_to(scale.checked_sub(self.scale)?)?)
    }

    pub(crate) fn sub(self, other: Self) -> Option<Self> {
        let scale = self.scale.max(other.scale);
        let difference = self.at_scale(scale)?.checked_sub(other.at_scale(scale)?)?;
        Self::round(difference, scale, false)
    }

    pub(crate) fn mul(self, other: Self) -> Option<Self> {
        let product = self.mantissa.checked_mul(other.mantissa)?;
        Self::round(product, self.scale.checked_add(other.scale)?, false)
    }

    /// `None` for a zero divisor.
    pub(crate) fn div(self, other: Self) -> Option<Self> {
        if other.mantissa == i256::ZERO {
            return None;
        }
        if self.mantissa == i256::ZERO {
            return Some(Self::integer(0));
        }
        // Enough digits that the quotient has at least one past the precision.
        let shift = (PRECISION + 1 + digits(other.mantissa))
            .saturating_sub(digits(self.mantissa))
            .max(other.scale.saturating_sub(self.scale));
        let dividend = self.mantissa.checked_mul(ten_to(shift)?)?;
        let quotient = dividend.wrapping_div(other.mantissa);
        let inexact = dividend.wrapping_rem(other.mantissa) != i256::ZERO;
        let scale = self.scale.checked_add(shift)?.checked_sub(other.scale)?;
        Self::round(quotient, scale, inexact)
    }

    /// `setScale(scale, HALF_EVEN)`.
    pub(crate) fn half_even(self, scale: u32) -> Option<Self> {
        let mantissa = if self.scale > scale {
            cut(self.mantissa, self.scale - scale, Mode::HalfEven, false)
        } else {
            self.at_scale(scale)?
        };
        Some(Self { mantissa, scale })
    }

    /// The integer part, as `toLong`.
    pub(crate) fn truncate(self) -> Option<i64> {
        let whole = ten_to(self.scale).map_or(i256::ZERO, |unit| self.mantissa.wrapping_div(unit));
        i64::try_from(whole.to_i128()?).ok()
    }

    /// `setScale(0, HALF_UP).toLong`.
    pub(crate) fn half_up(self) -> Option<i64> {
        let whole = cut(self.mantissa, self.scale, Mode::HalfUp, false);
        i64::try_from(whole.to_i128()?).ok()
    }
}
