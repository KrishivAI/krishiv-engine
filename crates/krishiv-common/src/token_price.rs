// SPDX-License-Identifier: Apache-2.0
//! What a model's tokens cost, in exact integers.
//!
//! A price is an amount per million tokens in millionths of the currency, so one token times its price is a
//! count of 10⁻¹² of the currency: a [`Cost`]. No sum of costs depends on the order of the additions.

use std::fmt;
use std::iter::Sum;
use std::ops::Add;

use crate::config::parse_millionths;

/// The price of a model's tokens. The currency has no name: a limit and the prices use the same one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TokenPrice {
    /// Millionths of the currency for a million input tokens.
    pub input: u64,
    /// The same for output tokens. `None` when only the input price is declared, as for an embedding model.
    pub output: Option<u64>,
}

impl TokenPrice {
    /// What `input` and `output` tokens cost. `None` when there are output tokens and no price for them.
    #[must_use]
    pub fn cost(&self, input: u64, output: u64) -> Option<Cost> {
        let output = match output {
            0 => Cost::ZERO,
            tokens => Cost::of(tokens, self.output?),
        };
        Some(Cost::of(input, self.input) + output)
    }
}

/// An amount of money in units of 10⁻¹² of the currency. Additions stop at the largest value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Cost(u128);

impl Cost {
    /// No cost.
    pub const ZERO: Self = Self(0);

    /// `tokens` at `price` millionths for a million. A product of two `u64` always fits.
    fn of(tokens: u64, price: u64) -> Self {
        Self(u128::from(tokens) * u128::from(price))
    }

    /// Reads an amount such as `2.50`, as [`parse_millionths`] does.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        parse_millionths(text).map(|millionths| Self(u128::from(millionths) * 1_000_000))
    }

    /// This cost without `other`, or zero when `other` is larger.
    #[must_use]
    pub fn saturating_sub(self, other: Self) -> Self {
        Self(self.0.saturating_sub(other.0))
    }

    /// The amount as a double, for a column or a counter. Limits compare the exact value.
    #[must_use]
    pub fn to_f64(self) -> f64 {
        #[expect(
            clippy::cast_precision_loss,
            reason = "a shown amount needs no more than a double holds"
        )]
        let units = self.0 as f64;
        units / 1e12
    }
}

impl Add for Cost {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self(self.0.saturating_add(other.0))
    }
}

impl Sum for Cost {
    fn sum<I: Iterator<Item = Self>>(costs: I) -> Self {
        costs.fold(Self::ZERO, Add::add)
    }
}

/// The exact amount without trailing zeros: `0.000125`.
impl fmt::Display for Cost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const UNIT: u128 = 1_000_000_000_000;
        let (whole, fraction) = (self.0 / UNIT, self.0 % UNIT);
        if fraction == 0 {
            return write!(f, "{whole}");
        }
        let fraction = format!("{fraction:012}");
        write!(f, "{whole}.{}", fraction.trim_end_matches('0'))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cost_is_exact() {
        let price = TokenPrice {
            input: 150_000,
            output: Some(600_000),
        };
        let cost = price.cost(1, 1).unwrap();
        assert_eq!(cost.to_string(), "0.00000075");
        let many: Cost = std::iter::repeat_n(cost, 1_000_000).sum();
        assert_eq!(many.to_string(), "0.75");
        assert_eq!(many, Cost::parse("0.75").unwrap());
        assert!((many.to_f64() - 0.75).abs() < f64::EPSILON);
    }

    #[test]
    fn output_tokens_need_an_output_price() {
        let price = TokenPrice {
            input: 1_000_000,
            output: None,
        };
        assert_eq!(price.cost(1_000_000, 0), Cost::parse("1"));
        assert_eq!(price.cost(1, 1), None);
    }

    #[test]
    fn a_sum_does_not_wrap() {
        let largest = Cost(u128::MAX);
        assert_eq!(largest + Cost(1), largest);
        assert_eq!(Cost(1).saturating_sub(largest), Cost::ZERO);
    }
}
