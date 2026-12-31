// SPDX-License-Identifier: Apache-2.0
//! Parts of a slot as whole numbers. With floating point a sum of exactly 2
//! can come out as 2.0000000000000004; rounded up it closes a third slot, and
//! a stream that needs exactly the rest never starts.

/// Slots in units of 10^-12: percentages of percentages stay exact down to
/// six levels of groups.
pub(super) type Amount = i128;

/// One slot.
pub(super) const UNIT: Amount = UNIT_64 as Amount;
const UNIT_64: u64 = 1_000_000_000_000;

/// `n` whole slots.
pub(super) fn slots(n: i64) -> Amount {
    Amount::from(n) * UNIT
}

/// Whole slots in `a`, rounded down.
pub(super) fn floor(a: Amount) -> i64 {
    // Up to 18 million slots fit in 64 bits, where a division is many times
    // cheaper; this runs for every group on every free slot.
    let whole = match u64::try_from(a) {
        Ok(small) => i128::from(small / UNIT_64),
        Err(_) => a.div_euclid(UNIT),
    };
    i64::try_from(whole).unwrap_or(i64::MAX)
}

/// Whole slots in `a`, rounded up.
pub(super) fn ceil(a: Amount) -> i64 {
    floor(a.saturating_add(UNIT - 1))
}

/// For display only.
pub(super) fn to_f64(a: Amount) -> f64 {
    a as f64 / UNIT as f64
}
