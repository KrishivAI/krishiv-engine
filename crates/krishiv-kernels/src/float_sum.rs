// SPDX-License-Identifier: Apache-2.0
//! Floating-point SUM/AVG accumulators for weighted (incremental) inputs, ADR 0017 update 2026-10-17 item 1
//! (P4-T049).
//!
//! - [`ExactSum`]: a fixed-point superaccumulator over the whole `double` range plus weighted NaN, +Inf and
//!   -Inf counts. `add(value, weight)` takes any `i64` weight, so a retraction (`weight < 0`) removes exactly
//!   what an insertion added. The result is rounded once, to nearest even, on read: it does not depend on the
//!   order of updates, and equals the correctly rounded sum of the multiset.
//! - [`CompensatedSum`]: Neumaier's compensated sum for insert-only inputs (`Weights::Const(c > 0)`). It
//!   refuses a weight `<= 0`.
//! - [`SumStrategy::for_input`] picks one of the two from the input's weight kind (a plan property, never by
//!   looking at a column's values).
//! - [`float_aggregate_class`]: which FP aggregates have such an accumulator and which need the touched-group
//!   recompute (VAR, STDDEV and the other moments); `EXPLAIN INCREMENTAL` and the planner read it.
//!
//! - [`ExactSumParts`]: an [`ExactSum`] as plain numbers, one form per value, for a stored state.
//!
//! The batch path does not use these: it keeps Spark's own summation order (Spark-observable, unchanged).
//!
//! Layout of [`ExactSum`]: a finite `double` is `m * 2^(e)` with an integer `m < 2^53` and `-1074 <= e <= 971`,
//! so `m * |w|` (`< 2^116`) placed at bit `e + 1074` fits below bit 2,162. The number is kept in 36 signed
//! 128-bit limbs of 64 bits each (a limb absorbs `2^63` additions before its carry must move up), normalised
//! only on read, on merge and every `2^62` additions. 576 bytes a group plus the counts (ADR 0017 item 7
//! estimated ~270 B for a bit-dense form; the cost model reads [`ExactSum::STATE_BYTES`]).

use arrow_array::{Array, Float64Array};
use krishiv_types::batch::Weights;

use crate::error::KernelError;

#[cfg(test)]
mod tests;

/// Number of 64-bit limbs: bit 0 is `2^-1074`; the top limb carries the sign.
const LIMBS: usize = 36;
/// Bias of the bit index: bit `e + BIAS` holds `2^e`.
const BIAS: i32 = 1074;
/// Additions after which the limbs are normalised (each adds at most `2^64 - 1` to one limb).
const NORMALISE_EVERY: u64 = 1 << 62;

/// An FP aggregate's incremental class (ADR 0017 item 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FloatAggregateClass {
    /// Linear: an [`ExactSum`] (retracting input) or [`CompensatedSum`] (insert-only) keeps it.
    Linear,
    /// Not linear over FP (VAR, STDDEV, higher moments, correlation, regression,
    /// `product`, whose retraction would divide): the operator recomputes the
    /// touched groups from their rows.
    NonLinear,
}

/// The incremental class of the aggregate `name` (lower-case Spark name) over a FLOAT/DOUBLE input, or `None`
/// when the aggregate does not accumulate floating-point arithmetic (COUNT, MIN, MAX, ...).
#[must_use]
pub fn float_aggregate_class(name: &str) -> Option<FloatAggregateClass> {
    match name {
        "sum" | "try_sum" | "avg" | "mean" | "try_avg" => Some(FloatAggregateClass::Linear),
        "var_pop" | "var_samp" | "variance" | "stddev" | "stddev_pop" | "stddev_samp" | "std"
        | "skewness" | "kurtosis" | "corr" | "covar_pop" | "covar_samp" | "regr_avgx"
        | "regr_avgy" | "regr_intercept" | "regr_r2" | "regr_slope" | "regr_sxx" | "regr_sxy"
        | "regr_syy" | "product" | "__product" => Some(FloatAggregateClass::NonLinear),
        _ => None,
    }
}

/// Which FP SUM accumulator an input gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SumStrategy {
    /// Mixed-sign weights: [`ExactSum`].
    Exact,
    /// Insert-only input: [`CompensatedSum`].
    Compensated,
}

impl SumStrategy {
    /// The strategy for an input that is insert-only (every batch `Weights::Const(c)` with `c > 0`) or not.
    /// Decided from the plan, once: a retracting input whose batches happen to be positive still gets
    /// [`SumStrategy::Exact`].
    #[must_use]
    pub fn for_input(insert_only: bool) -> Self {
        if insert_only {
            Self::Compensated
        } else {
            Self::Exact
        }
    }
}

/// Weighted counts of the rows a sum has seen, by kind.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Specials {
    nan: i128,
    pos_inf: i128,
    neg_inf: i128,
}

impl Specials {
    fn add(&mut self, value: f64, weight: i64) -> Result<bool, KernelError> {
        let slot = if value.is_nan() {
            &mut self.nan
        } else if value == f64::INFINITY {
            &mut self.pos_inf
        } else if value == f64::NEG_INFINITY {
            &mut self.neg_inf
        } else {
            return Ok(false);
        };
        *slot = checked(*slot, i128::from(weight))?;
        Ok(true)
    }

    fn merge(&mut self, other: &Self) -> Result<(), KernelError> {
        self.nan = checked(self.nan, other.nan)?;
        self.pos_inf = checked(self.pos_inf, other.pos_inf)?;
        self.neg_inf = checked(self.neg_inf, other.neg_inf)?;
        Ok(())
    }

    /// The sum's value when a special value is present: NaN rows, or both infinities, give NaN.
    /// A negative net count (more retracted than inserted) contributes with its sign, as `c * inf`.
    fn result(&self) -> Option<f64> {
        let pos = self.pos_inf.signum().wrapping_sub(self.neg_inf.signum());
        if self.nan != 0 || (self.pos_inf != 0 && self.neg_inf != 0 && pos == 0) {
            return Some(f64::NAN);
        }
        match (self.pos_inf.signum(), self.neg_inf.signum()) {
            (0, 0) => None,
            _ if pos > 0 => Some(f64::INFINITY),
            _ if pos < 0 => Some(f64::NEG_INFINITY),
            _ => Some(f64::NAN),
        }
    }
}

fn checked(a: i128, b: i128) -> Result<i128, KernelError> {
    a.checked_add(b).ok_or_else(|| {
        KernelError::internal("floating-point sum: weighted row count overflows i128")
    })
}

/// The exact weighted sum of `double`s (see the module doc).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExactSum {
    limbs: [i128; LIMBS],
    /// Additions since the last normalisation.
    pending: u64,
    specials: Specials,
    /// Weighted count of non-NULL rows (AVG's divisor; zero means the group is empty).
    rows: i128,
}

/// An [`ExactSum`] as plain numbers: equal sums over equally many rows have equal parts, whatever the order of
/// their updates. The finite part is `±(words[0] + words[1] * 2^64 + ...) * 2^(64 * first - 1074)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExactSumParts {
    /// Whether the finite part is below zero; false for zero.
    pub negative: bool,
    /// The place of `words[0]`; zero for an empty `words`.
    pub first: u8,
    /// The magnitude of the finite part from its lowest nonzero word to its highest; empty for zero.
    pub words: Vec<u64>,
    /// Weighted count of NaN rows.
    pub nan: i128,
    /// Weighted count of `+Infinity` rows.
    pub pos_inf: i128,
    /// Weighted count of `-Infinity` rows.
    pub neg_inf: i128,
    /// Weighted count of every non-NULL row, the special values included.
    pub rows: i128,
}

impl Default for ExactSum {
    fn default() -> Self {
        Self::new()
    }
}

impl ExactSum {
    /// Bytes of state per group, for the cost model (ADR 0017 item 7).
    pub const STATE_BYTES: usize = std::mem::size_of::<Self>();

    /// An empty sum.
    #[must_use]
    pub fn new() -> Self {
        Self {
            limbs: [0; LIMBS],
            pending: 0,
            specials: Specials::default(),
            rows: 0,
        }
    }

    /// Adds `value * weight` (a weight `< 0` retracts). `-0.0` and `0.0` add nothing but a row.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a weighted count overflows `i128` (more than `2^64` maximal weights).
    #[inline]
    pub fn add(&mut self, value: f64, weight: i64) -> Result<(), KernelError> {
        if weight == 0 {
            return Ok(());
        }
        self.rows = checked(self.rows, i128::from(weight))?;
        let bits = value.to_bits();
        let exp_field = (bits >> 52) & 0x7ff;
        if exp_field == 0x7ff {
            self.specials.add(value, weight)?;
            return Ok(());
        }
        let frac = bits & ((1 << 52) - 1);
        // value = mantissa * 2^(exp - 1075) with exp = max(exp_field, 1) (a subnormal has no implicit bit), so
        // its bit index is exp - 1075 + BIAS = exp - 1.
        let (mantissa, shift) = if exp_field == 0 {
            if frac == 0 {
                return Ok(());
            }
            (frac, 0)
        } else {
            (frac | (1 << 52), exp_field.wrapping_sub(1))
        };
        let negative = (bits >> 63 == 1) != (weight < 0);
        let magnitude = weight.unsigned_abs();
        // shift <= 2,045 fits u32.
        let shift = u32::try_from(shift).unwrap_or(0);
        if magnitude == 1 {
            // < 2^53 shifted by < 64 bits: two words.
            let limb = (shift / 64) as usize;
            let wide = u128::from(mantissa) << (shift % 64);
            let (lo, hi) = (i128::from(low_word(wide)), i128::from(low_word(wide >> 64)));
            if let [a, b, ..] = &mut self.limbs[limb..] {
                if negative {
                    *a = a.wrapping_sub(lo);
                    *b = b.wrapping_sub(hi);
                } else {
                    *a = a.wrapping_add(lo);
                    *b = b.wrapping_add(hi);
                }
            }
        } else {
            // < 2^53 * 2^63: no overflow.
            let product = u128::from(mantissa).wrapping_mul(u128::from(magnitude));
            self.place(product, shift, negative);
        }
        self.pending = self.pending.wrapping_add(1);
        if self.pending >= NORMALISE_EVERY {
            self.normalise();
        }
        Ok(())
    }

    /// [`Self::place`] plus the addition count that triggers normalisation.
    fn place_counted(&mut self, product: u128, shift: u32, negative: bool) {
        self.place(product, shift, negative);
        self.pending = self.pending.wrapping_add(1);
        if self.pending >= NORMALISE_EVERY {
            self.normalise();
        }
    }

    /// Adds `product * 2^(shift - BIAS)` with the given sign to the limbs.
    fn place(&mut self, product: u128, shift: u32, negative: bool) {
        let limb = (shift / 64) as usize;
        let within = shift % 64;
        // The product (< 2^116) shifted by < 64 bits spans three 64-bit words.
        let lo = low_word(product);
        let hi = low_word(product >> 64);
        let words: [u64; 3] = if within == 0 {
            [lo, hi, 0]
        } else {
            let back = 64_u32.wrapping_sub(within);
            [lo << within, (hi << within) | (lo >> back), hi >> back]
        };
        // shift <= 2,045, so limb + 2 <= 33 < LIMBS; a limb holds at most 2^63 words of < 2^64 before
        // `normalise` (NORMALISE_EVERY), so the signed sums never overflow.
        for (slot, word) in self.limbs.iter_mut().skip(limb).zip(words) {
            let w = i128::from(word);
            *slot = if negative {
                slot.wrapping_sub(w)
            } else {
                slot.wrapping_add(w)
            };
        }
    }

    /// Moves every limb's carry up, so limbs `0..LIMBS-1` lie in `[0, 2^64)` and the top limb holds the sign.
    fn normalise(&mut self) {
        let mut carry: i128 = 0;
        for slot in &mut self.limbs[..LIMBS - 1] {
            // |slot| < 2^127 - 2^64 and |carry| < 2^64: the sum fits.
            let v = slot.wrapping_add(carry);
            carry = v >> 64;
            *slot = v & i128::from(u64::MAX);
        }
        let top = &mut self.limbs[LIMBS - 1];
        *top = top.wrapping_add(carry);
        self.pending = 0;
    }

    /// Adds another sum's state (partial aggregation). The result is normalised, so sums that only grow by merges
    /// compare equal exactly when their values, special values and rows do.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a weighted count overflows `i128`.
    pub fn merge(&mut self, other: &Self) -> Result<(), KernelError> {
        // Both sides normalised: every limb below the top is in [0, 2^64), so the sums fit.
        self.normalise();
        let mut other_norm = other.clone();
        other_norm.normalise();
        for (a, b) in self.limbs.iter_mut().zip(other_norm.limbs) {
            *a = a.wrapping_add(b);
        }
        self.normalise();
        self.specials.merge(&other.specials)?;
        self.rows = checked(self.rows, other.rows)?;
        Ok(())
    }

    /// Adds every non-NULL value of `values` with its row's weight.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when `weights` has another length than `values`, or a count overflows.
    pub fn add_column(
        &mut self,
        values: &Float64Array,
        weights: &Weights,
    ) -> Result<(), KernelError> {
        match weights {
            Weights::Const(w) => {
                for v in values.iter().flatten() {
                    self.add(v, *w)?;
                }
            }
            Weights::Column(ws) => {
                if ws.len() != values.len() {
                    return Err(KernelError::internal(
                        "floating-point sum: weights and values differ in length",
                    ));
                }
                for (v, w) in values.iter().zip(ws.values().iter()) {
                    if let Some(v) = v {
                        self.add(v, *w)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// The limbs of the magnitude, each in `[0, 2^64)` but the top one, and whether the sum is below zero.
    fn magnitude(&self) -> ([i128; LIMBS], bool) {
        let mut n = self.clone();
        n.normalise();
        let negative = n.limbs[LIMBS - 1] < 0;
        if negative {
            for l in &mut n.limbs {
                *l = l.wrapping_neg();
            }
            n.normalise();
        }
        (n.limbs, negative)
    }

    /// The sum as plain numbers, from which [`Self::from_parts`] makes it again.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the finite part is past the words, which takes more than `2^64` rows.
    pub fn to_parts(&self) -> Result<ExactSumParts, KernelError> {
        let (limbs, negative) = self.magnitude();
        let mut words = Vec::with_capacity(LIMBS);
        for limb in limbs {
            words.push(u64::try_from(limb).map_err(|_| {
                KernelError::internal("floating-point sum: the sum is past its last word")
            })?);
        }
        let first = words.iter().position(|w| *w != 0);
        let last = words.iter().rposition(|w| *w != 0);
        let (first, words) = match (first, last) {
            (Some(first), Some(last)) => (first, words[first..=last].to_vec()),
            _ => (0, Vec::new()),
        };
        Ok(ExactSumParts {
            negative,
            // Below LIMBS: fits.
            first: u8::try_from(first).unwrap_or(0),
            words,
            nan: self.specials.nan,
            pos_inf: self.specials.pos_inf,
            neg_inf: self.specials.neg_inf,
            rows: self.rows,
        })
    }

    /// The sum of `parts`; `None` when they are not in the one form [`Self::to_parts`] gives (words past the
    /// last one, a zero word at either end, a negative zero).
    #[must_use]
    pub fn from_parts(parts: &ExactSumParts) -> Option<Self> {
        let words = &parts.words;
        let canonical = match (words.first(), words.last()) {
            (Some(low), Some(high)) => *low != 0 && *high != 0,
            _ => parts.first == 0 && !parts.negative,
        };
        let first = usize::from(parts.first);
        if !canonical || first.saturating_add(words.len()) > LIMBS {
            return None;
        }
        let mut sum = Self::new();
        for (limb, word) in sum.limbs.iter_mut().skip(first).zip(words) {
            let word = i128::from(*word);
            *limb = if parts.negative {
                word.wrapping_neg()
            } else {
                word
            };
        }
        sum.normalise();
        sum.specials = Specials {
            nan: parts.nan,
            pos_inf: parts.pos_inf,
            neg_inf: parts.neg_inf,
        };
        sum.rows = parts.rows;
        Some(sum)
    }

    /// Weighted count of non-NULL rows; zero means SUM and AVG are NULL.
    #[must_use]
    pub fn rows(&self) -> i128 {
        self.rows
    }

    /// The correctly rounded (to nearest even) sum; `+0.0` for an exact zero.
    #[must_use]
    pub fn value(&self) -> f64 {
        if let Some(v) = self.specials.result() {
            return v;
        }
        let (limbs, negative) = self.magnitude();
        let magnitude = round_to_f64(&limbs);
        if negative { -magnitude } else { magnitude }
    }

    /// AVG: the rounded sum divided by the row count, or `None` for an empty group.
    #[must_use]
    pub fn avg(&self) -> Option<f64> {
        #[expect(
            clippy::cast_precision_loss,
            reason = "Spark divides the double sum by the count as a double"
        )]
        (self.rows != 0).then(|| self.value() / self.rows as f64)
    }
}

/// Groups up to which [`fold_grouped`] uses per-exponent cells (16 KiB of scratch a group).
const CELL_GROUPS: usize = 8;
/// Rows per cell block: `512 * (2^53 - 1) < 2^62`, so an `i64` cell cannot overflow.
const CELL_BLOCK: usize = 512;
/// Exponent fields of a `double`.
const EXPONENTS: usize = 2048;
/// Cells per group in the scratch: 64 bytes over [`EXPONENTS`], so the groups' cells for one exponent are not
/// a multiple of 4 KiB apart (4K aliasing makes their stores look dependent).
const GROUP_STRIDE: usize = GROUP_STRIDE_U32 as usize;
/// [`GROUP_STRIDE`] as the decode buffer's index type.
const GROUP_STRIDE_U32: u32 = 2048 + 8;

/// Adds row `i` of `values` with its weight to `states[groups[i]]`, for every row: the grouped form of
/// [`ExactSum::add_column`]. With few groups, rows of weight `±1` are first summed per exponent in `i64`
/// cells over blocks of 512 rows (no carries, no limb traffic), then each touched cell is placed once.
///
/// # Errors
/// `INTERNAL_ERROR` when `groups` or a weight column has another length than `values`, a group index is
/// out of range, or a count overflows.
pub fn fold_grouped(
    states: &mut [ExactSum],
    groups: &[u32],
    values: &Float64Array,
    weights: &Weights,
) -> Result<(), KernelError> {
    let len = values.len();
    if groups.len() != len || matches!(weights, Weights::Column(w) if w.len() != len) {
        return Err(KernelError::internal(
            "floating-point sum: groups, weights and values differ in length",
        ));
    }
    if groups.iter().any(|g| *g as usize >= states.len()) {
        return Err(KernelError::internal(
            "floating-point sum: group index out of range",
        ));
    }
    let weight_at = |i: usize| match weights {
        Weights::Const(w) => *w,
        Weights::Column(ws) => ws.value(i),
    };
    let raw = values.values();
    let valid = |i: usize| values.is_valid(i);
    if states.len() > CELL_GROUPS {
        for (i, (v, g)) in raw.iter().zip(groups).enumerate() {
            if valid(i) {
                states[*g as usize].add(*v, weight_at(i))?;
            }
        }
        return Ok(());
    }
    let ng = states.len();
    let mut cells = vec![0_i64; ng.wrapping_mul(GROUP_STRIDE)];
    let mut rows = vec![0_i64; ng];
    let mut start = 0;
    while start < len {
        let end = start.saturating_add(CELL_BLOCK).min(len);
        // The block's exponent range, kept in registers (a per-row bitmap write serialises the loop).
        let (mut low, mut high) = (EXPONENTS, 0_usize);
        let fast_sign = match weights {
            Weights::Const(1) if values.null_count() == 0 => Some(0_i64),
            Weights::Const(-1) if values.null_count() == 0 => Some(-1_i64),
            _ => None,
        };
        if let Some(flip) = fast_sign {
            // Every row valid, weight ±1. Decode first, branch-free so it vectorises: a cell index and a signed
            // mantissa per row (a special value adds 0 to its group's exponent-2047 cell, which no flush
            // reads); then scatter the block into the cells.
            let mut at_buf = [0_u32; CELL_BLOCK];
            let mut m_buf = [0_i64; CELL_BLOCK];
            let mut specials = false;
            for ((v, g), (at_out, m_out)) in raw[start..end]
                .iter()
                .zip(&groups[start..end])
                .zip(at_buf.iter_mut().zip(m_buf.iter_mut()))
            {
                let bits = v.to_bits();
                let exp = (bits >> 52) & 0x7ff;
                let special = exp == 0x7ff;
                specials |= special;
                let frac = bits & ((1 << 52) - 1);
                let implicit = u64::from(exp != 0) << 52;
                // < 2^53: fits i64; zero for a special value.
                let m = i64::try_from((frac | implicit) & 0_u64.wrapping_sub(u64::from(!special)))
                    .unwrap_or(0);
                // sign = -1 when the value's sign bit differs from the weight's: (m ^ s) - s negates.
                let s = flip ^ (0_i64.wrapping_sub(i64::try_from(bits >> 63).unwrap_or(0)));
                *m_out = (m ^ s).wrapping_sub(s);
                // g < 8 and exp < 2048: fits u32.
                *at_out = g
                    .wrapping_mul(GROUP_STRIDE_U32)
                    .wrapping_add(u32::try_from(exp).unwrap_or(0));
                let e = exp as usize;
                low = low.min(if special { EXPONENTS } else { e });
                high = high.max(if special { 0 } else { e });
            }
            let block = end.wrapping_sub(start);
            for (at, m) in at_buf[..block].iter().zip(&m_buf[..block]) {
                if let Some(c) = cells.get_mut(*at as usize) {
                    *c = c.wrapping_add(*m);
                }
            }
            if specials {
                for (v, g) in raw[start..end].iter().zip(&groups[start..end]) {
                    if (v.to_bits() >> 52) & 0x7ff == 0x7ff {
                        let w = flip.wrapping_mul(2).wrapping_add(1);
                        states[*g as usize].add(*v, w)?;
                        // `add` counted the row; the rows pass below counts it again.
                        rows[*g as usize] = rows[*g as usize].wrapping_sub(w);
                    }
                }
            }
            let w = flip.wrapping_mul(2).wrapping_add(1);
            for g in &groups[start..end] {
                rows[*g as usize] = rows[*g as usize].wrapping_add(w);
            }
        } else {
            for i in start..end {
                let w = weight_at(i);
                if w == 0 || !valid(i) {
                    continue;
                }
                let g = groups[i] as usize;
                let bits = raw[i].to_bits();
                let exp = ((bits >> 52) & 0x7ff) as usize;
                if exp == 0x7ff || (w != 1 && w != -1) {
                    states[g].add(raw[i], w)?;
                    continue;
                }
                let frac = bits & ((1 << 52) - 1);
                let mantissa = if exp == 0 { frac } else { frac | (1 << 52) };
                // mantissa < 2^53 fits i64; 512 of them fit a cell.
                let m = i64::try_from(mantissa).unwrap_or(0);
                let m = if (bits >> 63 == 1) != (w < 0) {
                    m.wrapping_neg()
                } else {
                    m
                };
                // g < 8 and exp < 2048: the index is in range.
                let at = g.wrapping_mul(GROUP_STRIDE).wrapping_add(exp);
                cells[at] = cells[at].wrapping_add(m);
                low = low.min(exp);
                high = high.max(exp);
                // At most 2^63 rows of weight ±1 per call: no overflow in practice; checked on flush.
                rows[g] = rows[g].wrapping_add(w);
            }
        }
        if low <= high {
            for (g, state) in states.iter_mut().enumerate() {
                let base = g.wrapping_mul(GROUP_STRIDE);
                for exp in low..=high {
                    let c = std::mem::take(&mut cells[base.wrapping_add(exp)]);
                    if c != 0 {
                        let shift = u32::try_from(exp.max(1).wrapping_sub(1)).unwrap_or(0);
                        state.place_counted(u128::from(c.unsigned_abs()), shift, c < 0);
                    }
                }
            }
        }
        for (state, r) in states.iter_mut().zip(&mut rows) {
            state.rows = checked(state.rows, i128::from(std::mem::take(r)))?;
        }
        start = end;
    }
    Ok(())
}

/// The low 64 bits of `v`.
fn low_word(v: u128) -> u64 {
    u64::try_from(v & u128::from(u64::MAX)).unwrap_or(0)
}

/// Rounds the non-negative normalised number in `limbs` (`limbs[i]` in `[0, 2^64)`, top limb `>= 0`) times
/// `2^-1074` to the nearest `f64`, ties to even.
fn round_to_f64(limbs: &[i128; LIMBS]) -> f64 {
    // Words of the magnitude; the top limb may hold more than 64 bits.
    let mut words = [0_u64; LIMBS + 1];
    for (word, limb) in words.iter_mut().zip(limbs) {
        *word = low_word(limb.unsigned_abs());
    }
    words[LIMBS] = low_word(limbs[LIMBS - 1].unsigned_abs() >> 64);
    let Some(hw) = words.iter().rposition(|w| *w != 0) else {
        return 0.0;
    };
    // hw <= LIMBS: no overflow in these index computations.
    let high = hw
        .wrapping_mul(64)
        .wrapping_add(63)
        .wrapping_sub(words[hw].leading_zeros() as usize);
    let bit = |i: usize| (words[i / 64] >> (i % 64)) & 1;
    if high < 53 {
        // m < 2^53: m * 2^-1074 is exactly representable (subnormal or normal).
        #[expect(clippy::cast_precision_loss, reason = "m < 2^53 converts exactly")]
        let m = words[0] as f64;
        return m * f64::from_bits(1);
    }
    // high >= 53 from here on.
    let lo = high.wrapping_sub(52);
    let mut q: u64 = 0;
    for i in (lo..=high).rev() {
        q = (q << 1) | bit(i);
    }
    let below = lo.wrapping_sub(1);
    let half = bit(below) == 1;
    let full = below / 64;
    let part = below % 64;
    let sticky = words[..full].iter().any(|w| *w != 0)
        || (part != 0 && words[full] & ((1_u64 << part).wrapping_sub(1)) != 0);
    let mut high = high;
    if half && (sticky || q & 1 == 1) {
        // q < 2^53, so q + 1 <= 2^53.
        q = q.wrapping_add(1);
        if q == 1 << 53 {
            q >>= 1;
            high = high.wrapping_add(1);
        }
    }
    // The leading bit's exponent: high - 1074, at most ~1,150.
    let exponent = i64::try_from(high)
        .unwrap_or(i64::MAX)
        .saturating_sub(i64::from(BIAS));
    if exponent > 1023 {
        return f64::INFINITY;
    }
    let field = u64::try_from(exponent.saturating_add(1023)).unwrap_or(0);
    f64::from_bits((field << 52) | (q & ((1 << 52) - 1)))
}

/// Neumaier's compensated sum, for insert-only inputs.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct CompensatedSum {
    sum: f64,
    compensation: f64,
    specials: f64,
    rows: i128,
}

impl CompensatedSum {
    /// An empty sum.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn term(&mut self, x: f64) {
        // Every term comes from a finite input (infinities and NaN go to `specials`). Once the running sum
        // overflows it keeps that sign, as Spark's left-to-right sum does: a finite term never moves ±Inf. The
        // compensation would be `inf - inf`, so it is no longer updated.
        if !self.sum.is_finite() {
            return;
        }
        let t = self.sum + x;
        if !t.is_finite() {
            self.sum = t;
            return;
        }
        if self.sum.abs() >= x.abs() {
            self.compensation += (self.sum - t) + x;
        } else {
            self.compensation += (x - t) + self.sum;
        }
        self.sum = t;
    }

    /// Adds `value` `weight` times.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a weight `<= 0` (the input is not insert-only: an engine bug) or a count overflow.
    pub fn add(&mut self, value: f64, weight: i64) -> Result<(), KernelError> {
        if weight <= 0 {
            return Err(KernelError::internal(
                "compensated floating-point sum: input is not insert-only",
            ));
        }
        self.rows = checked(self.rows, i128::from(weight))?;
        if !value.is_finite() {
            self.specials += value;
            return Ok(());
        }
        if weight == 1 {
            self.term(value);
            return Ok(());
        }
        // value * weight as exact products of two pieces of the weight (each < 2^32, exact in f64).
        #[expect(clippy::cast_precision_loss, reason = "both halves are below 2^32")]
        let (hi, lo) = (
            ((weight >> 32) as f64) * 4_294_967_296.0,
            (weight & 0xffff_ffff) as f64,
        );
        for w in [hi, lo] {
            if w != 0.0 {
                let p = value * w;
                self.term(p);
                if p.is_finite() {
                    // The exact rounding error of the product; undefined (`-inf`) once `p` overflowed.
                    self.term(value.mul_add(w, -p));
                }
            }
        }
        Ok(())
    }

    /// Adds every non-NULL value of `values`; `weights` must be `Const(c > 0)`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a weight column or a constant `<= 0`.
    pub fn add_column(
        &mut self,
        values: &Float64Array,
        weights: &Weights,
    ) -> Result<(), KernelError> {
        let Weights::Const(w) = weights else {
            return Err(KernelError::internal(
                "compensated floating-point sum: input has per-row weights",
            ));
        };
        for v in values.iter().flatten() {
            self.add(v, *w)?;
        }
        Ok(())
    }

    /// Weighted count of non-NULL rows.
    #[must_use]
    pub fn rows(&self) -> i128 {
        self.rows
    }

    /// The compensated sum.
    #[must_use]
    pub fn value(&self) -> f64 {
        if self.specials != 0.0 || !self.sum.is_finite() {
            return self.specials + self.sum;
        }
        self.sum + self.compensation
    }
}
