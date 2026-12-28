// SPDX-License-Identifier: Apache-2.0
//! The invertible aggregate state of `IncAggregateOp` (0.4 M1 design §2, "Invertible aggregate state" and
//! "Range guard").
//!
//! The batch accumulators are one-way under retraction (an overflow is sticky, a `seen` flag stays set), so an
//! incremental aggregate keeps its own state per group: the group's row count and, per call, an [`AggState`]:
//! the non-NULL count and, for SUM and AVG, the **exact** sum with `pos` (the sum of the positive inputs) and
//! `neg` (of the negative ones). Every value is a signed 256-bit integer in memory (integral and ANSI interval
//! inputs, at most 2^63 in magnitude, keep within `i128` while the count is an `i64`; decimal inputs within
//! 10^38 · 2^63 < 2^255), and every add is checked: a group whose row count leaves `i64` is
//! `KRISHIV_IVM_WEIGHT_OVERFLOW`. A Δ is netted in wide integers first ([`GroupState::apply_delta`]), so only the
//! group it leaves behind has to fit. The stored sum never carries the result type's check, so a retraction back
//! into range gives Spark's batch answer.
//!
//! [`AggState::emit`] computes the output from that state only: no non-NULL input is NULL; otherwise SUM is
//! the exact sum in its result type with Spark's overflow for it (ANSI integral `ARITHMETIC_OVERFLOW`, ANSI-off
//! integral wraps to `bigint`; decimal `ARITHMETIC_OVERFLOW` "Overflow in sum of decimals" with ANSI, NULL
//! without; intervals `INTERVAL_ARITHMETIC_OVERFLOW` ANSI on or off; `try_sum` NULL), and AVG divides as
//! Spark's `Average.evaluate` (decimal `NUMERIC_VALUE_OUT_OF_RANGE` with ANSI when the mean does not fit,
//! intervals `HALF_UP`). A decimal sum past its type is the one-partition answer (`local[1]`): Spark gives
//! `NUMERIC_VALUE_OUT_OF_RANGE` instead when every input partition's partial fits and only the merge
//! overflows (fixture `ivm-sum-order.json`, section `partitioned`). AVG over an integral input is the exact sum
//! rounded once to `double` and divided by the count. AVG and SUM over a floating-point input are never
//! incremental (`float_aggregate`), so [`IvmAggSpec::new`] refuses them.
//!
//! **Range guard.** Spark checks some sums at every addition (`try_sum`, ANSI integral `sum`, intervals) and
//! decimal sums at partition ends and merges, so its answer depends on order and partitioning exactly when a
//! partial sum leaves the result type's range. While `pos` and `neg` both fit, every prefix and partial fits,
//! and the exact sum is Spark's answer in any order. When one of them does not but the exact sum fits,
//! [`AggState::range_guard_hit`] is true: the exact sum is still emitted (a value Spark gives for the
//! prefix-safe order) and the refresh counts the group in `ivm_range_guard_groups`.
//!
//! Spark sums an integral AVG in `double`, which is exact up to 2^53. While `pos` and `neg` are both within it,
//! every value, prefix and partial is an exact `double`, and the exact sum gives Spark's bits in any order. Past
//! it Spark's last bits depend on order; the exact sum is emitted and the group is counted, whatever its sum: no
//! input order needs to give that value.
//!
//! The encoded form ([`GroupState::encode`]) is a state value; the specs are not stored (the plan fingerprint
//! pins them):
//!
//! ```text
//! group = 0x02 ‖ rows: i64 LE ‖ call* ‖ rep_len: u32 LE ‖ rep     (rep: the emitted RowValue(group key))
//!       | 0x01 ‖ rows: i64 LE ‖ call*                            (read only: no representative)
//! call  = count: i64 LE                                   (COUNT)
//!       | count: i64 LE ‖ sum ‖ pos ‖ neg                 (SUM, try_sum, AVG, try_avg)
//! sum, pos, neg = i128 LE (integral, ANSI interval) | i256 LE (decimal)
//! ```
//!
//! The representative is the group key `IncAggregateOp` last emitted (r6 R1, kept by
//! [`super::variants::KeyVariants`] over `agg_keys`), empty for a global aggregate and in a `0x01` value.
//! Readers accept `0x01` and `0x02` forever (ADR 0026, N reads N-1). An unknown version byte, a truncated or longer
//! value, a negative row count, a call whose `sum` is not `pos + neg` (or `pos < 0`, `neg > 0`), or whose
//! non-NULL `count` is negative or above the row count is an [`AggStateError`], which
//! the operator reports as `KRISHIV_IVM_STATE_CORRUPT` ([`AggStateError::into_error`]). An **update** that
//! would break one of those invariants ([`AggStateError::Invalid`]) is not corruption: the Δ retracted a row the
//! group never held, `IncAggregateOp`'s late retraction (§3), reported as `KRISHIV_IVM_LATE_RETRACTION`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Decimal64Type, Decimal128Type, DurationMicrosecondType, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, IntervalYearMonthType,
};
use arrow_array::{Array, ArrayRef, PrimitiveArray};
use arrow_buffer::i256;
use arrow_schema::{DataType, IntervalUnit, TimeUnit};
use krishiv_common::error::{
    KrishivError, KrishivIvmLateRetraction, KrishivIvmStateCorrupt, KrishivIvmWeightOverflow,
};

use crate::aggregate::{
    AggregateExpr, AggregateFunction, avg_decimal_wide, decimal_sum_overflow, interval_mean,
    interval_sum_overflow, long_overflow, out_of_range, unsupported,
};
use crate::error::{Result, internal};
use crate::rows::norm_key::is_null_value;

/// The first format byte: no representative (read only).
pub const AGG_STATE_V1: u8 = 0x01;

/// The format byte [`GroupState::encode`] writes: `0x01`'s layout followed by the representative.
pub const AGG_STATE_V2: u8 = 0x02;

/// A state that cannot be updated or a stored value that cannot be read.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum AggStateError {
    /// The leading format byte is not one this build reads.
    #[error("aggregate state format byte {0:#04x} is not one this build reads")]
    UnknownVersion(u8),
    /// The value ended early.
    #[error("aggregate state ends early")]
    Truncated,
    /// Bytes follow the last call (`0x01`) or the representative (`0x02`).
    #[error("aggregate state has {0} trailing bytes")]
    Trailing(usize),
    /// The values contradict each other (`sum != pos + neg`, a negative `pos`, a positive `neg`, an integral
    /// sum beyond `i128`).
    #[error("aggregate state is corrupt: {0}")]
    Corrupt(&'static str),
    /// An update takes a count or sum out of its stored range: more rows than `i64` counts.
    #[error("aggregate state overflows its {0}")]
    Overflow(&'static str),
    /// An update would break an invariant `decode` checks (a row or non-NULL count below zero, a non-NULL
    /// count above the row count, `pos < 0` or `neg > 0`): the Δ retracted a row the group never held. This is
    /// `IncAggregateOp`'s late-retraction event (design §3): a state that decoded cleanly holds every
    /// invariant, and the counts alone cannot see every case (a group holding `3` and the Δ `(5, -1)` breaks
    /// only the sign of `pos`). [`Self::into_error`] maps it to `KRISHIV_IVM_LATE_RETRACTION`.
    #[error("aggregate state update leaves an invalid {0}")]
    Invalid(&'static str),
    /// The number of calls does not match the specs.
    #[error("aggregate state holds {found} calls, the plan {expected}")]
    Calls {
        /// The calls the plan has.
        expected: usize,
        /// The calls the state has.
        found: usize,
    },
}

impl AggStateError {
    /// The error class of this failure for state `state_name` of operator `operator_id`, key group
    /// `key_group`:
    /// - [`Self::Invalid`] is a late retraction: `KRISHIV_IVM_LATE_RETRACTION` (SQLSTATE 22000) under every
    ///   `krishiv.ivm.lateRetraction` value. `IncAggregateOp` cannot tell which input row was late, so under
    ///   `warn_drop` it acts as `full_refresh` (§3): the refresher, which sees only the class, reruns in full
    ///   on this class under `warn_drop` and `full_refresh` and fails the refresh under `error`.
    /// - [`Self::Overflow`] is an update past the stored range: `KRISHIV_IVM_WEIGHT_OVERFLOW`, as for every other
    ///   operator's weights.
    /// - every other variant is a stored value that did not decode: `KRISHIV_IVM_STATE_CORRUPT` (SQLSTATE XX001),
    ///   never a reason for a silent full refresh.
    #[must_use]
    pub fn into_error(self, operator_id: u32, state_name: &str, key_group: u16) -> KrishivError {
        if matches!(self, Self::Invalid(_)) {
            return KrishivIvmLateRetraction {
                operator_id: operator_id.to_string(),
                state_name: state_name.to_owned(),
            }
            .into();
        }
        if matches!(self, Self::Overflow(_)) {
            return KrishivIvmWeightOverflow {
                operator_id: operator_id.to_string(),
                state_name: state_name.to_owned(),
            }
            .into();
        }
        KrishivIvmStateCorrupt {
            operator_id: operator_id.to_string(),
            state_name: state_name.to_owned(),
            key_group: key_group.to_string(),
            reason: self.to_string(),
        }
        .into()
    }
}

/// The aggregate an [`AggState`] serves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Count,
    Sum,
    TrySum,
    Avg,
    TryAvg,
}

/// The argument family, with what emit needs of the types.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Family {
    /// COUNT's arguments (any type).
    Any,
    /// `tinyint` .. `bigint`; the result is `bigint`.
    Integral,
    /// `tinyint` .. `bigint` under AVG, which Spark sums in `double`; the result is `double`.
    IntegralMean,
    /// `decimal(p, s)`: `in_scale` is the argument's scale, `buffer` the sum's precision (`min(38, p + 10)`),
    /// `(out_p, out_s)` the result type's.
    Decimal {
        in_scale: i8,
        buffer: u8,
        out_p: u8,
        out_s: i8,
    },
    /// `interval year to month` (months, an `int`).
    YearMonth,
    /// `interval day to second` (microseconds, a `bigint`).
    DayTime,
}

/// One incrementally maintained aggregate call: the function, its argument family and the session's ANSI mode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IvmAggSpec {
    op: Op,
    family: Family,
    ansi: bool,
    result_type: DataType,
}

impl IvmAggSpec {
    /// The spec of `expr` (`count`, `sum`, `try_sum`, `avg`, `try_avg` over a raw input) under
    /// `spark.sql.ansi.enabled = ansi`.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for any other function or argument type: classify routes those to a
    /// recompute (`float_aggregate`, `order_dependent_aggregate`, ...), so the operator never builds them.
    pub fn new(expr: &AggregateExpr, ansi: bool) -> Result<Self> {
        use AggregateFunction as F;
        let op = match &expr.function {
            F::Count => Op::Count,
            F::Sum => Op::Sum,
            F::TrySum => Op::TrySum,
            F::Avg => Op::Avg,
            F::TryAvg => Op::TryAvg,
            f => return Err(unsupported(format!("incremental aggregate {f:?}"))),
        };
        let result_type = expr.result_type()?;
        let family = match (op, &expr.arg_type, &result_type) {
            (Op::Count, _, _) => Family::Any,
            (
                Op::Sum | Op::TrySum,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
                _,
            ) => Family::Integral,
            (
                Op::Avg | Op::TryAvg,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
                DataType::Float64,
            ) => Family::IntegralMean,
            (
                _,
                DataType::Decimal64(p, s) | DataType::Decimal128(p, s),
                DataType::Decimal64(out_p, out_s) | DataType::Decimal128(out_p, out_s),
            ) if *s >= 0 => Family::Decimal {
                in_scale: *s,
                buffer: (*p + 10).min(38),
                out_p: *out_p,
                out_s: *out_s,
            },
            (_, DataType::Interval(IntervalUnit::YearMonth), _) => Family::YearMonth,
            (_, DataType::Duration(TimeUnit::Microsecond), _) => Family::DayTime,
            (_, t, _) => {
                return Err(unsupported(format!(
                    "incremental {:?} of {t}",
                    expr.function
                )));
            }
        };
        Ok(Self {
            op,
            family,
            ansi,
            result_type,
        })
    }

    /// The Spark result type (the batch aggregate's).
    #[must_use]
    pub fn result_type(&self) -> &DataType {
        &self.result_type
    }

    /// Whether the call keeps a sum (SUM, `try_sum`, AVG, `try_avg`), not only a count.
    #[must_use]
    pub fn keeps_sum(&self) -> bool {
        self.op != Op::Count
    }

    /// The argument value of row `row` of `column` as [`AggState::apply`] takes it: the integer, the unscaled
    /// decimal, the months or the microseconds; `None` for NULL. COUNT reads only whether it is NULL (a
    /// multi-argument `count(a, b)` passes `Some(0)` when every argument is non-NULL).
    ///
    /// # Errors
    /// An internal error for a column of another type than the spec's argument.
    pub fn value_at(&self, column: &ArrayRef, row: usize) -> Result<Option<i128>> {
        if is_null_value(column.as_ref(), row) {
            return Ok(None);
        }
        let v = match (self.family, column.data_type()) {
            (Family::Any, _) => 0,
            (Family::Integral | Family::IntegralMean, DataType::Int8) => {
                column.as_primitive::<Int8Type>().value(row).into()
            }
            (Family::Integral | Family::IntegralMean, DataType::Int16) => {
                column.as_primitive::<Int16Type>().value(row).into()
            }
            (Family::Integral | Family::IntegralMean, DataType::Int32) => {
                column.as_primitive::<Int32Type>().value(row).into()
            }
            (Family::Integral | Family::IntegralMean, DataType::Int64) => {
                column.as_primitive::<Int64Type>().value(row).into()
            }
            (Family::Decimal { .. }, DataType::Decimal64(..)) => {
                column.as_primitive::<Decimal64Type>().value(row).into()
            }
            (Family::Decimal { .. }, DataType::Decimal128(..)) => {
                column.as_primitive::<Decimal128Type>().value(row)
            }
            (Family::YearMonth, DataType::Interval(IntervalUnit::YearMonth)) => column
                .as_primitive::<IntervalYearMonthType>()
                .value(row)
                .into(),
            (Family::DayTime, DataType::Duration(TimeUnit::Microsecond)) => column
                .as_primitive::<DurationMicrosecondType>()
                .value(row)
                .into(),
            (_, t) => {
                return Err(internal(format!(
                    "incremental aggregate argument of type {t}"
                )));
            }
        };
        Ok(Some(v))
    }

    /// Whether `v` fits the sum's type: `bigint` (integral, day-time), `int` (year-month), fewer than `buffer`
    /// digits (decimal), or the integers a `double` holds exactly (the mean of integers).
    fn fits(&self, v: i256) -> bool {
        match self.family {
            Family::Any => true,
            Family::Integral | Family::DayTime => {
                v.to_i128().is_some_and(|v| i64::try_from(v).is_ok())
            }
            Family::IntegralMean => v
                .to_i128()
                .is_some_and(|v| v.unsigned_abs() <= EXACT_DOUBLE),
            Family::YearMonth => v.to_i128().is_some_and(|v| i32::try_from(v).is_ok()),
            Family::Decimal { buffer, .. } => {
                let bound = i256::from_i128(pow10(buffer));
                v < bound && v > bound.wrapping_neg()
            }
        }
    }

    /// The width of `sum`, `pos` and `neg` in the encoded state.
    fn width(&self) -> usize {
        match self.family {
            Family::Any => 0,
            Family::Decimal { .. } => 32,
            Family::Integral | Family::IntegralMean | Family::YearMonth | Family::DayTime => 16,
        }
    }

    /// Whether Spark's answer for this call can depend on input order and partitioning at all: every SUM and
    /// AVG except ANSI-off integral `sum`, which wraps in any order.
    fn order_sensitive(&self) -> bool {
        match (self.op, self.family) {
            (Op::Count, _) => false,
            (Op::Sum, Family::Integral) => self.ansi,
            _ => true,
        }
    }
}

/// 2^53: every integer up to this magnitude is a `double`.
const EXACT_DOUBLE: u128 = 1 << f64::MANTISSA_DIGITS;

/// `10^p` for `p ≤ 38`.
fn pow10(p: u8) -> i128 {
    10_i128.pow(u32::from(p.min(38)))
}

/// One call's state in one group: the non-NULL count and, for SUM and AVG, the exact sum with its positive and
/// negative parts. Both parts are exact under retraction (`pos ≥ 0 ≥ neg`, `sum = pos + neg`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AggState {
    count: i64,
    sum: i256,
    pos: i256,
    neg: i256,
}

impl Default for AggState {
    fn default() -> Self {
        Self {
            count: 0,
            sum: i256::ZERO,
            pos: i256::ZERO,
            neg: i256::ZERO,
        }
    }
}

/// A stored count and its net change, when the result is a count again.
fn add_count(held: i64, net: i128, what: &'static str) -> Result<i64, AggStateError> {
    i128::from(held)
        .checked_add(net)
        .and_then(|n| i64::try_from(n).ok())
        .ok_or(AggStateError::Overflow(what))
}

/// The net change of one call in one group. Its sums cannot leave `i256` before the count of rows behind them leaves
/// `i64` many times over.
#[derive(Clone, Copy, Debug)]
struct NetCall {
    count: i128,
    pos: i256,
    neg: i256,
}

impl Default for NetCall {
    fn default() -> Self {
        Self {
            count: 0,
            pos: i256::ZERO,
            neg: i256::ZERO,
        }
    }
}

impl NetCall {
    fn add(&mut self, x: Option<i128>, w: i64) -> Result<(), AggStateError> {
        let Some(x) = x else {
            return Ok(());
        };
        let count = self.count.checked_add(w.into());
        self.count = count.ok_or(AggStateError::Overflow("count"))?;
        let d = i256::from_i128(x)
            .checked_mul(i256::from_i128(w.into()))
            .ok_or(AggStateError::Overflow("sum"))?;
        let part = if x > 0 { &mut self.pos } else { &mut self.neg };
        *part = part.checked_add(d).ok_or(AggStateError::Overflow("sum"))?;
        Ok(())
    }
}

impl AggState {
    /// Applies one input row of weight `w` (positive inserts, negative retracts): `x` is
    /// [`IvmAggSpec::value_at`]'s value, `None` for NULL (counted by nothing).
    ///
    /// # Errors
    /// [`AggStateError::Overflow`] when the count or a sum leaves its stored range; [`AggStateError::Invalid`]
    /// when the result would have a negative count,
    /// `pos < 0`, `neg > 0` or a nonzero `pos` / `neg` at a non-NULL count of zero (`+5` then `-3` into an
    /// empty group: a value [`GroupState::decode`] refuses). The state is left unchanged then.
    pub fn apply(&mut self, x: Option<i128>, w: i64) -> Result<(), AggStateError> {
        let mut net = NetCall::default();
        net.add(x, w)?;
        self.apply_net(&net)
    }

    /// Applies a net change. All or nothing.
    fn apply_net(&mut self, net: &NetCall) -> Result<(), AggStateError> {
        let add = |a: i256, b: i256, what| a.checked_add(b).ok_or(AggStateError::Overflow(what));
        let pos = add(self.pos, net.pos, "pos")?;
        let neg = add(self.neg, net.neg, "neg")?;
        let next = Self {
            count: add_count(self.count, net.count, "count")?,
            sum: add(add(self.sum, net.pos, "sum")?, net.neg, "sum")?,
            pos,
            neg,
        };
        next.check().map_err(|e| match e {
            AggStateError::Corrupt(what) => AggStateError::Invalid(what),
            other => other,
        })?;
        *self = next;
        Ok(())
    }

    /// The number of non-NULL inputs (COUNT's value).
    #[must_use]
    pub fn count(&self) -> i64 {
        self.count
    }

    /// Whether the group is one the range guard counts (`ivm_range_guard_groups`): `pos` or `neg` leaves the
    /// result type's range while the exact sum fits it, so Spark's own answer depends on order and the exact
    /// sum is emitted as a value Spark gives for some order. For the mean of integers the exact sum may be past
    /// 2^53 too.
    #[must_use]
    pub fn range_guard_hit(&self, spec: &IvmAggSpec) -> bool {
        spec.order_sensitive()
            && self.count > 0
            && (spec.family == Family::IntegralMean || spec.fits(self.sum))
            && !(spec.fits(self.pos) && spec.fits(self.neg))
    }

    /// The output value in the result type's unit (COUNT and integral SUM: the `bigint`; decimal: the unscaled
    /// value at the result scale; intervals: months or microseconds; the mean of integers: the bits of the
    /// `double`, `f64::to_bits`); `None` for NULL.
    ///
    /// # Errors
    /// Spark's overflow of the call (see the module docs): `ARITHMETIC_OVERFLOW`,
    /// `NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION` or `INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION`.
    pub fn emit(&self, spec: &IvmAggSpec) -> Result<Option<i128>> {
        if spec.op == Op::Count {
            return Ok(Some(self.count.into()));
        }
        if self.count <= 0 {
            return Ok(None);
        }
        let fits = spec.fits(self.sum);
        let raises = spec.ansi && matches!(spec.op, Op::Sum | Op::Avg);
        let exact = || {
            self.sum
                .to_i128()
                .ok_or_else(|| internal("incremental sum beyond i128".to_owned()))
        };
        match spec.family {
            Family::Any => Err(internal(
                "incremental sum without an argument family".to_owned(),
            )),
            Family::IntegralMean => {
                let mean = double(exact()?) / double(self.count.into());
                Ok(Some(mean.to_bits().into()))
            }
            Family::Integral if fits => exact().map(Some),
            Family::Integral => match spec.op {
                Op::Sum if spec.ansi => Err(long_overflow()),
                // ANSI-off `sum` wraps: the low 64 bits, the same in every order.
                Op::Sum => {
                    let low = self.sum.to_le_bytes();
                    let low = low
                        .first_chunk::<8>()
                        .ok_or_else(|| internal("i256 has 32 bytes".to_owned()))?;
                    Ok(Some(i64::from_le_bytes(*low).into()))
                }
                _ => Ok(None),
            },
            Family::Decimal { .. } if !fits => {
                if raises {
                    Err(decimal_sum_overflow(if spec.op == Op::Sum {
                        "sum"
                    } else {
                        "avg"
                    }))
                } else {
                    Ok(None)
                }
            }
            Family::Decimal { .. } if matches!(spec.op, Op::Sum | Op::TrySum) => exact().map(Some),
            Family::Decimal {
                in_scale,
                out_p,
                out_s,
                ..
            } => match avg_decimal_wide(self.sum, in_scale, self.count, out_p, out_s) {
                (Some(v), _) => Ok(Some(v)),
                (None, text) if raises => Err(out_of_range(text, out_p, out_s)),
                (None, _) => Ok(None),
            },
            Family::YearMonth | Family::DayTime if !fits => {
                if matches!(spec.op, Op::Sum | Op::Avg) {
                    Err(interval_sum_overflow())
                } else {
                    Ok(None)
                }
            }
            Family::YearMonth | Family::DayTime if matches!(spec.op, Op::Sum | Op::TrySum) => {
                exact().map(Some)
            }
            Family::YearMonth | Family::DayTime => {
                let sum = i64::try_from(exact()?)
                    .map_err(|_| internal("incremental interval sum beyond bigint".to_owned()))?;
                Ok(Some(interval_mean(sum, self.count)))
            }
        }
    }

    fn check(&self) -> Result<(), AggStateError> {
        if self.count < 0 {
            return Err(AggStateError::Corrupt("a non-NULL count is negative"));
        }
        if self.pos < i256::ZERO || self.neg > i256::ZERO {
            return Err(AggStateError::Corrupt("a sum part has the wrong sign"));
        }
        if self.pos.checked_add(self.neg) != Some(self.sum) {
            return Err(AggStateError::Corrupt("sum is not pos + neg"));
        }
        if self.count == 0 && (self.pos != i256::ZERO || self.neg != i256::ZERO) {
            return Err(AggStateError::Corrupt("a sum part without a non-NULL row"));
        }
        Ok(())
    }
}

/// One group's state: its row count (weights of every row, NULLs included) and one [`AggState`] per call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupState {
    rows: i64,
    calls: Vec<AggState>,
    rep: Vec<u8>,
}

impl GroupState {
    /// An empty group of `calls` calls.
    #[must_use]
    pub fn new(calls: usize) -> Self {
        Self {
            rows: 0,
            calls: vec![AggState::default(); calls],
            rep: Vec::new(),
        }
    }

    /// The emitted representative of the group key, `RowValue(group key)` (empty for a global aggregate): the key
    /// columns of the group's output row, so its `-1` retracts exactly the row downstream received. A `0x01` value
    /// decodes with an empty representative; for a keyed group that is not a valid `RowValue`, so the operator
    /// treats it as `missing_operator_state` (or corrupt) and never emits it. No build wrote `0x01` to a real root.
    #[must_use]
    pub fn rep(&self) -> &[u8] {
        &self.rep
    }

    /// Stores the representative [`super::variants::KeyVariants::apply`] gave the group after a Δ.
    pub fn set_rep(&mut self, rep: Vec<u8>) {
        self.rep = rep;
    }

    /// The group's row count (the sum of its rows' weights).
    #[must_use]
    pub fn rows(&self) -> i64 {
        self.rows
    }

    /// The calls' states, in plan order.
    #[must_use]
    pub fn calls(&self) -> &[AggState] {
        &self.calls
    }

    /// Applies one input row of weight `w`: `values[i]` is call `i`'s argument value
    /// ([`IvmAggSpec::value_at`]). All or nothing: on an error the group is unchanged. A Δ of several rows goes
    /// through [`Self::apply_delta`]: applied row by row, a retraction before its insertion breaks an invariant the
    /// whole Δ keeps (`-(3)` then `+(3)` into an empty group).
    ///
    /// # Errors
    /// As [`Self::apply_delta`].
    pub fn apply(&mut self, values: &[Option<i128>], w: i64) -> Result<(), AggStateError> {
        self.apply_delta(&[(values, w)])
    }

    /// Applies one group's Δ (`(values, w)` per row, as [`Self::apply`]) as its net change, so the order of `rows`
    /// does not matter and only the group the Δ leaves has to hold the invariants and fit the stored range (design
    /// §3 r18, Δ order per group). All or nothing: on an error the group is unchanged.
    ///
    /// # Errors
    /// [`AggStateError::Overflow`] when the row count or a call's state would leave its stored range;
    /// [`AggStateError::Calls`] when a row does not have one value per call; [`AggStateError::Invalid`] when the row
    /// count would go below zero or below a call's non-NULL count, or as [`AggState::apply`].
    pub fn apply_delta(&mut self, rows: &[(&[Option<i128>], i64)]) -> Result<(), AggStateError> {
        let mut net_rows = 0_i128;
        let mut net = vec![NetCall::default(); self.calls.len()];
        for &(values, w) in rows {
            if values.len() != net.len() {
                return Err(AggStateError::Calls {
                    expected: net.len(),
                    found: values.len(),
                });
            }
            net_rows = net_rows
                .checked_add(w.into())
                .ok_or(AggStateError::Overflow("row count"))?;
            for (call, &x) in net.iter_mut().zip(values) {
                call.add(x, w)?;
            }
        }
        let rows = add_count(self.rows, net_rows, "row count")?;
        let mut calls = self.calls.clone();
        for (call, net) in calls.iter_mut().zip(&net) {
            call.apply_net(net)?;
        }
        check_rows(rows, &calls).map_err(|e| match e {
            AggStateError::Corrupt(what) => AggStateError::Invalid(what),
            other => other,
        })?;
        self.rows = rows;
        self.calls = calls;
        Ok(())
    }

    /// Appends the encoded state (format `0x02`, module docs) to `out`.
    ///
    /// # Errors
    /// [`AggStateError::Calls`] when `specs` does not have one spec per call; [`AggStateError::Corrupt`] for
    /// an integral or interval sum beyond `i128` (never from [`Self::apply`]) or a representative longer than
    /// `u32::MAX` bytes (a state key is capped far below).
    pub fn encode(&self, specs: &[IvmAggSpec], out: &mut Vec<u8>) -> Result<(), AggStateError> {
        if specs.len() != self.calls.len() {
            return Err(AggStateError::Calls {
                expected: specs.len(),
                found: self.calls.len(),
            });
        }
        out.push(AGG_STATE_V2);
        out.extend_from_slice(&self.rows.to_le_bytes());
        for (spec, call) in specs.iter().zip(&self.calls) {
            out.extend_from_slice(&call.count.to_le_bytes());
            match spec.width() {
                0 => {}
                32 => {
                    for v in [call.sum, call.pos, call.neg] {
                        out.extend_from_slice(&v.to_le_bytes());
                    }
                }
                _ => {
                    for v in [call.sum, call.pos, call.neg] {
                        let v = v
                            .to_i128()
                            .ok_or(AggStateError::Corrupt("an integral sum beyond i128"))?;
                        out.extend_from_slice(&v.to_le_bytes());
                    }
                }
            }
        }
        let rep_len = u32::try_from(self.rep.len())
            .map_err(|_| AggStateError::Corrupt("a representative longer than u32::MAX bytes"))?;
        out.extend_from_slice(&rep_len.to_le_bytes());
        out.extend_from_slice(&self.rep);
        Ok(())
    }

    /// Reads a state [`Self::encode`] wrote for `specs`.
    ///
    /// # Errors
    /// [`AggStateError`] for an unknown version byte, a truncated or longer value, or contradicting values.
    pub fn decode(specs: &[IvmAggSpec], bytes: &[u8]) -> Result<Self, AggStateError> {
        let mut r = Reader { bytes };
        let with_rep = match r.take::<1>()? {
            [AGG_STATE_V1] => false,
            [AGG_STATE_V2] => true,
            [v] => return Err(AggStateError::UnknownVersion(v)),
        };
        let rows = i64::from_le_bytes(r.take()?);
        let mut calls = Vec::with_capacity(specs.len());
        for spec in specs {
            let count = i64::from_le_bytes(r.take()?);
            let mut wide = || -> Result<i256, AggStateError> {
                Ok(match spec.width() {
                    32 => i256::from_le_bytes(r.take()?),
                    _ => i256::from_i128(i128::from_le_bytes(r.take()?)),
                })
            };
            let call = if spec.width() == 0 {
                AggState {
                    count,
                    ..AggState::default()
                }
            } else {
                let (sum, pos, neg) = (wide()?, wide()?, wide()?);
                AggState {
                    count,
                    sum,
                    pos,
                    neg,
                }
            };
            call.check()?;
            calls.push(call);
        }
        let rep = if with_rep {
            let len = usize::try_from(u32::from_le_bytes(r.take()?))
                .map_err(|_| AggStateError::Truncated)?;
            r.take_slice(len)?.to_vec()
        } else {
            Vec::new()
        };
        if !r.bytes.is_empty() {
            return Err(AggStateError::Trailing(r.bytes.len()));
        }
        check_rows(rows, &calls)?;
        Ok(Self { rows, calls, rep })
    }
}

/// The group-level invariants: `rows >= 0` and no call's non-NULL count above `rows`.
fn check_rows(rows: i64, calls: &[AggState]) -> Result<(), AggStateError> {
    if rows < 0 {
        return Err(AggStateError::Corrupt("the row count is negative"));
    }
    if calls.iter().any(|c| c.count > rows) {
        return Err(AggStateError::Corrupt(
            "a non-NULL count exceeds the row count",
        ));
    }
    Ok(())
}

/// A cursor over an encoded state.
struct Reader<'a> {
    bytes: &'a [u8],
}

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], AggStateError> {
        let (head, rest) = self
            .bytes
            .split_first_chunk::<N>()
            .ok_or(AggStateError::Truncated)?;
        self.bytes = rest;
        Ok(*head)
    }

    fn take_slice(&mut self, len: usize) -> Result<&[u8], AggStateError> {
        let (head, rest) = self
            .bytes
            .split_at_checked(len)
            .ok_or(AggStateError::Truncated)?;
        self.bytes = rest;
        Ok(head)
    }
}

/// `v` as the nearest `double`, ties to even, as Spark's cast of a `bigint`.
#[expect(
    clippy::cast_precision_loss,
    reason = "the rounding is AVG's: Spark sums and divides in double"
)]
fn double(v: i128) -> f64 {
    v as f64
}

/// A column of [`AggState::emit`] values of `spec`'s result type.
///
/// # Errors
/// An internal error for a value outside the result type's carrier (never from `emit`).
pub fn emit_array(spec: &IvmAggSpec, values: &[Option<i128>]) -> Result<ArrayRef> {
    fn narrow<T: TryFrom<i128>>(values: &[Option<i128>]) -> Result<Vec<Option<T>>> {
        values
            .iter()
            .map(|v| v.map(T::try_from).transpose())
            .collect::<Result<_, _>>()
            .map_err(|_| internal("incremental aggregate value beyond its type".to_owned()))
    }
    let t = spec.result_type.clone();
    Ok(match &t {
        DataType::Int64 => Arc::new(PrimitiveArray::<Int64Type>::from(narrow::<i64>(values)?)),
        DataType::Float64 => Arc::new(
            narrow::<u64>(values)?
                .into_iter()
                .map(|v| v.map(f64::from_bits))
                .collect::<PrimitiveArray<Float64Type>>(),
        ),
        DataType::Decimal64(..) => Arc::new(
            PrimitiveArray::<Decimal64Type>::from(narrow::<i64>(values)?).with_data_type(t),
        ),
        DataType::Decimal128(..) => {
            Arc::new(PrimitiveArray::<Decimal128Type>::from(values.to_vec()).with_data_type(t))
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            Arc::new(PrimitiveArray::<IntervalYearMonthType>::from(
                narrow::<i32>(values)?,
            ))
        }
        DataType::Duration(TimeUnit::Microsecond) => Arc::new(PrimitiveArray::<
            DurationMicrosecondType,
        >::from(narrow::<i64>(
            values,
        )?)),
        t => {
            return Err(internal(format!(
                "incremental aggregate result of type {t}"
            )));
        }
    })
}

#[cfg(all(test, not(loom)))]
mod tests;
