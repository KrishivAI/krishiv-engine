// SPDX-License-Identifier: Apache-2.0
//! Aggregates over frames that do not start at the partition's first row
//! or end at the current row or peer group: `ROWS` frames with offsets
//! (`n PRECEDING`, `m FOLLOWING`) and frames ending at the partition's
//! last row (`CURRENT ROW AND UNBOUNDED FOLLOWING`, P2-T055 part 2).
//!
//! Each row's frame is a range of the unit's rows, empty when its start is
//! not below its end. The value of a frame is the aggregate of its rows
//! folded in order, as Spark's frames fold them (its sliding frame
//! re-folds the rows from the frame's start whenever the frame moves), so
//! the method depends on the aggregate:
//! - **Segment tree** (Leis et al., VLDB 2015, `research/papers.md` A10,
//!   §4.3.4) for the aggregates whose partial states merge to the same
//!   value in any grouping: `count`, `min`, `max`, `first`, `last`, and an
//!   integer `sum` that wraps (not ANSI). Leaves are rows, each inner node
//!   the merge of its two children (left, then right), and a frame merges
//!   O(log n) nodes left to right. Through the aggregate's own
//!   [`Accumulator`] states, so values, NULLs and orderings are its.
//! - **Removable cumulative** (§4.3.3) for a decimal `sum` or `avg`, exact
//!   in `i256`: a frame's sum and count are differences of prefix sums.
//! - **Strings and binaries** (`min`/`max`/`first`/`last`) pick a row: a
//!   segment tree of row indices compared by bytes, or the next or previous
//!   row that counts; values are gathered as views, never copied.
//! - **In order** for a floating-point `sum` or `avg`, an integer `sum`
//!   under ANSI, the moment aggregates (`var_*`, `stddev_*`, `skewness`,
//!   `kurtosis`, `corr`, `covar_*`, `regr_*`), `product` and `max_by`/`min_by`:
//!   rounding, overflow and ties depend on the order and grouping of the
//!   rows, so each frame folds its rows from its start, as Spark's does
//!   (O(rows × frame) like Spark's).
//! - **Running** for `percentile_approx` and `approx_count_distinct` over a
//!   frame from the partition's start ([`running`]): their rows fold once,
//!   in order, and each row's value is frozen where its frame ends, as
//!   Spark's `UnboundedPrecedingWindowFunctionFrame` evaluates its live
//!   buffer. `percentile_approx` must not be refolded per frame: Spark's
//!   evaluation compresses the summary in place, so the rows after an
//!   evaluation meet a compressed summary. Over any other frame they fold
//!   in order, a block of rows at a time so that one state per row is
//!   never held for the whole unit (their states are large: the
//!   HyperLogLog registers, the summary).

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, UInt32Array};
use arrow_buffer::i256;
use arrow_schema::DataType;
use krishiv_types::batch::Weights;

use super::eval::{
    Slice, arguments, decimal_array, decimal_value, decimals, exact_decimal, filter_mask, id,
    passes, picks_bytes, replaces, to_view, view_type, width,
};
use super::{FrameBound, FrameUnits, WindowFrame, WindowFunction, WindowFunctionPlan};
use crate::aggregate::{Accumulator, AggInput, AggregateExpr, AggregateFunction, Running};
use krishiv_common::error::{ArithmeticOverflow, BinaryArithmeticOverflow};

use crate::aggregate::long_overflow;
use crate::error::{Result, internal};

/// Merges per call of a frame query, and folded rows per call of an
/// in-order fold: bounds the scratch of one step.
pub(super) const CHUNK: usize = 1 << 14;

/// The rows of one partition unit as the frame computation needs them.
pub(super) struct Rows<'a> {
    /// Each row's partition, `[start, end)`.
    pub(super) part: &'a dyn Fn(usize) -> (usize, usize),
    /// Each row's peer group, `[start, end)`.
    pub(super) peers: &'a dyn Fn(usize) -> (usize, usize),
    pub(super) n: usize,
    /// The ordering key of each row, for `RANGE` frames with value bounds.
    pub(super) order: Option<&'a RangeKeys>,
}

/// The values of the one ordering column of a unit, as a `RANGE` frame
/// with value bounds compares them: integers, decimals (unscaled) and
/// dates as `i128`, floats as `f64`.
pub(super) struct RangeKeys {
    keys: Keys,
    valid: Vec<bool>,
    descending: bool,
    nulls_first: bool,
    /// The range of the key's integer type (none for decimals and dates).
    limits: Option<(i128, i128)>,
    ansi: bool,
    /// The keys are `FLOAT`: the sum is rounded to a single.
    single: bool,
    /// What a year-month interval bound moves the key by (calendar months).
    calendar: Calendar,
}

/// How a key moves by a number of calendar months: days of a `DATE`, or microseconds of a timestamp in the
/// session zone (`None`: `TIMESTAMP_NTZ`). An interval key (months, or microseconds) takes an interval bound by
/// plain addition. Other keys take no interval bound.
enum Calendar {
    None,
    Interval,
    Date,
    Timestamp(Option<krishiv_kernels::datetime::ZoneRef>),
}

enum Keys {
    Int(Vec<i128>),
    Float(Vec<f64>),
}

/// Bytes per row of a [`RangeKeys`].
pub(super) const RANGE_KEY_BYTES: usize = size_of::<i128>() + size_of::<bool>();

impl RangeKeys {
    /// The keys of column `column` over `slices`; `None` for a type a value
    /// bound cannot be taken over.
    pub(super) fn new(
        slices: &[Slice<'_>],
        column: usize,
        descending: bool,
        nulls_first: bool,
        ansi: bool,
        zone: &krishiv_kernels::datetime::ZoneRef,
    ) -> Result<Option<Self>> {
        use arrow_array::types::{
            Date32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int8Type,
            Int16Type, Int32Type, Int64Type, TimestampMicrosecondType,
        };
        let Some(first) = slices.first() else {
            return Ok(None);
        };
        let ty = first
            .batch
            .columns()
            .get(column)
            .ok_or_else(|| internal(format!("window order column {column} out of range")))?
            .data_type()
            .clone();
        let float = matches!(ty, DataType::Float32 | DataType::Float64);
        if !float
            && !matches!(
                ty,
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Date32
                    | DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _)
                    | DataType::Duration(arrow_schema::TimeUnit::Microsecond)
                    | DataType::Interval(arrow_schema::IntervalUnit::YearMonth)
                    | DataType::Decimal64(..)
                    | DataType::Decimal128(..)
            )
        {
            return Ok(None);
        }
        let rows: usize = slices.iter().map(|s| s.len).sum();
        let mut valid = Vec::with_capacity(rows);
        let mut ints: Vec<i128> = Vec::with_capacity(if float { 0 } else { rows });
        let mut floats: Vec<f64> = Vec::with_capacity(if float { rows } else { 0 });
        for s in slices {
            let col = s
                .batch
                .columns()
                .get(column)
                .ok_or_else(|| internal(format!("window order column {column} out of range")))?
                .slice(s.offset, s.len);
            for i in 0..col.len() {
                valid.push(col.is_valid(i));
            }
            macro_rules! ints {
                ($t:ty) => {{
                    let a = col.as_primitive::<$t>();
                    ints.extend((0..a.len()).map(|i| i128::from(a.value(i))));
                }};
            }
            match col.data_type() {
                DataType::Int8 => ints!(Int8Type),
                DataType::Int16 => ints!(Int16Type),
                DataType::Int32 => ints!(Int32Type),
                DataType::Int64 => ints!(Int64Type),
                DataType::Date32 => ints!(Date32Type),
                DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, _) => {
                    ints!(arrow_array::types::TimestampNanosecondType);
                }
                DataType::Timestamp(..) => ints!(TimestampMicrosecondType),
                DataType::Duration(arrow_schema::TimeUnit::Microsecond) => {
                    ints!(arrow_array::types::DurationMicrosecondType);
                }
                DataType::Interval(arrow_schema::IntervalUnit::YearMonth) => {
                    ints!(arrow_array::types::IntervalYearMonthType);
                }
                DataType::Decimal64(..) => {
                    let a = col.as_primitive::<Decimal64Type>();
                    ints.extend((0..a.len()).map(|i| i128::from(a.value(i))));
                }
                DataType::Decimal128(..) => {
                    let a = col.as_primitive::<Decimal128Type>();
                    ints.extend((0..a.len()).map(|i| a.value(i)));
                }
                DataType::Float32 => {
                    let a = col.as_primitive::<Float32Type>();
                    floats.extend((0..a.len()).map(|i| f64::from(a.value(i))));
                }
                DataType::Float64 => {
                    let a = col.as_primitive::<Float64Type>();
                    floats.extend((0..a.len()).map(|i| a.value(i)));
                }
                other => return Err(internal(format!("a window order column of type {other}"))),
            }
        }
        let calendar = match &ty {
            DataType::Date32 => Calendar::Date,
            // A `TIMESTAMP` carries a zone marker; its zone is the session's.
            DataType::Timestamp(_, Some(_)) => Calendar::Timestamp(Some(zone.clone())),
            DataType::Timestamp(_, None) => Calendar::Timestamp(None),
            DataType::Duration(_) | DataType::Interval(_) => Calendar::Interval,
            _ => Calendar::None,
        };
        Ok(Some(Self {
            calendar,
            keys: if float {
                Keys::Float(floats)
            } else {
                Keys::Int(ints)
            },
            valid,
            descending,
            nulls_first,
            limits: match ty {
                DataType::Int8 => Some((i8::MIN.into(), i8::MAX.into())),
                DataType::Int16 => Some((i16::MIN.into(), i16::MAX.into())),
                DataType::Int32 | DataType::Date32 | DataType::Interval(_) => {
                    Some((i32::MIN.into(), i32::MAX.into()))
                }
                DataType::Int64 | DataType::Duration(_) => Some((i64::MIN.into(), i64::MAX.into())),
                _ => None,
            },
            ansi,
            single: ty == DataType::Float32,
        }))
    }

    /// `bound` as a value bound: `CURRENT ROW` is the distance 0, which
    /// Spark's frames compare through the same bound ordering.
    pub(super) fn offset(&self, bound: FrameBound) -> FrameBound {
        match (bound, &self.keys) {
            (FrameBound::CurrentRow, Keys::Int(_)) => FrameBound::RangeInt(0),
            (FrameBound::CurrentRow, _) => FrameBound::RangeFloat(0.0_f64.to_bits()),
            (b, _) => b,
        }
    }

    /// How row `j` orders against `target` (the current row's key moved by
    /// the bound; `None` when that key is NULL): `Less` when `j` sorts
    /// before it.
    pub(super) fn cmp(&self, j: usize, target: Option<&Target>) -> Result<std::cmp::Ordering> {
        use std::cmp::Ordering;
        let Some(target) = target else {
            return Ok(match (self.valid[j], self.nulls_first) {
                (false, _) => Ordering::Equal,
                (true, true) => Ordering::Greater,
                (true, false) => Ordering::Less,
            });
        };
        if !self.valid[j] {
            return Ok(if self.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            });
        }
        let ord = match (&self.keys, target) {
            (Keys::Int(k), Target::Int(t)) => k[j].cmp(t),
            (Keys::Float(k), Target::Float(t)) => float_cmp(k[j], *t),
            _ => {
                return Err(internal(
                    "a range bound of another kind than its key".to_owned(),
                ));
            }
        };
        Ok(if self.descending { ord.reverse() } else { ord })
    }

    /// The interval key `key` moved by an interval bound: Spark's exact interval addition, which raises past the
    /// type's range whatever the ANSI mode. A descending order negates the bound, which raises for `min`, the
    /// type's most negative value.
    fn interval_target(&self, key: i128, bound: i128, min: i128) -> Result<Option<Target>> {
        let bound = match self.descending {
            true if bound == min => {
                return Err(
                    krishiv_common::error::IntervalArithmeticOverflowWithoutSuggestion {}.into(),
                );
            }
            true => -bound,
            false => bound,
        };
        let sum = key.saturating_add(bound);
        match self.limits {
            Some((low, high)) if (low..=high).contains(&sum) => Ok(Some(Target::Int(sum))),
            _ => Err(
                krishiv_common::error::IntervalArithmeticOverflowWithSuggestion {
                    function_name: "`try_add`".to_owned(),
                }
                .into(),
            ),
        }
    }

    /// Row `i`'s key moved by the bound (`PRECEDING` is negative; a
    /// descending order moves the other way), in the key's type: past its
    /// range the sum raises under ANSI and wraps otherwise, as Spark's
    /// `Add` of the key and the bound does. `None` for a NULL key.
    pub(super) fn target(&self, i: usize, bound: FrameBound) -> Result<Option<Target>> {
        if !self.valid[i] {
            return Ok(None);
        }
        let sign: i128 = if self.descending { -1 } else { 1 };
        match (&self.keys, bound) {
            (Keys::Int(k), FrameBound::RangeInt(off)) => {
                let limits = self.limits;
                // A descending order negates the bound in the key's type (Spark's `UnaryMinus`),
                // which under ANSI raises for the type's minimum even if the sum would fit.
                if let (true, true, Some((min, max))) = (self.descending, self.ansi, limits)
                    && off == min
                {
                    let message = match max {
                        m if m == i128::from(i8::MAX) => "byte overflow",
                        m if m == i128::from(i16::MAX) => "short overflow",
                        m if m == i128::from(i32::MAX) => "integer overflow",
                        _ => "long overflow",
                    };
                    return Err(ArithmeticOverflow {
                        message: message.to_owned(),
                        alternative: String::new(),
                        config: "\"spark.sql.ansi.enabled\"".to_owned(),
                    }
                    .into());
                }
                let off = off.saturating_mul(sign);
                let sum = k[i].saturating_add(off);
                let Some((min, max)) = limits else {
                    return Ok(Some(Target::Int(sum)));
                };
                if (min..=max).contains(&sum) {
                    return Ok(Some(Target::Int(sum)));
                }
                if self.ansi {
                    return Err(if max <= i128::from(i16::MAX) {
                        BinaryArithmeticOverflow {
                            value1: format!("{}S", k[i]),
                            symbol: "+".to_owned(),
                            value2: format!("{off}S"),
                            function_name: "try_add".to_owned(),
                        }
                        .into()
                    } else {
                        long_overflow()
                    });
                }
                let span = max - min + 1;
                Ok(Some(Target::Int((sum - min).rem_euclid(span) + min)))
            }
            (Keys::Int(k), FrameBound::RangeMonths(months))
                if matches!(self.calendar, Calendar::Interval) =>
            {
                self.interval_target(k[i], months.into(), i32::MIN.into())
            }
            (Keys::Int(k), FrameBound::RangeDayTime(micros))
                if matches!(self.calendar, Calendar::Interval) =>
            {
                self.interval_target(k[i], micros.into(), i64::MIN.into())
            }
            (Keys::Int(k), FrameBound::RangeMonths(months)) => {
                // `PRECEDING` is a negative count; a descending order negates the bound (Spark's
                // `UnaryMinus`, checked in the interval's own type).
                let months = if self.descending {
                    months.checked_neg().ok_or_else(|| {
                        // Spark's `UnaryMinus` on the most negative year-month interval.
                        krishiv_common::error::KrishivError::from(
                            krishiv_common::error::IntervalArithmeticOverflowWithoutSuggestion {},
                        )
                    })?
                } else {
                    months
                };
                let months = i64::from(months);
                let moved = match &self.calendar {
                    Calendar::Date => i32::try_from(k[i])
                        .ok()
                        .and_then(|d| krishiv_kernels::datetime::add_months_to_date(d, months))
                        .map(i128::from)
                        .ok_or_else(month_overflow),
                    Calendar::Timestamp(zone) => i64::try_from(k[i])
                        .ok()
                        .and_then(|t| {
                            krishiv_kernels::datetime::add_months_to_timestamp(
                                t,
                                months,
                                zone.as_ref()
                                    .map(|z| z as &dyn krishiv_kernels::datetime::TimeZoneRules),
                            )
                        })
                        .map(i128::from)
                        .ok_or_else(timestamp_overflow),
                    Calendar::None | Calendar::Interval => Err(internal(
                        "a year-month RANGE bound over a key that is not a date or timestamp"
                            .to_owned(),
                    )),
                }?;
                Ok(Some(Target::Int(moved)))
            }
            (Keys::Int(k), FrameBound::RangeDayTime(micros)) => {
                let micros = if self.descending {
                    micros.checked_neg().ok_or_else(timestamp_overflow)?
                } else {
                    micros
                };
                let Calendar::Timestamp(zone) = &self.calendar else {
                    return Err(internal(
                        "a day-time RANGE bound over a key that is not a timestamp".to_owned(),
                    ));
                };
                let moved = i64::try_from(k[i]).ok().and_then(|t| {
                    krishiv_kernels::datetime::add_day_time_to_timestamp(
                        t,
                        micros,
                        zone.as_ref()
                            .map(|z| z as &dyn krishiv_kernels::datetime::TimeZoneRules),
                    )
                });
                Ok(Some(Target::Int(
                    moved.map(i128::from).ok_or_else(timestamp_overflow)?,
                )))
            }
            (Keys::Float(k), FrameBound::RangeFloat(bits)) => {
                let off = f64::from_bits(bits);
                let off = if self.descending { -off } else { off };
                Ok(Some(Target::Float(if self.single {
                    // Spark adds in the key's type (the bound was cast to it).
                    #[expect(clippy::cast_possible_truncation, reason = "a FLOAT key and bound")]
                    f64::from(k[i] as f32 + off as f32)
                } else {
                    k[i] + off
                })))
            }
            _ => Err(internal(
                "a range bound of another kind than its key".to_owned(),
            )),
        }
    }
}

/// A timestamp key moved past the microsecond range by an interval bound: `DATETIME_OVERFLOW`, the registry class the
/// kernels raise for Spark's unclassified `ArithmeticException("long overflow")` (not ANSI-gated there).
fn timestamp_overflow() -> krishiv_common::error::KrishivError {
    krishiv_common::error::DatetimeOverflow {
        operation: "timestamp + interval".to_owned(),
    }
    .into()
}

/// A date key moved past the `DATE` range by a month bound: `ARITHMETIC_OVERFLOW` (not ANSI-gated). The text is
/// Spark 4.2's ("overflow"); 3.5, 4.0 and 4.1 say "integer overflow", which the executor cannot tell apart yet (it
/// holds no Spark profile).
fn month_overflow() -> krishiv_common::error::KrishivError {
    ArithmeticOverflow {
        message: "overflow".to_owned(),
        alternative: String::new(),
        config: "\"spark.sql.ansi.enabled\"".to_owned(),
    }
    .into()
}

#[derive(Clone)]
pub(super) enum Target {
    Int(i128),
    Float(f64),
}

/// Spark's order of doubles: `NaN` is greatest and equal to itself.
fn float_cmp(a: f64, b: f64) -> std::cmp::Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(std::cmp::Ordering::Equal),
    }
}

/// Whether `b` is a value bound of a `RANGE` frame.
pub(super) fn is_range_offset(b: FrameBound) -> bool {
    matches!(
        b,
        FrameBound::RangeInt(_)
            | FrameBound::RangeFloat(_)
            | FrameBound::RangeMonths(_)
            | FrameBound::RangeDayTime(_)
    )
}

/// One edge of a `RANGE` frame with a value bound, as Spark's frames with
/// one such bound find it: `at` only moves forward through the partition
/// `[.., pe)` while the rows are before the bound (the first row at or
/// after it, for a lower edge) or not past it (the first row past it, for
/// an upper edge).
fn range_edge<K: FrameKeys>(
    order: &mut K,
    i: usize,
    pe: usize,
    at: &mut usize,
    bound: FrameBound,
    upper: bool,
) -> Result<usize> {
    // Computed only when a row is compared, as Spark's bound ordering does
    // (the sum can overflow).
    let mut target = None;
    while *at < pe {
        if target.is_none() {
            target = Some(order.target(i, bound)?);
        }
        let t = target.as_ref().and_then(Option::as_ref);
        let c = if upper {
            order.upper(*at, t)?
        } else {
            order.lower(*at, t)?
        };
        if if upper { c.is_gt() } else { c.is_ge() } {
            break;
        }
        *at += 1;
    }
    Ok(*at)
}

/// The rows a sliding `RANGE` frame holds between two value bounds, as
/// Spark's `SlidingWindowFunctionFrame` keeps them: a row joins when it is
/// not past the upper bound and not before the lower bound *at that time*,
/// and leaves from the front while it is before the lower bound. With
/// bounds that move monotonically that is `[first row at or after the
/// lower bound, first row past the upper)`; when a key wraps (non-ANSI
/// overflow) rows can differ, and a frame that would skip a row is refused.
#[derive(Default)]
struct Sliding {
    head: usize,
    tail: usize,
    next: usize,
}

impl Sliding {
    fn window<K: FrameKeys>(
        &mut self,
        order: &mut K,
        i: usize,
        (ps, pe): (usize, usize),
        (lower, upper): (FrameBound, FrameBound),
    ) -> Result<(usize, usize)> {
        if i == ps {
            *self = Self {
                head: ps,
                tail: ps,
                next: ps,
            };
        }
        // Each target is computed when a row is first compared with it
        // (the sum can overflow, and Spark does not compute what it does
        // not compare).
        let (mut lo, mut hi) = (None, None);
        fn target<K: FrameKeys>(
            order: &K,
            i: usize,
            at: &mut Option<Option<Target>>,
            bound: FrameBound,
        ) -> Result<Option<Target>> {
            if at.is_none() {
                *at = Some(order.target(i, bound)?);
            }
            Ok(at.clone().flatten())
        }
        // `head` reads the lower edge's keys, `next` the upper edge's: each
        // moves forward only.
        while self.head < self.tail {
            let t = target(order, i, &mut lo, lower)?;
            if !order.lower(self.head, t.as_ref())?.is_lt() {
                break;
            }
            self.head += 1;
        }
        while self.next < pe {
            let t = target(order, i, &mut hi, upper)?;
            if !order.upper(self.next, t.as_ref())?.is_le() {
                break;
            }
            let t = target(order, i, &mut lo, lower)?;
            if order.upper(self.next, t.as_ref())?.is_ge() {
                if self.head == self.tail {
                    self.head = self.next;
                } else if self.next != self.tail {
                    return Err(crate::aggregate::unsupported(
                        "a RANGE window frame over keys that wrapped around".to_owned(),
                    ));
                }
                self.tail = self.next + 1;
            }
            self.next += 1;
        }
        Ok(if self.head < self.tail {
            (self.head, self.tail)
        } else {
            (i, i)
        })
    }
}

/// The ordering keys a [`Walk`] reads. Rows of the lower edge, and rows of
/// the upper edge, are each asked for in increasing order, so a partition
/// on disk can stream them (`disk.rs`).
pub(super) trait FrameKeys {
    /// See [`RangeKeys::target`].
    fn target(&self, i: usize, bound: FrameBound) -> Result<Option<Target>>;
    /// See [`RangeKeys::offset`].
    fn offset(&self, bound: FrameBound) -> FrameBound;
    /// How row `j`, read for the lower edge, orders against `target`.
    fn lower(&mut self, j: usize, target: Option<&Target>) -> Result<std::cmp::Ordering>;
    /// How row `j`, read for the upper edge, orders against `target`.
    fn upper(&mut self, j: usize, target: Option<&Target>) -> Result<std::cmp::Ordering>;
}

impl FrameKeys for &RangeKeys {
    fn target(&self, i: usize, bound: FrameBound) -> Result<Option<Target>> {
        RangeKeys::target(self, i, bound)
    }

    fn offset(&self, bound: FrameBound) -> FrameBound {
        RangeKeys::offset(self, bound)
    }

    fn lower(&mut self, j: usize, target: Option<&Target>) -> Result<std::cmp::Ordering> {
        self.cmp(j, target)
    }

    fn upper(&mut self, j: usize, target: Option<&Target>) -> Result<std::cmp::Ordering> {
        self.cmp(j, target)
    }
}

/// The frames of one function, row after row in partition order.
pub(super) struct Walk {
    frame: WindowFrame,
    /// Both bounds compare keys: the frame slides as [`Sliding`] does.
    both: bool,
    /// The moving edges of the partition being walked.
    lower_at: usize,
    upper_at: usize,
    sliding: Sliding,
}

impl Walk {
    pub(super) fn new(frame: WindowFrame) -> Self {
        Self {
            frame,
            both: frame.units == FrameUnits::Range
                && (is_range_offset(frame.lower) || is_range_offset(frame.upper))
                && [frame.lower, frame.upper]
                    .into_iter()
                    .all(|b| is_range_offset(b) || b == FrameBound::CurrentRow),
            lower_at: 0,
            upper_at: 0,
            sliding: Sliding::default(),
        }
    }

    /// Row `i`'s frame, `[start, end)` (empty when `start >= end`), in a
    /// partition `[ps, pe)`; `peers` gives its peer group.
    pub(super) fn row<K: FrameKeys>(
        &mut self,
        i: usize,
        (ps, pe): (usize, usize),
        peers: impl Fn() -> (usize, usize),
        order: &mut Option<K>,
    ) -> Result<(usize, usize)> {
        let frame = self.frame;
        let at = |k: i64| -> usize {
            let i = i64::try_from(i).unwrap_or(i64::MAX);
            let ps = i64::try_from(ps).unwrap_or(0);
            let pe = i64::try_from(pe).unwrap_or(i64::MAX);
            usize::try_from(i.saturating_add(k).clamp(ps, pe)).unwrap_or(0)
        };
        if i == ps {
            self.lower_at = ps;
            self.upper_at = ps;
        }
        let no_key = || internal("a range bound without an ordering key".to_owned());
        if self.both {
            let order = order.as_mut().ok_or_else(no_key)?;
            let bounds = (order.offset(frame.lower), order.offset(frame.upper));
            return self.sliding.window(order, i, (ps, pe), bounds);
        }
        let start = match (frame.units, frame.lower) {
            (_, FrameBound::UnboundedPreceding) => ps,
            (FrameUnits::Rows, FrameBound::CurrentRow) => i,
            (FrameUnits::Range, FrameBound::CurrentRow) => peers().0,
            (FrameUnits::Rows, FrameBound::Offset(k)) => at(k),
            (FrameUnits::Range, b) if is_range_offset(b) => {
                let order = order.as_mut().ok_or_else(no_key)?;
                range_edge(order, i, pe, &mut self.lower_at, b, false)?
            }
            (units, lower) => {
                return Err(internal(format!("a {units:?} frame starting at {lower:?}")));
            }
        };
        let end = match (frame.units, frame.upper) {
            (_, FrameBound::UnboundedFollowing) => pe,
            (FrameUnits::Rows, FrameBound::CurrentRow) => i + 1,
            (FrameUnits::Range, FrameBound::CurrentRow) => peers().1,
            (FrameUnits::Rows, FrameBound::Offset(k)) => at(k.saturating_add(1)),
            (FrameUnits::Range, b) if is_range_offset(b) => {
                let order = order.as_mut().ok_or_else(no_key)?;
                range_edge(order, i, pe, &mut self.upper_at, b, true)?
            }
            (units, upper) => {
                return Err(internal(format!("a {units:?} frame ending at {upper:?}")));
            }
        };
        Ok((start, end.max(start)))
    }
}

/// Each row's frame, `[start, end)` in unit rows (empty when `start >=
/// end`).
pub(super) fn frames(frame: WindowFrame, rows: &Rows<'_>) -> Result<Vec<(u32, u32)>> {
    let mut out = Vec::with_capacity(rows.n);
    let mut walk = Walk::new(frame);
    let mut order = rows.order;
    for i in 0..rows.n {
        let (start, end) = walk.row(i, (rows.part)(i), || (rows.peers)(i), &mut order)?;
        out.push((id(start)?, id(end)?));
    }
    Ok(out)
}

/// The unit's values of `make` over each slice, as one column.
fn concat(slices: &[Slice<'_>], make: impl Fn(&Slice<'_>) -> Result<ArrayRef>) -> Result<ArrayRef> {
    let parts: Vec<ArrayRef> = slices.iter().map(make).collect::<Result<_>>()?;
    let refs: Vec<&dyn Array> = parts.iter().map(AsRef::as_ref).collect();
    arrow_select::concat::concat(&refs).map_err(|e| internal(e.to_string()))
}

/// The unit's argument columns of `a` and its filter mask.
pub(super) fn unit_inputs(
    a: &AggregateExpr,
    f: &WindowFunctionPlan,
    slices: &[Slice<'_>],
) -> Result<(Vec<ArrayRef>, Option<BooleanArray>)> {
    let mut args = Vec::with_capacity(a.args.len());
    for k in 0..a.args.len() {
        args.push(concat(slices, |s| {
            let col = arguments(a, s)?
                .into_iter()
                .nth(k)
                .ok_or_else(|| internal("a window argument missing".to_owned()))?;
            // Strings and binaries as views: concatenating them shares
            // their buffers.
            match col.data_type() {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => {
                    to_view(&col)
                }
                _ => Ok(col),
            }
        })?);
    }
    let mask = match f.filter {
        Some(_) => Some(
            concat(slices, |s| {
                filter_mask(f, s)?
                    .map(|m| Arc::new(m) as ArrayRef)
                    .ok_or_else(|| internal("a window filter missing".to_owned()))
            })?
            .as_boolean()
            .clone(),
        ),
        None => None,
    };
    Ok((args, mask))
}

/// How the aggregate `a` is evaluated over frames (see the module docs).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Method {
    Tree,
    Decimal,
    Bytes,
    InOrder,
}

pub(super) fn method(a: &AggregateExpr, ansi: bool) -> Result<Method> {
    use AggregateFunction as F;
    let ansi = a.ansi_in(ansi);
    Ok(if exact_decimal(a) {
        Method::Decimal
    } else if picks_bytes(a) {
        Method::Bytes
    } else {
        match a.function {
            F::Count | F::Min | F::Max | F::First { .. } | F::Last { .. } => Method::Tree,
            F::Sum if !ansi && a.result_type()? == DataType::Int64 => Method::Tree,
            _ => Method::InOrder,
        }
    })
}

/// The values of `a` (function `f`) over each row's frame.
pub(super) fn aggregate(
    a: &AggregateExpr,
    f: &WindowFunctionPlan,
    slices: &[Slice<'_>],
    frames: &[(u32, u32)],
    ansi: bool,
    moments: crate::aggregate::MomentRules,
) -> Result<ArrayRef> {
    let ansi = a.ansi_in(ansi);
    let method = method(a, ansi)?;
    if method == Method::Bytes {
        return bytes(&a.function, a, f, slices, frames);
    }
    let (args, mask) = unit_inputs(a, f, slices)?;
    if sketches(a) && f.frame.lower == FrameBound::UnboundedPreceding {
        return running(a, &args, mask.as_ref(), frames, ansi, moments);
    }
    match method {
        Method::Decimal => decimal(a, &args, mask.as_ref(), frames, ansi),
        Method::Bytes => Err(internal("strings over frames picked above".to_owned())),
        Method::Tree => {
            let rows = slices.iter().map(|s| s.len).sum();
            tree(a, &args, mask.as_ref(), rows, frames, ansi, moments)
        }
        Method::InOrder => in_order(a, &args, mask.as_ref(), frames, ansi, moments),
    }
}

/// Whether `a` keeps a sketch whose state is large or changes as it is
/// evaluated: `percentile_approx` (its summary compresses in place) and
/// `approx_count_distinct` (its registers).
pub(super) fn sketches(a: &AggregateExpr) -> bool {
    matches!(
        a.function,
        AggregateFunction::PercentileApprox { .. } | AggregateFunction::ApproxCountDistinct { .. }
    )
}

/// Frames from the partition's start of a [`sketches`] aggregate (see the
/// module docs): each partition's rows fold once into one group, in
/// order, and after the last row a frame adds the group is evaluated into a
/// snapshot group (`Accumulator::update_running`). A row whose frame adds
/// no rows keeps the previous row's value; an empty frame at the
/// partition's start reads a group that folds nothing (NULL, or 0 for
/// `approx_count_distinct`).
fn running(
    a: &AggregateExpr,
    args: &[ArrayRef],
    mask: Option<&BooleanArray>,
    frames: &[(u32, u32)],
    ansi: bool,
    moments: crate::aggregate::MomentRules,
) -> Result<ArrayRef> {
    // Group 0 takes the rows the filter drops, group 1 is the empty frame;
    // then a group per partition and a snapshot per evaluating row.
    const DROPPED: u32 = 0;
    const EMPTY: u32 = 1;
    let mut acc = accumulator(a, ansi, moments)?;
    acc.resize(2 + 2 * frames.len());
    let mut next = 2_u32;
    let mut take_id = || -> Result<u32> {
        let g = next;
        next = next
            .checked_add(1)
            .ok_or_else(|| internal("too many window rows".to_owned()))?;
        if g == Running::NONE {
            return Err(internal("too many window rows".to_owned()));
        }
        Ok(g)
    };
    let (mut rows, mut groups, mut parts, mut snaps) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let flush = |acc: &mut Accumulator,
                 rows: &mut Vec<u32>,
                 groups: &mut Vec<u32>,
                 parts: &mut Vec<u32>,
                 snaps: &mut Vec<u32>|
     -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let idx = UInt32Array::from(std::mem::take(rows));
        let taken: Vec<ArrayRef> = args
            .iter()
            .map(|c| arrow_select::take::take(c.as_ref(), &idx, None))
            .collect::<std::result::Result<_, _>>()
            .map_err(|e| internal(e.to_string()))?;
        acc.update_running(
            groups,
            &taken,
            &Running {
                parts,
                snapshots: snaps,
            },
        )?;
        groups.clear();
        parts.clear();
        snaps.clear();
        Ok(())
    };
    let mut read = Vec::with_capacity(frames.len());
    let (mut start, mut folded, mut part, mut last) = (None, 0, 0, EMPTY);
    for &(s, e) in frames {
        if start != Some(s) {
            start = Some(s);
            folded = s;
            part = take_id()?;
            last = EMPTY;
        }
        if e > folded {
            for j in folded..e {
                rows.push(j);
                groups.push(if passes(mask, j as usize) {
                    part
                } else {
                    DROPPED
                });
                parts.push(part);
                snaps.push(Running::NONE);
            }
            last = take_id()?;
            if let Some(snap) = snaps.last_mut() {
                *snap = last;
            }
            folded = e;
            if rows.len() >= CHUNK {
                flush(&mut acc, &mut rows, &mut groups, &mut parts, &mut snaps)?;
            }
        }
        read.push(last);
    }
    flush(&mut acc, &mut rows, &mut groups, &mut parts, &mut snaps)?;
    acc.evaluate(&read)
}

/// The rows of one block of an in-order fold of a [`sketches`] aggregate:
/// its states are evaluated and dropped before the next block's.
const SKETCH_BLOCK_ROWS: usize = 256;

/// An accumulator of `a` over its argument columns as they are.
fn accumulator(
    a: &AggregateExpr,
    ansi: bool,
    moments: crate::aggregate::MomentRules,
) -> Result<Accumulator> {
    let local = AggregateExpr {
        args: (0..a.args.len()).collect(),
        input: AggInput::Raw,
        ..a.clone()
    };
    Ok(Accumulator::new(&local, ansi)?.moment_rules(moments))
}

/// The segment tree (see the module docs). Node `k` of `1..2n` is a group:
/// leaves `n..2n` are rows, inner node `k` merges `2k` then `2k + 1`; group
/// 0 takes rows the filter drops.
fn tree(
    a: &AggregateExpr,
    args: &[ArrayRef],
    mask: Option<&BooleanArray>,
    rows: usize,
    frames: &[(u32, u32)],
    ansi: bool,
    moments: crate::aggregate::MomentRules,
) -> Result<ArrayRef> {
    let n = rows;
    let mut t = accumulator(a, ansi, moments)?;
    t.resize(2 * n);
    let leaves: Vec<u32> = (0..n)
        .map(|i| if passes(mask, i) { id(n + i) } else { Ok(0) })
        .collect::<Result<_>>()?;
    if n > 0 {
        t.update(&leaves, args, &Weights::Const(1))?;
    }
    drop(leaves);
    // Parents in ranges whose children are all built: `[lo, hi)` with
    // `2 * lo >= hi`, merged a chunk of parents at a time so the copied
    // states stay within one chunk's scratch.
    let mut hi = n;
    while hi > 1 {
        let lo = hi.div_ceil(2).max(1);
        for start in (lo..hi).step_by(CHUNK) {
            let end = start.saturating_add(CHUNK).min(hi);
            let parents: Vec<u32> = (start..end).map(id).collect::<Result<_>>()?;
            for side in 0..2 {
                let children: Vec<u32> = (start..end)
                    .map(|k| id(2 * k + side))
                    .collect::<Result<_>>()?;
                let states = t.state(&children)?;
                t.merge(&parents, &states)?;
            }
        }
        hi = lo;
    }
    // Each frame's nodes, left to right, merged into its row's group.
    let mut out = accumulator(a, ansi, moments)?;
    out.resize(frames.len());
    let (mut groups, mut nodes) = (Vec::new(), Vec::new());
    let mut right = Vec::new();
    for (r, &(s, e)) in frames.iter().enumerate() {
        let (mut l, mut h) = (s as usize + n, e as usize + n);
        right.clear();
        while l < h {
            if l & 1 == 1 {
                nodes.push(id(l)?);
                groups.push(id(r)?);
                l += 1;
            }
            if h & 1 == 1 {
                h -= 1;
                right.push(id(h)?);
            }
            l /= 2;
            h /= 2;
        }
        for &k in right.iter().rev() {
            nodes.push(k);
            groups.push(id(r)?);
        }
        if nodes.len() >= CHUNK {
            out.merge(&groups, &t.state(&nodes)?)?;
            groups.clear();
            nodes.clear();
        }
    }
    if !nodes.is_empty() {
        out.merge(&groups, &t.state(&nodes)?)?;
    }
    let ids: Vec<u32> = (0..frames.len()).map(id).collect::<Result<_>>()?;
    out.evaluate(&ids)
}

/// Each frame's rows folded in order (see the module docs).
fn in_order(
    a: &AggregateExpr,
    args: &[ArrayRef],
    mask: Option<&BooleanArray>,
    frames: &[(u32, u32)],
    ansi: bool,
    moments: crate::aggregate::MomentRules,
) -> Result<ArrayRef> {
    if sketches(a) && frames.len() > SKETCH_BLOCK_ROWS {
        let mut values = Vec::new();
        for block in frames.chunks(SKETCH_BLOCK_ROWS) {
            values.push(in_order(a, args, mask, block, ansi, moments)?);
        }
        let refs: Vec<&dyn Array> = values.iter().map(AsRef::as_ref).collect();
        return arrow_select::concat::concat(&refs).map_err(|e| internal(e.to_string()));
    }
    let n = frames.len();
    let mut out = accumulator(a, ansi, moments)?;
    out.resize(n);
    let (mut groups, mut rows) = (Vec::new(), Vec::new());
    let mut flush = |groups: &mut Vec<u32>, rows: &mut Vec<u32>| -> Result<()> {
        if groups.is_empty() {
            return Ok(());
        }
        let idx = UInt32Array::from(std::mem::take(rows));
        let taken: Vec<ArrayRef> = args
            .iter()
            .map(|c| arrow_select::take::take(c.as_ref(), &idx, None))
            .collect::<std::result::Result<_, _>>()
            .map_err(|e| internal(e.to_string()))?;
        out.update(groups, &taken, &Weights::Const(1))?;
        groups.clear();
        Ok(())
    };
    for (r, &(s, e)) in frames.iter().enumerate() {
        for j in s..e {
            if passes(mask, j as usize) {
                groups.push(id(r)?);
                rows.push(j);
                if groups.len() >= CHUNK {
                    flush(&mut groups, &mut rows)?;
                }
            }
        }
    }
    flush(&mut groups, &mut rows)?;
    let ids: Vec<u32> = (0..n).map(id).collect::<Result<_>>()?;
    out.evaluate(&ids)
}

/// A decimal `sum` or `avg` by prefix sums (see the module docs).
fn decimal(
    a: &AggregateExpr,
    args: &[ArrayRef],
    mask: Option<&BooleanArray>,
    frames: &[(u32, u32)],
    ansi: bool,
) -> Result<ArrayRef> {
    let col = args
        .first()
        .ok_or_else(|| internal("decimal window aggregate without argument".to_owned()))?;
    let values = decimals(col)?;
    let mut prefix: Vec<(i256, i64)> = Vec::with_capacity(values.len() + 1);
    let (mut sum, mut count) = (i256::ZERO, 0_i64);
    prefix.push((sum, count));
    for (i, v) in values.iter().enumerate() {
        if let Some(v) = v
            && passes(mask, i)
        {
            sum = sum.wrapping_add(i256::from_i128(*v));
            count += 1;
        }
        prefix.push((sum, count));
    }
    let mut out = Vec::with_capacity(frames.len());
    for &(s, e) in frames {
        let (hi, lo) = (prefix[e as usize], prefix[s as usize]);
        out.push(decimal_value(
            a,
            hi.0.wrapping_sub(lo.0),
            hi.1 - lo.1,
            ansi,
        )?);
    }
    decimal_array(a, out)
}

/// `min`/`max`/`first`/`last` of strings or binaries over frames: the row
/// each frame picks, gathered as views of the input's buffers (see the
/// module docs).
fn bytes(
    function: &AggregateFunction,
    a: &AggregateExpr,
    f: &WindowFunctionPlan,
    slices: &[Slice<'_>],
    frames: &[(u32, u32)],
) -> Result<ArrayRef> {
    use AggregateFunction as F;
    let mut sources: Vec<ArrayRef> = Vec::with_capacity(slices.len() + 1);
    let mut masks = Vec::with_capacity(slices.len());
    // Each unit row's slice and row in it.
    let mut loc: Vec<(usize, usize)> = Vec::with_capacity(frames.len());
    for (k, s) in slices.iter().enumerate() {
        let col = arguments(a, s)?
            .into_iter()
            .next()
            .ok_or_else(|| internal("a window aggregate without argument".to_owned()))?;
        sources.push(to_view(&col)?);
        masks.push(filter_mask(f, s)?);
        loc.extend((0..s.len).map(|i| (k, i)));
    }
    let n = loc.len();
    let null_source = sources.len();
    sources.push(arrow_array::new_null_array(&view_type(&a.arg_type), 1));
    let value = |j: usize| -> &[u8] {
        let (k, i) = loc[j];
        let c = &sources[k];
        match c.data_type() {
            DataType::Utf8View => c.as_string_view().value(i).as_bytes(),
            _ => c.as_binary_view().value(i),
        }
    };
    // A row a frame may pick.
    let counts = |j: usize, skip_nulls: bool| {
        let (k, i) = loc[j];
        passes(masks[k].as_ref(), i) && (!skip_nulls || sources[k].is_valid(i))
    };
    let picked: Vec<Option<u32>> = match function {
        // `any_value` is `first` (the same pick, as `replaces` reads it).
        F::First { ignore_nulls } | F::AnyValue { ignore_nulls } => {
            // The first row at or after each row that counts.
            let mut next = vec![u32::MAX; n + 1];
            for j in (0..n).rev() {
                next[j] = if counts(j, *ignore_nulls) {
                    id(j)?
                } else {
                    next[j + 1]
                };
            }
            frames
                .iter()
                .map(|&(s, e)| Some(next[s as usize]).filter(|&j| j < e))
                .collect()
        }
        F::Last { ignore_nulls } => {
            // `prev[j]`: the last row before `j` that counts.
            let mut prev = vec![None; n + 1];
            for j in 0..n {
                prev[j + 1] = if counts(j, *ignore_nulls) {
                    Some(id(j)?)
                } else {
                    prev[j]
                };
            }
            frames
                .iter()
                .map(|&(s, e)| prev[e as usize].filter(|&j| j >= s && s < e))
                .collect()
        }
        F::Min | F::Max => {
            // A segment tree of the row each node picks.
            let better = |x: Option<u32>, y: Option<u32>| -> Result<Option<u32>> {
                Ok(match (x, y) {
                    (Some(x), Some(y)) => {
                        let old = Some(Some(value(x as usize)));
                        if replaces(function, old, true, || value(y as usize))? {
                            Some(y)
                        } else {
                            Some(x)
                        }
                    }
                    (x, None) => x,
                    (None, y) => y,
                })
            };
            let mut t: Vec<Option<u32>> = vec![None; 2 * n];
            for j in 0..n {
                t[n + j] = counts(j, true).then(|| id(j)).transpose()?;
            }
            for k in (1..n).rev() {
                t[k] = better(t[2 * k], t[2 * k + 1])?;
            }
            let mut out = Vec::with_capacity(frames.len());
            for &(s, e) in frames {
                let (mut l, mut h) = (s as usize + n, e as usize + n);
                let (mut left, mut right) = (None, None);
                while l < h {
                    if l & 1 == 1 {
                        left = better(left, t[l])?;
                        l += 1;
                    }
                    if h & 1 == 1 {
                        h -= 1;
                        right = better(t[h], right)?;
                    }
                    l /= 2;
                    h /= 2;
                }
                out.push(better(left, right)?);
            }
            out
        }
        other => return Err(internal(format!("{other:?} of strings by row"))),
    };
    let indices: Vec<(usize, usize)> = picked
        .iter()
        .map(|p| p.map_or((null_source, 0), |j| loc[j as usize]))
        .collect();
    let refs: Vec<&dyn Array> = sources.iter().map(AsRef::as_ref).collect();
    arrow_select::interleave::interleave(&refs, &indices).map_err(|e| internal(e.to_string()))
}

/// The bytes evaluating `a` (function `f`) over the frames of `rows` rows
/// in `parts` partitions holds at most: the frames, the unit's argument
/// columns (strings as views), and the method's states and scratch (see
/// [`CHUNK`]).
pub(super) fn cost(
    a: &AggregateExpr,
    f: &WindowFunctionPlan,
    rows: usize,
    parts: usize,
) -> Result<usize> {
    if super::udaf::is_udf(a) {
        return super::udaf::cost(f, rows, 1, &f.output()?.0);
    }
    let (out, _) = f.output()?;
    let arg = |t: &DataType| width(t, rows).max(rows * 16 + rows.div_ceil(8));
    let inputs: usize = a.args.iter().map(|_| arg(&a.arg_type)).sum::<usize>() + rows.div_ceil(8);
    let frames = rows * 8;
    let method = if exact_decimal(a) {
        (rows + 1) * size_of::<(i256, i64)>() + rows * size_of::<Option<i128>>()
    } else if picks_bytes(a) {
        rows * (size_of::<(usize, usize)>() * 2 + 8 + 2 * size_of::<Option<u32>>())
    } else {
        let acc = accumulator(a, true, Default::default())?;
        let state = acc.group_bytes();
        // The tree's nodes and each row's result (an in-order fold needs
        // the results only), the leaf ids (then the result ids), and one
        // chunk of merges: a chunk of parents while the tree is built, of
        // frame nodes while it is queried, or of rows in order.
        3 * rows * state
            + rows * 4
            + chunk_items(f, rows) * (8 + 2 * state.max(16))
            + sketch_cost(&acc, a, f, rows, parts)
    };
    Ok(frames + inputs + method + width(&out, rows))
}

/// The sketch states of a [`sketches`] aggregate over `rows` rows in `parts`
/// partitions (0 for the others): [`running`]'s groups (dropped rows, the
/// empty frame, a partition and a snapshot per row; the partitions'
/// registers or summaries of every row), or one block of
/// [`SKETCH_BLOCK_ROWS`] frames of [`in_order`], each its own live group
/// folding its frame: no more than the rows, or a `ROWS` frame's width, and
/// a summary's entries bounded at its accuracy
/// ([`Accumulator::summary_rows`]), charged for the whole block. Subadditive
/// in `rows` and `parts` (up to the steps of [`Accumulator::summary_rows`]).
fn sketch_cost(
    acc: &Accumulator,
    a: &AggregateExpr,
    f: &WindowFunctionPlan,
    rows: usize,
    parts: usize,
) -> usize {
    if !sketches(a) {
        return 0;
    }
    if f.frame.lower == FrameBound::UnboundedPreceding {
        return acc.window_sketch_bytes(
            rows.saturating_mul(2).saturating_add(2),
            parts.saturating_add(1),
            rows,
        );
    }
    // The summaries are charged for a whole block whatever the batch's
    // rows: a block's groups may each fold a frame of the unit's rows, so
    // a cost proportional to the batch's rows times its own rows would not
    // be subadditive (eight-row batches would reserve 64 entries each for a
    // block of 256 groups of up to `rows` values).
    let block = rows.min(SKETCH_BLOCK_ROWS);
    acc.window_sketch_bytes(
        block,
        block,
        SKETCH_BLOCK_ROWS.saturating_mul(acc.summary_rows(rows.min(frame_rows(&f.frame)))),
    )
}

/// The rows a frame holds at most: a `ROWS` frame's width between two
/// offsets, else unbounded.
fn frame_rows(fr: &WindowFrame) -> usize {
    let at = |b: FrameBound| match b {
        FrameBound::CurrentRow => Some(0_i64),
        FrameBound::Offset(n) => Some(n),
        _ => None,
    };
    match (fr.units, at(fr.lower), at(fr.upper)) {
        (FrameUnits::Rows, Some(lo), Some(hi)) => {
            usize::try_from(hi.saturating_sub(lo).saturating_add(1).max(1)).unwrap_or(usize::MAX)
        }
        _ => usize::MAX,
    }
}

/// A chunk of merges for a frame of any width: [`CHUNK`] and the nodes of one
/// more frame query (at most `2 * (64 + 1)`), less one.
const WIDE_CHUNK: usize = CHUNK + 2 * (64 + 1) - 1;

/// The items one chunk of merges holds for `rows` rows (see [`CHUNK`]): a `ROWS` frame of at most `w` rows has at
/// most `w` items per row in an in-order fold (its rows) and at most `min(w, 2 * (bits(w) + 1))` in a tree query (its
/// nodes); `max(w, 2 * (bits(w) + 1))` covers both (loose for the tree, on the safe side), so a small batch charges
/// for those, not for a whole chunk. A chunk ends once it reaches [`CHUNK`], so it may pass it by one row's nodes
/// less one (an in-order fold stops at [`CHUNK`] rows exactly). Other frames can hold a whole chunk and one row's
/// tree nodes less one ([`WIDE_CHUNK`]).
pub(super) fn chunk_items(f: &WindowFunctionPlan, rows: usize) -> usize {
    use super::FrameBound as B;
    let fr = &f.frame;
    let at = |b: B| match b {
        B::CurrentRow => Some(0_i64),
        B::Offset(n) => Some(n),
        _ => None,
    };
    if fr.units != FrameUnits::Rows {
        return WIDE_CHUNK;
    }
    let (Some(lo), Some(hi)) = (at(fr.lower), at(fr.upper)) else {
        return WIDE_CHUNK;
    };
    let w = usize::try_from(hi.saturating_sub(lo).saturating_add(1).max(1)).unwrap_or(usize::MAX);
    let bits = usize::try_from(usize::BITS - w.leading_zeros()).unwrap_or(64);
    let per_row = w.max(2 * (bits + 1));
    let nodes = w.min(2 * (bits + 1));
    rows.saturating_mul(per_row).min(CHUNK + nodes - 1)
}

/// The bytes `lag`/`lead`/`nth_value` (function `f`) hold at most over
/// `rows` rows: the input as views (strings and binaries are copied into
/// views; other types are slices of the input), the default column too for
/// `lag`/`lead`, the counting rows, the picks, the frames (`nth_value`),
/// the gather's locations and indices, and the result.
pub(super) fn offset_cost(f: &WindowFunctionPlan, rows: usize) -> Result<usize> {
    let (out, _) = f.output()?;
    let (data_type, with_default, frames) = match &f.function {
        WindowFunction::Offset {
            data_type, default, ..
        } => (data_type, default.is_some(), 0),
        WindowFunction::NthValue { data_type, .. } => (data_type, false, rows * 8),
        other => return Err(internal(format!("{other:?} is not an offset function"))),
    };
    let views = |t: &DataType| match t {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => rows * 16 + rows.div_ceil(8),
        _ => 0,
    };
    let sources = views(data_type) * (1 + usize::from(with_default));
    let counting = (rows + 1) * 4 + rows * 4;
    let picks = rows * size_of::<(Option<u32>, Option<u32>)>();
    let gather = rows * size_of::<(usize, usize)>() * 2;
    Ok(sources + counting + picks + frames + gather + width(&out, rows))
}

/// Column `c` of each slice, strings and binaries as views (gathering
/// views shares the input's buffers).
pub(super) fn sources(slices: &[Slice<'_>], c: usize) -> Result<Vec<ArrayRef>> {
    slices
        .iter()
        .map(|s| {
            let col = s
                .batch
                .columns()
                .get(c)
                .ok_or_else(|| internal(format!("window column {c} out of range")))?
                .slice(s.offset, s.len);
            match col.data_type() {
                DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView => to_view(&col),
                _ => Ok(col),
            }
        })
        .collect()
}

/// The rows of `input` that count (non-NULL with `ignore_nulls`): `before[i]`
/// of them precede unit row `i`, and `at[k]` is the `k`-th.
struct Counting {
    before: Vec<u32>,
    at: Vec<u32>,
}

fn counting(input: &[ArrayRef], n: usize) -> Result<Counting> {
    let mut before = Vec::with_capacity(n + 1);
    let mut at = Vec::new();
    let mut j = 0;
    for col in input {
        for i in 0..col.len() {
            before.push(id(at.len())?);
            if col.is_valid(i) {
                at.push(id(j)?);
            }
            j += 1;
        }
    }
    before.push(id(at.len())?);
    Ok(Counting { before, at })
}

/// Gathers the picked rows: `Some(j)` is unit row `j` of `input`, `None`
/// the fallback (`Some(i)`: unit row `i` of `fallback`; `None`: NULL).
fn gather(
    input: Vec<ArrayRef>,
    fallback: Option<Vec<ArrayRef>>,
    picks: &[(Option<u32>, Option<u32>)],
    data_type: &DataType,
) -> Result<ArrayRef> {
    let mut loc: Vec<(usize, usize)> = Vec::new();
    for (k, c) in input.iter().enumerate() {
        loc.extend((0..c.len()).map(|i| (k, i)));
    }
    let base = input.len();
    let mut all = input;
    if let Some(f) = fallback {
        all.extend(f);
    }
    let null_source = all.len();
    let view = match data_type {
        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
        DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
        t => t.clone(),
    };
    all.push(arrow_array::new_null_array(&view, 1));
    let indices: Vec<(usize, usize)> = picks
        .iter()
        .map(|&(pick, fallback)| match (pick, fallback) {
            (Some(j), _) => loc[j as usize],
            (None, Some(i)) => {
                let (k, r) = loc[i as usize];
                (base + k, r)
            }
            (None, None) => (null_source, 0),
        })
        .collect();
    let refs: Vec<&dyn Array> = all.iter().map(AsRef::as_ref).collect();
    arrow_select::interleave::interleave(&refs, &indices).map_err(|e| internal(e.to_string()))
}

/// `lag`/`lead` (see [`WindowFunction::Offset`]).
pub(super) fn offset_value(
    f: &WindowFunctionPlan,
    slices: &[Slice<'_>],
    rows: &Rows<'_>,
) -> Result<ArrayRef> {
    let WindowFunction::Offset {
        input,
        offset,
        default,
        ignore_nulls,
        data_type,
    } = &f.function
    else {
        return Err(internal("lag/lead of another function".to_owned()));
    };
    let values = sources(slices, *input)?;
    let counts = counting(&values, rows.n)?;
    let mut picks = Vec::with_capacity(rows.n);
    for i in 0..rows.n {
        let (ps, pe) = (rows.part)(i);
        let row = i64::try_from(i).unwrap_or(i64::MAX);
        let inside = |j: i64| usize::try_from(j).ok().filter(|&j| j >= ps && j < pe);
        let target = if !*ignore_nulls || *offset == 0 {
            inside(row.saturating_add(*offset))
        } else {
            // The `|offset|`-th counting row after (or before) this one.
            let k = if *offset > 0 {
                i64::from(counts.before[i + 1]).saturating_add(*offset - 1)
            } else {
                i64::from(counts.before[i]).saturating_add(*offset)
            };
            usize::try_from(k)
                .ok()
                .and_then(|k| counts.at.get(k))
                .and_then(|&j| inside(i64::from(j)))
        };
        let fallback = default.map(|_| id(i)).transpose()?;
        picks.push((target.map(id).transpose()?, fallback));
    }
    let fallback = default.map(|d| sources(slices, d)).transpose()?;
    gather(values, fallback, &picks, data_type)
}

/// `nth_value` (see [`WindowFunction::NthValue`]) over each row's frame.
pub(super) fn nth_value(
    f: &WindowFunctionPlan,
    slices: &[Slice<'_>],
    rows: &Rows<'_>,
) -> Result<ArrayRef> {
    let WindowFunction::NthValue {
        input,
        n,
        ignore_nulls,
        data_type,
    } = &f.function
    else {
        return Err(internal("nth_value of another function".to_owned()));
    };
    let values = sources(slices, *input)?;
    let counts = counting(&values, rows.n)?;
    let mut picks = Vec::with_capacity(rows.n);
    for (s, e) in frames(f.frame, rows)? {
        let k = n.saturating_sub(1);
        let j = if *ignore_nulls {
            usize::try_from(i64::from(counts.before[s as usize]).saturating_add(k))
                .ok()
                .and_then(|k| counts.at.get(k).copied())
        } else {
            u32::try_from(i64::from(s).saturating_add(k)).ok()
        };
        picks.push((j.filter(|&j| j < e), None));
    }
    gather(values, None, &picks, data_type)
}

/// A column as it is gathered: strings and binaries as views (gathering
/// views shares the input's buffers).
pub(super) fn viewed(col: &ArrayRef) -> Result<ArrayRef> {
    match col.data_type() {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => to_view(col),
        _ => Ok(Arc::clone(col)),
    }
}

/// The type of a gathered column of `t`.
pub(super) fn view_of(t: &DataType) -> DataType {
    match t {
        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
        DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
        t => t.clone(),
    }
}

#[cfg(test)]
mod chunk_tests {
    use super::{CHUNK, chunk_items};
    use crate::aggregate::{AggInput, AggregateExpr, AggregateFunction};
    use crate::window::{
        FrameBound as B, FrameUnits, WindowFrame, WindowFunction, WindowFunctionPlan,
    };
    use arrow_schema::DataType;

    fn sum(units: FrameUnits, lower: B, upper: B) -> WindowFunctionPlan {
        WindowFunctionPlan {
            function: WindowFunction::Aggregate(AggregateExpr {
                function: AggregateFunction::Sum,
                args: vec![0],
                input: AggInput::Raw,
                mask: None,
                arg_type: DataType::Float64,
                name: "s".to_owned(),
                element: None,
                ansi: None,
            }),
            frame: WindowFrame {
                units,
                lower,
                upper,
            },
            filter: None,
            name: "s".to_owned(),
        }
    }

    /// A small batch over a bounded `ROWS` frame charges for its rows' items, not a whole chunk; a large one charges
    /// a chunk plus at most one row's nodes less one; an extreme offset does not overflow.
    #[test]
    fn a_bounded_rows_frame_charges_its_rows_items() {
        let rows = FrameUnits::Rows;
        // CURRENT ROW only: w = 1, 4 items a row (the tree's bound), one node a row.
        let current = sum(rows, B::CurrentRow, B::CurrentRow);
        assert_eq!(chunk_items(&current, 10), 40);
        assert_eq!(chunk_items(&current, CHUNK), CHUNK);
        // 2 PRECEDING AND 1 FOLLOWING: w = 4, bits 3, 8 items a row, at most 4 nodes.
        let around = sum(rows, B::Offset(-2), B::Offset(1));
        assert_eq!(chunk_items(&around, 10), 80);
        assert_eq!(chunk_items(&around, CHUNK), CHUNK + 3);
        // 5 PRECEDING AND 2 PRECEDING: the same width.
        let before = sum(rows, B::Offset(-5), B::Offset(-2));
        assert_eq!(chunk_items(&before, 10), 80);
        // An i64::MIN offset: the width saturates, a row's nodes stay 2 * (63 + 1).
        let far = sum(rows, B::Offset(i64::MIN), B::CurrentRow);
        assert_eq!(chunk_items(&far, 1), CHUNK + 127);
        let far = sum(rows, B::CurrentRow, B::Offset(i64::MAX));
        assert_eq!(chunk_items(&far, 3), CHUNK + 127);
        // Unbounded and RANGE frames hold a whole chunk and one more frame
        // query's nodes less one.
        let wide = CHUNK + 129;
        assert_eq!(
            chunk_items(&sum(rows, B::UnboundedPreceding, B::CurrentRow), 10),
            wide
        );
        assert_eq!(
            chunk_items(&sum(FrameUnits::Range, B::CurrentRow, B::CurrentRow), 10),
            wide
        );
    }
}
