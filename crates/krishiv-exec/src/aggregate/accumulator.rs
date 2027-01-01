// SPDX-License-Identifier: Apache-2.0
//! Per-group accumulators, one vector per aggregate (column-oriented), with
//! Spark 4.2 arithmetic: `sum` of integers in `bigint` (ANSI raises, legacy
//! wraps), decimals in `i128`, `avg` of decimals by Spark's division
//! (quotient at scale 39, then rounded half-up to the result scale).
//!
//! Decimal sums overflow as soon as a running sum leaves the sum type's
//! precision, even if later rows bring it back (`ARITHMETIC_OVERFLOW
//! "Overflow in sum of decimals"` under ANSI, NULL otherwise), grouped or
//! not. Whether a temporary overflow happens depends on the summation
//! order, as in Spark 4.2's grouped and partial buffers. Spark's global
//! aggregate (when no partial buffer overflows) and its grouped aggregate
//! over a local relation tolerate a temporary overflow; Krishiv does not (a
//! documented divergence, ADR 0023).
//!
//! **Per-batch proof (P2-T160):** each decimal `sum`/`avg` keeps an upper
//! bound of every group's `|sum|`; a batch whose `Σ |weight·value|` keeps
//! that bound below the sum type's `10^p` cannot overflow any group in any
//! order, so it folds without per-row checks. Other batches take the
//! per-row checked path. Decimal `avg` with a result scale of at most 19
//! divides once instead of digit by digit (see [`avg_fast`]).

use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, DurationMicrosecondType, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type, IntervalYearMonthType, Time64NanosecondType,
    TimestampMicrosecondType,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Decimal128Array, Float32Array,
    Float64Array, Int64Array, ListArray, PrimitiveArray, StringArray, StringViewArray, UInt32Array,
};
use arrow_buffer::{NullBuffer, i256};
use arrow_schema::{DataType, IntervalUnit, TimeUnit};
use krishiv_kernels::KernelCtx;
use krishiv_kernels::compare::CompareKind;
use krishiv_kernels::decimal::DecimalNative;
use krishiv_types::batch::Weights;

use super::approx_top_k::{ApproxTopKAcc, TopKOp};
use super::bitmap::{BitmapAcc, BitmapOp};
use super::collect::{CollectAcc, VectorAcc};
use super::count_min::CountMinAcc;
use super::histogram::HistAcc;
use super::hll::{self, HllAcc};
use super::hll_sketch::{HllSketchAcc, HllSketchOp};
use super::kll_sketch::{KllSketchAcc, KllSketchOp};
use super::listagg::ListAggAcc;
use super::mode::ModeAcc;
use super::moments::Moments;
use super::quantile::{self, ExactAcc, GkAcc};
use super::theta_sketch::{ThetaSketchAcc, ThetaSketchOp};
use super::tuple_sketch::{TupleSketchAcc, TupleSketchOp};
use super::{
    AggInput, AggregateExpr, AggregateFunction, decimal_sum_overflow, interval_sum_overflow,
    is_ansi_interval, long_overflow, out_of_range, unsupported,
};
use krishiv_common::error::KrishivError;

pub(crate) use super::hll::hll_supported;
pub(crate) use super::quantile::quantile_supported;
use crate::error::{Result, internal};
use crate::planner::eval::Value;
use crate::planner::eval::logic::cmp;
use krishiv_common::error::NegativeValuesInFrequencyExpression;

/// Whether `min`/`max` take arguments of type `t`.
pub(crate) fn min_max_supported(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)
            | DataType::Time64(TimeUnit::Nanosecond)
            | DataType::Interval(IntervalUnit::YearMonth)
            | DataType::Duration(TimeUnit::Microsecond)
            | DataType::Utf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::BinaryView
    )
}

/// Whether `min`/`max` take structs and arrays of Arrow type `t`: the same comparator the
/// comparison operators use accepts them ([`krishiv_kernels::r#struct::comparable`]).
pub(crate) fn struct_min_max_supported(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_)
    ) && krishiv_kernels::r#struct::comparable(t)
}

/// Whether `first`, `last` and `any_value` take arguments of Arrow type `t` that no
/// [`Values`] kind holds: nested values and the NULL type, one owned row per group.
pub(crate) fn nested_pick_supported(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Struct(_)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(..)
            | DataType::Map(..)
            | DataType::Null
    )
}

/// `min`/`max` values, by physical kind.
#[derive(Debug)]
enum Values {
    /// Integral, boolean, decimal, date, time and timestamp values.
    Int(Vec<i128>),
    Float(Vec<f64>),
    Bytes(Vec<Box<[u8]>>),
    /// Structs and arrays: each group's value as an owned one-row array (`None`: no
    /// value). Only `max_by`/`min_by` hold these.
    Nested(Vec<Option<ArrayRef>>),
}

impl Values {
    /// No groups yet, of the physical kind of Spark type `t`.
    fn empty(t: &DataType) -> Self {
        match t {
            DataType::Float32 | DataType::Float64 => Self::Float(Vec::new()),
            DataType::Utf8 | DataType::Utf8View | DataType::Binary | DataType::BinaryView => {
                Self::Bytes(Vec::new())
            }
            DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_) => {
                Self::Nested(Vec::new())
            }
            _ => Self::Int(Vec::new()),
        }
    }

    fn resize(&mut self, n: usize) {
        match self {
            Self::Int(v) => v.resize(n, 0),
            Self::Float(v) => v.resize(n, 0.0),
            Self::Bytes(v) => v.resize(n, Box::default()),
            Self::Nested(v) => v.resize(n, None),
        }
    }

    fn reserve(&mut self, n: usize) {
        match self {
            Self::Int(v) => v.reserve(n),
            Self::Float(v) => v.reserve(n),
            Self::Bytes(v) => v.reserve(n),
            Self::Nested(v) => v.reserve(n),
        }
    }

    fn vec(&self) -> (usize, usize, usize) {
        fn v<T>(x: &Vec<T>) -> (usize, usize, usize) {
            (x.len(), x.capacity(), size_of::<T>())
        }
        match self {
            Self::Int(x) => v(x),
            Self::Float(x) => v(x),
            Self::Bytes(x) => v(x),
            Self::Nested(x) => v(x),
        }
    }

    /// The bytes of group `g`'s value beyond its slot, where a copy of it takes exactly those; 0 for a nested value,
    /// whose buffers [`Accumulator::copies_whole`] stands for.
    fn heap_of(&self, g: u32) -> usize {
        match self {
            Self::Bytes(v) => v.get(g as usize).map_or(0, |b| b.len()),
            Self::Int(_) | Self::Float(_) | Self::Nested(_) => 0,
        }
    }

    /// Stores row `i` of `src` as group `g`'s value, keeping `heap` (the
    /// bytes of `Bytes` values) current.
    fn put(&mut self, g: usize, src: &Col<'_>, i: usize, heap: &mut usize) -> Result<()> {
        match (self, src) {
            (Self::Int(v), Col::Int(c)) => v[g] = c[i],
            (Self::Float(v), Col::Float(c)) => v[g] = c[i],
            (Self::Bytes(v), Col::Bytes(c)) => {
                *heap = heap.saturating_sub(v[g].len()) + c[i].len();
                v[g] = c[i].into();
            }
            (Self::Nested(v), Col::Nested(c)) => {
                let index = u32::try_from(i)
                    .map_err(|_| internal("a nested value past row u32::MAX".to_owned()))?;
                let taken = results::compact_views(
                    arrow_select::take::take(*c, &UInt32Array::from(vec![index]), None)
                        .map_err(|e| internal(e.to_string()))?,
                );
                let old = v[g]
                    .as_ref()
                    .map_or(0, arrow_array::Array::get_buffer_memory_size);
                *heap = heap.saturating_sub(old) + taken.get_buffer_memory_size();
                v[g] = Some(taken);
            }
            _ => {
                return Err(internal(
                    "a value of another kind than its state".to_owned(),
                ));
            }
        }
        Ok(())
    }

    /// Clears group `g`'s value (a NULL win), keeping `heap` current.
    fn clear(&mut self, g: usize, heap: &mut usize) {
        match self {
            Self::Int(v) => v[g] = 0,
            Self::Float(v) => v[g] = 0.0,
            Self::Bytes(v) => {
                *heap = heap.saturating_sub(v[g].len());
                v[g] = Box::default();
            }
            Self::Nested(v) => {
                let old = v[g]
                    .take()
                    .map_or(0, |a| arrow_array::Array::get_buffer_memory_size(&a));
                *heap = heap.saturating_sub(old);
            }
        }
    }

    /// Copies group `from`'s value to group `to` (a running frame's
    /// snapshot). Byte values are never snapshotted: the copies would not
    /// be accounted for.
    fn copy_slot(&mut self, from: usize, to: usize) -> Result<()> {
        match self {
            Self::Int(v) => v[to] = v[from],
            Self::Float(v) => v[to] = v[from],
            Self::Bytes(_) | Self::Nested(_) => {
                return Err(internal("a snapshot of byte or nested values".to_owned()));
            }
        }
        Ok(())
    }
}

/// A column read as one physical kind (the kinds of [`Values`]).
enum Col<'a> {
    Int(Cow<'a, [i128]>),
    Float(Cow<'a, [f64]>),
    Bytes(Vec<&'a [u8]>),
    Nested(&'a ArrayRef),
}

impl<'a> Col<'a> {
    fn of(a: &'a ArrayRef) -> Result<Self> {
        Ok(match a.data_type() {
            DataType::Float32 | DataType::Float64 => Self::Float(floats(a)?),
            DataType::Utf8 | DataType::Utf8View | DataType::Binary | DataType::BinaryView => {
                Self::Bytes(byte_values(a)?)
            }
            DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_) => Self::Nested(a),
            _ => Self::Int(int_like(a)?),
        })
    }
}

#[derive(Debug)]
enum Kind {
    Count(Vec<i64>),
    /// A session aggregate UDF's accumulator (ADR 0045).
    Udf(Box<super::udf::UdfAcc>),
    SumInt {
        sum: Vec<i64>,
        seen: Vec<bool>,
    },
    SumFloat {
        sum: Vec<f64>,
        seen: Vec<bool>,
    },
    /// `state`: 0 no value, 1 a value, 2 overflowed.
    SumDec {
        sum: Vec<i128>,
        state: Vec<u8>,
    },
    AvgFloat {
        sum: Vec<f64>,
        count: Vec<i64>,
    },
    AvgDec {
        sum: Vec<i128>,
        count: Vec<i64>,
        overflow: Vec<bool>,
    },
    MinMax {
        max: bool,
        values: Values,
        set: Vec<bool>,
        /// Heap bytes of `Values::Bytes`.
        heap: usize,
    },
    /// `min`/`max` over structs: one owned winning row per group (`None`:
    /// no row yet). Rows compare with the same field-wise comparator the
    /// comparison operators use (NULL fields sort smallest and equal one
    /// another); a NULL struct row is skipped like any NULL input.
    MinMaxStruct {
        max: bool,
        /// The winning row of each group, as an owned one-row struct.
        values: Vec<Option<ArrayRef>>,
        /// Owned bytes of each group's winning row.
        bytes: Vec<usize>,
        set: Vec<bool>,
        /// Heap bytes of the winning rows.
        heap: usize,
        /// Rows a group let go of that window snapshots still hold (`rows.rs`).
        retired: rows::Retired,
        kernels: KernelCtx,
    },
    /// `first` / `last`: `set` = a row was taken, `null` = its value is NULL.
    Pick {
        last: bool,
        ignore_nulls: bool,
        values: Values,
        set: Vec<bool>,
        null: Vec<bool>,
        heap: usize,
    },
    /// `first` / `last` / `any_value` over nested values: the taken row of each group as an
    /// owned one-row array (`None`: no row, or a NULL one); `set` and `null` as in `Pick`.
    PickNested {
        last: bool,
        ignore_nulls: bool,
        values: Vec<Option<ArrayRef>>,
        /// Owned bytes of each group's row (0 for a window snapshot sharing it).
        bytes: Vec<usize>,
        set: Vec<bool>,
        null: Vec<bool>,
        heap: usize,
        /// Rows a group let go of that window snapshots still hold (`rows.rs`).
        retired: rows::Retired,
    },
    /// `max_by` / `min_by`: `set` = a row with a non-NULL key was taken
    /// (`keys` holds its key), `null` = its value is NULL. `heap` counts
    /// the bytes of both `Bytes` vectors.
    By {
        max: bool,
        /// A tie keeps the held row (`min`/`max` of a collated string) instead of taking the new.
        first_wins: bool,
        values: Values,
        keys: Values,
        set: Vec<bool>,
        null: Vec<bool>,
        heap: usize,
    },
    /// `max_by` / `min_by` of nested values over a scalar key: `By`, with the value held as an
    /// owned one-row array as in `PickNested` (`None`: no row, or a NULL value).
    ByNested {
        max: bool,
        first_wins: bool,
        values: Vec<Option<ArrayRef>>,
        /// Owned bytes of each group's value row.
        bytes: Vec<usize>,
        keys: Values,
        set: Vec<bool>,
        null: Vec<bool>,
        /// Heap bytes of the value rows and of byte keys.
        heap: usize,
        /// Rows a group let go of that window snapshots still hold (`rows.rs`).
        retired: rows::Retired,
    },
    /// The moment aggregates: Spark's buffers of doubles (see `moments`).
    Moments(Moments),
    /// `collect_list` / `collect_set`: appended value chunks per group, in
    /// fold order (see `collect`).
    Collect(CollectAcc),
    /// `vector_sum` / `vector_avg`: running sums with the non-NULL vector
    /// count per group (see `collect`).
    Vector(VectorAcc),
    /// `try_sum` of integers that gives NULL instead of an overflow
    /// error: `state`: 0 no value, 1 a value, 2 overflowed (sticky).
    TrySumInt {
        sum: Vec<i64>,
        state: Vec<u8>,
    },
    /// `sum`, `try_sum`, `avg`, `try_avg` of an ANSI interval, in months or
    /// microseconds. Every addition checks the family's range, ANSI on or
    /// off: `sum` and `avg` raise, the `try_` forms keep `over` (sticky).
    SumInterval {
        sum: Vec<i64>,
        count: Vec<i64>,
        over: Vec<bool>,
        months: bool,
    },
    /// `bit_and` / `bit_or` / `bit_xor`: the running value with whether
    /// a non-NULL input arrived.
    Bit {
        op: BitOp,
        values: Values,
        set: Vec<bool>,
    },
    /// `mode` and its ordered forms: distinct values in first-seen order
    /// with their counts and samples (see `mode`).
    Mode(ModeAcc),
    /// `listagg`: the non-NULL values with their ordering keys (see
    /// `listagg`).
    ListAgg(ListAggAcc),
    /// The exact percentiles: value-count maps (see `quantile`).
    Exact(ExactAcc),
    /// `percentile_approx`: Greenwald-Khanna summaries (see `quantile`).
    Approx(GkAcc),
    /// `approx_count_distinct`: HyperLogLog++ registers (see `hll`).
    Hll(HllAcc),
    /// `histogram_numeric`: Spark's numeric histograms (see `histogram`).
    Hist(HistAcc),
    /// The bitmap aggregates: one 4,096-byte buffer per group (see `bitmap`).
    Bitmap(BitmapAcc),
    /// `count_min_sketch` (see `count_min`).
    CountMin(CountMinAcc),
    /// `hll_sketch_agg` and `hll_union_agg`: DataSketches HLL sketches per group (see `hll_sketch`).
    HllSketch(HllSketchAcc),
    /// The Theta sketch aggregates (see `theta_sketch`).
    ThetaSketch(ThetaSketchAcc),
    /// The KLL sketch aggregates (see `kll_sketch`).
    KllSketch(KllSketchAcc),
    /// The approx_top_k aggregates (see `approx_top_k`).
    ApproxTopK(ApproxTopKAcc),
    /// The Tuple sketch aggregates (see `tuple_sketch`).
    TupleSketch(TupleSketchAcc),
}

/// A bitwise aggregate operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BitOp {
    And,
    Or,
    Xor,
}

/// `a` combined with `b` by `op`.
fn bit(op: BitOp, a: i128, b: i128) -> i128 {
    match op {
        BitOp::And => a & b,
        BitOp::Or => a | b,
        BitOp::Xor => a ^ b,
    }
}

/// One aggregate's state for every group of a table.
#[derive(Debug)]
pub(crate) struct Accumulator {
    kind: Kind,
    expr: AggregateExpr,
    result: DataType,
    ansi: bool,
    /// The bound of a running decimal sum's magnitude (`10^p` of the sum
    /// type); `None` for other aggregates.
    sum_bound: Option<u128>,
    /// An upper bound of `|sum|` over every group of a decimal `sum`/`avg`,
    /// refreshed after each fold ([`refresh_max`]).
    max_sum: u128,
    /// Whether decimal folds may take the per-batch proof path (tests turn
    /// it off to compare against the per-row path).
    proofs: bool,
}

/// The snapshots of a running fold ([`Accumulator::update_running`]).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Running<'a> {
    /// The group holding each row's partition state.
    pub(crate) parts: &'a [u32],
    /// The group that takes the state after each row, or [`Running::NONE`].
    pub(crate) snapshots: &'a [u32],
}

impl Running<'_> {
    /// No snapshot after this row.
    pub(crate) const NONE: u32 = u32::MAX;
}

/// The first block that a builder of a view column allocates for its values; each next one is twice as large, up to
/// [`VIEW_BLOCK_MAX`].
pub(crate) const VIEW_BLOCK: usize = 16 << 10;
/// The largest block of a view column, but for a longer value.
const VIEW_BLOCK_MAX: usize = 2 << 20;

/// The bytes that a column of `rows` values, `bytes` in all, allocates for them, beside the first [`VIEW_BLOCK`] of a
/// view column. One value is allocated as it is. A buffer that grows by doubling has twice the bytes. The blocks of a view column but the last have that
/// too, as a block ends at a value that does not fit; the last is at most twice the one before it.
pub(crate) fn column_bound(bytes: usize, rows: usize) -> usize {
    if rows <= 1 {
        return bytes;
    }
    let last = bytes.saturating_mul(4).min(bytes.max(VIEW_BLOCK_MAX));
    bytes.saturating_mul(2).saturating_add(last)
}

impl Accumulator {
    /// An accumulator for `expr` (decimal sums are bounded while running,
    /// see the module docs). `try_sum` and `try_avg` always fold as if
    /// ANSI were off (an overflow gives NULL instead of an error).
    pub(crate) fn new(expr: &AggregateExpr, ansi: bool) -> Result<Self> {
        use AggregateFunction as F;
        let result = expr.result_type()?;
        let ansi = if matches!(expr.function, F::TrySum | F::TryAvg) {
            false
        } else {
            ansi
        };
        let kind = match (&expr.function, &result) {
            (F::Count, _) => Kind::Count(Vec::new()),
            (F::Sum | F::TrySum | F::Avg | F::TryAvg, t) if is_ansi_interval(t) => {
                Kind::SumInterval {
                    sum: Vec::new(),
                    count: Vec::new(),
                    over: Vec::new(),
                    months: matches!(t, DataType::Interval(_)),
                }
            }
            (F::Sum | F::TrySum, DataType::Int64) => {
                if matches!(expr.function, F::TrySum) {
                    Kind::TrySumInt {
                        sum: Vec::new(),
                        state: Vec::new(),
                    }
                } else {
                    Kind::SumInt {
                        sum: Vec::new(),
                        seen: Vec::new(),
                    }
                }
            }
            (F::Sum | F::TrySum, DataType::Float64) => Kind::SumFloat {
                sum: Vec::new(),
                seen: Vec::new(),
            },
            (F::Sum | F::TrySum, _) => Kind::SumDec {
                sum: Vec::new(),
                state: Vec::new(),
            },
            (F::Avg | F::TryAvg, DataType::Float64) => Kind::AvgFloat {
                sum: Vec::new(),
                count: Vec::new(),
            },
            (F::Avg | F::TryAvg, _) => Kind::AvgDec {
                sum: Vec::new(),
                count: Vec::new(),
                overflow: Vec::new(),
            },
            (
                f @ (F::Min | F::Max),
                DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_),
            ) => Kind::MinMaxStruct {
                max: *f == F::Max,
                values: Vec::new(),
                bytes: Vec::new(),
                set: Vec::new(),
                heap: 0,
                retired: rows::Retired::default(),
                kernels: KernelCtx::new(),
            },
            (f @ (F::Min | F::Max), t) => Kind::MinMax {
                max: *f == F::Max,
                values: Values::empty(t),
                set: Vec::new(),
                heap: 0,
            },
            (F::MaxBy | F::MinBy | F::MaxByKeyFirst | F::MinByKeyFirst, _)
                if expr
                    .by_types()
                    .is_some_and(|(v, _)| nested_pick_supported(v)) =>
            {
                let (_, k) = expr
                    .by_types()
                    .ok_or_else(|| internal("max_by without value and key types".to_owned()))?;
                Kind::ByNested {
                    max: matches!(expr.function, F::MaxBy | F::MaxByKeyFirst),
                    first_wins: matches!(expr.function, F::MaxByKeyFirst | F::MinByKeyFirst),
                    values: Vec::new(),
                    bytes: Vec::new(),
                    keys: Values::empty(k),
                    set: Vec::new(),
                    null: Vec::new(),
                    heap: 0,
                    retired: rows::Retired::default(),
                }
            }
            (F::MaxBy | F::MinBy | F::MaxByKeyFirst | F::MinByKeyFirst, _) => {
                let (v, k) = expr
                    .by_types()
                    .ok_or_else(|| internal("max_by without value and key types".to_owned()))?;
                Kind::By {
                    max: matches!(expr.function, F::MaxBy | F::MaxByKeyFirst),
                    first_wins: matches!(expr.function, F::MaxByKeyFirst | F::MinByKeyFirst),
                    values: Values::empty(v),
                    keys: Values::empty(k),
                    set: Vec::new(),
                    null: Vec::new(),
                    heap: 0,
                }
            }
            (
                f @ (F::First { ignore_nulls }
                | F::Last { ignore_nulls }
                | F::AnyValue { ignore_nulls }),
                t,
            ) if nested_pick_supported(t) => Kind::PickNested {
                last: matches!(f, F::Last { .. }),
                ignore_nulls: *ignore_nulls,
                values: Vec::new(),
                bytes: Vec::new(),
                set: Vec::new(),
                null: Vec::new(),
                heap: 0,
                retired: rows::Retired::default(),
            },
            (
                f @ (F::First { ignore_nulls }
                | F::Last { ignore_nulls }
                | F::AnyValue { ignore_nulls }),
                t,
            ) => Kind::Pick {
                last: matches!(f, F::Last { .. }),
                ignore_nulls: *ignore_nulls,
                values: Values::empty(t),
                set: Vec::new(),
                null: Vec::new(),
                heap: 0,
            },
            (
                f @ (F::StddevSamp
                | F::StddevPop
                | F::VarSamp
                | F::VarPop
                | F::Skewness
                | F::Kurtosis
                | F::Product
                | F::Corr
                | F::CovarSamp
                | F::CovarPop
                | F::RegrCount
                | F::RegrAvgx
                | F::RegrAvgy
                | F::RegrSxx
                | F::RegrSyy
                | F::RegrSxy
                | F::RegrSlope
                | F::RegrIntercept
                | F::RegrR2),
                _,
            ) => Kind::Moments(Moments::new(f.clone(), ansi)?),
            (F::Percentile { .. } | F::PercentileDisc { .. }, _) => {
                Kind::Exact(ExactAcc::default())
            }
            (F::PercentileApprox { .. }, _) => Kind::Approx(GkAcc::default()),
            (F::ApproxCountDistinct { p }, _) => Kind::Hll(HllAcc::new(*p)),
            (F::HistogramNumeric { nb }, _) => Kind::Hist(HistAcc::new(*nb)),
            (F::BitmapConstructAgg, _) => Kind::Bitmap(BitmapAcc::new(BitmapOp::Construct)),
            (F::BitmapOrAgg, _) => Kind::Bitmap(BitmapAcc::new(BitmapOp::Or)),
            (F::BitmapAndAgg, _) => Kind::Bitmap(BitmapAcc::new(BitmapOp::And)),
            (F::CountMinSketch { depth, width, seed }, _) => {
                Kind::CountMin(CountMinAcc::new(*depth, *width, *seed)?)
            }
            (F::HllSketchAgg { lg_k }, _) => {
                Kind::HllSketch(HllSketchAcc::new(HllSketchOp::Sketch(*lg_k))?)
            }
            (F::ThetaSketchAgg { lg_nom }, _) => {
                Kind::ThetaSketch(ThetaSketchAcc::new(ThetaSketchOp::Sketch(*lg_nom))?)
            }
            (F::ThetaUnionAgg { lg_nom }, _) => {
                Kind::ThetaSketch(ThetaSketchAcc::new(ThetaSketchOp::Union(*lg_nom))?)
            }
            (F::ThetaIntersectionAgg, _) => {
                Kind::ThetaSketch(ThetaSketchAcc::new(ThetaSketchOp::Intersection)?)
            }
            (F::KllSketchAgg { ty, k }, _) => {
                Kind::KllSketch(KllSketchAcc::new(KllSketchOp::Sketch(*ty, *k))?)
            }
            (F::KllMergeAgg { ty, k }, _) => {
                Kind::KllSketch(KllSketchAcc::new(KllSketchOp::Merge(*ty, *k))?)
            }
            // The item type is the argument's (a combine's: its state's `itemDataType`).
            (F::ApproxTopK { k, max }, _) => Kind::ApproxTopK(ApproxTopKAcc::new(
                TopKOp::Agg { k: *k, max: *max },
                &expr.arg_type,
            )?),
            (F::ApproxTopKAccumulate { max }, _) => Kind::ApproxTopK(ApproxTopKAcc::new(
                TopKOp::Accumulate { max: *max },
                &expr.arg_type,
            )?),
            (F::ApproxTopKCombine { max }, _) => {
                let item = ApproxTopKAcc::state_item(&expr.arg_type).ok_or_else(|| {
                    internal("approx_top_k_combine over a value that is not a state".to_owned())
                })?;
                Kind::ApproxTopK(ApproxTopKAcc::new(TopKOp::Combine { max: *max }, item)?)
            }
            (
                F::TupleSketchAgg {
                    integer,
                    lg_nom,
                    mode,
                },
                _,
            ) => Kind::TupleSketch(TupleSketchAcc::new(
                TupleSketchOp::Sketch,
                *integer,
                *lg_nom,
                *mode,
            )?),
            (
                F::TupleUnionAgg {
                    integer,
                    lg_nom,
                    mode,
                },
                _,
            ) => Kind::TupleSketch(TupleSketchAcc::new(
                TupleSketchOp::Union,
                *integer,
                *lg_nom,
                *mode,
            )?),
            (F::TupleIntersectionAgg { integer, mode }, _) => Kind::TupleSketch(
                TupleSketchAcc::new(TupleSketchOp::Intersection, *integer, 12, *mode)?,
            ),
            (F::HllUnionAgg { allow_different }, _) => {
                Kind::HllSketch(HllSketchAcc::new(HllSketchOp::Union(*allow_different))?)
            }
            (F::CollectList, _) => Kind::Collect(CollectAcc::new(expr.arg_type.clone(), false)?),
            // `CollectAcc::new` refuses the element types the shared key
            // encoding does not order, as `result_type` does.
            (F::CollectSet, _) => Kind::Collect(CollectAcc::new(expr.arg_type.clone(), true)?),
            (F::VectorSum, _) => Kind::Vector(VectorAcc::new(false)),
            (F::VectorAvg, _) => Kind::Vector(VectorAcc::new(true)),
            (f @ (F::BitAnd | F::BitOr | F::BitXor), t) => Kind::Bit {
                op: if *f == F::BitAnd {
                    BitOp::And
                } else if *f == F::BitOr {
                    BitOp::Or
                } else {
                    BitOp::Xor
                },
                values: Values::empty(t),
                set: Vec::new(),
            },
            // Built by `accumulator_of` with the session's library; a path
            // that reaches here has none.
            (F::Udf(_), _) => {
                return Err(unsupported(
                    "an aggregate UDF where the session's UDFs are not available".to_owned(),
                ));
            }
            (f @ (F::Mode | F::ModeBuilt { .. } | F::ModeMin | F::ModeMax), _) => {
                Kind::Mode(ModeAcc::new(expr.arg_type.clone(), f)?)
            }
            (F::ListAgg { delimiter, orders }, _) => {
                let (value, keys) = expr.listagg_types().ok_or_else(|| {
                    internal(format!(
                        "listagg of {} without value and keys",
                        expr.arg_type
                    ))
                })?;
                if keys.len() != orders.len() {
                    return Err(internal(format!(
                        "listagg has {} ordering keys for {} orders",
                        keys.len(),
                        orders.len()
                    )));
                }
                Kind::ListAgg(ListAggAcc::new(
                    delimiter.clone(),
                    orders.clone(),
                    value.clone(),
                    keys.into_iter().cloned().collect(),
                )?)
            }
        };
        let sum_bound = match (&expr.function, expr.avg_sum_type()) {
            (
                F::Sum | F::Avg | F::TrySum | F::TryAvg,
                DataType::Decimal64(p, _) | DataType::Decimal128(p, _),
            ) => Some(pow10(p).unsigned_abs()),
            _ => None,
        };
        Ok(Self {
            kind,
            expr: expr.clone(),
            result,
            ansi,
            sum_bound,
            max_sum: 0,
            proofs: true,
        })
    }

    /// The accumulator of an aggregate UDF call `expr` over `acc`.
    pub(crate) fn udf(expr: &AggregateExpr, acc: super::udf::UdfAcc) -> Result<Self> {
        Ok(Self {
            kind: Kind::Udf(Box::new(acc)),
            expr: expr.clone(),
            result: expr.result_type()?,
            ansi: false,
            sum_bound: None,
            max_sum: 0,
            proofs: false,
        })
    }

    /// Whether the sample moment aggregates give NaN instead of NULL where
    /// Spark divides by zero (`spark.sql.legacy.statisticalAggregate`); the
    /// other aggregates ignore it.
    #[must_use]
    pub(crate) fn moment_rules(mut self, rules: super::MomentRules) -> Self {
        if let Kind::Moments(m) = &mut self.kind {
            m.rules(rules);
        }
        self
    }

    /// The accumulator of an aggregation, not of a window frame: Spark runs
    /// it in two phases, which decides its pick among the tied values of
    /// `mode`, cuts a Tuple sketch to its nominal size and, before 4.3, keeps the moments of an
    /// overflowing mean; the other aggregates ignore it.
    #[must_use]
    pub(crate) fn in_phases(mut self) -> Self {
        match &mut self.kind {
            Kind::Mode(m) => m.in_phases(),
            Kind::Moments(m) => m.in_phases(),
            Kind::TupleSketch(t) => t.in_phases(),
            _ => {}
        }
        self
    }

    /// An upper bound of group `g`'s partial-state bytes where a state can be large (the Theta and count-min sketches, whose
    /// `binary` column must stay under 2 GiB); 0 for the other accumulators. See [`state_prefix`].
    pub(crate) fn state_bound(&self, g: u32) -> usize {
        match &self.kind {
            Kind::ThetaSketch(h) => h.state_bound(g),
            Kind::CountMin(c) => c.state_bound(),
            Kind::KllSketch(h) => h.state_bound(g),
            Kind::ApproxTopK(h) => h.state_bound(g),
            Kind::TupleSketch(h) => h.state_bound(g),
            _ => 0,
        }
    }

    /// The bytes that building group `g`'s partial state takes at its peak: a count-min sketch is written once, into
    /// the buffer its column keeps; the other large states are serialized first and then copied into the column.
    pub(crate) fn build_bound(&self, g: u32) -> usize {
        let copies = if matches!(self.kind, Kind::CountMin(_)) {
            1
        } else {
            2
        };
        self.state_bound(g).saturating_mul(copies)
    }

    /// The bytes that building the partial states of groups `ids`, of `groups` in all, takes at its peak. An upper bound
    /// for the engine's own accumulators; an aggregate UDF tells only the bytes of its whole state, and these groups'
    /// share of them is an estimate.
    pub(crate) fn states_bound(&self, ids: &[u32], groups: usize) -> usize {
        /// A view, an offset and a validity byte per row, beside the value.
        const ROW: usize = 32;
        let sum = |of: &dyn Fn(u32) -> usize| {
            (ids.iter().map(|&g| of(g))).fold(0_usize, usize::saturating_add)
        };
        let fixed = ids.len().saturating_mul(self.group_bytes() + ROW);
        let varying = match (self.copies_whole(), &self.kind) {
            (0, Kind::MinMax { values, .. } | Kind::Pick { values, .. }) => {
                column_bound(sum(&|g| values.heap_of(g)), ids.len())
            }
            (0, Kind::By { values, keys, .. }) => column_bound(
                sum(&|g| values.heap_of(g).saturating_add(keys.heap_of(g))),
                ids.len(),
            ),
            (0, Kind::Udf(u)) => {
                let share = u.size().div_ceil(groups.max(1));
                share.saturating_mul(ids.len())
            }
            (0, _) => column_bound(sum(&|g| self.group_state_bound(g)), ids.len()),
            (copies, _) => self.size().saturating_mul(copies),
        };
        fixed.saturating_add(varying)
    }

    /// The bytes that building the partial state of group `g` takes at its peak, where the accumulator knows them by
    /// group and they can be large; else 0.
    fn group_state_bound(&self, g: u32) -> usize {
        match &self.kind {
            Kind::Exact(e) => e.state_bound(g),
            Kind::Approx(a) => a.state_bound(g),
            // A group without a value writes its registers too, and they are copied into their column.
            Kind::Hll(h) => h.registers().saturating_mul(2),
            Kind::Bitmap(_) => 2 * super::bitmap::NUM_BYTES,
            _ => self.build_bound(g),
        }
    }

    /// The largest partial state of one of the `groups` groups, where the accumulator knows it; else 0.
    pub(crate) fn largest_state(&self, groups: usize) -> usize {
        match &self.kind {
            // The same for every group, and for the first one to come.
            Kind::CountMin(_) | Kind::Hll(_) | Kind::Bitmap(_) => self.group_state_bound(0),
            Kind::Exact(_)
            | Kind::Approx(_)
            | Kind::ThetaSketch(_)
            | Kind::KllSketch(_)
            | Kind::ApproxTopK(_)
            | Kind::TupleSketch(_) => (0..u32::try_from(groups).unwrap_or(u32::MAX))
                .map(|g| self.group_state_bound(g))
                .max()
                .unwrap_or(0),
            _ => 0,
        }
    }

    /// How many times [`size`](Self::size) the partial states of a few groups may take, where what one group holds is
    /// not known: it may be all of it. 0 for the other accumulators.
    pub(crate) fn copies_whole(&self) -> usize {
        match &self.kind {
            Kind::MinMaxStruct { .. }
            | Kind::PickNested { .. }
            | Kind::ByNested { .. }
            | Kind::Vector(_)
            | Kind::Mode(_)
            | Kind::ListAgg(_) => 1,
            // The column shares the buffers of the input's text while they have at most twice the bytes of its values.
            Kind::Collect(_) => 2,
            // Serialized first and then copied into the column.
            Kind::Hist(_) | Kind::HllSketch(_) => 2,
            Kind::MinMax { values, .. } | Kind::Pick { values, .. } => {
                usize::from(matches!(values, Values::Nested(_)))
            }
            Kind::By { values, keys, .. } => usize::from(
                matches!(values, Values::Nested(_)) || matches!(keys, Values::Nested(_)),
            ),
            _ => 0,
        }
    }

    /// The bytes that writing group `g`'s output takes beyond [`size`](Self::size) where that can be as large as the
    /// query's memory (a count-min sketch: a second copy of its counters); 0 for the other accumulators.
    pub(crate) fn output_bound(&self, g: u32) -> usize {
        match &self.kind {
            Kind::CountMin(c) => c.output_bound(g),
            _ => 0,
        }
    }

    /// The bytes the state holds now: [`size`](Self::size), except that
    /// `approx_count_distinct` counts only the registers its groups
    /// allocated (a window fold's snapshot groups never take a value).
    pub(crate) fn held_bytes(&self) -> usize {
        match &self.kind {
            Kind::Hll(h) => h.held(),
            _ => self.size(),
        }
    }

    /// The bytes a group of its own takes where that is large (a count-min sketch, which the partial aggregate's
    /// bypass builds for every input row), with the serialized state the bypass emits for it; 0 for the other
    /// accumulators.
    pub(crate) fn bypass_group_bytes(&self) -> usize {
        match &self.kind {
            Kind::CountMin(c) => c.group_bytes().saturating_add(c.state_bound()),
            _ => 0,
        }
    }

    /// Bytes one group's state takes (heap bytes of string values aside).
    pub(crate) fn group_bytes(&self) -> usize {
        self.vecs().iter().map(|&(_, _, e)| e).sum()
    }

    /// The entries one `percentile_approx` group that folds `rows` values
    /// holds at most ([`quantile::summary_rows`] at its accuracy; `rows`
    /// for the other aggregates). Subadditive in `rows` up to its steps: the
    /// bound may grow by `accuracy` at one row more, which a batch of fewer
    /// than about 60,000 rows never reaches.
    pub(crate) fn summary_rows(&self, rows: usize) -> usize {
        match &self.expr.function {
            AggregateFunction::PercentileApprox { accuracy, .. } => {
                quantile::summary_rows(*accuracy, rows)
            }
            _ => rows,
        }
    }

    /// The bytes a window evaluation of `approx_count_distinct` or
    /// `percentile_approx` holds beyond [`group_bytes`](Self::group_bytes),
    /// which counts none of theirs (0 for the other aggregates): `groups`
    /// group slots, each with room for a frozen snapshot answer; the
    /// HyperLogLog registers of the `live` groups that take values (`m`
    /// bytes each); and the Greenwald-Khanna summaries of `rows` entries
    /// (a head value and a sampled entry each, each in a vector that may
    /// double; a caller bounds each group's entries by
    /// [`summary_rows`](Self::summary_rows) of the values it folds). Linear
    /// in its arguments.
    pub(crate) fn window_sketch_bytes(&self, groups: usize, live: usize, rows: usize) -> usize {
        match &self.kind {
            Kind::Hll(h) => groups
                .saturating_mul(size_of::<Vec<u8>>() + size_of::<Option<i64>>())
                .saturating_add(live.saturating_mul(h.registers())),
            Kind::Approx(_) => {
                let percentages = match &self.expr.function {
                    AggregateFunction::PercentileApprox { percentages, .. } => percentages.len(),
                    _ => 0,
                };
                let slot = 2 * size_of::<Vec<f64>>()
                    + size_of::<i64>()
                    + size_of::<Option<Option<Vec<f64>>>>()
                    + percentages * size_of::<f64>();
                groups.saturating_mul(slot).saturating_add(
                    rows.saturating_mul(2 * size_of::<f64>() + 2 * size_of::<quantile::Stat>()),
                )
            }
            _ => 0,
        }
    }

    /// Visits every per-group vector as (length, capacity, element size).
    fn vecs(&self) -> Vec<(usize, usize, usize)> {
        fn v<T>(x: &Vec<T>) -> (usize, usize, usize) {
            (x.len(), x.capacity(), size_of::<T>())
        }
        match &self.kind {
            Kind::Count(c) => vec![v(c)],
            Kind::SumInt { sum, seen } => vec![v(sum), v(seen)],
            Kind::SumFloat { sum, seen } => vec![v(sum), v(seen)],
            Kind::SumDec { sum, state } => vec![v(sum), v(state)],
            Kind::AvgFloat { sum, count } => vec![v(sum), v(count)],
            Kind::AvgDec {
                sum,
                count,
                overflow,
            } => vec![v(sum), v(count), v(overflow)],
            Kind::MinMax { values, set, .. } | Kind::Bit { values, set, .. } => {
                vec![values.vec(), v(set)]
            }
            Kind::MinMaxStruct {
                values, bytes, set, ..
            } => {
                vec![v(values), v(bytes), v(set)]
            }
            Kind::Pick {
                values, set, null, ..
            } => vec![values.vec(), v(set), v(null)],
            Kind::PickNested {
                values,
                bytes,
                set,
                null,
                ..
            } => vec![v(values), v(bytes), v(set), v(null)],
            Kind::By {
                values,
                keys,
                set,
                null,
                ..
            } => vec![values.vec(), keys.vec(), v(set), v(null)],
            Kind::ByNested {
                values,
                bytes,
                keys,
                set,
                null,
                ..
            } => vec![v(values), v(bytes), keys.vec(), v(set), v(null)],
            Kind::Moments(m) => m.vecs(),
            Kind::Collect(c) => c.vecs(),
            Kind::Vector(v) => v.vecs(),
            Kind::TrySumInt { sum, state } => vec![v(sum), v(state)],
            Kind::SumInterval {
                sum, count, over, ..
            } => vec![v(sum), v(count), v(over)],
            Kind::Mode(m) => m.vecs(),
            Kind::ListAgg(l) => l.vecs(),
            // The quantile and HLL states are maps and buffers, not
            // plain vectors; `size` counts them exactly.
            Kind::Exact(_)
            | Kind::Approx(_)
            | Kind::Hll(_)
            | Kind::Hist(_)
            | Kind::Bitmap(_)
            | Kind::CountMin(_)
            | Kind::HllSketch(_)
            | Kind::ThetaSketch(_)
            | Kind::KllSketch(_)
            | Kind::ApproxTopK(_)
            | Kind::TupleSketch(_)
            | Kind::Udf(_) => Vec::new(),
        }
    }

    /// Whether making its result may wait for another reader's (a large
    /// replay of `mode`): a job for the blocking pool, not a worker.
    pub(crate) fn takes_turns(&self) -> bool {
        matches!(&self.kind, Kind::Mode(m) if m.takes_turns())
    }

    /// Bytes held.
    pub(crate) fn size(&self) -> usize {
        match &self.kind {
            Kind::Collect(c) => c.size(),
            Kind::Vector(v) => v.size(),
            Kind::Mode(m) => m.size(),
            Kind::ListAgg(l) => l.size(),
            Kind::Exact(e) => e.size(),
            Kind::Approx(g) => g.size(),
            Kind::Hll(h) => h.size(),
            Kind::Hist(h) => h.size(),
            Kind::Bitmap(b) => b.size(),
            Kind::CountMin(c) => c.size(),
            Kind::HllSketch(h) => h.size(),
            Kind::ThetaSketch(h) => h.size(),
            Kind::KllSketch(h) => h.size(),
            Kind::ApproxTopK(h) => h.size(),
            Kind::TupleSketch(h) => h.size(),
            Kind::Udf(u) => u.size(),
            _ => {
                let heap = match &self.kind {
                    Kind::MinMax { heap, .. }
                    | Kind::MinMaxStruct { heap, .. }
                    | Kind::Pick { heap, .. }
                    | Kind::PickNested { heap, .. }
                    | Kind::By { heap, .. }
                    | Kind::ByNested { heap, .. } => *heap,
                    _ => 0,
                };
                heap + self.vecs().iter().map(|(_, c, e)| c * e).sum::<usize>()
                    + self.retired_bytes()
            }
        }
    }

    /// The allocation of a nested kind's retired list (`rows.rs`), which a running window grows by up to one
    /// entry per row; 0 for the other kinds.
    fn retired_bytes(&self) -> usize {
        match &self.kind {
            Kind::MinMaxStruct { retired, .. }
            | Kind::PickNested { retired, .. }
            | Kind::ByNested { retired, .. } => {
                let (_, capacity, entry) = retired.vec();
                capacity * entry
            }
            _ => 0,
        }
    }

    /// [`projected`](Self::projected) for one partition of a row table that gets `rows` of a batch (an upper bound
    /// on the groups it adds too), no columns at hand: the HLL sketch accumulators bound their growth by those rows,
    /// the room this partition's groups have left, and (raw values) its largest sketch; from partial states every
    /// row is charged a whole sketch (`states`). `largest` is the largest input sketch of the column, which a fold
    /// holds decoded (0 for raw values). The other accumulators read the whole batch's columns instead
    /// (`projected`).
    pub(crate) fn projected_part(
        &self,
        rows: usize,
        states: bool,
        state_bytes: usize,
        largest: usize,
    ) -> usize {
        match &self.kind {
            Kind::HllSketch(h) => h.projected(rows, rows, states),
            Kind::ThetaSketch(h) => h.projected(rows, rows, states, state_bytes),
            Kind::KllSketch(h) => h.projected(rows, rows, states, state_bytes, largest),
            Kind::ApproxTopK(h) => h.projected(rows, rows, states, state_bytes, largest),
            Kind::TupleSketch(h) => h.projected(rows, rows, states, state_bytes, largest),
            _ => self.projected(rows, &|_| None, false),
        }
    }

    /// What a fold of sketch column `c` holds decoded at once: the largest sketch's bytes, or for
    /// `approx_top_k` the map its header asks for ([`ApproxTopKAcc::largest_decoded`]).
    pub(crate) fn largest_held(&self, c: &ArrayRef, states: bool) -> usize {
        match &self.kind {
            Kind::ApproxTopK(h) => h.largest_decoded(c, states),
            _ => super::theta_sketch::largest_sketch_bytes(c.as_ref()),
        }
    }

    /// Whether the argument column holds sketches (a Theta union or intersection, raw or partial; any Theta
    /// aggregate over partial states): its byte length is what the projection reads.
    pub(crate) fn theta_reads_sketches(&self, states: bool) -> bool {
        match &self.kind {
            Kind::ThetaSketch(h) => states || h.takes_sketches(),
            Kind::KllSketch(h) => states || h.takes_sketches(),
            Kind::ApproxTopK(h) => states || h.takes_sketches(),
            Kind::TupleSketch(h) => states || h.takes_sketches(),
            _ => false,
        }
    }

    /// Whether raw values go into a sketch (`theta_sketch_agg` over a batch, not partial states): an array
    /// argument is first copied into one buffer, which the projection must hold.
    pub(crate) fn theta_raw_values(&self, states: bool) -> bool {
        match &self.kind {
            Kind::ThetaSketch(h) => !states && !h.takes_sketches(),
            // A Tuple key array is copied into one byte buffer the same way.
            Kind::TupleSketch(h) => !states && !h.takes_sketches(),
            _ => false,
        }
    }

    /// The argument (or first state) columns whose values this accumulator keeps, value by value: none for an
    /// aggregate that keeps no values. [`projected_kept`](Self::projected_kept) bounds its growth.
    pub(crate) fn kept_columns(&self) -> usize {
        match &self.kind {
            Kind::Collect(_) | Kind::Mode(_) => 1,
            Kind::ListAgg(l) => l.columns(),
            _ => 0,
        }
    }

    /// Whether it also keeps the encoding of its distinct values.
    pub(crate) fn keeps_distinct(&self) -> bool {
        match &self.kind {
            Kind::Collect(c) => c.is_set(),
            Kind::Mode(_) => true,
            _ => false,
        }
    }

    /// [`projected`](Self::projected) for one partition that keeps the values `kept` of a batch and grows by at
    /// most `new` groups. `None` for an aggregate without [`kept_columns`](Self::kept_columns).
    pub(crate) fn projected_kept(&self, new: usize, kept: super::kept::Kept) -> Option<usize> {
        match &self.kind {
            Kind::Collect(c) => Some(c.projected_kept(new, kept)),
            Kind::Mode(m) => Some(m.projected_kept(new, kept)),
            Kind::ListAgg(l) => Some(l.projected_kept(new, kept)),
            _ => None,
        }
    }

    /// Whether a partition's own rows bound its growth already (the sketches and the collected values).
    pub(crate) fn projects_by_partition(&self) -> bool {
        matches!(
            self.kind,
            Kind::HllSketch(_)
                | Kind::ThetaSketch(_)
                | Kind::KllSketch(_)
                | Kind::ApproxTopK(_)
                | Kind::TupleSketch(_)
                | Kind::Collect(_)
                | Kind::Mode(_)
                | Kind::ListAgg(_)
        )
    }

    /// [`size`](Self::size) after [`resize`](Self::resize) to `new` more
    /// groups and an update with `input` (string values it may keep).
    /// `col(n)` is the `n`-th column the update reads (raw or state): the
    /// values, then the ordering keys of `max_by`/`min_by`/`listagg`;
    /// `states` says they hold partial states, not raw values.
    pub(crate) fn projected<'a>(
        &self,
        new: usize,
        col: &dyn Fn(usize) -> Option<&'a ArrayRef>,
        states: bool,
    ) -> usize {
        let (arg, key) = (col(0), col(1));
        // The collect, vector, mode and listagg accumulators account
        // their variable-width growth themselves (see `collect`, `mode`
        // and `listagg`).
        if let Kind::Collect(c) = &self.kind {
            return c.projected(new, arg, states);
        }
        if let Kind::Vector(v) = &self.kind {
            return v.projected(new, arg);
        }
        if let Kind::Mode(m) = &self.kind {
            return m.projected(new, arg, states);
        }
        if let Kind::ListAgg(l) = &self.kind {
            return l.projected(new, col, states);
        }
        // A UDF's growth is unknown until it folds: its last fold's.
        // (The row tables count the difference an argument makes.)
        if let Kind::Udf(u) = &self.kind {
            return if arg.is_some() {
                u.projected()
            } else {
                u.size()
            };
        }
        let vecs: usize = self
            .vecs()
            .iter()
            .map(|&(len, cap, e)| {
                let need = len.saturating_add(new);
                let c = if need <= cap {
                    cap
                } else {
                    need.max(cap * 2).max(if e == 1 { 8 } else { 4 })
                };
                c * e
            })
            .sum();
        let heap = match &self.kind {
            Kind::MinMax {
                values: Values::Bytes(_),
                heap,
                ..
            }
            | Kind::Pick {
                values: Values::Bytes(_),
                heap,
                ..
            }
            | Kind::MinMaxStruct { heap, .. } => heap + arg.map_or(0, value_bytes),
            // Each kept nested value is an array of its own: its buffers'
            // lengths, their allocation floor (`nested_buffer_floor`) and the
            // array objects (`nested_overhead`) per row at most.
            Kind::PickNested { heap, .. } => {
                heap + arg.map_or(0, |a| {
                    value_bytes(a) + nested_buffer_floor(a) + nested_overhead(a)
                })
            }
            Kind::By {
                values, keys, heap, ..
            } => {
                let bytes = |v: &Values, a: Option<&ArrayRef>| match v {
                    Values::Bytes(_) => a.map_or(0, value_bytes),
                    // Each winner is an owned one-row array (`Values::put`): its own buffers, each
                    // rounded up to Arrow's 64-byte allocation, beside its share of the values. A
                    // batch replaces at most one value per row (CodeRabbit on #1128).
                    Values::Nested(_) => a.map_or(0, |a| {
                        value_bytes(a).saturating_add(
                            a.len()
                                .saturating_mul(helpers::one_row_overhead(a.data_type())),
                        )
                    }),
                    _ => 0,
                };
                heap + bytes(values, arg) + bytes(keys, key)
            }
            Kind::ByNested { keys, heap, .. } => {
                let key_bytes = match keys {
                    Values::Bytes(_) => key.map_or(0, value_bytes),
                    _ => 0,
                };
                heap + arg.map_or(0, |a| {
                    value_bytes(a) + nested_buffer_floor(a) + nested_overhead(a)
                }) + key_bytes
            }
            Kind::MinMax { heap, .. } | Kind::Pick { heap, .. } => *heap,
            Kind::Exact(e) => e.projected(new, arg.map_or(0, arrow_array::Array::len)),
            Kind::Approx(g) => g.projected(new, arg.map_or(0, arrow_array::Array::len)),
            Kind::Hll(h) => h.projected(new),
            Kind::Hist(h) => h.projected(new, arg),
            Kind::Bitmap(b) => b.projected(new),
            Kind::CountMin(c) => c.projected(new),
            Kind::HllSketch(h) => h.projected(new, arg.map_or(0, arrow_array::Array::len), states),
            Kind::TupleSketch(h) => {
                // Raw rows carry no sketches: `state_bytes` is then the largest key array, which the fold copies
                // into one buffer while it hashes (zero for a scalar key), as the row table projects it.
                let takes = states || h.takes_sketches();
                let state_bytes = arg.map_or(0, |c| {
                    if takes {
                        super::theta_sketch::sketch_bytes(c.as_ref())
                    } else {
                        super::theta_sketch::largest_array_bytes(c.as_ref())
                    }
                });
                let largest = if takes && state_bytes > 0 {
                    arg.map_or(0, |c| super::theta_sketch::largest_sketch_bytes(c.as_ref()))
                } else {
                    0
                };
                h.projected(
                    new,
                    arg.map_or(0, arrow_array::Array::len),
                    states,
                    state_bytes,
                    largest,
                )
            }
            Kind::ApproxTopK(h) => {
                let state_bytes = if states || h.takes_sketches() {
                    arg.map_or(0, |c| super::theta_sketch::sketch_bytes(c.as_ref()))
                } else {
                    0
                };
                let largest = if state_bytes > 0 {
                    arg.map_or(0, |c| h.largest_decoded(c, states))
                } else {
                    0
                };
                h.projected(
                    new,
                    arg.map_or(0, arrow_array::Array::len),
                    states,
                    state_bytes,
                    largest,
                )
            }
            Kind::KllSketch(h) => {
                let state_bytes = if states || h.takes_sketches() {
                    arg.map_or(0, |c| super::theta_sketch::sketch_bytes(c.as_ref()))
                } else {
                    0
                };
                let largest = if state_bytes > 0 {
                    arg.map_or(0, |c| super::theta_sketch::largest_sketch_bytes(c.as_ref()))
                } else {
                    0
                };
                h.projected(
                    new,
                    arg.map_or(0, arrow_array::Array::len),
                    states,
                    state_bytes,
                    largest,
                )
            }
            Kind::ThetaSketch(h) => {
                // Raw rows: the largest key array, as for the Tuple sketch above.
                let state_bytes = arg.map_or(0, |c| {
                    if states || h.takes_sketches() {
                        super::theta_sketch::sketch_bytes(c.as_ref())
                    } else {
                        super::theta_sketch::largest_array_bytes(c.as_ref())
                    }
                });
                h.projected(
                    new,
                    arg.map_or(0, arrow_array::Array::len),
                    states,
                    state_bytes,
                )
            }
            _ => 0,
        };
        vecs + heap + self.retired_bytes()
    }

    /// Sizes the state to `n` groups: new ones are empty; a window drops its snapshot groups this way.
    pub(crate) fn resize(&mut self, n: usize) {
        match &mut self.kind {
            Kind::Count(c) => c.resize(n, 0),
            Kind::SumInt { sum, seen } => {
                sum.resize(n, 0);
                seen.resize(n, false);
            }
            Kind::SumFloat { sum, seen } => {
                sum.resize(n, 0.0);
                seen.resize(n, false);
            }
            Kind::SumDec { sum, state } => {
                sum.resize(n, 0);
                state.resize(n, 0);
            }
            Kind::AvgFloat { sum, count } => {
                sum.resize(n, 0.0);
                count.resize(n, 0);
            }
            Kind::AvgDec {
                sum,
                count,
                overflow,
            } => {
                sum.resize(n, 0);
                count.resize(n, 0);
                overflow.resize(n, false);
            }
            Kind::MinMax { values, set, .. } | Kind::Bit { values, set, .. } => {
                set.resize(n, false);
                values.resize(n);
            }
            Kind::MinMaxStruct {
                values,
                bytes,
                set,
                heap,
                retired,
                ..
            } => {
                rows::resize(values, bytes, heap, retired, n);
                set.resize(n, false);
            }
            Kind::Pick {
                values, set, null, ..
            } => {
                set.resize(n, false);
                null.resize(n, false);
                values.resize(n);
            }
            Kind::PickNested {
                values,
                bytes,
                set,
                null,
                heap,
                retired,
                ..
            } => {
                rows::resize(values, bytes, heap, retired, n);
                set.resize(n, false);
                null.resize(n, false);
            }
            Kind::Moments(m) => m.resize(n),
            Kind::Collect(c) => c.resize(n),
            Kind::Vector(v) => v.resize(n),
            Kind::TrySumInt { sum, state } => {
                sum.resize(n, 0);
                state.resize(n, 0);
            }
            Kind::SumInterval {
                sum, count, over, ..
            } => {
                sum.resize(n, 0);
                count.resize(n, 0);
                over.resize(n, false);
            }
            Kind::Mode(m) => m.resize(n),
            Kind::ListAgg(l) => l.resize(n),
            Kind::Exact(e) => e.resize(n),
            Kind::Approx(g) => g.resize(n),
            Kind::Hll(h) => h.resize(n),
            Kind::Hist(h) => h.resize(n),
            Kind::Bitmap(b) => b.resize(n),
            Kind::CountMin(c) => c.resize(n),
            Kind::HllSketch(h) => h.resize(n),
            Kind::ThetaSketch(h) => h.resize(n),
            Kind::KllSketch(h) => h.resize(n),
            Kind::ApproxTopK(h) => h.resize(n),
            Kind::TupleSketch(h) => h.resize(n),
            Kind::Udf(u) => u.resize(n),
            Kind::By {
                values,
                keys,
                set,
                null,
                ..
            } => {
                set.resize(n, false);
                null.resize(n, false);
                values.resize(n);
                keys.resize(n);
            }
            Kind::ByNested {
                values,
                bytes,
                keys,
                set,
                null,
                heap,
                retired,
                ..
            } => {
                rows::resize(values, bytes, heap, retired, n);
                set.resize(n, false);
                null.resize(n, false);
                keys.resize(n);
            }
        }
    }

    /// Reserves room for `new` more groups (as [`projected`](Self::projected)).
    pub(crate) fn reserve(&mut self, new: usize) {
        match &mut self.kind {
            Kind::Count(c) => c.reserve(new),
            Kind::SumInt { sum, seen } => {
                sum.reserve(new);
                seen.reserve(new);
            }
            Kind::SumFloat { sum, seen } => {
                sum.reserve(new);
                seen.reserve(new);
            }
            Kind::SumDec { sum, state } => {
                sum.reserve(new);
                state.reserve(new);
            }
            Kind::AvgFloat { sum, count } => {
                sum.reserve(new);
                count.reserve(new);
            }
            Kind::AvgDec {
                sum,
                count,
                overflow,
            } => {
                sum.reserve(new);
                count.reserve(new);
                overflow.reserve(new);
            }
            Kind::MinMax { values, set, .. } | Kind::Bit { values, set, .. } => {
                set.reserve(new);
                values.reserve(new);
            }
            Kind::MinMaxStruct {
                values, bytes, set, ..
            } => {
                values.reserve(new);
                bytes.reserve(new);
                set.reserve(new);
            }
            Kind::Pick {
                values, set, null, ..
            } => {
                set.reserve(new);
                null.reserve(new);
                values.reserve(new);
            }
            Kind::PickNested {
                values,
                bytes,
                set,
                null,
                ..
            } => {
                values.reserve(new);
                bytes.reserve(new);
                set.reserve(new);
                null.reserve(new);
            }
            Kind::Moments(m) => m.reserve(new),
            Kind::Collect(c) => c.reserve(new),
            Kind::Vector(v) => v.reserve(new),
            Kind::TrySumInt { sum, state } => {
                sum.reserve(new);
                state.reserve(new);
            }
            Kind::SumInterval {
                sum, count, over, ..
            } => {
                sum.reserve(new);
                count.reserve(new);
                over.reserve(new);
            }
            Kind::Mode(m) => m.reserve(new),
            Kind::ListAgg(l) => l.reserve(new),
            Kind::Exact(e) => e.reserve(new),
            Kind::Approx(g) => g.reserve(new),
            Kind::Hll(h) => h.reserve(new),
            Kind::Hist(h) => h.reserve(new),
            Kind::Bitmap(b) => b.reserve(new),
            Kind::CountMin(c) => c.reserve(new),
            Kind::HllSketch(h) => h.reserve(new),
            Kind::ThetaSketch(h) => h.reserve(new),
            Kind::KllSketch(h) => h.reserve(new),
            Kind::ApproxTopK(h) => h.reserve(new),
            Kind::TupleSketch(h) => h.reserve(new),
            Kind::Udf(_) => {}
            Kind::By {
                values,
                keys,
                set,
                null,
                ..
            } => {
                set.reserve(new);
                null.reserve(new);
                values.reserve(new);
                keys.reserve(new);
            }
            Kind::ByNested {
                values,
                bytes,
                keys,
                set,
                null,
                ..
            } => {
                values.reserve(new);
                bytes.reserve(new);
                set.reserve(new);
                null.reserve(new);
                keys.reserve(new);
            }
        }
    }

    /// Folds rows of `cols` into `groups` (one group id per row): raw
    /// arguments, or partial states, per the aggregate's input. Raw
    /// updates skip the rows the mask column drops; merges never see one
    /// (partial states hold the rows their mask passed).
    pub(crate) fn update(&mut self, groups: &[u32], cols: &[ArrayRef], w: &Weights) -> Result<()> {
        let args: Vec<&ArrayRef> = self
            .expr
            .args
            .iter()
            .map(|&i| arg(cols, i))
            .collect::<Result<_>>()?;
        let state = self.expr.input == AggInput::State;
        let mask = if state { None } else { self.mask(cols)? };
        self.fold(groups, &args, state, w, None, mask)
    }

    /// The boolean mask column of a raw update, if the aggregate has one.
    fn mask<'a>(&self, cols: &'a [ArrayRef]) -> Result<Option<&'a BooleanArray>> {
        let Some(m) = self.expr.mask else {
            return Ok(None);
        };
        let col = cols
            .get(m)
            .ok_or_else(|| internal(format!("mask column {m} out of range")))?;
        col.as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| internal(format!("mask column {m} is not boolean")))
            .map(Some)
    }

    /// [`update`](Self::update) over raw arguments, keeping the state after
    /// chosen rows: after row `i` is folded, if `run.snapshots[i]` is a
    /// group, `run.parts[i]`'s state is copied into it. A window's running
    /// frame takes the state after each row or peer group this way: one
    /// pass over the rows, folded one by one and in order as Spark's frames
    /// fold them, with the argument columns, validity and conversions read
    /// once.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for the aggregates a window evaluates elsewhere
    /// (decimal `sum`/`avg`, string `min`/`max`/`first`/`last`), partial
    /// states, or slices of other lengths than the rows.
    pub(crate) fn update_running(
        &mut self,
        groups: &[u32],
        cols: &[ArrayRef],
        run: &Running<'_>,
    ) -> Result<()> {
        if run.parts.len() != groups.len() || run.snapshots.len() != groups.len() {
            return Err(internal(
                "a running fold over slices of different lengths".to_owned(),
            ));
        }
        let args: Vec<&ArrayRef> = self
            .expr
            .args
            .iter()
            .map(|&i| arg(cols, i))
            .collect::<Result<_>>()?;
        if self.expr.input == AggInput::State {
            return Err(internal("a running fold over partial states".to_owned()));
        }
        if matches!(self.kind, Kind::Exact(_)) {
            return self.update_running_exact(groups, cols, run);
        }
        self.fold(groups, &args, false, &Weights::Const(1), Some(run), None)
    }

    /// The flags of an exact percentile call: its percentages, `reverse`,
    /// whether it interpolates (`cont`), the legacy discrete rule and whether
    /// it returns an array.
    fn exact_params(&self) -> Result<(Vec<f64>, bool, bool, bool, bool)> {
        use AggregateFunction as F;
        match &self.expr.function {
            F::Percentile {
                percentages,
                array,
                reverse,
            } => Ok((percentages.clone(), *reverse, true, false, *array)),
            F::PercentileDisc {
                percentages,
                array,
                reverse,
                legacy,
            } => Ok((percentages.clone(), *reverse, false, *legacy, *array)),
            _ => Err(internal(
                "an exact percentile over another aggregate".to_owned(),
            )),
        }
    }

    /// [`update_running`](Self::update_running) for the exact percentiles,
    /// whose state is a value map: the rows are folded in runs ending at a
    /// snapshot row. A window evaluates them
    /// over a whole partition or a running frame (`percentile` accepts an
    /// ordered window); a snapshot freezes the answer at its row instead of
    /// copying the value map.
    fn update_running_exact(
        &mut self,
        groups: &[u32],
        cols: &[ArrayRef],
        run: &Running<'_>,
    ) -> Result<()> {
        let mut lo = 0;
        while lo < groups.len() {
            let hi = (lo..groups.len())
                .find(|&i| run.snapshots[i] != Running::NONE)
                .map_or(groups.len(), |i| i + 1);
            let part: Vec<ArrayRef> = cols.iter().map(|c| c.slice(lo, hi - lo)).collect();
            let args: Vec<&ArrayRef> = self
                .expr
                .args
                .iter()
                .map(|&i| arg(&part, i))
                .collect::<Result<_>>()?;
            self.fold(
                &groups[lo..hi],
                &args,
                false,
                &Weights::Const(1),
                None,
                None,
            )?;
            let last = hi - 1;
            if run.snapshots[last] != Running::NONE {
                let (percentages, reverse, cont, legacy, _) = self.exact_params()?;
                if let Kind::Exact(acc) = &mut self.kind {
                    acc.freeze(
                        run.parts[last] as usize,
                        run.snapshots[last] as usize,
                        &percentages,
                        reverse,
                        cont,
                        legacy,
                    );
                }
            }
            lo = hi;
        }
        Ok(())
    }

    /// Merges partial states (`states`: this aggregate's state columns).
    /// A mask never reaches a merge: it filtered the rows the states hold.
    pub(crate) fn merge(&mut self, groups: &[u32], states: &[ArrayRef]) -> Result<()> {
        let args: Vec<&ArrayRef> = states.iter().collect();
        self.fold(groups, &args, true, &Weights::Const(1), None, None)
    }

    /// The raw argument columns' indices.
    pub(crate) fn args(&self) -> &[usize] {
        &self.expr.args
    }

    /// Number of state columns.
    pub(crate) fn state_len(&self) -> usize {
        match self.kind {
            Kind::Count(_)
            | Kind::SumInt { .. }
            | Kind::SumFloat { .. }
            | Kind::MinMax { .. }
            | Kind::Bit { .. }
            | Kind::MinMaxStruct { .. }
            | Kind::Collect(_)
            | Kind::Approx(_)
            | Kind::Hist(_)
            | Kind::Hll(_)
            | Kind::Bitmap(_)
            | Kind::CountMin(_)
            | Kind::HllSketch(_)
            | Kind::ThetaSketch(_)
            | Kind::KllSketch(_)
            | Kind::ApproxTopK(_)
            | Kind::TupleSketch(_) => 1,
            Kind::TrySumInt { .. }
            | Kind::SumInterval { .. }
            | Kind::SumDec { .. }
            | Kind::AvgFloat { .. }
            | Kind::AvgDec { .. }
            | Kind::Pick { .. }
            | Kind::PickNested { .. }
            | Kind::By { .. }
            | Kind::ByNested { .. }
            | Kind::Vector(_)
            | Kind::Mode(_)
            | Kind::Exact(_) => 2,
            Kind::ListAgg(_) => self.expr.listagg_types().map_or(1, |(_, k)| k.len() + 1),
            Kind::Moments(ref m) => m.width(),
            Kind::Udf(ref u) => u.state_len(),
        }
    }
}

/// The bound bytes of one batch of partial states ([`state_prefix`]): a batch of large sketches is cut well before
/// the 2 GiB a `binary` column's 32-bit offsets hold, and before its unreserved bytes outgrow the merge's headroom.
/// A batch of count-min sketches is cut at [`COPY_BATCH_BYTES`].
pub(crate) const STATE_BATCH_BYTES: usize = 64 << 20;

/// The bound bytes of one batch of count-min sketches: every copy of them is reserved ([`copy_bound`]), so a batch is
/// small enough for the spill-scratch floor of a full pool (512 KiB by default) to fund several at once.
pub(crate) const COPY_BATCH_BYTES: usize = 128 << 10;

/// Whether `accs` hold a count-min sketch, whose copies are reserved one batch at a time.
fn reserves_copies(accs: &[Accumulator]) -> bool {
    accs.iter().any(|a| matches!(a.kind, Kind::CountMin(_)))
}

/// Where [`state_prefix`] cuts a batch of the states of `accs`.
pub(crate) fn batch_cap(accs: &[Accumulator]) -> usize {
    if reserves_copies(accs) {
        COPY_BATCH_BYTES
    } else {
        STATE_BATCH_BYTES
    }
}

/// The most [`copy_bound`] gives for one batch cut at [`batch_cap`]: one sketch, or several small ones.
pub(crate) fn copy_headroom(accs: &[Accumulator]) -> usize {
    if !reserves_copies(accs) {
        return 0;
    }
    accs.iter()
        .map(|a| a.state_bound(0))
        .fold(0, usize::saturating_add)
        .max(COPY_BATCH_BYTES)
}

/// The bytes that writing groups `ids` takes beyond what `accs` hold ([`Accumulator::output_bound`]), summed. A batch
/// cut by [`state_prefix`] passes [`COPY_BATCH_BYTES`] only as one group larger than that alone.
pub(crate) fn copy_bound(accs: &[Accumulator], ids: impl Iterator<Item = u32>) -> usize {
    if !reserves_copies(accs) {
        return 0;
    }
    ids.map(|g| {
        accs.iter()
            .map(|a| a.output_bound(g))
            .fold(0, usize::saturating_add)
    })
    .fold(0, usize::saturating_add)
}

/// Whether `accs` hold a state that one group can make large ([`Accumulator::state_bound`] is above 0).
pub(crate) fn holds_large_states(accs: &[Accumulator]) -> bool {
    accs.iter().any(|a| {
        matches!(
            a.kind,
            Kind::ThetaSketch(_)
                | Kind::CountMin(_)
                | Kind::KllSketch(_)
                | Kind::ApproxTopK(_)
                | Kind::TupleSketch(_)
        )
    })
}

/// How many of `ids`, from the front, join a batch of partial states that already holds `used` bound bytes
/// ([`Accumulator::state_bound`] summed over `accs`) and stays within `cap`; at least one when the batch is empty.
/// Adds the bytes of those taken to `used`. Without an accumulator of large states every id is taken.
pub(crate) fn state_prefix(
    accs: &[Accumulator],
    ids: &[u32],
    used: &mut usize,
    cap: usize,
) -> usize {
    if !holds_large_states(accs) {
        return ids.len();
    }
    for (n, &g) in ids.iter().enumerate() {
        let bytes = accs
            .iter()
            .map(|a| a.state_bound(g))
            .fold(0, usize::saturating_add);
        let next = used.saturating_add(bytes);
        if next > cap && *used > 0 {
            return n;
        }
        *used = next;
    }
    ids.len()
}

mod small_fold;

mod dense;

/// The dense folds against the per-row loop.
#[cfg(test)]
#[cfg(not(loom))]
mod dense_tests;

#[cfg(test)]
#[cfg(not(loom))]
mod differential;
pub(crate) mod paired;

/// The per-batch proofs (design P2-T160) against the per-row path.
#[cfg(test)]
#[cfg(not(loom))]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only golden-file read; never runs on a compute worker"
)]
mod proof_tests;

#[cfg(test)]
#[cfg(not(loom))]
mod tests;

/// The batch fold of a struct `MIN`/`MAX` against feeding the same rows one
/// at a time (the row-at-a-time fold the batch path replaces).
#[cfg(test)]
#[cfg(not(loom))]
mod struct_extremum_tests;

mod results;
mod rows;
use results::*;
pub(crate) use results::{decimal_unscaled_in, narrow};

mod output;

mod fold;

mod helpers;
pub(crate) use helpers::*;
mod by_key;
