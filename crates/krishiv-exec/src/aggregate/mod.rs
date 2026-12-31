// SPDX-License-Identifier: Apache-2.0
//! Hash aggregation (ADR 0011): `count`, `sum`, `avg`, `min`, `max`,
//! `first`, `last`, `any_value`, `max_by`, `min_by`, the moment and
//! regression aggregates (`stddev`, `variance`, `skewness`, `kurtosis`,
//! `covar_*`, `corr`, `regr_*`), `bit_and`/`bit_or`/`bit_xor`, `mode`,
//! `listagg`/`string_agg` and `try_sum`/`try_avg` with Spark 4.2 result
//! types, in two phases, with spill and `DISTINCT`. `count_if` and the
//! boolean aggregates are `count` and `min`/`max` over a rewritten
//! argument (the physical planner).
//!
//! # Operators
//! - [`HashAggregate`] is a pipeline breaker. Each driver aggregates into
//!   its own table (thread-local pre-aggregation); `combine` hands the
//!   tables to the global state and `finalize` merges them. Under memory
//!   pressure a driver spills its table as one *run*: its groups, as
//!   partial states, split into 8 to 64 files by hash (by the
//!   parallelism and the memory limit, `hash::capped_level0_bits`). `finalize` then merges partition by partition (a
//!   partition that still does not fit is split again by the next hash bits),
//!   and answers spill requests through [`Sink::spill_global`](crate::Sink::spill_global).
//! - [`PartialAggregate`] is the streaming first phase (before an exchange):
//!   it emits partial states, flushes its table when it is full instead of
//!   spilling, and switches to pass-through (one state row per input row)
//!   when it does not reduce its input (see [`BypassPolicy`]).
//!
//! # Row-layout tables (`krishiv.exec.agg.rowLayout`, on by default)
//! With the setting on and every grouping key of a type with a row
//! encoding (integers, decimals, dates, timestamps, floats, booleans,
//! strings and binaries), [`HashAggregate`] keeps its keys as rows in radix
//! partitions of a seedless row hash (P2-T159, `rowtable`): strings of up
//! to 12 bytes inline in the row, longer ones in their partition's heap.
//! Each driver's table has a fixed-capacity index that is cleared when
//! full (a group seen again becomes a partial duplicate), or skips lookups
//! when its input is nearly unique; `finalize` merges each range of
//! partitions from every driver in its own task, in parallel, sized from
//! per-partition sketches. Accumulators, spill files and the disk phase are
//! the same as the columnar path's, so results are the same; deterministic
//! mode never clears an index. Dictionary and nested keys, global
//! aggregates and [`PartialAggregate`] keep the columnar tables.
//!
//! # Plans
//! An [`AggregateSpec`] lists the grouping columns and the aggregates. Each
//! aggregate reads raw input columns ([`AggInput::Raw`]) or the partial
//! states of a previous phase ([`AggInput::State`]); the node emits final
//! values or partial states ([`AggregateOutput`]). Output columns are the
//! keys, then one column per aggregate (final) or its state columns
//! (partial, see [`AggregateExpr::state_fields`]). A global aggregate (no
//! grouping columns) returns one row on empty input; a grouped one returns
//! none.
//!
//! `DISTINCT` aggregates and `UNION` (distinct) reuse the same operator:
//! [`distinct_plan`] groups by the keys and the distinct arguments first, then
//! aggregates the distinct values; [`union_distinct`] is a grouping on every
//! column with no aggregates.
//!
//! # Weights
//! Rows carry Z-set weights ([`Weights`](krishiv_types::batch::Weights)):
//! `count` adds the weight, `sum` adds `value × weight`, `avg` divides the
//! weighted sum by the weighted count. `min`/`max`, `first`, `last`,
//! `any_value`, `max_by`, `min_by`, the moment aggregates and `sum`/`avg` of an
//! interval need
//! retractions to be maintained incrementally (P4 IVM), so they and
//! `DISTINCT` reject any weight other than 1 with
//! `KRISHIV_UNSUPPORTED_FEATURE`. Output rows have weight 1; a group exists
//! once it received a row.

mod accumulator;
mod approx_top_k;
mod bitmap;
mod chained;
mod chunks;
mod collect;
mod count_min;
mod distinct;
mod estimate;
mod finalize;
mod histogram;
mod hll;
mod hll_sketch;
mod kept;
pub mod keyed_state;
mod kll_sketch;
mod listagg;
mod merge_index;
mod mode;
mod moments;
mod node;
mod observe;
mod one_phase;
mod output_filter;
mod partial;
mod quantile;
mod rowtable;
mod sink;
mod table;
pub(crate) use estimate::{AggregateInput, aggregate_estimate};
/// `maxItemsTracked`'s limit, and the size of an `approx_top_k_combine` without one.
pub use krishiv_functions::registry::approx_top_k::{
    MAX_ITEMS_TRACKED_LIMIT, VOID_MAX_ITEMS_TRACKED,
};
pub use krishiv_functions::sketch::kll::KllType;
pub use krishiv_functions::sketch::tuple::Mode as TupleMode;
mod theta_sketch;
mod tuple_sketch;
mod udf;

#[cfg(test)]
mod merge_order_tests;
#[cfg(test)]
mod slice_tests;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit};
use krishiv_common::error::{
    ArithmeticOverflow, IntervalArithmeticOverflowWithSuggestion, KrishivError,
    KrishivUnsupportedFeature, NumericValueOutOfRangeWithSuggestion,
};
use krishiv_memory::SpillScope;

#[cfg(all(test, not(loom)))]
pub(crate) use accumulator::plain;
pub(crate) use accumulator::{
    Accumulator, Running, avg_decimal_wide, interval_mean, wide_sum_value,
};
pub(crate) use collect::{collect_set_supported, kept_bytes};
pub(crate) use finalize::{FinalizeCall, FinalizeItem, FinalizeProject};
pub(crate) use hll::precision_for;
pub(crate) use kept::Kept;
pub use mode::BuiltValue;
pub(crate) use mode::{RUNNING_BYTES, running_row_bytes};
pub use moments::MomentRules;
pub(crate) use moments::arity;
pub(crate) use node::distinct_count_at_merge;
pub(crate) use node::distinct_plan_keeping;
pub use node::{AggregateNode, PartialNode, distinct_plan, distinct_plan_with, union_distinct};
pub(crate) use observe::{CollectMetrics, Finalizer};
pub(crate) use output_filter::{OutputBound, OutputFilter};
pub use partial::{BypassPolicy, PartialAggregate};

pub(crate) use quantile::decimal_to_double;
pub(crate) use sink::SortedRuns;
#[cfg(test)]
use sink::row_merge_running;
pub use sink::{AggregateMetrics, HashAggregate};
pub use udf::UdafEnv;
pub(crate) use udf::{accumulator_of, check_udaf, plan_udaf_state};

use crate::error::{Result, internal};

/// Whether `f` is a moment aggregate (`stddev`, `variance`, `skewness`,
/// `kurtosis`, `covar_*`, `corr`, `regr_*`) or `product`: it reads its arguments as doubles, and
/// the window planner refuses it.
pub fn is_moment(f: &AggregateFunction) -> bool {
    moments::buffer(f).is_some()
}

/// An aggregate function.
#[derive(Clone, Debug, PartialEq)]
pub enum AggregateFunction {
    /// `count(*)` (no arguments) or `count(a, …)`: rows whose arguments are
    /// all non-NULL. `bigint`, never NULL.
    Count,
    /// `sum(x)`: `bigint` for integral input, `double` for floating point,
    /// `decimal(min(38, p + 10), s)` for `decimal(p, s)`.
    Sum,
    /// `avg(x)`: `double`, or `decimal(min(38, p + 4), min(38, s + 4))` for
    /// `decimal(p, s)`.
    Avg,
    /// `min(x)`: the input type (Spark ordering: NaN is largest, `-0.0 = 0.0`,
    /// strings by UTF-8 bytes).
    Min,
    /// `max(x)`, as `min`.
    Max,
    /// `first(x)`: the first row's value of the group in input order (a
    /// NULL counts unless `ignore_nulls`); NULL for no value. The input type.
    First {
        /// `first(x, true)` / `IGNORE NULLS`: the first non-NULL value.
        ignore_nulls: bool,
    },
    /// `last(x)`, as `first` for the last row.
    Last {
        /// `last(x, true)` / `IGNORE NULLS`: the last non-NULL value.
        ignore_nulls: bool,
    },
    /// `stddev(x)` / `std` / `stddev_samp`: `double`; NULL for no rows, and
    /// for one row unless `moments.legacy_nan` (then NaN). Rows with a NULL
    /// are skipped. Likewise for the moment aggregates below.
    StddevSamp,
    /// `stddev_pop(x)`: `double`; NULL for no rows.
    StddevPop,
    /// `variance(x)` / `var_samp`, as `StddevSamp` without the root.
    VarSamp,
    /// `var_pop(x)`, as `StddevPop` without the root.
    VarPop,
    /// `skewness(x)`: `double`; NULL for no rows, and for no variance
    /// unless `moments.legacy_nan` (then NaN).
    Skewness,
    /// `kurtosis(x)`, as `Skewness`.
    Kurtosis,
    /// `product(x)`, of the DataFrame API only (Spark registers no SQL name): the `double` product of the
    /// non-NULL values, NULL without one.
    Product,
    /// `corr(x, y)`: Pearson correlation, `double`; both arguments are read
    /// as `double` and a row with a NULL in either is skipped. NULL for no
    /// rows, and for one row unless `moments.legacy_nan` (then NaN). Over
    /// several rows of which one argument is constant it is
    /// `DIVIDE_BY_ZERO` with `ansi` and NULL without, whatever
    /// `moments.legacy_nan` says. From Spark 4.3 (SPARK-58213) an exactly zero
    /// sum of squares is NULL under `ansi` too.
    Corr,
    /// `covar_samp(x, y)`: as `Corr` for its arguments and its single-row
    /// rule.
    CovarSamp,
    /// `covar_pop(x, y)`: as `Corr` for its arguments; NULL for no rows.
    CovarPop,
    /// `any_value(x)`: some row's value of the group; here the first row's,
    /// as `first` (a legal choice); NULL for no value. The input type.
    /// In-order merges keep the first row in input order; a `DISTINCT`
    /// first phase groups in hash order.
    AnyValue {
        /// `any_value(x, true)` / `IGNORE NULLS`: the first non-NULL value.
        ignore_nulls: bool,
    },
    /// `max_by(x, y)`: `x` of the row with the largest non-NULL `y` (Spark
    /// ordering), the first such row on a tie for in-order merges; rows
    /// with a NULL `y` are ignored and a NULL `x` is a result. NULL for no
    /// row. The type of `x`. Built with [`AggregateExpr::by`]. A
    /// `DISTINCT` first phase groups in hash order, so a tie there keeps
    /// the first row in hash order, not in input order.
    MaxBy,
    /// `min_by(x, y)`, as `max_by` for the smallest `y` (same tie caveat).
    MinBy,
    /// `max(x)` of a collated string, as `max_by(x, key)`, keeping the first of equal keys
    /// (Spark's `Max` keeps its buffer on a tie, where `max_by` takes the new row).
    MaxByKeyFirst,
    /// `min(x)` of a collated string; see [`Self::MaxByKeyFirst`].
    MinByKeyFirst,
    /// `collect_list(x)` (and `array_agg`, which the analyzer resolves as
    /// `collect_list` for Spark's display name): the non-NULL values in
    /// input order within a partition, partitions merged in partition-index
    /// order; `[]` for no values, never NULL.
    CollectList,
    /// `collect_set(x)`: the distinct non-NULL values in first-seen order;
    /// `[]` for no values, never NULL. Element identity is the grouping
    /// key encoding (`crate::hash::KeyEncoder`), which treats NaN as equal
    /// to NaN and `-0.0` as equal to `0.0` as grouping keys do (not yet
    /// checked against a Spark golden).
    CollectSet,
    /// `vector_sum(x)`: element-wise sums over `ARRAY<FLOAT>` (NULL vectors
    /// skipped); NULL for no non-NULL vector.
    VectorSum,
    /// `vector_avg(x)`: element-wise means over `ARRAY<FLOAT>` (NULL vectors
    /// skipped); NULL for no non-NULL vector.
    VectorAvg,
    /// `bit_and(x)`, `bit_or(x)`, `bit_xor(x)`: the bitwise AND, OR, XOR
    /// of the non-NULL `TINYINT` .. `BIGINT` values; NULL for no
    /// non-NULL value. The input type.
    BitAnd,
    /// `bit_or(x)`, as `bit_and`.
    BitOr,
    /// `bit_xor(x)`, as `bit_and`.
    BitXor,
    /// `regr_count(y, x)`: the number of rows where both are non-NULL.
    /// `bigint`, never NULL. Shares the pair-moment buffer with
    /// [`Corr`](AggregateFunction::Corr) (see `moments`).
    RegrCount,
    /// `regr_avgx(y, x)`: the mean of `x` over non-NULL pairs. `double`.
    RegrAvgx,
    /// `regr_avgy(y, x)`: the mean of `y` over non-NULL pairs. `double`.
    RegrAvgy,
    /// `regr_sxx(y, x)`: the sum of squares of `x` about its mean.
    /// `double`.
    RegrSxx,
    /// `regr_syy(y, x)`: the sum of squares of `y` about its mean.
    /// `double`.
    RegrSyy,
    /// `regr_sxy(y, x)`: the sum of cross-products about the means.
    /// `double`.
    RegrSxy,
    /// `regr_slope(y, x)`: the slope of the regression line; NULL when
    /// `x` does not vary. `double`.
    RegrSlope,
    /// `regr_intercept(y, x)`: the intercept of the regression line.
    /// `double`.
    RegrIntercept,
    /// `regr_r2(y, x)`: the coefficient of determination; NULL when `x`
    /// does not vary, 1 when only `y` does not. `double`.
    RegrR2,
    /// `mode(col)`: the most frequent non-NULL value; ties broken by
    /// Spark's hash-map order. The input type, NULL for no value.
    Mode,
    /// `mode(col)` of a struct or an array that the call itself makes: Spark
    /// hashes it otherwise, so another of the most frequent values can win.
    ModeBuilt {
        /// How it was made.
        value: BuiltValue,
    },
    /// `mode(col, true)` and `mode() WITHIN GROUP (ORDER BY col)` (ASC):
    /// the smallest value among the most frequent.
    ModeMin,
    /// `mode() WITHIN GROUP (ORDER BY col DESC)`: the largest value
    /// among the most frequent.
    ModeMax,
    /// `listagg(expr[, delimiter])` (and `string_agg`): the non-NULL
    /// values joined by `delimiter` (empty when none or NULL was
    /// written), in input order within a partition (partitions merged in
    /// partition-index order) or sorted by the ordering keys. The input
    /// type (`STRING` or `BINARY`), NULL for no value.
    ListAgg {
        /// The delimiter bytes (empty when none or NULL was written).
        delimiter: Vec<u8>,
        /// One per ordering key, in order: descending, nulls first.
        orders: Vec<(bool, bool)>,
    },
    /// `try_sum(x)`: `sum` that gives NULL instead of an overflow error,
    /// ANSI on or off.
    TrySum,
    /// `try_avg(x)`: `avg` that gives NULL instead of an overflow error,
    /// ANSI on or off.
    TryAvg,
    /// `percentile(x, percentage[, frequency])`: the exact percentiles, in
    /// ascending order unless `reverse`. The analyzer folds every percentage
    /// into `percentages` (each in `[0.0, 1.0]`); `frequency` stays a
    /// per-row weight argument (the default `1`). An empty group is NULL.
    Percentile {
        /// The percentages, in order.
        percentages: Vec<f64>,
        /// Whether the percentage was an array (the result is an array).
        array: bool,
        /// Descending order (`ORDER BY ... DESC` of `percentile_cont`).
        reverse: bool,
    },
    /// `percentile_approx(x, percentage[, accuracy])` /
    /// `approx_percentile`: Spark's Greenwald-Khanna `QuantileSummaries`
    /// over the values as doubles, with the analyzer-folded `accuracy`
    /// (default 10000). An empty group is NULL.
    PercentileApprox {
        /// The percentages, in order.
        percentages: Vec<f64>,
        /// Whether the percentage was an array (the result is an array).
        array: bool,
        /// The accuracy (a positive `int`).
        accuracy: i64,
    },
    /// `percentile_disc(percentage) WITHIN GROUP (ORDER BY x)`: the
    /// discrete percentile. The analyzer lowers the ordering key to the
    /// argument and folds the percentage (an array stays an array);
    /// `reverse` is its direction, `legacy` is
    /// `spark.sql.legacy.percentileDiscCalculation`. An empty group is
    /// NULL.
    PercentileDisc {
        /// The percentages, in order.
        percentages: Vec<f64>,
        /// Whether the percentage was an array (the result is an array).
        array: bool,
        /// Descending order.
        reverse: bool,
        /// The legacy calculation (the continuous lower bound).
        legacy: bool,
    },
    /// `approx_count_distinct(x[, relativeSD])`: HyperLogLog++ as Spark's
    /// `HyperLogLogPlusPlusHelper`, with the analyzer-folded addressing
    /// bits `p` (at least 4). An empty group is 0, never NULL.
    ApproxCountDistinct {
        /// The addressing bits `p`.
        p: u32,
    },
    /// `histogram_numeric(x, nb)`: Spark's `NumericHistogram` of `nb` bins
    /// (the analyzer-folded `nb >= 2`), `array<struct<x, y>>` with `x` of the
    /// input's type. An empty group is NULL.
    HistogramNumeric {
        /// The number of bins.
        nb: i32,
    },
    /// `bitmap_construct_agg(position)`: a 4,096-byte bitmap with bit `p % 8` of byte `p / 8`
    /// set for each non-NULL position `p` (`INVALID_BITMAP_POSITION` outside `0..32768`).
    /// `binary`, 4,096 zero bytes for no value, never NULL. The argument is a `bigint`.
    BitmapConstructAgg,
    /// `bitmap_or_agg(bitmap)`: the OR of the non-NULL bitmaps over the shorter length; as
    /// [`Self::BitmapConstructAgg`] otherwise. The argument is a `binary`.
    BitmapOrAgg,
    /// `bitmap_and_agg(bitmap)` (Spark 4.1): the AND of the non-NULL bitmaps, starting from
    /// 4,096 `0xFF` bytes and zeroing the bytes past a shorter input; 4,096 `0xFF` bytes
    /// for no value, never NULL. The argument is a `binary`.
    BitmapAndAgg,
    /// `hll_sketch_agg(x[, lgConfigK])`: an `HLL_8` sketch (Apache DataSketches) of the non-NULL values of an
    /// `int`, `bigint`, `string` or `binary` (empty strings and binaries skipped); `binary`, never NULL, the
    /// empty sketch for no value. `lg_k` is in `4..=21`.
    HllSketchAgg {
        /// The log-base-2 of the register count.
        lg_k: u8,
    },
    /// `hll_union_agg(sketch[, allowDifferentLgConfigK])`: the union of the non-NULL sketches, at the lgK of
    /// the first; `binary`, never NULL. The argument is a `binary`.
    HllUnionAgg {
        /// Whether sketches of different lgK may be mixed (else `HLL_UNION_DIFFERENT_LG_K`).
        allow_different: bool,
    },
    /// `theta_sketch_agg(x[, lgNomEntries])` (Spark 4.1): a compact, compressed Theta sketch of the non-NULL values of
    /// an `int`, `bigint`, `float`, `double`, `string`, `binary`, `array<int>` or `array<bigint>` (empty strings,
    /// binaries and arrays skipped); `binary`, never NULL, the empty sketch for no value. `lg_nom` is in `4..=26`.
    ThetaSketchAgg {
        /// The log-base-2 of the nominal entry count.
        lg_nom: u8,
    },
    /// `theta_union_agg(sketch[, lgNomEntries])` (Spark 4.1): the union of the non-NULL sketches; `binary`, never NULL.
    ThetaUnionAgg {
        /// The log-base-2 of the union's nominal entry count.
        lg_nom: u8,
    },
    /// `theta_intersection_agg(sketch)` (Spark 4.1): the intersection of the non-NULL sketches; the empty sketch for
    /// no input; `binary`, never NULL.
    ThetaIntersectionAgg,
    /// `count_min_sketch(x, eps, confidence, seed)`: the count-min sketch of the non-NULL values of an integral,
    /// `string` or `binary` column; `binary`, never NULL. `eps` and `confidence` are folded into the sketch's size.
    CountMinSketch {
        /// The rows of counters.
        depth: u32,
        /// The counters a row.
        width: u32,
        /// The seed of the row hashes.
        seed: i32,
    },
    /// `kll_sketch_agg_{bigint,float,double}(x[, k])` (Spark 4.1): a KLL quantile sketch of the non-NULL values;
    /// `binary`, never NULL, the empty sketch for no value. `k` is in `8..=65535` (default 200).
    KllSketchAgg {
        /// The element type of the sketch.
        ty: krishiv_functions::sketch::kll::KllType,
        /// The sketch's `k`.
        k: u16,
    },
    /// `kll_merge_agg_{bigint,float,double}(sketch[, k])` (Spark 4.1): the merge of the non-NULL sketches;
    /// `binary`, never NULL. Without `k` the sketch takes the `k` of the first input (default 200 when empty).
    KllMergeAgg {
        /// The element type of the sketches.
        ty: krishiv_functions::sketch::kll::KllType,
        /// The sketch's `k` when given.
        k: Option<u16>,
    },
    /// `approx_top_k(expr, k, maxItemsTracked)` (Spark 4.1): the `k` most frequent items (NULL counts as an item) with
    /// their estimated counts, `array<struct<item, count: bigint>>`, never NULL. The sizes were checked when planned.
    ApproxTopK {
        /// How many items the result keeps.
        k: i32,
        /// `maxItemsTracked`.
        max: i32,
    },
    /// `approx_top_k_accumulate(expr, maxItemsTracked)` (Spark 4.1): the sketch of the items (NULL included) as
    /// `struct<sketch, maxItemsTracked, itemDataType, itemDataTypeDDL>`, never NULL.
    ApproxTopKAccumulate {
        /// `maxItemsTracked`.
        max: i32,
    },
    /// `approx_top_k_combine(state[, maxItemsTracked])` (Spark 4.1): the merge of the non-NULL sketch states, of the
    /// state type. Without a size every state must carry the first one's size and item type.
    ApproxTopKCombine {
        /// `maxItemsTracked`, if given.
        max: Option<i32>,
    },
    /// `tuple_sketch_agg_{double,integer}(key, summary[, lgNomEntries[, mode]])` (Spark 4.2): a compact Tuple sketch
    /// of the keys, their summaries folded as `mode` says; `binary`, never NULL. A row with a NULL key or summary
    /// is skipped.
    TupleSketchAgg {
        /// `_integer` (an `int` summary), else `_double`.
        integer: bool,
        /// The log-base-2 of the sketch's nominal entry count.
        lg_nom: u8,
        /// How summaries combine.
        mode: krishiv_functions::sketch::tuple::Mode,
    },
    /// `tuple_union_agg_{double,integer}(sketch[, lgNomEntries[, mode]])`: the union of the non-NULL sketches.
    TupleUnionAgg {
        /// `_integer`, else `_double`.
        integer: bool,
        /// The log-base-2 of the union's nominal entry count.
        lg_nom: u8,
        /// How summaries of one key combine.
        mode: krishiv_functions::sketch::tuple::Mode,
    },
    /// `tuple_intersection_agg_{double,integer}(sketch[, mode])`: the intersection of the non-NULL sketches; the
    /// empty sketch for no input.
    TupleIntersectionAgg {
        /// `_integer`, else `_double`.
        integer: bool,
        /// How summaries of one key combine.
        mode: krishiv_functions::sketch::tuple::Mode,
    },
    /// A session aggregate UDF (ADR 0045), by name and version: the worker
    /// runs the implementation its library holds under both, or refuses
    /// the plan with `KRISHIV_UDF_NOT_AVAILABLE`.
    Udf(Box<UdafCall>),
}

/// The call of a session aggregate UDF as plan data: what the analyzer and
/// the planner fixed, so every worker agrees on the columns without the
/// implementation (see [`AggregateFunction::Udf`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UdafCall {
    /// The function name (lower case).
    pub name: String,
    /// The implementation version.
    pub version: u32,
    /// The argument columns after the analyzer's casts, as the UDF reads
    /// them (decimals on `Decimal128`).
    pub args: Vec<Field>,
    /// The Spark types of the arguments, as the analyzer typed them (one per
    /// `args` entry; `NULL` for an untyped `NULL`). The Arrow fields in
    /// `args` carry the same types only as the carrier the UDF reads, which
    /// loses `TIME(p)`, non-default intervals and the like.
    pub arg_types: Vec<krishiv_types::DataType>,
    /// The result type, as the analyzer typed it.
    pub result: krishiv_types::DataType,
    /// Whether the result may be NULL.
    pub nullable: bool,
    /// The partial state's columns as the UDF declares them for these
    /// arguments (names unprefixed, types in the carriers the UDF returns).
    pub state: Vec<Field>,
}

/// Where an aggregate's arguments come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AggInput {
    /// Raw input columns.
    Raw,
    /// The state columns of the same aggregate from a previous phase.
    State,
}

/// What the node emits per aggregate.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AggregateOutput {
    /// Final values.
    Final,
    /// Partial states, for a later phase.
    Partial,
}

/// One aggregate of an [`AggregateSpec`].
#[derive(Clone, Debug, PartialEq)]
pub struct AggregateExpr {
    /// The function.
    pub function: AggregateFunction,
    /// Argument column indices: raw columns, or the state columns in order.
    pub args: Vec<usize>,
    /// Where the arguments come from.
    pub input: AggInput,
    /// The type of the raw argument (`count` ignores it). Fixed by the
    /// planner; state columns derive from it. For `max_by`/`min_by`, a
    /// struct of the value's type then the ordering key's (see
    /// [`AggregateExpr::by`]).
    pub arg_type: DataType,
    /// The output column name.
    pub name: String,
    /// A boolean input column: the aggregate reads only the rows where it
    /// is true (`FILTER (WHERE ...)`); `None` reads all rows. Set only on
    /// raw input: partial states are already filtered, so [`merging`](Self::merging)
    /// clears it. A NULL is not true.
    pub mask: Option<usize>,
    /// The element of an array result of ANSI intervals, as the analyzer typed
    /// it: an Arrow type holds no interval fields, so the field's metadata
    /// carries them ([`with_array_result`](Self::with_array_result)).
    pub element: Option<FieldRef>,
    /// The ANSI mode the call was written under, when it is not the query's: an
    /// aggregate of a stored view made under the other `spark.sql.ansi.enabled`.
    /// `None` takes the node's mode. Every phase carries the same value.
    pub ansi: Option<bool>,
}

impl AggregateExpr {
    /// A raw-input aggregate of column `arg` of type `arg_type`.
    pub fn new(
        function: AggregateFunction,
        arg: usize,
        arg_type: DataType,
        name: impl Into<String>,
    ) -> Self {
        Self {
            function,
            args: vec![arg],
            input: AggInput::Raw,
            arg_type,
            name: name.into(),
            mask: None,
            element: None,
            ansi: None,
        }
    }

    /// `max_by(x, y)` / `min_by(x, y)` of columns `value` and `key`, of
    /// types `value_type` and `key_type`. Both must be types `min`/`max`
    /// take.
    pub fn by(
        function: AggregateFunction,
        (value, key): (usize, usize),
        (value_type, key_type): (DataType, DataType),
        name: impl Into<String>,
    ) -> Self {
        Self {
            function,
            args: vec![value, key],
            input: AggInput::Raw,
            arg_type: DataType::Struct(Fields::from(vec![
                Field::new("value", value_type, true),
                Field::new("key", key_type, true),
            ])),
            name: name.into(),
            mask: None,
            element: None,
            ansi: None,
        }
    }

    /// `listagg(expr[, delimiter])` of column `value` (of type
    /// `value_type`) with ordering-key columns `orders` (of types
    /// `order_types`), of `function` (`ListAgg` with the fused delimiter
    /// and directions). The argument type is the struct of the value's
    /// type then the keys' (as [`by`](Self::by) does for `max_by`).
    pub fn listagg(
        function: AggregateFunction,
        value: usize,
        value_type: DataType,
        orders: Vec<usize>,
        order_types: Vec<DataType>,
        name: impl Into<String>,
    ) -> Self {
        let mut fields = Vec::with_capacity(1 + order_types.len());
        fields.push(Field::new("value", value_type, true));
        for (i, t) in order_types.into_iter().enumerate() {
            fields.push(Field::new(format!("key{i}"), t, true));
        }
        let mut args = Vec::with_capacity(1 + orders.len());
        args.push(value);
        args.extend(orders);
        Self {
            function,
            args,
            input: AggInput::Raw,
            arg_type: DataType::Struct(Fields::from(fields)),
            name: name.into(),
            mask: None,
            element: None,
            ansi: None,
        }
    }

    /// The ANSI mode this call runs in, inside a node of mode `node`.
    pub(crate) fn ansi_in(&self, node: bool) -> bool {
        self.ansi.unwrap_or(node)
    }

    /// The value and ordering-key types of a `listagg`: the struct's
    /// first field, then the rest.
    fn listagg_types(&self) -> Option<(&DataType, Vec<&DataType>)> {
        match &self.arg_type {
            DataType::Struct(f) if !f.is_empty() => {
                let mut keys = Vec::with_capacity(f.len() - 1);
                for field in f.iter().skip(1) {
                    keys.push(field.data_type());
                }
                Some((f[0].data_type(), keys))
            }
            _ => None,
        }
    }

    /// `count(*)`.
    pub fn count_star(name: impl Into<String>) -> Self {
        Self {
            function: AggregateFunction::Count,
            args: Vec::new(),
            input: AggInput::Raw,
            arg_type: DataType::Null,
            name: name.into(),
            mask: None,
            element: None,
            ansi: None,
        }
    }

    /// The same aggregate with the ANSI mode `ansi` of its own (see [`Self::ansi`]).
    #[must_use]
    pub(crate) fn with_ansi(mut self, ansi: Option<bool>) -> Self {
        self.ansi = ansi;
        self
    }

    /// The same aggregate reading its state columns at `first..`. A mask
    /// is not carried: the states were built from the rows it passed, and
    /// the state columns do not hold it.
    pub fn merging(&self, first: usize) -> Self {
        let n = self.state_fields().map_or(0, |f| f.len());
        Self {
            args: (first..first + n).collect(),
            input: AggInput::State,
            mask: None,
            ..self.clone()
        }
    }

    /// This aggregate, answering with the analyzer's element field if its
    /// result `want` is an array of ANSI intervals.
    #[must_use]
    pub fn with_array_result(mut self, want: &DataType) -> Self {
        if let DataType::List(f) = want
            && is_ansi_interval(f.data_type())
        {
            self.element = Some(Arc::clone(f));
        }
        self
    }

    /// The Spark 4.2 result type.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for an argument type the function does
    /// not take here.
    pub fn result_type(&self) -> Result<DataType> {
        Ok(match (self.computed_type()?, &self.element) {
            (DataType::List(_), Some(f)) => DataType::List(Arc::clone(f)),
            (t, _) => t,
        })
    }

    /// The result type from the function and the argument type alone.
    fn computed_type(&self) -> Result<DataType> {
        use AggregateFunction as F;
        let t = &self.arg_type;
        Ok(match (&self.function, t) {
            (F::Count, _) => DataType::Int64,
            (F::Udf(call), _) => call.result.to_arrow(),
            // The Arrow type holds no fields, so `sum` and `avg` agree here;
            // the analyzer gives `avg` the family's default fields.
            (F::Sum | F::TrySum | F::Avg | F::TryAvg, t) if is_ansi_interval(t) => t.clone(),
            (F::Sum | F::TrySum, t) if is_integral(t) => DataType::Int64,
            (F::Sum | F::TrySum | F::Avg | F::TryAvg, DataType::Float32 | DataType::Float64) => {
                DataType::Float64
            }
            (F::Avg | F::TryAvg, t) if is_integral(t) => DataType::Float64,
            // Spark refuses negative decimal scales by default
            // (`spark.sql.legacy.allowNegativeScaleOfDecimal`).
            (F::Sum | F::TrySum, DataType::Decimal64(p, s) | DataType::Decimal128(p, s))
                if *s >= 0 =>
            {
                sum_decimal(t, *p, *s)
            }
            (F::Avg | F::TryAvg, DataType::Decimal64(p, s) | DataType::Decimal128(p, s))
                if *s >= 0 =>
            {
                decimal_on(t, (*p + 4).min(38), s.saturating_add(4).min(38))
            }
            (F::Min | F::Max, t)
                if accumulator::min_max_supported(t)
                    || accumulator::struct_min_max_supported(t) =>
            {
                t.clone()
            }
            (F::First { .. } | F::Last { .. } | F::AnyValue { .. }, t)
                if accumulator::min_max_supported(t) || accumulator::nested_pick_supported(t) =>
            {
                t.clone()
            }
            // `regr_count` reads its arguments as doubles (like the other
            // moment aggregates) but counts the non-NULL pairs.
            (F::RegrCount, t) if moments::reads_as_double(t) => DataType::Int64,
            // The analyzer casts every argument to `double` (decimals
            // included); the executor also reads integers and `float`.
            (f, t) if moments::buffer(f).is_some() && moments::reads_as_double(t) => {
                DataType::Float64
            }
            // Bitwise aggregates keep the integral input type.
            (F::BitAnd | F::BitOr | F::BitXor, t) if is_integral(t) => t.clone(),
            // `mode`: the most frequent value, of the input type (any
            // type; the accumulator keeps first-seen samples).
            (F::Mode | F::ModeBuilt { .. } | F::ModeMin | F::ModeMax, t) => t.clone(),
            // `listagg`: the value type; the ordering keys ride in the
            // struct with it (see [`AggregateExpr::listagg`]).
            (F::ListAgg { .. }, DataType::Struct(f)) if !f.is_empty() => f[0].data_type().clone(),
            // `collect_list` / `collect_set` keep the input type under an
            // array; the vector aggregates need a list of `float`. The set
            // needs the shared key encoding for its elements.
            (F::CollectList, t) => collect_result(t),
            (F::CollectSet, t) if collect_set_supported(t) => collect_result(t),
            (F::VectorSum | F::VectorAvg, DataType::List(f))
                if *f.data_type() == DataType::Float32 =>
            {
                vector_result()
            }
            // The exact percentiles (`percentile`, `median`,
            // `percentile_cont`) and `percentile_disc` are `double`
            // (or `array<double>` for an array percentage) over
            // Spark's numeric input, and keep an ANSI interval's type.
            (F::Percentile { array, .. } | F::PercentileDisc { array, .. }, t)
                if accumulator::quantile_supported(t, false) =>
            {
                if is_ansi_interval(t) {
                    quantile_approx_result(t, *array)?
                } else if *array {
                    quantile_array_of()
                } else {
                    DataType::Float64
                }
            }
            // `percentile_approx` keeps the child's type (or an array of
            // it); dates and timestamps read as doubles.
            (F::PercentileApprox { array, .. }, t) if accumulator::quantile_supported(t, true) => {
                quantile_approx_result(t, *array)?
            }
            // `approx_top_k`: `array<struct<item, count>>`; the accumulate and combine aggregates: the state struct of
            // the item type (a combine's from its input state's `itemDataType`).
            (F::ApproxTopK { .. }, t) if approx_top_k::item_supported(t) => {
                approx_top_k::typed(t, krishiv_functions::registry::approx_top_k::result_type)?
            }
            (F::ApproxTopKAccumulate { .. }, t) if approx_top_k::item_supported(t) => {
                approx_top_k::typed(t, krishiv_functions::registry::approx_top_k::state_type)?
            }
            (F::ApproxTopKCombine { .. }, t)
                if approx_top_k::ApproxTopKAcc::state_item(t)
                    .is_some_and(approx_top_k::item_supported) =>
            {
                let item = approx_top_k::ApproxTopKAcc::state_item(t)
                    .ok_or_else(|| internal("approx_top_k_combine without a state".to_owned()))?;
                approx_top_k::typed(item, krishiv_functions::registry::approx_top_k::state_type)?
            }
            // `histogram_numeric`: `array<struct<x: input type, y: double>>`.
            (F::HistogramNumeric { .. }, t) if histogram::histogram_supported(t) => {
                histogram_result(t)?
            }
            // `approx_count_distinct` is `bigint`.
            (F::ApproxCountDistinct { .. }, t) if accumulator::hll_supported(t) => DataType::Int64,
            // `theta_sketch_agg` over an array: `ARRAY<INT>` or `ARRAY<BIGINT>` only (Spark's `TypeCollection`), whatever
            // the array's `containsNull`.
            (F::ThetaSketchAgg { .. } | F::TupleSketchAgg { .. }, DataType::List(item))
                if matches!(item.data_type(), DataType::Int32 | DataType::Int64) =>
            {
                DataType::BinaryView
            }
            // The bitmap and HLL sketch aggregates are a `binary`, on the engine's view carrier (see `bitmap`);
            // the HLL values are `int`, `bigint`, `string` or `binary`.
            (F::BitmapConstructAgg, DataType::Int64)
            | (
                F::BitmapOrAgg
                | F::BitmapAndAgg
                | F::HllUnionAgg { .. }
                | F::ThetaUnionAgg { .. }
                | F::ThetaIntersectionAgg
                | F::KllMergeAgg { .. }
                | F::TupleUnionAgg { .. }
                | F::TupleIntersectionAgg { .. },
                DataType::Binary | DataType::BinaryView,
            )
            | (
                F::KllSketchAgg { .. },
                DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64,
            )
            | (
                F::ThetaSketchAgg { .. } | F::TupleSketchAgg { .. },
                DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::BinaryView,
            )
            | (
                F::HllSketchAgg { .. },
                DataType::Int32
                | DataType::Int64
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::BinaryView,
            )
            | (
                F::CountMinSketch { .. },
                DataType::Null
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView,
            ) => DataType::BinaryView,
            (F::MaxBy | F::MinBy | F::MaxByKeyFirst | F::MinByKeyFirst, _) => match self.by_types()
            {
                Some((v, k))
                    if (accumulator::min_max_supported(v)
                        || accumulator::nested_pick_supported(v))
                        && (accumulator::min_max_supported(k)
                            || accumulator::struct_min_max_supported(k)) =>
                {
                    v.clone()
                }
                _ => {
                    return Err(unsupported(format!(
                        "{:?} of {}",
                        self.function, self.arg_type
                    )));
                }
            },
            (f, t) => return Err(unsupported(format!("{f:?} of {t}"))),
        })
    }

    /// The partial-state columns (names derive from [`name`](Self::name)).
    ///
    /// # Errors
    /// As [`result_type`](Self::result_type).
    pub fn state_fields(&self) -> Result<Vec<Field>> {
        use AggregateFunction as F;
        let out = self.result_type()?;
        let n = |suffix: &str| format!("{}#{suffix}", self.name);
        Ok(match (&self.function, &out) {
            (F::Count, _) => vec![Field::new(n("count"), DataType::Int64, false)],
            (F::Udf(call), _) => call
                .state
                .iter()
                .map(|f| Field::new(n(f.name()), f.data_type().clone(), f.is_nullable()))
                .collect(),
            // `try_sum` of integers sticks overflow in its state, like a
            // decimal `sum` does.
            (F::Sum | F::TrySum, t) if is_ansi_interval(t) => vec![
                Field::new(n("sum"), DataType::Int64, true),
                Field::new(n("count"), DataType::Int64, false),
            ],
            (F::Sum | F::TrySum, DataType::Decimal64(..) | DataType::Decimal128(..))
            | (F::TrySum, DataType::Int64) => vec![
                Field::new(n("sum"), out.clone(), true),
                Field::new(n("nonempty"), DataType::Boolean, false),
            ],
            (F::Sum | F::TrySum, _) => vec![Field::new(n("sum"), out.clone(), true)],
            (F::Avg | F::TryAvg, _) => vec![
                Field::new(n("sum"), self.avg_sum_type(), true),
                Field::new(n("count"), DataType::Int64, false),
            ],
            (F::Min | F::Max, _) => vec![Field::new(n("value"), out, true)],
            // Whether a row was taken: a NULL value is a value.
            (F::First { .. } | F::Last { .. } | F::AnyValue { .. }, _) => vec![
                Field::new(n("value"), out, true),
                Field::new(n("valueSet"), DataType::Boolean, false),
            ],
            (
                F::StddevSamp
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
                | F::RegrR2,
                _,
            ) => moments::state_fields(&self.function, &self.name),
            // Bitwise aggregates keep one nullable value (NULL until a
            // non-NULL input arrives).
            (F::BitAnd | F::BitOr | F::BitXor, _) => {
                vec![Field::new(n("value"), out, true)]
            }
            // `mode`: the distinct first-seen values with their counts.
            (F::Mode | F::ModeBuilt { .. } | F::ModeMin | F::ModeMax, _) => {
                let element = Field::new("key", self.arg_type.clone(), true);
                vec![
                    Field::new(n("keys"), DataType::List(Arc::new(element)), false),
                    Field::new(
                        n("counts"),
                        DataType::List(Arc::new(Field::new("count", DataType::Int64, false))),
                        false,
                    ),
                ]
            }
            // `listagg`: the non-NULL values with the ordering keys they
            // were folded with (one list per struct field).
            (F::ListAgg { .. }, _) => {
                let fields = match &self.arg_type {
                    DataType::Struct(f) => f.to_vec(),
                    _ => {
                        return Err(unsupported(format!("listagg of {}", self.arg_type)));
                    }
                };
                fields
                    .iter()
                    .enumerate()
                    .map(|(i, f)| {
                        let name = if i == 0 {
                            n("values")
                        } else {
                            n(&format!("key{i}"))
                        };
                        Field::new(
                            name,
                            DataType::List(Arc::new(Field::new(
                                "element",
                                f.data_type().clone(),
                                true,
                            ))),
                            false,
                        )
                    })
                    .collect()
            }
            // The key is NULL until a row with a key was taken: it says
            // whether the value (which may be NULL) counts.
            (F::MaxBy | F::MinBy | F::MaxByKeyFirst | F::MinByKeyFirst, _) => {
                let key = self.by_types().map_or(DataType::Null, |(_, k)| k.clone());
                vec![
                    Field::new(n("value"), out, true),
                    Field::new(n("key"), key, true),
                ]
            }
            // The collect and vector aggregates merge in driver-partition
            // order (see [`Run::partition`]).
            (F::CollectList | F::CollectSet, _) => {
                vec![Field::new(n("values"), out.clone(), true)]
            }
            // The vector aggregates keep the running sums and the count of
            // non-NULL vectors; merging adds them element-wise.
            (F::VectorSum | F::VectorAvg, _) => vec![
                Field::new(n("sums"), vector_sums_type(), true),
                Field::new(n("count"), DataType::Int64, false),
            ],
            // The exact percentiles keep the distinct values and their
            // counts; the approximate one its compressed Greenwald-Khanna
            // summary bytes; HyperLogLog++ its register bytes.
            (F::Percentile { .. } | F::PercentileDisc { .. }, _) => vec![
                Field::new(n("values"), quantile_values_type(), true),
                Field::new(n("counts"), quantile_counts_type(), true),
            ],
            (F::PercentileApprox { .. }, _) => {
                vec![Field::new(n("summary"), DataType::Binary, true)]
            }
            (F::HistogramNumeric { .. }, _) => {
                vec![Field::new(n("histogram"), DataType::Binary, true)]
            }
            (F::ApproxCountDistinct { .. }, _) => {
                vec![Field::new(n("registers"), DataType::Binary, true)]
            }
            (F::BitmapConstructAgg | F::BitmapOrAgg | F::BitmapAndAgg, _) => {
                vec![Field::new(n("bitmap"), DataType::Binary, false)]
            }
            (
                F::HllSketchAgg { .. }
                | F::HllUnionAgg { .. }
                | F::ThetaSketchAgg { .. }
                | F::ThetaUnionAgg { .. }
                | F::ThetaIntersectionAgg
                | F::CountMinSketch { .. }
                | F::KllSketchAgg { .. }
                | F::KllMergeAgg { .. }
                | F::ApproxTopK { .. }
                | F::ApproxTopKAccumulate { .. }
                | F::ApproxTopKCombine { .. }
                | F::TupleSketchAgg { .. }
                | F::TupleUnionAgg { .. }
                | F::TupleIntersectionAgg { .. },
                _,
            ) => {
                vec![Field::new(n("sketch"), DataType::Binary, false)]
            }
        })
    }

    /// The value and ordering key types of a `max_by`/`min_by`.
    fn by_types(&self) -> Option<(&DataType, &DataType)> {
        match &self.arg_type {
            DataType::Struct(f) if f.len() == 2 => Some((f[0].data_type(), f[1].data_type())),
            _ => None,
        }
    }

    /// The type `avg` sums in: `double`, `sum`'s decimal type, or `bigint`
    /// for an interval's months or microseconds.
    fn avg_sum_type(&self) -> DataType {
        match self.arg_type {
            DataType::Interval(_) | DataType::Duration(_) => DataType::Int64,
            DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => {
                sum_decimal(&self.arg_type, p, s)
            }
            _ => DataType::Float64,
        }
    }
}

/// Whether `t` is the Arrow type of an ANSI interval.
pub(crate) const fn is_ansi_interval(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Interval(IntervalUnit::YearMonth) | DataType::Duration(TimeUnit::Microsecond)
    )
}

fn sum_decimal(like: &DataType, p: u8, s: i8) -> DataType {
    decimal_on(like, (p + 10).min(38), s)
}

/// `collect_list` / `collect_set` of `t`: an array of `t`, laid out exactly
/// as the analyzer's `array<t>` ([`krishiv_types::DataType::to_arrow`]), so
/// the planner's check of the executor's result type against the analyzer's
/// holds.
fn collect_result(t: &DataType) -> DataType {
    DataType::List(Arc::new(Field::new("element", t.clone(), false)))
}

/// `vector_sum` / `vector_avg`: an array of `float`, laid out as the
/// analyzer's.
fn vector_result() -> DataType {
    DataType::List(Arc::new(Field::new("element", DataType::Float32, false)))
}

/// The partial-state sums of the vector aggregates: an array of `double`,
/// one entry per dimension (`NULL` while no non-NULL vector was seen).
fn vector_sums_type() -> DataType {
    DataType::List(Arc::new(Field::new("element", DataType::Float64, false)))
}

/// Whether `f` observes input order: its merges must run in partition-index
/// order (the sink sorts its tables by driver partition), not biggest-first.
pub fn is_order_sensitive(f: &AggregateFunction) -> bool {
    use AggregateFunction as F;
    matches!(
        f,
        F::CollectList
            | F::CollectSet
            | F::VectorSum
            | F::VectorAvg
            // `listagg` keeps input order (or sorts once, at evaluation);
            // `mode` iterates its map in slot order.
            | F::Mode
            | F::ModeBuilt { .. }
            | F::ModeMin
            | F::ModeMax
            | F::ListAgg { .. }
            // The approx_top_k sketches place items in their map by arrival (bytes and tie order).
            | F::ApproxTopK { .. }
            | F::ApproxTopKAccumulate { .. }
            | F::ApproxTopKCombine { .. }
            // The pick keeps the earliest (or latest) partition's row, and
            // `max_by`/`min_by` break ties by arrival: a biggest-first merge
            // would make the answer depend on table sizes, and on whether the
            // aggregate spilled (the disk phase merges runs in partition order).
            | F::First { .. }
            | F::Last { .. }
            | F::AnyValue { .. }
            | F::MaxBy
            | F::MinBy
            | F::MaxByKeyFirst
            | F::MinByKeyFirst
            // The Greenwald-Khanna merge is not symmetric: the answer moves
            // within its error with the merge order.
            | F::PercentileApprox { .. }
            // A session UDAF's merge may keep or concatenate in arrival order
            // (nothing says it commutes): merge its states as the disk does.
            | F::Udf(_)
    )
}

/// Whether `a`'s result shows the order of its input rows in what Spark
/// returns for rows read partition by partition (a sink then
/// [keeps source order](crate::Sink::keeps_source_order)). Ties of `max_by`,
/// zero signs and the like do too ([`observes_order`]), but too rarely to give
/// up drivers that claim input as they come.
fn shows_input_order(a: &AggregateExpr) -> bool {
    matches!(
        a.function,
        AggregateFunction::First { .. }
            | AggregateFunction::Last { .. }
            | AggregateFunction::AnyValue { .. }
            | AggregateFunction::CollectList
            | AggregateFunction::ListAgg { .. }
            // The sketch's map places items by arrival, which its bytes and the order of tied counts show.
            | AggregateFunction::ApproxTopK { .. }
            | AggregateFunction::ApproxTopKAccumulate { .. }
            | AggregateFunction::ApproxTopKCombine { .. }
    )
}

/// Whether `a`'s merges must run in partition-index order: an
/// [order-sensitive](is_order_sensitive) function, or `max`/`min` over a
/// float (or a struct or array holding one). `0.0` and `-0.0` compare equal
/// and a tie keeps the held value, so the zero's sign is the first one seen
/// (NaNs of different payloads tie the same way); Spark 4.2.0 keeps the first
/// in input order, across partitions too. A final phase over an exchange
/// still sees states in fetch order, as Spark's does.
pub fn observes_order(a: &AggregateExpr) -> bool {
    is_order_sensitive(&a.function)
        || (matches!(a.function, AggregateFunction::Min | AggregateFunction::Max)
            && holds_float(&a.arg_type))
}

/// Whether `t` is a float or nests one.
fn holds_float(t: &DataType) -> bool {
    match t {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => true,
        DataType::Struct(fields) => fields.iter().any(|f| holds_float(f.data_type())),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            holds_float(f.data_type())
        }
        _ => false,
    }
}

/// `decimal(p, s)` on the carrier of the input type `like` (design
/// P2-T160): `Decimal64` when `like` is `Decimal64` and `p <= 18`, else
/// `Decimal128`. Inputs on the canonical carrier by precision give results
/// on the canonical carrier.
fn decimal_on(like: &DataType, p: u8, s: i8) -> DataType {
    if matches!(like, DataType::Decimal64(..)) && p <= 18 {
        DataType::Decimal64(p, s)
    } else {
        DataType::Decimal128(p, s)
    }
}

fn is_integral(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

/// `array<double>` with non-nullable elements, laid out exactly as the
/// analyzer's `array<double>` (`to_arrow`), so the planner's check of the
/// executor's result type against the analyzer's holds.
fn quantile_array_of() -> DataType {
    use krishiv_types::{ArrayType, DataType as PlanDataType};
    PlanDataType::Array(ArrayType::new(PlanDataType::Double, false).into()).to_arrow()
}

/// The partial-state values of an exact percentile: one list of the
/// distinct `double` values per group (as [`quantile::values_list_field`]
/// lays it out, so `state` and `state_fields` agree).
fn quantile_values_type() -> DataType {
    DataType::List(quantile::values_list_field())
}

/// The partial-state counts of an exact percentile: one list of the
/// values' counts per group, parallel to [`quantile_values_type`].
fn quantile_counts_type() -> DataType {
    DataType::List(quantile::counts_list_field())
}

/// Spark's `ApproximatePercentile.dataType` for an Arrow child type `t`:
/// `t` itself, or an array of it for an array percentage.
fn quantile_approx_result(t: &DataType, array: bool) -> Result<DataType> {
    use krishiv_types::{ArrayType, DataType as PlanDataType};
    if !array {
        return Ok(t.clone());
    }
    let child = PlanDataType::from_arrow(t)
        .map_err(|e| internal(format!("an approximate percentile of {e}")))?;
    Ok(PlanDataType::Array(ArrayType::new(child, false).into()).to_arrow())
}

/// Spark's `HistogramNumeric.dataType` for an Arrow input type `t`:
/// `array<struct<x: t, y: double>>`, every field nullable.
fn histogram_result(t: &DataType) -> Result<DataType> {
    use krishiv_types::{ArrayType, DataType as PlanDataType, StructField, StructType};
    let x = PlanDataType::from_arrow(t).map_err(|e| internal(format!("a histogram of {e}")))?;
    let fields = vec![
        StructField::new("x".to_owned(), x, true),
        StructField::new("y".to_owned(), PlanDataType::Double, true),
    ];
    Ok(PlanDataType::Array(
        ArrayType::new(PlanDataType::Struct(StructType::new(fields)), true).into(),
    )
    .to_arrow())
}

/// A hash aggregation: grouping columns, aggregates and the output kind.
#[derive(Clone, Debug)]
pub struct AggregateSpec {
    /// The input schema.
    pub input: SchemaRef,
    /// Grouping column indices (empty: a global aggregate).
    pub group_by: Vec<usize>,
    /// The aggregates.
    pub aggregates: Vec<AggregateExpr>,
    /// Final values or partial states.
    pub output: AggregateOutput,
    /// `spark.sql.ansi.enabled`: overflow raises instead of wrapping (`sum`
    /// of integers) or becoming NULL (decimals).
    pub ansi: bool,
    /// Where tables spill; `None` makes the aggregate unspillable.
    pub spill: Option<SpillScope>,
    /// Reject input weights other than 1 (`DISTINCT`, `UNION`: set
    /// semantics over Z-sets need IVM).
    pub require_unit_weights: bool,
    /// The session's rules for the moment aggregates. With
    /// `legacy_nan` (`spark.sql.legacy.statisticalAggregate`), the sample
    /// ones (`stddev_samp`, `var_samp`, `covar_samp`, `corr`, `skewness`,
    /// `kurtosis`) give NaN instead of NULL where Spark divides by zero.
    pub moments: MomentRules,
    /// Grouping columns at this position of `group_by` and after it are not
    /// map-sorted when encoded as keys: the arguments a `DISTINCT` plan
    /// groups by, where Spark keeps `map('a',1,'b',2)` and
    /// `map('b',2,'a',1)` apart (`usize::MAX`: sort every key's maps).
    pub unsorted_map_keys_from: usize,
    /// The session's aggregate UDFs, for [`AggregateFunction::Udf`]
    /// aggregates (`None`: a plan calling one is refused with
    /// `KRISHIV_UDF_NOT_AVAILABLE`).
    pub udafs: Option<UdafEnv>,
}

impl AggregateSpec {
    /// The output schema: keys, then each aggregate's value or states.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a grouping column outside the input; the
    /// aggregates' typing errors.
    pub fn output_schema(&self) -> Result<SchemaRef> {
        let mut fields = Vec::new();
        for &k in &self.group_by {
            let f = self.input.fields().get(k);
            let f = f.ok_or_else(|| internal(format!("grouping column {k} out of range")))?;
            fields.push(f.as_ref().clone());
        }
        for a in &self.aggregates {
            match self.output {
                AggregateOutput::Final => {
                    let nullable = match &a.function {
                        // Spark's result of no rows is 0 or an empty array, never NULL.
                        AggregateFunction::Count
                        | AggregateFunction::ApproxCountDistinct { .. }
                        | AggregateFunction::CollectList
                        | AggregateFunction::CollectSet => false,
                        AggregateFunction::Udf(call) => call.nullable,
                        _ => true,
                    };
                    fields.push(Field::new(&a.name, a.result_type()?, nullable));
                }
                AggregateOutput::Partial => fields.extend(a.state_fields()?),
            }
        }
        Ok(Arc::new(Schema::new(fields)))
    }

    /// The schema of the partial states (keys, then every state column):
    /// what spill files and a partial phase hold.
    pub(crate) fn state_schema(&self) -> Result<SchemaRef> {
        Self {
            output: AggregateOutput::Partial,
            ..self.clone()
        }
        .output_schema()
    }
}

/// `spark.sql.ansi.enabled` as Spark's error messages quote it.
const ANSI_CONF: &str = "\"spark.sql.ansi.enabled\"";

/// Whether a `count_min_sketch` of `depth` rows of `width` counters can be returned: its serialized form fits
/// a `binary` value. The planner and the plan codec refuse any other shape.
#[must_use]
pub fn count_min_shape_fits(depth: u32, width: u32) -> bool {
    krishiv_functions::sketch::count_min::serialized_len(depth, width).is_some()
}

/// `KRISHIV_UNSUPPORTED_FEATURE`.
pub(crate) fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

/// `sum` or `avg` of an interval past its family's range, ANSI on or off.
pub(crate) fn interval_sum_overflow() -> KrishivError {
    IntervalArithmeticOverflowWithSuggestion {
        function_name: "`try_add`".to_owned(),
    }
    .into()
}

/// Spark's ANSI `ARITHMETIC_OVERFLOW` of a `long` addition in `sum`.
pub(crate) fn long_overflow() -> KrishivError {
    ArithmeticOverflow {
        message: "overflow".to_owned(),
        alternative: " Use 'try_add' to tolerate overflow and return NULL instead.".to_owned(),
        config: ANSI_CONF.to_owned(),
    }
    .into()
}

/// Spark's `overflowInSumOfDecimalError`; `function` is `sum` or `avg`.
pub(crate) fn decimal_sum_overflow(function: &str) -> KrishivError {
    ArithmeticOverflow {
        message: "Overflow in sum of decimals".to_owned(),
        alternative: format!(" Use 'try_{function}' to tolerate overflow and return NULL instead."),
        config: ANSI_CONF.to_owned(),
    }
    .into()
}

/// `NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION`.
pub(crate) fn out_of_range(value: String, precision: u8, scale: i8) -> KrishivError {
    NumericValueOutOfRangeWithSuggestion {
        value,
        precision: precision.to_string(),
        scale: scale.to_string(),
        config: ANSI_CONF.to_owned(),
    }
    .into()
}
