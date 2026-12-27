// SPDX-License-Identifier: Apache-2.0
//! The moment aggregates: `stddev`, `variance`, `skewness`, `kurtosis`,
//! `covar_*` and `corr`, and the DataFrame `product`, with Spark 4.2's buffers and arithmetic
//! (`CentralMomentAgg`, `Covariance` and `PearsonCorrelation` of
//! `org.apache.spark.sql.catalyst.expressions.aggregate`).
//!
//! A group's state is Spark's aggregation buffer, `double`s all: a count
//! `n`, the running mean(s) and sums of powers of the deviations from the
//! mean(s):
//!
//! | function | buffer |
//! |---|---|
//! | `stddev_*`, `var_*` | `n`, `avg`, `m2` |
//! | `skewness` | `n`, `avg`, `m2`, `m3` |
//! | `kurtosis` | `n`, `avg`, `m2`, `m3`, `m4` |
//! | `covar_*` | `n`, `xAvg`, `yAvg`, `ck` |
//! | `corr` | `n`, `xAvg`, `yAvg`, `ck`, `xMk`, `yMk` |
//! | `product` | `n`, `product` |
//!
//! `product` is Spark's `aggregate/Product.scala` (v4.2.0): one nullable `double`, the values multiplied in the
//! order folded or merged, NULLs skipped, NULL without a value. `n` stands for Spark's NULL buffer.
//!
//! A row folds in with the one-pass update of Meng's "Simpler Online
//! Updates for Arbitrary-Order Central Moments" ([`update`]); two buffers
//! combine with the pairwise formulas of the same paper ([`merge`]). The
//! operations are applied in Spark's order, so one pass over rows in one
//! order gives Spark's bits. The naive sum-of-squares formulas are not
//! used: they lose all precision for values far from zero.
//!
//! [`update`] and [`merge`] are the only arithmetic: the default and the
//! row-layout tables fold rows and merge spilled or partial states through
//! the same [`Moments`], so they cannot disagree.
//!
//! # Floating-point tolerance
//! One pass in a fixed order, and any fixed partitioning merged in a fixed
//! order, are deterministic to the bit. Different partitionings (split the
//! input in two, in four, merge in another order) give the same value only
//! up to rounding: the merge reassociates additions and products, as it does
//! in Spark. For well-conditioned data (the mean is not many orders of
//! magnitude above the spread) the relative difference is a few ulps; the
//! tests allow `1e-9`.
//!
//! # NULL, NaN, infinity
//! A row with a NULL in any argument is skipped. NaN and infinities flow
//! through the arithmetic as IEEE doubles do (`stddev` of `1, NaN` is NaN;
//! an infinity makes the deviations NaN); a NaN count of rows never occurs.
//!
//! # Division by zero
//! Where Spark divides by zero for want of rows or spread (one row of a
//! sample statistic, no variance for `skewness` and `kurtosis`) the value is
//! NULL, or NaN under `spark.sql.legacy.statisticalAggregate`. `corr` of
//! several rows of which one column is constant is not governed by that
//! flag: it is `DIVIDE_BY_ZERO` under ANSI and NULL without.
//! From Spark 4.3 (SPARK-58213, [`MomentRules::spark_4_3`]) `corr` over an
//! exactly zero sum of squares is NULL under ANSI too, and a merge with an
//! empty buffer keeps the other side's means to the bit.

use arrow_array::{ArrayRef, Float64Array};
use arrow_schema::{DataType, Field};

use krishiv_common::error::{DivideByZero, KrishivError};

use super::{ANSI_CONF, AggregateFunction};
use crate::error::{Result, internal};

/// The session rules the moment aggregates follow beyond ANSI mode.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MomentRules {
    /// `spark.sql.legacy.statisticalAggregate`: NaN instead of NULL where Spark divides by zero.
    pub legacy_nan: bool,
    /// Spark 4.3 and later (SPARK-58213): `corr` over a constant column is NULL even under ANSI, and merging an
    /// empty buffer takes the other side's means exactly.
    pub spark_4_3: bool,
}

impl MomentRules {
    /// The rules of the session `env` describes.
    pub(crate) fn of(env: &crate::planner::eval::EvalEnv) -> Self {
        Self {
            legacy_nan: env.legacy_statistical_aggregate,
            spark_4_3: env.kernels.spark_version() >= krishiv_kernels::SparkVersion::V4_3,
        }
    }
}

/// The widest buffer (`corr`'s).
const WIDTH: usize = 6;

/// One group's buffer: the first [`Family::width`] entries are used.
type Row = [f64; WIDTH];

/// The buffer attributes of `f`, in Spark's order; `None` for an aggregate
/// that is not a moment aggregate.
pub(super) fn buffer(f: &AggregateFunction) -> Option<&'static [&'static str]> {
    use AggregateFunction as F;
    Some(match f {
        F::StddevSamp | F::StddevPop | F::VarSamp | F::VarPop => &["n", "avg", "m2"],
        F::Product => &["n", "product"],
        F::Skewness => &["n", "avg", "m2", "m3"],
        F::Kurtosis => &["n", "avg", "m2", "m3", "m4"],
        F::CovarSamp | F::CovarPop => &["n", "xAvg", "yAvg", "ck"],
        // The regression aggregates share `corr`'s buffer (which holds
        // the marginal sums of squares too): only rows where both
        // arguments are non-NULL count, as for `corr` and `covar_*`.
        F::Corr
        | F::RegrCount
        | F::RegrAvgx
        | F::RegrAvgy
        | F::RegrSxx
        | F::RegrSyy
        | F::RegrSxy
        | F::RegrSlope
        | F::RegrIntercept
        | F::RegrR2 => &["n", "xAvg", "yAvg", "ck", "xMk", "yMk"],
        _ => return None,
    })
}

/// Whether a moment aggregate reads a column of type `t` (as doubles).
pub(super) fn reads_as_double(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Float32
            | DataType::Float64
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
    )
}

/// The partial-state columns of moment aggregate `f` (names derive from
/// the aggregate's `name`): Spark's buffer, non-nullable `double`s.
pub(super) fn state_fields(f: &AggregateFunction, name: &str) -> Vec<Field> {
    buffer(f)
        .unwrap_or_default()
        .iter()
        .map(|attr| Field::new(format!("{name}#{attr}"), DataType::Float64, false))
        .collect()
}

/// The arguments of an aggregate other than `count`: two for the pair
/// statistics (`corr`, `covar_*`, `regr_*`) and the exact percentiles (the value
/// and its per-row frequency), else one.
pub(crate) fn arity(f: &AggregateFunction) -> usize {
    match f {
        AggregateFunction::CovarSamp
        | AggregateFunction::CovarPop
        | AggregateFunction::Corr
        | AggregateFunction::RegrCount
        | AggregateFunction::RegrAvgx
        | AggregateFunction::RegrAvgy
        | AggregateFunction::RegrSxx
        | AggregateFunction::RegrSyy
        | AggregateFunction::RegrSxy
        | AggregateFunction::RegrSlope
        | AggregateFunction::RegrIntercept
        | AggregateFunction::RegrR2
        | AggregateFunction::Percentile { .. }
        | AggregateFunction::TupleSketchAgg { .. } => 2,
        _ => 1,
    }
}

/// The buffer's shape: which update and merge apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Family {
    /// `CentralMomentAgg` of this order (2, 3 or 4).
    Central(usize),
    /// `Product`: the running product.
    Product,
    /// `Covariance` (`marginals`: false) or `PearsonCorrelation` (true), folded as `mode` says.
    Pair { marginals: bool, mode: Pairing },
}

/// How a pair buffer's two marginal sums of squares are folded, and which argument leads the covariance. The buffer
/// is the same six slots whatever the mode; what differs is the arithmetic, which must be Spark's bit for bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pairing {
    /// `PearsonCorrelation` (`corr`, `regr_r2`): `xMk + dx * (x - newXAvg)`.
    Pearson,
    /// `regr_sxx` and `regr_syy` are Spark's `RegrReplacement`, a central moment of order 2 of one argument: the
    /// marginals are folded as `CentralMomentAgg` does, `m2 + delta * (delta - deltaN)`.
    CentralMarginals,
    /// `regr_slope` and `regr_intercept` are `covar_pop(x, y) / var_pop(x)`: the covariance leads with `x`, the
    /// second argument (so the arguments are swapped on the way in), and the marginal of `x` is a central moment.
    SlopeOfX,
}

impl Family {
    fn of(f: &AggregateFunction) -> Option<Self> {
        let width = buffer(f)?.len();
        use AggregateFunction as F;
        Some(if arity(f) == 2 {
            Self::Pair {
                marginals: width == WIDTH,
                mode: match f {
                    F::RegrSxx | F::RegrSyy => Pairing::CentralMarginals,
                    F::RegrSlope | F::RegrIntercept => Pairing::SlopeOfX,
                    _ => Pairing::Pearson,
                },
            }
        } else if f == &F::Product {
            Self::Product
        } else {
            Self::Central(width - 1)
        })
    }

    fn width(self) -> usize {
        match self {
            Self::Central(order) => order + 1,
            Self::Product => 2,
            Self::Pair {
                marginals: false, ..
            } => 4,
            Self::Pair {
                marginals: true, ..
            } => WIDTH,
        }
    }
}

/// Folds one row into a buffer: `x` (and `y` for the pair statistics).
/// Spark's `updateExpressions`.
fn update(family: Family, s: &mut Row, x: f64, y: f64) {
    match family {
        Family::Product => {
            // `coalesce(product, 1.0) * child`: one times `x` is `x`, to the bit.
            s[1] = if s[0] == 0.0 { x } else { s[1] * x };
            s[0] += 1.0;
        }
        Family::Central(order) => {
            let [n, avg, m2, m3, m4, _] = *s;
            let new_n = n + 1.0;
            let delta = x - avg;
            let delta_n = delta / new_n;
            let new_avg = avg + delta_n;
            let new_m2 = m2 + delta * (delta - delta_n);
            let delta2 = delta * delta;
            let delta_n2 = delta_n * delta_n;
            let new_m3 = if order >= 3 {
                m3 - 3.0 * delta_n * new_m2 + delta * (delta2 - delta_n2)
            } else {
                0.0
            };
            let new_m4 = if order >= 4 {
                m4 - 4.0 * delta_n * new_m3 - 6.0 * delta_n2 * new_m2
                    + delta * (delta * delta2 - delta_n * delta_n2)
            } else {
                0.0
            };
            *s = [new_n, new_avg, new_m2, new_m3, new_m4, 0.0];
        }
        Family::Pair { marginals, mode } => {
            // The slope's covariance leads with the second argument (see `Pairing::SlopeOfX`).
            let (x, y) = if mode == Pairing::SlopeOfX {
                (y, x)
            } else {
                (x, y)
            };
            let [n, x_avg, y_avg, ck, x_mk, y_mk] = *s;
            let new_n = n + 1.0;
            let dx = x - x_avg;
            let dx_n = dx / new_n;
            let dy = y - y_avg;
            let dy_n = dy / new_n;
            let new_x_avg = x_avg + dx_n;
            let new_y_avg = y_avg + dy_n;
            let new_ck = ck + dx * (y - new_y_avg);
            let (new_x_mk, new_y_mk) = match (marginals, mode) {
                (false, _) => (0.0, 0.0),
                (true, Pairing::Pearson) => {
                    (x_mk + dx * (x - new_x_avg), y_mk + dy * (y - new_y_avg))
                }
                (true, Pairing::CentralMarginals | Pairing::SlopeOfX) => {
                    (x_mk + dx * (dx - dx_n), y_mk + dy * (dy - dy_n))
                }
            };
            *s = [new_n, new_x_avg, new_y_avg, new_ck, new_x_mk, new_y_mk];
        }
    }
}

/// Combines buffer `b` into buffer `a`. Spark's `mergeExpressions` (`a` is
/// the left buffer, `b` the right one). Applied even when a side is empty,
/// as Spark does; since Spark 4.3 (`v43`) an empty side contributes no
/// deviation and the means are the other side's.
fn merge(family: Family, a: &mut Row, b: &Row, v43: bool) {
    let new_n = a[0] + b[0];
    let (empty_a, empty_b) = (v43 && a[0] == 0.0, v43 && b[0] == 0.0);
    let one_empty = empty_a || empty_b;
    // The merged mean of one column: `scaled` is the delta over `new_n`.
    let mean = |left: f64, right: f64, scaled: f64, n2: f64| {
        if empty_a {
            right
        } else if empty_b {
            left
        } else {
            left + scaled * n2
        }
    };
    match family {
        // An empty side leaves the other's product.
        Family::Product => {
            a[1] = if a[0] == 0.0 {
                b[1]
            } else if b[0] == 0.0 {
                a[1]
            } else {
                a[1] * b[1]
            };
            a[0] = new_n;
        }
        Family::Central(order) => {
            let [n1, avg1, m2_1, m3_1, m4_1, _] = *a;
            let [n2, avg2, m2_2, m3_2, m4_2, _] = *b;
            let delta = if one_empty { 0.0 } else { avg2 - avg1 };
            let delta_n = if new_n == 0.0 { 0.0 } else { delta / new_n };
            let new_avg = mean(avg1, avg2, delta_n, n2);
            let new_m2 = m2_1 + m2_2 + delta * delta_n * n1 * n2;
            let new_m3 = if order >= 3 {
                m3_1 + m3_2
                    + delta_n * delta_n * delta * n1 * n2 * (n1 - n2)
                    + 3.0 * delta_n * (n1 * m2_2 - n2 * m2_1)
            } else {
                0.0
            };
            let new_m4 = if order >= 4 {
                m4_1 + m4_2
                    + delta_n * delta_n * delta_n * delta * n1 * n2 * (n1 * n1 - n1 * n2 + n2 * n2)
                    + 6.0 * delta_n * delta_n * (n1 * n1 * m2_2 + n2 * n2 * m2_1)
                    + 4.0 * delta_n * (n1 * m3_2 - n2 * m3_1)
            } else {
                0.0
            };
            *a = [new_n, new_avg, new_m2, new_m3, new_m4, 0.0];
        }
        Family::Pair { marginals, .. } => {
            let [n1, x_avg1, y_avg1, ck1, x_mk1, y_mk1] = *a;
            let [n2, x_avg2, y_avg2, ck2, x_mk2, y_mk2] = *b;
            let dx = if one_empty { 0.0 } else { x_avg2 - x_avg1 };
            let dx_n = if new_n == 0.0 { 0.0 } else { dx / new_n };
            let dy = if one_empty { 0.0 } else { y_avg2 - y_avg1 };
            let dy_n = if new_n == 0.0 { 0.0 } else { dy / new_n };
            let new_x_avg = mean(x_avg1, x_avg2, dx_n, n2);
            let new_y_avg = mean(y_avg1, y_avg2, dy_n, n2);
            let new_ck = ck1 + ck2 + dx * dy_n * n1 * n2;
            let (new_x_mk, new_y_mk) = if marginals {
                (
                    x_mk1 + x_mk2 + dx * dx_n * n1 * n2,
                    y_mk1 + y_mk2 + dy * dy_n * n1 * n2,
                )
            } else {
                (0.0, 0.0)
            };
            *a = [new_n, new_x_avg, new_y_avg, new_ck, new_x_mk, new_y_mk];
        }
    }
}

/// Buffer `s` as Spark before 4.3 finishes an aggregation: its final phase
/// merges every group into an all-zero buffer, where the delta is the whole
/// mean. That adds nothing, except that a delta whose square overflows makes
/// `inf * 0`, so `variance` of two rows of `1e308` is NaN, not `0.0`. The
/// means of `s` are kept, so merging twice changes no bit.
fn into_empty(family: Family, s: &Row) -> Row {
    let mut merged = [0.0; WIDTH];
    merge(family, &mut merged, s, false);
    merged[1] = s[1];
    if matches!(family, Family::Pair { .. }) {
        merged[2] = s[2];
    }
    merged
}

/// The value of `f` over buffer `s`: NULL for no rows; where Spark divides
/// by zero, NULL, or NaN with `rules.legacy_nan` (`spark.sql.legacy.statisticalAggregate`).
/// `corr` of several rows over a constant column is the exception: a
/// division by zero whatever `legacy` says, `DIVIDE_BY_ZERO` with `ansi` and
/// NULL without; since Spark 4.3 an exactly zero sum of squares is NULL under
/// ANSI too. Spark's `evaluateExpression`.
///
/// `regr_avgx`/`regr_avgy` are planned as a plain average now (Spark's
/// `RuntimeReplaceableAggregate`), so the two arms below run only for a plan
/// decoded from an older codec version: they keep the running-mean form the
/// engine used then, which can differ from Spark in the last bit.
///
/// The pair buffer's slots hold `x` (the first argument) in `xAvg`/`xMk`
/// and `y` (the second) in `yAvg`/`yMk`, as `update` folds them; the
/// regression aggregates read them as `regr_*(y, x)` documents them (so
/// `regr_avgx` is the `yAvg` slot, the mean of the second argument).
fn finish(f: &AggregateFunction, s: &Row, rules: MomentRules, ansi: bool) -> Result<Option<f64>> {
    use AggregateFunction as F;
    // `regr_count` counts the pairs (never NULL, even with none).
    if f == &F::RegrCount {
        return Ok(Some(s[0]));
    }
    let [n, _, m2, _, m4, _] = *s;
    if n == 0.0 {
        return Ok(None);
    }
    let divide_by_zero = rules.legacy_nan.then_some(f64::NAN);
    Ok(match f {
        F::StddevPop => Some((m2 / n).sqrt()),
        F::StddevSamp | F::VarSamp | F::CovarSamp | F::Corr if n == 1.0 => divide_by_zero,
        F::StddevSamp => Some((m2 / (n - 1.0)).sqrt()),
        F::VarPop => Some(m2 / n),
        F::VarSamp => Some(m2 / (n - 1.0)),
        F::Skewness | F::Kurtosis if m2 == 0.0 => divide_by_zero,
        F::Skewness => Some(n.sqrt() * s[3] / (m2 * m2 * m2).sqrt()),
        F::Kurtosis => Some(n * m4 / (m2 * m2) - 3.0),
        // The pair statistics keep their `ck` in the fourth slot and
        // `xMk`, `yMk` in the last two.
        F::CovarPop => Some(s[3] / n),
        F::CovarSamp => Some(s[3] / (n - 1.0)),
        F::Corr if rules.spark_4_3 && (s[4] == 0.0 || s[5] == 0.0) => None,
        F::Corr if s[4] * s[5] == 0.0 => {
            if ansi {
                return Err(KrishivError::from(DivideByZero {
                    config: ANSI_CONF.to_owned(),
                }));
            }
            None
        }
        F::Corr => Some(s[3] / (s[4] * s[5]).sqrt()),
        // The regression aggregates: `x` is the second argument (the
        // independent variable, in `yAvg`/`yMk`) and `y` the first (in
        // `xAvg`/`xMk`); Spark's `regr_*` evaluate expressions.
        // (`regr_count` returns above: it is never NULL, even with none.)
        F::RegrAvgx => Some(s[2]),
        // The product keeps its running value in the second slot.
        F::RegrAvgy | F::Product => Some(s[1]),
        F::RegrSxx => Some(s[5]),
        F::RegrSyy => Some(s[4]),
        F::RegrSxy => Some(s[3]),
        // NULL when `x` does not vary. The slope's buffer has `x`, the second argument, in the first slots
        // (`Pairing::SlopeOfX`): `covar_pop(x, y) / var_pop(x)` and `yAvg - ck / m2 * xAvg`.
        F::RegrSlope | F::RegrIntercept if s[4] == 0.0 => None,
        F::RegrSlope => Some(s[3] / s[4]),
        F::RegrIntercept => Some(s[2] - s[3] / s[4] * s[1]),
        F::RegrR2 if s[5] == 0.0 => None,
        // `1` when only `y` does not vary, NULL when `x` does not;
        // otherwise the squared correlation, as Spark squares `corr`.
        F::RegrR2 if s[4] == 0.0 => Some(1.0),
        F::RegrR2 => {
            let corr = s[3] / (s[4] * s[5]).sqrt();
            Some(corr * corr)
        }
        _ => None,
    })
}

/// The states of one moment aggregate for every group, one vector per
/// buffer attribute (column-oriented, as the other accumulators).
#[derive(Debug)]
pub(super) struct Moments {
    function: AggregateFunction,
    family: Family,
    rules: MomentRules,
    /// `corr` over a constant column is `DIVIDE_BY_ZERO`, not NULL.
    ansi: bool,
    /// An aggregation, not a window frame: see [`into_empty`].
    in_phases: bool,
    cols: Vec<Vec<f64>>,
}

impl Moments {
    /// No groups yet, for moment aggregate `function`.
    pub(super) fn new(function: AggregateFunction, ansi: bool) -> Result<Self> {
        let family = Family::of(&function)
            .ok_or_else(|| internal(format!("{function:?} is not a moment aggregate")))?;
        Ok(Self {
            function,
            family,
            rules: MomentRules::default(),
            ansi,
            in_phases: false,
            cols: vec![Vec::new(); family.width()],
        })
    }

    pub(super) fn rules(&mut self, rules: MomentRules) {
        self.rules = rules;
    }

    pub(super) fn in_phases(&mut self) {
        self.in_phases = true;
    }

    /// The number of state columns.
    pub(super) fn width(&self) -> usize {
        self.family.width()
    }

    /// Each vector as (length, capacity, element size).
    pub(super) fn vecs(&self) -> Vec<(usize, usize, usize)> {
        self.cols
            .iter()
            .map(|c| (c.len(), c.capacity(), size_of::<f64>()))
            .collect()
    }

    /// Adds groups up to `n` with empty states.
    pub(super) fn resize(&mut self, n: usize) {
        self.cols.iter_mut().for_each(|c| c.resize(n, 0.0));
    }

    /// Reserves room for `new` more groups.
    pub(super) fn reserve(&mut self, new: usize) {
        self.cols.iter_mut().for_each(|c| c.reserve(new));
    }

    fn load(&self, g: u32) -> Result<Row> {
        let g = g as usize;
        let mut row = [0.0; WIDTH];
        for (slot, col) in row.iter_mut().zip(&self.cols) {
            *slot = *col
                .get(g)
                .ok_or_else(|| internal(format!("aggregate group {g} out of range")))?;
        }
        Ok(row)
    }

    fn store(&mut self, g: u32, row: &Row) -> Result<()> {
        for (col, v) in self.cols.iter_mut().zip(row) {
            *col.get_mut(g as usize)
                .ok_or_else(|| internal(format!("aggregate group {g} out of range")))? = *v;
        }
        Ok(())
    }

    /// Folds rows into `groups` (one group id per row). `args` are the
    /// argument columns as doubles; `valid(i)` says whether row `i` has no
    /// NULL argument.
    pub(super) fn update(
        &mut self,
        groups: &[u32],
        args: &[&[f64]],
        valid: impl Fn(usize) -> bool,
        run: Option<&super::accumulator::Running<'_>>,
    ) -> Result<()> {
        let (Some(x), y) = (args.first(), args.get(1)) else {
            return Err(internal("a moment aggregate without arguments".to_owned()));
        };
        if x.len() != groups.len()
            || args.len() != arity(&self.function)
            || y.is_some_and(|y| y.len() != groups.len())
        {
            return Err(internal(
                "a moment aggregate over columns of other lengths than its rows".to_owned(),
            ));
        }
        for (i, &g) in groups.iter().enumerate() {
            if valid(i) {
                let mut s = self.load(g)?;
                update(self.family, &mut s, x[i], y.map_or(0.0, |y| y[i]));
                self.store(g, &s)?;
            }
            // A running fold keeps the partition's state after this row.
            if let Some(r) = run {
                let (to, from) = (r.snapshots[i], r.parts[i]);
                if to != super::accumulator::Running::NONE {
                    let row = self.load(from)?;
                    self.store(to, &row)?;
                }
            }
        }
        Ok(())
    }

    /// Merges partial states: `states` are the state columns, in buffer
    /// order, one row per entry of `groups`.
    pub(super) fn merge(&mut self, groups: &[u32], states: &[&[f64]]) -> Result<()> {
        if states.len() != self.width() || states.iter().any(|c| c.len() != groups.len()) {
            return Err(internal(
                "moment states of another shape than the rows merged".to_owned(),
            ));
        }
        for (i, &g) in groups.iter().enumerate() {
            let mut incoming = [0.0; WIDTH];
            for (slot, col) in incoming.iter_mut().zip(states) {
                *slot = col[i];
            }
            let mut s = self.load(g)?;
            merge(self.family, &mut s, &incoming, self.rules.spark_4_3);
            self.store(g, &s)?;
        }
        Ok(())
    }

    /// The partial states of groups `ids`, one `double` column per buffer
    /// attribute.
    pub(super) fn state(&self, ids: &[u32]) -> Result<Vec<ArrayRef>> {
        let rows = ids
            .iter()
            .map(|&g| self.load(g))
            .collect::<Result<Vec<_>>>()?;
        Ok((0..self.width())
            .map(|k| {
                let v: Float64Array = rows.iter().map(|r| r[k]).collect();
                std::sync::Arc::new(v) as ArrayRef
            })
            .collect())
    }

    /// The final values of groups `ids`.
    pub(super) fn evaluate(&self, ids: &[u32]) -> Result<ArrayRef> {
        let v = ids
            .iter()
            .map(|&g| {
                let mut row = self.load(g)?;
                if self.in_phases && !self.rules.spark_4_3 {
                    row = into_empty(self.family, &row);
                }
                finish(&self.function, &row, self.rules, self.ansi)
            })
            .collect::<Result<Float64Array>>()?;
        Ok(std::sync::Arc::new(v))
    }
}

#[cfg(test)]
mod tests;
