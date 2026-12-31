// SPDX-License-Identifier: Apache-2.0
//! Which operators give the same rows for every order of their input (design
//! `P5-T021-fault-tolerance.md` §5.2). The scheduler may run one lost task of a stage again only
//! when every operator of the stage does; otherwise it runs the whole stage again.
//!
//! Every match here names every variant: a new operator, aggregate or window function needs a
//! decision before it compiles.

use arrow_schema::{Field, Schema};
use krishiv_common::stack::on_big_stack;
use krishiv_functions::registry::{OrderRule, equal_is_identical};
use krishiv_plan::{Expr, GeneratorKind, order_insensitive};
use krishiv_types::DataType as SparkType;

use super::{AggregatePlan, Partitioning, PhysNode, ProjectItemPlan, Residual};
use crate::aggregate::{AggregateExpr, AggregateFunction};
use crate::window::{
    FrameBound, FrameUnits, GroupLimitPlan, RankLike, WindowFrame, WindowFunction,
    WindowFunctionPlan,
};

impl PhysNode {
    /// Whether this operator gives the same rows, bit for bit and in any order, for every order of
    /// its input rows and every cut of them into batches.
    ///
    /// It judges this node alone: not its [`children`](Self::children), nor the shared plan a
    /// [`SharedRead`](Self::SharedRead) reads. Whether a *scan* gives the same rows twice is
    /// [`Scan::repeatability`](krishiv_plan::Scan::repeatability). Partial aggregate states count
    /// as the same when the phase that merges them gives the same rows.
    ///
    /// `ansi` is the plan's ANSI mode. `input` is the schema of the node's first input, which an
    /// aggregate reads the types of its grouping keys from. Without it the types come from the
    /// plan below the node; a key whose type the plan does not say makes the aggregate `false`.
    #[must_use]
    pub fn order_insensitive(&self, ansi: bool, input: Option<&Schema>) -> bool {
        let expr = |e: &Expr| order_insensitive(e, ansi);
        match self {
            // Rows pass through, or are moved, copied or compared whole. A sort may swap tied
            // rows, but gives the same ones.
            Self::OneRow
            | Self::Range(_)
            | Self::Sort { .. }
            | Self::LateFetch { .. }
            | Self::Union { .. }
            | Self::ExchangeSource { .. }
            | Self::SharedRead { .. } => true,

            // Row by row: as good as the expressions.
            Self::Scan(s) => s.filter.as_ref().is_none_or(|f| expr(&f.predicate)),
            Self::Filter { predicate, .. } => expr(predicate),
            Self::Project { items, .. } => items_hold(items, ansi),
            Self::Expand { projections, .. } => projections.iter().all(|p| items_hold(p, ansi)),
            Self::ReplicateRows { count, .. } => expr(count),
            Self::PythonEval { calls, .. } => calls.iter().all(|c| expr(&c.call)),
            Self::Generate { kind, arg, .. } => generator_holds(*kind) && expr(arg),

            Self::HashJoin(j) => {
                residual_holds(j.residual.as_ref(), ansi)
                    && j.select
                        .as_ref()
                        .and_then(|s| s.filter.as_ref())
                        .is_none_or(|f| expr(&f.predicate))
            }
            // An as-of join takes one of the rows tied for nearest.
            Self::SortMergeJoin(j) => {
                j.as_of.is_none() && residual_holds(j.residual.as_ref(), ansi)
            }
            // A split join marks matched build rows by their position.
            Self::NestedLoopJoin(j) => {
                j.marks.is_none() && residual_holds(j.residual.as_ref(), ansi)
            }

            Self::Aggregate {
                input: below,
                aggregate,
            } => aggregate_holds(aggregate, ansi, input, below),
            Self::Window { window, .. } => {
                window.functions.iter().all(|f| window_function_holds(f, ansi))
            }
            Self::WindowGroupLimit { limit, .. } => group_limit_holds(limit),
            Self::Exchange(e) => e.partitioning.order_insensitive(),

            // The rows that arrive first are the ones kept.
            Self::Limit { .. } | Self::Tail { .. } | Self::TopN { .. } | Self::Sample { .. }
            // The function sees a batch, a group or an iterator of rows. A Python table function
            // may also keep state from one row to the next.
            | Self::PythonMap { .. }
            | Self::PythonGroupMap { .. }
            | Self::PythonCoGroupMap { .. }
            | Self::PythonUdtf { .. }
            | Self::PythonAggregate { .. }
            // Metrics are folded per attempt, and a limit counts the first rows.
            | Self::CollectMetrics { .. }
            // The files hold the rows in the order they came, under names of their own.
            | Self::WriteFiles { .. }
            | Self::TableWrite { .. }
            // Picks build rows by their position in the order of the exchange.
            | Self::UnmatchedBuild(_)
            // A round's row limit cuts the rows that come last.
            | Self::UnionLoop { .. }
            | Self::LoopRef { .. }
            // A streaming epoch is run again from its checkpoint, not task by task.
            | Self::StreamExchange(_)
            | Self::StreamExchangeSource { .. }
            | Self::StreamDeltaScan(_)
            | Self::StreamDeltaJoin(_)
            | Self::StreamIncAggregate(_)
            | Self::StreamDistinct(_)
            | Self::StreamRecomputeGroups(_)
            | Self::StreamSymmetricJoin(_)
            | Self::StreamDedup(_)
            | Self::StreamLimit(_)
            | Self::StreamTopN(_)
            | Self::StreamWindow(_)
            | Self::StreamSource(_)
            // The same: what it emits is the change against the rows and match counts its state
            // held before the epoch, and it writes that state.
            | Self::StreamMatchJoin(_)
            // Asks an outside source at processing time: a second run may get another answer, from
            // the source or from a cache that the order of the rows filled.
            | Self::StreamLookupJoin(_) => false,
        }
    }
}

impl Partitioning {
    /// Whether a row goes to the same partition for every order of the rows.
    #[must_use]
    pub fn order_insensitive(&self) -> bool {
        match self {
            // The partition of a kept row is the number of the task that wrote it.
            Self::Hash { .. } | Self::Single | Self::Broadcast | Self::Kept { .. } => true,
            // Round-robin spreads rows without a column the routing hash covers by their place in
            // the batch; only a caller that knows the columns can tell. The bounds of a range are
            // sampled from the rows, and the plan does not save them.
            Self::RoundRobin | Self::Range { .. } => false,
        }
    }
}

fn items_hold(items: &[ProjectItemPlan], ansi: bool) -> bool {
    items.iter().all(|i| match i {
        ProjectItemPlan::Column { .. } | ProjectItemPlan::NullOf { .. } => true,
        ProjectItemPlan::Expr { expr, .. } => order_insensitive(expr, ansi),
    })
}

fn residual_holds(residual: Option<&Residual>, ansi: bool) -> bool {
    residual.is_none_or(|r| r.conjuncts.iter().all(|c| order_insensitive(c, ansi)))
}

fn generator_holds(kind: GeneratorKind) -> bool {
    match kind {
        GeneratorKind::Explode
        | GeneratorKind::PosExplode
        | GeneratorKind::Inline
        | GeneratorKind::VariantExplode => true,
        // May keep state from one row to the next.
        GeneratorKind::PythonUdtf => false,
    }
}

/// A group is output under the key values of its first row, so equal keys must be the same bytes.
fn aggregate_holds(
    a: &AggregatePlan,
    ansi: bool,
    input: Option<&Schema>,
    below: &PhysNode,
) -> bool {
    let keys_hold = || match input {
        Some(schema) => a.group_by.iter().all(|&k| {
            let field = schema.fields().get(k);
            field
                .and_then(|f| SparkType::from_arrow_field(f).ok())
                .is_some_and(|t| equal_is_identical(&t))
        }),
        None => on_big_stack(|| below.column_types()).is_some_and(|t| {
            a.group_by
                .iter()
                .all(|&k| t.get(k).is_some_and(equal_is_identical))
        }),
    };
    a.aggregates.iter().all(|x| x.order_insensitive(ansi)) && (a.group_by.is_empty() || keys_hold())
}

fn group_limit_holds(limit: &GroupLimitPlan) -> bool {
    match limit.function {
        // Tied rows are kept or dropped together.
        RankLike::Rank | RankLike::DenseRank => true,
        RankLike::RowNumber => false,
    }
}

fn window_function_holds(f: &WindowFunctionPlan, ansi: bool) -> bool {
    match &f.function {
        // Tied rows get one value.
        WindowFunction::Rank
        | WindowFunction::DenseRank
        | WindowFunction::PercentRank
        | WindowFunction::CumeDist => true,
        WindowFunction::Aggregate(a) => frame_holds(&f.frame) && a.order_insensitive(ansi),
        // These tell tied rows apart.
        WindowFunction::RowNumber
        | WindowFunction::Ntile(_)
        | WindowFunction::Offset { .. }
        | WindowFunction::NthValue { .. }
        | WindowFunction::CounterDiff { .. } => false,
    }
}

/// A `RANGE` frame holds tied rows together. A `ROWS` frame cuts between them, unless it is the
/// whole partition.
fn frame_holds(frame: &WindowFrame) -> bool {
    match frame.units {
        FrameUnits::Range => true,
        FrameUnits::Rows => {
            frame.lower == FrameBound::UnboundedPreceding
                && frame.upper == FrameBound::UnboundedFollowing
        }
    }
}

impl AggregateExpr {
    /// Whether the aggregate gives the same value for every order of its rows and every cut of
    /// them into partial states.
    #[must_use]
    pub fn order_insensitive(&self, ansi: bool) -> bool {
        match self.function.order_rule() {
            OrderRule::Always => true,
            OrderRule::Never => false,
            rule => SparkType::from_arrow_field(&Field::new("arg", self.arg_type.clone(), true))
                .is_ok_and(|t| rule.holds(&[t], ansi)),
        }
    }
}

impl AggregateFunction {
    /// The rule of the registry function this aggregate runs (a test keeps the two equal).
    fn order_rule(&self) -> OrderRule {
        match self {
            Self::Count
            | Self::BitAnd
            | Self::BitOr
            | Self::BitXor
            | Self::RegrCount
            | Self::BitmapConstructAgg
            | Self::BitmapOrAgg
            | Self::BitmapAndAgg => OrderRule::Always,
            Self::Sum => OrderRule::Sum,
            Self::TrySum => OrderRule::TrySum,
            Self::Min | Self::Max => OrderRule::Extreme,
            // Sums of floats, or decimals checked at each addition.
            Self::Avg
            | Self::TryAvg
            | Self::StddevSamp
            | Self::StddevPop
            | Self::VarSamp
            | Self::VarPop
            | Self::Skewness
            | Self::Kurtosis
            | Self::Product
            | Self::Corr
            | Self::CovarSamp
            | Self::CovarPop
            | Self::VectorSum
            | Self::VectorAvg
            | Self::RegrAvgx
            | Self::RegrAvgy
            | Self::RegrSxx
            | Self::RegrSyy
            | Self::RegrSxy
            | Self::RegrSlope
            | Self::RegrIntercept
            | Self::RegrR2
            // One row of several, or all in the order they came.
            | Self::First { .. }
            | Self::Last { .. }
            | Self::AnyValue { .. }
            | Self::MaxBy
            | Self::MinBy
            | Self::MaxByKeyFirst
            | Self::MinByKeyFirst
            | Self::CollectList
            | Self::CollectSet
            | Self::ListAgg { .. }
            | Self::Mode
            | Self::ModeBuilt { .. }
            | Self::ModeMin
            | Self::ModeMax
            // Not shown to merge to the same bytes in any order.
            | Self::Percentile { .. }
            | Self::PercentileApprox { .. }
            | Self::PercentileDisc { .. }
            | Self::ApproxCountDistinct { .. }
            | Self::HistogramNumeric { .. }
            | Self::HllSketchAgg { .. }
            | Self::HllUnionAgg { .. }
            | Self::ThetaSketchAgg { .. }
            | Self::ThetaUnionAgg { .. }
            | Self::ThetaIntersectionAgg
            | Self::CountMinSketch { .. }
            | Self::KllSketchAgg { .. }
            | Self::KllMergeAgg { .. }
            | Self::ApproxTopK { .. }
            | Self::ApproxTopKAccumulate { .. }
            | Self::ApproxTopKCombine { .. }
            | Self::TupleSketchAgg { .. }
            | Self::TupleUnionAgg { .. }
            | Self::TupleIntersectionAgg { .. }
            // The user's code decides.
            | Self::Udf(_) => OrderRule::Never,
        }
    }
}

#[cfg(test)]
#[path = "order_tests.rs"]
mod tests;
