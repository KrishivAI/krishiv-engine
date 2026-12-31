// SPDX-License-Identifier: Apache-2.0
//! Window relations: a projection computing the keys and arguments that
//! are not columns, a sort by the partitioning keys then the ordering
//! keys, and the [`Window`](crate::window::Window) operator over it (see
//! [`crate::window`]).

use std::sync::Arc;

use krishiv_plan::{
    AttrId, Expr, ExprNode, FrameBound, FrameUnits, FunctionKind, LogicalPlan, NullOrdering,
    ResolvedExpr, SortDirection, SortOrder, WindowSpecRef,
};

use super::aggregate::{aggregate_expr, lower, udaf_state};
use super::build::{OrderKey, Planned, Planner, internal, list, orders, unsupported};
use super::properties::Distribution;
use crate::aggregate::AggregateFunction;
use crate::error::Result;
use crate::operator::Source;
use crate::operators::SortKey;
use crate::operators::TopN;
use crate::physical::PhysNode;
use crate::physical::{group_limit_op, top_n_op};
use crate::window::{
    FrameBound as Bound, FrameUnits as Units, GroupLimitPlan, RankLike, RequiredDistribution,
    Window, WindowFrame, WindowFunction, WindowFunctionPlan, WindowPlan,
};
use krishiv_common::config::{ConfigValue, WINDOW_GROUP_LIMIT_THRESHOLD};
use krishiv_optimizer::{DEFAULT_WINDOW_GROUP_LIMIT_THRESHOLD, RankLikeFunction, WindowGroupLimit};

/// One window expression, read off the plan: its function call, frame and
/// output attribute, and the expressions it reads (arguments, filter).
pub(super) struct Call<'a> {
    pub(super) f: &'a krishiv_plan::ResolvedFunction,
    pub(super) frame: WindowFrame,
    pub(super) output: &'a krishiv_plan::BoundColumn,
}

impl Planner<'_> {
    /// `spark.sql.optimizer.windowGroupLimitThreshold` (Spark's default
    /// when unset); Spark refuses values below -1, which turn the rule off
    /// here as -1 does.
    pub(crate) fn window_group_limit_threshold(&self) -> i64 {
        self.cx
            .config
            .get(&WINDOW_GROUP_LIMIT_THRESHOLD)
            .and_then(ConfigValue::as_int)
            .unwrap_or(DEFAULT_WINDOW_GROUP_LIMIT_THRESHOLD)
            .max(-1)
    }

    /// A `Window` relation: its Python aggregate calls (design P3-T085
    /// §3.1) in a window of their own above the other calls' (Spark's
    /// `ExtractWindowExpressions` gives each function type its own window,
    /// v4.2.0). With Python calls the group limit is not applied: it would
    /// drop rows below the calls that read them.
    pub(crate) fn window_relation(
        &mut self,
        logical: &LogicalPlan,
        input: Planned,
        exprs: &[Arc<Expr>],
        partition_by: &[Arc<Expr>],
        order_by: &[SortOrder],
        limit: Option<WindowGroupLimit>,
    ) -> Result<Planned> {
        let (python, rest): (Vec<Arc<Expr>>, Vec<Arc<Expr>>) = exprs
            .iter()
            .cloned()
            .partition(|e| super::python_udf::has_python_aggregate_udf(e));
        if python.is_empty() {
            return self.window(logical, input, exprs, partition_by, order_by, limit);
        }
        let input = if rest.is_empty() {
            input
        } else {
            self.window(logical, input, &rest, partition_by, order_by, None)?
        };
        self.python_window(logical, input, &python, partition_by, order_by)
    }

    pub(crate) fn window(
        &mut self,
        logical: &LogicalPlan,
        input: Planned,
        exprs: &[Arc<Expr>],
        partition_by: &[Arc<Expr>],
        order_by: &[SortOrder],
        limit: Option<WindowGroupLimit>,
    ) -> Result<Planned> {
        self.window_with(logical, input, exprs, partition_by, order_by, limit, &[])
    }

    /// As [`Self::window`], computing `count(*)` over each frame of `counts`
    /// too, as a `BIGINT` column of that attribute (the frame bounds of a
    /// Python window aggregate). With no call and no count: the input
    /// placed and sorted as the window needs, without the window.
    #[expect(
        clippy::too_many_arguments,
        reason = "one window clause, plus its plan node for the estimates"
    )]
    pub(crate) fn window_with(
        &mut self,
        logical: &LogicalPlan,
        input: Planned,
        exprs: &[Arc<Expr>],
        partition_by: &[Arc<Expr>],
        order_by: &[SortOrder],
        limit: Option<WindowGroupLimit>,
        counts: &[(WindowFrame, krishiv_plan::BoundColumn)],
    ) -> Result<Planned> {
        let calls = exprs.iter().map(|e| call(e)).collect::<Result<Vec<_>>>()?;
        // The columns the window reads: partitioning, ordering, then each
        // function's arguments and filter.
        let mut wanted: Vec<Arc<Expr>> = partition_by.to_vec();
        wanted.extend(order_by.iter().map(|o| Arc::clone(&o.expr)));
        let mut arg_at = Vec::with_capacity(calls.len());
        for c in &calls {
            let args = arguments(c.f);
            let start = wanted.len();
            arg_at.push((start, args.len()));
            wanted.extend(args);
            wanted.extend(c.f.filter.iter().cloned());
        }
        let (input, columns) = self.with_columns(input, &wanted)?;
        let np = partition_by.len();
        let no = order_by.len();
        let mut keys: Vec<SortKey> = columns[..np].iter().map(|&c| SortKey::asc(c)).collect();
        let order_keys: Vec<SortKey> = order_by
            .iter()
            .zip(&columns[np..np + no])
            .map(|(o, &c)| {
                let k = match o.direction {
                    SortDirection::Ascending => SortKey::asc(c),
                    SortDirection::Descending => SortKey::desc(c),
                };
                k.nulls_first(o.nulls == NullOrdering::NullsFirst)
            })
            .collect();
        keys.extend(order_keys.iter().copied());
        let mut functions = Vec::with_capacity(calls.len());
        for (c, &(start, n)) in calls.iter().zip(&arg_at) {
            let args = &columns[start..start + n];
            let filter = c.f.filter.as_ref().map(|_| columns[start + n]);
            let function = self.function(c, args, &input)?;
            let plan = WindowFunctionPlan {
                function,
                frame: c.frame,
                filter,
                name: c.output.name.clone(),
            };
            let (t, _) = plan.output()?;
            let want = c.output.data_type.to_arrow();
            if t != want {
                return Err(internal(&format!(
                    "{} computes {t} where the analyzer typed {want}",
                    c.output.name
                )));
            }
            functions.push(plan);
        }
        for (frame, output) in counts {
            let count = aggregate_expr(
                AggregateFunction::Count,
                Vec::new(),
                None,
                &input.schema,
                output.name.clone(),
            )?
            .with_array_result(&arrow_schema::DataType::Int64);
            functions.push(WindowFunctionPlan {
                function: WindowFunction::Aggregate(count),
                frame: *frame,
                filter: None,
                name: output.name.clone(),
            });
        }
        let window = WindowPlan {
            partition_by: columns[..np].to_vec(),
            order_by: order_keys,
            functions,
        };
        let mut sorted_by: Vec<SortOrder> = partition_by
            .iter()
            .map(|e| SortOrder::asc(Arc::clone(e)))
            .collect();
        sorted_by.extend(order_by.iter().cloned());
        let top = match limit {
            Some(WindowGroupLimit::Limit(n)) => usize::try_from(n)
                .is_ok_and(|n| n <= TopN::MAX_ROWS)
                .then_some(n),
            _ => None,
        };
        let group = match limit {
            Some(WindowGroupLimit::Group { function, limit }) => Some((function, limit)),
            // Past the top-N's rows: the group limit of one partition.
            Some(WindowGroupLimit::Limit(n)) if top.is_none() => {
                Some((RankLikeFunction::RowNumber, n))
            }
            _ => None,
        };
        // No row passes the filter: none reaches the sort (Spark plans an
        // empty relation).
        let input = if limit == Some(WindowGroupLimit::Empty) {
            Self::local_limit(input, 0)
        } else {
            input
        };
        // `row_number` without partitioning (Spark's top-K path): each
        // partition keeps its first `n` rows before the gather.
        let input = match top {
            Some(n) if !input.placement.satisfies(Distribution::Single) => {
                let detail = format!("{n}, {}", orders(&sorted_by));
                Self::local_top_n(input, &keys, n, detail, None)?
            }
            _ => input,
        };
        // Every row of a partition in one partition of the input (the
        // property pass inserts an exchange where the input is not placed
        // so), then the local sort; without keys the sort gathers the rows
        // into one stream.
        let input = match window.required_distribution() {
            RequiredDistribution::Single => self.require(input, Distribution::Single)?,
            RequiredDistribution::Clustered(cols) => {
                let attrs: Vec<AttrId> = cols
                    .iter()
                    .map(|&c| input.column_attr(c))
                    .collect::<Result<_>>()?;
                self.require(input, Distribution::Clustered(&attrs))?
            }
        };
        // The sort (or the top-N), then the window over it.
        let layout = input.layout.clone();
        // The sort's keys as a sort shows them: partitioning keys ascending,
        // then the ordering.
        let sort_detail = orders(&sorted_by);
        let sorted = if let Some(n) = top {
            let schema = top_n_op(&input.schema, &keys, n)?.schema();
            let columns: Vec<usize> = keys.iter().map(|k| k.column).collect();
            let memory = self.topn_memory(logical, &input, &columns, n);
            let mut top = input.wrap(
                |input| PhysNode::TopN {
                    input,
                    keys,
                    limit: n,
                    bound: None,
                },
                schema,
                layout,
                ("TopN", format!("{n}, {sort_detail}")),
            );
            top.explain = top.explain.with_facts(crate::planner::NodeFacts {
                memory: Some(memory),
                ..crate::planner::NodeFacts::default()
            });
            top
        } else if !keys.is_empty()
            && OrderKey::of(&keys, &layout)
                .is_some_and(|want| sorted_for(&input.ordering, &want, np))
        {
            // Already in this order within each partition (another window's
            // sort, Spark's `EnsureRequirements` ordering check): no sort.
            // A sort without keys stays: it is what gathers the rows of a
            // single-partition exchange into one stream.
            input
        } else {
            let sort_schema = crate::physical::sort_op(&input.schema, &keys, None)?.schema();
            let ordering = OrderKey::of(&keys, &layout).unwrap_or_default();
            let columns: Vec<usize> = keys.iter().map(|k| k.column).collect();
            let memory = self.sort_memory(logical, &input, &columns);
            let mut sorted = input.wrap(
                |input| PhysNode::Sort { input, keys },
                sort_schema,
                layout,
                ("Sort", sort_detail),
            );
            sorted.ordering = ordering;
            sorted.explain = sorted.explain.with_facts(crate::planner::NodeFacts {
                memory: Some(memory),
                ..crate::planner::NodeFacts::default()
            });
            sorted
        };
        let sorted = match group {
            Some((function, limit)) => {
                let plan = GroupLimitPlan {
                    partition_by: window.partition_by.clone(),
                    order_by: window.order_by.clone(),
                    function: match function {
                        RankLikeFunction::RowNumber => RankLike::RowNumber,
                        RankLikeFunction::Rank => RankLike::Rank,
                        RankLikeFunction::DenseRank => RankLike::DenseRank,
                    },
                    limit,
                };
                let schema =
                    crate::operator::Operator::schema(&*group_limit_op(&sorted.schema, &plan)?);
                let layout = sorted.layout.clone();
                let detail = format!(
                    "{}, {}, {}(), {limit}",
                    list(partition_by),
                    orders(order_by),
                    plan.function.name()
                );
                sorted.wrap(
                    |input| PhysNode::WindowGroupLimit { input, limit: plan },
                    schema,
                    layout,
                    ("WindowGroupLimit", detail),
                )
            }
            None => sorted,
        };
        if window.functions.is_empty() {
            return Ok(sorted);
        }
        let op = Window::with_env(Arc::clone(&sorted.schema), window.clone(), &self.env, None)?;
        let mut layout = sorted.layout.clone();
        layout.extend(calls.iter().map(|c| c.output.id));
        layout.extend(counts.iter().map(|(_, c)| c.id));
        let mut names: Vec<String> = calls.iter().map(|c| c.output.name.clone()).collect();
        names.extend(counts.iter().map(|(_, c)| c.name.clone()));
        let detail = format!(
            "[{}], partition={}, order={}",
            names.join(", "),
            list(partition_by),
            orders(order_by)
        );
        let mut planned = sorted.wrap(
            |input| PhysNode::Window { input, window },
            crate::operator::Operator::schema(&op),
            layout,
            ("Window", detail),
        );
        // A runtime filter below a window would drop rows its functions
        // count.
        planned.sites.clear();
        Ok(planned)
    }

    /// The executor's function for call `c`, over argument columns `args`
    /// of `input`.
    fn function(&self, c: &Call<'_>, args: &[usize], input: &Planned) -> Result<WindowFunction> {
        let name = c.f.id.name();
        if c.f.kind == FunctionKind::Window {
            return Ok(match name {
                "row_number" => WindowFunction::RowNumber,
                "rank" => WindowFunction::Rank,
                "dense_rank" => WindowFunction::DenseRank,
                "percent_rank" => WindowFunction::PercentRank,
                "cume_dist" => WindowFunction::CumeDist,
                "ntile" => WindowFunction::Ntile(ntile_buckets(c.f)?),
                "lag" | "lead" => {
                    // The analyzer made the offset the frame: `ROWS BETWEEN
                    // k FOLLOWING AND k FOLLOWING`.
                    let Bound::Offset(offset) = c.frame.lower else {
                        return Err(internal("lag/lead without its offset frame"));
                    };
                    WindowFunction::Offset {
                        input: *args
                            .first()
                            .ok_or_else(|| internal("lag/lead without input"))?,
                        offset,
                        default: args.get(1).copied(),
                        ignore_nulls: flag(c.f, 3),
                        data_type: c.output.data_type.to_arrow(),
                    }
                }
                "nth_value" => WindowFunction::NthValue {
                    input: *args
                        .first()
                        .ok_or_else(|| internal("nth_value without input"))?,
                    n: match c.f.args.get(1).map(|a| &a.node) {
                        Some(ExprNode::Literal(krishiv_plan::Literal::Integer(n))) => i64::from(*n),
                        _ => {
                            return Err(unsupported(
                                "nth_value with an offset that is not an int literal",
                            ));
                        }
                    },
                    ignore_nulls: flag(c.f, 2),
                    data_type: c.output.data_type.to_arrow(),
                },
                "counter_diff" => WindowFunction::CounterDiff {
                    counter: *args
                        .first()
                        .ok_or_else(|| internal("counter_diff without a counter"))?,
                    start_time: args.get(1).copied(),
                    data_type: c.output.data_type.to_arrow(),
                },
                other => return Err(unsupported(&format!("the window function {other}"))),
            });
        }
        let mut lowered =
            lower(c.f).ok_or_else(|| unsupported(&format!("the window aggregate {name}")))?;
        // A window's input is binary rows in Spark, whatever made them.
        if matches!(lowered.function, AggregateFunction::ModeBuilt { .. }) {
            lowered.function = AggregateFunction::Mode;
        }
        if matches!(
            lowered.function,
            AggregateFunction::HistogramNumeric { .. }
                | AggregateFunction::BitmapConstructAgg
                | AggregateFunction::BitmapOrAgg
                | AggregateFunction::BitmapAndAgg
                | AggregateFunction::CountMinSketch { .. }
                | AggregateFunction::HllSketchAgg { .. }
                | AggregateFunction::HllUnionAgg { .. }
                | AggregateFunction::ThetaSketchAgg { .. }
                | AggregateFunction::ThetaUnionAgg { .. }
                | AggregateFunction::ThetaIntersectionAgg
                | AggregateFunction::KllSketchAgg { .. }
                | AggregateFunction::KllMergeAgg { .. }
                | AggregateFunction::ApproxTopK { .. }
                | AggregateFunction::ApproxTopKAccumulate { .. }
                | AggregateFunction::ApproxTopKCombine { .. }
                | AggregateFunction::TupleSketchAgg { .. }
                | AggregateFunction::TupleUnionAgg { .. }
                | AggregateFunction::TupleIntersectionAgg { .. }
        ) {
            return Err(unsupported(&format!("the window aggregate {name}")));
        }
        // An exact percentile keeps every value of a frame in one map, which
        // the frame evaluator has no way to remove rows from: it is computed
        // only over the whole partition or a running frame, which share it.
        if matches!(
            lowered.function,
            AggregateFunction::Percentile { .. } | AggregateFunction::PercentileDisc { .. }
        ) && !(c.frame.lower == Bound::UnboundedPreceding
            && matches!(c.frame.upper, Bound::UnboundedFollowing | Bound::CurrentRow))
        {
            return Err(unsupported(&format!(
                "the window aggregate {name} over a sliding frame"
            )));
        }
        let function = lowered.function;
        // The analyzer rejects `count(DISTINCT x) OVER (...)` as Spark does;
        // a plan that still holds one must not be computed as `count(x)`.
        if c.f.distinct {
            return Err(unsupported("DISTINCT window aggregates"));
        }
        let udf = matches!(function, AggregateFunction::Udf(_));
        let expr = aggregate_expr(
            function,
            args.to_vec(),
            // A window applies the call's filter itself (as the
            // `WindowFunctionPlan`'s own filter column); the accumulator's
            // mask stays empty.
            None,
            &input.schema,
            c.output.name.clone(),
        )?;
        Ok(WindowFunction::Aggregate(if udf {
            // An aggregate UDF (ADR 0045) carries its own result type and the
            // state its library declares.
            udaf_state(expr, self.env.udfs.as_ref())?
        } else {
            expr.with_ansi(c.f.ansi)
                .with_array_result(&c.output.data_type.to_arrow())
        }))
    }
}

/// The window call of a window relation's expression `e` (an alias of a
/// resolved window).
pub(super) fn call(e: &Expr) -> Result<Call<'_>> {
    let ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) = &e.node else {
        return Err(internal("a window expression without an alias"));
    };
    let ExprNode::Window(w) = &expr.node else {
        return Err(internal("a window relation over a non-window expression"));
    };
    let ExprNode::Resolved(ResolvedExpr::Function(f)) = &w.function.node else {
        return Err(internal("a window over an unresolved function"));
    };
    let WindowSpecRef::Spec(spec) = &w.window else {
        return Err(internal("an unresolved window"));
    };
    let frame = spec
        .frame
        .as_ref()
        .ok_or_else(|| internal("a window without a frame"))?;
    let range = frame.units == FrameUnits::Range;
    let bound = |b: &FrameBound| match b {
        FrameBound::UnboundedPreceding => Ok(Bound::UnboundedPreceding),
        FrameBound::CurrentRow => Ok(Bound::CurrentRow),
        FrameBound::UnboundedFollowing => Ok(Bound::UnboundedFollowing),
        // The analyzer leaves a checked offset as a literal: an `int` for
        // `ROWS`, of the ordering key's type for `RANGE`.
        FrameBound::Offset(e) => match (&e.node, range) {
            (ExprNode::Literal(krishiv_plan::Literal::Integer(v)), false) => {
                Ok(Bound::Offset(i64::from(*v)))
            }
            (ExprNode::Literal(l), true) => {
                use krishiv_plan::Literal as L;
                match l {
                    L::Byte(v) => Ok(Bound::RangeInt(i128::from(*v))),
                    L::Short(v) => Ok(Bound::RangeInt(i128::from(*v))),
                    L::Integer(v) => Ok(Bound::RangeInt(i128::from(*v))),
                    L::Long(v) => Ok(Bound::RangeInt(i128::from(*v))),
                    L::Decimal { unscaled, .. } => Ok(Bound::RangeInt(*unscaled)),
                    L::Float(v) => Ok(Bound::RangeFloat(f64::from(*v).to_bits())),
                    L::Double(v) => Ok(Bound::RangeFloat(v.to_bits())),
                    L::YearMonthInterval { months, .. } => Ok(Bound::RangeMonths(*months)),
                    // Only a timestamp key keeps its interval: a date key's bound is whole days in an integer.
                    L::DayTimeInterval { micros, .. } => Ok(Bound::RangeDayTime(*micros)),
                    _ => Err(unsupported("this RANGE window frame bound")),
                }
            }
            _ => Err(unsupported("window frame bounds that are not int literals")),
        },
        _ => Err(unsupported("this window frame bound")),
    };
    let frame = WindowFrame {
        units: match frame.units {
            FrameUnits::Rows => Units::Rows,
            FrameUnits::Range => Units::Range,
        },
        lower: bound(&frame.lower)?,
        upper: bound(&frame.upper)?,
    };
    Ok(Call { f, frame, output })
}

/// The argument expressions an aggregate reads (see [`lower`]). Window
/// functions read none (their arguments are constants).
fn arguments(f: &krishiv_plan::ResolvedFunction) -> Vec<Arc<Expr>> {
    if f.kind == FunctionKind::Window {
        // `lag`/`lead` read their input and default, `nth_value` its input.
        return match f.id.name() {
            "lag" | "lead" => [f.args.first(), f.args.get(2)]
                .into_iter()
                .flatten()
                .cloned()
                .collect(),
            "nth_value" => f.args.first().into_iter().cloned().collect(),
            "counter_diff" => f.args.clone(),
            _ => Vec::new(),
        };
    }
    lower(f).map(|l| l.args).unwrap_or_default()
}

/// Whether argument `i` of `f` is the literal `true` (an `IGNORE NULLS`
/// flag).
fn flag(f: &krishiv_plan::ResolvedFunction, i: usize) -> bool {
    matches!(
        f.args.get(i).map(|a| &a.node),
        Some(ExprNode::Literal(krishiv_plan::Literal::Boolean(true)))
    )
}

/// `ntile(n)`'s bucket count: the analyzer checked it is an `int` literal
/// above 0.
fn ntile_buckets(f: &krishiv_plan::ResolvedFunction) -> Result<i32> {
    match f.args.first().map(|a| &a.node) {
        Some(ExprNode::Literal(krishiv_plan::Literal::Integer(n))) if *n > 0 => Ok(*n),
        _ => Err(unsupported(
            "ntile with a bucket count that is not an int literal",
        )),
    }
}

/// Whether rows in the order `have` within each partition are in the order a
/// window needs, `want`: its `partitions` partitioning keys, then its
/// ordering. The partitioning keys need only keep equal keys together, so
/// `have` may lead with them in any order and direction; the ordering
/// must match key for key, as Spark's `SortOrder.satisfies` does.
pub(crate) fn sorted_for(have: &[OrderKey], want: &[OrderKey], partitions: usize) -> bool {
    let Some(lead) = have.get(..partitions) else {
        return false;
    };
    let (keys, ordering) = want.split_at(partitions.min(want.len()));
    // `want` lists each partitioning key once per mention; `have`'s lead
    // must hold exactly that set (a key outside it would split partitions).
    lead.iter().all(|k| keys.iter().any(|w| w.attr == k.attr))
        && keys.iter().all(|w| lead.iter().any(|k| k.attr == w.attr))
        && have.get(partitions..partitions + ordering.len()) == Some(ordering)
}

#[cfg(test)]
mod tests {
    use krishiv_plan::AttrId;

    use super::{OrderKey, sorted_for};

    fn key(attr: u64, descending: bool, nulls_first: bool) -> OrderKey {
        OrderKey {
            attr: AttrId(attr),
            descending,
            nulls_first,
        }
    }

    fn asc(attr: u64) -> OrderKey {
        key(attr, false, true)
    }

    #[test]
    fn the_same_order_or_a_longer_one_satisfies() {
        let want = [asc(1), asc(2), key(3, true, false)];
        assert!(sorted_for(&want, &want, 2));
        assert!(sorted_for(&[&want[..], &[asc(4)]].concat(), &want, 2));
        assert!(!sorted_for(&want[..2], &want, 2));
        assert!(!sorted_for(&[], &want, 2));
        // No partitioning: only the ordering counts.
        assert!(sorted_for(&[asc(5)], &[asc(5)], 0));
        assert!(!sorted_for(&[asc(6)], &[asc(5)], 0));
    }

    #[test]
    fn partitioning_keys_may_lead_in_any_order_and_direction() {
        let want = [asc(1), asc(2), asc(3)];
        assert!(sorted_for(&[key(2, true, false), asc(1), asc(3)], &want, 2));
        // The same keys, but a different ordering key or direction.
        assert!(!sorted_for(&[asc(2), asc(1), key(3, true, true)], &want, 2));
        assert!(!sorted_for(
            &[asc(2), asc(1), key(3, false, false)],
            &want,
            2
        ));
        // A partitioning key replaced by another, or the ordering key moved
        // into the lead.
        assert!(!sorted_for(&[asc(1), asc(4), asc(3)], &want, 2));
        assert!(!sorted_for(&[asc(1), asc(3), asc(2)], &want, 2));
        // A repeated partitioning key takes a place in the lead.
        assert!(!sorted_for(&[asc(1), asc(2)], &[asc(1), asc(1), asc(2)], 2));
        assert!(sorted_for(&[asc(1), asc(1)], &[asc(1), asc(1)], 2));
    }
}
