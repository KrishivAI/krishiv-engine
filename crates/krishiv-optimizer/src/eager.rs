// SPDX-License-Identifier: Apache-2.0
//! Eager aggregation: an aggregate's calls run below a join, and their states
//! merge above it (design P2-T167 unit 2; DuckDB #22572, Yan and Larson).
//!
//! `Aggregate(Expand?(Project?(S JOIN T)))` becomes the same aggregate merging
//! the states of `PartialAggregate(S)`, keyed by the columns of `S` that
//! anything above still reads. Each joined row merges its `S` group's state
//! once, which is what aggregating the duplicated rows gives, so `count`,
//! `sum`, `avg`, `min` and `max` need no duplication factor, and the same
//! accumulators run, so result types and rounding do not change.
//!
//! An aggregate without calls (a distinct) pushes its groups the same way:
//! the partial aggregate removes repeated groups below the join, the
//! aggregate above the rest. A distinct over a semi or anti join (`INTERSECT`,
//! `EXCEPT`) first moves below it, onto both inputs ([`semi`]).
//!
//! # When it applies
//!
//! Calls ([`refusal_of_call`]). Every aggregate call must be one that exports
//! states, and:
//!
//! 1. Its arguments read only `S`, are deterministic, hold no subquery and
//!    cannot raise under ANSI: the join may drop a row Spark never evaluated
//!    the argument on. Exact decimal `+`, `-` and `*` (the result type holds
//!    every value) and their division by a nonzero integral literal that keeps
//!    the integral digits never raise ([`decimal_never_raises`]).
//! 2. It cannot be affected by summation order. Spark checks overflow in
//!    processing order, so a sum runs here only where no buffer can overflow:
//!    `sum` of at most 32-bit integers into `bigint` (fewer than 2^32 rows per
//!    group), and `sum` and `avg` of decimals of precision up to 28 (the buffer
//!    has 10 more digits, so fewer than 10^10 rows per group). `avg` of integers
//!    sums in a double, which is exact while every partial sum stays below 2^53;
//!    the column's range and `S`'s rows must prove that with 8× to spare.
//!    Floating-point `sum`, `avg`, `min` and `max` never run here.
//! 3. On the null-supplying side of an outer join an unmatched row must get
//!    what the empty state gives: only arguments that are a column under casts
//!    are NULL there. `count(*)` and `count(coalesce(x, 1))` count such a row,
//!    and stay above the join.
//!
//! The plan: inner or outer equi-join, with only column-preserving projections
//! and one `Expand` carrying the raw arguments between it and the aggregate.
//! Where the top join refuses and two inner joins allow it, the lower join's
//! dimension moves to the top ([`Shape::rotated`]): q22's `item`, whose join key
//! is the only key its aggregate needs, whichever order the near-tie gave.
//!
//! Gates ([`Gates`]), read from statistics only:
//!
//! - the join keeps at least [`MIN_RETENTION`] of `S`'s rows;
//! - the groups can be at most `1 / `[`MIN_REDUCTION`] of `S`'s rows: the
//!   largest distinct count of one key is ([`GroupsBound::Least`]; the product
//!   of the counts is only an upper bound, as keys correlate: a customer's rows
//!   share the dates of their tickets, TPC-DS q38/q87). An input that turns out
//!   not to reduce makes each thread-local table of the aggregate below the
//!   join append-only at run time (`krishiv-exec` `aggregate/rowtable.rs`,
//!   fixed index); a growing table never does (deterministic mode and one
//!   thread), so under `krishiv.deterministicOrder` the gate reads the product
//!   ([`GroupsBound::Product`]); one thread, which the optimizer cannot see,
//!   and the columnar layout (`krishiv.exec.agg.rowLayout` off) pay a full
//!   aggregate below the join where the keys do not reduce;
//! - `S` is not already grouped on some of the keys ([`grouped_within`]);
//! - at most one key beyond the join's own;
//! - the other side is a table read whole (only filters that a plain `=` key
//!   of the join is not NULL, as inferred join filters add them, may sit on
//!   it, and `isnotnull(c)` of another scan column `c` whose statistics count
//!   no nulls: such a filter drops no row. Inferred filters add those from an
//!   equality above the aggregate, TPC-DS q04/q11/q74's `customer_id`, once
//!   `ShareLiteralInstances` shares the years), read through projections
//!   renaming those columns and `Shift`s (a shared scan's other readers). A
//!   filtered dimension prunes the aggregated side through a runtime filter,
//!   which pays more than grouping and which a smaller aggregate could take
//!   away by becoming the join's build side; estimates cannot see this, as
//!   they read a key's matches from its distinct counts (TPC-DS q12, q43 and
//!   q63 ran 1.2–1.4x slower);
//! - every key's distinct count is known (never [`StatSource::Guess`]): Umbra
//!   measured this rewrite over 10× slower on TPC-H Q17 when it fires blind.
//!
//! An aggregate that `PayloadAboveAggregate` or `GroupKeyCode` takes later in
//! the same optimization is left to them ([`Yield`]).
//!
//! The upper aggregate stays even when its keys are unique: states are local
//! to each task, so equal groups of different tasks still have to merge.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, Grouping,
    JoinCondition, JoinKind, Literal, LogicalPlan, PlanNode, ResolvedExpr, ResolvedFunction,
    decimal_never_raises, exact_decimal, may_raise, partial_state_columns,
};
use krishiv_types::DataType;

mod semi;

use crate::dag;
use crate::estimate::Estimator;
use crate::expr::{
    Attrs, builtin, column, conjuncts, data_type, has_outer_reference, has_subquery,
    is_deterministic, lit, output_of, references, references_into, same,
};
use crate::group_code;
use crate::payload_above;
use crate::restrict::{MAX_ID, max_id};
use crate::stats::{RelStats, Statistics};

mod expand;

/// The least fraction of `S`'s rows the join must keep.
pub(crate) const MIN_RETENTION: f64 = 0.7;

/// The least ratio of `S`'s rows to its groups.
pub(crate) const MIN_REDUCTION: f64 = 4.0;

/// The most keys beyond the join's own.
pub(crate) const MAX_EXTRA_KEYS: usize = 1;

/// 2^53: integers below it are exact in a double.
const EXACT_DOUBLE: f64 = 9_007_199_254_740_992.0;

/// The margin on the estimated rows when proving an `avg` exact.
const ROW_MARGIN: f64 = 8.0;

/// Pushes aggregates below joins, entering subquery plans. Also returns one
/// line per aggregate over a join: why it was pushed, or the gate that refused
/// it (`EXPLAIN VERBOSE`), and whether it left an aggregate to `GroupKeyCode`'s
/// fence ([`group_code::fence`]) instead of yielding it.
pub(crate) fn rewrite(
    root: Arc<LogicalPlan>,
    stats: &dyn Statistics,
    propagate: bool,
    settings: Settings,
    yields: Yield,
) -> Result<(Arc<LogicalPlan>, Vec<String>, bool), KrishivError> {
    let Settings { expand, bound } = settings;
    let mut memo = Default::default();
    let mut pass = Pass {
        next: max_id(&root, &mut memo).saturating_add(1),
        notes: Vec::new(),
        probe: yields
            .payload_above
            .then(|| payload_above::Probe::new(&root, stats, bound)),
        group_code: yields.group_code,
        fence: if yields.group_code.is_some() {
            group_code::fence(&root, yields.literal_instances)
        } else {
            Default::default()
        },
        expand,
        fenced: false,
        bound,
    };
    let mut est = Estimator::with_propagation(stats, propagate);
    // The fenced nodes keep their addresses while the rewrite runs.
    let keep = Arc::clone(&root);
    let out = dag::rewrite_up(root, &mut |p| {
        if pass.yielded(&p, &mut est) {
            return Ok(p);
        }
        // The distincts the split moves onto the join's inputs are tried as
        // any other aggregate.
        let split = semi::split(&p, &mut est, &mut |d, est| {
            if pass.yielded(&d, est) {
                d
            } else {
                pass.attempt(d, est)
            }
        });
        if let Some(split) = split {
            return Ok(match split {
                Ok(s) => {
                    pass.notes.push(s.note);
                    s.plan
                }
                Err(why) => {
                    pass.notes.push(format!("distinct not split: {why}"));
                    p
                }
            });
        }
        Ok(pass.attempt(p, &mut est))
    })?;
    drop(keep);
    Ok((out, pass.notes, pass.fenced))
}

/// What one [`rewrite`] carries between aggregates.
struct Pass<'a> {
    /// The next free attribute id.
    next: u64,
    /// `EXPLAIN VERBOSE` lines.
    notes: Vec<String>,
    /// Asks `PayloadAboveAggregate` whether it takes an aggregate ([`Yield`]).
    probe: Option<payload_above::Probe<'a>>,
    /// [`Yield::group_code`].
    group_code: Option<(bool, usize)>,
    /// The aggregates `GroupKeyCode` leaves alone ([`group_code::fence`]).
    fence: crate::expr::AddrSet<LogicalPlan>,
    /// Whether an aggregate over an `Expand` is pre-aggregated ([`expand`]).
    expand: bool,
    /// Whether a fenced aggregate `GroupKeyCode` would take was not yielded.
    fenced: bool,
    /// The bound the reduction gate reads.
    bound: GroupsBound,
}

impl Pass<'_> {
    /// Whether a later rule takes `p`, which then goes to it first ([`Yield`]).
    fn yielded(&mut self, p: &Arc<LogicalPlan>, est: &mut Estimator<'_>) -> bool {
        if self.probe.as_mut().is_some_and(|pr| pr.takes(p, est)) {
            self.notes
                .push("not applied: PayloadAboveAggregate takes the aggregate".to_owned());
            return true;
        }
        if self
            .group_code
            .is_some_and(|(force, min)| group_code::takes(p, est, force, min))
        {
            if self.fence.contains(&Arc::as_ptr(p)) {
                self.notes.push(FENCED_NOTE.to_owned());
                self.fenced = true;
                return false;
            }
            self.notes
                .push("not applied: GroupKeyCode takes the aggregate".to_owned());
            return true;
        }
        false
    }

    /// `p` with its aggregate pushed below its join, or `p` (the reason in
    /// the notes).
    fn attempt(&mut self, p: Arc<LogicalPlan>, est: &mut Estimator<'_>) -> Arc<LogicalPlan> {
        let bound = self.bound;
        let next = &mut self.next;
        let tried = match Shape::of(&p) {
            Some(shape) => shape.push(shape.join, est, next, bound).or_else(|why| {
                // The dimension the keys need may sit below another one.
                shape
                    .rotated()
                    .and_then(|join| shape.push(&join, est, next, bound).ok())
                    .ok_or(why)
            }),
            None => Err(String::new()),
        };
        // Where no join takes the calls, grouping sets still aggregate their
        // input before the expansion repeats it ([`expand`]).
        let tried = match (tried, self.expand.then(|| Shape::over_expand(&p)).flatten()) {
            (Err(why), Some(shape)) => shape.pre_aggregate(est, next).map_err(|below| {
                if why.is_empty() {
                    format!("below the Expand: {below}")
                } else {
                    format!("{why}; below the Expand: {below}")
                }
            }),
            (tried, _) => tried,
        };
        match tried {
            Ok((pushed, note)) => {
                // Out of attribute ids: leave the plan as it is, as CSE and the sum rewrite do.
                if self.next > MAX_ID {
                    self.notes
                        .push("not applied: the plan has no attribute ids left".to_owned());
                    return p;
                }
                self.notes.push(note);
                pushed
            }
            // Not an aggregate this rule reads.
            Err(why) if why.is_empty() => p,
            Err(why) => {
                self.notes.push(format!("not applied: {why}"));
                p
            }
        }
    }
}

/// The rules after this one that an aggregate goes to first: where
/// `PayloadAboveAggregate` moves the dimension above it, one aggregate below
/// the join does the work and nothing merges above it; where `GroupKeyCode`
/// codes its keys, its measured win (design P2b D2) stays. Both were measured
/// while this rule never fired on TPC-DS (study 54).
#[derive(Clone, Copy, Default)]
pub(crate) struct Yield {
    /// `PayloadAboveAggregate` runs later in this optimization.
    pub(crate) payload_above: bool,
    /// `GroupKeyCode` runs later: whether it is forced, and how many
    /// qualifying dimensions it codes at least.
    pub(crate) group_code: Option<(bool, usize)>,
    /// `ShareLiteralInstances` runs later (with its `direct` setting): the
    /// aggregates of the instances it shares are not coded, so they are not
    /// yielded ([`group_code::fence`]).
    pub(crate) literal_instances: Option<bool>,
}

/// Why an aggregate `GroupKeyCode` would take is not yielded to it: its CTE
/// instance is one `ShareLiteralInstances` shares ([`group_code::fence`]).
const FENCED_NOTE: &str = concat!(
    "not yielded to GroupKeyCode: its CTE instance shares one computation ",
    "with others (ShareLiteralInstances)"
);

/// How the rule runs, from the session configuration.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Settings {
    /// Whether an aggregate over an `Expand` is pre-aggregated ([`expand`],
    /// `krishiv.optimizer.preAggregateExpand`).
    pub(crate) expand: bool,
    /// The bound the reduction gate reads.
    pub(crate) bound: GroupsBound,
}

/// Which bound on `S`'s groups the reduction gate reads ([`Gates::check`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum GroupsBound {
    /// The largest distinct count of one key: the fewest groups the keys can
    /// make. An input that does not reduce is left to the run time, where a
    /// thread-local table with a fixed index turns append-only.
    #[default]
    Least,
    /// The product of the keys' distinct counts (they are assumed
    /// independent): for `krishiv.deterministicOrder`, whose thread-local
    /// tables grow and never turn append-only.
    Product,
}

/// An aggregate over projections and expansions over a join.
struct Shape<'a> {
    plan: &'a LogicalPlan,
    keys: &'a [Arc<Expr>],
    outputs: &'a [Arc<Expr>],
    /// Between the aggregate and the join, top first.
    spine: Vec<&'a LogicalPlan>,
    join: &'a Arc<LogicalPlan>,
}

impl<'a> Shape<'a> {
    fn of(plan: &'a LogicalPlan) -> Option<Self> {
        let PlanNode::Aggregate {
            input,
            grouping: Grouping::GroupBy(keys),
            aggregates: outputs,
        } = &plan.node
        else {
            return None;
        };
        let mut spine = Vec::new();
        let mut at = input;
        loop {
            match &at.node {
                PlanNode::Project { input, .. } | PlanNode::Expand { input, .. } => {
                    spine.push(at.as_ref());
                    at = input;
                }
                PlanNode::Join { .. } => {
                    return Some(Self {
                        plan,
                        keys,
                        outputs,
                        spine,
                        join: at,
                    });
                }
                _ => return None,
            }
        }
    }

    /// The rewritten aggregate and what the gates saw, or why it stays.
    fn push(
        &self,
        join: &Arc<LogicalPlan>,
        est: &mut Estimator<'_>,
        next: &mut u64,
        bound: GroupsBound,
    ) -> Result<(Arc<LogicalPlan>, String), String> {
        // No calls (a distinct): the partial aggregate below only removes
        // repeated groups, which the aggregate above removes anyway.
        let calls = distinct_calls(self.outputs);
        let mut args = Attrs::default();
        for (_, f) in &calls {
            for a in &f.args {
                references_into(a, &mut args);
            }
        }
        let need = self.read_above(&args)?;

        let PlanNode::Join {
            left,
            right,
            kind,
            condition,
        } = &join.node
        else {
            return Err("not a join".to_owned());
        };
        if !matches!(
            kind,
            JoinKind::Inner | JoinKind::LeftOuter | JoinKind::RightOuter
        ) {
            return Err(format!("a {kind:?} join"));
        }
        let JoinCondition::On(on) = condition else {
            return Err("a join without an ON condition".to_owned());
        };
        if !is_deterministic(on) || has_subquery(on) {
            return Err("the join condition is nondeterministic or holds a subquery".to_owned());
        }
        let (left_cols, right_cols) = (attrs_of(left)?, attrs_of(right)?);
        let in_left = args.iter().all(|a| contains(&left_cols, *a));
        let in_right = args.iter().all(|a| contains(&right_cols, *a));
        let left_side = match (in_left, in_right) {
            (true, false) => true,
            (false, true) => false,
            (false, false) => return Err("arguments read both join sides".to_owned()),
            // No arguments at all: the side with more rows has more to save.
            (true, true) => est.plan(left).rows >= est.plan(right).rows,
        };
        let (side, cols) = if left_side {
            (left, &left_cols)
        } else {
            (right, &right_cols)
        };
        let other = if left_side { right } else { left };
        if !read_whole(
            other,
            &equi_keys(on, &attrs_of(other)?),
            &Attrs::default(),
            est.statistics(),
        ) {
            return Err("the other side is filtered or joined: its runtime filter is worth more than the aggregate".to_owned());
        }
        let null_supplying = matches!(
            (kind, left_side),
            (JoinKind::LeftOuter, false) | (JoinKind::RightOuter, true)
        );

        let side_est = est.plan(side);
        for (_, f) in &calls {
            refusal_of_call(f, &side_est, null_supplying, false)?;
        }

        // The columns of `S` that stay readable: the join condition's and
        // whatever is read above the join other than the calls' arguments.
        let equi = equi_columns(on, cols);
        if equi.is_empty() {
            return Err("no equality on a column of the aggregated side".to_owned());
        }
        let mut wanted = need;
        references_into(on, &mut wanted);
        let keys: Vec<BoundColumn> = cols
            .iter()
            .filter(|c| wanted.contains(&c.id))
            .cloned()
            .collect();
        let extra = keys.iter().filter(|k| !equi.contains(&k.id)).count();
        if grouped_within(side, &keys) {
            return Err("the side is already grouped on some of these keys".to_owned());
        }
        let gates = Gates {
            rows: side_est.rows,
            joined: est.plan(join).rows,
            most_groups: groups_of(&keys, &side_est)?,
            least_groups: least_groups_of(&keys, &side_est),
            extra,
            bound,
        };
        gates.check()?;

        // Build, bottom up.
        let (states, merged) = states_of(&calls, next)?;
        let partial = Arc::new(LogicalPlan::new(PlanNode::PartialAggregate {
            input: Arc::clone(side),
            keys: keys.iter().map(column).collect(),
            aggregates: calls.iter().map(|(c, _)| Arc::clone(c)).collect(),
            states: states.clone(),
        }));
        let (new_left, new_right) = if left_side {
            (partial, Arc::clone(right))
        } else {
            (Arc::clone(left), partial)
        };
        let below = Arc::new(
            LogicalPlan::new(PlanNode::Join {
                left: new_left,
                right: new_right,
                kind: *kind,
                condition: condition.clone(),
            })
            .with_origin(join.origin),
        );
        let pushed = self.above(below, &args, &states, &merged)?;
        let names: Vec<&str> = keys.iter().map(|k| k.name.as_str()).collect();
        Ok((pushed, format!("pushed by [{}]: {gates}", names.join(", "))))
    }

    /// The aggregate merging `states` over the spine rebuilt on `below`: the
    /// arguments out, the states in.
    fn above(
        &self,
        mut below: Arc<LogicalPlan>,
        args: &Attrs,
        states: &[BoundColumn],
        merged: &[Merged],
    ) -> Result<Arc<LogicalPlan>, String> {
        let mut read = self.read_by_aggregate();
        let mut plans = Vec::with_capacity(self.spine.len());
        for node in &self.spine {
            plans.push((*node, read.clone()));
            read = read_below(node, &read, args)?;
        }
        for (node, read) in plans.into_iter().rev() {
            below = rebuilt(node, below, &read, states)?;
        }
        let outputs = self
            .outputs
            .iter()
            .map(|e| replace_calls(e, merged))
            .collect();
        Ok(Arc::new(
            LogicalPlan::new(PlanNode::Aggregate {
                input: below,
                grouping: Grouping::GroupBy(self.keys.to_vec()),
                aggregates: outputs,
            })
            .with_origin(self.plan.origin),
        ))
    }

    /// `(X JOIN Y) JOIN C` as `(X JOIN C) JOIN Y`, all inner, where the calls
    /// read only `X` and `C` joins only `X`: the same rows, with `Y` on top.
    /// Join ordering breaks near-ties without regard to the aggregate, and only
    /// the top join's dimension leaves its keys out of `S`'s.
    fn rotated(&self) -> Option<Arc<LogicalPlan>> {
        let (left, right, on) = inner_join(self.join)?;
        let mut args = Attrs::default();
        for (_, f) in distinct_calls(self.outputs) {
            for a in &f.args {
                references_into(a, &mut args);
            }
        }
        if args.is_empty() {
            return None;
        }
        let holds = |p: &LogicalPlan| {
            p.resolved_output()
                .is_some_and(|cols| args.iter().all(|a| contains(&cols, *a)))
        };
        let (side, other) = if holds(left) {
            (left, right)
        } else if holds(right) {
            (right, left)
        } else {
            return None;
        };
        // A projection of plain columns only hides columns: nothing above
        // reads them, and pruning drops them again.
        let mut below = side;
        while let PlanNode::Project { input, exprs } = &below.node {
            if !exprs
                .iter()
                .all(|e| matches!(&e.node, ExprNode::Resolved(ResolvedExpr::Column(_))))
            {
                return None;
            }
            below = input;
        }
        let (a, b, inner_on) = inner_join(below)?;
        let (x, y) = if holds(a) {
            (a, b)
        } else if holds(b) {
            (b, a)
        } else {
            return None;
        };
        let (x_cols, c_cols) = (x.resolved_output()?, other.resolved_output()?);
        if !references(on)
            .iter()
            .all(|id| contains(&x_cols, *id) || contains(&c_cols, *id))
        {
            return None;
        }
        let joined = |left: &Arc<LogicalPlan>, right: &Arc<LogicalPlan>, on: &Arc<Expr>| {
            Arc::new(LogicalPlan::new(PlanNode::Join {
                left: Arc::clone(left),
                right: Arc::clone(right),
                kind: JoinKind::Inner,
                condition: JoinCondition::On(Arc::clone(on)),
            }))
        };
        Some(joined(&joined(x, other, on), y, inner_on))
    }

    /// What the aggregate reads apart from its calls' arguments.
    fn read_by_aggregate(&self) -> Attrs {
        let mut read = Attrs::default();
        for k in self.keys {
            references_into(k, &mut read);
        }
        let none = lit(Literal::Null(None));
        for e in self.outputs {
            references_into(&without_calls(e, &none), &mut read);
        }
        read
    }

    /// What the join's output must keep apart from the arguments, walking the
    /// spine down; an error when an argument is computed or renamed on the way.
    fn read_above(&self, args: &Attrs) -> Result<Attrs, String> {
        if self
            .keys
            .iter()
            .chain(self.outputs)
            .any(|e| has_subquery(e) || has_outer_reference(e))
        {
            return Err("the aggregate holds a subquery or an outer reference".to_owned());
        }
        // A key evaluated once per partial group, not once per joined row, groups and counts differently
        // (`GROUP BY rand(0)`).
        if self
            .keys
            .iter()
            .chain(self.outputs)
            .any(|e| !is_deterministic(e))
        {
            return Err(
                "a grouping key or an output of the aggregate is nondeterministic".to_owned(),
            );
        }
        let mut read = self.read_by_aggregate();
        for node in &self.spine {
            read = read_below(node, &read, args)?;
        }
        Ok(read)
    }
}

/// A call and the same function merging its states.
type Merged = (Arc<Expr>, Arc<Expr>);

/// The state columns of `calls` for a partial aggregate below, and each call
/// as the same function merging them.
fn states_of(
    calls: &[(&Arc<Expr>, &ResolvedFunction)],
    next: &mut u64,
) -> Result<(Vec<BoundColumn>, Vec<Merged>), String> {
    let mut states = Vec::new();
    let mut merged = Vec::with_capacity(calls.len());
    for (c, f) in calls {
        let raw = f
            .args
            .first()
            .and_then(|a| data_type(a))
            .unwrap_or(DataType::Long);
        let columns = partial_state_columns(f, &raw, AttrId(*next))
            .ok_or_else(|| format!("{} exports no states", f.id.name()))?;
        *next = next.saturating_add(columns.len() as u64);
        let mut upper = ResolvedFunction::clone(f);
        upper.args = vec![resolved(ResolvedExpr::StateInput {
            columns: columns.iter().map(column).collect(),
            raw_type: raw,
        })];
        merged.push((Arc::clone(c), resolved(ResolvedExpr::Function(upper))));
        states.extend(columns);
    }
    Ok((states, merged))
}

/// Whether `p` is a table read whole, under projections and under filters
/// that only say a key of the join is not NULL (`keys`, from [`equi_keys`]).
///
/// Such a filter is what inferred join filters add to a dimension (#598). It
/// keeps every row the inner equi-join can match, so its runtime filter
/// prunes nothing a NULL key would not lose anyway, and the reason to refuse
/// a filtered dimension does not hold (TPC-DS q11, q74 and q04's `customer`).
/// A not-NULL filter on any other column (`d.attr IS NOT NULL` on a sparse
/// column) or on a null-safe (`<=>`) key, where a NULL key does match, prunes
/// rows the join would keep: that dimension is filtered, unless the column is
/// one of the scan's whose statistics count no nulls (`nulls == Some(0)`; an
/// unknown count does not do), so the filter drops no row. Those columns
/// collect in `not_null` on the way down and are checked at the scan. Since
/// `ShareLiteralInstances` merges q04/q11/q74's years into one body, the
/// `customer_id` equality between the years reaches the body as
/// `isnotnull(c_customer_id)`, a column without nulls.
///
/// This only decides whether the rule fires: the filter stays in the plan
/// (the other side is kept as it is), so statistics that are stale or wrong
/// can choose a slower plan but never change the rows.
fn read_whole(p: &LogicalPlan, keys: &Attrs, not_null: &Attrs, stats: &dyn Statistics) -> bool {
    match &p.node {
        // A projection renaming a key or a not-NULL column (`c#1 AS c#2`)
        // tests it under its input's id below it; a `Shift` renumbers ids
        // only (a shared scan's other readers).
        PlanNode::Project { input, exprs } => read_whole(
            input,
            &below_project(exprs, keys),
            &below_project(exprs, not_null),
            stats,
        ),
        PlanNode::Shift { input, offset } => {
            match (below_shift(*offset, keys), below_shift(*offset, not_null)) {
                (Some(k), Some(n)) => read_whole(input, &k, &n, stats),
                _ => false,
            }
        }
        PlanNode::Filter { input, predicate } => {
            let mut below = not_null.clone();
            for c in conjuncts(predicate) {
                match not_null_of(&c) {
                    Some(id) if keys.contains(&id) => {}
                    Some(id) => {
                        below.insert(id);
                    }
                    None => return false,
                }
            }
            read_whole(input, keys, &below, stats)
        }
        PlanNode::Scan(scan) => {
            not_null.is_empty() || {
                let table = stats.table(scan);
                not_null.iter().all(|id| {
                    scan.output.iter().find(|c| c.id == *id).is_some_and(|c| {
                        table.as_ref().is_some_and(|t| {
                            t.columns.get(&c.name).is_some_and(|s| s.nulls == Some(0))
                        })
                    })
                })
            }
        }
        _ => false,
    }
}

/// Whether `p` is grouped by some of `keys` (a `PartialAggregate` or a plain
/// `GROUP BY` / `DISTINCT` whose bare-column keys are all among them, read
/// through filters, renaming projections and `Shift`s): its rows are already
/// distinct on `keys`, so an aggregate on them below the join reduces nothing.
/// Without this the gate, which reads the fewest groups the keys can make,
/// would push one over a grouped subquery, and a second one over its own
/// partial on the next optimization.
fn grouped_within(p: &LogicalPlan, keys: &[BoundColumn]) -> bool {
    let ids: Attrs = keys.iter().map(|k| k.id).collect();
    grouped_on(p, &ids)
}

/// [`grouped_within`] over the key ids `keys`.
fn grouped_on(p: &LogicalPlan, keys: &Attrs) -> bool {
    let column = |e: &Arc<Expr>| match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
        _ => None,
    };
    match &p.node {
        PlanNode::Filter { input, .. } => grouped_on(input, keys),
        PlanNode::Project { input, exprs } => grouped_on(input, &below_project(exprs, keys)),
        PlanNode::Shift { input, offset } => {
            below_shift(*offset, keys).is_some_and(|below| grouped_on(input, &below))
        }
        PlanNode::PartialAggregate { keys: grouped, .. } => grouped
            .iter()
            .all(|g| column(g).is_some_and(|id| keys.contains(&id))),
        // Each key's output: the key column itself, or a rename of it.
        PlanNode::Aggregate {
            grouping: Grouping::GroupBy(grouped),
            aggregates,
            ..
        } => {
            !grouped.is_empty()
                && grouped.iter().all(|g| {
                    column(g).is_some_and(|id| {
                        aggregates.iter().any(|e| match &e.node {
                            ExprNode::Resolved(ResolvedExpr::Column(c)) => {
                                c.id == id && keys.contains(&c.id)
                            }
                            ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) => {
                                column(expr) == Some(id) && keys.contains(&output.id)
                            }
                            _ => false,
                        })
                    })
                })
        }
        _ => false,
    }
}

/// The ids `keys` (outputs of a projection of `exprs`) name below it: a key the
/// projection renames (`c#1 AS c#2`) is its input column; any other keeps its
/// id, which a computed column does not have below (so nothing below matches
/// it).
fn below_project(exprs: &[Arc<Expr>], keys: &Attrs) -> Attrs {
    keys.iter()
        .map(|id| {
            exprs
                .iter()
                .find_map(|e| match &e.node {
                    ExprNode::Resolved(ResolvedExpr::Alias { expr, output })
                        if output.id == *id =>
                    {
                        match &expr.node {
                            ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
                            _ => None,
                        }
                    }
                    _ => None,
                })
                .unwrap_or(*id)
        })
        .collect()
}

/// The ids `keys` (outputs of a `Shift`) name below it: each less the offset,
/// or `None` for an id below it (not one the `Shift` makes).
fn below_shift(offset: u64, keys: &Attrs) -> Option<Attrs> {
    keys.iter()
        .map(|id| id.0.checked_sub(offset).map(AttrId))
        .collect()
}

/// The column `isnotnull(c)` tests.
fn not_null_of(e: &Expr) -> Option<AttrId> {
    match builtin(e) {
        Some((Builtin::IsNotNull, [a], _)) => match &a.node {
            ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
            _ => None,
        },
        _ => None,
    }
}

/// The columns of `cols` that a plain (not null-safe) equality conjunct of
/// `on` compares directly: a NULL there never matches.
fn equi_keys(on: &Arc<Expr>, cols: &[BoundColumn]) -> Attrs {
    let mut out = Attrs::default();
    for c in conjuncts(on) {
        if let Some((Builtin::Eq, args, _)) = builtin(&c) {
            for a in args {
                if let ExprNode::Resolved(ResolvedExpr::Column(col)) = &a.node
                    && contains(cols, col.id)
                {
                    out.insert(col.id);
                }
            }
        }
    }
    out
}

/// The inputs and condition of an inner join on a deterministic condition
/// without subqueries.
fn inner_join(p: &LogicalPlan) -> Option<(&Arc<LogicalPlan>, &Arc<LogicalPlan>, &Arc<Expr>)> {
    match &p.node {
        PlanNode::Join {
            left,
            right,
            kind: JoinKind::Inner,
            condition: JoinCondition::On(on),
        } if is_deterministic(on) && !has_subquery(on) => Some((left, right, on)),
        _ => None,
    }
}

/// What `node`'s input must provide, apart from the arguments, given what is
/// read of `node`. An item nothing reads goes (this runs before pruning).
fn read_below(node: &LogicalPlan, read: &Attrs, args: &Attrs) -> Result<Attrs, String> {
    let mut below = Attrs::default();
    let mut item = |out: &BoundColumn, values: &[&Arc<Expr>]| -> Result<(), String> {
        // An argument's id must pass through unchanged in every value, also
        // where something above reads it too.
        if args.contains(&out.id) && !values.iter().all(|v| is_column(v, out.id)) {
            return Err(format!(
                "the argument {} is computed between the aggregate and its new input",
                out.name
            ));
        }
        if !read.contains(&out.id) {
            return Ok(());
        }
        for v in values {
            if has_subquery(v) || has_outer_reference(v) {
                return Err(
                    "a projection between the aggregate and its new input holds a subquery"
                        .to_owned(),
                );
            }
            if !is_deterministic(v) {
                return Err(
                    "a projection between the aggregate and its new input is nondeterministic"
                        .to_owned(),
                );
            }
            references_into(v, &mut below);
        }
        Ok(())
    };
    match &node.node {
        PlanNode::Project { exprs, .. } => {
            for e in exprs {
                let out = output_of(e)
                    .ok_or("an unnamed projection between the aggregate and its new input")?;
                item(out, &[e])?;
            }
        }
        PlanNode::Expand {
            projections,
            output,
            ..
        } => {
            for (i, out) in output.iter().enumerate() {
                let values: Vec<&Arc<Expr>> = projections.iter().filter_map(|p| p.get(i)).collect();
                item(out, &values)?;
            }
        }
        _ => return Err("not a projection".to_owned()),
    }
    Ok(below)
}

/// `node` over `input`, without the items `read` drops and with `states`.
fn rebuilt(
    node: &LogicalPlan,
    input: Arc<LogicalPlan>,
    read: &Attrs,
    states: &[BoundColumn],
) -> Result<Arc<LogicalPlan>, String> {
    let state_columns: Vec<Arc<Expr>> = states.iter().map(column).collect();
    let next = match &node.node {
        PlanNode::Project { exprs, .. } => {
            let mut kept: Vec<Arc<Expr>> = exprs
                .iter()
                .filter(|e| output_of(e).is_some_and(|out| read.contains(&out.id)))
                .cloned()
                .collect();
            kept.extend(state_columns);
            PlanNode::Project { input, exprs: kept }
        }
        PlanNode::Expand {
            projections,
            output,
            ..
        } => {
            let at: Vec<usize> = (0..output.len())
                .filter(|&i| read.contains(&output[i].id))
                .collect();
            PlanNode::Expand {
                input,
                projections: projections
                    .iter()
                    .map(|p| {
                        at.iter()
                            .filter_map(|&i| p.get(i).cloned())
                            .chain(state_columns.iter().cloned())
                            .collect()
                    })
                    .collect(),
                output: at
                    .iter()
                    .map(|&i| output[i].clone())
                    .chain(states.iter().cloned())
                    .collect(),
            }
        }
        _ => return Err("not a projection".to_owned()),
    };
    Ok(Arc::new(LogicalPlan::new(next).with_origin(node.origin)))
}

/// What the gates read.
#[derive(Debug, Clone, Copy)]
struct Gates {
    /// `S`'s rows.
    rows: f64,
    /// The join's rows.
    joined: f64,
    /// `S`'s groups, at most: the product of the keys' distinct counts.
    most_groups: f64,
    /// `S`'s groups, at least: the largest distinct count of one key.
    least_groups: f64,
    /// Keys beyond the join's own.
    extra: usize,
    /// Which of the two bounds the reduction gate reads.
    bound: GroupsBound,
}

impl Gates {
    fn check(self) -> Result<(), String> {
        if self.joined < MIN_RETENTION * self.rows {
            return Err(format!("retention below {MIN_RETENTION}: {self}"));
        }
        // The product of the keys' distinct counts is an upper bound (it
        // assumes the keys independent); the largest one is a lower bound.
        // Reading the lower bound, only a gate that it fails refuses:
        // correlated keys (a customer and the dates of their tickets, TPC-DS
        // q38/q87) reduce far more than the product says, and an input that
        // does not reduce is caught at run time where a thread-local table
        // has a fixed index (it turns append-only, `rowtable.rs`). Growing
        // tables (deterministic mode) never do: they read the product.
        let groups = match self.bound {
            GroupsBound::Least => self.least_groups,
            GroupsBound::Product => self.most_groups,
        };
        if self.rows < MIN_REDUCTION * groups {
            return Err(format!("reduction below {MIN_REDUCTION}: {self}"));
        }
        if self.extra > MAX_EXTRA_KEYS {
            return Err(format!("more than {MAX_EXTRA_KEYS} extra key: {self}"));
        }
        Ok(())
    }
}

impl std::fmt::Display for Gates {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "rows {:.0}, joined {:.0}, groups {:.0} to {:.0}, extra keys {}",
            self.rows, self.joined, self.least_groups, self.most_groups, self.extra
        )
    }
}

/// Whether `t` is or holds (in an array, map or struct) a floating point
/// type, whose `-0.0` and `0.0` compare equal but read differently.
pub(crate) fn contains_floating(t: &DataType) -> bool {
    match t {
        DataType::Float | DataType::Double => true,
        DataType::Array(a) => contains_floating(a.element_type()),
        DataType::Map(m) => contains_floating(m.key_type()) || contains_floating(m.value_type()),
        DataType::Struct(s) => s.fields().iter().any(|f| contains_floating(f.data_type())),
        _ => false,
    }
}

/// The combined distinct count of `keys` limited to the side's rows, or which
/// key's count is only a guess.
pub(crate) fn groups_of(keys: &[BoundColumn], side: &RelStats) -> Result<f64, String> {
    let mut groups = 1.0_f64;
    for k in keys {
        // Values that compare equal but can be told apart above the join (`-0.0` and `0.0`, strings equal under a
        // collation) would merge in the partial aggregate.
        if contains_floating(&k.data_type) || k.data_type.contains_collation() {
            return Err(format!(
                "{} is a floating point or collated key: equal values can still differ above the join",
                k.name
            ));
        }
        let known = side.cols.get(&k.id).filter(|c| c.ndv_known());
        let Some(c) = known else {
            return Err(format!("the distinct count of {} is a guess", k.name));
        };
        groups *= c.ndv;
    }
    Ok(groups.min(side.rows))
}

/// The largest distinct count of one of `keys` limited to the side's rows: the
/// fewest groups the keys can make. Read after [`groups_of`], which refuses a
/// key whose count is a guess.
pub(crate) fn least_groups_of(keys: &[BoundColumn], side: &RelStats) -> f64 {
    keys.iter()
        .filter_map(|k| side.cols.get(&k.id).filter(|c| c.ndv_known()))
        .map(|c| c.ndv)
        .fold(1.0_f64, f64::max)
        .min(side.rows)
}

/// Whether `e` may raise under ANSI, where exact decimal arithmetic
/// ([`exact_decimal`]), alone or as an argument of `coalesce`, raises on no
/// row.
fn raises_beyond_exact_decimal(e: &Expr) -> bool {
    if exact_decimal(e) {
        return false;
    }
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => raises_beyond_exact_decimal(expr),
        ExprNode::Resolved(ResolvedExpr::Function(f))
            if f.kind == FunctionKind::Scalar
                && f.filter.is_none()
                && matches!(&f.id, FunctionId::Registry { name, .. } if name == "coalesce") =>
        {
            f.args.iter().any(|a| raises_beyond_exact_decimal(a))
        }
        _ => may_raise(e, true),
    }
}

/// Why `f` cannot run below the join, on a side with these statistics.
///
/// With `same_rows` the call runs on exactly the rows the aggregate above
/// reads (below an `Expand`, which drops none), so an argument may also be
/// exact decimal arithmetic ([`exact_decimal`], under `coalesce` too: q67's
/// `coalesce(price * quantity, 0)`), which raises on no row. Below a join,
/// where the join may drop rows Spark evaluated the argument on, an argument
/// that raises on no row is just as safe: [`decimal_never_raises`] (exact
/// decimal arithmetic and its division by a whole literal, TPC-DS q04).
pub(crate) fn refusal_of_call(
    f: &ResolvedFunction,
    side: &RelStats,
    null_supplying: bool,
    same_rows: bool,
) -> Result<(), String> {
    let name = f.id.name();
    if f.args.iter().any(|a| {
        !is_deterministic(a)
            || has_subquery(a)
            || has_outer_reference(a)
            || is_state(a)
            || if same_rows {
                raises_beyond_exact_decimal(a)
            } else {
                may_raise(a, true) && !decimal_never_raises(a)
            }
    }) {
        return Err(format!("{name}'s argument can raise or is not plain"));
    }
    if !f.deterministic {
        return Err(format!("{name} is nondeterministic"));
    }
    if null_supplying && (f.args.is_empty() || !f.args.iter().all(|a| under_casts(a).is_some())) {
        return Err(format!(
            "{name} on the null-supplying side counts unmatched rows"
        ));
    }
    let arg = f.args.first();
    let source = arg.map(|a| source_type(a));
    let order_free = match (name, &source) {
        ("count", _) => true,
        ("sum", Some(Some(t))) => small_integral(t) || decimal_fits(t),
        ("avg" | "mean", Some(Some(t))) if decimal_fits(t) => true,
        ("avg" | "mean", Some(Some(t))) if small_integral(t) => {
            arg.is_some_and(|a| avg_is_exact(a, t, side))
        }
        ("min" | "max", Some(Some(t))) => matches!(
            t,
            DataType::Byte
                | DataType::Short
                | DataType::Integer
                | DataType::Long
                | DataType::Decimal(_)
                | DataType::Date
                | DataType::Timestamp
                | DataType::TimestampNtz
                | DataType::String
        ),
        _ => false,
    };
    if !order_free {
        let over = match &source {
            Some(Some(t)) => t.to_string(),
            Some(None) => "an argument of unknown type".to_owned(),
            None => "no argument".to_owned(),
        };
        return Err(format!(
            "{name} over {over} can depend on the order of its rows"
        ));
    }
    // The registry's other aggregates, `DISTINCT`, `FILTER`, ordered sets.
    let raw = source.flatten().unwrap_or(DataType::Long);
    if f.kind != FunctionKind::Aggregate || partial_state_columns(f, &raw, AttrId(0)).is_none() {
        return Err(format!("{name} exports no states"));
    }
    Ok(())
}

fn small_integral(t: &DataType) -> bool {
    matches!(t, DataType::Byte | DataType::Short | DataType::Integer)
}

fn decimal_fits(t: &DataType) -> bool {
    matches!(t, DataType::Decimal(d) if d.precision() <= 28)
}

/// The type `e` reads, through casts between integers that widen it: their
/// values are the source's.
fn source_type(e: &Expr) -> Option<DataType> {
    if let ExprNode::Cast { expr, to, .. } = &e.node
        && let Some(from) = data_type(expr)
        && widens(&from, to)
    {
        return source_type(expr);
    }
    data_type(e)
}

fn widens(from: &DataType, to: &DataType) -> bool {
    let rank = |t: &DataType| match t {
        DataType::Byte => Some(1),
        DataType::Short => Some(2),
        DataType::Integer => Some(3),
        DataType::Long => Some(4),
        _ => None,
    };
    matches!((rank(from), rank(to)), (Some(a), Some(b)) if a <= b)
}

/// Whether every partial sum of `avg(arg)` stays exact in a double.
fn avg_is_exact(arg: &Expr, source: &DataType, side: &RelStats) -> bool {
    let of_type = match source {
        DataType::Byte => 128.0,
        DataType::Short => 32_768.0,
        _ => 2_147_483_648.0,
    };
    let magnitude = under_casts(arg)
        .and_then(|c| side.cols.get(&c.id))
        .and_then(|c| Some(c.min?.abs().max(c.max?.abs())))
        .map_or(of_type, |m: f64| m.min(of_type));
    magnitude * side.rows * ROW_MARGIN < EXACT_DOUBLE
}

/// The column `e` is, through casts.
fn under_casts(e: &Expr) -> Option<&BoundColumn> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c),
        ExprNode::Cast { expr, .. } => under_casts(expr),
        _ => None,
    }
}

fn is_column(e: &Expr, id: AttrId) -> bool {
    matches!(&e.node, ExprNode::Resolved(ResolvedExpr::Column(c)) if c.id == id)
}

pub(crate) fn is_state(e: &Expr) -> bool {
    matches!(&e.node, ExprNode::Resolved(ResolvedExpr::StateInput { .. }))
}

/// The columns of `cols` that an equality conjunct of `on` compares directly.
fn equi_columns(on: &Arc<Expr>, cols: &[BoundColumn]) -> Attrs {
    let mut out = Attrs::default();
    for c in conjuncts(on) {
        if let Some((Builtin::Eq | Builtin::EqNullSafe, args, _)) = builtin(&c) {
            for a in args {
                if let ExprNode::Resolved(ResolvedExpr::Column(col)) = &a.node
                    && contains(cols, col.id)
                {
                    out.insert(col.id);
                }
            }
        }
    }
    out
}

fn contains(cols: &[BoundColumn], id: AttrId) -> bool {
    cols.iter().any(|c| c.id == id)
}

fn attrs_of(p: &LogicalPlan) -> Result<Vec<BoundColumn>, String> {
    p.resolved_output()
        .ok_or_else(|| "a join side without a resolved output".to_owned())
}

fn resolved(r: ResolvedExpr) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(r)))
}

fn is_call(e: &Expr) -> bool {
    matches!(
        &e.node,
        ExprNode::Resolved(ResolvedExpr::Function(f)) if f.kind == FunctionKind::Aggregate
    )
}

/// The aggregate calls under `outputs`, once each.
pub(crate) fn distinct_calls(outputs: &[Arc<Expr>]) -> Vec<(&Arc<Expr>, &ResolvedFunction)> {
    let mut calls: Vec<(&Arc<Expr>, &ResolvedFunction)> = Vec::new();
    for e in outputs {
        let mut stack = vec![e];
        while let Some(x) = stack.pop() {
            match &x.node {
                ExprNode::Resolved(ResolvedExpr::Function(f))
                    if f.kind == FunctionKind::Aggregate =>
                {
                    if !calls.iter().any(|(c, _)| same(c, x)) {
                        calls.push((x, f));
                    }
                }
                _ => x.for_each_child(&mut |c| stack.push(c)),
            }
        }
    }
    calls
}

/// `e` with each call in `merged` replaced.
pub(crate) fn replace_calls(e: &Arc<Expr>, merged: &[(Arc<Expr>, Arc<Expr>)]) -> Arc<Expr> {
    let out = Arc::clone(e).transform_up(&mut |x| {
        Ok::<_, std::convert::Infallible>(if is_call(&x) {
            merged
                .iter()
                .find(|(c, _)| same(c, &x))
                .map_or(x, |(_, m)| Arc::clone(m))
        } else {
            x
        })
    });
    match out {
        Ok(v) => v,
        Err(never) => match never {},
    }
}

/// `e` with each call replaced by `none`.
fn without_calls(e: &Arc<Expr>, none: &Arc<Expr>) -> Arc<Expr> {
    let out = Arc::clone(e).transform_up(&mut |x| {
        Ok::<_, std::convert::Infallible>(if is_call(&x) { Arc::clone(none) } else { x })
    });
    match out {
        Ok(v) => v,
        Err(never) => match never {},
    }
}

#[cfg(test)]
mod tests {
    use super::contains_floating;

    fn floating(t: &str) -> bool {
        krishiv_types::parse_data_type(t).is_ok_and(|t| contains_floating(&t))
    }

    /// A floating point type nested in an array, map or struct counts as one: the executor groups
    /// no such key today, but the rule must not rely on that.
    #[test]
    fn nested_floating_point_types_are_found() {
        for t in [
            "double",
            "float",
            "array<double>",
            "map<int, float>",
            "map<double, int>",
            "struct<a: int, b: array<double>>",
        ] {
            assert!(floating(t), "{t}");
        }
        for t in ["int", "decimal(10,2)", "array<int>", "struct<a: string>"] {
            assert!(
                !floating(t) && krishiv_types::parse_data_type(t).is_ok(),
                "{t}"
            );
        }
    }
}
