// SPDX-License-Identifier: Apache-2.0
//! `classify`: whether a materialized view's query refreshes incrementally, by the operator rule
//! table of design `0.4-M1-incrementalization.md` §2. A pure walk over a resolved plan (no
//! rewrite): the first reason of the highest ADR 0018 precedence in pre-order, else the
//! operator annotations (`recompute_touched_groups`) and the state retention.

use std::collections::HashMap;
use std::sync::Arc;

use krishiv_kernels::hash::routing;
use krishiv_plan::ivm::reason::{
    NonIncrementalOp, OperatorAnnotation, RecomputeCause, RefreshReason, RefreshReasons, Retention,
};
use krishiv_plan::ivm::{counts_matches, is_constant_relation, is_linear};
use krishiv_plan::{
    AttrId, Builtin, Expr, ExprNode, FunctionId, FunctionKind, Grouping, JoinCondition, JoinKind,
    LogicalPlan, Plan, PlanNode, ResolvedExpr, ResolvedFunction, SetOperation, SubqueryKind,
};
use krishiv_types::DataType;

use super::keys;
use super::rewrite::IvmOptions;
use super::{ordered, scalar};
use crate::expr::{self, AddrMap, AddrSet, Attrs};

/// What [`classify`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Classification {
    /// The plan refreshes incrementally.
    Incremental {
        /// The operators that stay incremental but recompute their touched groups, in pre-order.
        annotations: Vec<AnnotatedNode>,
        /// How long the operator state is kept.
        retention: Retention,
    },
    /// Every refresh recomputes the whole result, for this reason.
    Full(RefreshReason),
}

/// An annotation on one operator of the classified plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AnnotatedNode {
    /// The operator's position in a pre-order walk of the plan (children in
    /// [`LogicalPlan::for_each_child`] order, a node shared by two parents counted once, the
    /// plans of subquery expressions right after the node that holds them).
    pub node: usize,
    /// The annotation.
    pub annotation: OperatorAnnotation,
}

/// Classifies `plan`, a resolved plan, by the rule table of design `0.4-M1-incrementalization.md`
/// §2. Never fails: an operator the table does not name is a `non_incremental_operator(<name>)`, so
/// `INCREMENTAL AUTO` always has an answer.
#[must_use]
pub fn classify(plan: &Plan) -> Classification {
    classify_with(plan, &IvmOptions::default())
}

/// [`classify`] for a view with `options`. With a declared `PRIMARY KEY` that holds a key the plan proves unique, a
/// non-deterministic call in a non-key column of the final projection is no reason (design
/// `0.4-M5-serving.md` §3): `ServeIndex` replaces the stored row of each key, so the row a change
/// takes back need not compute to the value it had.
#[must_use]
pub fn classify_with(plan: &Plan, options: &IvmOptions) -> Classification {
    let mut walk = Walk::new(plan.root(), options);
    walk.run(plan.root());
    match walk.reason {
        Some((_, reason)) => Classification::Full(reason),
        None => Classification::Incremental {
            annotations: walk.annotations,
            retention: Retention::Unbounded,
        },
    }
}

/// Every refresh-level reason `plan` has, primary first (ADR 0018 precedence), for `EXPLAIN INCREMENTAL`; empty
/// exactly when [`classify`] says the plan refreshes incrementally. [`classify`] gives the first of them.
#[must_use]
pub fn refresh_reasons(plan: &Plan) -> RefreshReasons {
    refresh_reasons_with(plan, &IvmOptions::default())
}

/// [`refresh_reasons`] for a view with `options`; empty exactly when [`classify_with`] says the plan refreshes
/// incrementally.
#[must_use]
pub fn refresh_reasons_with(plan: &Plan, options: &IvmOptions) -> RefreshReasons {
    let mut walk = Walk::new(plan.root(), options);
    walk.run(plan.root());
    RefreshReasons::new(walk.all)
}

/// A plan node to visit, with the conjuncts of the filters and inner-join conditions directly
/// above it (a comma join's `WHERE` equality makes it an equi-join).
struct Pending<'a> {
    plan: &'a LogicalPlan,
    above: Vec<Arc<Expr>>,
}

#[derive(Default)]
struct Walk<'a> {
    reason: Option<(u8, RefreshReason)>,
    /// Every reason found, in walk order.
    all: Vec<RefreshReason>,
    annotations: Vec<AnnotatedNode>,
    /// The root node's output expressions that may call a non-deterministic function ([`value_columns`]).
    value_columns: AddrSet<Expr>,
    seen: AddrSet<LogicalPlan>,
    next: usize,
    stack: Vec<Pending<'a>>,
}

/// The output expressions of `root` that a declared `PRIMARY KEY` lets call a non-deterministic function: the columns
/// outside the key, when the key holds one the plan proves unique. Only a projection's or an aggregate's own output
/// counts, and an expression that is also a key column or a grouping key does not. Empty without such a key.
fn value_columns(root: &LogicalPlan, options: &IvmOptions) -> AddrSet<Expr> {
    let mut found: AddrSet<Expr> = AddrSet::default();
    let Some(pk) = &options.primary_key else {
        return found;
    };
    let (exprs, grouping) = match &root.node {
        PlanNode::Project { exprs, .. } => (exprs, None),
        PlanNode::Aggregate {
            grouping,
            aggregates,
            ..
        } => (aggregates, Some(grouping)),
        _ => return found,
    };
    if !keys::holds_unique_key(pk, &keys::unique_keys(root)) {
        return found;
    }
    let columns = || exprs.iter().map(Arc::as_ptr).enumerate();
    found.extend(columns().filter(|(i, _)| !pk.contains(i)).map(|(_, e)| e));
    for (_, key) in columns().filter(|(i, _)| pk.contains(i)) {
        found.remove(&key);
    }
    for key in grouping.and_then(grouping_exprs).into_iter().flatten() {
        found.remove(&std::ptr::from_ref(key));
    }
    found
}

/// Whether `f` may stand in a value column of a keyed view: a scalar call, but not `monotonically_increasing_id`,
/// whose ids start again at every refresh and would repeat those of stored rows.
fn is_value_call(f: &ResolvedFunction) -> bool {
    f.kind == FunctionKind::Scalar
        && !f
            .id
            .name()
            .eq_ignore_ascii_case("monotonically_increasing_id")
}

impl<'a> Walk<'a> {
    fn new(root: &LogicalPlan, options: &IvmOptions) -> Self {
        Self {
            value_columns: value_columns(root, options),
            ..Self::default()
        }
    }

    fn run(&mut self, root: &'a LogicalPlan) {
        self.stack.push(Pending {
            plan: root,
            above: Vec::new(),
        });
        while let Some(Pending { plan, above }) = self.stack.pop() {
            if !self.seen.insert(std::ptr::from_ref(plan)) {
                continue;
            }
            let id = self.next;
            self.next += 1;
            self.node(id, plan, above);
        }
    }

    fn found(&mut self, reason: RefreshReason) {
        let rank = reason.precedence();
        if !self.all.contains(&reason) {
            self.all.push(reason.clone());
        }
        if self.reason.as_ref().is_none_or(|(best, _)| rank < *best) {
            self.reason = Some((rank, reason));
        }
    }

    fn operator(&mut self, op: NonIncrementalOp) {
        self.found(RefreshReason::NonIncrementalOperator(op));
    }

    fn node(&mut self, id: usize, plan: &'a LogicalPlan, above: Vec<Arc<Expr>>) {
        // Inputs are pushed first and the node's subquery plans last, so those pop first.
        let mut inputs: Vec<Pending<'a>> = Vec::new();
        let mut pass_through = |c: &'a Arc<LogicalPlan>, above: Vec<Arc<Expr>>| {
            inputs.push(Pending { plan: c, above });
        };
        match &plan.node {
            PlanNode::Filter { input, predicate } => {
                let mut kept = above;
                kept.extend(expr::conjuncts(predicate));
                pass_through(input, kept);
            }
            PlanNode::Join {
                left,
                right,
                kind,
                condition,
            } => {
                // Conjuncts above or on an inner or cross join also hold for the rows of the joins under it. A
                // preserved side's rows need not meet the condition, so an outer, semi, anti or existence join
                // has the equalities of its own condition for a key, and no other join sees them.
                let passes = matches!(kind, JoinKind::Inner | JoinKind::Cross);
                let mut conds = if passes { above } else { Vec::new() };
                if let JoinCondition::On(on) = condition {
                    conds.extend(expr::conjuncts(on));
                }
                match join_op(*kind, left, right) {
                    Some(op) => {
                        self.operator(op);
                        pass_through(left, Vec::new());
                        pass_through(right, Vec::new());
                    }
                    None => {
                        // The join's arrangement key: both sides of each equality.
                        self.route(equi_sides(left, right, &conds));
                        let below = if passes { conds } else { Vec::new() };
                        pass_through(left, below.clone());
                        pass_through(right, below);
                    }
                }
            }
            PlanNode::Aggregate {
                grouping,
                aggregates,
                ..
            } => {
                let group_keys: Vec<&Expr> = match grouping_exprs(grouping) {
                    Some(keys) => keys.collect(),
                    None => {
                        self.operator(NonIncrementalOp::UnroutableKeyType);
                        Vec::new()
                    }
                };
                self.route(group_keys.iter().copied().chain(distinct_args(aggregates)));
                self.aggregate(id, &group_keys, aggregates);
                plan.for_each_child(&mut |c| pass_through(c, Vec::new()));
            }
            // A window's partitions are recomputed when a row of theirs changes. The ranking join
            // (`NEAREST BY`) is one: a window ranks the candidates of each left row, whose id is
            // the partition key; the pairing below it is judged as the join it is.
            PlanNode::Window { partition_by, .. } => {
                self.route(partition_by.iter().map(AsRef::as_ref));
                self.annotations.push(AnnotatedNode {
                    node: id,
                    annotation: OperatorAnnotation::RecomputeTouchedGroups(
                        RecomputeCause::WindowPartition,
                    ),
                });
                plan.for_each_child(&mut |c| pass_through(c, Vec::new()));
            }
            // A deterministic function over groups is called again with the rows of each touched group.
            // Any other one keeps the full refresh of `node_op`: it could give an unchanged group new rows.
            PlanNode::GroupMap { keys, udf, .. } if udf.deterministic => {
                self.route(keys.iter().map(AsRef::as_ref));
                self.annotations.push(AnnotatedNode {
                    node: id,
                    annotation: OperatorAnnotation::RecomputeTouchedGroups(
                        RecomputeCause::GroupedMap,
                    ),
                });
                plan.for_each_child(&mut |c| pass_through(c, Vec::new()));
            }
            PlanNode::PartialAggregate {
                keys, aggregates, ..
            } => {
                let group_keys: Vec<&Expr> = keys.iter().map(AsRef::as_ref).collect();
                self.route(group_keys.iter().copied().chain(distinct_args(aggregates)));
                self.aggregate(id, &group_keys, aggregates);
                plan.for_each_child(&mut |c| pass_through(c, Vec::new()));
            }
            PlanNode::Distinct { input } => {
                match input.resolved_output() {
                    Some(columns) => self.route_types(columns.iter().map(|c| Some(&c.data_type))),
                    None => self.operator(NonIncrementalOp::UnroutableKeyType),
                }
                pass_through(input, Vec::new());
            }
            PlanNode::Limit { .. } | PlanNode::Offset { .. } if ordered::top_n(plan).is_some() => {
                plan.for_each_child(&mut |c| pass_through(c, Vec::new()));
            }
            node @ PlanNode::AsOfJoin {
                left,
                right,
                condition,
                ..
            } if ordered::maintains_as_of(node) => {
                let mut conds = Vec::new();
                if let JoinCondition::On(on) = condition {
                    conds.extend(expr::conjuncts(on));
                }
                self.route(equi_sides(left, right, &conds));
                pass_through(left, Vec::new());
                pass_through(right, Vec::new());
            }
            // A round is the term applied to the round before, so a change of one round gives the
            // change of the next. A limit counts rows over the rounds, in their order.
            PlanNode::UnionLoop {
                id: loop_id,
                recursive,
                limit,
                ..
            } => {
                if limit.is_some() || !strict(recursive, *loop_id) {
                    self.operator(NonIncrementalOp::RecursiveCte);
                }
                plan.for_each_child(&mut |c| pass_through(c, Vec::new()));
            }
            node => {
                if let Some(op) = node_op(node) {
                    self.operator(op);
                }
                plan.for_each_child(&mut |c| pass_through(c, Vec::new()));
            }
        }
        let mut subqueries: Vec<&'a LogicalPlan> = Vec::new();
        let in_filter = matches!(
            plan.node,
            PlanNode::Filter { .. } | PlanNode::Join { .. } | PlanNode::AsOfJoin { .. }
        );
        plan.for_each_expr(&mut |e| {
            let e: &'a Expr = e;
            // Node 0 is the root; a node below it may share an expression with it.
            let value_column = id == 0 && self.value_columns.contains(&std::ptr::from_ref(e));
            self.expression(plan, e, in_filter, value_column, &mut subqueries);
        });
        self.stack.extend(inputs.into_iter().rev());
        self.stack
            .extend(subqueries.into_iter().rev().map(|plan| Pending {
                plan,
                above: Vec::new(),
            }));
    }

    /// The reasons inside one expression of `node`: clock calls, nondeterministic calls and
    /// subqueries (whose plans go to `subqueries`). `in_filter`: the expression decides which
    /// rows pass (a filter or join condition), so a clock call is a temporal filter. `value_column`: the expression
    /// may call a non-deterministic function outside an aggregate call ([`value_columns`]).
    fn expression(
        &mut self,
        node: &LogicalPlan,
        e: &'a Expr,
        in_filter: bool,
        value_column: bool,
        subqueries: &mut Vec<&'a LogicalPlan>,
    ) {
        // (expression, under an odd number of NOTs through AND/OR only: De Morgan keeps an
        // operand's polarity, so `NOT (x IN (q) AND y)` holds `NOT x IN (q)`; in a value column
        // and under scalar calls only)
        let mut stack: Vec<(&'a Expr, bool, bool)> = vec![(e, false, value_column)];
        while let Some((x, negated, value)) = stack.pop() {
            match &x.node {
                ExprNode::Subquery { kind, plan } => {
                    let op = match kind {
                        SubqueryKind::Exists | SubqueryKind::In(_) if negated => {
                            Some(NonIncrementalOp::AntiJoin)
                        }
                        SubqueryKind::Exists | SubqueryKind::In(_) => {
                            Some(NonIncrementalOp::SemiJoin)
                        }
                        // A correlated scalar subquery decorrelates to a left outer join, an
                        // uncorrelated one to a join with its one row,
                        // which refreshes when it always has that row.
                        SubqueryKind::Scalar if expr::has_outer_reference(x) => {
                            Some(NonIncrementalOp::OuterJoin)
                        }
                        SubqueryKind::Scalar if scalar::joinable(node, plan) => None,
                        SubqueryKind::Scalar => Some(NonIncrementalOp::CrossJoin),
                        // A table argument: the table function holding it decides.
                        _ => None,
                    };
                    if let Some(op) = op {
                        self.operator(op);
                    }
                    subqueries.push(plan);
                }
                ExprNode::Resolved(ResolvedExpr::Function(f)) if is_clock(f) => {
                    self.found(if in_filter {
                        RefreshReason::NonIncrementalOperator(NonIncrementalOp::TemporalFilter)
                    } else {
                        RefreshReason::TimeDependentProjection
                    });
                }
                ExprNode::Resolved(ResolvedExpr::Function(f))
                    if !f.deterministic && !(value && is_value_call(f)) =>
                {
                    self.found(RefreshReason::NonDeterministicExpression);
                }
                // An unresolved call: nothing says it is deterministic.
                ExprNode::Function(_) => self.found(RefreshReason::NonDeterministicExpression),
                _ => {}
            }
            let polarity = match &x.node {
                ExprNode::Resolved(ResolvedExpr::Function(f)) => match f.id {
                    FunctionId::Builtin(Builtin::Not) => !negated,
                    FunctionId::Builtin(Builtin::And | Builtin::Or) => negated,
                    _ => false,
                },
                _ => false,
            };
            // The input of an aggregate call is no output column.
            let value = value
                && match &x.node {
                    ExprNode::Resolved(ResolvedExpr::Function(f)) => f.kind == FunctionKind::Scalar,
                    _ => true,
                };
            if !matches!(x.node, ExprNode::Subquery { .. }) {
                x.for_each_child(&mut |c| stack.push((c, polarity, value)));
            }
        }
    }

    /// The `norm()` part of a stateful operator's state key, `keys`: its routing key and, for a `DISTINCT`
    /// call, the call's arguments. `unroutable_key_type` when no version of `H_kg` routes one of its types
    /// (a variant, a geometry or geography, alone or nested), or the type is unknown.
    fn route<'e>(&mut self, keys: impl IntoIterator<Item = &'e Expr>) {
        let types: Vec<Option<DataType>> = keys.into_iter().map(Expr::resolved_type).collect();
        self.route_types(types.iter().map(Option::as_ref));
    }

    fn route_types<'t>(&mut self, mut types: impl Iterator<Item = Option<&'t DataType>>) {
        if !types.all(|t| t.is_some_and(|t| routing::key_group_version([&t.to_arrow()]).is_some()))
        {
            self.operator(NonIncrementalOp::UnroutableKeyType);
        }
    }

    /// The aggregate calls of an aggregate node (node `id`): a call with no retractable
    /// accumulator makes the plan `non_linear_aggregate`; float and order-dependent calls
    /// annotate the node.
    fn aggregate(&mut self, id: usize, group_keys: &[&Expr], aggregates: &'a [Arc<Expr>]) {
        match aggregate_causes(group_keys, aggregates) {
            Some(calls) => {
                self.annotations
                    .extend(calls.causes.into_iter().map(|cause| AnnotatedNode {
                        node: id,
                        annotation: OperatorAnnotation::RecomputeTouchedGroups(cause),
                    }));
            }
            None => self.operator(NonIncrementalOp::NonLinearAggregate),
        }
    }
}

/// What an aggregate node's calls need (design §2): see [`aggregate_causes`].
pub(crate) struct AggregateCalls {
    /// The recompute causes, sorted by name and without repeats (empty: every call has an
    /// invertible accumulator).
    pub(crate) causes: Vec<RecomputeCause>,
    /// Whether the node has a call other than a collated group key's representative: without
    /// one it is a `SELECT DISTINCT` or a `GROUP BY` with no aggregate call (`IncDistinct`).
    pub(crate) has_call: bool,
}

/// The calls of an aggregate node grouped by `group_keys`, or `None` when a call has no
/// retractable accumulator (`non_linear_aggregate`). The rule `incrementalize` also reads, so the
/// two agree.
///
/// `any_value(c)` beside a group key `__collation_key(c, _)` is the representative the
/// optimizer's collation pass emits for a collated group key (Spark's `RewriteGroupByCollation`
/// `First(c)`): it is no user call and needs no recompute, since the operator stores the emitted
/// representative per group (design §3, r6 R1), so CREATE on the analysed plan and refresh on the
/// optimized plan classify alike.
pub(crate) fn aggregate_causes(
    group_keys: &[&Expr],
    aggregates: &[Arc<Expr>],
) -> Option<AggregateCalls> {
    let mut causes: Vec<RecomputeCause> = Vec::new();
    let mut linear = true;
    let mut has_call = false;
    let mut stack: Vec<&Expr> = aggregates.iter().map(AsRef::as_ref).collect();
    while let Some(x) = stack.pop() {
        match &x.node {
            ExprNode::Subquery { .. } => continue,
            ExprNode::Resolved(ResolvedExpr::Function(f)) if f.kind == FunctionKind::Aggregate => {
                if is_key_representative(f, group_keys) {
                    continue;
                }
                has_call = true;
                match aggregate_rule(f) {
                    Rule::Linear => {}
                    Rule::Recompute(cause) => {
                        if !causes.contains(&cause) {
                            causes.push(cause);
                        }
                    }
                    Rule::NonLinear => linear = false,
                }
                // An aggregate's arguments hold no aggregate call (the analyzer refuses one).
                continue;
            }
            _ => {}
        }
        x.for_each_child(&mut |c| stack.push(c));
    }
    causes.sort_by_key(|c| c.as_str());
    linear.then_some(AggregateCalls { causes, has_call })
}

/// Whether `f` is the representative of one of `group_keys` (see [`represents`]).
fn is_key_representative(f: &ResolvedFunction, group_keys: &[&Expr]) -> bool {
    group_keys.iter().any(|k| represents(f, k))
}

/// Whether `f` is the representative of the collated group key `key`: `any_value(c)` with `key` =
/// `__collation_key(c, _)` (after the optimizer's collation pass) or `key` = `c` with a collated type
/// (before it). The output of that call is the group's stored representative, the value the group key's
/// output column shows (design §3 r6 R1), so a user's `any_value` of the key value and the call the pass
/// emits for the key's output classify alike before and after the pass subset (see [`aggregate_causes`]).
/// A key without a collation is not matched: its `any_value` is not always the key (a float key is
/// normalized, its input values are not).
pub(crate) fn represents(f: &ResolvedFunction, key: &Expr) -> bool {
    let [arg] = f.args.as_slice() else {
        return false;
    };
    let keyed = match &key.node {
        ExprNode::Resolved(ResolvedExpr::Function(k)) if k.id.name() == "__collation_key" => {
            k.args.first().is_some_and(|c| expr::same(c, arg))
        }
        _ => expr::same(key, arg) && crate::collation_keys::collated(key),
    };
    f.kind == FunctionKind::Aggregate
        && f.id.name() == "any_value"
        && !f.distinct
        && f.filter.is_none()
        && f.within_group.is_empty()
        && keyed
}

/// Every grouping expression of `grouping` (all of them for `ROLLUP`, `CUBE` and grouping sets); `None` for a
/// grouping form this build does not know.
pub(crate) fn grouping_exprs(grouping: &Grouping) -> Option<impl Iterator<Item = &Expr>> {
    let exprs = match grouping {
        Grouping::GroupBy(e) | Grouping::Rollup(e) | Grouping::Cube(e) => e,
        Grouping::GroupingSets { exprs, .. } => exprs,
        _ => return None,
    };
    Some(exprs.iter().map(AsRef::as_ref))
}

/// The arguments of the `DISTINCT` aggregate calls of `aggregates`: part of `DistinctOp`'s state key with the
/// group key.
fn distinct_args(aggregates: &[Arc<Expr>]) -> impl Iterator<Item = &Expr> {
    let mut out: Vec<&Expr> = Vec::new();
    let mut stack: Vec<&Expr> = aggregates.iter().map(AsRef::as_ref).collect();
    while let Some(x) = stack.pop() {
        match &x.node {
            ExprNode::Subquery { .. } => continue,
            ExprNode::Resolved(ResolvedExpr::Function(f)) if f.kind == FunctionKind::Aggregate => {
                if f.distinct {
                    out.extend(f.args.iter().map(AsRef::as_ref));
                }
                continue;
            }
            _ => {}
        }
        x.for_each_child(&mut |c| stack.push(c));
    }
    out.into_iter()
}

/// Both sides of each equality conjunct of `conds` that joins `left` to `right`: the join's arrangement keys.
fn equi_sides<'e>(
    left: &LogicalPlan,
    right: &LogicalPlan,
    conds: &'e [Arc<Expr>],
) -> Vec<&'e Expr> {
    let (Some(l), Some(r)) = (attrs(left), attrs(right)) else {
        return Vec::new();
    };
    conds
        .iter()
        .filter(|c| is_equi(c, &l, &r))
        .filter_map(|c| expr::builtin(c).map(|(_, args, _)| args))
        .flat_map(|args| args.iter().map(AsRef::as_ref))
        .collect()
}

/// How a subtree of a recursive term reads the previous round.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reads {
    /// Not at all.
    No,
    /// It has no rows when the previous round has none, and its rows change with that round's
    /// row by row.
    Strict,
    /// In any other way.
    Other,
}

/// Whether the recursive term `term` of the loop `id` reads the previous round strictly, so that
/// the rounds end where the changes do: through row-by-row operators and inner or cross joins.
/// A reference to a `WITH` definition reads what the definition reads: the analyzer reads the round
/// through one. Iterative, and a shared subtree is judged once.
fn strict(term: &LogicalPlan, id: u32) -> bool {
    let mut known: AddrMap<LogicalPlan, Reads> = AddrMap::default();
    let mut definitions: HashMap<Vec<AttrId>, *const LogicalPlan> = HashMap::new();
    let mut stack = vec![(term, false)];
    while let Some((plan, inputs_known)) = stack.pop() {
        let at = std::ptr::from_ref(plan);
        if known.contains_key(&at) {
            continue;
        }
        if !inputs_known {
            if let PlanNode::WithCte { ctes, .. } = &plan.node {
                for c in ctes {
                    let Some(output) = c.plan.resolved_output() else {
                        return false;
                    };
                    let output = output.into_iter().map(|c| c.id).collect();
                    definitions.insert(output, Arc::as_ptr(&c.plan));
                }
            }
            stack.push((plan, true));
            // The first child on top: definitions are judged before what refers to them.
            let first = stack.len();
            plan.for_each_child(&mut |c| stack.push((c.as_ref(), false)));
            stack[first..].reverse();
            continue;
        }
        let (mut any, mut all, mut other) = (false, true, false);
        plan.for_each_child(&mut |c| {
            let reads = known.get(&Arc::as_ptr(c)).copied();
            any |= reads != Some(Reads::No);
            all &= reads == Some(Reads::Strict);
            other |= !matches!(reads, Some(Reads::No | Reads::Strict));
        });
        let mut subquery = false;
        plan.for_each_expr(&mut |e| subquery |= expr::has_subquery(e));
        let reads = match &plan.node {
            PlanNode::UnionLoopRef { id: read, .. } if *read == id => Reads::Strict,
            // Only what the query reads counts, not a definition it leaves unused.
            PlanNode::WithCte { input, .. } => known
                .get(&Arc::as_ptr(input))
                .copied()
                .unwrap_or(Reads::Other),
            // One defined outside the loop does not read its rounds.
            PlanNode::CteRef(r) => definitions.get(&r.source).map_or(Reads::No, |definition| {
                known.get(definition).copied().unwrap_or(Reads::Other)
            }),
            // A subquery's plan may read the round, whatever the inputs read.
            _ if other || subquery => Reads::Other,
            _ if !any => Reads::No,
            // A branch that does not read the round gives its rows in every round.
            PlanNode::Union { .. } if !all => Reads::Other,
            PlanNode::Join {
                kind: JoinKind::Inner | JoinKind::Cross,
                ..
            } => Reads::Strict,
            node if is_linear(node) => Reads::Strict,
            _ => Reads::Other,
        };
        known.insert(at, reads);
    }
    known.get(&std::ptr::from_ref(term)) == Some(&Reads::Strict)
}

/// The reason a node that is neither a filter, a join nor an aggregate does not refresh
/// incrementally, or `None` when it is linear or keeps no state.
fn node_op(node: &PlanNode) -> Option<NonIncrementalOp> {
    let other = |name: &str| Some(NonIncrementalOp::Other(name.to_owned()));
    match node {
        // Linear, a constant input, or no operator at run time. A sort without a limit is
        // dropped: a table has no order.
        PlanNode::Scan(_)
        | PlanNode::OneRowRelation
        | PlanNode::InlineTable { .. }
        | PlanNode::Range { .. }
        | PlanNode::Project { .. }
        | PlanNode::Union { .. }
        | PlanNode::Distinct { .. }
        | PlanNode::Expand { .. }
        | PlanNode::Generate { .. }
        | PlanNode::ReplicateRows { .. }
        | PlanNode::Sort { .. }
        | PlanNode::SubqueryAlias { .. }
        | PlanNode::WithCte { .. }
        | PlanNode::CteRef(_)
        | PlanNode::UnionLoop { .. }
        | PlanNode::UnionLoopRef { .. }
        | PlanNode::Shift { .. }
        | PlanNode::Hint { .. }
        | PlanNode::JoinHint { .. }
        | PlanNode::ColumnNames { .. }
        | PlanNode::Repartition { .. }
        | PlanNode::SecurityBarrier { .. } => None,
        PlanNode::Limit { input, .. }
        | PlanNode::Offset { input, .. }
        | PlanNode::Tail { input, .. } => Some(if is_sorted(input) {
            NonIncrementalOp::SortLimit
        } else {
            NonIncrementalOp::Limit
        }),
        PlanNode::AsOfJoin { .. } => Some(NonIncrementalOp::AsOfJoin),
        // A deterministic call in `FROM` reads no row: a constant relation.
        PlanNode::PythonTableFunction { .. } if is_constant_relation(node) => None,
        PlanNode::MapPartitions { .. }
        | PlanNode::GroupMap { .. }
        | PlanNode::CoGroupMap { .. }
        | PlanNode::PythonTableFunction { .. } => Some(NonIncrementalOp::PythonUdtf),
        PlanNode::SetOp { op, .. } => Some(match op {
            SetOperation::Intersect => NonIncrementalOp::SemiJoin,
            SetOperation::Except => NonIncrementalOp::AntiJoin,
        }),
        PlanNode::Sample { .. } => other("sample"),
        PlanNode::TableFunction { .. } => other("table_function"),
        PlanNode::CollectMetrics { .. } => other("collect_metrics"),
        PlanNode::MetricViewRead { .. } => other("metric_view"),
        // Unresolved forms the analyzer rewrites (`Read`, `Pivot`, `Zip`, ...) and nodes added later.
        _ => other("unresolved_or_unknown_operator"),
    }
}

/// Whether a limit's input is a sort, through projections and aliases (Spark's
/// `TakeOrderedAndProject` shapes).
fn is_sorted(mut plan: &LogicalPlan) -> bool {
    loop {
        match &plan.node {
            PlanNode::Sort { .. } => return true,
            PlanNode::Project { input, .. } | PlanNode::SubqueryAlias { input, .. } => plan = input,
            _ => return false,
        }
    }
}

/// The reason a join does not refresh incrementally, or `None`: an inner or cross join with an equality is a delta
/// join on that key and without one each change meets the whole other side; an outer, semi, anti or existence join
/// counts each row's matches. A `Single` join raises on a second match, which no count does.
fn join_op(kind: JoinKind, left: &LogicalPlan, right: &LogicalPlan) -> Option<NonIncrementalOp> {
    let other = |name: &str| Some(NonIncrementalOp::Other(name.to_owned()));
    match kind {
        kind if matches!(kind, JoinKind::Inner | JoinKind::Cross) || counts_matches(kind) => {
            if attrs(left).is_none() || attrs(right).is_none() {
                return other("unresolved_join");
            }
            None
        }
        JoinKind::Single => Some(NonIncrementalOp::OuterJoin),
        JoinKind::LateralInner | JoinKind::LateralLeft => other("lateral_join"),
        _ => other("unknown_join"),
    }
}

fn attrs(plan: &LogicalPlan) -> Option<Attrs> {
    Some(plan.resolved_output()?.into_iter().map(|c| c.id).collect())
}

/// Whether `c` is `x = y` or `x <=> y` with `x` reading only one side and `y` only the other.
fn is_equi(c: &Expr, left: &Attrs, right: &Attrs) -> bool {
    let Some((op, [x, y], _)) = expr::builtin(c) else {
        return false;
    };
    if !matches!(op, Builtin::Eq | Builtin::EqNullSafe) {
        return false;
    }
    let (x, y) = (expr::references(x), expr::references(y));
    let within = |a: &Attrs, side: &Attrs| !a.is_empty() && a.is_subset(side);
    (within(&x, left) && within(&y, right)) || (within(&x, right) && within(&y, left))
}

/// The clock functions: a query reading one changes its result as time passes, with no change in
/// its sources.
pub(super) fn is_clock(f: &ResolvedFunction) -> bool {
    match f.id.name().to_ascii_lowercase().as_str() {
        "current_date" | "curdate" | "current_timestamp" | "now" | "localtimestamp"
        | "current_time" => true,
        "unix_timestamp" | "to_unix_timestamp" => f.args.is_empty(),
        _ => false,
    }
}

enum Rule {
    Linear,
    Recompute(RecomputeCause),
    NonLinear,
}

/// Design §2's aggregate rows, plus MIN and MAX (ADR 0017 update 2026-12-23), which recompute the
/// touched groups, as do the percentiles, the approximate aggregates and the bit and boolean folds:
/// the group's stored rows give the value again. An aggregate whose answer may depend on the order
/// it reads its rows in (ties of `max_by` and `mode`, the approximate percentile's summary) reads
/// them in the state's canonical order, so equal states give equal values. Anything not named
/// (sketch buffers, UDAFs, ...) is non-linear.
fn aggregate_rule(f: &ResolvedFunction) -> Rule {
    // A sum of an argument of unknown type is recomputed, which is always right.
    let known_arg = || f.args.first().and_then(|a| expr::data_type(a)).is_some();
    let mean_arg = || {
        f.args
            .first()
            .and_then(|a| expr::data_type(a))
            .is_some_and(|t| {
                matches!(
                    t,
                    DataType::Byte
                        | DataType::Short
                        | DataType::Integer
                        | DataType::Long
                        | DataType::Float
                        | DataType::Double
                        | DataType::Decimal(_)
                )
            })
    };
    match f.id {
        FunctionId::Registry { .. } | FunctionId::Builtin(_) => {
            match f.id.name().to_ascii_lowercase().as_str() {
                "count" | "count_if" | "regr_count" => Rule::Linear,
                // Integral and decimal sums are exact. Spark 4.2.0's value depends on the input
                // order and partitioning only when a partial sum leaves the result type's range;
                // `IncAggregateOp`'s range guard then emits the exact sum, a value Spark gives for
                // some order (design §2, r6), and counts the group. A floating-point sum is kept exactly
                // and rounded once when it is read (ADR 0017, update 2026-10-17 item 1); Spark rounds at
                // every addition, so its last digits depend on the input order.
                "sum" | "try_sum" => {
                    if known_arg() {
                        Rule::Linear
                    } else {
                        Rule::Recompute(RecomputeCause::FloatAggregate)
                    }
                }
                // The mean of integers or decimals is their exact sum divided by the count. Spark adds
                // integers as doubles (`Average.sumDataType`), so past 2^53 its value depends on the
                // input order (Spark 4.2.0: avg(bigint) over [2^53, 1, 1] and [1, 1, 2^53] differ in
                // the last digit): there the range guard counts the group.
                "avg" | "mean" | "try_avg" => {
                    if mean_arg() {
                        Rule::Linear
                    } else {
                        Rule::Recompute(RecomputeCause::FloatAggregate)
                    }
                }
                "var_pop" | "var_samp" | "variance" | "stddev" | "stddev_pop" | "stddev_samp"
                | "std" | "covar_pop" | "covar_samp" | "corr" | "skewness" | "kurtosis"
                | "regr_avgx" | "regr_avgy" | "regr_intercept" | "regr_r2" | "regr_slope"
                | "regr_sxx" | "regr_sxy" | "regr_syy" | "__product" => {
                    Rule::Recompute(RecomputeCause::FloatAggregate)
                }
                "first" | "first_value" | "last" | "last_value" | "any_value" | "collect_list"
                | "collect_set" | "array_agg" | "listagg" | "string_agg" | "max_by" | "min_by"
                | "mode" | "approx_percentile" | "percentile_approx" | "histogram_numeric"
                | "approx_top_k" => Rule::Recompute(RecomputeCause::OrderDependentAggregate),
                "min"
                | "max"
                | "median"
                | "percentile"
                | "percentile_cont"
                | "percentile_disc"
                | "approx_count_distinct"
                | "bit_and"
                | "bit_or"
                | "bit_xor"
                | "bool_and"
                | "bool_or"
                | "every"
                | "some"
                | "any" => Rule::Recompute(RecomputeCause::NonLinearAggregate),
                _ => Rule::NonLinear,
            }
        }
        _ => Rule::NonLinear,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use krishiv_plan::ivm::reason::{NonIncrementalOp, RefreshReason};
    use krishiv_plan::{Builtin, Expr, Literal, LogicalPlan, Plan, PlanNode, SubqueryKind};
    use krishiv_types::DataType;

    use super::{Classification, classify};
    use crate::expr::{call, lit};

    fn exists() -> Arc<Expr> {
        Arc::new(Expr::subquery(
            SubqueryKind::Exists,
            LogicalPlan::new(PlanNode::OneRowRelation),
        ))
    }

    fn not(e: Arc<Expr>) -> Arc<Expr> {
        call(Builtin::Not, vec![e], DataType::Boolean)
    }

    fn both(op: Builtin, e: Arc<Expr>) -> Arc<Expr> {
        call(op, vec![e, lit(Literal::Boolean(true))], DataType::Boolean)
    }

    fn reason(predicate: Arc<Expr>) -> Classification {
        let filter = LogicalPlan::new(PlanNode::Filter {
            input: Arc::new(LogicalPlan::new(PlanNode::OneRowRelation)),
            predicate,
        });
        classify(&Plan::try_new(filter).expect("plan"))
    }

    /// A subquery the analyzer left in a predicate (review b71015fac N5): `NOT` flips its join
    /// through `AND`/`OR` (De Morgan) and through nothing else.
    #[test]
    fn negation_reaches_a_subquery_through_and_or() {
        let full = |op| Classification::Full(RefreshReason::NonIncrementalOperator(op));
        let (semi, anti) = (NonIncrementalOp::SemiJoin, NonIncrementalOp::AntiJoin);
        let cases = [
            (exists(), full(semi.clone())),
            (not(exists()), full(anti.clone())),
            (not(both(Builtin::And, exists())), full(anti.clone())),
            (not(both(Builtin::Or, not(exists()))), full(semi.clone())),
            (both(Builtin::And, not(exists())), full(anti)),
            (not(not(exists())), full(semi.clone())),
            (
                not(call(Builtin::IsNull, vec![exists()], DataType::Boolean)),
                full(semi),
            ),
        ];
        for (i, (predicate, want)) in cases.into_iter().enumerate() {
            assert_eq!(reason(predicate), want, "case {i}");
        }
    }
}
