// SPDX-License-Identifier: Apache-2.0
//! Predicate pushdown: filters move below projections, aggregates (onto
//! their grouping keys), sorts, aliases, CTE bodies, self-join instances and
//! joins; inner-join filters become join conditions; join conditions on one
//! side move into that side; outer joins whose null rows a filter rejects
//! become inner (or one-sided) joins.
//!
//! Only deterministic predicates move, and only the deterministic prefix of
//! a conjunction (a nondeterministic predicate must see the rows it saw
//! before).
//!
//! A security barrier (design `P3-E14-security-barrier.md` §5) takes a conjunct in only when it
//! is leakproof and a trial push brings it to rest in a `Filter` directly over a scan; anything
//! else stays above the barrier as written. Inside a barrier the push runs **guarded**: a conjunct
//! leaves the node it sits above only in a leakproof form ([`Guard::admit`], checked on the form
//! after each hand-off's rewrite), so nothing that is not leakproof moves below or joins the
//! policy's filter. A new arm that moves a conjunct calls `admit`.

use crate::expr::AttrMap;
use std::sync::Arc;

use krishiv_plan::{
    AttrId, Builtin, Expr, ExprNode, Grouping, JoinCondition, JoinKind, Literal, LogicalPlan, Plan,
    PlanNode, ResolvedExpr, leakproof,
};

use crate::dag::with_input;
use crate::expr::{
    Attrs, and_all, builtin, call, conjuncts, has_aggregate, has_outer_reference, has_subquery,
    implied, is_deterministic, lit, references, same, strip_alias, substitute, unshift,
};
use crate::fold::fold;
use crate::stats::{cse_definitions, reads_cse, resolve_cse};
use krishiv_types::DataType;

/// How a push treats the conjuncts it moves.
#[derive(Default)]
struct Guard {
    /// Guarded (under a security barrier): a conjunct leaves the node it sits above only in a
    /// leakproof form.
    on: bool,
    /// A barrier's trial: the forms the tried conjunct took on its way down (by address).
    moving: Vec<Arc<Expr>>,
    /// Whether the tried conjunct came to rest anywhere but in a `Filter` directly over a scan.
    residue: bool,
}

impl Guard {
    fn guarded() -> Self {
        Self {
            on: true,
            ..Self::default()
        }
    }

    fn trial(c: &Arc<Expr>) -> Self {
        Self {
            on: true,
            moving: vec![Arc::clone(c)],
            residue: false,
        }
    }

    /// Whether `e`, the form a conjunct takes after a hand-off, may leave the node it sits above.
    /// Rules have no configuration, so ANSI on: the conservative side.
    fn admit(&self, e: &Expr) -> bool {
        !self.on || leakproof(e, true)
    }

    fn is_moving(&self, e: &Arc<Expr>) -> bool {
        self.moving.iter().any(|m| Arc::ptr_eq(m, e))
    }

    /// `to` is a form of `from` (rewritten at a hand-off, or implied by it).
    fn carry(&mut self, from: &Arc<Expr>, to: &Arc<Expr>) {
        if self.is_moving(from) && !self.is_moving(to) {
            self.moving.push(Arc::clone(to));
        }
    }

    /// `preds` come to rest in a `Filter` over `below`.
    fn rest(&mut self, below: &LogicalPlan, preds: &[Arc<Expr>]) {
        if !matches!(below.node, PlanNode::Scan(_)) && preds.iter().any(|p| self.is_moving(p)) {
            self.residue = true;
        }
    }

    /// `p` comes to rest in a join condition.
    fn rest_in_join(&mut self, p: &Arc<Expr>) {
        if self.is_moving(p) {
            self.residue = true;
        }
    }
}

/// The rule at a `Filter`: pushes its conjuncts down; drops true and
/// duplicate conjuncts.
pub(crate) fn push_filter(node: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    push_filter_with(node, &mut Guard::default())
}

/// [`push_filter`] on a `Filter` under a security barrier: guarded.
pub(crate) fn push_filter_guarded(node: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    push_filter_with(node, &mut Guard::guarded())
}

fn push_filter_with(node: Arc<LogicalPlan>, g: &mut Guard) -> Arc<LogicalPlan> {
    let PlanNode::Filter { input, predicate } = &node.node else {
        return node;
    };
    let original = conjuncts(predicate);
    let (below, rest) = push(input, conjuncts(&null_to_false(predicate)), g);
    let rest = dedupe(rest);
    let same_preds =
        rest.len() == original.len() && rest.iter().zip(&original).all(|(a, b)| Arc::ptr_eq(a, b));
    if Arc::ptr_eq(&below, input) && same_preds {
        return node;
    }
    wrap(below, rest, &node, g)
}

/// The rule at a `Filter`: the outer join under a chain of filters becomes the join type those
/// filters allow (an outer side whose all-NULL rows some conjunct rejects is no longer preserved),
/// and nothing else moves. Join ordering and restriction leave filters like that (an equality
/// implied across two joins over the outer join below); this lets the order-and-restrict loop turn
/// the join inner before its last ordering, without running the rewrite batch every round.
pub(crate) fn eliminate_outer_joins(node: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    /// The filters from `p` down to an outer join, read as `push` reads them: the top filter
    /// gives the deterministic prefix of its conjuncts, and only a filter that is deterministic
    /// as a whole is looked through (a nondeterministic predicate must see the rows it saw
    /// before, so the join under it keeps its kind).
    fn go(p: &Arc<LogicalPlan>, preds: &mut Vec<Arc<Expr>>, top: bool) -> Option<Arc<LogicalPlan>> {
        match &p.node {
            PlanNode::Filter { input, predicate } => {
                if top {
                    preds.extend(
                        conjuncts(&null_to_false(predicate))
                            .into_iter()
                            .take_while(|c| is_deterministic(c)),
                    );
                } else if is_deterministic(predicate) {
                    preds.extend(conjuncts(predicate));
                } else {
                    return None;
                }
                let below = go(input, preds, false)?;
                Some(Arc::new(
                    LogicalPlan::new(PlanNode::Filter {
                        input: below,
                        predicate: Arc::clone(predicate),
                    })
                    .with_origin(p.origin),
                ))
            }
            PlanNode::Join {
                left,
                right,
                kind: kind @ (JoinKind::LeftOuter | JoinKind::RightOuter | JoinKind::FullOuter),
                condition,
            } => {
                let narrowed = eliminate_outer(*kind, preds, left, right, &ids(left), &ids(right));
                (narrowed != *kind).then(|| {
                    Arc::new(
                        LogicalPlan::new(PlanNode::Join {
                            left: Arc::clone(left),
                            right: Arc::clone(right),
                            kind: narrowed,
                            condition: condition.clone(),
                        })
                        .with_origin(p.origin),
                    )
                })
            }
            _ => None,
        }
    }
    if !matches!(node.node, PlanNode::Filter { .. }) {
        return node;
    }
    go(&node, &mut Vec::new(), true).unwrap_or(node)
}

/// A predicate in a filter or join condition: a NULL operand of its
/// `and`/`or` tree acts as false (Spark's `ReplaceNullWithFalseInPredicate`),
/// so the tree folds further. `predicate` itself when there is none.
fn null_to_false(predicate: &Arc<Expr>) -> Arc<Expr> {
    let Some((op @ (Builtin::And | Builtin::Or), [a, b], _)) = builtin(predicate) else {
        return match &predicate.node {
            ExprNode::Literal(Literal::Null(_)) => lit(Literal::Boolean(false)),
            _ => Arc::clone(predicate),
        };
    };
    let (x, y) = (null_to_false(a), null_to_false(b));
    if Arc::ptr_eq(&x, a) && Arc::ptr_eq(&y, b) {
        return Arc::clone(predicate);
    }
    fold(&call(op, vec![x, y], DataType::Boolean))
}

/// The rule at an as-of `Join`: its `ON` conjuncts that read only the right input filter it
/// below (they only narrow the rows the nearest one is taken from), for inner and left outer;
/// those that read only the left input move into it for an inner join (a left row they reject
/// has no match). The match itself never moves.
pub(crate) fn push_as_of_condition(node: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    let PlanNode::AsOfJoin {
        left,
        right,
        kind,
        condition: JoinCondition::On(cond),
        as_of,
    } = &node.node
    else {
        return node;
    };
    let (lo, ro) = (ids(left), ids(right));
    let to_left = *kind == JoinKind::Inner;
    let (mut l, mut r, mut stay) = (Vec::new(), Vec::new(), Vec::new());
    for c in conjuncts(cond) {
        let refs = local(&c, &lo, &ro);
        if !is_deterministic(&c) || has_subquery(&c) || refs.is_empty() {
            stay.push(c);
        } else if refs.is_subset(&ro) {
            r.push(c);
        } else if to_left && refs.is_subset(&lo) {
            l.push(c);
        } else {
            stay.push(c);
        }
    }
    if l.is_empty() && r.is_empty() {
        return node;
    }
    let condition = and_all(stay).map_or(JoinCondition::None, JoinCondition::On);
    Arc::new(
        LogicalPlan::new(PlanNode::AsOfJoin {
            left: into(left, l, &mut Guard::default()),
            right: into(right, r, &mut Guard::default()),
            kind: *kind,
            condition,
            as_of: Arc::clone(as_of),
        })
        .with_origin(node.origin),
    )
}

/// The rule at a `Join`: moves one-sided condition conjuncts into the side
/// they read, where the join type allows.
pub(crate) fn push_join_condition(node: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    push_join_condition_with(node, &mut Guard::default())
}

/// [`push_join_condition`] on a join under a security barrier: guarded.
pub(crate) fn push_join_condition_guarded(node: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    push_join_condition_with(node, &mut Guard::guarded())
}

fn push_join_condition_with(node: Arc<LogicalPlan>, g: &mut Guard) -> Arc<LogicalPlan> {
    let PlanNode::Join {
        left,
        right,
        kind,
        condition: JoinCondition::On(cond),
    } = &node.node
    else {
        return node;
    };
    let (lo, ro) = (ids(left), ids(right));
    let (to_left, to_right) = match kind {
        JoinKind::Inner | JoinKind::Cross | JoinKind::LeftSemi => (true, true),
        JoinKind::LeftOuter | JoinKind::Single | JoinKind::LeftAnti | JoinKind::Existence(_) => {
            (false, true)
        }
        JoinKind::RightOuter => (true, false),
        _ => (false, false),
    };
    let simplified = null_to_false(cond);
    let (mut l, mut r, mut stay) = (Vec::new(), Vec::new(), Vec::new());
    for c in conjuncts(&simplified) {
        let refs = local(&c, &lo, &ro);
        if !is_deterministic(&c) || !g.admit(&c) {
            stay.push(c);
        } else if to_left && refs.is_subset(&lo) {
            l.push(c);
        } else if to_right && refs.is_subset(&ro) {
            r.push(c);
        } else {
            stay.push(c);
        }
    }
    if l.is_empty() && r.is_empty() && Arc::ptr_eq(&simplified, cond) {
        return node;
    }
    let (left, right) = (into(left, l, g), into(right, r, g));
    join(&node, left, right, *kind, stay)
}

/// The rule at an inner or cross `Join`, run once before the rewrite batch:
/// filters each input with what the condition's disjunctions imply on it
/// alone (`(a1 and b1) or (a2 and b2)` adds `a1 or a2` below the join, as
/// Spark's `PushExtraPredicateThroughJoin` does). A disjunction moved from a
/// `WHERE` into a join gets them as it moves (`push_join`); one written in
/// `ON` gets them here. Join ordering divides them out of the disjunction's
/// selectivity, so both kinds must have them. Once only: the disjunction
/// stays in the condition, so a fixed point would add them again.
pub(crate) fn imply_join_condition(node: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    let PlanNode::Join {
        left,
        right,
        kind: kind @ (JoinKind::Inner | JoinKind::Cross),
        condition: JoinCondition::On(cond),
    } = &node.node
    else {
        return node;
    };
    let (mut l, mut r) = (Vec::new(), Vec::new());
    for c in conjuncts(cond).iter().filter(|c| is_deterministic(c)) {
        l.extend(implied_by_input(c, left));
        r.extend(implied_by_input(c, right));
    }
    if l.is_empty() && r.is_empty() {
        return node;
    }
    // A side that already holds what is implied stays the same relation:
    // rebuilt, it would no longer be shared with its other readers, and pruning
    // could then narrow the copies apart.
    let g = &mut Guard::default();
    let (new_left, new_right) = (
        unless_equal(left, into(left, l, g)),
        unless_equal(right, into(right, r, g)),
    );
    if Arc::ptr_eq(&new_left, left) && Arc::ptr_eq(&new_right, right) {
        return node;
    }
    join(&node, new_left, new_right, *kind, conjuncts(cond))
}

/// `side` with `preds` pushed into it as far as legal, without a
/// structural comparison (`unless_equal` clones and encodes both plans):
/// for callers that only pass predicates `side` does not already imply, so
/// the result differs (a duplicate the pushdown drops leaves a structurally
/// equal copy, which the caller must tolerate).
pub(crate) fn into_side_new(side: &Arc<LogicalPlan>, preds: Vec<Arc<Expr>>) -> Arc<LogicalPlan> {
    into(side, preds, &mut Guard::default())
}

/// `node`, a join, over new inputs with the condition `cond`.
pub(crate) fn rebuild_join(
    node: &Arc<LogicalPlan>,
    left: Arc<LogicalPlan>,
    right: Arc<LogicalPlan>,
    kind: JoinKind,
    cond: Vec<Arc<Expr>>,
) -> Arc<LogicalPlan> {
    join(node, left, right, kind, cond)
}

/// `after`, or `before` when the two are structurally equal.
fn unless_equal(before: &Arc<LogicalPlan>, after: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    if Arc::ptr_eq(before, &after) {
        return after;
    }
    let plan = |p: &Arc<LogicalPlan>| Plan::try_new(LogicalPlan::clone(p)).ok();
    match (plan(before), plan(&after)) {
        (Some(a), Some(b)) if a.structurally_eq(&b) => Arc::clone(before),
        _ => after,
    }
}

/// Pushes `preds` (over `plan`'s output) into `plan` as far as legal.
/// Returns the new plan and the predicates that stay above it, in order.
fn push(
    plan: &Arc<LogicalPlan>,
    preds: Vec<Arc<Expr>>,
    g: &mut Guard,
) -> (Arc<LogicalPlan>, Vec<Arc<Expr>>) {
    let split = preds
        .iter()
        .position(|p| !is_deterministic(p))
        .unwrap_or(preds.len());
    let mut movable = preds;
    let fixed = movable.split_off(split);
    if movable.is_empty() {
        return (Arc::clone(plan), fixed);
    }
    let (out, mut stay) = match &plan.node {
        PlanNode::Filter { input, predicate } if is_deterministic(predicate) => {
            // Guarded, a conjunct that is not leakproof neither joins this filter nor crosses it.
            let (admitted, held): (Vec<_>, Vec<_>) = movable.into_iter().partition(|p| g.admit(p));
            if admitted.is_empty() {
                (Arc::clone(plan), held)
            } else {
                let mut all = conjuncts(predicate);
                all.extend(admitted);
                let (below, rest) = push(input, all, g);
                (wrap(below, dedupe(rest), plan, g), held)
            }
        }
        PlanNode::SecurityBarrier { input, .. } => barrier(plan, input, movable),
        PlanNode::Project { input, exprs } if exprs.iter().all(|e| is_deterministic(e)) => {
            // A common-subexpression projection is opaque to predicate
            // pushdown: pushing anything below it would evaluate the
            // shared expression again at each use (substituting a
            // `cse_*` reference back) or split the filter, so the next
            // run would return a different plan.
            if cse_outputs(exprs).is_empty() {
                let aliases = alias_map(exprs);
                // A rollup's finalised column (`FinalizeState`, F-C2b) is
                // computed only in this projection: a predicate reading it
                // stays above, as one on a `cse_*` output does.
                let finalised = finalize_outputs(exprs);
                through(plan, input, movable, g, |p| {
                    let refs = references(p);
                    if refs.iter().any(|id| finalised.contains(id)) {
                        return None;
                    }
                    let hits = refs.iter().any(|id| aliases.contains_key(id));
                    (!(hits && has_subquery(p))).then(|| substitute(p, &aliases))
                })
            } else {
                // Nothing moves below it, but a predicate that the filters
                // directly under it already enforce (spelled over the input
                // columns there, over the `cse_*` columns here) adds nothing
                // above: a second `optimize` pass derives such a predicate
                // from the join condition again, and would stack it.
                // Its definitions, and those of the common-subexpression
                // projections in the run of filters under it (a filter that
                // reads a shared expression twice gets its own): never a
                // `cse_*` column from across a join (the nullable side of a
                // join), which is NULL where the join extends, not its
                // definition.
                let mut defs = cse_defs(exprs);
                let mut held: Vec<Arc<Expr>> = Vec::new();
                let mut below = input;
                loop {
                    match &below.node {
                        PlanNode::Filter { input, predicate } => {
                            held.extend(
                                conjuncts(predicate)
                                    .into_iter()
                                    .filter(|c| is_deterministic(c)),
                            );
                            below = input;
                        }
                        PlanNode::Project { input, exprs }
                            if !cse_outputs(exprs).is_empty()
                                && exprs.iter().all(|e| is_deterministic(e)) =>
                        {
                            defs.extend(cse_defs(exprs));
                            below = input;
                        }
                        _ => break,
                    }
                }
                let held: Vec<Arc<Expr>> = held.iter().map(|c| resolve_cse(c, &defs)).collect();
                // The same holds of one enforced further down (a filter below
                // an aggregate on its group key, put there by the first pass).
                movable.retain(|p| {
                    !(is_deterministic(p)
                        && (held.iter().any(|q| same(q, &resolve_cse(p, &defs)))
                            || crate::constraints::enforced_by(plan, p)))
                });
                (Arc::clone(plan), movable)
            }
        }
        PlanNode::Aggregate {
            input,
            grouping: Grouping::GroupBy(keys),
            aggregates,
            unsorted_map_keys_from: _,
        } if !keys.is_empty() && aggregates.iter().all(|e| is_deterministic(e)) => {
            let (own, child) = (ids(plan), ids(input));
            let aliases: AttrMap<Arc<Expr>> = alias_map(aggregates)
                .into_iter()
                .filter(|(_, e)| !has_aggregate(e))
                .collect();
            through(plan, input, movable, g, |p| {
                let refs: Attrs = references(p)
                    .into_iter()
                    .filter(|id| own.contains(id))
                    .collect();
                let grouped = refs
                    .iter()
                    .all(|id| aliases.contains_key(id) || child.contains(id));
                let hits = refs.iter().any(|id| aliases.contains_key(id));
                // A predicate on no column (a folded `false`) commutes too:
                // with grouping keys, no input rows means no groups.
                let constant = || references(p).is_empty() && !has_subquery(p);
                ((!refs.is_empty() || constant()) && grouped && !(hits && has_subquery(p)))
                    .then(|| substitute(p, &aliases))
            })
        }
        PlanNode::Sort { input, .. }
        | PlanNode::SubqueryAlias { input, .. }
        | PlanNode::WithCte { input, .. }
        | PlanNode::JoinHint { input, .. }
        // Spark's `canPushThrough` lists `RepartitionByExpression` (with
        // deterministic expressions; a nondeterministic one is first pulled
        // into a projection below by `PullOutNondeterministic`, so a filter
        // passes it all the same: checked on 4.2.0, a filter above
        // `DISTRIBUTE BY CAST(x AS INT) + rand()` drops the row the cast
        // would fail on). A repartition never changes rows, so the filter
        // moves whatever its expressions are.
        | PlanNode::Repartition { input, .. } => {
            through(plan, input, movable, g, |p| Some(Arc::clone(p)))
        }
        PlanNode::Shift { input, offset } => through(plan, input, movable, g, |p| {
            // The subtree under a shift holds no outer references.
            if has_subquery(p) || has_outer_reference(p) {
                None
            } else {
                unshift(p, *offset)
            }
        }),
        PlanNode::Join {
            left,
            right,
            kind,
            condition,
        } => push_join(plan, left, right, *kind, condition, movable, g),
        // A filter on the left input only: an as-of join's left row keeps or loses its match
        // whatever the other left rows are, so it filters below as above (inner or left outer).
        // Anything reading the right side stays: it would change which row is nearest.
        PlanNode::AsOfJoin {
            left,
            right,
            kind,
            condition,
            as_of,
        } => {
            let lo = ids(left);
            let ro = ids(right);
            // Guarded, a conjunct that is not leakproof stays above (as in `push_join`).
            let (l, stay): (Vec<_>, Vec<_>) = movable
                .into_iter()
                .partition(|p| g.admit(p) && local(p, &lo, &ro).is_subset(&lo));
            if l.is_empty() {
                (Arc::clone(plan), stay)
            } else {
                let out = Arc::new(LogicalPlan::new(PlanNode::AsOfJoin {
                        left: into(left, l, g),
                        right: Arc::clone(right),
                        kind: *kind,
                        condition: condition.clone(),
                        as_of: Arc::clone(as_of),
                    }).with_origin(plan.origin));
                (out, stay)
            }
        }
        // A filter that does not read the event time moves below, so the rows it drops do not
        // advance the watermark; one that does read it stays, as in Spark (real runs:
        // `tests/spark-golden/streaming/watermark/columns-4.2.0.json`, `filters`).
        PlanNode::EventTimeWatermark { input, column, .. } => {
            let time = references(column);
            through(plan, input, movable, g, |p| {
                (references(p).is_disjoint(&time) && !has_subquery(p)).then(|| Arc::clone(p))
            })
        }
        // Into every input of a positional union, rewritten onto that input's
        // columns (Spark's `PushPredicateThroughNonJoin` for `Union`).
        PlanNode::Union {
            inputs,
            by_name: false,
            ..
        } => push_union(plan, inputs, movable, g),
        // A predicate on partitioning columns only keeps or drops whole
        // partitions: it filters below the window (Spark's
        // `PushPredicateThroughNonJoin`, when every partitioning
        // expression is a column).
        PlanNode::Window {
            input,
            partition_by,
            ..
        } if partition_by.iter().all(|e| column_id(e).is_some()) => {
            let keys: Attrs = partition_by.iter().filter_map(|e| column_id(e)).collect();
            through(plan, input, movable, g, |p| {
                let refs = references(p);
                (!refs.is_empty() && refs.is_subset(&keys) && !has_subquery(p))
                    .then(|| Arc::clone(p))
            })
        }
        _ => (Arc::clone(plan), movable),
    };
    stay.extend(fixed);
    (out, stay)
}

/// A barrier's `input` with the conjunct `c` moved into it: only if `c` is leakproof and a guarded
/// trial push brings it to rest in a `Filter` directly over a scan, `None` for any other (a stop
/// part-way, above an inner aggregate or the mask projection, too).
pub(crate) fn moved_into_barrier(
    input: &Arc<LogicalPlan>,
    c: &Arc<Expr>,
) -> Option<Arc<LogicalPlan>> {
    if !leakproof(c, true) {
        return None;
    }
    let mut trial = Guard::trial(c);
    let out = into(input, vec![Arc::clone(c)], &mut trial);
    (!trial.residue).then_some(out)
}

/// `movable` at a security barrier: each conjunct moves into `input` if [`moved_into_barrier`]
/// says so; any other stays above the barrier in its original form. Whether the push outside is
/// guarded does not matter: the trial always is. The barrier notes each one that moved in, also when
/// `input` held the same filter already.
fn barrier(
    plan: &Arc<LogicalPlan>,
    input: &Arc<LogicalPlan>,
    movable: Vec<Arc<Expr>>,
) -> (Arc<LogicalPlan>, Vec<Arc<Expr>>) {
    let mut inner = Arc::clone(input);
    let mut stay = Vec::new();
    let mut moved = Vec::new();
    for c in movable {
        match moved_into_barrier(&inner, &c) {
            Some(out) => {
                inner = out;
                moved.push(c);
            }
            None => stay.push(c),
        }
    }
    if moved.is_empty() {
        return (Arc::clone(plan), stay);
    }
    let mut out = LogicalPlan::clone(plan);
    if let PlanNode::SecurityBarrier {
        input,
        query_filters,
        ..
    } = &mut out.node
    {
        *input = inner;
        for c in moved {
            if !query_filters.iter().any(|f| same_conjunct(f, &c)) {
                query_filters.push(c);
            }
        }
    }
    (Arc::new(out), stay)
}

/// `movable` pushed into each input of a positional union; a predicate with a
/// subquery or an outer reference stays above (it would run once per input),
/// and, guarded, one whose form for some input is not leakproof.
fn push_union(
    plan: &Arc<LogicalPlan>,
    inputs: &[Arc<LogicalPlan>],
    movable: Vec<Arc<Expr>>,
    g: &mut Guard,
) -> (Arc<LogicalPlan>, Vec<Arc<Expr>>) {
    let (down, mut stay): (Vec<_>, Vec<_>) = movable
        .into_iter()
        .partition(|p| !has_subquery(p) && !has_outer_reference(p));
    let out = plan.resolved_output();
    let outs: Option<Vec<_>> = inputs.iter().map(|i| i.resolved_output()).collect();
    let (Some(out), Some(outs)) = (out, outs) else {
        stay.extend(down);
        return (Arc::clone(plan), stay);
    };
    if down.is_empty() || outs.iter().any(|o| o.len() != out.len()) {
        stay.extend(down);
        return (Arc::clone(plan), stay);
    }
    // Each conjunct's form per input.
    let forms: Vec<Vec<Arc<Expr>>> = outs
        .iter()
        .map(|cols| {
            let map: AttrMap<Arc<Expr>> = out
                .iter()
                .zip(cols)
                .map(|(o, c)| {
                    let col = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
                        c.clone(),
                    ))));
                    (o.id, col)
                })
                .collect();
            down.iter().map(|p| fold(&substitute(p, &map))).collect()
        })
        .collect();
    let mut kept = Vec::new();
    for (j, p) in down.into_iter().enumerate() {
        if forms.iter().all(|f| g.admit(&f[j])) {
            for f in &forms {
                g.carry(&p, &f[j]);
            }
            kept.push(j);
        } else {
            stay.push(p);
        }
    }
    if kept.is_empty() {
        return (Arc::clone(plan), stay);
    }
    let pushed = inputs
        .iter()
        .zip(&forms)
        .map(|(input, f)| into(input, kept.iter().map(|&j| Arc::clone(&f[j])).collect(), g))
        .collect::<Vec<_>>();
    // The same node with the new inputs (its origin kept).
    let mut next = pushed.into_iter();
    let union = Arc::clone(plan)
        .map_children(|old| Ok::<_, std::convert::Infallible>(next.next().unwrap_or(old)));
    match union {
        Ok(u) => (u, stay),
        Err(never) => match never {},
    }
}

/// The attribute `e` reads when it is a column.
fn column_id(e: &Expr) -> Option<AttrId> {
    match &e.node {
        krishiv_plan::ExprNode::Resolved(krishiv_plan::ResolvedExpr::Column(c)) => Some(c.id),
        _ => None,
    }
}

/// Moves each predicate `map` accepts below `plan` (onto `input`, rewritten
/// as `map` returns it); the others stay.
fn through(
    plan: &Arc<LogicalPlan>,
    input: &Arc<LogicalPlan>,
    preds: Vec<Arc<Expr>>,
    g: &mut Guard,
    mut map: impl FnMut(&Arc<Expr>) -> Option<Arc<Expr>>,
) -> (Arc<LogicalPlan>, Vec<Arc<Expr>>) {
    let (mut down, mut stay) = (Vec::new(), Vec::new());
    for p in preds {
        // Guarded, the form after the rewrite decides (`mask(x) = '123'`, not `x = '123'`).
        match map(&p).map(|q| fold(&q)) {
            Some(q) if g.admit(&q) => {
                g.carry(&p, &q);
                down.push(q);
            }
            _ => stay.push(p),
        }
    }
    if down.is_empty() {
        return (Arc::clone(plan), stay);
    }
    (with_input(plan, into(input, down, g)), stay)
}

/// `input` with `preds` pushed into it, the rest filtering on top.
fn into(input: &Arc<LogicalPlan>, preds: Vec<Arc<Expr>>, g: &mut Guard) -> Arc<LogicalPlan> {
    if preds.is_empty() {
        return Arc::clone(input);
    }
    let (below, rest) = push(input, preds, g);
    wrap(below, dedupe(rest), input, g)
}

fn push_join(
    plan: &Arc<LogicalPlan>,
    left: &Arc<LogicalPlan>,
    right: &Arc<LogicalPlan>,
    kind: JoinKind,
    condition: &JoinCondition,
    preds: Vec<Arc<Expr>>,
    g: &mut Guard,
) -> (Arc<LogicalPlan>, Vec<Arc<Expr>>) {
    let (lo, ro) = (ids(left), ids(right));
    let original = kind;
    let kind = eliminate_outer(kind, &preds, left, right, &lo, &ro);
    let (mut l, mut r, mut on, mut stay) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for p in preds {
        let refs = local(&p, &lo, &ro);
        // Guarded, a conjunct that is not leakproof stays above the join (it neither enters a
        // side nor joins the condition, where a policy's semi-join may sit).
        if !g.admit(&p) {
            stay.push(p);
            continue;
        }
        match kind {
            JoinKind::Inner | JoinKind::Cross => {
                if refs.is_subset(&lo) {
                    l.push(p);
                } else if refs.is_subset(&ro) {
                    r.push(p);
                } else if has_subquery(&p) {
                    // A join condition holds no subquery: it stays a filter.
                    stay.push(p);
                } else {
                    for (side, out) in [(left, &mut l), (right, &mut r)] {
                        for d in implied_by_input(&p, side) {
                            if g.admit(&d) {
                                g.carry(&p, &d);
                                out.push(d);
                            }
                        }
                    }
                    g.rest_in_join(&p);
                    on.push(p);
                }
            }
            // A filter on the left input only: every left row survives, so
            // it is the same above or below. One that reads `exists` stays.
            JoinKind::Existence(id) if !references(&p).contains(&id) && refs.is_subset(&lo) => {
                l.push(p);
            }
            JoinKind::LeftOuter | JoinKind::Single if refs.is_subset(&lo) => l.push(p),
            JoinKind::RightOuter if refs.is_subset(&ro) => r.push(p),
            JoinKind::LeftSemi | JoinKind::LeftAnti => l.push(p),
            _ => stay.push(p),
        }
    }
    if l.is_empty() && r.is_empty() && on.is_empty() && kind == original {
        return (Arc::clone(plan), stay);
    }
    let mut cond = match condition {
        JoinCondition::On(c) => conjuncts(c),
        _ => Vec::new(),
    };
    cond.extend(on);
    let cond = if cond.iter().any(|p| reads_cse(p)) {
        dedupe_in(cond, &cse_definitions(plan))
    } else {
        dedupe(cond)
    };
    let out = join(plan, into(left, l, g), into(right, r, g), kind, cond);
    (out, stay)
}

/// A join like `node` over new inputs and condition conjuncts; a cross join
/// with a condition becomes an inner join.
fn join(
    node: &Arc<LogicalPlan>,
    left: Arc<LogicalPlan>,
    right: Arc<LogicalPlan>,
    kind: JoinKind,
    cond: Vec<Arc<Expr>>,
) -> Arc<LogicalPlan> {
    let condition = and_all(cond).map_or(JoinCondition::None, JoinCondition::On);
    let kind = match (kind, &condition) {
        (JoinKind::Cross, JoinCondition::On(_)) => JoinKind::Inner,
        _ => kind,
    };
    Arc::new(
        LogicalPlan::new(PlanNode::Join {
            left,
            right,
            kind,
            condition,
        })
        .with_origin(node.origin),
    )
}

/// The join type after a filter `preds` above it: an outer side whose
/// all-NULL rows some predicate rejects is no longer preserved.
fn eliminate_outer(
    kind: JoinKind,
    preds: &[Arc<Expr>],
    left: &LogicalPlan,
    right: &LogicalPlan,
    lo: &Attrs,
    ro: &Attrs,
) -> JoinKind {
    let rejects =
        |side: &LogicalPlan, ids: &Attrs| preds.iter().any(|p| rejects_nulls(p, side, ids));
    match kind {
        JoinKind::LeftOuter if rejects(right, ro) => JoinKind::Inner,
        JoinKind::RightOuter if rejects(left, lo) => JoinKind::Inner,
        JoinKind::FullOuter => match (rejects(left, lo), rejects(right, ro)) {
            (true, true) => JoinKind::Inner,
            (true, false) => JoinKind::LeftOuter,
            (false, true) => JoinKind::RightOuter,
            (false, false) => kind,
        },
        _ => kind,
    }
}

/// Whether `pred` is false or NULL whenever every column of `side` is
/// NULL: it then removes the rows an outer join pads with NULLs.
fn rejects_nulls(pred: &Arc<Expr>, side: &LogicalPlan, ids: &Attrs) -> bool {
    if has_subquery(pred) || !is_deterministic(pred) {
        return false;
    }
    let refs = references(pred);
    if refs.is_disjoint(ids) {
        return false;
    }
    let Some(out) = side.resolved_output() else {
        return false;
    };
    let nulls: AttrMap<Arc<Expr>> = out
        .into_iter()
        .filter(|c| refs.contains(&c.id))
        .map(|c| (c.id, lit(Literal::Null(Some(c.data_type)))))
        .collect();
    matches!(
        fold(&substitute(pred, &nulls)).node,
        ExprNode::Literal(Literal::Null(_) | Literal::Boolean(false))
    )
}

/// What `pred` implies on each input of the inner-join tree under `side`
/// ([`implied`]), one predicate per input that it constrains. Per input,
/// not per side: the inputs stay the same however join ordering regroups
/// the tree, so the filters derived before and after it agree (and
/// optimizing an optimized plan derives nothing new); join ordering
/// divides out exactly these per-input filters.
fn implied_by_input(pred: &Arc<Expr>, side: &Arc<LogicalPlan>) -> Vec<Arc<Expr>> {
    let mut out = Vec::new();
    let mut stack = vec![side];
    while let Some(n) = stack.pop() {
        match &n.node {
            PlanNode::Join {
                left,
                right,
                kind: JoinKind::Inner | JoinKind::Cross,
                condition,
            } if !matches!(condition, JoinCondition::On(c) if !is_deterministic(c)) => {
                stack.push(right);
                stack.push(left);
            }
            PlanNode::Filter { input, predicate } if is_deterministic(predicate) => {
                stack.push(input);
            }
            PlanNode::Project { input, exprs }
                if exprs
                    .iter()
                    .all(|e| matches!(e.node, ExprNode::Resolved(ResolvedExpr::Column(_)))) =>
            {
                stack.push(input);
            }
            _ => out.extend(implied(pred, &ids(n))),
        }
    }
    out
}

/// The output ids of a resolved relation (none for an unresolved one, so
/// nothing moves into it).
pub(crate) fn ids(plan: &LogicalPlan) -> Attrs {
    let mut out = Attrs::default();
    if collect_ids(plan, &mut out) {
        out
    } else {
        Attrs::default()
    }
}

/// Adds `plan`'s output ids to `out`; `false` when the relation is
/// unresolved. The nodes that pass their inputs' columns on are walked
/// (`resolved_output` would clone every column of a join's subtree, again
/// at each join of a chain); the others read their own output.
pub(crate) fn collect_ids(plan: &LogicalPlan, out: &mut Attrs) -> bool {
    match &plan.node {
        PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Offset { input, .. }
        | PlanNode::Tail { input, .. }
        | PlanNode::WithCte { input, .. }
        | PlanNode::JoinHint { input, .. }
        | PlanNode::Repartition { input, .. }
        | PlanNode::EventTimeWatermark { input, .. }
        | PlanNode::StreamDeduplicate { input, .. }
        | PlanNode::Sample { input, .. }
        | PlanNode::ReplicateRows { input, .. } => collect_ids(input, out),
        PlanNode::SubqueryAlias { input, columns, .. } if columns.is_empty() => {
            collect_ids(input, out)
        }
        PlanNode::Join {
            left, right, kind, ..
        } => {
            if !collect_ids(left, out) {
                return false;
            }
            match kind {
                JoinKind::Existence(id) => {
                    out.insert(JoinKind::existence_column(*id).id);
                    collect_ids(right, &mut Attrs::default())
                }
                JoinKind::LeftSemi | JoinKind::LeftAnti => {
                    collect_ids(right, &mut Attrs::default())
                }
                _ => collect_ids(right, out),
            }
        }
        _ => match plan.resolved_output() {
            Some(cols) => {
                out.extend(cols.into_iter().map(|c| c.id));
                true
            }
            None => false,
        },
    }
}

/// The references of `p` among the join's own attributes (outer references
/// to enclosing queries are constants here).
fn local(p: &Expr, lo: &Attrs, ro: &Attrs) -> Attrs {
    references(p)
        .into_iter()
        .filter(|id| lo.contains(id) || ro.contains(id))
        .collect()
}

/// Output id → the expression an alias computes.
pub(crate) fn alias_map(exprs: &[Arc<Expr>]) -> AttrMap<Arc<Expr>> {
    exprs
        .iter()
        .filter_map(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) => {
                Some((output.id, Arc::clone(strip_alias(e))))
            }
            _ => None,
        })
        .collect()
}

/// A common-subexpression projection's definitions: each `cse_*` output id
/// and the expression it names.
pub(crate) fn cse_defs(exprs: &[Arc<Expr>]) -> AttrMap<Arc<Expr>> {
    exprs
        .iter()
        .filter_map(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { expr, output })
                if crate::cse::is_cse_column(output) =>
            {
                Some((output.id, Arc::clone(expr)))
            }
            _ => None,
        })
        .collect()
}

/// The outputs of a common-subexpression projection: its aliases named
/// `cse_<id>` (see `crate::cse`). Predicates on them never move below it.
fn cse_outputs(exprs: &[Arc<Expr>]) -> Attrs {
    exprs
        .iter()
        .filter_map(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { output, .. })
                if crate::cse::is_cse_column(output) =>
            {
                Some(output.id)
            }
            _ => None,
        })
        .collect()
}

/// The outputs of a projection whose definitions hold a `FinalizeState`
/// (F-C2b), which may stand only in a `Project` item: predicates on them never
/// move below it.
fn finalize_outputs(exprs: &[Arc<Expr>]) -> Attrs {
    exprs
        .iter()
        .filter_map(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { expr, output })
                if krishiv_plan::contains_finalize_state(expr) =>
            {
                Some(output.id)
            }
            _ => None,
        })
        .collect()
}

/// Drops literal-true and repeated deterministic conjuncts.
fn dedupe(preds: Vec<Arc<Expr>>) -> Vec<Arc<Expr>> {
    dedupe_in(preds, &AttrMap::default())
}

/// As [`dedupe`], comparing predicates with common-subexpression columns
/// replaced by their definitions (see [`cse_definitions`]): a predicate the
/// pass derived and one it already holds meet however they are spelled.
/// Keeps the first spelling (the one already in the plan).
fn dedupe_in(preds: Vec<Arc<Expr>>, defs: &AttrMap<Arc<Expr>>) -> Vec<Arc<Expr>> {
    let mut out: Vec<Arc<Expr>> = Vec::with_capacity(preds.len());
    for p in preds {
        if matches!(p.node, ExprNode::Literal(Literal::Boolean(true))) {
            continue;
        }
        // Without definitions this compares exactly as [`dedupe`] does.
        if is_deterministic(&p)
            && out
                .iter()
                .any(|q| same_conjunct(&resolve_cse(q, defs), &resolve_cse(&p, defs)))
        {
            continue;
        }
        out.push(p);
    }
    out
}

/// Whether two conjuncts hold the same condition: [`same`], or one equality
/// with its sides swapped (`a = b` and `b = a`). Join ordering derives a class
/// equality in either order; pushed through a projection into a join that
/// already holds it the other way round, the copy would only go on the next
/// run, so the plan would not be a fixed point.
fn same_conjunct(p: &Expr, q: &Expr) -> bool {
    if same(p, q) {
        return true;
    }
    match (builtin(p), builtin(q)) {
        (Some((op, [a, b], f)), Some((other, [c, d], g))) => {
            op == other
                && matches!(op, Builtin::Eq | Builtin::EqNullSafe)
                && f.filter.is_none()
                && g.filter.is_none()
                && same(a, d)
                && same(b, c)
        }
        _ => false,
    }
}

/// `plan` filtered by `preds` (none: `plan` itself), with `like`'s origin.
/// Duplicate conjuncts meet however they are spelled (see [`dedupe_in`]).
fn wrap(
    plan: Arc<LogicalPlan>,
    preds: Vec<Arc<Expr>>,
    like: &LogicalPlan,
    g: &mut Guard,
) -> Arc<LogicalPlan> {
    let preds = if preds.iter().any(|p| reads_cse(p)) {
        dedupe_in(preds, &cse_definitions(&plan))
    } else {
        dedupe(preds)
    };
    g.rest(&plan, &preds);
    match and_all(preds) {
        None => plan,
        Some(predicate) => Arc::new(
            LogicalPlan::new(PlanNode::Filter {
                input: plan,
                predicate,
            })
            .with_origin(like.origin),
        ),
    }
}
