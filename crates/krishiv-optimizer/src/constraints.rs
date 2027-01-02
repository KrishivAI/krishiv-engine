// SPDX-License-Identifier: Apache-2.0
//! Inferred join filters (design P2-T072b §2.3, unit 3): a subset of
//! Spark's `InferFiltersFromConstraints`.
//!
//! At each join, the classes of columns equal by the join condition and by
//! the constraints of its preserved side(s) carry those constraints to the
//! other members: `a = b AND b = 5` filters the side of `a` with `a = 5`.
//! Each nullable `=` key also gets `isnotnull` on the sides that may be
//! filtered (a null key never matches); as in Spark, a column that cannot
//! be null gets none, and no `isnotnull` moves onto one. File scans read
//! every column as nullable in both engines (`krishiv-io` `schema_map`, as
//! Spark's `asNullable`), so over files both add the same filters.
//!
//! - **Sides** follow Spark: inner, cross and left semi joins filter both
//!   inputs; a right outer join its left, a left outer or left anti join its
//!   right; a full outer, single or existence join none.
//! - **Sources** are the constraints of the preserved side(s) (both inputs
//!   of an inner join) and the condition. Classes are built per join, so a
//!   constraint never passes up through an outer or anti join's
//!   null-supplying or removed side.
//! - **What moves**: comparisons of a column with a literal, literal `IN`
//!   lists and `isnotnull`, onto a column of the same type joined by `=`
//!   (classes from [`crate::expr::equality`]). These cannot raise. Nothing
//!   is substituted into other expressions (Spark does, which can add a
//!   predicate that raises; the difference is listed in ADR 0023).
//! - A predicate a side already holds is not added again, so `optimize`
//!   stays a fixed point.
//!
//! Runs after the rewrite batch (which moves `WHERE` equalities into the
//! joins; the batch runs again to push what it added), then in each round
//! of join ordering and restriction
//! (`order_and_restrict`: the joins they form and restriction's semi joins),
//! and once after restriction when there is no join ordering. What a side
//! already implies is never added again ([`held`]), so a second `optimize`
//! adds nothing.

use crate::expr::AttrMap;
use crate::expr::{AddrMap, AddrSet};
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use krishiv_plan::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, Grouping, JoinCondition, JoinKind, Literal,
    LogicalPlan, PlanNode, ResolvedExpr,
};
use krishiv_types::DataType;

use crate::expr::{
    Attrs, Classes, builtin, call_builtin, column, conjuncts, equality, has_aggregate,
    has_subquery, is_deterministic, references, same, substitute, unshift,
};
use crate::pushdown::{alias_map, cse_defs, into_side_new, rebuild_join};
use crate::restrict::subquery_plans;

/// The rule at a `Join` (see the module docs).
pub(crate) fn infer_join_filters(node: Arc<LogicalPlan>, memo: &mut Memo) -> Arc<LogicalPlan> {
    let PlanNode::Join {
        left,
        right,
        kind,
        condition: JoinCondition::On(cond),
    } = &node.node
    else {
        return node;
    };
    if !is_deterministic(cond) {
        return node;
    }
    // (filter the left, filter the right, sources from the left, from the right)
    let (to_left, to_right, from_left, from_right) = match kind {
        JoinKind::Inner | JoinKind::Cross | JoinKind::LeftSemi => (true, true, true, true),
        JoinKind::RightOuter => (true, false, false, true),
        JoinKind::LeftOuter | JoinKind::LeftAnti => (false, true, true, false),
        _ => return node,
    };
    let cond = conjuncts(cond);
    // Everything moves across an `=` of the condition: without one there is
    // nothing to do (and no input needs walking).
    if !cond.iter().any(|c| equality(c).is_some()) {
        return node;
    }
    let mut sources: Vec<Arc<Expr>> = cond.clone();
    if from_left {
        sources.extend(memo.constraints(left).iter().cloned());
    }
    if from_right {
        sources.extend(memo.constraints(right).iter().cloned());
    }
    let mut classes = Classes::default();
    let mut members: AttrMap<Vec<AttrId>> = AttrMap::default();
    for s in &sources {
        if let Some([a, b]) = equality(s) {
            classes.union([a.id, b.id]);
            for id in [a.id, b.id] {
                members.entry(id).or_default();
            }
        }
    }
    let ids_of: Vec<AttrId> = members.keys().copied().collect();
    let mut by_root: AttrMap<Vec<AttrId>> = AttrMap::default();
    for id in ids_of {
        by_root.entry(classes.find(id)).or_default().push(id);
    }
    let (lo, ro) = (memo.ids(left), memo.ids(right));
    // An `isnotnull` the join already enforces is not pushed into a side
    // whose push path reaches a subtree read from elsewhere too: it would
    // change one reader's copy only, and the copies could no longer be
    // computed once (`ShareCte`; TPC-H q15's `revenue0`, the #598
    // regression). A literal comparison still moves: it removes rows the
    // join would otherwise read.
    let (nn_left, nn_right) = (!memo.reaches_shared(left), !memo.reaches_shared(right));
    let (mut add_left, mut add_right) = (Vec::new(), Vec::new());
    let mut push = |target: AttrId, pred: Arc<Expr>| {
        let nn = is_not_null(&pred);
        if to_left && lo.contains(&target) {
            if (nn_left || !nn) && !holds(left, &add_left, &pred, memo) {
                add_left.push(pred);
            }
        } else if to_right
            && ro.contains(&target)
            && (nn_right || !nn)
            && !holds(right, &add_right, &pred, memo)
        {
            add_right.push(pred);
        }
    };
    // A null key never matches: `isnotnull` on each nullable `=` key of the
    // condition (Spark's `constructIsNotNullConstraints` skips non-nullable
    // attributes).
    // In column-id order, so the plan does not depend on the order the
    // condition was written in.
    let mut keys: Vec<&BoundColumn> = cond
        .iter()
        .filter_map(|c| equality(c))
        .flatten()
        .filter(|k| k.nullable)
        .collect();
    keys.sort_by_key(|k| k.id);
    keys.dedup_by_key(|k| k.id);
    // Each member's `isnotnull` is a candidate once per join: from its key,
    // or from one `isnotnull` source of its class (a join chain puts every
    // key in one class, and each of its `isnotnull` filters would otherwise
    // be moved onto every member).
    let mut nn_done: Attrs = Attrs::default();
    for k in keys {
        nn_done.insert(k.id);
        push(k.id, is_not_null_of(k));
    }
    // The column each class member's `=` writes (once, not per member).
    let mut cols: AttrMap<&BoundColumn> = AttrMap::default();
    for s in &sources {
        if let Some([a, b]) = equality(s) {
            cols.entry(a.id).or_insert(a);
            cols.entry(b.id).or_insert(b);
        }
    }
    let mut nn_classes: Attrs = Attrs::default();
    // The class's literal constraints, moved onto its other members.
    for s in &sources {
        let Some(on) = literal_constraint(s) else {
            continue;
        };
        let root = classes.find(on);
        let Some(class) = by_root.get(&root) else {
            continue;
        };
        let nn = is_not_null(s);
        if nn && !nn_classes.insert(root) {
            continue;
        }
        for &m in class.iter().filter(|&&m| m != on) {
            let Some(to) = cols.get(&m).copied() else {
                continue;
            };
            if nn {
                if !to.nullable || !nn_done.insert(m) {
                    continue;
                }
                push(m, is_not_null_of(to));
                continue;
            }
            let map = AttrMap::from_iter([(on, column(to))]);
            push(m, substitute(s, &map));
        }
    }
    if add_left.is_empty() && add_right.is_empty() {
        return node;
    }
    // A side with nothing to add stays as it is (the push would merge
    // its stacked filters, a change that never ends join ordering's loop).
    let side = |s: &Arc<LogicalPlan>, add: Vec<Arc<Expr>>| {
        if add.is_empty() {
            Arc::clone(s)
        } else {
            into_side_new(s, add)
        }
    };
    let new_left = side(left, add_left);
    let new_right = side(right, add_right);
    if Arc::ptr_eq(&new_left, left) && Arc::ptr_eq(&new_right, right) {
        return node;
    }
    rebuild_join(&node, new_left, new_right, *kind, cond)
}

/// Whether `pred` is already queued in `added` or `side`'s rows already
/// satisfy it ([`held`]).
fn holds(side: &Arc<LogicalPlan>, added: &[Arc<Expr>], pred: &Arc<Expr>, memo: &mut Memo) -> bool {
    added.iter().any(|k| same(k, pred)) || held(side, pred, memo)
}

/// A node of [`held`]'s walk, the candidate and the conjuncts met above it,
/// spelled over the node's output.
type Step<'a> = (&'a Arc<LogicalPlan>, Arc<Expr>, Vec<Arc<Expr>>);

/// Whether the deterministic filters and join conditions of `side` already
/// imply `pred`. The walk follows `pred` down through projections (aliases
/// replaced by what they compute), shifts, grouped aggregates, positional
/// unions, joins and row-preserving nodes. Each conjunct is compared where
/// it is met, and a filter's once more under the projection right below it
/// (so a conjunct over a `cse_*` column compares equal to the expression it
/// names); nothing is carried further, which keeps the walk linear.
/// That is what keeps `optimize` a fixed point: later rules (pushdown,
/// common-subexpression elimination, join ordering) move and respell the
/// filters this rule added, and a second run must still find them.
fn held(side: &Arc<LogicalPlan>, pred: &Arc<Expr>, memo: &mut Memo) -> bool {
    held_under(side, Arc::clone(pred), Vec::new(), memo)
}

/// Whether `side` already enforces `pred` (spelled over `side`'s output), by
/// [`held`] with a fresh memo: for predicate pushdown, which keeps a derived
/// predicate it cannot move off a relation that already holds it.
pub(crate) fn enforced_by(side: &Arc<LogicalPlan>, pred: &Arc<Expr>) -> bool {
    held(side, pred, &mut Memo::default())
}

/// [`held`] of `pred` at `side`, below conjuncts `known` (spelled over
/// `side`'s output).
fn held_under(
    side: &Arc<LogicalPlan>,
    pred: Arc<Expr>,
    known: Vec<Arc<Expr>>,
    memo: &mut Memo,
) -> bool {
    let mut stack: Vec<Step<'_>> = vec![(side, pred, known)];
    while let Some((n, p, mut known)) = stack.pop() {
        if implies(&known, &p) {
            return true;
        }
        match &n.node {
            PlanNode::Filter { input, predicate } if is_deterministic(predicate) => {
                known.extend(conjuncts(predicate));
                stack.push((input, p, known));
            }
            PlanNode::Project { input, exprs } if exprs.iter().all(|e| is_deterministic(e)) => {
                let defs = alias_map(exprs);
                let p = substitute(&p, &defs);
                // The filters right above, spelled over this input too (a
                // `cse_*` filter over its own projection); then dropped, so
                // nothing is carried through a whole subtree.
                let known: Vec<_> = known.iter().map(|k| substitute(k, &defs)).collect();
                if implies(&known, &p) {
                    return true;
                }
                stack.push((input, p, Vec::new()));
            }
            // A grouped aggregate passes its key columns through: what
            // holds of them below holds of their outputs (pushdown moves
            // filters on them below it).
            PlanNode::Aggregate {
                input,
                grouping: Grouping::GroupBy(keys),
                aggregates,
                unsorted_map_keys_from: _,
            } if !keys.is_empty() && aggregates.iter().all(|e| is_deterministic(e)) => {
                let (defs, calls): (AttrMap<Arc<Expr>>, AttrMap<Arc<Expr>>) = alias_map(aggregates)
                    .into_iter()
                    .partition(|(_, e)| !has_aggregate(e));
                // Not over an aggregate call's result.
                let passes = |e: &Arc<Expr>| references(e).iter().all(|id| !calls.contains_key(id));
                if passes(&p) {
                    stack.push((input, substitute(&p, &defs), Vec::new()));
                }
            }
            // Eager aggregation's partial aggregate outputs its key columns
            // as they are (same ids): what holds of them below holds above.
            PlanNode::PartialAggregate { input, keys, .. } if !keys.is_empty() => {
                let key_ids: Attrs = keys
                    .iter()
                    .filter_map(|k| match &k.node {
                        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
                        _ => None,
                    })
                    .collect();
                if references(&p).iter().all(|id| key_ids.contains(id)) {
                    stack.push((input, p, known));
                }
            }
            // A positional union holds `p` when every input does, its
            // columns read by position (pushdown moves filters into each).
            PlanNode::Union {
                inputs,
                by_name: false,
                ..
            } => {
                let (Some(out), Some(outs)) = (
                    n.resolved_output(),
                    inputs
                        .iter()
                        .map(|i| i.resolved_output())
                        .collect::<Option<Vec<_>>>(),
                ) else {
                    continue;
                };
                let all = outs.len() == inputs.len()
                    && inputs.iter().zip(&outs).all(|(input, cols)| {
                        if cols.len() != out.len() {
                            return false;
                        }
                        let map: AttrMap<Arc<Expr>> = out
                            .iter()
                            .zip(cols)
                            .map(|(o, c)| (o.id, column(c)))
                            .collect();
                        held_under(input, substitute(&p, &map), Vec::new(), memo)
                    });
                if all {
                    return true;
                }
            }
            PlanNode::Shift { input, offset } => {
                if let Some(p) = unshift(&p, *offset) {
                    stack.push((input, p, Vec::new()));
                }
            }
            // A reference to a `ShareCte` definition returns the
            // definition's rows under its own ids: what holds there holds
            // here. The first `optimize` met the instance through its
            // `Shift`; reading the definition keeps a second run from
            // adding what the first found implied (TPC-DS q59).
            PlanNode::CteRef(r) => {
                let Some(def) = memo.shared_defs.get(&r.source).map(Arc::clone) else {
                    continue;
                };
                let Some(out) = def.resolved_output() else {
                    continue;
                };
                if out.len() != r.output.len() {
                    continue;
                }
                let map: AttrMap<Arc<Expr>> = r
                    .output
                    .iter()
                    .zip(&out)
                    .map(|(o, c)| (o.id, column(c)))
                    .collect();
                if held_under(&def, substitute(&p, &map), Vec::new(), memo) {
                    return true;
                }
            }
            PlanNode::Join {
                left,
                right,
                kind,
                condition,
            } => {
                let refs = references(&p);
                // Which inputs' rows reach the output unextended, and
                // whether the condition holds of every output row.
                let (to_left, to_right, cond_holds) = match kind {
                    JoinKind::Inner | JoinKind::Cross => (true, true, true),
                    JoinKind::LeftSemi => (true, false, true),
                    JoinKind::LeftOuter | JoinKind::LeftAnti | JoinKind::Single => {
                        (true, false, false)
                    }
                    JoinKind::Existence(id) => (!refs.contains(id), false, false),
                    JoinKind::RightOuter => (false, true, false),
                    _ => (false, false, false),
                };
                if cond_holds && let JoinCondition::On(c) = condition {
                    if !is_deterministic(c) {
                        continue;
                    }
                    if implies(&conjuncts(c), &p) {
                        return true;
                    }
                }
                // Only the open input that has `p`'s columns (one path down,
                // ids memoised per pass).
                for (input, open) in [(left, to_left), (right, to_right)] {
                    if open && refs.is_subset(&memo.ids(input)) {
                        stack.push((input, Arc::clone(&p), Vec::new()));
                    }
                }
            }
            // Row-preserving nodes: what holds of the input columns below
            // holds above.
            PlanNode::Sort { input, .. }
            | PlanNode::SubqueryAlias { input, .. }
            | PlanNode::WithCte { input, .. }
            | PlanNode::JoinHint { input, .. }
            | PlanNode::Window { input, .. } => stack.push((input, p, known)),
            // A security barrier too, for a filter that moves into it: an
            // earlier run put it there, and a second one must find it. One
            // that stays above is decided above, whatever the policy's own
            // filter says. A likely selective one is only held when the
            // barrier says such a filter moved in: else it is the policy's.
            PlanNode::SecurityBarrier {
                input,
                query_selective,
                ..
            } if (*query_selective || !crate::dpp::is_likely_selective(&p))
                && crate::pushdown::moved_into_barrier(input, &p).is_some() =>
            {
                stack.push((input, p, known));
            }
            _ => {}
        }
    }
    false
}

/// Whether one of `known` is `pred` or a literal `false`, or, for `pred = isnotnull(e)`, rejects
/// a null `e`: a comparison with `e` on either side, `e IN (..)` or
/// `isnotnull(e)`.
fn implies(known: &[Arc<Expr>], pred: &Arc<Expr>) -> bool {
    // A filter folded to `false` (or NULL) keeps no rows, so it implies
    // everything; folding would drop anything added beside it again.
    if known.iter().any(|k| {
        matches!(
            k.node,
            ExprNode::Literal(Literal::Boolean(false) | Literal::Null(_))
        ) || same(k, pred)
    }) {
        return true;
    }
    let Some((Builtin::IsNotNull, [e], _)) = builtin(pred) else {
        return false;
    };
    known.iter().any(|k| match builtin(k) {
        Some((
            Builtin::Eq | Builtin::Lt | Builtin::LtEq | Builtin::Gt | Builtin::GtEq,
            [a, b],
            _,
        )) => same(a, e) || same(b, e),
        Some((Builtin::In | Builtin::IsNotNull, [a, ..], _)) => same(a, e),
        _ => false,
    })
}

/// `isnotnull(c)` as the analyzer resolves it: never null, whatever `c` is
/// (a call built with `nullable` from its argument would differ from the
/// user's own `c IS NOT NULL`, and the plan would not be a fixed point).
pub(crate) fn is_not_null_of(c: &BoundColumn) -> Arc<Expr> {
    let mut f = call_builtin(Builtin::IsNotNull, vec![column(c)], DataType::Boolean);
    f.nullable = false;
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(f))))
}

/// Whether `e` is `isnotnull(..)`.
fn is_not_null(e: &Expr) -> bool {
    matches!(builtin(e), Some((Builtin::IsNotNull, _, _)))
}

/// The attribute a constraint that may move is about: `col <op> literal`
/// (either order) for `=`, `<`, `<=`, `>`, `>=`, `col IN (literals)` and
/// `isnotnull(col)`. Anything else, or anything with a subquery, stays.
fn literal_constraint(e: &Expr) -> Option<AttrId> {
    // The shape first: most sources are neither (the walks below are not
    // free). Sources are deterministic already (the condition is checked,
    // `Memo::constraints` keeps deterministic conjuncts only).
    let (op, args, _) = builtin(e)?;
    if !matches!(
        op,
        Builtin::IsNotNull
            | Builtin::Eq
            | Builtin::Lt
            | Builtin::LtEq
            | Builtin::Gt
            | Builtin::GtEq
            | Builtin::In
    ) || has_subquery(e)
    {
        return None;
    }
    let col = |x: &Expr| match &x.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
        _ => None,
    };
    let lit = |x: &Expr| matches!(x.node, ExprNode::Literal(_));
    match (op, args) {
        (Builtin::IsNotNull, [a]) => col(a),
        (Builtin::Eq | Builtin::Lt | Builtin::LtEq | Builtin::Gt | Builtin::GtEq, [a, b]) => {
            match (col(a), col(b)) {
                (Some(id), None) if lit(b) => Some(id),
                (None, Some(id)) if lit(a) => Some(id),
                _ => None,
            }
        }
        (Builtin::In, [a, rest @ ..]) if !rest.is_empty() && rest.iter().all(|x| lit(x)) => col(a),
        _ => None,
    }
}

/// A node's constraints, shared between the memo and its callers.
type Conjuncts = Arc<[Arc<Expr>]>;

/// What one pass of the rule (`lib.rs` `infer_join_filters`) learns about
/// relations, memoised by address: each node's constraints and output ids
/// are computed once from its inputs', not by a walk per join. Every key's
/// `Arc` is kept in the entry, so an address is never reused while the memo
/// lives (the plan crate's rule for address-keyed memos).
#[derive(Default)]
pub(crate) struct Memo {
    constraints: AddrMap<LogicalPlan, (Arc<LogicalPlan>, Conjuncts)>,
    ids: AddrMap<LogicalPlan, (Arc<LogicalPlan>, bool, Arc<Attrs>)>,
    /// The relations of the pass's root that more than one path reaches
    /// (shared through `Arc`, subquery plans included), with whether
    /// `ShareCte` could compute them once (worked out when first asked; a
    /// scan read twice is not one). A relation the pass rebuilt points at the
    /// input relation it comes from.
    shared: AddrMap<LogicalPlan, (Arc<LogicalPlan>, Arc<LogicalPlan>)>,
    worth: AddrMap<LogicalPlan, (Arc<LogicalPlan>, bool)>,
    /// The definitions `ShareCte` added, by their output attributes (a
    /// `CteRef`'s `source`, not its name: a nested `WITH` may bind the same
    /// name again, and a body reading the outer one must not find itself):
    /// a `CteRef` to one is shared ([`Self::reaches_shared`]), and [`held`]
    /// reads through it.
    shared_defs: HashMap<Vec<AttrId>, Arc<LogicalPlan>>,
}

/// A cheap fingerprint of `plan`'s relation tree (node kinds and shape, not
/// expressions), memoised by address in `memo`: equal plans have equal
/// fingerprints.
fn shape(plan: &Arc<LogicalPlan>, memo: &mut AddrMap<LogicalPlan, u64>) -> u64 {
    let mut stack = vec![(Arc::clone(plan), false)];
    while let Some((p, expanded)) = stack.pop() {
        let key = Arc::as_ptr(&p);
        if memo.contains_key(&key) {
            continue;
        }
        if expanded {
            let mut h = DefaultHasher::new();
            std::mem::discriminant(&p.node).hash(&mut h);
            p.for_each_child(&mut |c| {
                memo.get(&Arc::as_ptr(c)).copied().unwrap_or(0).hash(&mut h);
            });
            memo.insert(key, h.finish());
        } else {
            stack.push((Arc::clone(&p), true));
            p.for_each_child(&mut |c| {
                if !memo.contains_key(&Arc::as_ptr(c)) {
                    stack.push((Arc::clone(c), false));
                }
            });
        }
    }
    memo.get(&Arc::as_ptr(plan)).copied().unwrap_or(0)
}

impl Memo {
    /// A memo for one pass over `root`, knowing which of its relations
    /// more than one path reaches.
    pub(crate) fn for_root(root: &Arc<LogicalPlan>) -> Self {
        let mut parents: AddrMap<LogicalPlan, (Arc<LogicalPlan>, u32)> = Default::default();
        // The bodies of the `Shift`s (instances of one CTE or view), with how
        // many `Shift`s read each: equal bodies under two or more instances
        // are read twice even when an earlier pass rebuilt them into separate
        // `Arc`s (join ordering re-plans a join inside each copy apart).
        let mut bodies: Vec<(Arc<LogicalPlan>, u32)> = Vec::new();
        let mut body_at: AddrMap<LogicalPlan, usize> = Default::default();
        let mut shared_defs: HashMap<Vec<AttrId>, Arc<LogicalPlan>> = HashMap::new();
        let mut stack = vec![Arc::clone(root)];
        let mut seen: AddrSet<LogicalPlan> = Default::default();
        while let Some(p) = stack.pop() {
            if !seen.insert(Arc::as_ptr(&p)) {
                continue;
            }
            if let PlanNode::WithCte { ctes, .. } = &p.node {
                shared_defs.extend(
                    ctes.iter()
                        // `ShareCte`'s definitions; a user CTE named so
                        // only loses an inferred filter.
                        .filter(|c| c.name.starts_with(crate::share_cte::SHARED_PREFIX))
                        .filter_map(|c| {
                            let out = c.plan.resolved_output()?;
                            Some((out.iter().map(|a| a.id).collect(), Arc::clone(&c.plan)))
                        }),
                );
            }
            if let PlanNode::Shift { input, .. } = &p.node {
                let at = *body_at.entry(Arc::as_ptr(input)).or_insert_with(|| {
                    bodies.push((Arc::clone(input), 0));
                    bodies.len() - 1
                });
                if let Some(slot) = bodies.get_mut(at) {
                    slot.1 = slot.1.saturating_add(1);
                }
            }
            let mut children = Vec::new();
            p.for_each_expr(&mut |e| children.extend(subquery_plans(e)));
            p.for_each_child(&mut |c| children.push(Arc::clone(c)));
            for c in children {
                let slot = parents
                    .entry(Arc::as_ptr(&c))
                    .or_insert_with(|| (Arc::clone(&c), 0));
                slot.1 = slot.1.saturating_add(1);
                stack.push(c);
            }
        }
        // A child of a shared relation is reached by more than one path too,
        // but the walk in `reaches_shared` stops at the first shared node, so
        // its parent count is enough.
        let mut shared: AddrMap<LogicalPlan, (Arc<LogicalPlan>, Arc<LogicalPlan>)> = parents
            .into_iter()
            .filter(|(_, (_, n))| *n > 1)
            .map(|(k, (p, _))| (k, (Arc::clone(&p), p)))
            .collect();
        // Twins are found by `==` within groups of equal shape (a cheap
        // fingerprint of the relation tree); `worth_sharing` is asked only of
        // a body with a twin.
        let mut shapes: AddrMap<LogicalPlan, u64> = Default::default();
        let mut groups: HashMap<u64, Vec<(Arc<LogicalPlan>, u32)>> = HashMap::new();
        // Bodies that differ only in the filters and projections above an
        // equal core share that core (`ShareCte`), so a core with a twin is
        // shared too: an inferred filter must not enter one instance's core
        // and cost the sharing.
        let mut cores: HashMap<u64, Vec<Arc<LogicalPlan>>> = HashMap::new();
        if bodies.len() > 1 {
            for (body, _) in &bodies {
                let c = crate::share_cte::core(body);
                cores
                    .entry(shape(c, &mut shapes))
                    .or_default()
                    .push(Arc::clone(c));
            }
        }
        for group in cores.into_values() {
            for (i, c) in group.iter().enumerate() {
                let twin = group
                    .iter()
                    .enumerate()
                    .any(|(j, other)| i != j && (Arc::ptr_eq(c, other) || **c == **other));
                if twin && crate::share_cte::worth_sharing(c) {
                    shared.insert(Arc::as_ptr(c), (Arc::clone(c), Arc::clone(c)));
                }
            }
        }
        if bodies.len() > 1 || bodies.iter().any(|(_, n)| *n > 1) {
            for (body, n) in bodies {
                groups
                    .entry(shape(&body, &mut shapes))
                    .or_default()
                    .push((body, n));
            }
        }
        for group in groups.into_values() {
            for (i, (body, n)) in group.iter().enumerate() {
                let twin = *n > 1
                    || group
                        .iter()
                        .enumerate()
                        .any(|(j, (other, _))| i != j && **body == **other);
                if twin && crate::share_cte::worth_sharing(body) {
                    shared.insert(Arc::as_ptr(body), (Arc::clone(body), Arc::clone(body)));
                }
            }
        }
        Self {
            shared,
            shared_defs,
            ..Self::default()
        }
    }

    /// Whether `ShareCte` could compute `plan` once (memoised).
    fn worth(&mut self, plan: &Arc<LogicalPlan>) -> bool {
        if let Some((_, w)) = self.worth.get(&Arc::as_ptr(plan)) {
            return *w;
        }
        let w = crate::share_cte::worth_sharing(plan);
        self.worth.insert(Arc::as_ptr(plan), (Arc::clone(plan), w));
        w
    }

    /// `rebuilt`, which this pass made from the input relation `original`,
    /// is shared when `original` is.
    pub(crate) fn carry_shared(&mut self, original: &Arc<LogicalPlan>, rebuilt: &Arc<LogicalPlan>) {
        if Arc::ptr_eq(original, rebuilt) {
            return;
        }
        if let Some((_, from)) = self.shared.get(&Arc::as_ptr(original)) {
            let from = Arc::clone(from);
            self.shared
                .insert(Arc::as_ptr(rebuilt), (Arc::clone(rebuilt), from));
        }
    }

    /// Whether a predicate pushed into `side` can reach a relation read from
    /// elsewhere too that `ShareCte` could compute once: `side` or a node
    /// below it through single-input operators. Pushdown also moves a filter
    /// through an inner join into the side that holds its column; this walk
    /// stops at joins and set operations, so such a deeper shared body may
    /// still get the filter (a lost sharing, never a wrong row).
    fn reaches_shared(&mut self, side: &Arc<LogicalPlan>) -> bool {
        let mut at = Arc::clone(side);
        loop {
            if let Some((_, from)) = self.shared.get(&Arc::as_ptr(&at)) {
                let from = Arc::clone(from);
                if self.worth(&from) {
                    return true;
                }
            }

            let next = match &at.node {
                PlanNode::Project { input, .. }
                | PlanNode::Filter { input, .. }
                | PlanNode::Aggregate { input, .. }
                | PlanNode::Sort { input, .. }
                | PlanNode::SubqueryAlias { input, .. }
                | PlanNode::Shift { input, .. }
                | PlanNode::JoinHint { input, .. }
                | PlanNode::Repartition { input, .. }
                | PlanNode::Window { input, .. }
                | PlanNode::Generate { input, .. } => Arc::clone(input),
                // What `ShareCte` computes once: the first `optimize` saw
                // the instance it replaced, so a second adds nothing here
                // either.
                PlanNode::CteRef(r) => return self.shared_defs.contains_key(&r.source),
                _ => return false,
            };
            at = next;
        }
    }

    /// The deterministic conjuncts known to hold of `plan`'s output, found
    /// through filters, inner joins, the preserved side of outer, semi and
    /// anti joins, deterministic projections and grouped aggregates (their
    /// input's constraints, plus those renamed over the columns they pass on
    /// under an alias) and shifts (the walk of the implied filters of
    /// `pushdown`, plus self-join instances), in pre-order: a node's own,
    /// then its inputs' left first.
    /// A filter right above a common-subexpression projection gives its
    /// conjuncts with the `cse_*` columns replaced by what they name.
    fn constraints(&mut self, plan: &Arc<LogicalPlan>) -> Conjuncts {
        if let Some((_, c)) = self.constraints.get(&Arc::as_ptr(plan)) {
            return Arc::clone(c);
        }
        // Spark's `Join.validConstraints`: the preserved side's constraints
        // hold of an outer, semi or anti join's output (its columns are
        // never null-extended); the condition's do not (TPC-DS q78: the
        // second left outer join reads `ss_sold_year = 2000` through the
        // first one). A full outer join null-extends both sides: nothing.
        // The input's conjuncts are shared, not copied.
        let preserved = match &plan.node {
            PlanNode::Join {
                left,
                kind:
                    JoinKind::LeftOuter
                    | JoinKind::LeftSemi
                    | JoinKind::LeftAnti
                    | JoinKind::Single
                    | JoinKind::Existence(_),
                ..
            } => Some(left),
            PlanNode::Join {
                right,
                kind: JoinKind::RightOuter,
                ..
            } => Some(right),
            _ => None,
        };
        if let Some(side) = preserved {
            return self.passed_whole(plan, side);
        }
        let deterministic =
            |e: &Arc<Expr>| conjuncts(e).into_iter().filter(|c| is_deterministic(c));
        let out: Vec<Arc<Expr>> = match &plan.node {
            PlanNode::Filter { input, predicate } => {
                // A filter over a common-subexpression projection reads its `cse_*` columns
                // as the expressions they name: CSE runs last, so a second optimization must
                // see the conjuncts the first one saw (`(c + 1) = c` is no column equality,
                // though `cse_0 = c` would be one).
                // Filters stacked over the projection (join ordering stacks them)
                // read it the same way.
                let mut below = input;
                while let PlanNode::Filter { input, .. } = &below.node {
                    below = input;
                }
                let defs = match &below.node {
                    PlanNode::Project { exprs, .. } => cse_defs(exprs),
                    _ => AttrMap::default(),
                };
                let mut out: Vec<_> = deterministic(predicate)
                    .map(|c| {
                        if defs.is_empty() {
                            c
                        } else {
                            substitute(&c, &defs)
                        }
                    })
                    .collect();
                out.extend(self.constraints(input).iter().cloned());
                out
            }
            PlanNode::Join {
                left,
                right,
                kind: JoinKind::Inner | JoinKind::Cross,
                condition,
            } => {
                let mut out: Vec<_> = match condition {
                    JoinCondition::On(c) => deterministic(c).collect(),
                    _ => Vec::new(),
                };
                out.extend(self.constraints(left).iter().cloned());
                out.extend(self.constraints(right).iter().cloned());
                out
            }
            // Spark's `Project` / `Aggregate` `validConstraints`: what holds
            // of a column passed through (as itself or renamed by an alias)
            // holds of the output column. A grouped aggregate renames only
            // its key columns: each output row's key equals the key of every
            // input row of its group (TPC-DS q78: `ss_sold_year = 2000`
            // reaches the left outer joins on `ss_sold_year`).
            // A projection of bare columns passes its input's constraints whole, those
            // over columns it drops included (a transitive literal: `a = b AND b = 5`
            // under `Project [a]` still puts `= 5` on the other key of a join on `a`;
            // Spark's `inferAdditionalConstraints` keeps it too). One with aliases or
            // computed columns, and a grouped aggregate, pass the renamed constraints
            // and their input's unchanged: ids are unique, so a dropped id is never a
            // push target, but its equalities still join classes.
            PlanNode::Project { input, exprs }
                if exprs
                    .iter()
                    .all(|e| matches!(e.node, ExprNode::Resolved(ResolvedExpr::Column(_)))) =>
            {
                return self.passed_whole(plan, input);
            }
            PlanNode::Project { input, exprs } if exprs.iter().all(|e| is_deterministic(e)) => {
                let below = self.constraints(input);
                with_input(renamed(exprs, &below, |_| true), &below)
            }
            PlanNode::Aggregate {
                input,
                grouping: Grouping::GroupBy(keys),
                aggregates,
                unsorted_map_keys_from: _,
            } if !keys.is_empty() && aggregates.iter().all(|e| is_deterministic(e)) => {
                let below = self.constraints(input);
                let key_ids: Attrs = keys
                    .iter()
                    .filter_map(|k| match &k.node {
                        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
                        _ => None,
                    })
                    .collect();
                // A bare output column of a grouped aggregate is one of its keys (the
                // analyzer refuses any other), and `passed` keeps only the key ids anyway.
                with_input(
                    renamed(aggregates, &below, |id| key_ids.contains(&id)),
                    &below,
                )
            }
            // Eager aggregation's partial phase outputs its key columns as
            // they are (same ids), as `held` reads it.
            PlanNode::PartialAggregate { input, keys, .. } if !keys.is_empty() => {
                return self.passed_whole(plan, input);
            }
            // A self-join instance: its constraints, renumbered as it reads.
            PlanNode::Shift { input, offset } => self
                .constraints(input)
                .iter()
                .filter_map(|c| shift(c, *offset))
                .collect(),
            _ => Vec::new(),
        };
        let out: Conjuncts = out.into();
        self.constraints
            .insert(Arc::as_ptr(plan), (Arc::clone(plan), Arc::clone(&out)));
        out
    }

    /// `input`'s constraints as `plan`'s, shared and recorded for `plan`.
    fn passed_whole(&mut self, plan: &Arc<LogicalPlan>, input: &Arc<LogicalPlan>) -> Conjuncts {
        let out = self.constraints(input);
        self.constraints
            .insert(Arc::as_ptr(plan), (Arc::clone(plan), Arc::clone(&out)));
        out
    }

    /// `plan`'s output ids (`pushdown::ids`, once per node).
    fn ids(&mut self, plan: &Arc<LogicalPlan>) -> Arc<Attrs> {
        Arc::clone(&self.ids_of(plan).1)
    }

    /// The output ids of `plan` and whether it is resolved, built from its
    /// inputs' for the nodes that pass them on (a join's output would
    /// otherwise be recomputed, columns cloned, from its whole subtree at
    /// every join of a chain). An unresolved relation has none, as in
    /// `pushdown::ids`.
    fn ids_of(&mut self, plan: &Arc<LogicalPlan>) -> (bool, Arc<Attrs>) {
        if let Some((_, resolved, a)) = self.ids.get(&Arc::as_ptr(plan)) {
            return (*resolved, Arc::clone(a));
        }
        let (resolved, set) = match &plan.node {
            PlanNode::Filter { input, .. }
            | PlanNode::Sort { input, .. }
            | PlanNode::Limit { input, .. }
            | PlanNode::Offset { input, .. }
            | PlanNode::Tail { input, .. }
            | PlanNode::WithCte { input, .. }
            | PlanNode::JoinHint { input, .. }
            | PlanNode::Repartition { input, .. }
            | PlanNode::CollectMetrics { input, .. }
            | PlanNode::EventTimeWatermark { input, .. }
            | PlanNode::StreamDeduplicate { input, .. }
            | PlanNode::ReplicateRows { input, .. }
            | PlanNode::Sample { input, .. }
            | PlanNode::SubqueryAlias { input, .. }
                if !matches!(
                    &plan.node,
                    PlanNode::SubqueryAlias { columns, .. } if !columns.is_empty()
                ) =>
            {
                self.ids_of(input)
            }
            PlanNode::Join {
                left, right, kind, ..
            } => {
                let (lr, l) = self.ids_of(left);
                let (rr, r) = self.ids_of(right);
                if !(lr && rr) {
                    (false, Arc::new(Attrs::default()))
                } else {
                    match kind {
                        JoinKind::LeftSemi | JoinKind::LeftAnti => (true, l),
                        JoinKind::Existence(id) => {
                            let mut all = (*l).clone();
                            all.insert(JoinKind::existence_column(*id).id);
                            (true, Arc::new(all))
                        }
                        _ => {
                            let mut all = (*l).clone();
                            all.extend(r.iter().copied());
                            (true, Arc::new(all))
                        }
                    }
                }
            }
            _ => match plan.resolved_output() {
                Some(out) => (true, Arc::new(out.into_iter().map(|c| c.id).collect())),
                None => (false, Arc::new(Attrs::default())),
            },
        };
        self.ids.insert(
            Arc::as_ptr(plan),
            (Arc::clone(plan), resolved, Arc::clone(&set)),
        );
        (resolved, set)
    }
}

/// Most spellings [`renamed`] gives one constraint: the product of each read
/// column's names. A constraint over more is passed on under none.
const MAX_SPELLINGS: usize = 64;

/// Most constraints [`renamed`] gives one node in all (after dropping
/// repeats), so a stack of projections that each repeat a column cannot
/// multiply them; the rest are left out.
const MAX_NODE_CONSTRAINTS: usize = 256;

/// The constraints `below` of a projection's (or a grouped aggregate's)
/// input that read only columns `exprs` pass on (and `passed` accepts: an
/// aggregate passes its grouping keys only), as a bare column or under
/// an alias, spelled over the output columns. A column passed on under
/// several names gives one copy per name (per combination of names, for a
/// constraint over several such columns), so pruning an unread name never
/// lets a later pass find a constraint this one did not: `x4.a AS c0, x4.a AS
/// c1` with `c0 > 1` known holds `c1 > 1` too, which a join on `c1` reads.
/// Spark adds the aliases' equalities instead; this module substitutes none.
/// A constraint with more than [`MAX_SPELLINGS`] spellings is left out.
fn renamed(
    exprs: &[Arc<Expr>],
    below: &[Arc<Expr>],
    passed: impl Fn(AttrId) -> bool,
) -> Vec<Arc<Expr>> {
    if below.is_empty() {
        return Vec::new();
    }
    let mut names: AttrMap<Vec<Arc<Expr>>> = AttrMap::default();
    for e in exprs {
        let (from, to) = match &e.node {
            ExprNode::Resolved(ResolvedExpr::Column(c)) => (c.id, Arc::clone(e)),
            ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) => match &expr.node {
                ExprNode::Resolved(ResolvedExpr::Column(c)) => (c.id, column(output)),
                _ => continue,
            },
            _ => continue,
        };
        if passed(from) {
            names.entry(from).or_default().push(to);
        }
    }
    let mut out = Vec::new();
    for c in below {
        let mut read: Vec<AttrId> = references(c).into_iter().collect();
        read.sort_unstable();
        let Some(choices) = read
            .iter()
            .map(|id| names.get(id).map(Vec::as_slice))
            .collect::<Option<Vec<_>>>()
        else {
            continue;
        };
        let spellings = choices
            .iter()
            .try_fold(1usize, |n, k| n.checked_mul(k.len()))
            .filter(|n| *n <= MAX_SPELLINGS);
        let Some(spellings) = spellings else {
            continue;
        };
        for mut i in 0..spellings {
            let mut map: AttrMap<Arc<Expr>> = AttrMap::default();
            for (id, k) in read.iter().zip(&choices) {
                map.insert(*id, Arc::clone(&k[i % k.len()]));
                i /= k.len();
            }
            let spelled = substitute(c, &map);
            if !out.iter().any(|o: &Arc<Expr>| same(o, &spelled)) {
                if out.len() == MAX_NODE_CONSTRAINTS {
                    return out;
                }
                out.push(spelled);
            }
        }
    }
    out
}

/// `out` (a node's renamed constraints) followed by its input's `below`
/// unchanged, without repeats and at most [`MAX_NODE_CONSTRAINTS`] in all: a
/// constraint over a column passed through as itself is in both, so a stack
/// of `withColumn`-style projections would otherwise double it at each level.
fn with_input(mut out: Vec<Arc<Expr>>, below: &[Arc<Expr>]) -> Vec<Arc<Expr>> {
    for c in below {
        if out.len() >= MAX_NODE_CONSTRAINTS {
            break;
        }
        if !out.iter().any(|o| same(o, c)) {
            out.push(Arc::clone(c));
        }
    }
    out
}

/// `e` with every column id raised by `offset` (what a [`PlanNode::Shift`]
/// does to its subtree's output); `None` on overflow.
fn shift(e: &Arc<Expr>, offset: u64) -> Option<Arc<Expr>> {
    let out: Result<_, ()> = Arc::clone(e).transform_up(&mut |x| match &x.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => {
            let id = AttrId(c.id.0.checked_add(offset).ok_or(())?);
            Ok(column(&BoundColumn { id, ..c.clone() }))
        }
        _ => Ok(x),
    });
    out.ok()
}

#[cfg(test)]
mod tests;
