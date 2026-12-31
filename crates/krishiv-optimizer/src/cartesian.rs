// SPDX-License-Identifier: Apache-2.0
//! `spark.sql.crossJoin.enabled=false`: refuses a join that is a cartesian product the query did not write as one.
//!
//! Spark's `CheckCartesianProducts` runs on the optimized plan, so what it refuses depends on Spark's own join
//! order (`ReorderJoin`) and on the parts of the plan its optimizer removed. The check here reads Krishiv's plan with
//! the joins in written order and decides both itself: a relation proven empty is not checked, and a group of inner
//! joins is checked in the order `ReorderJoin` would build it. A group is joined through subqueries and right-nested
//! joins too, where Spark needs an equality it can infer; a non-equality condition there may pass that Spark refuses.
//! The session calls [`check_cartesian_products`] only when the setting is off.

use std::convert::Infallible;
use std::sync::Arc;

use krishiv_common::error::{KrishivError, LegacyErrorTemp1211};
use krishiv_plan::{
    AttrId, Builtin, Expr, ExprNode, JoinCondition, JoinKind, Literal, LogicalPlan, Plan, PlanNode,
    ResolvedExpr,
};
use krishiv_types::DataType;

use crate::empty::proven_empty;
use crate::expr::{
    AddrSet, AttrMap, Attrs, builtin, call, common_equalities, conjuncts, is_deterministic,
    references, same, substitute,
};
use crate::fold::fold;
use crate::prune::{output_ids, subqueries};

/// Refuses `plan` when, once optimized with the joins in written order, an inner or outer join in it (subquery
/// plans included) has no condition that reads both of its sides. A written `CROSS JOIN` always passes.
///
/// # Errors
/// `_LEGACY_ERROR_TEMP_1211`, naming the join type and both inputs; and as [`crate::optimize_as_written`].
pub fn check_cartesian_products(plan: &Plan) -> Result<(), KrishivError> {
    let optimized = crate::optimize_as_written(plan)?;
    let root = without_contradictions(optimized.root());
    let mut seen = AddrSet::default();
    let mut stack: Vec<&Arc<LogicalPlan>> = vec![&root];
    while let Some(p) = stack.pop() {
        if !seen.insert(Arc::as_ptr(p)) || proven_empty(p) {
            continue;
        }
        if let Some(group) = Group::of(p) {
            if !group.never_true() {
                group.check()?;
                for q in &group.nodes {
                    subqueries(q, &mut |_, s| stack.push(s));
                }
                stack.extend(group.leaves.iter().map(|(leaf, _)| *leaf));
            }
            continue;
        }
        subqueries(p, &mut |_, q| stack.push(q));
        if let PlanNode::Join {
            left,
            right,
            kind,
            condition,
        } = &p.node
            && let Some(join_type) = outer_name(*kind)
        {
            let on = match condition {
                JoinCondition::On(e) => conjuncts(e),
                _ => Vec::new(),
            };
            let never = on.iter().any(never_true);
            let one_sided = never
                || match kind {
                    JoinKind::LeftOuter => proven_empty(right),
                    JoinKind::RightOuter => proven_empty(left),
                    _ => proven_empty(left) || proven_empty(right),
                };
            if one_sided {
                // Spark keeps only the preserved side.
                if *kind != JoinKind::RightOuter {
                    stack.push(left);
                }
                if *kind != JoinKind::LeftOuter {
                    stack.push(right);
                }
                continue;
            }
            let (l, r) = (output_ids(left), output_ids(right));
            if !on.iter().any(|c| {
                let read = references(c);
                !read.is_disjoint(&l) && !read.is_disjoint(&r)
            }) {
                return Err(refused(join_type, left.to_string(), right.to_string()));
            }
        }
        p.for_each_child(&mut |c| stack.push(c));
    }
    Ok(())
}

/// `root` with each filter and join condition that cannot hold replaced by `false`.
fn without_contradictions(root: &Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    let never = || Arc::new(Expr::literal(Literal::Boolean(false)));
    let out = Arc::clone(root).transform_up(&mut |p| {
        let node = match &p.node {
            PlanNode::Filter { input, predicate } if contradicts(&inlined(predicate, input)) => {
                PlanNode::Filter {
                    input: Arc::clone(input),
                    predicate: never(),
                }
            }
            PlanNode::Join {
                left,
                right,
                kind,
                condition: JoinCondition::On(on),
            } if contradicts(on) => PlanNode::Join {
                left: Arc::clone(left),
                right: Arc::clone(right),
                kind: *kind,
                condition: JoinCondition::On(never()),
            },
            _ => return Ok::<_, Infallible>(p),
        };
        // A clone keeps what the plan holds alive (`LogicalPlan::keeping`).
        let mut replaced = (*p).clone();
        replaced.node = node;
        Ok(Arc::new(replaced))
    });
    match out {
        Ok(v) => v,
        Err(never) => match never {},
    }
}

/// `predicate` with the columns a projection right below computes written out: the optimizer moves an expression the
/// predicate repeats there, which would hide `x = 1 AND NOT (x = 1)`.
fn inlined(predicate: &Arc<Expr>, input: &LogicalPlan) -> Arc<Expr> {
    let mut computed: AttrMap<Arc<Expr>> = AttrMap::default();
    if let PlanNode::Project { exprs, .. } = &input.node {
        for e in exprs {
            if let ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) = &e.node
                && is_deterministic(expr)
            {
                computed.insert(output.id, Arc::clone(expr));
            }
        }
    }
    substitute(predicate, &computed)
}

/// Whether Spark's `ConstantPropagation` folds `e` to `false`: a column one conjunct sets equal to a literal is
/// replaced by it in the comparisons of the others. As in Spark, `IN`, `IS NULL` and two ranges that exclude each
/// other are not seen through (`x > 2 AND x < 1` is no contradiction). So is a condition next to its own negation
/// (`BooleanSimplification`).
fn contradicts(e: &Arc<Expr>) -> bool {
    let all: Vec<_> = conjuncts(e).iter().map(single_in).collect();
    let facts: Vec<_> = all.iter().filter_map(fact).collect();
    if facts.iter().enumerate().any(|(i, a)| {
        facts
            .iter()
            .skip(i + 1)
            .any(|b| a.negated != b.negated && a.is_same(b))
    }) {
        return true;
    }
    let mut constants: AttrMap<Arc<Expr>> = AttrMap::default();
    let mut rest = Vec::new();
    for c in &all {
        match constant(c) {
            Some((id, value)) if !constants.contains_key(&id) => {
                constants.insert(id, value);
            }
            _ => rest.push(c),
        }
    }
    !constants.is_empty()
        && rest.into_iter().any(|c| {
            let out = Arc::clone(c).transform_up(&mut |x| {
                Ok::<_, Infallible>(match builtin(&x) {
                    Some((op, ..)) if is_comparison(op) => substitute(&x, &constants),
                    _ => x,
                })
            });
            match out {
                Ok(v) => never_true(&fold(&v)),
                Err(never) => match never {},
            }
        })
}

/// `x IN (v)` as `x = v`, as Spark's `OptimizeIn` writes it; any other expression unchanged.
fn single_in(e: &Arc<Expr>) -> Arc<Expr> {
    match builtin(e) {
        Some((Builtin::In, [x, v], _)) => call(
            Builtin::Eq,
            vec![Arc::clone(x), Arc::clone(v)],
            DataType::Boolean,
        ),
        _ => Arc::clone(e),
    }
}

/// A condition or its negation, with the comparisons written as `=`, `<=>` and `<` as Spark canonicalizes them.
struct Fact<'a> {
    /// The comparison and its operands; `None` when `condition` is no comparison.
    comparison: Option<(Builtin, [&'a Arc<Expr>; 2])>,
    condition: &'a Arc<Expr>,
    negated: bool,
}

impl Fact<'_> {
    fn is_same(&self, other: &Self) -> bool {
        match (&self.comparison, &other.comparison) {
            (Some((op, [a, b])), Some((other_op, [x, y]))) => {
                op == other_op
                    && (same(a, x) && same(b, y) || *op != Builtin::Lt && same(a, y) && same(b, x))
            }
            (None, None) => same(self.condition, other.condition),
            _ => false,
        }
    }
}

/// `e` as a [`Fact`]; `None` where Spark does not recognize the negation: it rewrites `NOT` of a null check, `AND`
/// and `OR` first, and a non-deterministic condition is a new value each time.
fn fact(e: &Arc<Expr>) -> Option<Fact<'_>> {
    if !is_deterministic(e) {
        return None;
    }
    let (mut condition, mut negated) = (e, false);
    while let Some((Builtin::Not, [inner], _)) = builtin(condition) {
        condition = inner;
        negated = !negated;
    }
    let mut comparison = None;
    match builtin(condition) {
        Some((Builtin::IsNull | Builtin::IsNotNull | Builtin::And | Builtin::Or, ..)) => {
            return None;
        }
        Some((op, [a, b], _)) if is_comparison(op) => {
            let (op, operands, flipped) = match op {
                Builtin::Gt => (Builtin::Lt, [b, a], false),
                Builtin::LtEq => (Builtin::Lt, [b, a], true),
                Builtin::GtEq => (Builtin::Lt, [a, b], true),
                _ => (op, [a, b], false),
            };
            comparison = Some((op, operands));
            negated ^= flipped;
        }
        _ => {}
    }
    Some(Fact {
        comparison,
        condition,
        negated,
    })
}

/// The column and the literal of `col = lit` or `col <=> lit`, in either order.
fn constant(e: &Arc<Expr>) -> Option<(AttrId, Arc<Expr>)> {
    let (Builtin::Eq | Builtin::EqNullSafe, [a, b], _) = builtin(e)? else {
        return None;
    };
    let (column, value) = if matches!(a.node, ExprNode::Literal(_)) {
        (b, a)
    } else {
        (a, b)
    };
    match (&column.node, &value.node) {
        (ExprNode::Resolved(ResolvedExpr::Column(c)), ExprNode::Literal(_)) => {
            Some((c.id, Arc::clone(value)))
        }
        _ => None,
    }
}

fn is_comparison(op: Builtin) -> bool {
    matches!(
        op,
        Builtin::Eq
            | Builtin::EqNullSafe
            | Builtin::Lt
            | Builtin::LtEq
            | Builtin::Gt
            | Builtin::GtEq
    )
}

/// Spark's name of an outer join type.
fn outer_name(kind: JoinKind) -> Option<&'static str> {
    match kind {
        JoinKind::LeftOuter => Some("LEFT OUTER"),
        JoinKind::RightOuter => Some("RIGHT OUTER"),
        JoinKind::FullOuter => Some("FULL OUTER"),
        _ => None,
    }
}

fn refused(join_type: &str, left_plan: String, right_plan: String) -> KrishivError {
    LegacyErrorTemp1211 {
        join_type: join_type.to_owned(),
        left_plan,
        right_plan,
    }
    .into()
}

/// Whether a conjunct is the literal `false` or `NULL`.
fn never_true(e: &Arc<Expr>) -> bool {
    matches!(
        &e.node,
        ExprNode::Literal(Literal::Boolean(false) | Literal::Null(_))
    )
}

/// Inner and cross joins with only filters and deterministic projections between them.
#[derive(Default)]
struct Group<'a> {
    /// The joined relations in written order, each with the kind of the join it is a direct input of.
    leaves: Vec<(&'a Arc<LogicalPlan>, JoinKind)>,
    /// The joins, filters and projections above the leaves.
    nodes: Vec<&'a Arc<LogicalPlan>>,
    /// Every conjunct of the join conditions and filters.
    conjuncts: Vec<Arc<Expr>>,
    /// What each column a projection computes reads.
    computed: AttrMap<Attrs>,
}

impl<'a> Group<'a> {
    /// The group whose topmost node is `p`; `None` when no inner or cross join is there.
    fn of(p: &'a Arc<LogicalPlan>) -> Option<Self> {
        join_below(p)?;
        let mut group = Self::default();
        let mut stack = vec![(p, JoinKind::Inner)];
        while let Some((p, side_of)) = stack.pop() {
            let Some(join) = join_below(p) else {
                group.leaves.push((p, side_of));
                continue;
            };
            let mut at = p;
            while !Arc::ptr_eq(at, join) {
                group.nodes.push(at);
                at = match &at.node {
                    PlanNode::Filter { input, predicate } => {
                        group.conjuncts.extend(conjuncts(predicate));
                        input
                    }
                    PlanNode::Project { input, exprs } => {
                        for e in exprs {
                            if let ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) =
                                &e.node
                            {
                                group.computed.insert(output.id, references(expr));
                            }
                        }
                        input
                    }
                    _ => break,
                };
            }
            group.nodes.push(join);
            if let PlanNode::Join {
                left,
                right,
                kind,
                condition,
            } = &join.node
            {
                if let JoinCondition::On(e) = condition {
                    group.conjuncts.extend(conjuncts(e));
                }
                stack.push((right, *kind));
                stack.push((left, *kind));
            }
        }
        Some(group)
    }

    fn never_true(&self) -> bool {
        self.conjuncts.iter().any(never_true)
    }

    /// The leaf columns `e` reads, through the projections of the group.
    fn reads(&self, e: &Expr, columns: &Attrs) -> Attrs {
        let mut out = Attrs::default();
        let mut visited = Attrs::default();
        let mut stack: Vec<AttrId> = references(e).into_iter().collect();
        while let Some(id) = stack.pop() {
            if !visited.insert(id) {
                continue;
            }
            if columns.contains(&id) {
                out.insert(id);
            } else if let Some(read) = self.computed.get(&id) {
                stack.extend(read.iter().copied());
            }
        }
        out
    }

    /// Joins the leaves as Spark's `ReorderJoin.createOrderedJoin` does: next the first relation that a condition
    /// links to those already joined, else the first one left, which must then be a side of a written `CROSS JOIN`.
    fn check(&self) -> Result<(), KrishivError> {
        let outputs: Vec<Attrs> = self.leaves.iter().map(|(p, _)| output_ids(p)).collect();
        let columns: Attrs = outputs.iter().flatten().copied().collect();
        let reads: Vec<Attrs> = self
            .conjuncts
            .iter()
            .flat_map(|c| std::iter::once(Arc::clone(c)).chain(common_equalities(c)))
            .map(|c| self.reads(&c, &columns))
            .collect();

        let mut rest = self.leaves.iter().zip(&outputs).collect::<Vec<_>>();
        if rest.is_empty() {
            return Ok(());
        }
        let ((first, first_kind), first_output) = rest.remove(0);
        let mut joined = first_output.clone();
        let mut joined_plans = vec![*first];
        let mut joined_kind = *first_kind;
        while !rest.is_empty() {
            let linked = rest.iter().position(|(_, output)| {
                reads.iter().any(|read| {
                    !read.is_disjoint(&joined)
                        && !read.is_disjoint(output)
                        && read
                            .iter()
                            .all(|a| joined.contains(a) || output.contains(a))
                })
            });
            let ((leaf, kind), output) = rest.remove(linked.unwrap_or(0));
            if linked.is_none() && joined_kind != JoinKind::Cross && *kind != JoinKind::Cross {
                let left: Vec<String> = joined_plans.iter().map(ToString::to_string).collect();
                return Err(refused("INNER", left.join("\n"), leaf.to_string()));
            }
            joined.extend(output.iter().copied());
            joined_plans.push(leaf);
            joined_kind = JoinKind::Inner;
        }
        Ok(())
    }
}

/// The inner or cross join `p` is, or has below filters and deterministic projections only.
fn join_below(mut p: &Arc<LogicalPlan>) -> Option<&Arc<LogicalPlan>> {
    loop {
        p = match &p.node {
            PlanNode::Join {
                kind: JoinKind::Inner | JoinKind::Cross,
                ..
            } => return Some(p),
            PlanNode::Filter { input, .. } => input,
            PlanNode::Project { input, exprs } if exprs.iter().all(|e| is_deterministic(e)) => {
                input
            }
            _ => return None,
        };
    }
}
