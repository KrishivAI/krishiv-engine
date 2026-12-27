// SPDX-License-Identifier: Apache-2.0
//! `incrementalize`: the rewrite of a materialized view's query `Q` into ΔQ, the [`IvmPlan`] one incremental refresh
//! runs (design `0.4-M1-incrementalization.md` §1-§2.1). It calls [`classify`] first and builds ΔQ only for an
//! incremental plan, so the two agree; a node the rewrite has no operator for (a `WITH` definition or reference the
//! pass subset left, design §1) makes the answer `Full` with that operator rather than an error.

use std::sync::Arc;

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_plan::ivm::reason::{NonIncrementalOp, RecomputeCause, RefreshReason, Retention};
use krishiv_plan::ivm::{IvmOp, IvmPlan, counts_matches, is_linear};
use krishiv_plan::{Builtin, Expr, JoinCondition, JoinKind, LogicalPlan, Plan, PlanNode};

use super::classify::{
    AggregateCalls, AnnotatedNode, Classification, aggregate_causes, classify, grouping_exprs,
};
use super::keys;
use super::ordered::{below_limit, maintains_as_of, top_n, total_order};
use super::scalar::scalar_joins;
use crate::expr::{self, Attrs};

/// What [`incrementalize`] is told about the view beyond its query.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct IvmOptions {
    /// The view's declared `PRIMARY KEY`, as output column positions; it must hold a key the plan proves unique
    /// (M5's check at `CREATE`). With one, ΔQ ends in the [`IvmOp::ServeIndex`] slot.
    pub primary_key: Option<Vec<usize>>,
}

impl IvmOptions {
    /// These options with a declared `PRIMARY KEY` (output column positions).
    #[must_use]
    pub fn with_primary_key(mut self, pk: Vec<usize>) -> Self {
        self.primary_key = Some(pk);
        self
    }
}

/// What [`incrementalize`] made of a query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rewrite {
    /// The query refreshes incrementally by this plan.
    Incremental(IncrementalPlan),
    /// Every refresh recomputes the whole result, for this reason.
    Full(RefreshReason),
}

/// ΔQ with what the refresher, the sink and `EXPLAIN INCREMENTAL` read beside it (design §2.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncrementalPlan {
    delta: IvmPlan,
    annotations: Vec<AnnotatedNode>,
    retention: Retention,
    unique_keys: Vec<Vec<usize>>,
    output_key: Option<Vec<usize>>,
}

impl IncrementalPlan {
    /// ΔQ. Its scans read from the start of the source (epoch 0, design §4) at the version the query pinned; the
    /// refresher (M3) sets the range of a later epoch.
    #[must_use]
    pub const fn delta(&self) -> &IvmPlan {
        &self.delta
    }

    /// The operators that stay incremental but recompute their touched groups ([`classify`]'s annotations).
    #[must_use]
    pub fn annotations(&self) -> &[AnnotatedNode] {
        &self.annotations
    }

    /// How long the operator state is kept.
    #[must_use]
    pub const fn retention(&self) -> &Retention {
        &self.retention
    }

    /// M3's sink key (M3 §2.1): the declared `PRIMARY KEY`, else the `GROUP BY` columns of a top aggregate (global
    /// aggregate: `Some(vec![])`), else all columns under a top `DISTINCT`, else `None` (a bag MV).
    #[must_use]
    pub fn output_key(&self) -> Option<Vec<usize>> {
        self.output_key.clone()
    }

    /// Keys of Q's output the plan proves unique (M5 §2), bottom-up; independent of any declared key. Minimal sets
    /// only (no superset of another entry), sorted, so the order is stable for `EXPLAIN` and the M5 error message.
    #[must_use]
    pub fn unique_keys(&self) -> Vec<Vec<usize>> {
        self.unique_keys.clone()
    }
}

/// Rewrites `plan` — the plan `Options::for_incremental()` optimized (design §1) — into ΔQ, or says why every refresh
/// recomputes it.
///
/// # Errors
/// An internal error when a declared `PRIMARY KEY` holds no key the plan proves unique (M5's check at `CREATE` lets
/// none through), or when ΔQ comes out in a shape its operators refuse (a rewrite bug).
pub fn incrementalize(plan: &Plan, options: &IvmOptions) -> Result<Rewrite, KrishivError> {
    let (annotations, retention) = match classify(plan) {
        Classification::Full(reason) => return Ok(Rewrite::Full(reason)),
        Classification::Incremental {
            annotations,
            retention,
        } => (annotations, retention),
    };
    // The order at each limit must be total: ties would let two refreshes keep different rows.
    let root = &total_order(&scalar_joins(plan.root())?)?;
    let mut delta = match build(root)? {
        Ok(delta) => delta,
        Err(op) => return Ok(Rewrite::Full(RefreshReason::NonIncrementalOperator(op))),
    };
    let unique_keys = keys::unique_keys(root);
    let output_key = match &options.primary_key {
        Some(pk) => {
            if !unique_keys.iter().any(|k| k.iter().all(|c| pk.contains(c))) {
                return Err(InternalError {
                    message: format!(
                        "the declared PRIMARY KEY {pk:?} holds none of the keys the plan proves unique \
                         ({unique_keys:?}); M5's check refuses it at CREATE"
                    ),
                }
                .into());
            }
            delta = IvmPlan::try_new(
                IvmOp::ServeIndex { pk: pk.clone() },
                Arc::clone(root),
                vec![delta],
            )?;
            Some(pk.clone())
        }
        None => keys::output_key(root),
    };
    Ok(Rewrite::Incremental(IncrementalPlan {
        delta,
        annotations,
        retention,
        unique_keys,
        output_key,
    }))
}

/// A step of the rewrite's walk.
enum Frame<'a> {
    /// Rewrite this node.
    Enter(&'a Arc<LogicalPlan>),
    /// Its inputs are rewritten (on top of the results stack): build the node.
    Exit(&'a Arc<LogicalPlan>, Exit<'a>),
}

/// How a node is built from its rewritten inputs.
enum Exit<'a> {
    /// An [`IvmOp::Linear`] over this many inputs.
    Linear(usize),
    /// A unary operator.
    Unary(IvmOp),
    /// An as-of join over its left Δ, then its right Δ.
    AsOf,
    /// An inner or cross join with no equality, over its left Δ, then its right Δ.
    Theta,
    /// A recursive CTE over its anchor Δ, then its term Δ.
    Loop,
    /// An [`IvmOp::DeltaJoin`] over the flattened inner-join tree: each leaf with its join keys.
    Join(Vec<Leaf<'a>>),
    /// An [`IvmOp::DeltaMatchJoin`] over its left and right inputs, each with its join keys (none without an equality).
    Match([Leaf<'a>; 2]),
}

/// An input of a flattened inner-join tree with its equi-join keys.
type Leaf<'a> = (&'a Arc<LogicalPlan>, Vec<Arc<Expr>>);

/// ΔQ for `root`, children before parents without recursion; `Err(op)` for a node with no rule.
fn build(root: &Arc<LogicalPlan>) -> Result<Result<IvmPlan, NonIncrementalOp>, KrishivError> {
    let other = |name: &str| Ok(Err(NonIncrementalOp::Other(name.to_owned())));
    let mut stack = vec![Frame::Enter(root)];
    let mut done: Vec<IvmPlan> = Vec::new();
    while let Some(frame) = stack.pop() {
        match frame {
            // A subquery `scalar_joins` left in place has no Δ of its own.
            Frame::Enter(p) if holds_subquery(p) => return Ok(Err(NonIncrementalOp::CrossJoin)),
            Frame::Enter(p) => match &p.node {
                PlanNode::Scan(scan) => done.push(IvmPlan::try_new(
                    IvmOp::DeltaScan {
                        from: None,
                        to: scan.version,
                    },
                    Arc::clone(p),
                    Vec::new(),
                )?),
                PlanNode::OneRowRelation
                | PlanNode::InlineTable { .. }
                | PlanNode::Range { .. } => {
                    done.push(IvmPlan::try_new(
                        IvmOp::Constant,
                        Arc::clone(p),
                        Vec::new(),
                    )?);
                }
                PlanNode::Join {
                    kind: JoinKind::Inner | JoinKind::Cross,
                    ..
                } => {
                    let Some((left, right, on)) = inner_join(p) else {
                        return other("unresolved_join");
                    };
                    let Some(pairs) = equi_pairs(left, right, &on) else {
                        return other("unresolved_join");
                    };
                    if pairs.is_empty() {
                        stack.push(Frame::Exit(p, Exit::Theta));
                        stack.push(Frame::Enter(right));
                        stack.push(Frame::Enter(left));
                        continue;
                    }
                    let Some(leaves) = join_leaves(p) else {
                        return other("unresolved_join");
                    };
                    let inputs: Vec<&Arc<LogicalPlan>> =
                        leaves.iter().map(|(leaf, _)| *leaf).collect();
                    stack.push(Frame::Exit(p, Exit::Join(leaves)));
                    stack.extend(inputs.into_iter().rev().map(Frame::Enter));
                }
                PlanNode::Join {
                    left,
                    right,
                    kind,
                    condition,
                } if counts_matches(*kind) => {
                    let Some(pairs) = equi_pairs(left, right, &join_conjuncts(condition)) else {
                        return other("unresolved_join");
                    };
                    let (l, r) = pairs.into_iter().unzip();
                    stack.push(Frame::Exit(p, Exit::Match([(left, l), (right, r)])));
                    stack.push(Frame::Enter(right));
                    stack.push(Frame::Enter(left));
                }
                PlanNode::Aggregate {
                    input,
                    grouping,
                    aggregates,
                    ..
                } => {
                    let group_keys: Vec<&Expr> = grouping_exprs(grouping)
                        .map(Iterator::collect)
                        .unwrap_or_default();
                    let Some(AggregateCalls { causes, has_call }) =
                        aggregate_causes(&group_keys, aggregates)
                    else {
                        return Ok(Err(NonIncrementalOp::NonLinearAggregate));
                    };
                    let op = if !has_call {
                        // `SELECT DISTINCT` (the analyzer's aggregate grouping every column) or a `GROUP BY` with no
                        // aggregate call: a weight count per group.
                        IvmOp::IncDistinct
                    } else if let Some(cause) = causes.first() {
                        IvmOp::RecomputeGroups(*cause)
                    } else {
                        IvmOp::IncAggregate
                    };
                    stack.push(Frame::Exit(p, Exit::Unary(op)));
                    stack.push(Frame::Enter(input));
                }
                PlanNode::Window { input, .. } => {
                    let op = IvmOp::RecomputeGroups(RecomputeCause::WindowPartition);
                    stack.push(Frame::Exit(p, Exit::Unary(op)));
                    stack.push(Frame::Enter(input));
                }
                PlanNode::Distinct { input } => {
                    stack.push(Frame::Exit(p, Exit::Unary(IvmOp::IncDistinct)));
                    stack.push(Frame::Enter(input));
                }
                PlanNode::Limit { .. } | PlanNode::Offset { .. } => {
                    let Some(top) = top_n(p) else {
                        return other("unresolved_or_unknown_operator");
                    };
                    // The state sits at the sort; the limits down to it are part of its range, the rest is linear.
                    let mut at = p;
                    while !matches!(at.node, PlanNode::Sort { .. }) {
                        if !matches!(at.node, PlanNode::Limit { .. } | PlanNode::Offset { .. }) {
                            stack.push(Frame::Exit(at, Exit::Linear(1)));
                        }
                        let Some(input) = below_limit(&at.node) else {
                            return other("unresolved_or_unknown_operator");
                        };
                        at = input;
                    }
                    let PlanNode::Sort { input, .. } = &top.sort.node else {
                        return other("unresolved_or_unknown_operator");
                    };
                    let op = IvmOp::TopN {
                        offset: top.offset,
                        limit: top.limit,
                    };
                    stack.push(Frame::Exit(top.sort, Exit::Unary(op)));
                    stack.push(Frame::Enter(input));
                }
                node @ PlanNode::AsOfJoin { left, right, .. } if maintains_as_of(node) => {
                    stack.push(Frame::Exit(p, Exit::AsOf));
                    stack.push(Frame::Enter(right));
                    stack.push(Frame::Enter(left));
                }
                PlanNode::UnionLoop {
                    anchor, recursive, ..
                } => {
                    stack.push(Frame::Exit(p, Exit::Loop));
                    stack.push(Frame::Enter(recursive));
                    stack.push(Frame::Enter(anchor));
                }
                PlanNode::UnionLoopRef { .. } => {
                    done.push(IvmPlan::try_new(
                        IvmOp::LoopDelta,
                        Arc::clone(p),
                        Vec::new(),
                    )?);
                }
                node if is_linear(node) => {
                    let mut children = Vec::new();
                    p.for_each_child(&mut |c| children.push(c));
                    stack.push(Frame::Exit(p, Exit::Linear(children.len())));
                    stack.extend(children.into_iter().rev().map(Frame::Enter));
                }
                // The rest includes `WITH` references and partial aggregates, which `classify`
                // accepts but ΔQ has no node for: the subset inlines every deterministic definition
                // (review 00698d643 N2) and leaves eager aggregation off.
                _ => return other("unresolved_or_unknown_operator"),
            },
            Frame::Exit(p, exit) => {
                let node = match exit {
                    Exit::Linear(n) => {
                        let inputs = take(&mut done, n)?;
                        IvmPlan::try_new(IvmOp::Linear, Arc::clone(p), inputs)?
                    }
                    Exit::Theta => {
                        let inputs = take(&mut done, 2)?;
                        IvmPlan::try_new(IvmOp::DeltaThetaJoin, Arc::clone(p), inputs)?
                    }
                    Exit::Loop => {
                        let inputs = take(&mut done, 2)?;
                        IvmPlan::try_new(IvmOp::DeltaLoop, Arc::clone(p), inputs)?
                    }
                    Exit::AsOf => {
                        let inputs = take(&mut done, 2)?;
                        IvmPlan::try_new(IvmOp::DeltaAsOf, Arc::clone(p), inputs)?
                    }
                    Exit::Unary(op) => {
                        let inputs = take(&mut done, 1)?;
                        IvmPlan::try_new(op, Arc::clone(p), inputs)?
                    }
                    Exit::Join(leaves) => {
                        let inputs = take(&mut done, leaves.len())?;
                        IvmPlan::try_new(IvmOp::DeltaJoin, Arc::clone(p), arrange(leaves, inputs)?)?
                    }
                    Exit::Match(sides) => {
                        let inputs = take(&mut done, 2)?;
                        let arranged = arrange(sides, inputs)?;
                        IvmPlan::try_new(IvmOp::DeltaMatchJoin, Arc::clone(p), arranged)?
                    }
                };
                done.push(node);
            }
        }
    }
    match (done.pop(), done.is_empty()) {
        (Some(delta), true) => Ok(Ok(delta)),
        _ => Err(internal("the rewrite left other than one plan")),
    }
}

/// Whether an expression of `p` itself holds a subquery.
fn holds_subquery(p: &LogicalPlan) -> bool {
    let mut found = false;
    p.for_each_expr(&mut |e| found |= expr::has_subquery(e));
    found
}

/// The last `n` results, in order.
fn take(done: &mut Vec<IvmPlan>, n: usize) -> Result<Vec<IvmPlan>, KrishivError> {
    let at = done
        .len()
        .checked_sub(n)
        .ok_or_else(|| internal("an operator lacks its inputs"))?;
    Ok(done.split_off(at))
}

/// The inputs of the n-way join under `top`, left to right, each with its equi-join keys: the side of every
/// equality conjunct of the merged joins' conditions that reads only that input, when the other side reads only the
/// other inputs. An inner or cross join directly below a merged one is merged only when it joins on the same key
/// tuple (`A.x = B.x = C.x`); any other child join is an input of its own, a 2-way link of a chain (design §2 r6
/// R9). `None` when an output is unresolved.
fn join_leaves(top: &Arc<LogicalPlan>) -> Option<Vec<Leaf<'_>>> {
    enum Visit<'a> {
        Merge(&'a Arc<LogicalPlan>),
        Leaf(&'a Arc<LogicalPlan>),
    }
    let mut leaves: Vec<&Arc<LogicalPlan>> = Vec::new();
    let mut conds: Vec<Arc<Expr>> = Vec::new();
    let mut stack = vec![Visit::Merge(top)];
    while let Some(visit) = stack.pop() {
        let p = match visit {
            Visit::Leaf(p) => {
                leaves.push(p);
                continue;
            }
            Visit::Merge(p) => p,
        };
        let Some((left, right, on)) = inner_join(p) else {
            leaves.push(p);
            continue;
        };
        let pairs = equi_pairs(left, right, &on)?;
        conds.extend(on);
        let mut children = Vec::with_capacity(2);
        for (child, side) in [(left, Side::Left), (right, Side::Right)] {
            let merge = match inner_join(child) {
                Some((l, r, child_on)) => {
                    let mine: Vec<&Arc<Expr>> = pairs
                        .iter()
                        .map(|(x, y)| if side == Side::Left { x } else { y })
                        .collect();
                    same_key_tuple(&mine, &equi_pairs(l, r, &child_on)?)
                }
                None => false,
            };
            children.push(if merge {
                Visit::Merge(child)
            } else {
                Visit::Leaf(child)
            });
        }
        stack.extend(children.into_iter().rev());
    }
    let attrs: Vec<Attrs> = leaves
        .iter()
        .map(|l| Some(l.resolved_output()?.into_iter().map(|c| c.id).collect()))
        .collect::<Option<_>>()?;
    let mut out = Vec::with_capacity(leaves.len());
    for (i, leaf) in leaves.iter().enumerate() {
        let others: Attrs = attrs
            .iter()
            .enumerate()
            .filter(|(j, _)| *j != i)
            .flat_map(|(_, a)| a.iter().copied())
            .collect();
        let within = |e: &Expr, side: &Attrs| {
            let refs = expr::references(e);
            !refs.is_empty() && refs.is_subset(side)
        };
        let mut keys: Vec<Arc<Expr>> = Vec::new();
        for c in &conds {
            let Some((Builtin::Eq | Builtin::EqNullSafe, [x, y], _)) = expr::builtin(c) else {
                continue;
            };
            for (mine, theirs) in [(x, y), (y, x)] {
                if within(mine, &attrs[i])
                    && within(theirs, &others)
                    && !keys.iter().any(|k| expr::same(k, mine))
                {
                    keys.push(Arc::clone(mine));
                }
            }
        }
        out.push((*leaf, keys));
    }
    Some(out)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Side {
    Left,
    Right,
}

/// An inner or cross join's left and right inputs and the conjuncts of its condition.
type InnerJoin<'a> = (&'a Arc<LogicalPlan>, &'a Arc<LogicalPlan>, Vec<Arc<Expr>>);

/// An inner or cross join's inputs and the conjuncts of its condition.
fn inner_join(p: &LogicalPlan) -> Option<InnerJoin<'_>> {
    let PlanNode::Join {
        left,
        right,
        kind: JoinKind::Inner | JoinKind::Cross,
        condition,
    } = &p.node
    else {
        return None;
    };
    Some((left, right, join_conjuncts(condition)))
}

fn join_conjuncts(condition: &JoinCondition) -> Vec<Arc<Expr>> {
    match condition {
        JoinCondition::On(on) => expr::conjuncts(on),
        _ => Vec::new(),
    }
}

/// The rewritten inputs of a join, each arranged by its keys.
fn arrange<'a>(
    leaves: impl IntoIterator<Item = Leaf<'a>>,
    inputs: Vec<IvmPlan>,
) -> Result<Vec<IvmPlan>, KrishivError> {
    leaves
        .into_iter()
        .zip(inputs)
        .map(|((leaf, keys), input)| {
            IvmPlan::try_new(IvmOp::Arrange { keys }, Arc::clone(leaf), vec![input])
        })
        .collect()
}

/// The equality conjuncts of `conds` joining `left` to `right`, each as (left side, right side). `None` when an
/// output is unresolved.
fn equi_pairs(
    left: &LogicalPlan,
    right: &LogicalPlan,
    conds: &[Arc<Expr>],
) -> Option<Vec<(Arc<Expr>, Arc<Expr>)>> {
    let attrs = |p: &LogicalPlan| -> Option<Attrs> {
        Some(p.resolved_output()?.into_iter().map(|c| c.id).collect())
    };
    let (l, r) = (attrs(left)?, attrs(right)?);
    let within = |e: &Expr, side: &Attrs| {
        let refs = expr::references(e);
        !refs.is_empty() && refs.is_subset(side)
    };
    let mut out = Vec::new();
    for c in conds {
        let Some((Builtin::Eq | Builtin::EqNullSafe, [x, y], _)) = expr::builtin(c) else {
            continue;
        };
        if within(x, &l) && within(y, &r) {
            out.push((Arc::clone(x), Arc::clone(y)));
        } else if within(y, &l) && within(x, &r) {
            out.push((Arc::clone(y), Arc::clone(x)));
        }
    }
    Some(out)
}

/// Whether the parent's key on a child join's side, `mine` (one expression per equality of the parent), is the
/// child's own key tuple: as many equalities, each parent key one side of a distinct child equality.
fn same_key_tuple(mine: &[&Arc<Expr>], child: &[(Arc<Expr>, Arc<Expr>)]) -> bool {
    if mine.len() != child.len() {
        return false;
    }
    let mut used = vec![false; child.len()];
    mine.iter().all(|k| {
        let found = child
            .iter()
            .enumerate()
            .position(|(j, (x, y))| !used[j] && (expr::same(k, x) || expr::same(k, y)));
        found.is_some_and(|j| {
            used[j] = true;
            true
        })
    })
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: format!("IVM rewrite: {message}"),
    }
    .into()
}
