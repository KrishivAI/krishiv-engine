// SPDX-License-Identifier: Apache-2.0
//! `incrementalize`: the rewrite of a materialized view's query `Q` into ΔQ, the [`IvmPlan`] one incremental refresh
//! runs (design `0.4-M1-incrementalization.md` §1-§2.1). It calls [`classify`] first and builds ΔQ only for an
//! incremental plan, so the two agree; a node the rewrite has no operator for (a `WITH` definition or reference the
//! pass subset left, design §1) makes the answer `Full` with that operator rather than an error.

use std::sync::Arc;

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_plan::ivm::reason::{NonIncrementalOp, RefreshReason, Retention};
use krishiv_plan::ivm::{IvmOp, IvmPlan, is_linear};
use krishiv_plan::{Builtin, Expr, JoinCondition, JoinKind, LogicalPlan, Plan, PlanNode};

use super::classify::{AnnotatedNode, Classification, aggregate_causes, classify};
use super::keys;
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
    let root = plan.root();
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
    /// An [`IvmOp::DeltaJoin`] over the flattened inner-join tree: each leaf with its join keys.
    Join(Vec<Leaf<'a>>),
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
                    let Some(leaves) = join_leaves(p) else {
                        return other("unresolved_join");
                    };
                    let inputs: Vec<&Arc<LogicalPlan>> =
                        leaves.iter().map(|(leaf, _)| *leaf).collect();
                    stack.push(Frame::Exit(p, Exit::Join(leaves)));
                    stack.extend(inputs.into_iter().rev().map(Frame::Enter));
                }
                PlanNode::Aggregate {
                    input, aggregates, ..
                } => {
                    let Some(causes) = aggregate_causes(aggregates) else {
                        return Ok(Err(NonIncrementalOp::NonLinearAggregate));
                    };
                    let op = if !aggregates.iter().any(|a| expr::has_aggregate(a)) {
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
                PlanNode::Distinct { input } => {
                    stack.push(Frame::Exit(p, Exit::Unary(IvmOp::IncDistinct)));
                    stack.push(Frame::Enter(input));
                }
                node if is_linear(node) => {
                    let mut children = Vec::new();
                    p.for_each_child(&mut |c| children.push(c));
                    stack.push(Frame::Exit(p, Exit::Linear(children.len())));
                    stack.extend(children.into_iter().rev().map(Frame::Enter));
                }
                // `classify` accepts them, but ΔQ has no node: the subset inlines every deterministic definition
                // (review 00698d643 N2).
                PlanNode::WithCte { .. } | PlanNode::CteRef(_) => return other("cte"),
                // Only eager aggregation makes one, which the subset leaves off.
                PlanNode::PartialAggregate { .. } => return other("partial_aggregate"),
                _ => return other("unresolved_or_unknown_operator"),
            },
            Frame::Exit(p, exit) => {
                let node = match exit {
                    Exit::Linear(n) => {
                        let inputs = take(&mut done, n)?;
                        IvmPlan::try_new(IvmOp::Linear, Arc::clone(p), inputs)?
                    }
                    Exit::Unary(op) => {
                        let inputs = take(&mut done, 1)?;
                        IvmPlan::try_new(op, Arc::clone(p), inputs)?
                    }
                    Exit::Join(leaves) => {
                        let inputs = take(&mut done, leaves.len())?;
                        let arranged = leaves
                            .into_iter()
                            .zip(inputs)
                            .map(|((leaf, keys), input)| {
                                IvmPlan::try_new(
                                    IvmOp::Arrange { keys },
                                    Arc::clone(leaf),
                                    vec![input],
                                )
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        IvmPlan::try_new(IvmOp::DeltaJoin, Arc::clone(p), arranged)?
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

/// The last `n` results, in order.
fn take(done: &mut Vec<IvmPlan>, n: usize) -> Result<Vec<IvmPlan>, KrishivError> {
    let at = done
        .len()
        .checked_sub(n)
        .ok_or_else(|| internal("an operator lacks its inputs"))?;
    Ok(done.split_off(at))
}

/// The inputs of the inner-join tree under `top` (inner and cross joins directly below one another), left to right,
/// each with its equi-join keys: the side of every equality conjunct of the tree's conditions that reads only that
/// input, when the other side reads only the other inputs. `None` when an input's output is unresolved.
fn join_leaves(top: &Arc<LogicalPlan>) -> Option<Vec<Leaf<'_>>> {
    let mut leaves: Vec<&Arc<LogicalPlan>> = Vec::new();
    let mut conds: Vec<Arc<Expr>> = Vec::new();
    let mut stack = vec![top];
    while let Some(p) = stack.pop() {
        match &p.node {
            PlanNode::Join {
                left,
                right,
                kind: JoinKind::Inner | JoinKind::Cross,
                condition,
            } => {
                if let JoinCondition::On(on) = condition {
                    conds.extend(expr::conjuncts(on));
                }
                stack.push(right);
                stack.push(left);
            }
            _ => leaves.push(p),
        }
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

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: format!("IVM rewrite: {message}"),
    }
    .into()
}
