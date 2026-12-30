// SPDX-License-Identifier: Apache-2.0
//! A security barrier at lowering (design `P3-E14-security-barrier.md` §6): no physical node. The
//! input is planned as it is, its scans join the planner's guarded set (which the finished plan
//! carries for `profile_scans`, and which probe fusion skips), and its runtime-filter sites are
//! cleared, so no join's build filters a scan inside it. A scan that decides once (a Python data
//! source) is not asked to decide inside it: the policy's filter stays above the scan.
//!
//! The printed tree stops at the barrier (E14): `SecurityBarrier [table ..]` has no inputs, so
//! `EXPLAIN`, a profile, the plan codec and the query history never hold the policy's filter,
//! its masks or what is below them.
//!
//! Every expression under a barrier is marked as the policy's before planning
//! ([`mark_policies`]): the mark travels with the expression (the plan codec carries origins), so
//! wherever it is compiled, its error becomes a permission refusal that shows nothing of the row.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;

use krishiv_plan::{Expr, ExprNode, LogicalPlan, Origin, PlanNode, PolicyRef, SourceId, Span};

use super::build::{Planned, Planner};
use super::explain::ExplainNode;
use crate::error::Result;
use crate::physical::ScanId;

impl Planner<'_> {
    /// The planned input of a barrier of `policy` over `input`.
    pub(super) fn barrier(
        &mut self,
        input: &Arc<LogicalPlan>,
        policy: &PolicyRef,
    ) -> Result<Planned> {
        self.barrier_over(policy, |planner| planner.plan(input))
    }

    /// [`Self::barrier`] over an input that `plan` plans.
    pub(super) fn barrier_over(
        &mut self,
        policy: &PolicyRef,
        plan: impl FnOnce(&mut Self) -> Result<Planned>,
    ) -> Result<Planned> {
        self.barriers += 1;
        let (planned, scans) = self.with_scans(plan);
        self.barriers -= 1;
        let mut planned = planned?;
        // Every scan the input reads: those numbered while planning it (a shared definition
        // planned from inside counts too: over-marking only hides more) and those of a shared
        // plan an earlier reference outside the barrier planned first.
        self.guarded.extend(scans);
        planned.sites.clear();
        planned.explain = ExplainNode::barrier(format!("[{}]", policy.securable));
        Ok(planned)
    }

    /// The printed tree of a shared plan: nothing of it when it is first planned inside a
    /// barrier, because its tree is then the policy's.
    pub(super) fn shared_explain(&self, explain: ExplainNode) -> ExplainNode {
        if self.barriers > 0 {
            ExplainNode::barrier("")
        } else {
            explain
        }
    }

    /// `input` planned, with every scan it reads: the ids numbered while planning it and the
    /// scans of the shared plans it reads that were planned before. They are also counted for
    /// the enclosing barrier or shared plan, if any.
    pub(super) fn planned_with_scans(
        &mut self,
        input: &Arc<LogicalPlan>,
    ) -> (Result<Planned>, Vec<ScanId>) {
        self.with_scans(|planner| planner.plan(input))
    }

    fn with_scans(
        &mut self,
        plan: impl FnOnce(&mut Self) -> Result<Planned>,
    ) -> (Result<Planned>, Vec<ScanId>) {
        let first = self.next_scan;
        self.scan_reads.push(Vec::new());
        let planned = plan(self);
        let mut scans = self.scan_reads.pop().unwrap_or_default();
        scans.extend((first..self.next_scan).map(ScanId));
        // A set: a shared plan read twice (and so on up a chain of shared plans) would otherwise
        // double its ids at every level.
        scans.sort_unstable();
        scans.dedup();
        if let Some(parent) = self.scan_reads.last_mut() {
            parent.extend(scans.iter().copied());
        }
        (planned, scans)
    }
}

/// Rewritten subquery plans by address, each with its original: the planner shares a subquery by
/// identity, so one plan read twice must stay one. The original is kept so its address is not
/// reused.
type Done = HashMap<*const LogicalPlan, (Arc<LogicalPlan>, Arc<LogicalPlan>)>;

/// `root` with every expression under a security barrier marked [`SourceId::POLICY`]. Done after
/// the optimizer, so an expression it built from the policy's is marked too; the subquery plans
/// are entered. A plan without a barrier comes back as it is.
pub(super) fn mark_policies(root: &Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    if !root.reads_through_barrier() {
        return Arc::clone(root);
    }
    infallible(mark(root, false, &mut Done::new()))
}

fn infallible<T>(r: std::result::Result<T, Infallible>) -> T {
    match r {
        Ok(v) => v,
        Err(never) => match never {},
    }
}

/// `plan` with the expressions under its barriers marked, or all of them when `inside` one.
fn mark(
    plan: &Arc<LogicalPlan>,
    inside: bool,
    done: &mut Done,
) -> std::result::Result<Arc<LogicalPlan>, Infallible> {
    Arc::clone(plan).transform_up(&mut |node: Arc<LogicalPlan>| {
        let node = node.map_expressions(|e| mark_expr(e, inside, done))?;
        let PlanNode::SecurityBarrier { input, policy } = &node.node else {
            return Ok(node);
        };
        // Its subquery plans are separate rewrites: a plan read inside and outside is not shared.
        let input = mark(input, true, &mut Done::new())?;
        Ok(Arc::new(
            LogicalPlan::new(PlanNode::SecurityBarrier {
                input,
                policy: policy.clone(),
            })
            .with_origin(node.origin),
        ))
    })
}

fn mark_expr(
    e: Arc<Expr>,
    inside: bool,
    done: &mut Done,
) -> std::result::Result<Arc<Expr>, Infallible> {
    e.transform_up(&mut |e: Arc<Expr>| {
        let node = match &e.node {
            ExprNode::Subquery { kind, plan } => {
                let key = Arc::as_ptr(plan);
                let marked = if let Some((_, marked)) = done.get(&key) {
                    Arc::clone(marked)
                } else {
                    let marked = mark(plan, inside, done)?;
                    done.insert(key, (Arc::clone(plan), Arc::clone(&marked)));
                    marked
                };
                (!Arc::ptr_eq(&marked, plan)).then(|| ExprNode::Subquery {
                    kind: kind.clone(),
                    plan: marked,
                })
            }
            _ => None,
        };
        if node.is_none() && !inside {
            return Ok(e);
        }
        let mut out = Expr::clone(&e);
        if let Some(node) = node {
            out.node = node;
        }
        if inside {
            out.origin = Origin::sql(SourceId::POLICY, Span::new(0, 0));
        }
        Ok(Arc::new(out))
    })
}
