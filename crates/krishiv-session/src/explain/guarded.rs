// SPDX-License-Identifier: Apache-2.0
//! The relations of a plan whose estimates `EXPLAIN COST` prints: those with no guarded table below
//! them (E14), whether it is read in place, from a cached relation or through a `WITH` definition.

use std::collections::HashSet;
use std::sync::Arc;

use krishiv_exec::planner::TableProviderResolver;
use krishiv_plan::{AttrId, LogicalPlan, PlanNode};

use super::plan_children;

/// The nodes of a plan, subquery plans included, that read no guarded table, by address. It holds
/// for the plan it was made from and while that plan lives.
pub(super) struct Open(HashSet<*const LogicalPlan>);

impl Open {
    /// The open nodes of `root`, whose tables `tables` resolves.
    pub(super) fn of(root: &Arc<LogicalPlan>, tables: &dyn TableProviderResolver) -> Self {
        // Every node once, its children after it.
        let mut nodes: Vec<(Arc<LogicalPlan>, Vec<Arc<LogicalPlan>>)> = Vec::new();
        let mut seen = HashSet::new();
        let mut stack = vec![Arc::clone(root)];
        while let Some(p) = stack.pop() {
            if seen.insert(Arc::as_ptr(&p)) {
                let children = plan_children(&p);
                stack.extend(children.iter().cloned());
                nodes.push((p, children));
            }
        }
        let mut guarded: HashSet<*const LogicalPlan> = HashSet::new();
        // The output attributes of the guarded definitions, which their references name.
        let mut definitions: HashSet<Vec<AttrId>> = HashSet::new();
        // Until nothing changes: a definition may read one a later node holds.
        let mut before = None;
        while before != Some(guarded.len()) {
            before = Some(guarded.len());
            for (p, children) in nodes.iter().rev() {
                let own = match &p.node {
                    PlanNode::SecurityBarrier { .. } => true,
                    PlanNode::Scan(scan) => tables.withholds_estimates(scan),
                    PlanNode::CteRef(r) => definitions.contains(&r.source),
                    _ => false,
                };
                if own || children.iter().any(|c| guarded.contains(&Arc::as_ptr(c))) {
                    guarded.insert(Arc::as_ptr(p));
                }
                if let PlanNode::WithCte { ctes, .. } = &p.node {
                    for cte in ctes {
                        if guarded.contains(&Arc::as_ptr(&cte.plan)) {
                            let output = cte.plan.resolved_output().unwrap_or_default();
                            definitions.insert(output.iter().map(|c| c.id).collect());
                        }
                    }
                }
            }
        }
        seen.retain(|p| !guarded.contains(p));
        Self(seen)
    }

    /// Whether `p` is a node of the plan that reads no guarded table.
    pub(super) fn contains(&self, p: &LogicalPlan) -> bool {
        self.0.contains(&std::ptr::from_ref(p))
    }
}
