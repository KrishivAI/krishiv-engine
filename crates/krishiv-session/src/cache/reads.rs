// SPDX-License-Identifier: Apache-2.0
//! What a query reads, as the relation cache sees it: the tables an unresolved plan names, and
//! whether the task reads them at recorded versions.

use super::*;

/// The table names (last parts, as [`name_key`] gives them) the unresolved `plan` reads:
/// what `REFRESH TABLE` / `UNCACHE TABLE` name. A view reads as its own
/// name here while resolving to its snapshot pin, so entries over views
/// clear by the view's name too.
pub(crate) fn unresolved_tables(plan: &Arc<LogicalPlan>, case_sensitive: bool) -> Vec<String> {
    enum Step<'a> {
        Plan(&'a Arc<LogicalPlan>),
        Expr(&'a Arc<Expr>),
    }
    let mut out = Vec::new();
    let mut stack = vec![Step::Plan(plan)];
    while let Some(step) = stack.pop() {
        match step {
            Step::Plan(p) => {
                if let PlanNode::Read(ReadSource::Table { name, .. }) = &p.node
                    && let Some(last) = name.last()
                {
                    out.push(name_key(last, case_sensitive).into_owned());
                }
                p.for_each_child(&mut |c| stack.push(Step::Plan(c)));
                p.for_each_expr(&mut |e| stack.push(Step::Expr(e)));
            }
            Step::Expr(e) => {
                if let ExprNode::Subquery { plan, .. } = &e.node {
                    stack.push(Step::Plan(plan));
                }
                e.for_each_child(&mut |c| stack.push(Step::Expr(c)));
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Whether the calling task reads its tables at recorded versions, as the drift check of a
/// materialized view does. Such a query neither reads nor changes the relation cache, whose
/// entries follow the tables' current versions.
pub(crate) fn reads_pinned() -> bool {
    #[cfg(feature = "delta")]
    let pinned = crate::delta::pins::active();
    #[cfg(not(feature = "delta"))]
    let pinned = false;
    pinned
}
