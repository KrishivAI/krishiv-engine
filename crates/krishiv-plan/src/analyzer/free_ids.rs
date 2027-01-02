// SPDX-License-Identifier: Apache-2.0
//! Where a plan's free attribute ids start.

use krishiv_common::error::FailedToParseTooComplex;

use super::AnalysisError;
use super::ops::MAX_ID;
use crate::{BoundColumn, LogicalPlan, PlanNode};

/// One past the largest attribute id in `root` (a `Shift` counted at its
/// offset).
pub(super) fn first_free_id(root: &LogicalPlan) -> Result<u64, AnalysisError> {
    use crate::walk::{Node, visit_distinct};
    use crate::{ExprNode, ResolvedExpr};
    let mut top = 0_u64;
    let mut shifts = 0_u64;
    let _ = visit_distinct(Node::Plan(root), |node| {
        let mut bump = |c: &BoundColumn| top = top.max(c.id.0.saturating_add(1));
        match node {
            Node::Plan(p) => match &p.node {
                PlanNode::Scan(crate::Scan { output, .. })
                | PlanNode::StreamScan(crate::StreamScan { output, .. }) => {
                    output.iter().for_each(&mut bump);
                }
                PlanNode::Range { output, .. } => bump(output),
                PlanNode::MapPartitions { output, .. }
                | PlanNode::GroupMap { output, .. }
                | PlanNode::CoGroupMap { output, .. }
                | PlanNode::PythonTableFunction { output, .. }
                | PlanNode::MetricViewRead { output, .. } => output.iter().for_each(&mut bump),
                PlanNode::StatefulMap(m) => m.output.iter().for_each(&mut bump),
                PlanNode::CteRef(r) => r.output.iter().for_each(&mut bump),
                PlanNode::Shift { offset, .. } => shifts = shifts.saturating_add(*offset),
                // The `exists` column is defined by the join alone: an
                // unread one appears nowhere else.
                PlanNode::Join {
                    kind: crate::JoinKind::Existence(id),
                    ..
                } => top = top.max(id.0.saturating_add(1)),
                _ => {}
            },
            Node::Expr(e) => {
                if let ExprNode::Resolved(
                    ResolvedExpr::Column(c)
                    | ResolvedExpr::OuterColumn(c)
                    | ResolvedExpr::LambdaVar(c)
                    | ResolvedExpr::Alias { output: c, .. },
                ) = &e.node
                {
                    bump(c);
                }
                if let ExprNode::Lambda { params, .. } = &e.node {
                    // Unresolved lambdas carry placeholder identities (see
                    // `Expr::lambda`); only bound variables reserve ids.
                    params
                        .iter()
                        .filter(|c| c.id.0 != u64::MAX)
                        .for_each(&mut bump);
                }
            }
        }
        std::ops::ControlFlow::Continue(())
    });
    let next = top.saturating_add(shifts);
    if next > MAX_ID {
        return Err(AnalysisError::new(FailedToParseTooComplex {}, root.origin));
    }
    Ok(next)
}
