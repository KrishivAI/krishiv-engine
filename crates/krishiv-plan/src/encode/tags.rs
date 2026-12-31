// SPDX-License-Identifier: Apache-2.0
//! The tag of each plan and expression node kind in the canonical encoding.

use crate::{ExprNode, PlanNode, ResolvedExpr};

/// The tag that starts a plan node's encoding: one per node kind, never
/// reused (`plan_tags_are_unique`). A new kind takes the next number; a
/// changed number bumps [`ENCODING_VERSION`](super::ENCODING_VERSION).
pub(crate) fn plan_tag(node: &PlanNode) -> u8 {
    match node {
        PlanNode::Read(_) => 1,
        PlanNode::Sql { .. } => 2,
        PlanNode::Scan(_) => 3,
        PlanNode::Project { .. } => 4,
        PlanNode::WithColumns { .. } => 5,
        PlanNode::Filter { .. } => 6,
        PlanNode::Aggregate { .. } => 7,
        PlanNode::Join { .. } => 8,
        PlanNode::Sort { .. } => 9,
        PlanNode::Limit { .. } => 10,
        PlanNode::SubqueryAlias { .. } => 11,
        PlanNode::WithCte { .. } => 12,
        PlanNode::CteRef(_) => 13,
        PlanNode::Shift { .. } => 14,
        PlanNode::OneRowRelation => 15,
        PlanNode::Hint { .. } => 16,
        PlanNode::JoinHint { .. } => 17,
        PlanNode::Union { .. } => 18,
        PlanNode::Distinct { .. } => 19,
        PlanNode::SetOp { .. } => 20,
        PlanNode::ReplicateRows { .. } => 21,
        PlanNode::Offset { .. } => 22,
        PlanNode::Window { .. } => 23,
        PlanNode::Expand { .. } => 24,
        PlanNode::InlineTable { .. } => 25,
        PlanNode::Pivot { .. } => 26,
        PlanNode::Unpivot { .. } => 27,
        PlanNode::TableFunction { .. } => 28,
        PlanNode::Range { .. } => 29,
        PlanNode::PartialAggregate { .. } => 30,
        PlanNode::UnionLoop { .. } => 31,
        PlanNode::UnionLoopRef { .. } => 32,
        PlanNode::Generate { .. } => 33,
        PlanNode::PipeOperator { .. } => 34,
        PlanNode::Repartition { .. } => 35,
        PlanNode::Sample { .. } => 36,
        PlanNode::MapPartitions { .. } => 37,
        PlanNode::GroupMap { .. } => 38,
        PlanNode::CoGroupMap { .. } => 39,
        PlanNode::PythonTableFunction { .. } => 40,
        PlanNode::CollectMetrics { .. } => 41,
        PlanNode::ColumnNames { .. } => 42,
        PlanNode::Tail { .. } => 43,
        PlanNode::MetricViewRead { .. } => 44,
        PlanNode::AsOfJoin { .. } => 45,
        PlanNode::SecurityBarrier { .. } => 46,
        PlanNode::Zip { .. } => 47,
        PlanNode::StreamScan(_) => 48,
        PlanNode::EventTimeWatermark { .. } => 49,
        PlanNode::StreamDeduplicate { .. } => 50,
        PlanNode::StatefulMap(_) => 51,
    }
}

/// The tag that starts an expression node's encoding: one per node kind,
/// never reused (`expr_tags_are_unique`). A new kind takes the next unused
/// number; a changed number bumps [`ENCODING_VERSION`](super::ENCODING_VERSION).
pub(crate) fn expr_tag(node: &ExprNode) -> u8 {
    match node {
        ExprNode::Column(_) => 1,
        ExprNode::Literal(_) => 2,
        ExprNode::Star(_) => 3,
        ExprNode::Function(_) => 4,
        ExprNode::Cast { .. } => 5,
        ExprNode::Alias { .. } => 6,
        ExprNode::Subquery { .. } => 7,
        ExprNode::Resolved(ResolvedExpr::Column(_)) => 8,
        ExprNode::Resolved(ResolvedExpr::OuterColumn(_)) => 9,
        ExprNode::Resolved(ResolvedExpr::Function(_)) => 10,
        ExprNode::Resolved(ResolvedExpr::Alias { .. }) => 11,
        ExprNode::Window(_) => 12,
        ExprNode::TypedLiteral { .. } => 13,
        ExprNode::Field { .. } => 14,
        ExprNode::Lambda { .. } => 15,
        ExprNode::Resolved(ResolvedExpr::LambdaVar(_)) => 16,
        ExprNode::UpdateFields { .. } => 17,
        ExprNode::Resolved(ResolvedExpr::Field { .. }) => 18,
        ExprNode::Resolved(ResolvedExpr::StateInput { .. }) => 30,
        ExprNode::MultiAlias { .. } => 33,
        ExprNode::Pipe { .. } => 34,
        ExprNode::Collate { .. } => 40,
        ExprNode::StoredField { .. } => 41,
        ExprNode::WithMetadata { .. } => 48,
        ExprNode::Resolved(ResolvedExpr::EvalMode { .. }) => 42,
        ExprNode::Resolved(ResolvedExpr::FinalizeState { .. }) => 43,
    }
}
