// SPDX-License-Identifier: Apache-2.0
//! The query of a streaming table's or sink's flow as a stream: each relation read through `STREAM` becomes a
//! streaming read, and a plan the runner cannot run is refused when the pipeline is deployed.
//!
//! A flow is stateless: one stream, projections and filters, rows appended. Everything else is
//! `KRISHIV_UNSUPPORTED_FEATURE`, also in a pipeline that is never run continuously.

use std::sync::Arc;

use krishiv_common::error::{
    InvalidFlowQueryTypeBatchRelationForStreamingTable,
    InvalidFlowQueryTypeStreamingRelationForOnceFlow, KrishivError,
};
use krishiv_plan::analyzer::{OutputMode, StreamingRules, check_streaming};
use krishiv_plan::{
    AttrId, LogicalPlan, Origin, PlanNode, ReadSource, has_subquery, is_deterministic,
};

use super::diff::quoted;
use super::{DatasetName, MemberKind, MemberSpec, unsupported};
use crate::Session;
use crate::catalog::quote_parts;
use crate::streaming::{TableStream, stream_plan, table_stream};

/// `plan` with the relations of `streams` read as streams. A view that reads a stream already stays as it is.
///
/// # Errors
/// The errors of naming the table, Spark's error for a relation that is no table, and `KRISHIV_UNSUPPORTED_FEATURE` for
/// a `STREAM` in a subquery, of a table function or of files.
pub(super) async fn streamed(
    session: &Session,
    plan: &Arc<LogicalPlan>,
    streams: &[Origin],
) -> Result<Arc<LogicalPlan>, KrishivError> {
    if streams.is_empty() {
        return Ok(Arc::clone(plan));
    }
    let mut reads = Vec::new();
    Arc::clone(plan).transform_up(&mut |node| {
        if let PlanNode::Read(source) = &node.node
            && streams.contains(&node.origin)
        {
            reads.push((node.origin, source.clone()));
        }
        Ok::<_, KrishivError>(node)
    })?;
    let found = |origin: &Origin| reads.iter().any(|(read, _)| read == origin);
    if !streams.iter().all(found) {
        return Err(unsupported(
            "`STREAM` in a subquery or of anything but a table or view in a pipeline flow",
        ));
    }
    let mut scans: Vec<(Origin, Option<LogicalPlan>)> = Vec::with_capacity(reads.len());
    let mut next = 0u64;
    for (origin, source) in reads {
        let ReadSource::Table {
            name,
            options,
            time_travel: None,
        } = source
        else {
            return Err(unsupported(
                "`STREAM` of files or of a table's past version in a pipeline flow",
            ));
        };
        let scan = match table_stream(session, &quote_parts(&name), options).await? {
            TableStream::Streaming(_) => None,
            TableStream::Scan(mut scan) => {
                // Two reads of one plan do not share their column ids.
                for column in &mut scan.output {
                    column.id = AttrId(next);
                    next = next.saturating_add(1);
                }
                let mut plan = stream_plan(scan);
                plan.origin = origin;
                Some(plan)
            }
        };
        scans.push((origin, scan));
    }
    Arc::clone(plan).transform_up(&mut |node| {
        if !matches!(node.node, PlanNode::Read(_)) {
            return Ok(node);
        }
        let scan = scans.iter().find(|(origin, _)| *origin == node.origin);
        Ok(match scan {
            Some((_, Some(scan))) => Arc::new(scan.clone()),
            _ => node,
        })
    })
}

/// Checks that the analyzed `plan` of the flow `name` of `member` can run.
///
/// # Errors
/// Spark's errors for a batch query in a streaming flow, a streaming one in a once-flow and an operation no stream
/// takes; `KRISHIV_UNSUPPORTED_FEATURE` for a plan that keeps state, reads more than one source or is not deterministic.
pub(super) fn check(
    plan: &LogicalPlan,
    member: &MemberSpec,
    name: &DatasetName,
    once: bool,
) -> Result<(), KrishivError> {
    let streaming = plan.is_streaming();
    if once {
        // A batch once-flow is a pipeline that can be deployed; the run refuses it.
        return if streaming {
            Err(InvalidFlowQueryTypeStreamingRelationForOnceFlow {
                flow_identifier: quoted(name),
            }
            .into())
        } else {
            Ok(())
        };
    }
    if !streaming {
        return Err(if member.kind == MemberKind::Sink {
            unsupported("a flow into a pipeline sink whose query reads no stream")
        } else {
            InvalidFlowQueryTypeBatchRelationForStreamingTable {
                flow_identifier: quoted(name),
                table_identifier: quoted(&member.name),
            }
            .into()
        });
    }
    check_streaming(plan, OutputMode::Append, StreamingRules::default())?;
    stateless(plan)
}

/// Refuses what a stateless flow does not hold. The plan is one chain down to its stream.
fn stateless(plan: &LogicalPlan) -> Result<(), KrishivError> {
    let mut at = plan;
    loop {
        let mut refused = None;
        at.for_each_expr(&mut |e| {
            if has_subquery(e) {
                refused = Some("a subquery in a streaming pipeline flow");
            } else if !is_deterministic(e) {
                // A replayed epoch has to give the same rows.
                refused = Some("a nondeterministic function in a streaming pipeline flow");
            }
        });
        if let Some(feature) = refused {
            return Err(unsupported(feature));
        }
        at = match &at.node {
            PlanNode::StreamScan(_) => return Ok(()),
            PlanNode::Project { input, .. }
            | PlanNode::Filter { input, .. }
            | PlanNode::SubqueryAlias { input, .. } => input,
            _ => {
                return Err(unsupported(
                    "a streaming pipeline flow that is more than projections and filters of one stream",
                ));
            }
        };
    }
}

#[cfg(test)]
#[path = "flow_plan_tests.rs"]
mod tests;
