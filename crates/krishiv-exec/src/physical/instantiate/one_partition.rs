// SPDX-License-Identifier: Apache-2.0
//! Code that runs once per partition, over an input brought to one partition
//! (`repartition(1)`, `coalesce(1)`, `WITH SINGLE PARTITION`). An exchange
//! only hands its input on in one task, and the drivers keep their batches'
//! scan splits, so a function or `spark_partition_id()` above it would see the
//! input's partitions. The operator that reads such an input therefore runs
//! with one driver, over batches that belong to no split: partition 0. A union
//! has one pipeline per branch, so its rows are collected at a breaker first.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_memory::SpillScope;
use krishiv_types::batch::Batch;

use super::{Built, operator};
use crate::context::TaskContext;
use crate::error::Result;
use crate::operator::{LocalState, Operator, OperatorOutput};
use crate::physical::{Partitioning, PhysNode};
use crate::planner::nodes::{BreakerNode, OrderedInput};
use crate::shared::{SharedSink, SharedSource};

/// `input`, built as `node`, as one partition if that is what it is.
pub(super) fn gathered(node: &PhysNode, input: Built, scope: Option<&SpillScope>) -> Built {
    let Some(exchange) = one_partition_of(node) else {
        return input;
    };
    let mut inner = input.node;
    // A union's branches have a pipeline each, and so a task each: their rows are collected
    // and read back by one driver.
    if exchange.is_some_and(unions) {
        let sink = SharedSink::new(Arc::clone(&input.schema), scope.cloned());
        inner = Arc::new(BreakerNode {
            input: inner,
            sink,
            source: SharedSource::ordered(Arc::clone(&input.schema)),
            ordered: true,
        });
    }
    let op = OnePartition(Arc::clone(&input.schema));
    let input = Built {
        schema: input.schema,
        node: Arc::new(OrderedInput { inner }),
    };
    operator(input, Arc::new(op))
}

/// Whether `node`'s rows are in the one partition of a gathering exchange: the
/// exchange itself, or operators above it that keep their input's partitioning
/// and the sort within it. A distributed task reads the exchange's one
/// partition from its source, with as many drivers as it has (the inner
/// `None`); else the inner value is the exchange's input. A global limit's own
/// exchange does not count: what is above it keeps its input's splits, which
/// order its rows.
fn one_partition_of(mut node: &PhysNode) -> Option<Option<&PhysNode>> {
    let mut limited = false;
    loop {
        node = match node {
            PhysNode::Exchange(e) => {
                let own = limited && matches!(*e.input, PhysNode::Limit { .. });
                return (e.partitioning == Partitioning::Single && !own).then_some(Some(&*e.input));
            }
            PhysNode::ExchangeSource { partitioning, .. } => {
                return (*partitioning == Partitioning::Single).then_some(None);
            }
            _ => {
                limited |= matches!(node, PhysNode::Limit { .. });
                narrow_input(node)?
            }
        };
    }
}

/// The input of an operator that runs in its input's pipeline.
fn narrow_input(node: &PhysNode) -> Option<&PhysNode> {
    match node {
        PhysNode::Filter { input, .. }
        | PhysNode::Project { input, .. }
        | PhysNode::Sample { input, .. }
        | PhysNode::CollectMetrics { input, .. }
        | PhysNode::ReplicateRows { input, .. }
        | PhysNode::Generate { input, .. }
        | PhysNode::Limit { input, .. }
        | PhysNode::Sort { input, .. } => Some(input),
        _ => None,
    }
}

/// Whether a union feeds the pipeline of `node`.
fn unions(mut node: &PhysNode) -> bool {
    loop {
        node = match node {
            PhysNode::Union { .. } => return true,
            PhysNode::Exchange(e) => &e.input,
            _ => match narrow_input(node) {
                Some(input) => input,
                None => return false,
            },
        };
    }
}

/// Takes the scan split off each batch.
struct OnePartition(SchemaRef);

impl Operator for OnePartition {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.0)
    }

    fn local_state(&self, _ctx: &TaskContext) -> Result<LocalState> {
        Ok(Box::new(()))
    }

    fn execute(&self, input: &Batch, _local: &mut LocalState) -> Result<OperatorOutput> {
        Ok(OperatorOutput::NeedMoreInput(Some(
            input.clone().with_split(None),
        )))
    }

    fn lane_safe(&self) -> bool {
        true
    }

    fn keeps_partitioning(&self) -> bool {
        true
    }

    fn stream_safe(&self) -> bool {
        true
    }
}
