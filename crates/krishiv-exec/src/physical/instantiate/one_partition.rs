// SPDX-License-Identifier: Apache-2.0
//! Code that runs once per partition, over an input brought to one partition
//! (`repartition(1)`, `coalesce(1)`, `WITH SINGLE PARTITION`). An exchange
//! only hands its input on in one task, and the drivers keep their batches'
//! scan splits, so a function or `spark_partition_id()` above it would see the
//! input's partitions. The operator that reads such an input therefore runs
//! with one driver, over batches that belong to no split: partition 0.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_types::batch::Batch;

use super::{Built, operator};
use crate::context::TaskContext;
use crate::error::Result;
use crate::operator::{LocalState, Operator, OperatorOutput};
use crate::physical::{Partitioning, PhysNode};
use crate::planner::nodes::OrderedInput;

/// `input`, built as `node`, as one partition if that is what it is.
pub(super) fn gathered(node: &PhysNode, input: Built) -> Built {
    if !in_one_partition(node) {
        return input;
    }
    let op = OnePartition(Arc::clone(&input.schema));
    let input = Built {
        schema: input.schema,
        node: Arc::new(OrderedInput { inner: input.node }),
    };
    operator(input, Arc::new(op))
}

/// Whether `node`'s rows are in the one partition of a gathering exchange: the
/// exchange itself, or operators above it that keep their input's partitioning
/// and the sort within it. A distributed task reads the exchange's one
/// partition from its source, with as many drivers as it has.
fn in_one_partition(mut node: &PhysNode) -> bool {
    loop {
        node = match node {
            PhysNode::Exchange(e) => return e.partitioning == Partitioning::Single,
            PhysNode::ExchangeSource { partitioning, .. } => {
                return *partitioning == Partitioning::Single;
            }
            PhysNode::Filter { input, .. }
            | PhysNode::Project { input, .. }
            | PhysNode::Sample { input, .. }
            | PhysNode::CollectMetrics { input, .. }
            | PhysNode::ReplicateRows { input, .. }
            | PhysNode::Generate { input, .. }
            | PhysNode::Sort { input, .. } => input,
            _ => return false,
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
