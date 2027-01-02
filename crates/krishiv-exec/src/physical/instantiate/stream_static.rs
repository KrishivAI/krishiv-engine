// SPDX-License-Identifier: Apache-2.0
//! The two halves of a stream-static join (S13 part B): the join, which the streaming runtime probes, and the static
//! side as a batch query, which it runs each time the table changed.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use krishiv_io::FilterId;

use super::{LocalValues, TaskSpec, WorkerContext, hash_join, instantiate_root, internal};
use crate::Result;
use crate::join::HashJoin;
use crate::physical::{
    PhysNode, PhysicalPlan, SharedId, SharedPlan, StreamStaticJoinPlan, TransferStep,
};
use crate::pipeline::ExecNode;
use crate::planner::eval::EvalEnv;
use crate::values::{Producer, ValueService};

/// A [`StreamStaticJoinPlan`] ready for one build of its static side ([`HashJoin::keep_build`]).
pub struct StreamStaticJoin {
    /// The join. It does not spill.
    pub join: HashJoin,
    /// The static side's query. It runs once: another build needs another call of [`stream_static_join`].
    pub input: Arc<dyn ExecNode>,
    /// The columns of the static side.
    pub columns: SchemaRef,
}

impl fmt::Debug for StreamStaticJoin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamStaticJoin")
            .field("join", &self.join)
            .finish_non_exhaustive()
    }
}

/// Instantiates the join `node` of `plan`, whose stream has the columns `stream`. What the static side reads of `plan`
/// besides its own nodes goes with it: the shared plans and the transfer steps.
///
/// # Errors
/// Those of [`instantiate`](super::instantiate) for the static side, and `INTERNAL_ERROR` for a node that is no such
/// join ([`StreamStaticJoinPlan::fault`]).
pub fn stream_static_join(
    plan: &PhysicalPlan,
    node: &StreamStaticJoinPlan,
    stream: &SchemaRef,
    worker: &WorkerContext,
) -> Result<StreamStaticJoin> {
    if let Some(fault) = node.fault() {
        return Err(internal(fault.to_owned()));
    }
    let shared = shared_below(&node.join.build, plan.shared());
    let transfers = transfers_into(&node.join.build, &shared, plan.transfers());
    let query = PhysicalPlan::new(
        (*node.join.build).clone(),
        Arc::new(Schema::empty()),
        plan.explain().clone(),
        plan.env().clone(),
    )
    .with_shared(shared)?
    .with_guarded_of(plan)
    .with_transfers(transfers);
    // The plan does not say the static side's columns: they are those of its operators.
    let (built, _) = instantiate_root(&query, worker, &TaskSpec::whole(), false)?;

    let mut env = EvalEnv::from_plan(plan.env());
    env.udfs.clone_from(&worker.udfs);
    let values: Arc<dyn ValueService> = Arc::new(LocalValues::new());
    let join = hash_join(
        stream,
        &built.schema,
        &node.join,
        &env,
        None,
        &values,
        Producer::default(),
    )?;
    Ok(StreamStaticJoin {
        join,
        input: built.node,
        columns: built.schema,
    })
}

/// Every node under `root`, itself included.
fn nodes(root: &PhysNode) -> impl Iterator<Item = &PhysNode> {
    let mut stack = vec![root];
    std::iter::from_fn(move || {
        let node = stack.pop()?;
        stack.extend(node.children());
        Some(node)
    })
}

/// The plans of `shared` that `root` reads, itself or through another one, in their order: inner first.
fn shared_below(root: &PhysNode, shared: &[SharedPlan]) -> Vec<SharedPlan> {
    fn read(node: &PhysNode) -> impl Iterator<Item = SharedId> {
        nodes(node).filter_map(|n| match n {
            PhysNode::SharedRead { id, .. } => Some(*id),
            _ => None,
        })
    }
    let mut wanted: HashSet<SharedId> = read(root).collect();
    // A shared plan reads only earlier ones.
    for plan in shared.iter().rev() {
        if wanted.contains(&plan.id) {
            wanted.extend(read(&plan.plan));
        }
    }
    (shared.iter().filter(|p| wanted.contains(&p.id)))
        .cloned()
        .collect()
}

/// The steps that give a filter to a scan of `root` or `shared`, or to such a step, in their order.
fn transfers_into(
    root: &PhysNode,
    shared: &[SharedPlan],
    steps: &[TransferStep],
) -> Vec<TransferStep> {
    fn applied(node: &PhysNode) -> impl Iterator<Item = FilterId> {
        nodes(node)
            .filter_map(|n| match n {
                PhysNode::Scan(scan) => Some(scan.runtime_filters.iter().map(|f| f.id)),
                _ => None,
            })
            .flatten()
    }
    let mut wanted: HashSet<FilterId> = applied(root).collect();
    wanted.extend(shared.iter().flat_map(|s| applied(&s.plan)));
    let mut kept = Vec::new();
    // A step applies only the filters of earlier ones.
    for step in steps.iter().rev() {
        if step.filters.iter().any(|f| wanted.contains(&f.id)) {
            wanted.extend(applied(&step.plan));
            kept.push(step.clone());
        }
    }
    kept.reverse();
    kept
}

#[cfg(test)]
mod tests {
    use krishiv_io::KeyFilterOptions;
    use krishiv_plan::AttrId;

    use super::*;
    use crate::physical::{RangeNode, TransferFilter};
    use crate::planner::ExplainNode;

    fn range() -> PhysNode {
        PhysNode::Range(RangeNode {
            start: 0,
            end: 1,
            step: 1,
            num_slices: None,
            output: AttrId(0),
        })
    }

    fn read(id: u64) -> PhysNode {
        PhysNode::SharedRead {
            id: SharedId(id),
            layout: vec![AttrId(0)],
        }
    }

    fn shared(id: u64, plan: PhysNode) -> SharedPlan {
        SharedPlan {
            id: SharedId(id),
            plan,
            explain: ExplainNode::leaf("Shared", ""),
            deterministic: true,
            ordered: false,
        }
    }

    /// The stream's own shared plans are left out: one that reads the stream cannot run in a batch query.
    #[test]
    fn the_static_side_takes_the_shared_plans_it_reads_and_those_they_read() {
        let all = [
            shared(0, range()),
            shared(1, range()),
            shared(2, read(0)),
            shared(3, read(1)),
        ];
        let ids = |root: &PhysNode| -> Vec<u64> {
            (shared_below(root, &all).iter().map(|s| s.id.0)).collect()
        };
        assert_eq!(ids(&read(2)), [0, 2]);
        assert_eq!(ids(&read(1)), [1]);
        assert!(ids(&range()).is_empty());
    }

    #[test]
    fn a_transfer_step_for_another_scan_is_left_out() {
        let step = TransferStep {
            plan: range(),
            filters: vec![TransferFilter {
                id: FilterId(4),
                column: 0,
                options: KeyFilterOptions::default(),
            }],
            explain: ExplainNode::leaf("TransferStep", ""),
        };
        assert!(transfers_into(&range(), &[], &[step]).is_empty());
    }
}
