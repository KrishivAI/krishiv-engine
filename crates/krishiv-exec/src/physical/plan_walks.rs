// SPDX-License-Identifier: Apache-2.0
//! Walks over a plan's nodes: [`PhysicalPlan`](super::PhysicalPlan) numbers exchanges and checks
//! shared reads with them, and instantiation finds the scans under a sample.

use std::collections::HashSet;

use super::{ExchangeId, PhysNode, ScanId, SharedId, SharedPlan, UnmatchedBuildPlan};
use crate::error::Result;

/// An exchange id no exchange of `root` or `shared` uses.
pub(super) fn next_exchange_id(root: &PhysNode, shared: &[SharedPlan]) -> ExchangeId {
    let mut next = 0_u64;
    let mut stack: Vec<&PhysNode> = std::iter::once(root)
        .chain(shared.iter().map(|s| &s.plan))
        .collect();
    while let Some(n) = stack.pop() {
        match n {
            PhysNode::Exchange(e) => next = next.max(e.id.0.saturating_add(1)),
            PhysNode::ExchangeSource { id, .. }
            | PhysNode::UnmatchedBuild(UnmatchedBuildPlan { exchange: id, .. }) => {
                next = next.max(id.0.saturating_add(1));
            }
            _ => {}
        }
        stack.extend(n.children());
    }
    ExchangeId(next)
}

/// Every [`PhysNode::SharedRead`] under `node` reads a plan in `known`.
pub(super) fn check_shared_reads(node: &PhysNode, known: &HashSet<SharedId>) -> Result<()> {
    let mut stack = vec![node];
    while let Some(n) = stack.pop() {
        if let PhysNode::SharedRead { id, .. } = n
            && !known.contains(id)
        {
            return Err(crate::error::internal(format!(
                "a read of shared plan {}, which is not listed before it",
                id.0
            )));
        }
        stack.extend(n.children());
    }
    Ok(())
}

/// The scans `input` (a sample's input) reads through nodes that keep each
/// batch's split: a sample's draws follow those scans' partitions.
pub(super) fn sampled_scans(input: &PhysNode, out: &mut HashSet<ScanId>) {
    match input {
        PhysNode::Scan(s) => {
            out.insert(s.id);
        }
        // The operators that tag their output with the input batch's split
        // (`with_split(input.split())`); an `Expand` or anything past an
        // exchange or a breaker numbers its own partitions.
        PhysNode::Filter { input, .. }
        | PhysNode::Project { input, .. }
        | PhysNode::Generate { input, .. }
        | PhysNode::ReplicateRows { input, .. }
        | PhysNode::Sample { input, .. } => sampled_scans(input, out),
        PhysNode::Union { inputs } => inputs.iter().for_each(|i| sampled_scans(i, out)),
        _ => {}
    }
}
