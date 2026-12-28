// SPDX-License-Identifier: Apache-2.0
//! Walks over a plan's nodes that [`PhysicalPlan`](super::PhysicalPlan) uses to number exchanges and
//! check shared reads.

use std::collections::HashSet;

use super::{ExchangeId, PhysNode, SharedId, SharedPlan, UnmatchedBuildPlan};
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
