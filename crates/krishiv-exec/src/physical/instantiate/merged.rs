// SPDX-License-Identifier: Apache-2.0
//! Merged partial aggregates (design F-C2b): the merge phase a partial
//! aggregate's states take, the fusion of `PartialMerge ← Exchange ←
//! Partial` into one aggregation that keeps emitting states, and the check
//! that a plan promising one row per key runs as one hash aggregate.

use super::final_of;
use crate::aggregate::AggregateOutput;
use crate::error::{Result, internal};
use crate::physical::{AggregatePlan, Partitioning, PhysNode};

/// The merge phase of a merged partial aggregate over the plan `partial`
/// emits (design F-C2b): grouped by its keys, each aggregate merging its
/// states and emitting them again, with one row per key.
pub(crate) fn merge_of(partial: &AggregatePlan) -> Result<AggregatePlan> {
    Ok(AggregatePlan {
        output: AggregateOutput::Partial,
        unique_keys: true,
        ..final_of(partial)?
    })
}

/// `PartialMerge(unique keys) ← Exchange(Hash | Single) ← Partial`, a merged
/// partial aggregate planned around an exchange, as one aggregation whose
/// output stays the states (design F-C2b, "Fusion"): the partial node, the
/// node below it and that aggregation, the partial phase with
/// [`AggregatePlan::unique_keys`] set. `None` for any other shape: `merge` is
/// not exactly the [`merge_of`] the partial. Requiring `unique_keys` keeps it
/// off the merge phase of [`distinct_phases`](super::distinct_phases), which never carries the flag
/// (and which [`fused_distinct`](super::fused_distinct) consumed at its final phase).
pub(crate) fn fused_partial_merge<'p>(
    merge: &AggregatePlan,
    input: &'p PhysNode,
) -> Option<(&'p PhysNode, &'p PhysNode, AggregatePlan)> {
    if !merge.unique_keys || merge.output != AggregateOutput::Partial {
        return None;
    }
    let PhysNode::Exchange(e) = input else {
        return None;
    };
    if !matches!(
        e.partitioning,
        Partitioning::Hash { .. } | Partitioning::Single
    ) {
        return None;
    }
    let partial = e.input.as_ref();
    let PhysNode::Aggregate {
        input: below,
        aggregate: p,
    } = partial
    else {
        return None;
    };
    if p.unique_keys || merge_of(p).ok().as_ref() != Some(merge) {
        return None;
    }
    Some((
        partial,
        below.as_ref(),
        AggregatePlan {
            unique_keys: true,
            ..p.clone()
        },
    ))
}

/// Refuses a plan with [`AggregatePlan::unique_keys`] that would not run as
/// one [`HashAggregate`](crate::aggregate::HashAggregate) breaker: a `DISTINCT` aggregation runs as two
/// aggregates (or a counting one), whose output is not one row per key in
/// the sense the flag promises. Every other plan instantiates as a breaker
/// ([`aggregate_node`](super::aggregate_node)); a flushing or bypassing
/// [`PartialAggregate`](crate::aggregate::PartialAggregate) is never built
/// from a plan.
pub(crate) fn check_unique_keys(plan: &AggregatePlan) -> Result<()> {
    if plan.unique_keys && plan.distinct.iter().any(|d| *d) {
        return Err(internal(
            "an aggregate promising one row per key that would not run as one hash aggregate"
                .to_owned(),
        ));
    }
    Ok(())
}
