// SPDX-License-Identifier: Apache-2.0
//! Sorts in hash buckets: when a sort can take the keys of the exchange below it, and its breaker.

use std::sync::Arc;

use super::Built;
use crate::operator::{Sink, Source};
use crate::operators::{Sort, SortKey};
use crate::physical::{Partitioning, PhysNode};
use crate::planner::nodes::BreakerNode;

/// The hash keys of the exchange below a sort by those keys first (the
/// sort below a window with partitioning): the sort's buckets, which the
/// exchange lowers into on one worker (design P2-T055 4a).
pub(super) fn hash_buckets<'p>(input: &'p PhysNode, keys: &[SortKey]) -> Option<&'p [usize]> {
    // A reduce task's sort reads a hash exchange's partition: the buckets
    // split it again by the sort's own table hash (P2-T176 unit 1).
    let partitioning = match input {
        PhysNode::Exchange(e) => &e.partitioning,
        PhysNode::ExchangeSource { partitioning, .. } => partitioning,
        _ => return None,
    };
    let Partitioning::Hash { keys: hash, .. } = partitioning else {
        return None;
    };
    let mut lead: Vec<usize> = keys.get(..hash.len())?.iter().map(|k| k.column).collect();
    let mut want = hash.clone();
    lead.sort_unstable();
    want.sort_unstable();
    (!hash.is_empty() && lead == want).then_some(hash.as_slice())
}

/// A bucketed sort's breaker: its buckets are read by several drivers, so
/// the order holds within each bucket only.
pub(super) fn bucketed(input: Built, sort: Arc<Sort>) -> Built {
    Built {
        schema: Source::schema(&*sort),
        node: Arc::new(BreakerNode {
            input: input.node,
            sink: Arc::clone(&sort) as Arc<dyn Sink>,
            source: sort,
            ordered: false,
        }),
    }
}
