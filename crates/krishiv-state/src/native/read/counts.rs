// SPDX-License-Identifier: Apache-2.0
//! What the reads of one store came to, for the soak (feature `test-store`; without it nothing is counted).

#[cfg(feature = "test-store")]
use std::sync::atomic::{AtomicU64, Ordering};

/// What is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// Footer and index.
    Open,
    Filter,
    Block,
    Cuts,
}

/// What is counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum What {
    /// Parts that the cache had.
    Cached,
    /// Parts taken from a read that was out, or from a reader that still had them.
    Joined,
    /// Parts that a request was made for.
    Requested,
    /// Requests. Those of a file that could not be opened are not counted.
    Requests,
    /// Their bytes, with the gaps between the parts.
    Bytes,
}

#[cfg(feature = "test-store")]
const KINDS: [(Kind, &str); 4] = [
    (Kind::Open, "open"),
    (Kind::Filter, "filter"),
    (Kind::Block, "block"),
    (Kind::Cuts, "cuts"),
];
#[cfg(feature = "test-store")]
const WHATS: [(What, &str); 5] = [
    (What::Cached, "cached"),
    (What::Joined, "joined"),
    (What::Requested, "requested"),
    (What::Requests, "requests"),
    (What::Bytes, "bytes"),
];

/// The totals since the store was made: those of merges apart, then by [`Kind`], then by [`What`].
#[derive(Debug, Default)]
pub(super) struct Counts {
    #[cfg(feature = "test-store")]
    totals: [[[AtomicU64; WHATS.len()]; KINDS.len()]; 2],
}

impl Counts {
    #[cfg(feature = "test-store")]
    pub(super) fn add(&self, merge: bool, kind: Kind, what: What, n: u64) {
        let of = self.totals.get(usize::from(merge));
        let of = of.and_then(|kinds| kinds.get(kind as usize));
        if let Some(total) = of.and_then(|whats| whats.get(what as usize)) {
            total.fetch_add(n, Ordering::Relaxed);
        }
    }

    #[cfg(not(feature = "test-store"))]
    #[expect(clippy::unused_self, reason = "counts with `test-store` only")]
    pub(super) const fn add(&self, _merge: bool, _kind: Kind, _what: What, _n: u64) {}

    /// Every total with its name, such as `block_joined` or `merge_open_bytes`.
    #[cfg(feature = "test-store")]
    pub(super) fn list(&self) -> Vec<(String, u64)> {
        let mut out = Vec::new();
        for (who, kinds) in ["", "merge_"].into_iter().zip(&self.totals) {
            for ((_, kind), whats) in KINDS.iter().zip(kinds) {
                for ((_, what), total) in WHATS.iter().zip(whats) {
                    let total = total.load(Ordering::Relaxed);
                    out.push((format!("{who}{kind}_{what}"), total));
                }
            }
        }
        out
    }
}
