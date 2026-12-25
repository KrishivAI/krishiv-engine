// SPDX-License-Identifier: Apache-2.0
//! The range deletes of one epoch, merged into disjoint ranges ([`super::overlay`], [`super::runs`]).

use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::Bytes;

/// Disjoint `from -> to` ranges (`to` exclusive). Ranges that overlap or touch become one.
#[derive(Debug, Default, Clone)]
pub(super) struct RangeSet {
    ranges: BTreeMap<Bytes, Bytes>,
    held: usize,
}

impl RangeSet {
    /// Adds `[from, to)`; nothing when it is empty.
    pub(super) fn insert(&mut self, from: &[u8], to: &[u8]) {
        if from >= to {
            return;
        }
        let mut lo = Bytes::copy_from_slice(from);
        let mut hi = Bytes::copy_from_slice(to);
        let touching: Vec<Bytes> = self
            .ranges
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(to)))
            .rev()
            .take_while(|(_, end)| end.as_ref() >= from)
            .map(|(start, _)| start.clone())
            .collect();
        for start in touching {
            if let Some(end) = self.ranges.remove(&start) {
                self.held -= start.len() + end.len();
                lo = lo.min(start);
                hi = hi.max(end);
            }
        }
        self.held += lo.len() + hi.len();
        self.ranges.insert(lo, hi);
    }

    /// The end of the range `key` is in.
    pub(super) fn end_of(&self, key: &[u8]) -> Option<&[u8]> {
        self.ranges
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
            .next_back()
            .map(|(_, end)| end.as_ref())
            .filter(|end| key < *end)
    }

    /// Bytes of the ranges' keys.
    pub(super) fn held(&self) -> usize {
        self.held
    }

    /// How many disjoint ranges there are.
    pub(super) fn len(&self) -> usize {
        self.ranges.len()
    }

    pub(super) fn clear(&mut self) {
        self.ranges.clear();
        self.held = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::RangeSet;

    #[test]
    fn overlapping_and_touching_ranges_merge() {
        let mut r = RangeSet::default();
        r.insert(b"b", b"d");
        r.insert(b"f", b"h");
        r.insert(b"x", b"x");
        assert_eq!((r.len(), r.held()), (2, 4));
        assert_eq!(r.end_of(b"a"), None);
        assert_eq!(r.end_of(b"b"), Some(&b"d"[..]));
        assert_eq!(r.end_of(b"d"), None);
        r.insert(b"d", b"e");
        assert_eq!((r.len(), r.held()), (2, 4));
        r.insert(b"c", b"g");
        assert_eq!((r.len(), r.held()), (1, 2));
        assert_eq!(r.end_of(b"e"), Some(&b"h"[..]));
        r.clear();
        assert_eq!((r.len(), r.held(), r.end_of(b"e")), (0, 0, None));
    }
}
