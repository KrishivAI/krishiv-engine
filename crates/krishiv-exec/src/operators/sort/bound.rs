// SPDX-License-Identifier: Apache-2.0
//! The bound a [`TopN`](super::TopN) hands the grouped aggregate below it
//! (`krishiv.exec.agg.topNBound`): the first sort key of the last row a
//! driver keeps, when that key is a 64-bit integer value of the aggregate.
//!
//! A driver that holds `offset + limit` rows has that many rows whose first
//! key is no worse than its last row's. A row whose first key is strictly
//! worse sorts after all of them whatever its later keys, so it is in no
//! top-N. The aggregate therefore drops such groups before it decodes their
//! keys (`aggregate/output_filter.rs`). Rows that tie the bound, and rows
//! with a null first key, pass: the top-N decides them.
//!
//! The cell lives in one instantiated plan fragment, shared by the drivers
//! of one top-N and of the aggregate it reads. Any driver's bound holds for
//! all of them (they rank the same rows), so the cell keeps the best one
//! offered and only tightens.
//!
//! # The tail (lever C5b)
//! With a tail, the cell also keeps the later sort keys of the last kept
//! row, when they are integer group keys (`tail`, one direction each). A
//! row that ties the first key and whose tail sorts strictly after the
//! bound's sorts strictly after that last row under the whole `ORDER BY`
//! (the first differing key decides; keys past the tail only break full
//! ties), so it too is in no top-N. A null at any compared position, and a
//! tail equal to the bound's, pass. The tail sits behind a lock taken once
//! per offer and once per test (once per output batch each).

use std::cmp::Ordering as Order;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{PoisonError, RwLock};

/// The best first key offered so far, and the tail of the best row with
/// it; see the module docs.
#[derive(Debug)]
pub(crate) struct TopBound {
    /// Descending keys: the largest value offered (`i64::MIN` before any).
    /// Ascending keys: the smallest (`i64::MAX` before any). Either way the
    /// initial value passes every row.
    best: AtomicI64,
    descending: bool,
    /// Whether each tail key sorts descending; empty: no tail.
    tail_descending: Box<[bool]>,
    /// The first key and tail of the best row offered with a tail.
    tail: RwLock<Option<(i64, Box<[i64]>)>>,
}

impl TopBound {
    /// A bound on a first key sorted `descending` or ascending, passing
    /// every row until a value is offered.
    #[cfg(test)]
    pub(crate) fn new(descending: bool) -> Self {
        Self::with_tail(descending, Vec::new())
    }

    /// A bound on a first key sorted `descending` or ascending and on the
    /// integer keys after it, sorted as `tail_descending` says.
    pub(crate) fn with_tail(descending: bool, tail_descending: Vec<bool>) -> Self {
        Self {
            best: AtomicI64::new(if descending { i64::MIN } else { i64::MAX }),
            descending,
            tail_descending: tail_descending.into_boxed_slice(),
            tail: RwLock::new(None),
        }
    }

    /// Takes the first key `value` of the last row of a full top-N.
    pub(crate) fn offer(&self, value: i64) {
        // One independent value; no other memory is ordered against it.
        if self.descending {
            self.best.fetch_max(value, Ordering::Relaxed);
        } else {
            self.best.fetch_min(value, Ordering::Relaxed);
        }
    }

    /// Takes the first key `value` and the tail keys `tail` (no nulls; a
    /// prefix of the tail is fine) of the last row of a full top-N.
    pub(crate) fn offer_with_tail(&self, value: i64, tail: &[i64]) {
        self.offer(value);
        if self.tail_descending.is_empty() || tail.is_empty() {
            return;
        }
        let mut stored = self.tail.write().unwrap_or_else(PoisonError::into_inner);
        let replace = match &*stored {
            None => true,
            Some((v, t)) => {
                self.before(value, *v) || (value == *v && self.tail_order(tail, t) == Order::Less)
            }
        };
        if replace {
            *stored = Some((value, tail.into()));
        }
    }

    /// Whether first key `a` sorts strictly before `b`.
    fn before(&self, a: i64, b: i64) -> bool {
        if self.descending { a > b } else { a < b }
    }

    /// How tail `a` sorts against tail `b` over their common keys.
    fn tail_order(&self, a: &[i64], b: &[i64]) -> Order {
        a.iter()
            .zip(b)
            .zip(self.tail_descending.iter())
            .map(|((x, y), &d)| if d { y.cmp(x) } else { x.cmp(y) })
            .find(|o| o.is_ne())
            .unwrap_or(Order::Equal)
    }

    /// The test of the bound as it is now. `None` while the bound is still
    /// its initial value (no offer has tightened it), which passes every
    /// row, so a caller skips the test.
    pub(crate) fn test(&self) -> Option<BoundTest> {
        let best = self.best.load(Ordering::Relaxed);
        let initial = if self.descending { i64::MIN } else { i64::MAX };
        if best == initial {
            return None;
        }
        // A tail offered with an older (worse) first key, or a newer one
        // than `best` read above, does not belong to `best`: no tail.
        let tail = match &*self.tail.read().unwrap_or_else(PoisonError::into_inner) {
            Some((v, t)) if *v == best => t
                .iter()
                .copied()
                .zip(self.tail_descending.iter().copied())
                .collect(),
            _ => Box::default(),
        };
        Some(BoundTest {
            best,
            descending: self.descending,
            tail,
        })
    }
}

/// A snapshot of a [`TopBound`]: what may still be in the top-N.
#[derive(Debug, Clone)]
pub(crate) struct BoundTest {
    best: i64,
    descending: bool,
    /// The tail of a kept row whose first key is `best`, each value with
    /// its direction (descending); empty when none is known.
    tail: Box<[(i64, bool)]>,
}

impl BoundTest {
    /// Whether a row whose first key is `v` may be in the top-N on that key
    /// alone: it is not strictly worse than the bound.
    pub(crate) fn pass(&self, v: i64) -> bool {
        if self.descending {
            v >= self.best
        } else {
            v <= self.best
        }
    }

    /// Whether a row whose first key is `v` passes [`Self::pass`] and, if
    /// it ties the bound, its tail (read key by key from `key`, `None` for
    /// a null or a key that cannot be read) does not sort strictly after
    /// the bound's.
    pub(crate) fn keeps(&self, v: i64, key: impl FnMut(usize) -> Option<i64>) -> bool {
        if v == self.best {
            self.tail_passes(key)
        } else {
            self.pass(v)
        }
    }

    /// Whether the test has a tail to compare ties with.
    pub(crate) fn has_tail(&self) -> bool {
        !self.tail.is_empty()
    }

    /// Whether a tail read from `key` does not sort strictly after the
    /// bound's; a null passes.
    fn tail_passes(&self, mut key: impl FnMut(usize) -> Option<i64>) -> bool {
        for (k, &(b, descending)) in self.tail.iter().enumerate() {
            let Some(x) = key(k) else {
                return true;
            };
            if x != b {
                return (x > b) == descending;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::TopBound;

    fn none(_: usize) -> Option<i64> {
        None
    }

    #[test]
    fn a_new_bound_passes_every_value() {
        for descending in [false, true] {
            assert!(TopBound::new(descending).test().is_none());
        }
    }

    #[test]
    fn a_descending_bound_keeps_the_largest_offer_and_its_ties() {
        let b = TopBound::new(true);
        b.offer(5);
        b.offer(9);
        b.offer(7);
        let pass = b.test().unwrap();
        assert!(!pass.pass(8));
        assert!(pass.pass(9));
        assert!(pass.pass(10));
    }

    #[test]
    fn an_ascending_bound_keeps_the_smallest_offer_and_its_ties() {
        let b = TopBound::new(false);
        b.offer(5);
        b.offer(-2);
        b.offer(3);
        let pass = b.test().unwrap();
        assert!(!pass.pass(-1));
        assert!(pass.pass(-2));
        assert!(pass.pass(i64::MIN));
    }

    #[test]
    fn a_test_taken_before_an_offer_keeps_its_bound() {
        let b = TopBound::new(true);
        b.offer(0);
        let before = b.test().unwrap();
        b.offer(4);
        assert!(before.pass(0));
        assert!(!b.test().unwrap().pass(0));
    }

    #[test]
    fn an_offer_of_the_initial_value_leaves_the_test_unset() {
        let b = TopBound::new(true);
        b.offer(i64::MIN);
        assert!(b.test().is_none());
        let b = TopBound::new(false);
        b.offer(i64::MAX);
        assert!(b.test().is_none());
    }

    #[test]
    fn offers_from_many_threads_leave_the_best() {
        let b = std::sync::Arc::new(TopBound::new(true));
        let threads: Vec<_> = (0..8_i64)
            .map(|t| {
                let b = std::sync::Arc::clone(&b);
                std::thread::spawn(move || (0..1_000).for_each(|i| b.offer(t * 1_000 + i)))
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let pass = b.test().unwrap();
        assert!(pass.pass(7_999));
        assert!(!pass.pass(7_998));
    }

    #[test]
    fn a_tie_after_the_tail_is_dropped_before_or_equal_passes() {
        // ORDER BY c DESC, k2 ASC, k3 DESC; last kept row (1, 10, 5).
        let b = TopBound::with_tail(true, vec![false, true]);
        b.offer_with_tail(1, &[10, 5]);
        let t = b.test().unwrap();
        assert!(t.has_tail());
        let row = |k2: i64, k3: i64| move |k: usize| [Some(k2), Some(k3)][k];
        assert!(!t.keeps(1, row(11, 9)));
        assert!(t.keeps(1, row(9, 0)));
        assert!(!t.keeps(1, row(10, 4)));
        assert!(t.keeps(1, row(10, 6)));
        assert!(t.keeps(1, row(10, 5)));
        // A strictly better first key passes whatever its tail.
        assert!(t.keeps(2, row(99, -99)));
        assert!(!t.keeps(0, row(0, 99)));
        // A null at a compared place passes; a prefix is compared.
        assert!(t.keeps(1, none));
        assert!(t.keeps(1, |k| [Some(10), None][k]));
        assert!(!t.keeps(1, |k| [Some(11), None][k]));
    }

    #[test]
    fn the_tail_keeps_the_best_row_offered() {
        let b = TopBound::with_tail(false, vec![false]);
        b.offer_with_tail(5, &[3]);
        b.offer_with_tail(5, &[7]);
        assert!(!b.test().unwrap().keeps(5, |_| Some(4)));
        b.offer_with_tail(5, &[1]);
        assert!(!b.test().unwrap().keeps(5, |_| Some(2)));
        // A better first key replaces the tail, a worse one does not.
        b.offer_with_tail(4, &[100]);
        b.offer_with_tail(6, &[0]);
        let t = b.test().unwrap();
        assert!(t.keeps(4, |_| Some(100)));
        assert!(!t.keeps(4, |_| Some(101)));
        assert!(!t.keeps(5, |_| Some(0)));
    }

    #[test]
    fn a_tail_of_an_older_first_key_is_not_used() {
        let b = TopBound::with_tail(true, vec![false]);
        b.offer_with_tail(1, &[10]);
        // A null tail on the better first key: the stored tail is stale.
        b.offer(2);
        let t = b.test().unwrap();
        assert!(!t.has_tail());
        assert!(t.keeps(2, |_| Some(i64::MAX)));
        assert!(!t.keeps(1, |_| Some(0)));
    }

    #[test]
    fn a_bound_without_a_tail_ignores_offered_tails() {
        let b = TopBound::new(true);
        b.offer_with_tail(3, &[1]);
        b.offer_with_tail(3, &[]);
        let t = b.test().unwrap();
        assert!(!t.has_tail());
        assert!(t.keeps(3, |_| Some(9)));
    }

    #[test]
    fn a_snapshot_keeps_its_tail() {
        let b = TopBound::with_tail(true, vec![true]);
        b.offer_with_tail(1, &[5]);
        let before = b.test().unwrap();
        b.offer_with_tail(1, &[8]);
        assert!(before.keeps(1, |_| Some(6)));
        assert!(!b.test().unwrap().keeps(1, |_| Some(6)));
    }

    #[test]
    fn tail_offers_from_many_threads_leave_the_best_tuple() {
        let b = std::sync::Arc::new(TopBound::with_tail(true, vec![false]));
        let threads: Vec<_> = (0..8_i64)
            .map(|t| {
                let b = std::sync::Arc::clone(&b);
                std::thread::spawn(move || {
                    (0..500).for_each(|i| b.offer_with_tail(i % 3, &[t * 1_000 - i]));
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        // Best first key 2; smallest tail with it: t = 0, the largest i
        // with i % 3 == 2 (497): -497.
        let t = b.test().unwrap();
        assert!(t.keeps(2, |_| Some(-497)));
        assert!(!t.keeps(2, |_| Some(-496)));
    }
}
