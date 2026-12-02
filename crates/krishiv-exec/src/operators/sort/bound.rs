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

use std::sync::atomic::{AtomicI64, Ordering};

/// The best first key offered so far; see the module docs.
#[derive(Debug)]
pub(crate) struct TopBound {
    /// Descending keys: the largest value offered (`i64::MIN` before any).
    /// Ascending keys: the smallest (`i64::MAX` before any). Either way the
    /// initial value passes every row.
    best: AtomicI64,
    descending: bool,
}

impl TopBound {
    /// A bound on a first key sorted `descending` or ascending, passing
    /// every row until a value is offered.
    pub(crate) fn new(descending: bool) -> Self {
        Self {
            best: AtomicI64::new(if descending { i64::MIN } else { i64::MAX }),
            descending,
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

    /// The test of the bound as it is now: whether a row whose first key is
    /// the value given may still be in the top-N. `None` while the bound is
    /// still its initial value (no offer has tightened it), which passes
    /// every value, so a caller skips the test.
    pub(crate) fn test(&self) -> Option<impl Fn(i64) -> bool + use<>> {
        let best = self.best.load(Ordering::Relaxed);
        let descending = self.descending;
        let initial = if descending { i64::MIN } else { i64::MAX };
        (best != initial).then_some(move |v| if descending { v >= best } else { v <= best })
    }
}

#[cfg(test)]
mod tests {
    use super::TopBound;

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
        assert!(!pass(8));
        assert!(pass(9));
        assert!(pass(10));
    }

    #[test]
    fn an_ascending_bound_keeps_the_smallest_offer_and_its_ties() {
        let b = TopBound::new(false);
        b.offer(5);
        b.offer(-2);
        b.offer(3);
        let pass = b.test().unwrap();
        assert!(!pass(-1));
        assert!(pass(-2));
        assert!(pass(i64::MIN));
    }

    #[test]
    fn a_test_taken_before_an_offer_keeps_its_bound() {
        let b = TopBound::new(true);
        b.offer(0);
        let before = b.test().unwrap();
        b.offer(4);
        assert!(before(0));
        assert!(!b.test().unwrap()(0));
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
        assert!(pass(7_999));
        assert!(!pass(7_998));
    }
}
