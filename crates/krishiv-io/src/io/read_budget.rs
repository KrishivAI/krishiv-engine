// SPDX-License-Identifier: Apache-2.0
//! A running query's budget of bytes read from storage (`krishiv.query.maxScanBytes`):
//! [`ReadBudget`], charged by every read through an [`IoContext`](super::IoContext) bound to it
//! ([`IoContext::bind_read_budget`](super::IoContext::bind_read_budget)) and by whatever else
//! reports the query's reads (a coordinator summing its tasks' bytes), which trips once past its
//! limit.

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock, Weak};

/// What a budget calls, once, when a charge takes it past its limit: the total read then.
pub type OnExceeded = Box<dyn Fn(u64) + Send + Sync>;

/// The bytes one query may read from storage, and the bytes it has read since the budget was
/// made. The first charge that takes the total past the limit calls the budget's handler (the
/// query's cancellation) with that total; later charges only count.
pub struct ReadBudget {
    limit: u64,
    used: AtomicU64,
    exceeded: AtomicBool,
    on_exceeded: OnExceeded,
}

impl fmt::Debug for ReadBudget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadBudget")
            .field("limit", &self.limit)
            .field("used", &self.used())
            .field("exceeded", &self.is_exceeded())
            .finish_non_exhaustive()
    }
}

impl ReadBudget {
    /// A budget of `limit` bytes that calls `on_exceeded` once a charge takes the total past it
    /// (reading exactly `limit` bytes stays within it).
    #[must_use]
    pub fn new(limit: u64, on_exceeded: OnExceeded) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: AtomicU64::new(0),
            exceeded: AtomicBool::new(false),
            on_exceeded,
        })
    }

    /// Adds `bytes` read; past the limit for the first time, calls the handler with the total.
    pub fn charge(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let total = self
            .used
            .fetch_add(bytes, Ordering::AcqRel)
            .saturating_add(bytes);
        if total > self.limit && !self.exceeded.swap(true, Ordering::AcqRel) {
            (self.on_exceeded)(total);
        }
    }

    /// The limit in bytes.
    #[must_use]
    pub fn limit(&self) -> u64 {
        self.limit
    }

    /// The bytes charged so far.
    #[must_use]
    pub fn used(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }

    /// Whether a charge has taken the total past the limit.
    #[must_use]
    pub fn is_exceeded(&self) -> bool {
        self.exceeded.load(Ordering::Acquire)
    }
}

/// The budgets the reads of a context's clones charge. Weak: the query owns its budget, so a
/// context kept past its query (a cached plan's file tables) charges nothing for it. Several
/// executions of one analyzed frame may overlap: as with the metadata-read memory, the newest
/// still alive is charged.
#[derive(Debug, Default)]
pub(super) struct BudgetSlot {
    budgets: RwLock<Vec<Weak<ReadBudget>>>,
}

impl BudgetSlot {
    /// Charges `bytes` to the newest live budget, if any.
    pub(super) fn charge(&self, bytes: u64) {
        let live = self
            .budgets
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .rev()
            .find_map(Weak::upgrade);
        if let Some(budget) = live {
            budget.charge(bytes);
        }
    }

    /// Binds `budget`: reads charge it while it lives and no newer bound budget is alive.
    pub(super) fn bind(&self, budget: &Arc<ReadBudget>) {
        let mut budgets = self
            .budgets
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        budgets.retain(|w| w.strong_count() > 0);
        budgets.push(Arc::downgrade(budget));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    fn recording(limit: u64) -> (Arc<ReadBudget>, Arc<Mutex<Vec<u64>>>) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&seen);
        let budget = ReadBudget::new(
            limit,
            Box::new(move |total| sink.lock().unwrap().push(total)),
        );
        (budget, seen)
    }

    #[test]
    fn the_handler_runs_once_past_the_limit_and_not_at_it() {
        let (budget, seen) = recording(100);
        budget.charge(60);
        budget.charge(40);
        assert!(!budget.is_exceeded(), "exactly the limit stays within it");
        assert!(seen.lock().unwrap().is_empty());
        budget.charge(1);
        budget.charge(500);
        assert_eq!(*seen.lock().unwrap(), [101]);
        assert!(budget.is_exceeded());
        assert_eq!(budget.used(), 601);
    }

    #[test]
    fn concurrent_charges_trip_the_handler_once() {
        let (budget, seen) = recording(1_000);
        std::thread::scope(|s| {
            for _ in 0..8 {
                let budget = &budget;
                s.spawn(move || {
                    for _ in 0..1_000 {
                        budget.charge(1);
                    }
                });
            }
        });
        assert_eq!(budget.used(), 8_000);
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[test]
    fn a_slot_charges_the_newest_live_budget_and_none_once_they_end() {
        let slot = BudgetSlot::default();
        slot.charge(5);
        let (older, _) = recording(u64::MAX);
        slot.bind(&older);
        let (newer, _) = recording(u64::MAX);
        slot.bind(&newer);
        slot.charge(7);
        assert_eq!((older.used(), newer.used()), (0, 7));
        drop(newer);
        slot.charge(3);
        assert_eq!(older.used(), 3);
        drop(older);
        slot.charge(1);
        assert!(
            slot.budgets
                .read()
                .unwrap()
                .iter()
                .all(|w| w.upgrade().is_none())
        );
    }
}
