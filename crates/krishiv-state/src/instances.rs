// SPDX-License-Identifier: Apache-2.0
//! The process-wide limit on open state store instances (`krishiv.state.maxInstancesPerWorker`).
//!
//! Each instance costs a write buffer and background tasks, so a query reserves all the instances it
//! needs (operators x states x key-group ranges) before it clones or opens the first one, and holds the
//! reservation across its in-run retries.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use krishiv_common::error::{KrishivError, KrishivStateInstanceLimit};

/// How many state store instances may be open at once, and how many are reserved.
#[derive(Debug)]
pub struct InstanceBudget {
    limit: usize,
    reserved: AtomicUsize,
}

impl InstanceBudget {
    /// A budget of `limit` instances of its own; product code shares [`InstanceBudget::process`].
    #[must_use]
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            reserved: AtomicUsize::new(0),
        })
    }

    /// The budget all queries of this process share. The first call sets the limit, as the key is
    /// read when the process starts; a later call's `limit` is ignored.
    #[must_use]
    pub fn process(limit: usize) -> Arc<Self> {
        static PROCESS: OnceLock<Arc<InstanceBudget>> = OnceLock::new();
        Arc::clone(PROCESS.get_or_init(|| Self::new(limit)))
    }

    /// Reserves `needed` instances, all or none.
    ///
    /// # Errors
    /// `KRISHIV_STATE_INSTANCE_LIMIT` when fewer than `needed` are free; nothing is reserved then.
    pub fn reserve(self: &Arc<Self>, needed: usize) -> Result<InstanceReservation, KrishivError> {
        self.reserved
            .try_update(Ordering::AcqRel, Ordering::Acquire, |reserved| {
                reserved
                    .checked_add(needed)
                    .filter(|total| *total <= self.limit)
            })
            .map_err(|_| KrishivStateInstanceLimit {
                needed: needed.to_string(),
                limit: self.limit.to_string(),
            })?;
        Ok(InstanceReservation {
            budget: Arc::clone(self),
            count: needed,
        })
    }

    /// The instances reserved now, for a metric or a log line.
    #[must_use]
    pub fn reserved(&self) -> usize {
        self.reserved.load(Ordering::Acquire)
    }
}

/// A query's reserved instances; dropping it gives them back, on every way out of the query.
#[derive(Debug)]
#[must_use = "dropping the reservation gives the instances back"]
pub struct InstanceReservation {
    budget: Arc<InstanceBudget>,
    count: usize,
}

impl InstanceReservation {
    /// The number of instances reserved.
    #[must_use]
    pub fn count(&self) -> usize {
        self.count
    }
}

impl Drop for InstanceReservation {
    fn drop(&mut self) {
        self.budget.reserved.fetch_sub(self.count, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests;
