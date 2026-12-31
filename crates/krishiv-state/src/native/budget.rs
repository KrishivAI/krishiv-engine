// SPDX-License-Identifier: Apache-2.0
//! The memory of reads and merges. A store holds two reserves from its start to its end, so that neither can be
//! stopped by a full pool: one for the merge at hand, one for a batch of a read that got nothing from the pool.
//! Everything else is asked from the pool while it is needed; the block cache makes room for it.
//!
//! Not counted: the requests on their way, at most 16 in the process, and an index while it is decoded.

use std::fmt;
use std::sync::Arc;

use krishiv_memory::{ConsumerId, MemoryError, MemoryPool, Reservation};
use tokio::sync::{Mutex, MutexGuard};

use super::cache::Cache;
use super::files::StoreError;

/// For one batch of one narrow read ([`Narrow`](super::narrow::Narrow)): an open file and its index, a block, and the
/// rows of the batch.
const NARROW_BYTES: usize = 16 << 20;
/// For one merge: 16 MiB of rows and 8 MiB of index, filters and cuts of the output, and 8 MiB for its inputs.
const MERGE_BYTES: usize = 32 << 20;

/// Both reserves.
#[cfg(test)]
pub(super) const RESERVED: usize = NARROW_BYTES + MERGE_BYTES;

/// Cuts of one read that are not asked for, so that a full pool stops no read with few cuts. This and [`FREE_ROW`]
/// count for each read that is running (a lookup, an open scan, a merge), not for each handle.
const FREE_CUTS: usize = 256 << 10;

/// What the row that a scan hands out may take without asking: a small value under the longest key, whose block is
/// as large as that of a large row.
const FREE_ROW: usize = 256 << 10;

/// The sizes that tests make smaller.
#[derive(Debug, Clone, Copy)]
pub(super) struct Sizes {
    /// Rows of a batch of a narrow read.
    pub(super) batch: usize,
    /// What the open files and the read-ahead of a merge may take. The rest of its 8 MiB is for block buffers.
    pub(super) inputs: usize,
    /// The cuts of one span of keys, for a merge that gets no memory for all of them.
    pub(super) cuts: usize,
}

impl Default for Sizes {
    fn default() -> Self {
        Self {
            batch: 4 << 20,
            inputs: 6 << 20,
            cuts: 4 << 20,
        }
    }
}

/// The memory of one store's reads and merges.
pub(crate) struct Budget {
    cache: Arc<Cache>,
    pool: Arc<dyn MemoryPool>,
    consumer: ConsumerId,
    reserved: Reservation,
    narrow: Mutex<()>,
    merge: Mutex<()>,
    pub(super) sizes: Sizes,
}

impl fmt::Debug for Budget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Budget")
            .field("reserved", &self.reserved.size())
            .field("sizes", &self.sizes)
            .finish_non_exhaustive()
    }
}

impl Drop for Budget {
    fn drop(&mut self) {
        self.reserved.shrink(usize::MAX);
        // Every charge keeps the budget, so none is left.
        self.pool.unregister(self.consumer);
    }
}

impl Budget {
    /// Takes both reserves from the pool of `cache`, through which the store reads.
    pub(crate) fn new(cache: Arc<Cache>) -> Result<Arc<Self>, MemoryError> {
        Self::with_sizes(cache, Sizes::default())
    }

    pub(super) fn with_sizes(cache: Arc<Cache>, sizes: Sizes) -> Result<Arc<Self>, MemoryError> {
        let pool = Arc::clone(cache.pool());
        let consumer = pool.register("state store reads and merges", None);
        let mut budget = Self {
            reserved: Reservation::new(Arc::clone(&pool), consumer),
            cache,
            pool,
            consumer,
            narrow: Mutex::new(()),
            merge: Mutex::new(()),
            sizes,
        };
        budget.reserved.try_grow(NARROW_BYTES + MERGE_BYTES)?;
        Ok(Arc::new(budget))
    }

    pub(super) const fn cache(&self) -> &Arc<Cache> {
        &self.cache
    }

    /// The reserve of a narrow read. It is held for one batch and never while a caller has control, so that two scans
    /// of one task cannot wait for each other. Whoever needs both reserves takes that of the merge first.
    pub(super) async fn narrow(&self) -> MutexGuard<'_, ()> {
        self.narrow.lock().await
    }

    /// The reserve of a merge.
    pub(super) async fn merge(&self) -> MutexGuard<'_, ()> {
        self.merge.lock().await
    }

    /// A charge for memory that can be done without.
    pub(super) fn charge(self: &Arc<Self>) -> Charge {
        Charge::new(Kind::Pool {
            reservation: Reservation::new(Arc::clone(&self.pool), self.consumer),
            budget: Arc::clone(self),
        })
    }

    /// A charge for the list of cuts of a read, which it cannot do without.
    pub(super) fn cuts(self: &Arc<Self>) -> Charge {
        self.must(FREE_CUTS)
    }

    /// A charge for the large row that a scan hands out.
    pub(super) fn row(self: &Arc<Self>) -> Charge {
        self.must(FREE_ROW)
    }

    /// A charge for memory whose refusal fails the caller. The first `free` bytes are not asked for.
    pub(super) fn must(self: &Arc<Self>, free: usize) -> Charge {
        let reservation = Reservation::new(Arc::clone(&self.pool), self.consumer).unguarded();
        let kind = Kind::Pool {
            reservation,
            budget: Arc::clone(self),
        };
        Charge {
            free,
            ..Charge::new(kind)
        }
    }
}

enum Kind {
    Pool {
        // Before the budget: the last one unregisters the consumer.
        reservation: Reservation,
        budget: Arc<Budget>,
    },
    /// Part of a reserve.
    Fixed { limit: usize },
}

/// Memory that is counted while it is held.
pub(super) struct Charge {
    kind: Kind,
    held: usize,
    free: usize,
}

impl fmt::Debug for Charge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Charge")
            .field("held", &self.held)
            .finish_non_exhaustive()
    }
}

impl Charge {
    const fn new(kind: Kind) -> Self {
        Self {
            kind,
            held: 0,
            free: 0,
        }
    }

    /// `limit` bytes of a reserve that the caller has.
    pub(super) const fn fixed(limit: usize) -> Self {
        Self::new(Kind::Fixed { limit })
    }

    pub(super) fn grow(&mut self, bytes: usize) -> Result<(), MemoryError> {
        let held = self.held.saturating_add(bytes);
        match &mut self.kind {
            Kind::Pool {
                reservation,
                budget,
            } => {
                let missing = held.saturating_sub(self.free.saturating_add(reservation.size()));
                if missing > 0 {
                    grow(reservation, missing, &budget.cache)?;
                }
            }
            Kind::Fixed { limit } if held > *limit => {
                return Err(MemoryError::Exhausted {
                    requested: bytes,
                    available: limit.saturating_sub(self.held),
                });
            }
            Kind::Fixed { .. } => {}
        }
        self.held = held;
        Ok(())
    }

    pub(super) fn shrink(&mut self, bytes: usize) {
        self.held = self.held.saturating_sub(bytes);
        if let Kind::Pool { reservation, .. } = &mut self.kind {
            let needed = self.held.saturating_sub(self.free);
            reservation.shrink(reservation.size().saturating_sub(needed));
        }
    }

    pub(super) fn clear(&mut self) {
        self.shrink(usize::MAX);
    }
}

/// Grows `reservation`, if need be by what the cache holds.
fn grow(reservation: &mut Reservation, bytes: usize, cache: &Cache) -> Result<(), MemoryError> {
    match reservation.try_grow(bytes) {
        Err(MemoryError::Exhausted { available, .. })
            if cache.give_back(bytes.saturating_sub(available).max(1)) =>
        {
            reservation.try_grow(bytes)
        }
        done => done,
    }
}

/// Why a read ended early.
#[derive(Debug)]
pub(super) enum Stop {
    /// It failed.
    Store(StoreError),
    /// It did not get this memory; it can go on with less.
    Memory(MemoryError),
}

impl From<StoreError> for Stop {
    fn from(e: StoreError) -> Self {
        Self::Store(e)
    }
}

impl From<MemoryError> for Stop {
    fn from(e: MemoryError) -> Self {
        Self::Memory(e)
    }
}

impl From<Stop> for StoreError {
    fn from(stop: Stop) -> Self {
        match stop {
            Stop::Store(e) => e,
            Stop::Memory(e) => refused(&e),
        }
    }
}

/// The error of a caller that cannot go on without the memory.
pub(super) fn refused(e: &MemoryError) -> StoreError {
    krishiv_common::error::KrishivError::from(e).into()
}

#[cfg(test)]
mod tests {
    use krishiv_memory::{MemoryConfig, TreePool};

    use super::*;

    #[test]
    fn a_charge_asks_only_beyond_its_free_part_and_all_goes_back() {
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(64 << 20),
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        });
        let budget =
            Budget::new(Arc::new(Cache::new(Arc::<TreePool>::clone(&pool), 1 << 20))).unwrap();
        assert_eq!(pool.reserved(), NARROW_BYTES + MERGE_BYTES);
        let mut charge = budget.must(100);
        charge.grow(80).unwrap();
        assert_eq!(pool.reserved(), NARROW_BYTES + MERGE_BYTES);
        charge.grow(80).unwrap();
        assert_eq!(pool.reserved(), NARROW_BYTES + MERGE_BYTES + 60);
        charge.shrink(30);
        assert_eq!(pool.reserved(), NARROW_BYTES + MERGE_BYTES + 30);
        assert!(charge.grow(1 << 30).is_err());
        assert_eq!(charge.held, 130);

        // The charge keeps the budget.
        drop(budget);
        assert_eq!(pool.reserved(), NARROW_BYTES + MERGE_BYTES + 30);
        drop(charge);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn a_pool_too_small_for_the_reserves_is_refused() {
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(NARROW_BYTES + MERGE_BYTES - 1),
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        });
        assert!(Budget::new(Arc::new(Cache::new(Arc::<TreePool>::clone(&pool), 1 << 20))).is_err());
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn a_fixed_charge_ends_at_its_limit() {
        let mut charge = Charge::fixed(10);
        charge.grow(10).unwrap();
        assert!(charge.grow(1).is_err());
        charge.shrink(4);
        charge.grow(4).unwrap();
        charge.clear();
        charge.grow(10).unwrap();
    }
}
