// SPDX-License-Identifier: Apache-2.0
//! The pool an [`IoContext`](super::IoContext) reserves metadata reads from: a base consumer
//! (the session's pool while a statement is analyzed and planned) and, once the query runs,
//! the query's own consumer ([`QueryIoMemory`]), shared by every clone of the context.

use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};

use krishiv_memory::{ConsumerHandle, MemoryPool};

use crate::HeldReads;

/// The consumer name metadata reads are charged under.
pub(super) const CONSUMER: &str = "file-metadata-reads";

/// Shared by the clones of one context: binding the query's pool reaches the file tables
/// the planner opened with a clone, so their footer reads are the query's.
#[derive(Debug, Default)]
pub(super) struct MemorySlot {
    /// The pool charged when no running query is bound; its consumer registers on the first
    /// reservation, so a context that never reads metadata shows nothing in `system.memory`.
    base: Option<Arc<dyn MemoryPool>>,
    base_handle: OnceLock<Arc<ConsumerHandle>>,
    /// The running queries' consumers, oldest first. Weak: a context kept past its query (a
    /// cached plan's file tables) neither keeps a query's pool alive nor charges a query that
    /// is over. Several executions of one analyzed frame may overlap: the newest still alive
    /// is charged, and when it ends the earlier one is again, not the base.
    queries: RwLock<Vec<Weak<ConsumerHandle>>>,
    /// Planning reads' held ranges ([`super::IoContext::hold_until_query_end`]), numbered in
    /// the order they were handed over, and the next number. A query cleared each one handed
    /// over before it was bound, when it ends.
    held: Mutex<Held>,
}

#[derive(Debug, Default)]
struct Held {
    stores: Vec<(u64, Weak<HeldReads>)>,
    next: u64,
}

impl MemorySlot {
    /// A slot charging `pool`.
    pub(super) fn over(pool: Arc<dyn MemoryPool>) -> Arc<Self> {
        Arc::new(Self {
            base: Some(pool),
            base_handle: OnceLock::new(),
            queries: RwLock::default(),
            held: Mutex::default(),
        })
    }

    /// Hands `held` over to the next query bound to this slot, which clears it when it ends.
    pub(super) fn hold(&self, held: &Arc<HeldReads>) {
        let mut h = self
            .held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        h.stores.retain(|(_, w)| w.strong_count() > 0);
        let n = h.next;
        h.next += 1;
        h.stores.push((n, Arc::downgrade(held)));
    }

    /// Clears every store handed over before number `upto`.
    fn clear_held(&self, upto: u64) {
        let ended: Vec<Arc<HeldReads>> = {
            let mut h = self
                .held
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut ended = Vec::new();
            h.stores.retain(|(n, w)| {
                if *n >= upto {
                    return w.strong_count() > 0;
                }
                ended.extend(w.upgrade());
                false
            });
            ended
        };
        // Outside the lock: clearing takes each store's own lock.
        for held in ended {
            held.clear();
        }
    }

    /// The consumer reads are charged to now: the newest live bound query's, else the base.
    pub(super) fn current(&self) -> Option<Arc<ConsumerHandle>> {
        let live = self
            .queries
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .rev()
            .find_map(Weak::upgrade);
        live.or_else(|| {
            let pool = self.base.as_ref()?;
            Some(Arc::clone(self.base_handle.get_or_init(|| {
                ConsumerHandle::register(Arc::clone(pool), CONSUMER, None)
            })))
        })
    }

    /// Binds `pool` as a running query's; reads charge it while the returned handle lives (and
    /// no newer bound query is alive).
    pub(super) fn bind(self: &Arc<Self>, pool: Arc<dyn MemoryPool>) -> QueryIoMemory {
        let handle = ConsumerHandle::register(pool, CONSUMER, None);
        let upto = self
            .held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .next;
        let mut queries = self
            .queries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queries.retain(|w| w.strong_count() > 0);
        queries.push(Arc::downgrade(&handle));
        QueryIoMemory {
            _handle: handle,
            slot: Arc::clone(self),
            upto,
        }
    }
}

/// The running query's consumer of metadata reads ([`IoContext::bind_query_memory`]): the
/// context's clones charge the query's pool while it lives. Keep it for the query's life
/// and drop it when the query ends: dropping it also clears the ranges its planning held
/// ([`IoContext::hold_until_query_end`]).
///
/// [`IoContext::bind_query_memory`]: super::IoContext::bind_query_memory
/// [`IoContext::hold_until_query_end`]: super::IoContext::hold_until_query_end
#[derive(Debug)]
#[must_use = "the query's pool is charged only while this lives"]
pub struct QueryIoMemory {
    /// Held for its registration.
    _handle: Arc<ConsumerHandle>,
    slot: Arc<MemorySlot>,
    /// The stores handed over before the bind ([`MemorySlot::hold`]) are this query's.
    upto: u64,
}

impl Drop for QueryIoMemory {
    fn drop(&mut self) {
        self.slot.clear_held(self.upto);
    }
}
