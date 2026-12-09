// SPDX-License-Identifier: Apache-2.0
//! The buffers of a query's local range reads, kept for its next reads
//! (`krishiv.io.localReadBufferPoolBytes`, off by default).
//!
//! A local range read allocates a buffer of the range's length. From 8 MiB up the allocator
//! maps it and unmaps it on drop, so every read faults its pages in again. A
//! [`ReadBufferPool`] keeps the buffers a query's reads have dropped, up to a byte cap, and
//! hands the smallest one that fits to the next read:
//!
//! - **Fit.** A kept buffer serves a request of `len` bytes when `len <= capacity <= 2 * len`.
//!   Requests under the floor never touch the pool.
//! - **Give-back.** The bytes of a read leave as a [`Bytes`] that owns the buffer. The buffer
//!   comes back when the last clone or slice of it is dropped, so it is never reused while
//!   anything can still read it. A buffer whose read failed is freed, not kept.
//! - **Scope.** One pool per running query ([`IoContext::bind_query_memory`]), carried to the
//!   store in the request's extensions ([`ReadPoolRef`]). It dies with the query: nothing is
//!   kept between queries.
//! - **Memory.** Kept buffers are reserved from the query's pool under their own consumer
//!   (a refused reservation frees the buffer) and are the first memory given up under
//!   pressure. A buffer in use is reserved by its reader for the bytes it asked for; the room
//!   of a reused buffer beyond that stays reserved here until it comes back.
//!
//! [`IoContext::bind_query_memory`]: super::IoContext::bind_query_memory

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use bytes::Bytes;
use krishiv_memory::{ConsumerId, MemoryPool, SpillTicket, Spillable};

/// The consumer name kept read buffers are charged under.
const CONSUMER: &str = "local-read-buffers";

/// A query's pool in the extensions of a scheduled read: the local store takes the read's
/// buffer from it.
#[derive(Debug, Clone)]
pub(crate) struct ReadPoolRef(pub(crate) Arc<ReadBufferPool>);

/// What a pool did, for the scan's metrics.
#[derive(Debug, Default)]
pub struct ReadPoolCounters {
    /// Reads that took their buffer through the pool (at or over the floor).
    pub reads: AtomicU64,
    /// Reads served by a kept buffer.
    pub reused: AtomicU64,
    /// Bytes asked for by the reads a kept buffer served.
    pub reused_bytes: AtomicU64,
    /// Buffers that came back from a finished read (kept or freed). `reads` minus this, at
    /// the end of a scan, is the number of buffers something still holds.
    pub returned: AtomicU64,
}

#[derive(Debug, Default)]
struct State {
    /// Free buffers by capacity; the sequence number tells equal capacities apart.
    free: BTreeMap<(usize, u64), Vec<u8>>,
    seq: u64,
    /// Capacity of the free buffers, all of it reserved.
    kept: usize,
}

/// The memory side: the query's pool and this pool's consumer in it.
struct Memory {
    pool: Arc<dyn MemoryPool>,
    id: ConsumerId,
    /// The memory pool holds the hook weakly: it lives as long as this pool.
    _hook: Arc<dyn Spillable>,
}

impl Memory {
    fn try_reserve(&self, bytes: usize) -> bool {
        bytes == 0 || self.pool.try_reserve(self.id, bytes).is_ok()
    }

    fn release(&self, bytes: usize) {
        if bytes > 0 {
            self.pool.release(self.id, bytes);
        }
    }
}

/// See the module docs.
pub struct ReadBufferPool {
    cap: usize,
    floor: usize,
    state: Mutex<State>,
    /// `State::kept`, for the spill hook.
    kept: AtomicUsize,
    memory: Option<Memory>,
    /// Every set this pool counts into: the query's and the process totals.
    counters: Vec<Arc<ReadPoolCounters>>,
}

impl std::fmt::Debug for ReadBufferPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadBufferPool")
            .field("cap", &self.cap)
            .field("floor", &self.floor)
            .field("kept", &self.kept.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// The spill hook: frees kept buffers.
struct GiveUp(Weak<ReadBufferPool>);

impl Spillable for GiveUp {
    fn spillable_bytes(&self) -> usize {
        self.0
            .upgrade()
            .map_or(0, |p| p.kept.load(Ordering::Acquire))
    }

    fn request_spill(&self, target: usize) -> SpillTicket {
        SpillTicket::ready(self.0.upgrade().map_or(0, |p| p.give_up(target)))
    }

    fn spill_requested(&self) -> Option<usize> {
        None
    }

    /// Kept buffers are memory nothing reads: they go before any consumer spills state.
    fn idle(&self) -> bool {
        true
    }
}

impl ReadBufferPool {
    /// A pool keeping at most `cap` bytes of free buffers for reads of at least `floor`
    /// bytes, reserving what it keeps from `memory` when there is one. It counts into every
    /// set of `counters`.
    pub(crate) fn new(
        cap: usize,
        floor: usize,
        memory: Option<Arc<dyn MemoryPool>>,
        counters: Vec<Arc<ReadPoolCounters>>,
    ) -> Arc<Self> {
        Arc::new_cyclic(|me| {
            let memory = memory.map(|pool| {
                let hook: Arc<dyn Spillable> = Arc::new(GiveUp(Weak::clone(me)));
                let id = pool.register(CONSUMER, Some(Arc::clone(&hook)));
                Memory {
                    pool,
                    id,
                    _hook: hook,
                }
            });
            Self {
                cap,
                // A floor of zero would pool empty reads.
                floor: floor.max(1),
                state: Mutex::default(),
                kept: AtomicUsize::new(0),
                memory,
                counters,
            }
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn count(&self, f: impl Fn(&ReadPoolCounters) -> &AtomicU64, n: u64) {
        for c in &self.counters {
            bump(f(c), n);
        }
    }

    fn set_kept(&self, st: &State) {
        self.kept.store(st.kept, Ordering::Release);
    }

    fn release(&self, bytes: usize) {
        if let Some(m) = &self.memory {
            m.release(bytes);
        }
    }

    /// Bytes of free buffers kept now.
    #[must_use]
    pub fn kept_bytes(&self) -> usize {
        self.kept.load(Ordering::Acquire)
    }

    /// A buffer for a read of `len` bytes, or `None` under the floor. A kept buffer keeps
    /// the length it came back with (its initialized bytes); a new one is empty with room
    /// for `len`.
    pub(crate) fn take(self: &Arc<Self>, len: usize) -> Option<Taken> {
        if len < self.floor {
            return None;
        }
        self.count(|c| &c.reads, 1);
        let found = {
            let mut st = self.state();
            let key = st
                .free
                .range((len, 0)..)
                .next()
                .map(|(k, _)| *k)
                .filter(|(capacity, _)| *capacity <= len.saturating_mul(2));
            let found = key.and_then(|k| st.free.remove(&k));
            if let Some(buf) = &found {
                st.kept = st.kept.saturating_sub(buf.capacity());
                self.set_kept(&st);
            }
            found
        };
        let (buf, slack) = match found {
            Some(buf) => {
                self.count(|c| &c.reused, 1);
                self.count(|c| &c.reused_bytes, len as u64);
                // The reader reserves `len`; the room beyond it stays reserved here.
                self.release(len);
                let slack = buf.capacity() - len;
                (buf, slack)
            }
            None => (Vec::with_capacity(len), 0),
        };
        Some(Taken {
            buf,
            slack,
            pool: Arc::clone(self),
        })
    }

    /// Takes back the buffer of a finished read, `slack` of whose capacity is still
    /// reserved here: kept when the cap and the memory pool allow, else freed.
    fn give_back(&self, buf: Vec<u8>, slack: usize) {
        self.count(|c| &c.returned, 1);
        let capacity = buf.capacity();
        let more = capacity.saturating_sub(slack);
        if capacity > self.cap || !self.memory.as_ref().is_none_or(|m| m.try_reserve(more)) {
            self.release(slack);
            return;
        }
        let mut st = self.state();
        if st.kept.saturating_add(capacity) > self.cap {
            drop(st);
            self.release(capacity);
            return;
        }
        st.seq += 1;
        let key = (capacity, st.seq);
        st.free.insert(key, buf);
        st.kept += capacity;
        self.set_kept(&st);
    }

    /// Frees kept buffers, largest first, until `target` bytes are free; the bytes freed.
    fn give_up(&self, target: usize) -> usize {
        let mut dropped = Vec::new();
        let mut freed = 0usize;
        {
            let mut st = self.state();
            while freed < target {
                let Some((_, buf)) = st.free.pop_last() else {
                    break;
                };
                freed = freed.saturating_add(buf.capacity());
                dropped.push(buf);
            }
            st.kept = st.kept.saturating_sub(freed);
            self.set_kept(&st);
        }
        // Unmapped outside the lock.
        drop(dropped);
        self.release(freed);
        freed
    }
}

impl Drop for ReadBufferPool {
    fn drop(&mut self) {
        // Returns everything still reserved: the kept buffers and the slack of buffers that
        // outlive the pool.
        if let Some(m) = &self.memory {
            m.pool.unregister(m.id);
        }
    }
}

fn bump(c: &AtomicU64, n: u64) {
    c.fetch_add(n, Ordering::Relaxed);
}

/// A buffer taken for one read. Dropped before [`Taken::freeze`] (the read failed), it is
/// freed and never kept.
pub(crate) struct Taken {
    buf: Vec<u8>,
    slack: usize,
    pool: Arc<ReadBufferPool>,
}

impl Taken {
    /// The buffer to read into.
    pub(crate) fn buf(&mut self) -> &mut Vec<u8> {
        &mut self.buf
    }

    /// The bytes read, owning the buffer: it goes back to the pool (while the pool lives)
    /// when the last clone or slice is dropped.
    pub(crate) fn freeze(mut self) -> Bytes {
        let buf = std::mem::take(&mut self.buf);
        let slack = std::mem::take(&mut self.slack);
        Bytes::from_owner(Pooled {
            buf,
            slack,
            pool: Arc::downgrade(&self.pool),
        })
    }
}

impl Drop for Taken {
    fn drop(&mut self) {
        self.pool.release(self.slack);
    }
}

/// The owner of a read's bytes.
struct Pooled {
    buf: Vec<u8>,
    slack: usize,
    pool: Weak<ReadBufferPool>,
}

impl AsRef<[u8]> for Pooled {
    fn as_ref(&self) -> &[u8] {
        &self.buf
    }
}

impl Drop for Pooled {
    fn drop(&mut self) {
        // A pool that is gone returned its reservations when it was dropped.
        if let Some(pool) = self.pool.upgrade() {
            pool.give_back(std::mem::take(&mut self.buf), self.slack);
        }
    }
}

#[cfg(test)]
#[path = "read_pool_tests.rs"]
mod tests;
