// SPDX-License-Identifier: Apache-2.0
//! `LookupCache`: a lookup join's cache of answered keys (0.4 S18 part B, design note §3 L2 "Cache").
//!
//! One per task, least recently used first out by bytes, under the operator's memory [`Reservation`]: when the pool
//! refuses an entry the cache evicts or leaves the entry out, it never spills and never fails the query. An entry
//! holds a copy of one key's source rows (none for a key with no match, when
//! [`LookupCacheConfig::missing_keys`] is on) and expires [`LookupCacheConfig::ttl`] after the call that read it
//! *started*, so a row is never joined to a value read longer ago than the TTL. An expired entry is dropped when its
//! key is next looked up, or evicted. The cache is not checkpointed: a restarted task starts with an empty one.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use krishiv_memory::Reservation;

/// A lookup cache's settings (the `LOOKUP` hint's `cache.*` options).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupCacheConfig {
    /// How long after its call started an answer may be used; `None` for as long as it stays cached.
    pub ttl: Option<Duration>,
    /// The most bytes the cache holds, whatever the pool would grant.
    pub max_bytes: usize,
    /// Cache keys the source has no row for, too.
    pub missing_keys: bool,
}

/// What an entry costs besides its key and rows: the map and order slots and the batch's own fields.
const ENTRY_BYTES: usize = 256;

#[derive(Debug)]
struct Slot {
    /// The key's rows; `None` for a key with no match.
    rows: Option<RecordBatch>,
    bytes: usize,
    /// When the call that read the rows started.
    read_at: Instant,
    /// The slot's key in `by_use`.
    used: u64,
}

/// The cache (module docs). Keys are arrow-row bytes of one converter.
#[derive(Debug)]
pub(super) struct LookupCache {
    config: LookupCacheConfig,
    reservation: Reservation,
    slots: HashMap<Arc<[u8]>, Slot>,
    /// Keys by last use, oldest first.
    by_use: BTreeMap<u64, Arc<[u8]>>,
    next_use: u64,
    bytes: usize,
}

impl LookupCache {
    pub(super) fn new(config: LookupCacheConfig, reservation: Reservation) -> Self {
        Self {
            config,
            reservation,
            slots: HashMap::new(),
            by_use: BTreeMap::new(),
            next_use: 0,
            bytes: 0,
        }
    }

    pub(super) fn missing_keys(&self) -> bool {
        self.config.missing_keys
    }

    /// The cached answer for `key` at `now`: its rows, or `Some(None)` for a key known to have no match.
    pub(super) fn get(&mut self, key: &[u8], now: Instant) -> Option<Option<RecordBatch>> {
        let read_at = self.slots.get(key)?.read_at;
        if self
            .config
            .ttl
            .is_some_and(|ttl| now.saturating_duration_since(read_at) >= ttl)
        {
            self.remove(key);
            return None;
        }
        let slot = self.slots.get_mut(key)?;
        if let Some(key) = self.by_use.remove(&slot.used) {
            slot.used = self.next_use;
            self.by_use.insert(self.next_use, key);
            self.next_use += 1;
        }
        Some(slot.rows.clone())
    }

    /// Caches `rows` (its own copy, not a slice of an answer) for `key`, read by a call started at `read_at`,
    /// evicting older entries for the room. Left out when it does not fit, or when a later read is cached.
    pub(super) fn insert(
        &mut self,
        key: Arc<[u8]>,
        rows: Option<RecordBatch>,
        read_at: Instant,
        now: Instant,
    ) {
        if self.slots.get(&key).is_some_and(|s| s.read_at > read_at) {
            return;
        }
        self.remove(&key);
        // A call as long as the time-to-live answers what has already expired: it displaces nothing.
        if (self.config.ttl).is_some_and(|ttl| now.saturating_duration_since(read_at) >= ttl) {
            return;
        }
        let bytes = ENTRY_BYTES
            .saturating_add(key.len())
            .saturating_add(rows.as_ref().map_or(0, RecordBatch::get_array_memory_size));
        if bytes > self.config.max_bytes {
            return;
        }
        while self.bytes > self.config.max_bytes - bytes {
            if self.evict_oldest() == 0 {
                return;
            }
        }
        if self.reservation.try_grow(bytes).is_err() {
            // Make the entry's own room, once: a pool that still refuses is short for another reason, and emptying
            // the cache would not help it.
            let mut freed = 0;
            loop {
                match self.evict_oldest() {
                    0 => return,
                    n => freed += n,
                }
                if self.reservation.try_grow(bytes).is_ok() {
                    break;
                }
                if freed >= bytes {
                    return;
                }
            }
        }
        self.bytes += bytes;
        self.by_use.insert(self.next_use, Arc::clone(&key));
        self.slots.insert(
            key,
            Slot {
                rows,
                bytes,
                read_at,
                used: self.next_use,
            },
        );
        self.next_use += 1;
    }

    /// Drops the least recently used entry; the bytes it freed, 0 when the cache is empty.
    fn evict_oldest(&mut self) -> usize {
        match self.by_use.first_key_value() {
            Some((_, key)) => {
                let key = Arc::clone(key);
                self.remove(&key)
            }
            None => 0,
        }
    }

    fn remove(&mut self, key: &[u8]) -> usize {
        let Some(slot) = self.slots.remove(key) else {
            return 0;
        };
        self.by_use.remove(&slot.used);
        self.bytes = self.bytes.saturating_sub(slot.bytes);
        self.reservation.shrink(slot.bytes);
        slot.bytes
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array};
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

    use super::*;

    fn pool(limit: usize) -> Arc<dyn MemoryPool> {
        TreePool::new(&MemoryConfig {
            limit: Some(limit),
            ..MemoryConfig::default()
        })
    }

    fn cache(pool: &Arc<dyn MemoryPool>, ttl: Option<Duration>, max_bytes: usize) -> LookupCache {
        let query = pool.child("q", None);
        let id = query.register("lookup cache", None);
        let config = LookupCacheConfig {
            ttl,
            max_bytes,
            missing_keys: true,
        };
        LookupCache::new(config, Reservation::new(query, id))
    }

    fn key(k: u8) -> Arc<[u8]> {
        Arc::from([k])
    }

    fn rows(n: usize) -> Option<RecordBatch> {
        let column: ArrayRef = Arc::new(Int64Array::from(vec![7; n]));
        Some(RecordBatch::try_from_iter([("v", column)]).unwrap())
    }

    /// The bytes of an entry of `rows(n)`.
    fn entry(n: usize) -> usize {
        ENTRY_BYTES + 1 + rows(n).unwrap().get_array_memory_size()
    }

    #[test]
    fn the_least_recently_used_entry_goes_first() {
        let mut c = cache(&pool(1 << 24), None, 2 * entry(4));
        let now = Instant::now();
        c.insert(key(1), rows(4), now, now);
        c.insert(key(2), rows(4), now, now);
        assert_eq!(c.get(&[1], now), Some(rows(4)));
        c.insert(key(3), rows(4), now, now);
        assert_eq!(c.get(&[2], now), None);
        assert_eq!(c.get(&[1], now), Some(rows(4)));
        assert_eq!(c.get(&[3], now), Some(rows(4)));
        assert_eq!(c.reservation.size(), 2 * entry(4));
    }

    #[test]
    fn an_entry_expires_its_ttl_after_it_was_read() {
        let ttl = Duration::from_secs(10);
        let mut c = cache(&pool(1 << 24), Some(ttl), 1 << 20);
        let read = Instant::now();
        c.insert(key(1), None, read, read);
        // A use does not extend it.
        assert_eq!(
            c.get(&[1], read + ttl - Duration::from_millis(1)),
            Some(None)
        );
        assert_eq!(c.get(&[1], read + ttl), None);
        assert_eq!((c.bytes, c.reservation.size()), (0, 0));
        assert!(c.by_use.is_empty());
    }

    #[test]
    fn an_older_read_does_not_replace_a_newer_one() {
        let mut c = cache(&pool(1 << 24), None, 1 << 20);
        let t = Instant::now();
        c.insert(
            key(1),
            rows(2),
            t + Duration::from_secs(1),
            t + Duration::from_secs(1),
        );
        c.insert(key(1), rows(1), t, t);
        assert_eq!(c.get(&[1], t), Some(rows(2)));
        c.insert(
            key(1),
            rows(3),
            t + Duration::from_secs(2),
            t + Duration::from_secs(2),
        );
        assert_eq!(c.get(&[1], t), Some(rows(3)));
        assert_eq!(c.reservation.size(), entry(3));
    }

    #[test]
    fn an_entry_past_the_limit_is_left_out_and_evicts_nothing() {
        let mut c = cache(&pool(1 << 24), None, entry(4));
        let now = Instant::now();
        c.insert(key(1), rows(4), now, now);
        c.insert(key(2), rows(1000), now, now);
        assert_eq!(c.get(&[2], now), None);
        assert_eq!(c.get(&[1], now), Some(rows(4)));
    }

    #[test]
    fn a_pool_refusal_evicts_and_never_passes_the_pool() {
        let limit = 1 << 20;
        let pool = pool(limit);
        let mut c = cache(&pool, None, usize::MAX);
        let now = Instant::now();
        for k in 0..100 {
            c.insert(key(k), rows(4000), now, now);
            assert!(c.reservation.size() <= limit);
            assert_eq!(c.reservation.size(), c.bytes);
        }
        assert!(!c.slots.is_empty() && c.slots.len() < 100);
        assert_eq!(c.slots.len(), c.by_use.len());
        assert_eq!(c.get(&[99], now), Some(rows(4000)));
        assert_eq!(c.get(&[0], now), None);
    }

    #[test]
    fn an_entry_that_fits_an_emptied_pool_is_cached() {
        let now = Instant::now();
        let small = entry(4);
        let large = entry(100);
        assert!(small < large);
        // The pool keeps part of its limit back: this one has room for the large entry, not for both.
        let mut c = cache(&pool(large + large / 4), None, 1 << 20);
        c.insert(key(1), rows(4), now, now);
        c.insert(key(2), rows(100), now, now);
        assert_eq!(c.get(&[2], now), Some(rows(100)));
        assert_eq!(c.reservation.size(), large);
    }

    #[test]
    fn an_answer_that_has_already_expired_displaces_nothing() {
        let ttl = Duration::from_secs(1);
        let mut c = cache(&pool(1 << 24), Some(ttl), entry(4));
        let read = Instant::now();
        c.insert(key(1), rows(4), read + ttl, read + ttl);
        c.insert(key(2), rows(4), read, read + ttl);
        assert_eq!(c.get(&[1], read + ttl), Some(rows(4)));
    }
}
