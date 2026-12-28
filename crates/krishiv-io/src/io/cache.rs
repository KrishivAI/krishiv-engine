// SPDX-License-Identifier: Apache-2.0
//! The file-metadata cache: decoded footers, byte-bounded LRU.
//!
//! Keyed by (format, store, path, size, version token) and, for metadata
//! that needs a key to decode (encrypted footers), a keyed fingerprint of
//! that key: another key never hits the entry and no key is stored. A
//! changed file has a new version token, so validation costs no request.
//! Distinct from the table-metadata cache of ADR 0037; `REFRESH` and
//! `CLEAR CACHE` clear it ([`MetadataCache::invalidate_path`],
//! [`MetadataCache::clear`]).
//!
//! **Single flight.** Concurrent misses on one key share one read: the
//! first reader holds the key's load slot while it reads, the others
//! wait for it and take its result (even when the entry was too large to
//! cache), or its error if it failed: readers queued behind a failed read
//! fail with it instead of retrying one after another (a reader arriving
//! after the failure reads again). A reader dropped mid-read releases the
//! slot to the next one, which reads.
//! An invalidation (`REFRESH`, `CLEAR CACHE`) starts a new generation: a
//! read begun before it neither fills the cache nor serves later readers.
//!
//! **Held entries.** Metadata larger than the whole cache (or refused by
//! its pool) is not cached, but the cache keeps a weak reference to it:
//! while a reader still holds it (a scan stream decoding the file), later
//! readers of the key take it instead of reading and decoding the footer
//! again. A scan of one large file (TPC-H SF1000 `lineitem`: 32,767 row
//! groups, a 69 MB footer, ~2,000 splits) then decodes its footer about
//! once, not once per split. The bytes stay the holders' (the cache adds
//! none), and an invalidation drops the reference as it drops entries.
//! Sharing needs overlapping readers: a scan whose splits of one file run
//! one after another with nothing else holding the footer reads it again
//! per split. A cache of limit `0` is disabled and holds nothing either.
//! An entry evicted while someone holds it is kept the same way: a table
//! pins the footers it was opened with for its scan ([`super::pins`]).
//! The keys of held entries (a path each) are not counted in the cache's
//! bytes; with pins there can be one per file of the tables being read.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use krishiv_common::error::KrishivError;

use krishiv_memory::{MemoryPool, Reservation};
use object_store::path::Path;

use crate::format::{FileMetadata, MetadataNeeds};
use crate::io::{FileRef, StoreId, VersionToken};

/// A metadata cache key.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct CacheKey {
    format: &'static str,
    store: StoreId,
    path: Path,
    size: u64,
    version: VersionToken,
    key_fingerprint: Option<[u8; 16]>,
}

impl CacheKey {
    /// The key of `file` read by `format`, with the fingerprint of the
    /// metadata-decoding key, if any.
    #[must_use]
    pub fn new(format: &'static str, file: &FileRef, key_fingerprint: Option<[u8; 16]>) -> Self {
        Self {
            format,
            store: file.store.clone(),
            path: file.path.clone(),
            size: file.size,
            version: file.version.clone(),
            key_fingerprint,
        }
    }
}

impl fmt::Debug for CacheKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CacheKey")
            .field("format", &self.format)
            .field("store", &self.store)
            .field("path", &self.path.as_ref())
            .field("size", &self.size)
            .field("version", &self.version)
            .field("keyed", &self.key_fingerprint.is_some())
            .finish()
    }
}

struct Entry {
    meta: Arc<dyn FileMetadata>,
    bytes: u64,
    tick: u64,
}

#[derive(Default)]
struct Lru {
    map: HashMap<CacheKey, Entry>,
    /// Recency order: tick → key.
    order: BTreeMap<u64, CacheKey>,
    bytes: u64,
    tick: u64,
    /// The cache's memory, reserved from its own pool when one is attached.
    reservation: Option<Reservation>,
    /// Bumped by every invalidation.
    generation: u64,
    /// Entries evicted for room (not invalidated).
    evictions: u64,
    /// Metadata too large to cache, while its readers still hold it
    /// (module docs, "Held entries").
    held: HashMap<CacheKey, Weak<dyn FileMetadata>>,
    /// The size of `held` at which the next insert drops dead references:
    /// twice what the last sweep left, so a sweep's cost is spread over the
    /// inserts since (a scan of many files evicts one entry per file).
    sweep_at: usize,
}

/// The least [`Lru::sweep_at`].
const MIN_SWEEP: usize = 64;

impl Lru {
    fn remove(&mut self, key: &CacheKey) {
        if let Some(e) = self.map.remove(key) {
            self.bytes -= e.bytes;
            self.order.remove(&e.tick);
            if let Some(r) = self.reservation.as_mut() {
                r.shrink(usize::try_from(e.bytes).unwrap_or(usize::MAX));
            }
        }
    }

    /// Keeps a weak reference to `meta`, too large to cache, for the
    /// readers that come while it is held; drops references nobody holds.
    fn hold(&mut self, key: CacheKey, meta: &Arc<dyn FileMetadata>) {
        if self.held.len() >= self.sweep_at.max(MIN_SWEEP) {
            self.sweep();
        }
        self.held.insert(key, Arc::downgrade(meta));
    }

    /// Drops the references nobody holds.
    fn sweep(&mut self) {
        self.held.retain(|_, w| w.strong_count() > 0);
        self.sweep_at = self.held.len() * 2;
    }

    fn evict_oldest(&mut self) -> bool {
        let Some((_, victim)) = self.order.first_key_value().map(|(t, k)| (*t, k.clone())) else {
            return false;
        };
        // Still in use: later readers take it from its holders.
        let used = self
            .map
            .get(&victim)
            .filter(|e| Arc::strong_count(&e.meta) > 1)
            .map(|e| Arc::clone(&e.meta));
        self.remove(&victim);
        if let Some(meta) = used {
            self.hold(victim, &meta);
        }
        self.evictions += 1;
        true
    }
}

/// What a finished read left for the readers waiting on its key: the cache
/// generation it began in, its completion number and its outcome.
pub(crate) struct Loaded {
    pub(crate) generation: u64,
    pub(crate) completion: u64,
    pub(crate) outcome: Result<Arc<dyn FileMetadata>, KrishivError>,
}

/// The readers of one key in flight: the reads completed so far and the
/// last outcome, behind the lock the reading reader holds.
#[derive(Default)]
pub(crate) struct LoadSlot {
    /// Reads completed (a reader notes this before it waits: a failure
    /// completed after that is shared with it).
    pub(crate) completed: AtomicU64,
    pub(crate) loaded: tokio::sync::Mutex<Option<Loaded>>,
}

/// What a [`MetadataCache`] holds and has done, as `system.caches` shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheStats {
    /// Entries held.
    pub entries: u64,
    /// Bytes held (by [`FileMetadata::heap_size`]).
    pub bytes: u64,
    /// The cache's byte limit.
    pub limit: u64,
    /// Entries evicted to make room.
    pub evictions: u64,
    /// Invalidations (`REFRESH`, `CLEAR CACHE`, writes).
    pub invalidations: u64,
    /// Reads in flight.
    pub loads_in_flight: u64,
}

/// The process-wide file-metadata cache (see the module docs).
pub struct MetadataCache {
    limit: u64,
    inner: Mutex<Lru>,
    /// Reads in progress, by key (single flight); entries die with their
    /// last reader.
    loads: Mutex<HashMap<CacheKey, Weak<LoadSlot>>>,
}

impl fmt::Debug for MetadataCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let lru = self.lock();
        f.debug_struct("MetadataCache")
            .field("limit", &self.limit)
            .field("entries", &lru.map.len())
            .field("bytes", &lru.bytes)
            .finish()
    }
}

impl MetadataCache {
    /// A cache of at most `limit` bytes (by [`FileMetadata::heap_size`]);
    /// `0` disables it.
    #[must_use]
    pub fn new(limit: u64) -> Self {
        Self {
            limit,
            inner: Mutex::new(Lru::default()),
            loads: Mutex::new(HashMap::new()),
        }
    }

    /// The load slot of `key`, shared by every reader of it in flight.
    pub(crate) fn load_slot(&self, key: &CacheKey) -> Arc<LoadSlot> {
        let mut loads = self.loads.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(slot) = loads.get(key).and_then(Weak::upgrade) {
            return slot;
        }
        loads.retain(|_, w| w.strong_count() > 0);
        let slot = Arc::new(LoadSlot::default());
        loads.insert(key.clone(), Arc::downgrade(&slot));
        slot
    }

    /// The current generation (see the module docs).
    pub(crate) fn generation(&self) -> u64 {
        self.lock().generation
    }

    /// The cache's size and history now.
    #[must_use]
    pub fn stats(&self) -> CacheStats {
        let (entries, bytes, evictions, invalidations) = {
            let lru = self.lock();
            (
                lru.map.len() as u64,
                lru.bytes,
                lru.evictions,
                lru.generation,
            )
        };
        CacheStats {
            entries,
            bytes,
            limit: self.limit,
            evictions,
            invalidations,
            loads_in_flight: self.loads_in_flight() as u64,
        }
    }

    /// Keys with a read in flight (tests).
    #[must_use]
    pub fn loads_in_flight(&self) -> usize {
        self.loads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|w| w.strong_count() > 0)
            .count()
    }

    fn lock(&self) -> MutexGuard<'_, Lru> {
        // Critical sections only move map entries and cannot panic.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The entry for `key` if it was loaded with at least `needs`, and the
    /// needs of a stale entry otherwise (to reload with both).
    ///
    /// # Errors
    /// A miss, not a failure: `Err(None)` when nothing is cached, `Err(Some(needs))`
    /// when the entry was loaded with fewer needs.
    pub fn get(
        &self,
        key: &CacheKey,
        needs: MetadataNeeds,
    ) -> Result<Arc<dyn FileMetadata>, Option<MetadataNeeds>> {
        let mut lru = self.lock();
        lru.tick += 1;
        let tick = lru.tick;
        let mut stale = None;
        if let Some(e) = lru.map.get_mut(key) {
            let loaded = e.meta.needs();
            if loaded.covers(&needs) {
                let old = std::mem::replace(&mut e.tick, tick);
                let meta = Arc::clone(&e.meta);
                lru.order.remove(&old);
                lru.order.insert(tick, key.clone());
                return Ok(meta);
            }
            stale = Some(loaded);
        }
        // A cached entry that lacks `needs` may sit beside a held one
        // loaded with more (a footer fits, the footer with its page index
        // does not).
        let held = match lru.held.get(key).map(Weak::upgrade) {
            Some(None) => {
                lru.held.remove(key);
                None
            }
            Some(Some(meta)) => Some(meta),
            None => None,
        };
        // A held reference can be the last one: freed outside the lock.
        drop(lru);
        match held {
            Some(meta) if meta.needs().covers(&needs) => Ok(meta),
            Some(meta) => {
                let loaded = meta.needs();
                Err(Some(stale.map_or(loaded, |s| s.union(loaded))))
            }
            None => Err(stale),
        }
    }

    /// Caches `meta` under `key`, evicting least recently used entries to
    /// stay within the limit. Metadata larger than the whole cache, or
    /// refused by the cache's pool, is not cached but held while its
    /// readers hold it (module docs, "Held entries"), replacing a cached
    /// entry of the key; a cache of limit `0` holds nothing.
    pub fn insert(&self, key: CacheKey, meta: Arc<dyn FileMetadata>) {
        let generation = self.generation();
        self.insert_read_in(generation, key, meta);
    }

    /// [`Self::insert`] for metadata read in cache generation `generation`:
    /// not cached if the cache was invalidated since.
    pub(crate) fn insert_read_in(
        &self,
        generation: u64,
        key: CacheKey,
        meta: Arc<dyn FileMetadata>,
    ) {
        let bytes = meta.heap_size() as u64;
        let mut lru = self.lock();
        if lru.generation != generation {
            return;
        }
        if bytes > self.limit {
            if self.limit > 0 {
                lru.remove(&key);
                lru.hold(key, &meta);
            }
            return;
        }
        lru.tick += 1;
        let tick = lru.tick;
        lru.remove(&key);
        while lru.bytes + bytes > self.limit && lru.evict_oldest() {}
        // With a pool, the entry's memory must be granted too; evict more
        // while the pool refuses, and do not cache when nothing is left.
        let want = usize::try_from(bytes).unwrap_or(usize::MAX);
        loop {
            match lru.reservation.as_mut().map(|r| r.try_grow(want)) {
                None | Some(Ok(())) => break,
                Some(Err(_)) => {
                    if !lru.evict_oldest() {
                        lru.hold(key, &meta);
                        return;
                    }
                }
            }
        }
        lru.bytes += bytes;
        lru.order.insert(tick, key.clone());
        lru.held.remove(&key);
        lru.map.insert(key, Entry { meta, bytes, tick });
    }

    /// Drops the references to metadata nobody holds any more.
    pub(crate) fn sweep_held(&self) {
        self.lock().sweep();
    }

    /// Drops every entry of `path` in `store` (`REFRESH`).
    pub fn invalidate_path(&self, store: &StoreId, path: &Path) {
        let mut lru = self.lock();
        lru.generation += 1;
        let victims: Vec<CacheKey> = lru
            .map
            .keys()
            .filter(|k| &k.store == store && &k.path == path)
            .cloned()
            .collect();
        for k in victims {
            lru.remove(&k);
        }
        lru.held
            .retain(|k, _| !(&k.store == store && &k.path == path));
    }

    /// Drops every entry (`CLEAR CACHE`).
    pub fn clear(&self) {
        let mut lru = self.lock();
        lru.generation += 1;
        lru.map.clear();
        lru.order.clear();
        lru.held.clear();
        lru.bytes = 0;
        if let Some(r) = lru.reservation.as_mut() {
            let held = r.size();
            r.shrink(held);
        }
    }

    /// Accounts the cache's memory in its own child of `pool` (limited to
    /// the cache size): entries are cached only while the pool grants
    /// their bytes. Entries cached so far are dropped.
    pub fn attach_pool(&self, pool: &Arc<dyn MemoryPool>) {
        let limit = usize::try_from(self.limit).unwrap_or(usize::MAX);
        let child = pool.child("file-metadata-cache", Some(limit));
        let id = child.register("file-metadata-cache", None);
        self.clear();
        self.lock().reservation = Some(Reservation::new(child, id));
    }

    /// Number of entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().map.len()
    }

    /// Whether the cache is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Bytes held.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.lock().bytes
    }
}
