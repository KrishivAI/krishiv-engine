// SPDX-License-Identifier: Apache-2.0
//! The block cache of the state store: one per engine runtime, shared by all its queries, its size reserved from
//! the runtime's memory pool while any query uses it (finding F10).
//!
//! The whole size is reserved at once, not as blocks arrive: a cache that has to ask for each block could be refused
//! in the middle of an epoch, and one that never asks is memory the pool does not know about.

#[cfg(feature = "slatedb")]
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

#[cfg(feature = "slatedb")]
use ::slatedb::db_cache::moka::{MokaCache, MokaCacheOptions};
use krishiv_common::config::{Config, ConfigValue, STATE_BLOCK_CACHE_BYTES};
use krishiv_common::error::KrishivError;
use krishiv_memory::{ConsumerHandle, MemoryPool, Reservation};

/// The cache takes at most this part of the memory pool's limit: one in four bytes.
const LARGEST_PART_OF_LIMIT: u64 = 4;

/// Lookups of a [`StateCache`] since it was made. A miss is a read of the object store.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StateCacheStats {
    /// Data blocks found in the cache.
    pub block_hits: u64,
    /// Data blocks read from the object store.
    pub block_misses: u64,
    /// File indexes, filters and statistics found in the cache.
    pub meta_hits: u64,
    /// File indexes, filters and statistics read from the object store, or absent from the file.
    pub meta_misses: u64,
}

#[derive(Debug, Default)]
struct Lookups {
    hits: AtomicU64,
    misses: AtomicU64,
}

impl Lookups {
    #[cfg(feature = "slatedb")]
    fn count(&self, hit: bool) {
        let counter = if hit { &self.hits } else { &self.misses };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    fn read(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
        )
    }
}

/// The claims on the cache's memory. The reservation is there while `users` is above zero and there is a pool.
#[derive(Default)]
struct Held {
    users: usize,
    memory: Option<Reservation>,
}

/// One block cache for the state of every query of an engine runtime.
pub struct StateCache {
    bytes: u64,
    pool: Option<Arc<dyn MemoryPool>>,
    held: Mutex<Held>,
    blocks: Lookups,
    meta: Lookups,
    /// `None` while the cache has a pool and no claim: the end of the last claim frees the blocks together with their
    /// reservation, and a database that still closes after it must not bring blocks back that nothing accounts for.
    #[cfg(feature = "slatedb")]
    entries: RwLock<Option<Arc<MokaCache>>>,
    /// The scope of the next instance's entries. It is kept here and not in a backend, because two instances with
    /// one scope would read each other's blocks.
    #[cfg(feature = "slatedb")]
    next_scope: AtomicU64,
}

impl std::fmt::Debug for StateCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StateCache")
            .field("bytes", &self.bytes)
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

impl StateCache {
    /// The cache of an engine runtime: `krishiv.state.blockCacheBytes`, but at most a quarter of the limit of `pool`.
    ///
    /// `pool` is the runtime's pool and not a query's: the cache outlives each of the queries that share it.
    #[must_use]
    pub fn from_config(config: &Config, pool: Arc<dyn MemoryPool>) -> Arc<Self> {
        let configured = config
            .get(&STATE_BLOCK_CACHE_BYTES)
            .and_then(ConfigValue::as_size)
            .unwrap_or(256 << 20);
        let most = pool.limit().map_or(u64::MAX, |limit| {
            u64::try_from(limit).unwrap_or(u64::MAX) / LARGEST_PART_OF_LIMIT
        });
        Self::new(configured.min(most), Some(pool))
    }

    /// A cache of `bytes`, reserved from `pool` while it is used. Without a pool nothing is reserved (tests, tools).
    #[must_use]
    pub fn new(bytes: u64, pool: Option<Arc<dyn MemoryPool>>) -> Arc<Self> {
        Arc::new(Self {
            bytes,
            #[cfg(feature = "slatedb")]
            entries: RwLock::new(pool.is_none().then(|| empty(bytes))),
            pool,
            held: Mutex::default(),
            blocks: Lookups::default(),
            meta: Lookups::default(),
            #[cfg(feature = "slatedb")]
            next_scope: AtomicU64::new(1),
        })
    }

    /// The most bytes of blocks it keeps.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// The lookups so far.
    #[must_use]
    pub fn stats(&self) -> StateCacheStats {
        let (block_hits, block_misses) = self.blocks.read();
        let (meta_hits, meta_misses) = self.meta.read();
        StateCacheStats {
            block_hits,
            block_misses,
            meta_hits,
            meta_misses,
        }
    }

    /// Claims the cache for one query. The first claim reserves its bytes, the end of the last one gives them back
    /// and empties the cache.
    ///
    /// # Errors
    /// `UNABLE_TO_ACQUIRE_MEMORY` when the pool cannot hold the cache; nothing is claimed then.
    pub fn claim(self: &Arc<Self>) -> Result<StateCacheClaim, KrishivError> {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        if held.memory.is_none()
            && let Some(pool) = &self.pool
        {
            let mut memory =
                ConsumerHandle::register(Arc::clone(pool), "streaming state cache", None)
                    .reservation();
            memory.try_grow(usize::try_from(self.bytes).unwrap_or(usize::MAX))?;
            held.memory = Some(memory);
            #[cfg(feature = "slatedb")]
            self.set_entries(Some(empty(self.bytes)));
        }
        held.users += 1;
        Ok(StateCacheClaim {
            cache: Arc::clone(self),
        })
    }
}

/// One query's use of a [`StateCache`]. Drop it after the query's state handles are closed.
#[derive(Debug)]
#[must_use = "dropping the claim gives the cache's memory back"]
pub struct StateCacheClaim {
    cache: Arc<StateCache>,
}

impl Drop for StateCacheClaim {
    fn drop(&mut self) {
        let cache = &self.cache;
        let mut held = cache.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.users = held.users.saturating_sub(1);
        if held.users == 0 {
            // The blocks go before their reservation, so the pool never counts less than is in memory.
            #[cfg(feature = "slatedb")]
            cache.set_entries(cache.pool.is_none().then(|| empty(cache.bytes)));
            held.memory = None;
        }
    }
}

#[cfg(feature = "slatedb")]
fn empty(bytes: u64) -> Arc<MokaCache> {
    Arc::new(MokaCache::new_with_opts(MokaCacheOptions {
        max_capacity: bytes,
        time_to_live: None,
        time_to_idle: None,
    }))
}

/// The cache as SlateDB uses it.
#[cfg(feature = "slatedb")]
mod slate {
    use std::sync::{Arc, PoisonError};

    use ::slatedb::Error;
    use ::slatedb::db_cache::moka::MokaCache;
    use ::slatedb::db_cache::{CachedEntry, CachedKey, DbCache};
    use async_trait::async_trait;

    use super::{Ordering, StateCache};

    impl StateCache {
        /// A scope no other instance of this cache has.
        pub(crate) fn next_scope(&self) -> u64 {
            self.next_scope.fetch_add(1, Ordering::Relaxed)
        }

        fn entries(&self) -> Option<Arc<MokaCache>> {
            (self.entries.read())
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }

        pub(super) fn set_entries(&self, entries: Option<Arc<MokaCache>>) {
            *self.entries.write().unwrap_or_else(PoisonError::into_inner) = entries;
        }
    }

    /// The `fetch_*` methods keep their default, which looks up through `get_*`, so each lookup counts once.
    #[async_trait]
    impl DbCache for StateCache {
        async fn get_block(&self, key: &CachedKey) -> Result<Option<CachedEntry>, Error> {
            let found = match self.entries() {
                Some(entries) => entries.get_block(key).await?,
                None => None,
            };
            self.blocks.count(found.is_some());
            Ok(found)
        }

        async fn get_index(&self, key: &CachedKey) -> Result<Option<CachedEntry>, Error> {
            let found = match self.entries() {
                Some(entries) => entries.get_index(key).await?,
                None => None,
            };
            self.meta.count(found.is_some());
            Ok(found)
        }

        async fn get_filter(&self, key: &CachedKey) -> Result<Option<CachedEntry>, Error> {
            let found = match self.entries() {
                Some(entries) => entries.get_filter(key).await?,
                None => None,
            };
            self.meta.count(found.is_some());
            Ok(found)
        }

        async fn get_stats(&self, key: &CachedKey) -> Result<Option<CachedEntry>, Error> {
            let found = match self.entries() {
                Some(entries) => entries.get_stats(key).await?,
                None => None,
            };
            self.meta.count(found.is_some());
            Ok(found)
        }

        async fn insert(&self, key: CachedKey, value: CachedEntry) {
            if let Some(entries) = self.entries() {
                entries.insert(key, value).await;
            }
        }

        async fn remove(&self, key: &CachedKey) {
            if let Some(entries) = self.entries() {
                entries.remove(key).await;
            }
        }

        fn entry_count(&self) -> u64 {
            self.entries().map_or(0, |entries| entries.entry_count())
        }
    }
}

#[cfg(test)]
mod tests;
