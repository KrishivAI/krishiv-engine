// SPDX-License-Identifier: Apache-2.0
//! The cache of decoded parts of data files. Its bytes are reserved from krishiv-memory. When the pool refuses more,
//! a new part takes the place of the ones not used for longest, or is not kept.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use krishiv_memory::{ConsumerId, MemoryPool, Reservation};

use super::file::block::Block;
use super::file::reader::{DataFile, Filter};
use super::types::Cut;

/// About what the tables take for one part.
const ENTRY_BYTES: usize = 160;

/// A decoded part of a data file.
#[derive(Debug, Clone)]
pub(crate) enum Part {
    /// Footer and index.
    File(Arc<DataFile>),
    /// A filter part.
    Filter(Filter),
    /// A block of rows.
    Block(Block),
    /// A piece of the cut block, its cuts as stored: the seal may still change the epoch of the file.
    Cuts(Arc<[Cut]>),
}

impl Part {
    pub(super) fn bytes(&self) -> usize {
        ENTRY_BYTES
            + match self {
                Self::File(file) => file.bytes(),
                Self::Filter(filter) => filter.bytes(),
                Self::Block(block) => block.bytes(),
                Self::Cuts(cuts) => {
                    let bounds = |c: &Cut| c.from.len() + c.to.as_ref().map_or(0, Bytes::len);
                    size_of_val::<[Cut]>(cuts) + cuts.iter().map(bounds).sum::<usize>()
                }
            }
    }
}

/// The file and where in it the part starts; an open file has the place of its footer, [`OPEN_FILE`]. A name is
/// never used for two files, so a part never goes stale.
type Place = (Arc<str>, u64);

/// The place of an open file, where no part can start.
pub(crate) const OPEN_FILE: u64 = u64::MAX;

struct Entry {
    part: Part,
    bytes: usize,
    used: u64,
}

struct Inner {
    parts: HashMap<Place, Entry>,
    /// The parts by their last use.
    by_use: BTreeMap<u64, Place>,
    clock: u64,
    held: usize,
    reservation: Reservation,
}

impl Inner {
    fn remove(&mut self, place: &Place) {
        if let Some(old) = self.parts.remove(place) {
            self.by_use.remove(&old.used);
            self.held -= old.bytes;
        }
    }

    fn evict_until(&mut self, held: usize) {
        while self.held > held {
            let Some((_, place)) = self.by_use.pop_first() else {
                return;
            };
            self.remove(&place);
        }
    }
}

/// The parts used last, at most `capacity` bytes of them.
pub(crate) struct Cache {
    inner: Mutex<Inner>,
    capacity: usize,
    pool: Arc<dyn MemoryPool>,
    consumer: ConsumerId,
}

impl fmt::Debug for Cache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cache")
            .field("capacity", &self.capacity)
            .finish_non_exhaustive()
    }
}

impl Drop for Cache {
    fn drop(&mut self) {
        // The reservation, dropped after this, then has nothing left to give back.
        let inner = self.inner.get_mut().unwrap_or_else(PoisonError::into_inner);
        inner.reservation.shrink(usize::MAX);
        self.pool.unregister(self.consumer);
    }
}

impl Cache {
    pub(crate) fn new(pool: Arc<dyn MemoryPool>, capacity: usize) -> Self {
        let consumer = pool.register("state block cache", None);
        Self {
            inner: Mutex::new(Inner {
                parts: HashMap::new(),
                by_use: BTreeMap::new(),
                clock: 0,
                held: 0,
                reservation: Reservation::new(Arc::clone(&pool), consumer),
            }),
            capacity,
            pool,
            consumer,
        }
    }

    /// The part of `file` that starts at `at`.
    pub(crate) fn get(&self, file: &Arc<str>, at: u64) -> Option<Part> {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let inner = &mut *inner;
        let place = (Arc::clone(file), at);
        let entry = inner.parts.get_mut(&place)?;
        inner.clock += 1;
        inner.by_use.remove(&entry.used);
        entry.used = inner.clock;
        inner.by_use.insert(inner.clock, place);
        Some(entry.part.clone())
    }

    pub(super) fn pool(&self) -> &Arc<dyn MemoryPool> {
        &self.pool
    }

    /// Returns `bytes` to the pool, if the cache has as many, and drops the parts not used for longest for that.
    pub(super) fn give_back(&self, bytes: usize) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(rest) = inner.reservation.size().checked_sub(bytes) else {
            return false;
        };
        inner.evict_until(rest);
        inner.reservation.shrink(bytes);
        true
    }

    /// The most that one part, or the parts of one new file, may take.
    pub(super) const fn share(&self) -> usize {
        self.capacity / 4
    }

    /// Keeps `part`, if the memory for it can be had.
    pub(crate) fn put(&self, file: &Arc<str>, at: u64, part: Part) {
        self.insert(file, at, part, true);
    }

    /// Keeps `part`, which nobody has asked for yet, and says whether it did. If the pool refuses the memory, the parts
    /// that were asked for stay instead.
    pub(super) fn offer(&self, file: &Arc<str>, at: u64, part: Part) -> bool {
        self.insert(file, at, part, false)
    }

    /// Forgets all parts but keeps their memory.
    #[cfg(test)]
    pub(super) fn clear(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.evict_until(0);
    }

    fn insert(&self, file: &Arc<str>, at: u64, part: Part, replace: bool) -> bool {
        let bytes = part.bytes();
        // One large row must not push out everything else.
        if bytes > self.share() {
            return false;
        }
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let inner = &mut *inner;
        let place = (Arc::clone(file), at);
        inner.remove(&place);
        inner.evict_until(self.capacity - bytes);
        let missing = (inner.held + bytes).saturating_sub(inner.reservation.size());
        if missing > 0 && inner.reservation.try_grow(missing).is_err() {
            match inner.reservation.size().checked_sub(bytes) {
                Some(room) if replace => inner.evict_until(room),
                _ => return false,
            }
        }
        inner.clock += 1;
        inner.held += bytes;
        inner.by_use.insert(inner.clock, place.clone());
        let used = inner.clock;
        inner.parts.insert(place, Entry { part, bytes, used });
        true
    }
}

#[cfg(test)]
mod tests {
    use krishiv_memory::{MemoryConfig, TreePool};
    use krishiv_types::stream::EpochId;

    use super::*;
    use crate::key::StateSlot;
    use crate::native::types::{CutStamp, Stamp};

    fn part(bytes: usize) -> Part {
        Part::Cuts(Arc::from([Cut {
            slot: StateSlot(1),
            groups: 0..1,
            from: Bytes::from(vec![0; bytes]),
            to: None,
            at: CutStamp::Fixed(Stamp {
                epoch: EpochId(1),
                part: 0,
            }),
        }]))
    }

    fn pool(limit: usize) -> Arc<TreePool> {
        TreePool::new(&MemoryConfig {
            limit: Some(limit),
            ..MemoryConfig::default()
        })
    }

    fn held(cache: &Cache) -> Vec<u64> {
        let mut at: Vec<u64> = {
            let inner = cache.inner.lock().unwrap();
            let bytes: usize = inner.parts.values().map(|e| e.bytes).sum();
            assert_eq!(bytes, inner.held);
            assert_eq!(inner.parts.len(), inner.by_use.len());
            assert!(inner.held <= inner.reservation.size());
            inner.parts.keys().map(|(_, at)| *at).collect()
        };
        at.sort_unstable();
        at
    }

    #[test]
    fn the_parts_not_used_for_longest_go_first() {
        let pool = pool(64 << 20);
        let cache = Cache::new(Arc::<TreePool>::clone(&pool), 100_000);
        let file: Arc<str> = Arc::from("f");
        for at in 0..4 {
            cache.put(&file, at, part(20_000));
        }
        assert!(cache.get(&file, 0).is_some() && cache.get(&file, 9).is_none());
        cache.put(&file, 4, part(20_000));
        assert_eq!(held(&cache), [0, 2, 3, 4]);
        // Above a quarter of the cache.
        cache.put(&file, 5, part(30_000));
        assert_eq!(held(&cache), [0, 2, 3, 4]);
        // The same place again counts once.
        cache.put(&file, 4, part(10));
        assert_eq!(held(&cache), [0, 2, 3, 4]);
        drop(cache);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn a_full_pool_makes_new_parts_replace_old_ones() {
        let pool = pool(1 << 20);
        let cache = Cache::new(Arc::<TreePool>::clone(&pool), 100 << 20);
        let file: Arc<str> = Arc::from("f");
        for at in 0..100 {
            cache.put(&file, at, part(100_000));
        }
        let kept = held(&cache);
        assert!((5..=10).contains(&kept.len()), "{kept:?}");
        assert_eq!(kept.last(), Some(&99));
        assert!(pool.reserved() <= 1 << 20);

        // Parts of a new file do not.
        assert!(!cache.offer(&file, 100, part(100_000)));
        assert_eq!(held(&cache), kept);
        cache.clear();
        assert!(cache.offer(&file, 100, part(100_000)));
        assert_eq!(held(&cache), [100]);
    }
}
