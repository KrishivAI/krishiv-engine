// SPDX-License-Identifier: Apache-2.0
//! [`MetadataPins`]: the footers a table was opened with, kept for its scan.
//!
//! Opening a table reads every file's footer; its scan needs them again. When
//! they outgrow the metadata cache (many small files), the cache evicts the
//! first ones before the scan starts, and each would be read twice. A pinned
//! entry that is evicted stays reachable through the cache's held references
//! (`cache.rs`, "Held entries"), so the scan finds it there.
//!
//! Pins are best effort. Their bytes are reserved from the runtime's memory
//! root, as a consumer outside any query (it is never asked to spill and never
//! aborted), and all pins together take at most an eighth of its limit
//! (without a root, or with one that has no limit, they are not bounded).
//! What does not fit is not pinned: it is read again, as without pins.
//!
//! Pins should live as long as the scans that read through them, not as long
//! as the table: whoever keeps opened tables after planning lets go of theirs.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use krishiv_memory::{ConsumerHandle, MemoryPool, Reservation};

use super::{IoContext, IoScheduler};
use crate::format::FileMetadata;

/// The part of the memory root's limit all pins together may take (1/8).
const PIN_SHARE: usize = 8;

/// Metadata kept alive for a scan (see the module docs).
pub struct MetadataPins {
    metas: Vec<Arc<dyn FileMetadata>>,
    bytes: u64,
    /// `None` without a memory root: then the pins are not accounted.
    root: Option<Arc<dyn MemoryPool>>,
    /// The pins' reservation from `root`, made by the first pin.
    reservation: Option<Reservation>,
    /// The most bytes all pins of the scheduler may hold.
    budget: u64,
    sched: Arc<IoScheduler>,
}

impl std::fmt::Debug for MetadataPins {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetadataPins")
            .field("entries", &self.metas.len())
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl IoScheduler {
    /// Bytes of metadata pinned for scans now, of every query ([`MetadataPins`]).
    #[must_use]
    pub fn pinned_metadata_bytes(&self) -> u64 {
        self.pinned.load(Ordering::Relaxed)
    }
}

impl IoContext {
    /// An empty set of pins on this context's metadata cache.
    #[must_use]
    pub fn metadata_pins(&self) -> MetadataPins {
        let sched = Arc::clone(self.scheduler());
        let root = self.runtime_memory();
        let budget = if sched.cache().stats().limit == 0 {
            // A disabled cache holds nothing, so a pin would serve nobody.
            0
        } else {
            root.and_then(|p| p.limit())
                .map_or(u64::MAX, |l| (l / PIN_SHARE) as u64)
        };
        MetadataPins {
            metas: Vec::new(),
            bytes: 0,
            root: root.cloned(),
            reservation: None,
            budget,
            sched,
        }
    }
}

impl MetadataPins {
    /// Keeps `meta` if the budget and the memory root allow it; whether it did.
    pub fn pin(&mut self, meta: &Arc<dyn FileMetadata>) -> bool {
        if !meta.cacheable() {
            // The cache never held it, so no scan could find it there.
            return false;
        }
        let heap = meta.heap_size();
        let bytes = heap as u64;
        let total = &self.sched.pinned;
        let fits = |held: u64| held.checked_add(bytes).filter(|n| *n <= self.budget);
        if total
            .try_update(Ordering::Relaxed, Ordering::Relaxed, fits)
            .is_err()
        {
            return false;
        }
        if let Some(root) = &self.root {
            let reservation = self.reservation.get_or_insert_with(|| {
                ConsumerHandle::register(Arc::clone(root), "file-table-footers", None).reservation()
            });
            if reservation.try_grow(heap).is_err() {
                total.fetch_sub(bytes, Ordering::Relaxed);
                return false;
            }
        }
        self.bytes += bytes;
        self.metas.push(Arc::clone(meta));
        true
    }

    /// Entries pinned.
    #[must_use]
    pub fn len(&self) -> usize {
        self.metas.len()
    }

    /// Whether nothing is pinned.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.metas.is_empty()
    }

    /// Bytes pinned (by [`FileMetadata::heap_size`]).
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for MetadataPins {
    fn drop(&mut self) {
        if self.metas.is_empty() {
            return;
        }
        self.metas = Vec::new();
        self.sched.pinned.fetch_sub(self.bytes, Ordering::Relaxed);
        self.sched.cache().sweep_held();
    }
}

/// Bytes pinned through one scheduler.
pub(super) type PinnedBytes = AtomicU64;

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use arrow_schema::{Schema, SchemaRef};
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    use object_store::path::Path;

    use crate::format::{FileMetadata, MetadataNeeds};
    use crate::io::{CacheKey, FileRef, IoConfig, IoScheduler, StoreId, VersionToken};
    use crate::stats::{FileStatistics, Precision};

    #[derive(Debug)]
    struct Meta(usize);

    impl FileMetadata for Meta {
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::empty())
        }
        fn statistics(&self) -> FileStatistics {
            FileStatistics::with_rows(Precision::Absent)
        }
        fn heap_size(&self) -> usize {
            self.0
        }
    }

    fn meta(bytes: usize) -> Arc<dyn FileMetadata> {
        Arc::new(Meta(bytes))
    }

    fn key(i: usize) -> CacheKey {
        let file = FileRef {
            store: StoreId::new("s"),
            path: Path::from(format!("f{i}")),
            size: 1,
            version: VersionToken::Immutable,
            modified_micros: None,
        };
        CacheKey::new("m", &file, None)
    }

    fn sched(cache: u64, root: Option<usize>) -> (Arc<IoScheduler>, Option<Arc<dyn MemoryPool>>) {
        let sched = IoScheduler::new(IoConfig {
            metadata_cache_bytes: cache,
            ..IoConfig::default()
        });
        let root = root.map(|limit| {
            let p: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
                limit: Some(limit),
                ..MemoryConfig::default()
            });
            sched.attach_memory(&p);
            p
        });
        (sched, root)
    }

    /// Evicted entries are served while pinned and gone once the pins are; an invalidation drops
    /// them even while pinned; entries nobody holds are not kept.
    #[test]
    fn evicted_entries_are_served_while_pinned() {
        const N: usize = 500;
        let none = MetadataNeeds::default();
        let (sched, _) = sched(1_000, None);
        let mut pins = sched.context().metadata_pins();
        for i in 0..N {
            let m = meta(100);
            assert!(pins.pin(&m));
            sched.cache().insert(key(i), m);
        }
        assert_eq!((pins.len(), pins.bytes()), (N, 50_000));
        assert_eq!(sched.cache().len(), 10);
        assert!((0..N).all(|i| sched.cache().get(&key(i), none).is_ok()));
        sched
            .cache()
            .invalidate_path(&StoreId::new("s"), &Path::from("f3"));
        assert!(sched.cache().get(&key(3), none).is_err());
        drop(pins);
        assert_eq!(sched.pinned.load(Ordering::Relaxed), 0);
        let left = (0..N).filter(|i| sched.cache().get(&key(*i), none).is_ok());
        assert_eq!(left.count(), 10, "only the cached entries are left");
        // Unpinned entries are evicted for good.
        for i in N..N + 20 {
            sched.cache().insert(key(i), meta(100));
        }
        assert!(sched.cache().get(&key(N), none).is_err());
    }

    /// All pins of a scheduler share an eighth of the memory root, are charged to it, and give it
    /// back when dropped.
    #[test]
    fn pins_share_a_budget_charged_to_the_memory_root() {
        const MIB: usize = 1 << 20;
        let (sched, root) = sched(MIB as u64, Some(64 * MIB));
        let root = root.unwrap();
        let before = root.reserved();
        let mut a = sched.context().metadata_pins();
        let mut b = sched.context().metadata_pins();
        assert!(a.is_empty());
        assert!(a.pin(&meta(5 * MIB)));
        assert!(!b.pin(&meta(4 * MIB)), "over the shared 8 MiB");
        assert!(b.pin(&meta(3 * MIB)));
        assert!(root.reserved() >= before + 8 * MIB);
        drop(a);
        assert!(b.pin(&meta(4 * MIB)));
        assert!(format!("{b:?}").contains("entries: 2"));
        drop(b);
        assert_eq!(root.reserved(), before);
    }

    /// A root with no room left refuses the pin, and the shared budget is not used up by it.
    #[test]
    fn a_refused_pin_takes_nothing() {
        const MIB: usize = 1 << 20;
        let (sched, root) = sched(MIB as u64, Some(64 * MIB));
        let root = root.unwrap();
        let other = root.register("other", None);
        root.try_reserve(other, 62 * MIB).unwrap();
        let mut pins = sched.context().metadata_pins();
        assert!(!pins.pin(&meta(5 * MIB)));
        assert_eq!(sched.pinned.load(Ordering::Relaxed), 0);
        root.unregister(other);
        assert!(pins.pin(&meta(5 * MIB)));
    }

    /// A disabled cache serves nothing, so nothing is pinned for it.
    #[test]
    fn a_disabled_cache_pins_nothing() {
        let (sched, _) = sched(0, None);
        assert!(!sched.context().metadata_pins().pin(&meta(1)));
    }
}
