// SPDX-License-Identifier: Apache-2.0
//! The `SlateDb` state backend (S0 §4, ADR 0019; SlateDB 0.18.1, WAL off).
//!
//! - **One instance per open handle**, at a new path `state/<op>/<start>-<end>/g<generation>-<uuid>` under the backend root;
//!   it holds every state name of the operator, each in its own slot. A clone into a path that already holds one returns it as it is (SlateDB `clone.rs`), so a fixed path
//!   would let a replacement task read a dead attempt's flushed, uncommitted writes.
//! - `put`/`delete`/`delete_range` buffer in the handle; `flush` writes them into the instance (memtable, then L0
//!   files). Reads go through the SlateDB snapshot taken at the last `commit_epoch`, so flushed writes stay
//!   invisible until their epoch commits. The newest [`READ_EPOCHS`] committed epochs stay readable.
//! - `commit_epoch` writes what is left, flushes the memtable and creates a SlateDB checkpoint named `e<epoch>`
//!   with `CheckpointScope::All` (which waits for the memtable to reach L0) and no expiry; it resolves once the
//!   checkpoint is stored, so every object the snapshot names is durable (S0 §5.1).
//! - `delete_range` is a scan of the range and point deletes: SlateDB 0.18.1 has no range tombstone.
//! - Restore is only `open(.., &[snapshot])`: a clone of the snapshot's checkpoint into a new instance,
//!   projected to the handle's key groups. A snapshot that does not check out is a hard error, never empty state.
//! - **Nothing relies on SlateDB's writer fencing** (design §2 item 4): a late task of an old generation writes
//!   only into its own instance, and a clone reads only files its checkpoint pins, so an old writer that keeps
//!   writing and compacting does not change a clone's reads (`slate::tests`, the clone-isolation test).
//! - A failed `flush` or `commit_epoch` (a fenced writer, a store error, a checkpoint whose outcome is unknown)
//!   breaks the handle: every later `flush` and `commit_epoch` fails. The operator reopens from the manifest.
//! - The flushed objects of an epoch that never commits stay in the old instance; the restore never reads them
//!   (it clones a checkpoint into a new instance), and the sweep of a later generation removes the instance (`retention.rs`).

mod clone_check;
mod compaction_store;
mod handle_bytes;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the sweep does not call it yet")
)]
mod needed;
mod retention;
#[cfg(feature = "test-store")]
mod simulation;
mod store;
mod verify;
mod versions;

use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ::slatedb::admin::{Admin, CloneBuilder};
use ::slatedb::config::{
    CheckpointOptions, CheckpointScope, FlushOptions, FlushType, ScanOptions, Settings,
};
use ::slatedb::db_cache::DbCache;
use ::slatedb::db_cache::moka::{MokaCache, MokaCacheOptions};
use ::slatedb::{
    CloneSourceSpec, CloseReason, CompactorBuilder, Db, DbIterator, DbSnapshot, ErrorKind,
    WriteBatch,
};
use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt as _, try_join_all};
use futures::stream::{self, BoxStream, StreamExt as _, TryStreamExt as _};
use krishiv_common::config::{Config, ConfigValue, STATE_BLOCK_CACHE_BYTES};
use krishiv_common::error::{
    CannotLoadStateStoreUncategorized, CannotLoadStateStoreUnexpectedVersion,
    CannotWriteStateStoreCannotCommit, KrishivError,
};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_types::stream::EpochId;
use object_store::ObjectStore;
use object_store::path::Path;
use uuid::Uuid;

use self::clone_check::{Source, check_clone};
use self::compaction_store::CompactionStore;
pub use self::handle_bytes::{MIN_SLATEDB_FORMAT_VERSION, SLATEDB_FORMAT_VERSION};
use self::handle_bytes::{SlateHandle, reads_format};
pub use self::store::StateStore;
use crate::backend::{
    InvalidWrite, Result, StateBackend, StateHandle, StateSlots, SweepReport, internal,
};
use crate::confined::Confined;
use crate::key::{KeyRef, in_groups};
use crate::snapshot::{Restore, StateNamespace, StateSnapshot, check_sources, overlap};
use crate::verify::{VerifyDepth, VerifyError};

/// The backend name in a [`StateSnapshot`] this backend wrote.
pub const SLATEDB_BACKEND: &str = "slatedb";

/// How many of the newest committed epochs a handle can still read at (`at` older than the newest commit).
/// A read at an older epoch fails; the operators read at the newest one.
pub const READ_EPOCHS: usize = 4;

/// `apply` flushes an instance's memtable and waits once it holds one row per this many bytes of
/// [`SlateDbOptions::max_unflushed_bytes`]. That limit counts a row's encoded bytes only, about 30 for a tombstone that
/// takes some 200 in the memtable (skip-list node, its own copy of the key), so it alone would let a `delete_range`
/// over a wide key hold several times the limit. With the row limit, rows add at most about 80% of the byte limit on
/// top of their encoded bytes.
const UNFLUSHED_BYTES_PER_ROW: u64 = 256;

/// Compactions an instance runs at once, and key ranges one compaction is split into. A compaction reads ahead
/// [`COMPACTION_FETCH_BYTES`] in each of up to 8 input runs per range, so an instance reads ahead at most
/// 2 x 2 x 8 x 1 MiB = 32 MiB; SlateDB's defaults (4 x 4 x 8 inputs x 4 requests of 2 MiB) allow 1 GiB. Its output
/// waiting to be uploaded is limited by [`CompactionStore`].
const COMPACTIONS: usize = 2;

/// Bytes of one compaction read; one request per input is outstanding.
const COMPACTION_FETCH_BYTES: usize = 1 << 20;

/// Size at which a compaction starts a new output file. A file being written keeps 8 bytes per key for its bloom
/// filter and its whole index in memory until it is closed, and each of the 2 x 2 key ranges can have one file open and
/// one closing. The size is in encoded bytes, and an eviction's tombstones have no value and share key prefixes, so a
/// 64 MiB file of them holds millions of keys: a 2 GB key's eviction held 64 MiB of key hashes (SlateDB's default is
/// 256 MiB). Under the 10 MiB at which SlateDB's writer starts a multipart upload, so a file is one `put` and never has
/// several parts in memory. The price is a longer list of files in the manifest: about 120 per GiB of state.
const COMPACTION_SST_BYTES: usize = 8 << 20;

/// Keys deleted per write batch by `delete_range`.
const DELETE_BATCH: usize = 1024;

/// Bytes of keys and values per write batch. SlateDB makes a write wait for room but then takes the whole batch,
/// so batches stay small next to [`SlateDbOptions::max_unflushed_bytes`].
const WRITE_BATCH_BYTES: usize = 1 << 20;

/// Reads in flight per `multi_get`.
const GET_CONCURRENCY: usize = 16;

/// Range scans in flight for consecutive `delete_range` calls.
const DELETE_SCAN_CONCURRENCY: usize = 16;

/// L0 files an instance may hold before writes wait for the compactor. Every commit writes at least one, so SlateDB's
/// default of 8 lets a commit every second wait for a compaction once the compactor is 8 s behind, and commits took up
/// to 9 s. 64 is a minute of such commits. The price is paid only while the compactor is behind: a read may look into
/// that many files.
const L0_MAX_SSTS: usize = 64;

/// How often the compactor looks for work, and its worker for a job. At SlateDB's default of 5 s, commits every second
/// leave five files or more before a compaction can even start. The price is more requests of the store, also from an
/// instance that does nothing.
const COMPACTOR_POLL: Duration = Duration::from_millis(500);

/// The provider named by `CANNOT_WRITE_STATE_STORE`.
const PROVIDER: &str = "krishiv.state.SlateDbBackend";

/// The size at which an instance writes its memtable out as an L0 file. Below
/// [`SlateDbOptions::max_unflushed_bytes`], as SlateDB requires.
const L0_FILE_BYTES: u64 = 4 << 20;

/// Settings of a [`SlateDbBackend`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlateDbOptions {
    /// Bytes of the block cache all instances of the backend share (`krishiv.state.blockCacheBytes`).
    pub block_cache_bytes: u64,
    /// Bytes one instance may hold that are not yet in the object store; past it, writes wait. The start of a
    /// query reserves this much per instance from the memory pool. Must be over [`Self::MIN_UNFLUSHED_BYTES`]
    /// (a smaller value counts as that).
    pub max_unflushed_bytes: u64,
}

impl SlateDbOptions {
    /// The smallest [`Self::max_unflushed_bytes`]: one memtable being written out and one filling.
    pub const MIN_UNFLUSHED_BYTES: u64 = 2 * L0_FILE_BYTES;

    /// The options `config` sets.
    #[must_use]
    pub fn from_config(config: &Config) -> Self {
        Self {
            block_cache_bytes: config
                .get(&STATE_BLOCK_CACHE_BYTES)
                .and_then(ConfigValue::as_size)
                .unwrap_or(256 << 20),
            max_unflushed_bytes: Self::MIN_UNFLUSHED_BYTES,
        }
    }
}

impl Default for SlateDbOptions {
    fn default() -> Self {
        Self::from_config(&Config::new())
    }
}

/// The directory of every instance under the backend root. The backend reaches nothing outside it.
const STATE_DIR: &str = "state";

/// A source of instance ids. Two calls must never return the same id.
type InstanceIds = Arc<dyn Fn() -> u128 + Send + Sync>;

/// The SlateDB state backend: instances under `root` in `store`, one per open handle.
#[derive(Clone)]
pub struct SlateDbBackend {
    /// Limited to [`STATE_DIR`] under `root`.
    store: Arc<dyn ObjectStore>,
    /// The same store, which knows the manifests that this process wrote.
    confined: Arc<Confined>,
    root: Path,
    cache: Arc<dyn DbCache>,
    next_cache_id: Arc<AtomicU64>,
    max_unflushed_bytes: u64,
    /// Where the unique part of an instance's path comes from.
    instance_ids: InstanceIds,
    /// Test-only changes to every instance's SlateDB settings (small L0 files, a fast compactor).
    tune: Option<fn(&mut Settings)>,
    /// Rows an instance holds before `apply` flushes ([`UNFLUSHED_BYTES_PER_ROW`]), lower in tests.
    max_unflushed_rows: usize,
    /// The clock and seed of a simulated run.
    #[cfg(feature = "test-store")]
    simulation: Option<simulation::Simulation>,
    /// What the sweep's collector passes have seen.
    passes: Arc<Mutex<retention::Passes>>,
}

impl fmt::Debug for SlateDbBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlateDbBackend")
            .field("store", &self.store)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl SlateDbBackend {
    /// A backend keeping its instances under `root` in `store`. It refuses every file outside `root/state`, also
    /// one that a state file names.
    #[must_use]
    pub fn new(store: StateStore, root: Path, options: &SlateDbOptions) -> Self {
        let cache = MokaCache::new_with_opts(MokaCacheOptions {
            max_capacity: options.block_cache_bytes,
            time_to_live: None,
            time_to_idle: None,
        });
        let max_unflushed_bytes = options
            .max_unflushed_bytes
            .max(SlateDbOptions::MIN_UNFLUSHED_BYTES);
        let confined = store.confined(root.clone().join(STATE_DIR));
        Self {
            store: Arc::clone(&confined) as Arc<dyn ObjectStore>,
            confined,
            root,
            cache: Arc::new(cache),
            next_cache_id: Arc::new(AtomicU64::new(1)),
            max_unflushed_bytes,
            instance_ids: Arc::new(|| Uuid::new_v4().as_u128()),
            tune: None,
            max_unflushed_rows: to_usize(max_unflushed_bytes / UNFLUSHED_BYTES_PER_ROW),
            #[cfg(feature = "test-store")]
            simulation: None,
            passes: Arc::default(),
        }
    }

    /// The backend with the ids of its new instances taken from `ids` instead of at random, so
    /// that a deterministic simulation gets the same paths on every run.
    ///
    /// An id must never come twice under one root, also not from another process or after a
    /// restart: an instance opened at an existing path reads that instance's writes.
    #[must_use]
    pub fn with_instance_ids(mut self, ids: impl Fn() -> u128 + Send + Sync + 'static) -> Self {
        self.instance_ids = Arc::new(ids);
        self
    }

    /// Bytes one open instance may hold that are not yet in the object store: what a query start reserves for
    /// each instance.
    #[must_use]
    pub fn max_unflushed_bytes(&self) -> u64 {
        self.max_unflushed_bytes
    }

    /// The backend with every SlateDB object on a clock that reads `start` after the Unix epoch now and moves with
    /// tokio's time, and with random numbers from `seed` (krishiv-sim). Call it inside the runtime that runs the
    /// backend.
    #[cfg(feature = "test-store")]
    #[must_use]
    pub fn with_simulation(mut self, seed: u64, start: std::time::Duration) -> Self {
        self.simulation = Some(simulation::Simulation::new(seed, start));
        self
    }

    /// The backend with `tune` applied to every instance's SlateDB settings (tests only).
    #[cfg(test)]
    pub(crate) fn with_tuning(mut self, tune: fn(&mut Settings)) -> Self {
        self.tune = Some(tune);
        self
    }

    /// A backend on the local directory `dir`, which must exist. Writes are fsynced (file and directory), so a
    /// committed epoch survives a machine crash.
    ///
    /// # Errors
    /// `CANNOT_LOAD_STATE_STORE` when `dir` cannot be used.
    pub fn local(dir: &std::path::Path, options: &SlateDbOptions) -> Result<Self> {
        Ok(Self::new(StateStore::local(dir)?, Path::default(), options))
    }

    /// The ancestry depth a SlateDB snapshot records (design D3): one more than the depth of the snapshot its
    /// instance was cloned from (0 for a new instance), capped by the number of other instances whose files it
    /// still reads (so 0 when it reads none). `None` for another backend's snapshot or
    /// a malformed handle.
    #[must_use]
    pub fn ancestry_depth(snapshot: &StateSnapshot) -> Option<u16> {
        if &*snapshot.backend != SLATEDB_BACKEND || !snapshot.checksum_ok() {
            return None;
        }
        SlateHandle::decode(&snapshot.handle).map(|h| h.depth)
    }

    fn full(&self, rel: &Path) -> Path {
        Path::from_iter(self.root.parts().chain(rel.parts()))
    }

    /// The SlateDB settings of every instance.
    fn settings(&self) -> Settings {
        let mut settings = Settings {
            wal_enabled: false,
            l0_sst_size_bytes: to_usize(L0_FILE_BYTES),
            max_unflushed_bytes: to_usize(self.max_unflushed_bytes),
            l0_max_ssts: L0_MAX_SSTS,
            l0_max_ssts_per_key: L0_MAX_SSTS,
            ..Settings::default()
        };
        if let Some(compactor) = &mut settings.compactor_options {
            compactor.max_concurrent_compactions = COMPACTIONS;
            compactor.poll_interval = COMPACTOR_POLL;
            if let Some(worker) = &mut compactor.worker {
                worker.max_concurrent_compactions = COMPACTIONS;
                worker.max_subcompactions = COMPACTIONS;
                worker.compactions_poll_interval = COMPACTOR_POLL;
                worker.max_fetch_tasks = 1;
                worker.bytes_to_fetch = COMPACTION_FETCH_BYTES;
                worker.max_sst_size = COMPACTION_SST_BYTES;
            }
        }
        if let Some(tune) = self.tune {
            tune(&mut settings);
        }
        settings
    }

    /// Opens a SlateDB writer on the instance at `rel` (crate-private so a test can open a second one).
    pub(crate) async fn open_writer(&self, rel: &Path) -> Result<Db, ::slatedb::Error> {
        let mut settings = self.settings();
        // The compactor gets a store of its own, so its options go to its builder and not into the settings.
        let compactor = settings.compactor_options.take();
        let mut builder = Db::builder(self.full(rel), Arc::clone(&self.store))
            .with_settings(settings)
            .with_db_cache(
                Arc::clone(&self.cache),
                self.next_cache_id.fetch_add(1, Ordering::Relaxed),
            );
        #[cfg(feature = "test-store")]
        if let Some(sim) = &self.simulation {
            builder = builder
                .with_system_clock(Arc::clone(&sim.clock))
                .with_seed(sim.seed);
        }
        // The instance's builder hands its clock and a seed on to the compactor's.
        if let Some(options) = compactor {
            let store = Arc::new(CompactionStore::new(Arc::clone(&self.store)));
            builder = builder.with_compactor_builder(
                CompactorBuilder::new(self.full(rel), store).with_options(options),
            );
        }
        builder.build().await
    }

    /// SlateDB's admin interface to the instance at the full path `path`.
    fn admin(&self, path: Path) -> Admin {
        let builder = Admin::builder(path, Arc::clone(&self.store));
        #[cfg(feature = "test-store")]
        let builder = match &self.simulation {
            Some(sim) => builder
                .with_system_clock(Arc::clone(&sim.clock))
                .with_seed(sim.seed),
            None => builder,
        };
        builder.build()
    }

    async fn open_handle(
        &self,
        ns: &StateNamespace,
        generation: u32,
        groups: Range<u32>,
        slots: &StateSlots,
        from: Option<Restore<'_>>,
    ) -> Result<Box<dyn StateHandle>> {
        if groups.start > groups.end || groups.end > KEY_GROUPS {
            return Err(internal(format!("invalid key-group range {groups:?}")));
        }
        slots.check(ns)?;
        let sources = from
            .map_or(&[][..], |r| r.snapshots)
            .iter()
            .map(|s| check_snapshot(ns, s))
            .collect::<Result<Vec<_>>>()?;
        let owned: Vec<_> = sources
            .iter()
            .map(|s| (s.epoch, s.groups.clone()))
            .collect();
        // The restored view is entered at the checkpoint's epoch, not at that of an idle source.
        let entered = from.map(|r| r.epoch);
        if let Some(epoch) = entered {
            check_sources(&groups, epoch, &owned)
                .map_err(|why| load_err(&format!("restore of {ns:?}"), &why))?;
        }
        let restored = entered.filter(|_| !owned.is_empty());
        let rel = Path::from_iter([
            STATE_DIR.to_owned(),
            ns.operator.to_string(),
            format!("{}-{}", groups.start, groups.end),
            format!("g{generation}-{}", Uuid::from_u128((self.instance_ids)())),
        ]);
        // One clone over every source that owns some of `groups`, each cut to its part of them.
        let mut depth = 0;
        let mut specs = Vec::with_capacity(sources.len());
        let mut cloned = Vec::with_capacity(sources.len());
        for src in &sources {
            let part = overlap(&groups, &src.groups);
            if part.is_empty() {
                continue;
            }
            depth = depth.max(src.depth.saturating_add(1));
            let src_path =
                Path::parse(&src.path).map_err(|e| load_err("snapshot instance path", &e))?;
            let src_path = self.full(&src_path);
            let mut spec = CloneSourceSpec::with_checkpoint(src_path.clone(), src.checkpoint);
            // SlateDB refuses a union of ranges that meet, so each of several is cut to its own.
            let range = (part != src.groups || sources.len() > 1).then(|| key_range(&part));
            if let Some(range) = range.clone() {
                spec = spec.with_projection_range(range);
            }
            specs.push(spec);
            cloned.push((src, src_path, range));
        }
        let mut specs = specs.into_iter();
        if let Some(first) = specs.next() {
            let epoch = restored.map_or(0, |e| e.0);
            let what = format!("restore of {ns:?} at epoch {epoch}");
            // Before the clone, so that a restore from a changed manifest writes nothing.
            let name = what.as_str();
            let kept = cloned.iter().map(|(src, path, _)| async move {
                self.kept_manifest(path, src)
                    .await
                    .map_err(|e| unreadable(name, e))
            });
            let kept = try_join_all(kept).await?;
            let clone = self
                .admin(self.full(&rel))
                .create_clone_builder_from_source(first);
            let clone = specs.fold(clone, CloneBuilder::with_source);
            #[cfg(feature = "test-store")]
            let clone = match &self.simulation {
                Some(sim) => clone
                    .with_system_clock(Arc::clone(&sim.clock))
                    .with_seed(sim.seed),
                None => clone,
            };
            clone.build().await.map_err(|e| load_err(&what, &e))?;
            let clone = self
                .read_manifest(&self.full(&rel), None)
                .await
                .map_err(|e| unreadable(&what, e))?;
            let sources: Vec<_> = cloned
                .into_iter()
                .zip(&kept)
                .map(|((_, path, part), kept)| Source { path, part, kept })
                .collect();
            check_clone(&clone, &sources).map_err(|why| {
                load_err(&what, &format!("the clone differs from its source: {why}"))
            })?;
        }
        let db = self
            .open_writer(&rel)
            .await
            .map_err(|e| load_err(&format!("open of {ns:?}"), &e))?;
        let mut snapshots = VecDeque::new();
        if let Some(epoch) = restored {
            let snap = db
                .snapshot()
                .map_err(|e| load_err(&format!("open of {ns:?}"), &e))?;
            snapshots.push_back((epoch, snap));
        }
        let path = self.full(&rel);
        let handle = SlateDbHandle {
            db,
            admin: self.admin(path.clone()),
            store: Arc::clone(&self.confined),
            path,
            rel,
            ns: ns.clone(),
            groups,
            slots: slots.clone(),
            retire: restored.is_some(),
            snapshots,
            called: entered.into_iter().collect(),
            stored: None,
            checkpoints: VecDeque::new(),
            history_complete: restored.is_none(),
            depth,
            buffer: Vec::new(),
            buffered: 0,
            unflushed: Unflushed {
                rows: 0,
                max: self.max_unflushed_rows,
                wrote: false,
            },
            invalid: None,
            broken: None,
            closed: false,
        };
        Ok(Box::new(handle))
    }
}

fn to_usize(bytes: u64) -> usize {
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

/// `depth` capped by `still_read`, the number of other instances whose files are still read (design D3).
fn capped_depth(depth: u16, still_read: usize) -> u16 {
    depth.min(u16::try_from(still_read).unwrap_or(u16::MAX))
}

/// The object that holds manifest `number` of the instance at `path`.
fn manifest_file(path: &Path, number: u64) -> Path {
    path.clone()
        .join("manifest")
        .join(format!("{number:020}.manifest"))
}

/// The key range `[start, end)` of the key groups `groups`.
fn key_range(groups: &Range<u32>) -> (std::ops::Bound<Bytes>, std::ops::Bound<Bytes>) {
    let bound =
        |g: u32| Bytes::copy_from_slice(&u16::try_from(g).unwrap_or(u16::MAX).to_be_bytes());
    (
        std::ops::Bound::Included(bound(groups.start)),
        std::ops::Bound::Excluded(bound(groups.end)),
    )
}

/// Checks `s` on its own and returns its handle.
fn check_snapshot(ns: &StateNamespace, s: &StateSnapshot) -> Result<SlateHandle> {
    let fail =
        |why: &str| -> Result<SlateHandle> { Err(load_err(&format!("restore of {ns:?}"), &why)) };
    // The checksum covers the backend and the version, so a flipped version is damage, not a
    // newer build (D5).
    if !s.checksum_ok() {
        return fail("snapshot checksum mismatch");
    }
    if &*s.backend != SLATEDB_BACKEND {
        return fail(&format!(
            "snapshot backend `{}` is not `{SLATEDB_BACKEND}`",
            s.backend
        ));
    }
    if !reads_format(s.format_version) {
        return Err(KrishivError::from(CannotLoadStateStoreUnexpectedVersion {
            version: s.format_version.to_string(),
        })
        .with_cause(internal(format!(
            "restore of {ns:?}: SlateDB snapshot format {}; this build reads \
             {MIN_SLATEDB_FORMAT_VERSION} to {SLATEDB_FORMAT_VERSION}",
            s.format_version
        ))));
    }
    if &s.namespace != ns {
        return fail(&format!("snapshot of another state, {:?}", s.namespace));
    }
    let Some(h) = SlateHandle::decode(&s.handle) else {
        return fail("malformed snapshot handle");
    };
    if h.epoch != s.epoch {
        return fail(&format!(
            "epoch {} is not the {} the handle was written at",
            s.epoch.0, h.epoch.0
        ));
    }
    if h.groups != s.groups {
        return fail(&format!(
            "key groups {:?} are not the {:?} the handle was written for",
            s.groups, h.groups
        ));
    }
    Ok(h)
}

/// `CANNOT_LOAD_STATE_STORE.UNCATEGORIZED`, caused by `what: why`.
fn load_err(what: &str, why: &dyn fmt::Display) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {})
        .with_cause(internal(format!("SlateDB state {what}: {why}")))
}

/// `CANNOT_WRITE_STATE_STORE.CANNOT_COMMIT`, caused by `what: e`; a fenced writer says so.
fn write_err(what: &str, e: &::slatedb::Error) -> KrishivError {
    let why = if e.kind() == ErrorKind::Closed(CloseReason::Fenced) {
        format!("SlateDB state {what}: fenced, a newer writer opened this instance: {e}")
    } else {
        format!("SlateDB state {what}: {e}")
    };
    commit_err(why)
}

/// `CANNOT_WRITE_STATE_STORE.CANNOT_COMMIT`, caused by `why`.
fn commit_err(why: String) -> KrishivError {
    KrishivError::from(CannotWriteStateStoreCannotCommit {
        provider_class: PROVIDER.to_owned(),
    })
    .with_cause(internal(why))
}

/// The error of a restore, `what`, whose manifests cannot be used.
fn unreadable(what: &str, e: VerifyError) -> KrishivError {
    match e {
        VerifyError::Store(e) => e,
        VerifyError::Damaged { file, cause } => {
            load_err(what, &format!("{file} is damaged: {cause}"))
        }
        VerifyError::Missing { file } => load_err(what, &format!("{file} is missing")),
    }
}

impl StateBackend for SlateDbBackend {
    fn open<'a>(
        &'a self,
        ns: &'a StateNamespace,
        generation: u32,
        groups: Range<u32>,
        slots: &'a StateSlots,
        from: Option<Restore<'a>>,
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>> {
        self.open_handle(ns, generation, groups, slots, from)
            .boxed()
    }

    fn verify<'a>(
        &'a self,
        snapshot: &'a StateSnapshot,
        depth: VerifyDepth,
    ) -> BoxFuture<'a, Result<(), VerifyError>> {
        self.verify_snapshot(snapshot, depth).boxed()
    }

    fn sweep<'a>(
        &'a self,
        generation: u32,
        retained: &'a [StateSnapshot],
    ) -> BoxFuture<'a, Result<SweepReport>> {
        self.sweep_instances(generation, retained).boxed()
    }
}

#[derive(Debug)]
enum Op {
    Put(Bytes, Bytes),
    Delete(Bytes),
    DeleteRange(Bytes, Bytes),
}

/// Rows written into an instance since its last memtable flush.
struct Unflushed {
    rows: usize,
    max: usize,
    /// Whether anything was written since the last checkpoint.
    wrote: bool,
}

impl Unflushed {
    /// Writes the `n` rows of `batch`, and flushes the memtable once it holds `max` rows. What the flush writes stays
    /// uncommitted: only a checkpoint makes an epoch readable or restorable.
    async fn write(
        &mut self,
        db: &Db,
        batch: WriteBatch,
        n: usize,
    ) -> Result<(), ::slatedb::Error> {
        self.wrote = true;
        db.write(batch).await?;
        self.rows += n;
        if self.rows >= self.max {
            flush_memtable(db).await?;
            self.rows = 0;
        }
        Ok(())
    }
}

async fn flush_memtable(db: &Db) -> Result<(), ::slatedb::Error> {
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
}

/// Range scans read the block cache and fill it; SlateDB's default does not.
fn scan_options() -> ScanOptions {
    ScanOptions::default().with_cache_blocks(true)
}

/// The point deletes of what `db` holds in `from..to`, in batches of up to [`DELETE_BATCH`] keys with their counts.
fn deletes_of(
    db: &Db,
    from: Bytes,
    to: Bytes,
) -> BoxStream<'_, Result<(WriteBatch, usize), ::slatedb::Error>> {
    stream::once(async move {
        let it = db.scan_with_options(from..to, &scan_options()).await?;
        Ok::<_, ::slatedb::Error>(stream::try_unfold(it, |mut it| async move {
            let mut deletes = WriteBatch::new();
            let mut m = 0_usize;
            while m < DELETE_BATCH {
                let Some(kv) = it.next().await? else { break };
                deletes.delete(&kv.key);
                m += 1;
            }
            Ok((m > 0).then_some(((deletes, m), it)))
        }))
    })
    .try_flatten()
    .boxed()
}

/// Deletes what `db` holds in `ranges`. The ranges are scanned at the same time: among deletes, order does not matter.
async fn delete_ranges(
    db: &Db,
    ranges: impl Iterator<Item = (Bytes, Bytes)>,
    unflushed: &mut Unflushed,
) -> Result<(), ::slatedb::Error> {
    let mut batches = stream::iter(ranges)
        .map(|(from, to)| deletes_of(db, from, to))
        .flatten_unordered(DELETE_SCAN_CONCURRENCY);
    while let Some((batch, n)) = batches.try_next().await? {
        unflushed.write(db, batch, n).await?;
    }
    Ok(())
}

/// Writes `ops` into `db` in order; a `DeleteRange` deletes what the instance holds in the range at that point,
/// flushed writes of the open epoch included. Consecutive ones run together.
async fn apply(db: &Db, ops: Vec<Op>, unflushed: &mut Unflushed) -> Result<(), ::slatedb::Error> {
    let mut batch = WriteBatch::new();
    let mut n = 0_usize;
    let mut bytes = 0_usize;
    let mut ranges = Vec::new();
    for op in ops {
        if !ranges.is_empty() && !matches!(op, Op::DeleteRange(..)) {
            delete_ranges(db, ranges.drain(..), unflushed).await?;
        }
        match op {
            Op::Put(k, v) => {
                bytes += k.len() + v.len();
                batch.put_bytes(k, v);
                n += 1;
            }
            Op::Delete(k) => {
                bytes += k.len();
                batch.delete(&k);
                n += 1;
            }
            Op::DeleteRange(from, to) => {
                if n > 0 {
                    let full = std::mem::replace(&mut batch, WriteBatch::new());
                    unflushed.write(db, full, n).await?;
                    n = 0;
                    bytes = 0;
                }
                if from < to {
                    ranges.push((from, to));
                }
            }
        }
        if bytes >= WRITE_BATCH_BYTES {
            let full = std::mem::replace(&mut batch, WriteBatch::new());
            unflushed.write(db, full, n).await?;
            n = 0;
            bytes = 0;
        }
    }
    delete_ranges(db, ranges.into_iter(), unflushed).await?;
    if n > 0 {
        unflushed.write(db, batch, n).await?;
    }
    Ok(())
}

struct SlateDbHandle {
    db: Db,
    /// The instance path, relative to the backend root.
    rel: Path,
    /// The instance path in `store`.
    path: Path,
    /// Knows the manifests that this process wrote.
    store: Arc<Confined>,
    ns: StateNamespace,
    groups: Range<u32>,
    slots: StateSlots,
    /// Whether the first flush still has the rows of the retired slots to delete. There is a range per key
    /// group and slot, so they are made as they are deleted, never buffered.
    retire: bool,
    /// The snapshots that reads at the epochs of `called` need, oldest first, each with the epoch that stored it
    /// (the restored one with the checkpoint's).
    snapshots: VecDeque<(EpochId, Arc<DbSnapshot>)>,
    /// The newest [`READ_EPOCHS`] epochs `commit_epoch` was called for, or the restored checkpoint's, oldest first.
    called: VecDeque<EpochId>,
    /// The last snapshot this handle stored: an epoch without changes reports it again.
    stored: Option<StateSnapshot>,
    /// This instance's own checkpoints not yet released, oldest first.
    checkpoints: VecDeque<(EpochId, Uuid)>,
    /// Deletes released checkpoints.
    admin: Admin,
    /// Whether every epoch this instance committed still has its snapshot (not restored, none dropped).
    history_complete: bool,
    /// The ancestry depth at open (one more than the source's; 0 for a new instance).
    depth: u16,
    buffer: Vec<Op>,
    buffered: usize,
    unflushed: Unflushed,
    invalid: Option<InvalidWrite>,
    /// Why a failed flush or commit broke the handle.
    broken: Option<String>,
    /// Whether `close` ran, so that the drop does nothing.
    closed: bool,
}

impl fmt::Debug for SlateDbHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlateDbHandle")
            .field("rel", &self.rel)
            .field("ns", &self.ns)
            .field("groups", &self.groups)
            .finish_non_exhaustive()
    }
}

impl Drop for SlateDbHandle {
    fn drop(&mut self) {
        // Stops the instance's background tasks. Nothing uncommitted needs saving: a later open restores a
        // checkpoint into a new instance.
        if self.closed {
            return;
        }
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let db = self.db.clone();
            drop(rt.spawn(async move { drop(db.close().await) }));
        }
    }
}

enum Scan {
    Start(Result<Option<Arc<DbSnapshot>>>, Bytes, Bytes),
    Iter(DbIterator),
}

impl SlateDbHandle {
    fn check_key(&mut self, key: &[u8]) {
        if self.invalid.is_none() {
            self.invalid = InvalidWrite::check(key, &self.groups, &self.slots, &self.ns);
        }
    }

    fn push(&mut self, op: Op, bytes: usize) {
        self.buffered += bytes;
        self.buffer.push(op);
    }

    fn push_range(&mut self, from: Bytes, to: Bytes) {
        let bytes = from.len() + to.len();
        self.push(Op::DeleteRange(from, to), bytes);
    }

    fn usable(&self) -> Result<()> {
        if let Some(why) = &self.invalid {
            return Err(why.to_error());
        }
        if let Some(why) = &self.broken {
            return Err(KrishivError::from(CannotWriteStateStoreCannotCommit {
                provider_class: PROVIDER.to_owned(),
            })
            .with_cause(internal(format!(
                "SlateDB state {:?} failed earlier: {why}",
                self.ns
            ))));
        }
        Ok(())
    }

    /// The snapshot of the newest epoch at or before `at`; `None` when nothing was committed by then.
    fn snapshot_at(&self, at: EpochId) -> Result<Option<Arc<DbSnapshot>>> {
        if let Some((_, s)) = self.snapshots.iter().rev().find(|(e, _)| *e <= at) {
            return Ok(Some(Arc::clone(s)));
        }
        match self.snapshots.front() {
            Some((oldest, _)) if !self.history_complete => Err(internal(format!(
                "state read of {:?} at epoch {} before the oldest readable epoch {}",
                self.ns, at.0, oldest.0
            ))),
            _ => Ok(None),
        }
    }

    /// The ancestry depth to record (design D3, r5 finding 1): the depth at open, capped by the number of other
    /// instances whose files this one's manifest still lists. The longest chain still read is never longer than
    /// the instances still read, so the cap stays an upper bound; it keeps a query whose cold state sits in one old
    /// instance at a low depth however often it restarts, and is 0 once compaction left no file of another instance.
    fn depth_now(&self) -> u16 {
        let still_read = self
            .db
            .manifest()
            .external_dbs()
            .iter()
            .filter(|e| !e.sst_ids.is_empty())
            .count();
        capped_depth(self.depth, still_read)
    }

    async fn get_all(&self, keys: &[KeyRef<'_>], at: EpochId) -> Result<Vec<Option<Bytes>>> {
        if let Some(k) = keys.iter().find(|k| !in_groups(k.0, &self.groups)) {
            return Err(internal(format!(
                "state read of key {:?} outside key groups {:?}",
                k.0, self.groups
            )));
        }
        let Some(snap) = self.snapshot_at(at)? else {
            return Ok(vec![None; keys.len()]);
        };
        let owned: Vec<Bytes> = keys.iter().map(|k| Bytes::copy_from_slice(k.0)).collect();
        stream::iter(owned)
            .map(|k| {
                let snap = Arc::clone(&snap);
                async move { snap.get(k).await }
            })
            .buffered(GET_CONCURRENCY)
            .map_err(|e| load_err(&format!("read of {:?}", self.ns), &e))
            .try_collect()
            .await
    }

    async fn flush_buffer(&mut self) -> Result<()> {
        self.usable()?;
        let ops = std::mem::take(&mut self.buffer);
        self.buffered = 0;
        let written = async {
            if self.retire {
                // `Unflushed` limits what the memtable holds. No live state writes to these slots.
                let ranges = self.slots.retired_ranges(self.groups.clone());
                delete_ranges(&self.db, ranges, &mut self.unflushed).await?;
                self.retire = false;
            }
            apply(&self.db, ops, &mut self.unflushed).await
        };
        if let Err(e) = written.await {
            let err = write_err(&format!("write of {:?}", self.ns), &e);
            self.broken = Some(e.to_string());
            return Err(err);
        }
        Ok(())
    }

    async fn commit(&mut self, epoch: EpochId) -> Result<StateSnapshot> {
        self.usable()?;
        if let Some(last) = self.called.back()
            && epoch <= *last
        {
            return Err(internal(format!(
                "state commit of epoch {} after epoch {}",
                epoch.0, last.0
            )));
        }
        self.flush_buffer().await?;
        if !self.unflushed.wrote
            && let Some(last) = self.stored.clone()
        {
            self.note_called(epoch);
            return Ok(last);
        }
        let committed = async {
            flush_memtable(&self.db).await?;
            self.unflushed.rows = 0;
            // The checkpoint's manifest lies between these two reads of the live one; a compaction
            // picked up in between could drop the last ancestor file from the second. The larger
            // depth is the safe side for `maxAncestors` (design D3).
            let depth_before = self.depth_now();
            let ck = self
                .db
                .create_checkpoint(
                    CheckpointScope::All,
                    &CheckpointOptions {
                        lifetime: None,
                        source: None,
                        name: Some(format!("e{}", epoch.0)),
                    },
                )
                .await?;
            let depth = depth_before.max(self.depth_now());
            Ok::<_, ::slatedb::Error>((ck, self.db.snapshot()?, depth))
        }
        .await;
        let (ck, snap, depth) = match committed {
            Ok(c) => c,
            Err(e) => {
                let err = write_err(&format!("commit of {:?} at epoch {}", self.ns, epoch.0), &e);
                self.broken = Some(e.to_string());
                return Err(err);
            }
        };
        // Known from the write; it is read only if the write's outcome was unclear.
        let kept = manifest_file(&self.path, ck.manifest_id);
        let note = match self.store.manifest(&kept).await {
            Ok(note) => note,
            Err(e) => {
                self.broken = Some(e.to_string());
                return Err(commit_err(format!(
                    "SlateDB state commit of {:?} at epoch {}: {e}",
                    self.ns, epoch.0
                )));
            }
        };
        self.snapshots.push_back((epoch, snap));
        self.checkpoints.push_back((epoch, ck.id));
        self.unflushed.wrote = false;
        self.note_called(epoch);
        let handle = SlateHandle {
            epoch,
            groups: self.groups.clone(),
            checkpoint: ck.id,
            manifest: ck.manifest_id,
            note,
            depth,
            path: self.rel.to_string(),
        }
        .encode()
        .ok_or_else(|| internal(format!("state instance path {} too long", self.rel)))?;
        let snapshot = StateSnapshot::new(
            self.ns.clone(),
            self.groups.clone(),
            epoch,
            SLATEDB_BACKEND,
            SLATEDB_FORMAT_VERSION,
            &handle,
        );
        self.stored = Some(snapshot.clone());
        Ok(snapshot)
    }

    /// Notes a commit at `epoch` and drops the snapshots that no read at one of the last [`READ_EPOCHS`] epochs
    /// needs. Without changes an epoch reads an older snapshot, so the epochs count, not the snapshots.
    fn note_called(&mut self, epoch: EpochId) {
        self.called.push_back(epoch);
        while self.called.len() > READ_EPOCHS {
            self.called.pop_front();
        }
        let Some(&oldest) = self.called.front() else {
            return;
        };
        while self.snapshots.get(1).is_some_and(|(e, _)| *e <= oldest) {
            self.snapshots.pop_front();
            self.history_complete = false;
        }
    }
}

impl StateHandle for SlateDbHandle {
    fn multi_get<'a>(
        &'a self,
        keys: &'a [KeyRef<'a>],
        at: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>> {
        self.get_all(keys, at).boxed()
    }

    fn scan_range<'a>(
        &'a self,
        from: KeyRef<'a>,
        to: KeyRef<'a>,
        at: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>> {
        let ns = &self.ns;
        let start = Scan::Start(
            self.snapshot_at(at),
            Bytes::copy_from_slice(from.0),
            Bytes::copy_from_slice(to.0),
        );
        stream::try_unfold(start, move |state| async move {
            let read = |e: ::slatedb::Error| load_err(&format!("scan of {ns:?}"), &e);
            let mut it = match state {
                Scan::Start(snap, from, to) => {
                    let Some(snap) = snap? else { return Ok(None) };
                    if from >= to {
                        return Ok(None);
                    }
                    snap.scan_with_options(from..to, &scan_options())
                        .await
                        .map_err(read)?
                }
                Scan::Iter(it) => it,
            };
            Ok(it
                .next()
                .await
                .map_err(read)?
                .map(|kv| ((kv.key, kv.value), Scan::Iter(it))))
        })
        .boxed()
    }

    fn put(&mut self, key: Bytes, value: Bytes) {
        self.check_key(&key);
        let bytes = key.len() + value.len();
        self.push(Op::Put(key, value), bytes);
    }

    fn delete(&mut self, key: Bytes) {
        self.check_key(&key);
        let bytes = key.len();
        self.push(Op::Delete(key), bytes);
    }

    fn delete_range(&mut self, from: KeyRef<'_>, to: KeyRef<'_>) {
        if self.invalid.is_none() {
            self.invalid =
                InvalidWrite::check_range(from.0, to.0, &self.groups, &self.slots, &self.ns);
        }
        self.push_range(Bytes::copy_from_slice(from.0), Bytes::copy_from_slice(to.0));
    }

    fn buffered_bytes(&self) -> usize {
        self.buffered
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        self.flush_buffer().boxed()
    }

    fn commit_epoch(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<StateSnapshot>> {
        self.commit(epoch).boxed()
    }

    fn release(&mut self, through: EpochId) -> BoxFuture<'_, ()> {
        async move {
            // The checkpoint of `through + 1` names the newest one at or before it.
            let kept = EpochId(through.0.saturating_add(1));
            while let Some(&(_, id)) = self.checkpoints.front()
                && self.checkpoints.get(1).is_some_and(|(e, _)| *e <= kept)
            {
                // A checkpoint already gone is a success. After a failure the rest waits for the next call.
                if self.admin.delete_checkpoint(id).await.is_err() {
                    return;
                }
                self.checkpoints.pop_front();
            }
        }
        .boxed()
    }

    fn close(mut self: Box<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            let db = self.db.clone();
            // An error leaves nothing to undo: a later open never reuses this instance. A close
            // cancelled half way leaves `closed` false, so the drop starts it again.
            drop(db.close().await);
            self.closed = true;
        })
    }
}

#[cfg(test)]
mod tests;
