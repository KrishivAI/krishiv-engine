// SPDX-License-Identifier: Apache-2.0
//! The I/O layer: [`IoScheduler`] (process-wide) and [`IoContext`] (per
//! query). Every byte a format reads or writes goes through them.
//!
//! - **Reads** ([`IoContext::get_ranges`]) are coalesced
//!   ([`coalesce`]), limited to `krishiv.io.maxConcurrentRequests` in flight
//!   per store, version-checked (`if_match` on the ETag, else
//!   `if_unmodified_since` on the modification time: a file that changed
//!   since listing fails with `KRISHIV_FILE_CHANGED_DURING_READ`, never
//!   mixes versions), timed out per attempt, and retried on transient
//!   failures ([`TransientError`], I/O timeouts) with full-jitter exponential
//!   backoff that honours `Retry-After`.
//! - **Footers** take one speculative tail read ([`IoContext::get_tail`]).
//! - **Metadata** is cached ([`IoContext::read_metadata`], [`cache`]).
//! - **Writes** go through [`Upload`].
//! - **Counters** ([`IoCounters`]) are kept per query and process-wide.
//!
//! The scheduler can run requests on a dedicated I/O runtime
//! ([`IoScheduler::with_runtime`]): fetches then progress while compute
//! workers decode. Without one they run on the caller's task. Either way,
//! every future here is drop-safe: dropping it cancels the requests.

#[cfg(target_os = "linux")]
pub mod anchored_dir;
#[cfg(unix)]
pub mod beneath;
pub mod block_cache;
pub mod cache;
mod coalesce;
mod directories;
pub mod distinct_samples;
pub mod fault;
pub mod inferred;
pub mod key_facts;
pub mod latency;
pub mod local_dirs;
#[cfg(unix)]
pub mod local_listing;
mod pace;
pub mod pins;
mod query_memory;
mod read_budget;
pub mod staging;
pub mod stores;
pub mod upload;

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
use futures::future::{BoxFuture, try_join_all};
use krishiv_common::Principal;
use krishiv_common::config::{
    Config, ConfigValue, IO_CACHE_BLOCK_BYTES, IO_CACHE_DISK_BYTES, IO_CACHE_ENABLED,
    IO_CACHE_MEMORY_BYTES, IO_CACHE_PATH, IO_COALESCE_BYTES, IO_COALESCE_WASTE_BYTES,
    IO_COALESCE_WASTE_DIVISOR, IO_FOOTER_READ_BYTES, IO_MAX_CONCURRENT_REQUESTS,
    IO_MAX_REQUEST_BYTES, IO_MAX_RETRIES, IO_METADATA_CACHE_BYTES, IO_MULTIPART_PART_BYTES,
    IO_REQUEST_TIMEOUT,
};
use krishiv_common::secret::SecretString;
use krishiv_memory::{MemoryPool, Reservation};
use object_store::path::Path;
use object_store::{
    GetOptions, GetRange, ObjectMeta, ObjectStore, PutMode, PutOptions, PutPayload,
};
use tokio::sync::Semaphore;

pub use self::block_cache::{
    BlockCache, BlockCacheConfig, CacheScope, CacheStats as BlockCacheStats, CachingStore,
    ObjectSize,
};
pub use self::cache::{CacheKey, CacheStats, MetadataCache};
pub use self::coalesce::{Coalesced, Waste, coalesce, coalesce_with};
use self::directories::without_markers;
pub use self::distinct_samples::{DistinctSample, DistinctSamples, SampleKey};
pub use self::fault::{FaultStats, FaultStore, GetRecord, ScheduledRequest, TransientError};
pub use self::inferred::{InferKey, InferredSchemas, infer_schema_cached};
pub use self::key_facts::{KeyFact, KeyFactKey, KeyFacts};
pub use self::latency::{LATENCY_BUCKETS, LatencyHistogram};
use self::pace::{Direction, Pacer};
pub use self::pins::MetadataPins;
use self::query_memory::MemorySlot;
pub use self::query_memory::{HeldUntilBound, QueryIoMemory};
pub use self::read_budget::{OnExceeded, ReadBudget};
pub use self::staging::{StagingDoomed, StagingSweep};
pub use self::stores::{
    AZURE_ACCOUNT_KEY, AZURE_ACCOUNT_NAME, AZURE_ENDPOINT, AZURE_SAS, GCS_ENDPOINT, GCS_KEY,
    GCS_KEYFILE, GCS_STORAGE_ROOT_URL, ObjectScheme, OpenedStore, ParsedUrl, S3_ACCESS_KEY,
    S3_ENDPOINT, S3_ENDPOINT_REGION, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_KEY,
    S3_SESSION_TOKEN, StoreRegistry, StoreSettings, is_server_scoped_option, parse_object_url,
    query_registry, register, register_with_options,
};
pub use self::upload::Upload;
use crate::error::{
    Result, cancelled, changed, internal, not_found, read_failed, store_failed, write_failed,
};
use crate::format::{FileFormat, FileMetadata, MetadataNeeds, ReadAt};
use crate::options::{FormatOptions, NoSecrets};
pub use krishiv_store::{StoreId, StorePolicy};

/// Largest footer read a format may ask for in one tail read.
pub const MAX_TAIL_BYTES: u64 = 1024 * 1024;

/// The version of a file seen at listing; every read checks it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum VersionToken {
    /// The store's ETag (`if_match`).
    ETag(Arc<str>),
    /// Last modification, microseconds since the epoch
    /// (`if_unmodified_since`), for stores without ETags.
    Modified(i64),
    /// The file never changes (table-format data files): no check.
    Immutable,
}

impl fmt::Display for VersionToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ETag(e) => write!(f, "ETag {e}"),
            Self::Modified(us) => write!(f, "modified at {us} us"),
            Self::Immutable => f.write_str("immutable"),
        }
    }
}

/// A file as listed: identity, size and version.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FileRef {
    /// The store holding it.
    pub store: StoreId,
    /// Its path in the store.
    pub path: Path,
    /// Its size in bytes.
    pub size: u64,
    /// Its version at listing.
    pub version: VersionToken,
    /// Last modification, microseconds since the epoch, if known
    /// (`_metadata.file_modification_time`).
    pub modified_micros: Option<i64>,
}

impl FileRef {
    /// The file `meta` lists in `store`, versioned by its ETag when it has
    /// one, else its modification time.
    #[must_use]
    pub fn from_meta(store: StoreId, meta: &ObjectMeta) -> Self {
        let micros = meta.last_modified.timestamp_micros();
        Self {
            store,
            path: meta.location.clone(),
            size: meta.size,
            version: meta
                .e_tag
                .as_deref()
                .map_or(VersionToken::Modified(micros), |e| {
                    VersionToken::ETag(Arc::from(e))
                }),
            modified_micros: Some(micros),
        }
    }

    /// The path for messages: `<store>/<path>`, credentials redacted; a local
    /// file is `file:/<path>`, as Spark prints a Hadoop `Path`
    /// ([`scan_path`](crate::scan_path) gives the form a scan's error prints).
    #[must_use]
    pub fn display_path(&self) -> String {
        let store = self.store.to_string();
        if store == "file" {
            format!("file:/{}", self.path)
        } else {
            format!("{store}/{}", self.path)
        }
    }
}

/// A byte range of a file `[start, end)`: a split, or a unit's extent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ByteRange {
    /// First byte.
    pub start: u64,
    /// One past the last byte.
    pub end: u64,
}

impl ByteRange {
    /// `[start, end)`.
    #[must_use]
    pub fn new(start: u64, end: u64) -> Self {
        Self { start, end }
    }

    /// The whole file.
    #[must_use]
    pub fn whole(size: u64) -> Self {
        Self {
            start: 0,
            end: size,
        }
    }

    /// Length in bytes.
    #[must_use]
    pub fn len(&self) -> u64 {
        self.end.saturating_sub(self.start)
    }

    /// Whether the range is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether this split owns the unit spanning `unit`: the unit's midpoint
    /// lies in the split (parquet-mr's rule), so splits that tile a file
    /// own each unit exactly once.
    #[must_use]
    pub fn owns(&self, unit: &Range<u64>) -> bool {
        let mid = unit.start + (unit.end.saturating_sub(unit.start)) / 2;
        self.start <= mid && mid < self.end
    }
}

/// Resolves `secret('scope', 'key')` references (the `SecretProvider` of
/// ADR 0036 R12 implements it).
///
/// The resolver is told who asks (E12): the analyzer checks `USAGE` on the
/// secret's scope for the session's principal, and a provider that keeps
/// its own grants (a platform secret store) checks the same principal again.
/// A resolver must never answer one principal from a value fetched for
/// another without that principal's own check.
pub trait SecretResolver: Send + Sync + fmt::Debug {
    /// The secret's plaintext, for `principal`.
    ///
    /// # Errors
    /// Whatever the provider reports for an unknown or forbidden secret.
    fn resolve<'a>(
        &'a self,
        principal: &'a Principal,
        scope: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, Result<SecretString>>;
}

/// I/O settings (cluster scope).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IoConfig {
    /// Requests in flight per store.
    pub max_concurrent_requests: usize,
    /// Ranges closer than this are fetched together.
    pub coalesce_bytes: u64,
    /// Coalesced requests stay below this.
    pub max_request_bytes: u64,
    /// Gap bytes any coalesced request may read; `None`: by store
    /// ([`Waste::LOCAL`], [`Waste::REMOTE`]).
    pub coalesce_waste_bytes: Option<u64>,
    /// A coalesced request may read up to `span / this` gap bytes.
    pub coalesce_waste_divisor: u64,
    /// Default speculative footer read.
    pub footer_read_bytes: u64,
    /// Metadata cache size.
    pub metadata_cache_bytes: u64,
    /// Multipart part size.
    pub multipart_part_bytes: u64,
    /// Retries of a transient failure.
    pub max_retries: u32,
    /// Timeout of one attempt.
    pub request_timeout: Duration,
    /// First retry backoff (doubles per retry, full jitter).
    pub retry_base: Duration,
    /// Largest backoff.
    pub retry_max: Duration,
    /// Seed of the jitter (deterministic tests).
    pub seed: u64,
    /// The local block cache of remote reads (`krishiv.io.cache.*`); `None`: off.
    pub block_cache: Option<BlockCacheConfig>,
}

impl Default for IoConfig {
    fn default() -> Self {
        Self::from_config(&Config::new())
    }
}

fn size_of(c: &Config, e: &'static krishiv_common::config::ConfigEntry, default: u64) -> u64 {
    c.get(e).and_then(ConfigValue::as_size).unwrap_or(default)
}

impl IoConfig {
    /// The coalescing waste bound for reads from `store`.
    #[must_use]
    pub fn waste(&self, store: &StoreId) -> Waste {
        let default = if store.is_remote() {
            Waste::REMOTE
        } else {
            Waste::LOCAL
        };
        Waste {
            floor: self.coalesce_waste_bytes.unwrap_or(default.floor),
            divisor: self.coalesce_waste_divisor.max(1),
        }
    }

    /// The settings in `c` (defaults for unset keys).
    #[must_use]
    pub fn from_config(c: &Config) -> Self {
        let int = |e, d: i64| c.get(e).and_then(ConfigValue::as_int).unwrap_or(d);
        Self {
            max_concurrent_requests: usize::try_from(int(&IO_MAX_CONCURRENT_REQUESTS, 64))
                .unwrap_or(64)
                .max(1),
            coalesce_bytes: size_of(c, &IO_COALESCE_BYTES, 1 << 20),
            max_request_bytes: size_of(c, &IO_MAX_REQUEST_BYTES, 16 << 20).max(1),
            coalesce_waste_bytes: c
                .get(&IO_COALESCE_WASTE_BYTES)
                .and_then(ConfigValue::as_size),
            coalesce_waste_divisor: u64::try_from(int(&IO_COALESCE_WASTE_DIVISOR, 16))
                .unwrap_or(16)
                .max(1),
            footer_read_bytes: size_of(c, &IO_FOOTER_READ_BYTES, 64 << 10).clamp(8, MAX_TAIL_BYTES),
            metadata_cache_bytes: size_of(c, &IO_METADATA_CACHE_BYTES, 64 << 20),
            multipart_part_bytes: size_of(c, &IO_MULTIPART_PART_BYTES, 8 << 20),
            max_retries: u32::try_from(int(&IO_MAX_RETRIES, 5)).unwrap_or(5),
            request_timeout: c
                .get(&IO_REQUEST_TIMEOUT)
                .and_then(ConfigValue::as_duration)
                .unwrap_or(Duration::from_secs(30)),
            retry_base: Duration::from_millis(50),
            retry_max: Duration::from_secs(10),
            seed: 0x5EED,
            block_cache: c
                .get(&IO_CACHE_ENABLED)
                .and_then(ConfigValue::as_bool)
                .unwrap_or(false)
                .then(|| BlockCacheConfig {
                    dir: c
                        .get(&IO_CACHE_PATH)
                        .and_then(ConfigValue::as_str)
                        .map_or_else(
                            || {
                                std::env::temp_dir()
                                    .join(format!("krishiv-block-cache-{}", user_suffix()))
                            },
                            PathBuf::from,
                        ),
                    disk_bytes: size_of(c, &IO_CACHE_DISK_BYTES, 10 << 30),
                    memory_bytes: size_of(c, &IO_CACHE_MEMORY_BYTES, 64 << 20),
                    block_bytes: size_of(c, &IO_CACHE_BLOCK_BYTES, 1 << 20),
                }),
        }
    }
}

/// Request and byte counters (per query, and process-wide totals).
#[derive(Debug, Default)]
pub struct IoCounters {
    /// Store requests (attempts), including retries and parts.
    pub requests: AtomicU64,
    /// Bytes read.
    pub bytes_read: AtomicU64,
    /// Bytes written.
    pub bytes_written: AtomicU64,
    /// Files written to completion (a single put or a completed upload).
    pub files_written: AtomicU64,
    /// Written files whose VARIANT shredding schema was inferred from fewer
    /// rows than Spark samples, because the writer's memory reservation was
    /// refused (`variant_inference_early`).
    pub variant_inference_early: AtomicU64,
    /// Retried attempts.
    pub retries: AtomicU64,
    /// Speculative tail reads.
    pub tail_reads: AtomicU64,
    /// Metadata cache hits.
    pub cache_hits: AtomicU64,
    /// Metadata cache misses.
    pub cache_misses: AtomicU64,
    /// Multipart uploads started.
    pub uploads_started: AtomicU64,
    /// Multipart uploads completed.
    pub uploads_completed: AtomicU64,
    /// Multipart uploads aborted.
    pub uploads_aborted: AtomicU64,
    /// Latency of every read attempt (ranged `GET`s and metadata requests)
    /// to a remote store (`StoreId::is_remote`), from its lane permit to its
    /// last byte ([`latency`]).
    pub read_latency: LatencyHistogram,
}

impl IoCounters {
    /// The value of one counter.
    #[must_use]
    pub fn get(c: &AtomicU64) -> u64 {
        c.load(Ordering::Relaxed)
    }
}

struct Registered {
    store: Arc<dyn ObjectStore>,
    lane: Arc<Lane>,
}

/// What every request to one store goes through: prefix pacing, then an
/// in-flight permit.
#[derive(Debug)]
pub(crate) struct Lane {
    /// The store's in-flight request cap, shared by reads and writes.
    permits: Semaphore,
    pacer: Pacer,
    /// The store answers a listing only when all of it is known, so the
    /// wait for an object is the wait for the whole listing.
    whole_listing: bool,
}

impl Lane {
    /// Waits for the prefix of `path` to allow a request, then for an
    /// in-flight permit (held until the guard drops).
    pub(crate) async fn admit(
        &self,
        direction: Direction,
        path: &Path,
    ) -> Result<tokio::sync::SemaphorePermit<'_>> {
        self.pacer.pace(direction, path).await;
        self.permits.acquire().await.map_err(|_| cancelled())
    }
}

/// The process-wide I/O scheduler (see the module docs).
pub struct IoScheduler {
    config: IoConfig,
    stores: RwLock<HashMap<StoreId, Registered>>,
    /// The stores that can delete the upload-staging files they hide from listings.
    sweepers: RwLock<HashMap<StoreId, Arc<dyn staging::StagingSweep>>>,
    cache: MetadataCache,
    /// Bytes of metadata pinned for scans ([`pins`]).
    pinned: pins::PinnedBytes,
    /// The distinct-value samples the planner took of file columns (P2-T164 U6).
    distinct_samples: DistinctSamples,
    /// The key facts the planner counted of file tables (design P2b A5).
    key_facts: KeyFacts,
    /// The schemas formats inferred from files (see [`InferredSchemas`]).
    inferred: InferredSchemas,
    /// The local block cache of remote reads, when `krishiv.io.cache.enabled`.
    block_cache: Option<Arc<BlockCache>>,
    runtime: Option<tokio::runtime::Handle>,
    totals: IoCounters,
    jitter: AtomicU64,
    /// The HTTP clients this scheduler's cloud stores connect through: one per set of client
    /// options for the life of the runtime, so a query does not build its client and TLS roots
    /// again (see `krishiv_store::SharedHttpClients`).
    http_clients: krishiv_store::SharedHttpClients,
    /// The runtime's memory root ([`Self::attach_memory`]): what work no query owns (a
    /// detached Delta checkpoint) reserves from.
    memory: std::sync::OnceLock<Arc<dyn MemoryPool>>,
}

impl fmt::Debug for IoScheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoScheduler")
            .field("config", &self.config)
            .field("cache", &self.cache)
            .finish_non_exhaustive()
    }
}

impl IoScheduler {
    /// A scheduler whose requests run on the caller's task.
    #[must_use]
    pub fn new(config: IoConfig) -> Arc<Self> {
        Self::build(config, None, krishiv_store::SharedHttpClients::new())
    }

    /// A scheduler whose requests run on `runtime` (the I/O runtime).
    #[must_use]
    pub fn with_runtime(config: IoConfig, runtime: tokio::runtime::Handle) -> Arc<Self> {
        Self::build(
            config,
            Some(runtime),
            krishiv_store::SharedHttpClients::new(),
        )
    }

    /// A scheduler whose requests run on `runtime` and whose stores connect through
    /// `http_clients` (server mode: the egress policy's clients, design P3-T067 §5.2).
    #[must_use]
    pub fn with_runtime_and_http_clients(
        config: IoConfig,
        runtime: tokio::runtime::Handle,
        http_clients: krishiv_store::SharedHttpClients,
    ) -> Arc<Self> {
        Self::build(config, Some(runtime), http_clients)
    }

    fn build(
        config: IoConfig,
        runtime: Option<tokio::runtime::Handle>,
        http_clients: krishiv_store::SharedHttpClients,
    ) -> Arc<Self> {
        // A cache that cannot start (no directory) is off, never an error.
        let block_cache = config.block_cache.clone().and_then(|c| {
            BlockCache::new(c)
                .inspect_err(|e| tracing::warn!("the block cache is off: {e}"))
                .ok()
        });
        Arc::new(Self {
            block_cache,
            cache: MetadataCache::new(config.metadata_cache_bytes),
            pinned: pins::PinnedBytes::default(),
            distinct_samples: DistinctSamples::default(),
            key_facts: KeyFacts::default(),
            inferred: InferredSchemas::default(),
            jitter: AtomicU64::new(config.seed),
            config,
            stores: RwLock::new(HashMap::new()),
            sweepers: RwLock::new(HashMap::new()),
            runtime,
            totals: IoCounters::default(),
            http_clients,
            memory: std::sync::OnceLock::new(),
        })
    }

    /// The I/O runtime requests run on ([`Self::with_runtime`]), if any:
    /// what a library that spawns its own I/O tasks (iceberg-rust's
    /// `Runtime`) is handed, so its work stays off the compute workers.
    #[must_use]
    pub fn runtime(&self) -> Option<&tokio::runtime::Handle> {
        self.runtime.as_ref()
    }

    /// The HTTP clients stores registered on this scheduler share (see
    /// [`crate::query_registry`]).
    #[must_use]
    pub fn http_clients(&self) -> &krishiv_store::SharedHttpClients {
        &self.http_clients
    }

    /// Registers (or replaces) the store `id`, unpaced (local files,
    /// memory).
    pub fn register_store(&self, id: StoreId, store: Arc<dyn ObjectStore>) {
        self.register_store_with(id, store, StorePolicy::UNPACED);
    }

    /// Registers (or replaces) the store `id` with a pacing `policy`
    /// (one [`StorePolicy`] per cloud scheme).
    pub fn register_store_with(
        &self,
        id: StoreId,
        store: Arc<dyn ObjectStore>,
        policy: StorePolicy,
    ) {
        self.register(id, store, policy, false);
    }

    /// Registers (or replaces) the unpaced store `id`, whose listing answers
    /// all at once: no request timeout applies to it, however long it takes.
    pub fn register_whole_listing_store(&self, id: StoreId, store: Arc<dyn ObjectStore>) {
        self.register(id, store, StorePolicy::UNPACED, true);
    }

    /// Registers (or replaces) the store `id` whose credentials belong to `scope`: its blocks in
    /// the block cache are shared only with stores of the same identity and scope (E15). The
    /// other `register_*` methods use [`CacheScope::Isolated`], so nothing is shared across
    /// registrations unless the caller says so.
    pub fn register_store_scoped(
        &self,
        id: StoreId,
        store: Arc<dyn ObjectStore>,
        policy: StorePolicy,
        scope: &CacheScope,
    ) {
        self.register_in(id, store, policy, false, scope);
    }

    fn register(
        &self,
        id: StoreId,
        store: Arc<dyn ObjectStore>,
        policy: StorePolicy,
        whole_listing: bool,
    ) {
        self.register_in(id, store, policy, whole_listing, &CacheScope::Isolated);
    }

    fn register_in(
        &self,
        id: StoreId,
        store: Arc<dyn ObjectStore>,
        policy: StorePolicy,
        whole_listing: bool,
        scope: &CacheScope,
    ) {
        // Remote reads go through the block cache (local files never do).
        let store: Arc<dyn ObjectStore> = match &self.block_cache {
            Some(cache) if id.is_remote() => Arc::new(CachingStore::with_scope(
                store,
                id.redacted_key(),
                Arc::clone(cache),
                scope,
            )),
            _ => store,
        };
        let lane = Arc::new(Lane {
            permits: Semaphore::new(self.config.max_concurrent_requests),
            pacer: Pacer::new(policy),
            whole_listing,
        });
        self.stores
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id, Registered { store, lane });
    }

    /// Removes the store `id` (a write's private registration, once the
    /// write is over); requests for it fail afterwards.
    pub fn unregister_store(&self, id: &StoreId) {
        self.stores
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(id);
        self.sweepers
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(id);
    }

    fn store(&self, id: &StoreId) -> Result<(Arc<dyn ObjectStore>, Arc<Lane>)> {
        self.stores
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(id)
            .map(|r| (Arc::clone(&r.store), Arc::clone(&r.lane)))
            .ok_or_else(|| internal(format!("object store {id} is not registered")))
    }

    /// A context for one query, with its own counters and no secret
    /// resolver.
    #[must_use]
    pub fn context(self: &Arc<Self>) -> IoContext {
        IoContext {
            sched: Arc::clone(self),
            counters: Arc::new(IoCounters::default()),
            secrets: Arc::new(CachedSecrets::new(Arc::new(NoSecrets))),
            principal: Arc::new(Principal::unset()),
            memory: Arc::default(),
            read_budget: None,
        }
    }

    /// Accounts the metadata cache in a child of `pool` (see
    /// [`MetadataCache::attach_pool`]).
    /// The first pool attached is also the runtime's memory root ([`IoContext::runtime_memory`]).
    pub fn attach_memory(&self, pool: &Arc<dyn MemoryPool>) {
        // A second attach keeps the first root: the caches below follow the latest pool.
        let _ = self.memory.set(Arc::clone(pool));
        self.cache.attach_pool(pool);
        if let Some(c) = &self.block_cache {
            c.attach_pool(pool);
        }
    }

    /// What the block cache has done (`None` when it is off).
    #[must_use]
    pub fn block_cache_stats(&self) -> Option<BlockCacheStats> {
        self.block_cache.as_ref().map(|c| c.stats())
    }

    /// The metadata cache.
    #[must_use]
    pub fn cache(&self) -> &MetadataCache {
        &self.cache
    }

    /// The distinct-value samples of file columns, next to the metadata
    /// cache (P2-T164 U6).
    #[must_use]
    pub fn distinct_samples(&self) -> &DistinctSamples {
        &self.distinct_samples
    }

    /// The key facts counted of file tables, next to the distinct-value
    /// samples (design P2b A5 (d)).
    #[must_use]
    pub fn key_facts(&self) -> &KeyFacts {
        &self.key_facts
    }

    /// The schemas formats inferred from files, next to the metadata cache.
    #[must_use]
    pub fn inferred_schemas(&self) -> &InferredSchemas {
        &self.inferred
    }

    /// Process-wide counters.
    #[must_use]
    pub fn totals(&self) -> &IoCounters {
        &self.totals
    }

    /// The settings.
    #[must_use]
    pub fn config(&self) -> &IoConfig {
        &self.config
    }

    /// Full-jitter backoff before retry `attempt` (0-based), at least
    /// `retry_after`.
    fn backoff(&self, attempt: u32, retry_after: Option<Duration>) -> Duration {
        let cap = self
            .config
            .retry_base
            .saturating_mul(1 << attempt.min(16))
            .min(self.config.retry_max);
        let r = splitmix(
            self.jitter
                .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed),
        );
        let nanos = u64::try_from(cap.as_nanos()).unwrap_or(u64::MAX);
        let jittered = Duration::from_nanos(if nanos == 0 { 0 } else { r % (nanos + 1) });
        retry_after.map_or(jittered, |ra| {
            jittered.max(ra.min(Duration::from_secs(300)))
        })
    }
}

/// The `If-Unmodified-Since` limit for a file seen as modified at `micros`
/// (no ETag). The token is truncated to microseconds, so the rest of that
/// microsecond is allowed (stores keep nanoseconds). A whole-second token is
/// most likely an HTTP date (one-second resolution) of a store that keeps a
/// finer mtime, and the header is itself formatted to the second, so the limit
/// is the next second boundary. A change to the file up to about two seconds
/// after the planned mtime can therefore go unseen on a store without an
/// ETag, as with any HTTP-date validator.
fn unmodified_since_limit(micros: i64) -> Option<chrono::DateTime<chrono::Utc>> {
    let slack_ns = if micros % 1_000_000 == 0 {
        1_000_000_000
    } else {
        999
    };
    micros
        .checked_mul(1000)
        .and_then(|ns| ns.checked_add(slack_ns))
        .map(chrono::DateTime::from_timestamp_nanos)
}

fn splitmix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Why one attempt failed.
enum Attempt {
    Retry(Option<Duration>),
    Fail(krishiv_common::error::KrishivError),
}

/// Classifies a store error: transient failures are retried.
fn classify(e: &object_store::Error, file: &FileRef) -> Attempt {
    let path = file.display_path();
    match e {
        object_store::Error::NotFound { .. } => Attempt::Fail(not_found(&path)),
        object_store::Error::Precondition { .. } | object_store::Error::NotModified { .. } => {
            Attempt::Fail(changed(&path, &file.version.to_string()))
        }
        object_store::Error::Generic { .. } => match transient(e) {
            Some(retry_after) => Attempt::Retry(retry_after),
            None => Attempt::Fail(store_failed(&path, 1, &store_reason(e))),
        },
        other => Attempt::Fail(store_failed(&path, 1, &store_reason(other))),
    }
}

/// The reason of a `KRISHIV_OBJECT_STORE_REQUEST_FAILED` for `e`: its own text, then why the
/// request did not complete when that text does not say it (SK3 E2: object_store names the
/// request, "error sending request", not that the store host's DNS lookup failed or that the
/// egress policy refused it). The cause added is an egress refusal of the store client's
/// resolver, else the deepest I/O error of the source chain (an OS error, a refused connection,
/// std's "failed to lookup address information"), left out when its text holds a URL, so no
/// presigned query string reaches the error or the log.
fn store_reason(e: &object_store::Error) -> String {
    let text = e.to_string();
    let egress = krishiv_store::egress::EgressRefusal::find_in(e);
    let mut io_cause = None;
    let mut cur: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(e);
    while let Some(err) = cur {
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            io_cause = Some(io);
        }
        cur = err.source();
    }
    let cause = match (egress, io_cause) {
        (Some(r), _) => format!("the egress policy refused the store host ({r})"),
        (None, Some(io)) => io.to_string(),
        (None, None) => return text,
    };
    if cause.contains("://") {
        return text;
    }
    if text.contains(&cause) {
        text
    } else {
        format!("{text} (cause: {cause})")
    }
}

/// `Some(retry_after)` when `e` is worth retrying: a [`TransientError`] or
/// a timed-out / reset I/O error anywhere in its source chain.
fn transient(e: &object_store::Error) -> Option<Option<Duration>> {
    let object_store::Error::Generic { source, .. } = e else {
        return None;
    };
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(source.as_ref());
    while let Some(err) = cur {
        if let Some(t) = err.downcast_ref::<TransientError>() {
            return Some(t.retry_after);
        }
        if let Some(io) = err.downcast_ref::<std::io::Error>()
            && matches!(
                io.kind(),
                std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::Interrupted
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
            )
        {
            return Some(None);
        }
        cur = err.source();
    }
    None
}

impl ScheduledRequest {
    /// Request extensions carrying the marker.
    pub(crate) fn into_extensions(self) -> object_store::Extensions {
        let mut e = object_store::Extensions::new();
        e.insert(self);
        e
    }
}

/// A registered store held by its user (see [`IoContext::pin`]).
#[derive(Clone)]
pub struct PinnedStore {
    id: StoreId,
    store: Arc<dyn ObjectStore>,
    lane: Arc<Lane>,
}

impl fmt::Debug for PinnedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PinnedStore({})", self.id)
    }
}

/// The outcome of [`IoContext::put_if_absent`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PutIfAbsent {
    /// This call created the object.
    Created,
    /// The object was already there, written by someone else.
    Exists,
    /// The store rejects conditional creation (it does not implement `If-None-Match` / `PutMode::Create`).
    Unsupported,
}

/// A query's handle on the scheduler (cheap to clone).
#[derive(Clone)]
pub struct IoContext {
    sched: Arc<IoScheduler>,
    pub(crate) counters: Arc<IoCounters>,
    secrets: Arc<CachedSecrets>,
    /// Who runs the query: told to the secret resolver (E12).
    principal: Arc<Principal>,
    /// The consumer for metadata reads ([`Held`] bytes), shared by the clones of the
    /// context: the session's while a statement is planned, the query's while it runs.
    memory: Arc<MemorySlot>,
    /// The read budget (`krishiv.query.maxScanBytes`) of the one query execution this context is a
    /// fork for ([`IoContext::charging`]); `None` on a shared context, which charges nobody.
    read_budget: Option<Arc<ReadBudget>>,
}

/// Secrets resolved once per query: a later request for the same reference
/// costs no provider round trip. The plaintext stays in [`SecretString`]s
/// (zeroed on drop) and dies with the query's context.
#[derive(Debug)]
struct CachedSecrets {
    inner: Arc<dyn SecretResolver>,
    resolved: std::sync::Mutex<HashMap<(String, String, String), SecretString>>,
}

impl CachedSecrets {
    fn new(inner: Arc<dyn SecretResolver>) -> Self {
        Self {
            inner,
            resolved: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Keyed by principal too: a value resolved for one principal is never
    /// answered to another.
    fn cache_key(principal: &Principal, scope: &str, key: &str) -> (String, String, String) {
        (principal.id(), scope.to_owned(), key.to_owned())
    }

    fn cached(&self, principal: &Principal, scope: &str, key: &str) -> Option<SecretString> {
        self.resolved
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&Self::cache_key(principal, scope, key))
            .cloned()
    }
}

impl SecretResolver for CachedSecrets {
    fn resolve<'a>(
        &'a self,
        principal: &'a Principal,
        scope: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, Result<SecretString>> {
        Box::pin(async move {
            // A context nobody told who it acts for resolves nothing: fail closed.
            if principal.is_unset() {
                return Err(krishiv_common::error::KrishivInsufficientPermissions {
                    principal: "(none)".to_owned(),
                    privilege: "USAGE".to_owned(),
                    securable: format!("SECRET {scope}"),
                }
                .into());
            }
            if let Some(s) = self.cached(principal, scope, key) {
                return Ok(s);
            }
            let s = self.inner.resolve(principal, scope, key).await?;
            self.resolved
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(Self::cache_key(principal, scope, key), s.clone());
            Ok(s)
        })
    }
}

/// Bytes read for file metadata, with the memory they hold reserved from
/// the query's pool (when the context has one, [`IoContext::with_memory`]);
/// released when dropped. Data reads are reserved by the scan instead.
#[derive(Debug)]
pub struct Held<T> {
    value: T,
    _reservation: Option<Reservation>,
}

impl<T> std::ops::Deref for Held<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}

/// A speculative footer read: the offset of its first byte and the bytes.
#[derive(Debug, Clone)]
pub struct Tail {
    /// Offset of the first byte.
    pub start: u64,
    /// The bytes, up to the end of the file.
    pub bytes: Bytes,
}

impl fmt::Debug for IoContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoContext")
            .field("counters", &self.counters)
            .finish_non_exhaustive()
    }
}

impl IoContext {
    /// This context resolving secret references with `secrets` (each
    /// reference once per context).
    #[must_use]
    pub fn with_secrets(mut self, secrets: Arc<dyn SecretResolver>) -> Self {
        self.secrets = Arc::new(CachedSecrets::new(secrets));
        self
    }

    /// This context acting for `principal`, the one secret references are
    /// resolved for. A context that was never given one acts for nobody
    /// ([`Principal::unset`]) and resolves no secret.
    #[must_use]
    pub fn with_principal(mut self, principal: Arc<Principal>) -> Self {
        self.principal = principal;
        self
    }

    /// Who the query runs for.
    #[must_use]
    pub fn principal(&self) -> &Principal {
        &self.principal
    }

    /// This context reserving the bytes of metadata reads ([`Self::get_tail`],
    /// [`Self::get_ranges_held`]) from `pool` (the session's pool, or a query's). The context
    /// and its later clones share this binding; earlier clones keep theirs.
    #[must_use]
    pub fn with_memory(mut self, pool: Arc<dyn MemoryPool>) -> Self {
        self.memory = MemorySlot::over(pool);
        self
    }

    /// This context reserving metadata reads from no pool, apart from its clones.
    #[must_use]
    pub fn without_memory(mut self) -> Self {
        self.memory = Arc::default();
        self
    }

    /// Charges the metadata reads of this context and every clone sharing its binding
    /// (the file tables a planner opened with one) to `pool`, the running query's, while
    /// the returned handle lives; afterwards they go back to the [`Self::with_memory`] pool.
    /// Reservations taken before keep the pool they came from. Bindings may overlap (several
    /// executions of one analyzed frame): the newest live one is charged, and the earlier one
    /// again when it ends. Planning-time reads on the base pool use `grow`, so a wide footer
    /// can abort a running query of the same session.
    pub fn bind_query_memory(&self, pool: Arc<dyn MemoryPool>) -> QueryIoMemory {
        self.memory.bind(pool)
    }

    /// Hands `held`, the ranges a planning read kept for the query's scan, to the next query
    /// bound to this context or a clone sharing its binding ([`Self::bind_query_memory`]):
    /// it is cleared when that query ends, so a plan whose scan never takes it (optimized
    /// away) holds nothing past its statement. A run that can end before its bind guards them
    /// with [`Self::clear_held_unless_bound`].
    pub fn hold_until_query_end(&self, held: &Arc<crate::HeldReads>) {
        self.memory.hold(held);
    }

    /// Guards the ranges handed over on this context ([`Self::hold_until_query_end`]) while no
    /// query is bound: unless [`HeldUntilBound::bound`] is called, dropping the guard clears
    /// them, so a planning or an admission that fails or is cancelled leaves none. Executions
    /// of one analyzed frame share the context: one that ends early also clears what an
    /// overlapping one holds, whose scan then reads those ranges from the store.
    pub fn clear_held_unless_bound(&self) -> HeldUntilBound {
        HeldUntilBound::over(&self.memory)
    }

    /// A clone of this context whose reads from storage charge `budget` (one running query
    /// execution's `krishiv.query.maxScanBytes`) and no other: an operator of that execution reads
    /// through it, so two executions of one analyzed frame running at once are charged each for
    /// its own reads. Everything else (counters, caches, memory, secrets) is shared with this
    /// context. `None` gives a clone that charges nobody.
    #[must_use]
    pub fn charging(&self, budget: Option<&Arc<ReadBudget>>) -> IoContext {
        IoContext {
            read_budget: budget.cloned(),
            ..self.clone()
        }
    }

    /// The read budget this context's reads charge, when it is one execution's
    /// ([`Self::charging`]).
    pub(crate) fn read_budget(&self) -> Option<&Arc<ReadBudget>> {
        self.read_budget.as_ref()
    }

    /// The pool this context reserves metadata reads from now, when it has one
    /// ([`Self::with_memory`], [`Self::bind_query_memory`]).
    #[must_use]
    pub fn memory_pool(&self) -> Option<Arc<dyn MemoryPool>> {
        self.memory.current().map(|h| Arc::clone(h.pool()))
    }

    /// The runtime's memory root, when the scheduler was given one
    /// ([`IoScheduler::attach_memory`]): for reads no query owns.
    #[must_use]
    pub fn runtime_memory(&self) -> Option<&Arc<dyn MemoryPool>> {
        self.sched.memory.get()
    }

    /// An empty reservation from the context's pool, when it has one.
    pub(crate) fn reservation(&self) -> Option<Reservation> {
        self.memory.current().map(|h| h.reservation())
    }

    /// Grows (waiting for memory) or shrinks `r` to `bytes`.
    ///
    /// # Errors
    /// Memory errors.
    pub(crate) async fn resize_reservation(
        &self,
        r: &mut Option<Reservation>,
        bytes: usize,
    ) -> Result<()> {
        if let Some(r) = r {
            let have = r.size();
            if bytes > have {
                r.grow(bytes - have).await?;
            } else {
                r.shrink(have - bytes);
            }
        }
        Ok(())
    }

    async fn reserve(&self, bytes: u64) -> Result<Option<Reservation>> {
        let Some(h) = self.memory.current() else {
            return Ok(None);
        };
        let mut r = h.reservation();
        r.grow(usize::try_from(bytes).unwrap_or(usize::MAX)).await?;
        Ok(Some(r))
    }

    /// [`Self::get_ranges`] for metadata (footers, page indexes, bloom
    /// filters): the bytes are reserved (with waiting) before the request
    /// and released when the result is dropped.
    ///
    /// # Errors
    /// As [`Self::get_ranges`], and memory errors.
    pub async fn get_ranges_held(
        &self,
        file: &FileRef,
        ranges: &[Range<u64>],
    ) -> Result<Held<Vec<Bytes>>> {
        let bytes: u64 = ranges.iter().map(|r| r.end.saturating_sub(r.start)).sum();
        // The requests' whole span while they are read; once the ranges are
        // copied or sliced out of them, only the ranges' bytes stay.
        let span = self.request_bytes(file, ranges);
        let mut reservation = self.reserve(span.max(bytes)).await?;
        let value = self.get_ranges(file, ranges).await?;
        if let Some(r) = reservation.as_mut() {
            let held = usize::try_from(bytes).unwrap_or(usize::MAX);
            r.shrink(r.size().saturating_sub(held));
        }
        Ok(Held {
            value,
            _reservation: reservation,
        })
    }

    /// The query's counters.
    #[must_use]
    pub fn counters(&self) -> &IoCounters {
        &self.counters
    }

    /// The secret resolver.
    #[must_use]
    pub fn secrets(&self) -> &dyn SecretResolver {
        self.secrets.as_ref()
    }

    /// The scheduler's settings.
    #[must_use]
    pub fn config(&self) -> &IoConfig {
        &self.sched.config
    }

    /// The scheduler.
    #[must_use]
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        &self.sched
    }

    pub(crate) fn count(&self, f: impl Fn(&IoCounters) -> &AtomicU64, n: u64) {
        f(&self.counters).fetch_add(n, Ordering::Relaxed);
        f(&self.sched.totals).fetch_add(n, Ordering::Relaxed);
    }

    /// Records one read attempt's latency, for the query and the process,
    /// when `store` is remote (local files would hide the store's latency).
    fn read_latency(&self, store: &StoreId, d: std::time::Duration) {
        if !store.is_remote() {
            return;
        }
        self.counters.read_latency.record(d);
        self.sched.totals.read_latency.record(d);
    }

    /// The bytes of each of `ranges` of `file` (absolute offsets), fetched
    /// with coalesced, version-checked, retried requests.
    ///
    /// # Errors
    /// `FAILED_READ_FILE.NO_HINT` for a range beyond the file or a store
    /// failure after retries; `FAILED_READ_FILE.FILE_NOT_EXIST`;
    /// `KRISHIV_FILE_CHANGED_DURING_READ`.
    pub async fn get_ranges(&self, file: &FileRef, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        if let Some(bad) = ranges.iter().find(|r| r.end > file.size || r.start > r.end) {
            return Err(read_failed(
                &file.display_path(),
                &format!("range {bad:?} is outside the {}-byte file", file.size),
            ));
        }
        // Empty ranges need no bytes (and must never become a whole-object GET).
        let wanted: Vec<Range<u64>> = ranges.iter().filter(|r| r.start < r.end).cloned().collect();
        let Coalesced {
            requests,
            owner,
            covered,
        } = self.plan(file, &wanted);
        let fetched = try_join_all(requests.iter().map(|r| self.get_one(file, r.clone()))).await?;
        // A request that read any gap bytes: its ranges are copied out, so
        // the request's buffer (gaps included) is freed here and what the
        // caller holds afterwards is exactly its ranges. (The caller
        // reserved the whole span for the read, `Self::request_bytes`.)
        let copy: Vec<bool> = requests
            .iter()
            .zip(&covered)
            .map(|(req, &inside)| req.end - req.start > inside)
            .collect();
        let mut owner = owner.into_iter();
        ranges
            .iter()
            .map(|r| {
                if r.start == r.end {
                    return Ok(Bytes::new());
                }
                let i = owner
                    .next()
                    .ok_or_else(|| internal("range without a request"))?;
                let req = &requests[i];
                let (a, b) = (r.start - req.start, r.end - req.start);
                usize::try_from(a)
                    .ok()
                    .zip(usize::try_from(b).ok())
                    .map(|(a, b)| {
                        if copy[i] {
                            Bytes::copy_from_slice(&fetched[i][a..b])
                        } else {
                            fetched[i].slice(a..b)
                        }
                    })
                    .ok_or_else(|| internal("range offset overflows usize"))
            })
            .collect()
    }

    /// How [`Self::get_ranges`] reads `ranges` of `file`.
    fn plan(&self, file: &FileRef, ranges: &[Range<u64>]) -> Coalesced {
        let cfg = &self.sched.config;
        let wanted: Vec<Range<u64>> = ranges.iter().filter(|r| r.start < r.end).cloned().collect();
        coalesce_with(
            &wanted,
            cfg.coalesce_bytes,
            cfg.max_request_bytes,
            cfg.waste(&file.store),
        )
    }

    /// The bytes [`Self::get_ranges`] reads for `ranges` of `file`,
    /// coalescing gaps included: what to reserve while the read is in
    /// flight. Once it returns, the result holds exactly the ranges' bytes
    /// (the gap bytes are freed).
    #[must_use]
    pub fn request_bytes(&self, file: &FileRef, ranges: &[Range<u64>]) -> u64 {
        self.plan(file, ranges).span_bytes()
    }

    /// Like [`Self::get_ranges`], but owned: runs on the I/O runtime when
    /// the scheduler has one (so it progresses while the caller decodes),
    /// and is cancelled when dropped.
    pub fn fetch(
        &self,
        file: FileRef,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'static, Result<Vec<Bytes>>> {
        let ctx = self.clone();
        let fut = async move { ctx.get_ranges(&file, &ranges).await };
        match &self.sched.runtime {
            None => Box::pin(fut),
            Some(rt) => spawned(rt, fut),
        }
    }

    /// Like [`Self::fetch`], and also how long the read itself took: the
    /// time from the moment it started (on the I/O runtime at once, else
    /// when first polled) to its completion, measured inside the read so a
    /// finished read that the caller has not yet awaited does not count
    /// the time it waited. A failed read has no time.
    pub fn fetch_timed(
        &self,
        file: FileRef,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'static, Result<(Vec<Bytes>, Duration)>> {
        let ctx = self.clone();
        let fut = async move {
            let started = tokio::time::Instant::now();
            let bytes = ctx.get_ranges(&file, &ranges).await?;
            Ok((bytes, started.elapsed()))
        };
        match &self.sched.runtime {
            None => Box::pin(fut),
            Some(rt) => spawned(rt, fut),
        }
    }

    /// The last `len` bytes of `file` (at most [`MAX_TAIL_BYTES`], at least
    /// the configured `krishiv.io.footerReadBytes`, at most the file) in one
    /// request: the speculative footer read, reserved like
    /// [`Self::get_ranges_held`].
    ///
    /// # Errors
    /// As [`Self::get_ranges`], and memory errors.
    pub async fn get_tail(&self, file: &FileRef, len: u64) -> Result<Held<Tail>> {
        let len = len
            .max(self.sched.config.footer_read_bytes)
            .min(MAX_TAIL_BYTES)
            .min(file.size);
        let start = file.size - len;
        let reservation = self.reserve(len).await?;
        self.count(|c| &c.tail_reads, 1);
        let bytes = self.get_one(file, start..file.size).await?;
        Ok(Held {
            value: Tail { start, bytes },
            _reservation: reservation,
        })
    }

    async fn get_one(&self, file: &FileRef, range: Range<u64>) -> Result<Bytes> {
        if range.start >= range.end {
            return Ok(Bytes::new());
        }
        let (store, lane) = self.sched.store(&file.store)?;
        let cfg = &self.sched.config;
        let mut attempt = 0;
        loop {
            let outcome = {
                let _permit = lane.admit(Direction::Read, &file.path).await?;
                self.count(|c| &c.requests, 1);
                let started = std::time::Instant::now();
                let mut extensions = ScheduledRequest.into_extensions();
                extensions.insert(ObjectSize(file.size));
                let mut opts = GetOptions {
                    range: Some(GetRange::Bounded(range.clone())),
                    extensions,
                    ..GetOptions::default()
                };
                match &file.version {
                    VersionToken::ETag(e) => opts.if_match = Some(e.to_string()),
                    VersionToken::Modified(us) => {
                        opts.if_unmodified_since = unmodified_since_limit(*us);
                    }
                    VersionToken::Immutable => {}
                }
                let request = async {
                    let r = store.get_opts(&file.path, opts).await?;
                    let size = r.meta.size;
                    r.bytes().await.map(|b| (size, b))
                };
                let outcome = tokio::time::timeout(cfg.request_timeout, request).await;
                self.read_latency(&file.store, started.elapsed());
                outcome
            };
            let (retry_after, reason) = match outcome {
                Ok(Ok((size, bytes))) => {
                    if size != file.size {
                        return Err(changed(&file.display_path(), &file.version.to_string()));
                    }
                    if bytes.len() as u64 != range.end - range.start {
                        return Err(read_failed(&file.display_path(), "short read"));
                    }
                    self.count(|c| &c.bytes_read, bytes.len() as u64);
                    if let Some(budget) = &self.read_budget {
                        budget.charge(bytes.len() as u64);
                    }
                    return Ok(bytes);
                }
                Ok(Err(e)) => match classify(&e, file) {
                    Attempt::Fail(err) => return Err(err),
                    Attempt::Retry(ra) => (ra, store_reason(&e)),
                },
                Err(_elapsed) => (None, "the request timed out".to_owned()),
            };
            if attempt >= cfg.max_retries {
                return Err(store_failed(&file.display_path(), attempt + 1, &reason));
            }
            self.count(|c| &c.retries, 1);
            tokio::time::sleep(self.sched.backoff(attempt, retry_after)).await;
            attempt += 1;
        }
    }

    /// `file`'s metadata as read by `format`, from the cache when an entry
    /// loaded with at least `needs` exists; otherwise read (with the union
    /// of both needs) and cached. The cache key includes the fingerprint of
    /// any metadata-decoding key in `options`.
    ///
    /// # Errors
    /// What [`FileFormat::read_metadata`] reports, with the file's path.
    pub async fn read_metadata<F: FileFormat + ?Sized>(
        &self,
        format: &F,
        file: &FileRef,
        needs: MetadataNeeds,
        options: &FormatOptions,
    ) -> Result<Arc<dyn FileMetadata>> {
        let fingerprint = options
            .metadata_fingerprint(&self.principal, self.secrets())
            .await?;
        let key = CacheKey::new(format.name(), file, fingerprint);
        let cache = &self.sched.cache;
        if let Ok(m) = cache.get(&key, needs) {
            self.count(|c| &c.cache_hits, 1);
            return Ok(m);
        }
        // Single flight: wait for a read of this key in progress and take
        // its outcome, or read it ourselves while holding the slot.
        let slot = cache.load_slot(&key);
        let seen = slot.completed.load(Ordering::Acquire);
        let mut loaded = slot.loaded.lock().await;
        // Reads from here on start in the current generation; a read from
        // before an invalidation is not reused.
        let generation = cache.generation();
        let last = loaded.as_ref().filter(|l| l.generation == generation);
        match last.map(|l| (&l.outcome, l.completion)) {
            Some((Ok(m), _)) if m.needs().covers(&needs) => {
                self.count(|c| &c.cache_hits, 1);
                return Ok(Arc::clone(m));
            }
            // A read that ended while we waited failed: fail with it.
            Some((Err(e), completion)) if completion > seen => return Err(e.clone()),
            _ => {}
        }
        let previous = last.and_then(|l| l.outcome.as_ref().ok().map(|m| m.needs()));
        let needs = match cache.get(&key, needs) {
            Ok(m) => {
                self.count(|c| &c.cache_hits, 1);
                return Ok(m);
            }
            Err(stale) => stale.or(previous).map_or(needs, |s| s.union(needs)),
        };
        self.count(|c| &c.cache_misses, 1);
        let outcome = format
            .read_metadata(self, file, needs, options)
            .await
            .map_err(|e| e.into_error(&file.display_path()));
        if let Ok(meta) = &outcome {
            // Before the cache shows the entry: another scan of this execution may take it at once.
            if let Some(budget) = self
                .read_budget
                .as_ref()
                .filter(|_| meta.whole_file().is_some())
            {
                budget.read_whole(file);
            }
            cache.insert_read_in(generation, key, Arc::clone(meta));
        }
        let completion = slot.completed.fetch_add(1, Ordering::AcqRel) + 1;
        *loaded = Some(cache::Loaded {
            generation,
            completion,
            outcome: outcome.clone(),
        });
        outcome
    }

    /// `file`'s metadata as read by `format` if the cache holds an entry
    /// loaded with at least `needs`, without any read: `None` otherwise, or
    /// when a metadata key in `options` is a secret reference.
    #[must_use]
    pub fn cached_metadata<F: FileFormat + ?Sized>(
        &self,
        format: &F,
        file: &FileRef,
        needs: MetadataNeeds,
        options: &FormatOptions,
    ) -> Option<Arc<dyn FileMetadata>> {
        let key = CacheKey::new(format.name(), file, options.metadata_fingerprint_now()?);
        self.sched.cache.get(&key, needs).ok()
    }

    /// [`Self::read_metadata`] as an owned future that runs on the I/O
    /// runtime when the scheduler has one: a scan starts reading the next
    /// file's footer while it decodes the current file. The result lands in
    /// the cache (or is shared with a concurrent read of the same file), so
    /// the scan's own `read_metadata` then costs no request. Dropping the
    /// future cancels the read.
    pub fn prefetch_metadata(
        &self,
        format: Arc<dyn FileFormat>,
        file: FileRef,
        needs: MetadataNeeds,
        options: FormatOptions,
    ) -> BoxFuture<'static, Result<Arc<dyn FileMetadata>>> {
        let ctx = self.clone();
        let fut = async move {
            ctx.read_metadata(format.as_ref(), &file, needs, &options)
                .await
        };
        match &self.sched.runtime {
            None => Box::pin(fut),
            Some(rt) => spawned(rt, fut),
        }
    }

    /// A [`ReadAt`] over `file` through this context (for formats whose
    /// metadata reader is an async library).
    #[must_use]
    pub fn reader(&self, file: &FileRef) -> IoReadAt {
        IoReadAt {
            ctx: self.clone(),
            file: file.clone(),
        }
    }

    /// Starts an upload of `path` in `store`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if the store is not registered.
    pub fn upload(&self, store: &StoreId, path: Path) -> Result<Upload> {
        self.upload_pinned(&self.pin(store)?, path)
    }

    /// The registered store `id`, held: later requests through the
    /// returned handle work even after the store is unregistered (a writer
    /// that is still aborting when its write's private store is removed).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if the store is not registered.
    pub fn pin(&self, id: &StoreId) -> Result<PinnedStore> {
        let (store, lane) = self.sched.store(id)?;
        Ok(PinnedStore {
            id: id.clone(),
            store,
            lane,
        })
    }

    /// [`Self::upload`] through a pinned store.
    ///
    /// # Errors
    /// None today; the signature matches [`Self::upload`].
    pub fn upload_pinned(&self, pinned: &PinnedStore, path: Path) -> Result<Upload> {
        let display = format!("{}/{path}", pinned.id);
        Ok(Upload::new(
            self.clone(),
            pinned.id.clone(),
            Arc::clone(&pinned.store),
            Arc::clone(&pinned.lane),
            path,
            display,
        ))
    }

    async fn put(
        &self,
        store: &Arc<dyn ObjectStore>,
        lane: &Lane,
        path: &Path,
        display: &str,
        payload: PutPayload,
    ) -> Result<()> {
        let cfg = &self.sched.config;
        let len = payload.content_length() as u64;
        let mut attempt = 0;
        loop {
            let r = {
                let _permit = lane.admit(Direction::Write, path).await?;
                self.count(|c| &c.requests, 1);
                let opts = PutOptions {
                    extensions: ScheduledRequest.into_extensions(),
                    ..PutOptions::default()
                };
                tokio::time::timeout(
                    cfg.request_timeout,
                    store.put_opts(path, payload.clone(), opts),
                )
                .await
            };
            let retry_after = match r {
                Ok(Ok(_)) => {
                    self.count(|c| &c.bytes_written, len);
                    return Ok(());
                }
                Ok(Err(e)) => match transient(&e) {
                    Some(retry_after) => retry_after,
                    None => return Err(write_failed(display, &e.to_string())),
                },
                Err(_elapsed) => None,
            };
            if attempt >= cfg.max_retries {
                return Err(write_failed(display, "gave up after retries"));
            }
            self.count(|c| &c.retries, 1);
            tokio::time::sleep(self.sched.backoff(attempt, retry_after)).await;
            attempt += 1;
        }
    }

    /// Writes `bytes` as the whole object `path` in `store` (a marker file,
    /// an empty data file), retried like every request.
    ///
    /// # Errors
    /// `TASK_WRITE_FAILED` if the store refuses.
    pub async fn put_object(&self, store: &StoreId, path: &Path, bytes: Bytes) -> Result<()> {
        let (s, lane) = self.sched.store(store)?;
        let display = format!("{store}/{path}");
        self.put(&s, &lane, path, &display, PutPayload::from_bytes(bytes))
            .await
    }

    /// Creates the object `path` only if there is none (`If-None-Match: *`
    /// / `PutMode::Create`): the primitive of the commit log. A transient
    /// failure or a timed-out response is never retried blind: the object
    /// is read back, and one holding exactly `bytes` means the write
    /// landed, so it counts as created.
    ///
    /// # Errors
    /// `TASK_WRITE_FAILED` if the store refuses or after retries.
    pub async fn put_if_absent(
        &self,
        store: &StoreId,
        path: &Path,
        bytes: Bytes,
    ) -> Result<PutIfAbsent> {
        let (s, lane) = self.sched.store(store)?;
        self.create(&s, &lane, store, path, PutPayload::from_bytes(bytes))
            .await
    }

    /// Creates an immutable object, such as a table's data or metadata file: an
    /// object already at `path` is a failure and is never replaced. A store
    /// without conditional creation ([`PutIfAbsent::Unsupported`]) gets a plain
    /// put, so there the create-only guarantee does not hold.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries, or when an object
    /// with other bytes is already there.
    pub async fn create_object(&self, store: &StoreId, path: &Path, bytes: Bytes) -> Result<()> {
        let (s, lane) = self.sched.store(store)?;
        self.create_or_put(&s, &lane, store, path, PutPayload::from_bytes(bytes))
            .await
    }

    async fn create_or_put(
        &self,
        s: &Arc<dyn ObjectStore>,
        lane: &Lane,
        store: &StoreId,
        path: &Path,
        payload: PutPayload,
    ) -> Result<()> {
        let display = format!("{store}/{path}");
        match self.create(s, lane, store, path, payload.clone()).await? {
            PutIfAbsent::Created => Ok(()),
            PutIfAbsent::Exists => Err(write_failed(
                &display,
                "an object is already there and is not replaced",
            )),
            PutIfAbsent::Unsupported => self.put(s, lane, path, &display, payload).await,
        }
    }

    async fn create(
        &self,
        s: &Arc<dyn ObjectStore>,
        lane: &Lane,
        store: &StoreId,
        path: &Path,
        payload: PutPayload,
    ) -> Result<PutIfAbsent> {
        let cfg = &self.sched.config;
        let display = format!("{store}/{path}");
        let mut attempt = 0;
        let mut maybe_landed = false;
        loop {
            let r = {
                let _permit = lane.admit(Direction::Write, path).await?;
                self.count(|c| &c.requests, 1);
                let opts = PutOptions {
                    mode: PutMode::Create,
                    extensions: ScheduledRequest.into_extensions(),
                    ..PutOptions::default()
                };
                tokio::time::timeout(cfg.request_timeout, s.put_opts(path, payload.clone(), opts))
                    .await
            };
            let retry_after = match r {
                Ok(Ok(_)) => {
                    self.count(|c| &c.bytes_written, payload.content_length() as u64);
                    return Ok(PutIfAbsent::Created);
                }
                Ok(Err(
                    object_store::Error::NotImplemented { .. }
                    | object_store::Error::NotSupported { .. },
                )) => return Ok(PutIfAbsent::Unsupported),
                Ok(Err(object_store::Error::AlreadyExists { .. })) => {
                    // After an unanswered attempt the object may be ours.
                    if maybe_landed && self.holds(s, lane, store, path, &payload).await? {
                        return Ok(PutIfAbsent::Created);
                    }
                    return Ok(PutIfAbsent::Exists);
                }
                Ok(Err(e)) => match transient(&e) {
                    Some(retry_after) => {
                        maybe_landed = true;
                        retry_after
                    }
                    None => return Err(write_failed(&display, &e.to_string())),
                },
                Err(_elapsed) => {
                    maybe_landed = true;
                    None
                }
            };
            if attempt >= cfg.max_retries {
                // The last answer may be a lost one: an object holding our bytes is a success.
                if maybe_landed
                    && self
                        .holds(s, lane, store, path, &payload)
                        .await
                        .unwrap_or(false)
                {
                    return Ok(PutIfAbsent::Created);
                }
                return Err(write_failed(&display, "gave up after retries"));
            }
            self.count(|c| &c.retries, 1);
            tokio::time::sleep(self.sched.backoff(attempt, retry_after)).await;
            attempt += 1;
        }
    }

    /// Whether the object at `path` holds exactly `payload`.
    async fn holds(
        &self,
        s: &Arc<dyn ObjectStore>,
        lane: &Lane,
        store: &StoreId,
        path: &Path,
        payload: &PutPayload,
    ) -> Result<bool> {
        let found = self.read_whole(s, lane, store, path).await?;
        Ok(found.is_some_and(|b| b == Bytes::from(payload.clone())))
    }

    /// The whole object `path` of `store`, or `None` if there is none.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries.
    pub async fn get_object(&self, store: &StoreId, path: &Path) -> Result<Option<Bytes>> {
        let (s, lane) = self.sched.store(store)?;
        self.read_whole(&s, &lane, store, path).await
    }

    async fn read_whole(
        &self,
        s: &Arc<dyn ObjectStore>,
        lane: &Lane,
        store: &StoreId,
        path: &Path,
    ) -> Result<Option<Bytes>> {
        self.metadata_request(lane, store, path, || async {
            let opts = GetOptions {
                extensions: ScheduledRequest.into_extensions(),
                ..GetOptions::default()
            };
            match s.get_opts(path, opts).await {
                Ok(r) => r.bytes().await.map(Some),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(e),
            }
        })
        .await
    }

    /// Every object under the directory `prefix` of `store`, at any depth. The markers an object
    /// store keeps for directories (empty `dir/` objects) are not among them.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries.
    pub async fn list(&self, store: &StoreId, prefix: &Path) -> Result<Vec<ObjectMeta>> {
        let listed = self.list_after(store, prefix, None).await?;
        Ok(if store.is_remote() {
            without_markers(prefix, listed)
        } else {
            listed
        })
    }

    /// Every object under the directory `prefix` of `store`, at any depth,
    /// whose path sorts strictly after `offset` (UTF-8 byte order), sorted
    /// by path: object_store's `list_with_offset`, the listing a Delta log
    /// replay starts from. Stores that do not list in order are sorted here.
    /// Unlike [`Self::list`], it keeps the markers of directories: a log has none.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries.
    pub async fn list_from(
        &self,
        store: &StoreId,
        prefix: &Path,
        offset: &Path,
    ) -> Result<Vec<ObjectMeta>> {
        let mut out = self.list_after(store, prefix, Some(offset)).await?;
        // The default `list_with_offset` filters but does not sort, and
        // neither does the local file system's walk.
        out.retain(|m| m.location.as_ref() > offset.as_ref());
        out.sort_unstable_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
        Ok(out)
    }

    /// [`Self::list`], or [`Self::list_from`] when `offset` is given.
    async fn list_after(
        &self,
        store: &StoreId,
        prefix: &Path,
        offset: Option<&Path>,
    ) -> Result<Vec<ObjectMeta>> {
        let (s, lane) = self.sched.store(store)?;
        let cfg = &self.sched.config;
        let display = format!("{store}/{prefix}");
        let object_wait = if lane.whole_listing {
            Duration::MAX
        } else {
            cfg.request_timeout
        };
        let mut attempt = 0;
        loop {
            // The timeout bounds the wait for each object (and so each
            // page), not the whole listing, which may take many pages. A
            // failed listing starts again: resuming after the last object
            // would assume a lexicographic order not every store keeps.
            let (retry_after, reason) = {
                let _permit = lane.admit(Direction::Read, prefix).await?;
                self.count(|c| &c.requests, 1);
                let mut listed = match offset {
                    Some(offset) => s.list_with_offset(Some(prefix), offset),
                    None => s.list(Some(prefix)),
                };
                let mut out = Vec::new();
                loop {
                    match tokio::time::timeout(object_wait, futures::StreamExt::next(&mut listed))
                        .await
                    {
                        Ok(None) => return Ok(out),
                        Ok(Some(Ok(m))) => out.push(m),
                        Ok(Some(Err(e))) => match transient(&e) {
                            Some(ra) => break (ra, store_reason(&e)),
                            None => {
                                return Err(store_failed(&display, attempt + 1, &store_reason(&e)));
                            }
                        },
                        Err(_elapsed) => break (None, "the listing timed out".to_owned()),
                    }
                }
            };
            if attempt >= cfg.max_retries {
                return Err(store_failed(&display, attempt + 1, &reason));
            }
            self.count(|c| &c.retries, 1);
            tokio::time::sleep(self.sched.backoff(attempt, retry_after)).await;
            attempt += 1;
        }
    }

    /// The object `path` of `store`, if there is one (a directory is not
    /// an object).
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries.
    pub async fn head(&self, store: &StoreId, path: &Path) -> Result<Option<ObjectMeta>> {
        let (s, lane) = self.sched.store(store)?;
        self.metadata_request(&lane, store, path, || async {
            let opts = GetOptions {
                head: true,
                extensions: ScheduledRequest.into_extensions(),
                ..GetOptions::default()
            };
            match s.get_opts(path, opts).await {
                Ok(r) => Ok(Some(r.meta)),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(e),
            }
        })
        .await
    }

    /// A listing or `HEAD` request, admitted, counted and retried as reads
    /// are; its failures are storage failures.
    async fn metadata_request<T, F, Fut>(
        &self,
        lane: &Lane,
        store: &StoreId,
        path: &Path,
        mut request: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = object_store::Result<T>>,
    {
        let cfg = &self.sched.config;
        let display = format!("{store}/{path}");
        let mut attempt = 0;
        loop {
            let outcome = {
                let _permit = lane.admit(Direction::Read, path).await?;
                self.count(|c| &c.requests, 1);
                let started = std::time::Instant::now();
                let outcome = tokio::time::timeout(cfg.request_timeout, request()).await;
                self.read_latency(store, started.elapsed());
                outcome
            };
            let (retry_after, reason) = match outcome {
                Ok(Ok(v)) => return Ok(v),
                Ok(Err(e)) => match transient(&e) {
                    Some(ra) => (ra, store_reason(&e)),
                    None => return Err(store_failed(&display, attempt + 1, &store_reason(&e))),
                },
                Err(_elapsed) => (None, "the request timed out".to_owned()),
            };
            if attempt >= cfg.max_retries {
                return Err(store_failed(&display, attempt + 1, &reason));
            }
            self.count(|c| &c.retries, 1);
            tokio::time::sleep(self.sched.backoff(attempt, retry_after)).await;
            attempt += 1;
        }
    }

    /// Deletes `path` in `store` (a staged file of an aborted write, the
    /// replaced objects of an overwrite), retried like every request; a
    /// missing object is already deleted.
    ///
    /// # Errors
    /// `TASK_WRITE_FAILED` if the store refuses, or after retries.
    pub async fn delete(&self, store: &StoreId, path: &Path) -> Result<()> {
        self.delete_pinned(&self.pin(store)?, path).await
    }

    /// [`Self::delete`] through a pinned store.
    ///
    /// # Errors
    /// As [`Self::delete`].
    pub async fn delete_pinned(&self, pinned: &PinnedStore, path: &Path) -> Result<()> {
        let (s, lane) = (&pinned.store, &pinned.lane);
        let cfg = &self.sched.config;
        let display = format!("{}/{path}", pinned.id);
        let mut attempt = 0;
        loop {
            let r = {
                let _permit = lane.admit(Direction::Write, path).await?;
                self.count(|c| &c.requests, 1);
                tokio::time::timeout(cfg.request_timeout, async {
                    let mut deleted = s.delete_stream(Box::pin(futures::stream::once(
                        std::future::ready(Ok(path.clone())),
                    )));
                    futures::StreamExt::next(&mut deleted).await
                })
                .await
            };
            let retry_after = match r {
                Ok(None | Some(Ok(_) | Err(object_store::Error::NotFound { .. }))) => return Ok(()),
                Ok(Some(Err(e))) => match transient(&e) {
                    Some(ra) => ra,
                    None => return Err(write_failed(&display, &e.to_string())),
                },
                Err(_elapsed) => None,
            };
            if attempt >= cfg.max_retries {
                return Err(write_failed(&display, "gave up after retries"));
            }
            self.count(|c| &c.retries, 1);
            tokio::time::sleep(self.sched.backoff(attempt, retry_after)).await;
            attempt += 1;
        }
    }
}

/// A [`ReadAt`] through an [`IoContext`].
#[derive(Debug, Clone)]
pub struct IoReadAt {
    ctx: IoContext,
    file: FileRef,
}

impl ReadAt for IoReadAt {
    fn size(&self) -> u64 {
        self.file.size
    }

    fn read_at(&self, range: Range<u64>) -> BoxFuture<'_, crate::FormatResult<Bytes>> {
        Box::pin(async move {
            let mut v = self.ctx.get_ranges(&self.file, &[range]).await?;
            v.pop()
                .ok_or_else(|| crate::FormatError::Other(internal("no bytes for a range")))
        })
    }
}

/// `fut` running as a task on `rt`, cancelled when the returned future is
/// dropped.
pub(crate) fn spawned<T: Send + 'static>(
    rt: &tokio::runtime::Handle,
    fut: impl Future<Output = Result<T>> + Send + 'static,
) -> BoxFuture<'static, Result<T>> {
    let mut handle = AbortOnDrop(rt.spawn(fut));
    Box::pin(async move {
        match (&mut handle.0).await {
            Ok(r) => r,
            Err(e) if e.is_cancelled() => Err(cancelled()),
            Err(e) => Err(internal(format!("I/O task failed: {e}"))),
        }
    })
}

/// A spawned task aborted when dropped.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
mod block_cache_tests;
#[cfg(test)]
mod tests;

/// The user's id for the name of a per-user default directory (as the spill directory's):
/// the effective user id on Unix (the one files are created with), else empty.
fn user_suffix() -> String {
    #[cfg(unix)]
    {
        rustix::process::geteuid().as_raw().to_string()
    }
    #[cfg(not(unix))]
    {
        String::new()
    }
}
