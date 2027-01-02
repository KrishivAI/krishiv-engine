// SPDX-License-Identifier: Apache-2.0
//! [`EngineRuntime`]: the part of the engine one process shares (design
//! P2-E1). It owns what the configuration docs call process-wide: the
//! executor, the memory root, the spill directory, the metrics registry, the
//! format registry, the query runner and the running-query registry. A
//! [`Session`](crate::Session) is a light child of one runtime: its own
//! configuration overlay, catalog view, temporary views, variables, UDFs,
//! principal and access policy.
//!
//! `Session::builder().build()` with no runtime builds a private runtime
//! from the builder's configuration, so a session built alone behaves as it
//! always did. A host serving many sessions builds one runtime and hands it
//! to each session ([`SessionBuilder::runtime`](crate::SessionBuilder::runtime)).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock, Weak};

use krishiv_common::config::{Config, SYSTEM_QUERIES_CAPACITY, lookup};
use krishiv_common::error::{CannotModifyStaticConfig, KrishivError};
use krishiv_exec::{
    Executor, ExecutorConfig, MetricsRegistry, QueryContext, QueryRunner, Scheduler, TokioExecutor,
    WorkloadClass,
};
use krishiv_io::{FormatRegistry, IoConfig, IoScheduler, StoreId};
use krishiv_memory::{MemoryConfig, MemoryPool, SpillManager, TreePool};
use object_store::ObjectStore;

use crate::QueryId;
use crate::cancel::{self, CancelReason, Deadlines};
use crate::history::QueryHistory;
use crate::result_cache::ResultCache;
use crate::store::{InMemoryCatalogStore, Warehouse};

/// The answer of [`EngineRuntime::running_by_tag`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RunningStatements {
    /// No matched statement has work left, blocking work included.
    pub ended: bool,
    /// The ids of the matched statements that have not ended, sorted. A
    /// statement that has no id yet is not listed, and still clears `ended`.
    pub query_ids: Vec<QueryId>,
}

/// The process-wide part of the engine, shared by the sessions built on it
/// (always behind an `Arc`). It ends when the last session, the last result
/// stream and the last `Arc<EngineRuntime>` are dropped.
///
/// ```
/// use std::sync::Arc;
/// use krishiv_session::{EngineRuntime, Session};
///
/// let rt = EngineRuntime::builder().config("krishiv.memory.limit", "512m").build()?;
/// let a = Session::builder().runtime(Arc::clone(&rt)).build()?;
/// let b = a.new_session();
/// assert!(Arc::ptr_eq(a.runtime(), b.runtime()));
/// # Ok::<(), krishiv_common::error::KrishivError>(())
/// ```
pub struct EngineRuntime {
    /// The run lock of each pipeline.
    pub(crate) pipeline_runs: crate::pipelines::run::RunLocks,
    /// Sends `progress` events; before `history`, so it stops before the event sinks do.
    _sampler: Option<crate::progress::Sampler>,
    /// The configuration the runtime was built with, as given: every session
    /// of the runtime starts from it, and its runtime-owned keys are fixed.
    pairs: Vec<(String, String)>,
    /// `pairs`, validated: what the runtime's own components are built from,
    /// and the configuration a child session starts from.
    pub(crate) config: Arc<Config>,
    /// The `krishiv.extensions.*` settings: fixed at startup, never read from a session.
    pub(crate) extensions: krishiv_ext_package::Settings,
    pub(crate) executor: Arc<dyn Executor>,
    /// Where the session's queries are submitted: the in-process
    /// [`QueryRunner`] unless a test
    /// installs another [`Scheduler`] (`EngineRuntimeBuilder::scheduler`).
    /// Planning masks the optimizations its [`Scheduler::reader_features`]
    /// lacks (ADR 0040).
    pub(crate) scheduler: Arc<dyn Scheduler>,
    /// The memory root: `krishiv.memory.limit` bounds the whole process.
    pub(crate) memory_tree: Arc<TreePool>,
    /// The engine's metrics registry: one scrape per process.
    pub(crate) metrics: Arc<MetricsRegistry>,
    /// The spill directory, opened by the first query that spills.
    pub(crate) spill: Arc<Mutex<Option<SpillManager>>>,
    pub(crate) formats: Arc<FormatRegistry>,
    /// The canonical folders of `krishiv.io.local.allowedRoots`; empty when the local store is not confined.
    pub(crate) local_roots: Arc<[std::path::PathBuf]>,
    /// The worker-local index of the next query: unique across the
    /// runtime's sessions, so they share one runner.
    query_index: AtomicU64,
    /// The number of the next session built on the runtime.
    session_seq: AtomicU64,
    /// Set while the server drains (design P3-T066 §5.1): a query that reads more than
    /// `system.*` is refused with `KRISHIV_SERVER_DRAINING` before it is admitted.
    draining: AtomicBool,
    /// The `system.queries` rows of every session.
    pub(crate) history: Arc<QueryHistory>,
    /// The persisted profiles of finished queries (`krishiv.history.path`, P3-T051); `None` when unset.
    pub(crate) profile_history: Option<Arc<crate::profile_history::ProfileHistory>>,
    /// The rows of `system.query_history` and `system.usage`, kept from the event bus.
    pub(crate) records: Arc<crate::records::RecordStore>,
    /// The result cache: the process-wide one for a private runtime (sessions
    /// built alone share it, as before), a store of its own for a supplied
    /// runtime (ADR 0037 §6 holds per runtime).
    pub(crate) results: Arc<ResultCache>,
    /// The runtime's invalidation hub: a table change from any session
    /// reaches the result cache and every session's relation cache.
    pub(crate) invalidation: Arc<crate::cache::Invalidation>,
    /// The permanent catalog and the managed tables' warehouse, shared by
    /// every session of the runtime (Spark's `SharedState`).
    pub(crate) catalog_store: Arc<InMemoryCatalogStore>,
    pub(crate) warehouse: Arc<Warehouse>,
    /// The statement-timeout timer, started by the first query with a limit.
    deadlines: OnceLock<Deadlines>,
    /// The queries running now, and the closed sessions.
    live: Mutex<LiveSet>,
    /// Session defaults set while running (`set_config_defaults`): an overlay on `pairs`.
    pub(crate) admin_defaults: RwLock<Arc<BTreeMap<String, String>>>,
    /// The admission controller built from `krishiv.workload.resourceGroups.file`, shared by every
    /// session of the runtime so the group limits hold across them (`None` when the key is unset:
    /// every query is admitted at once).
    pub(crate) admission: Option<Arc<dyn crate::admission::AdmissionController>>,
    /// The same controller as `admission`, kept by its own type for `system.resource_groups`.
    pub(crate) resource_groups: Option<Arc<crate::resource_groups::ResourceGroups>>,
    /// The global temporary views, one set per principal, shared by its sessions.
    pub(crate) global_views: crate::catalog::GlobalViewSets,
    /// The sessions, live and recently ended (`system.sessions`).
    pub(crate) sessions: Arc<crate::sessions::SessionRegistry>,
    /// The streaming queries (`system.streams`).
    pub(crate) streams: Arc<crate::streams::StreamRegistry>,
    /// The push ingest calls (`system.ingest_streams`).
    pub(crate) ingest_streams: Arc<crate::ingest_streams::IngestStreams>,
    /// The session actions running now, cancellable before their query exists.
    pub(crate) actions: Arc<crate::action::Actions>,
    /// The push ingest streams by table, which share commits.
    pub(crate) pushes: Arc<crate::table_commands::push_group::PushGroups>,
    /// When the runtime last had work, and the queries waiting for admission.
    pub(crate) work: Arc<crate::work_clock::WorkClock>,
    /// The I/O scheduler: pacing, the file-metadata and block caches and
    /// the local store, one for every session (design P2-E1 R3). Stores built
    /// from a session's `fs.*` settings carry a fingerprint of them in their
    /// id, so sessions with different settings never share a store or a cache
    /// entry (`krishiv_store::StoreRegistry`).
    pub(crate) io: Arc<IoScheduler>,
    /// The egress policy fixed at startup (design P3-T067 §5): the store clients apply it, and
    /// catalog clients (HMS, REST) take their own scopes of it.
    egress: Arc<krishiv_io::egress::EgressPolicy>,
    /// The declared catalogs (design P3-T067 §2.3), shared by every session.
    pub(crate) catalogs: Arc<crate::catalog_registry::CatalogRegistry>,
    /// The declared secret scopes (`krishiv.secrets.<scope>.*`), shared by every session.
    pub(crate) secrets: Arc<crate::secrets::SecretScopes>,
    /// The connectors' streaming sources, by `readStream` format.
    #[cfg(feature = "streaming")]
    pub(crate) stream_sources: crate::stream_sources::StreamSources,
    /// The block cache of durable streaming state, one for every query of the runtime. Its memory is
    /// reserved from `memory_tree` only while a query uses it.
    #[cfg(feature = "streaming")]
    pub(crate) state_cache: Arc<krishiv_stream::recovery::StateCache>,
    /// Whether the runtime was built for one session that owns it (the
    /// default builder), or supplied by the host.
    private: bool,
    /// The Delta snapshot cache of every session of the runtime (ADR 0037; keyed by the
    /// principal too, so a session never reads a snapshot read under another's credentials).
    pub(crate) delta: Arc<crate::delta::DeltaCache>,
    /// The materialized views ([`crate::mv`]).
    #[cfg(feature = "delta")]
    pub(crate) mvs: crate::mv::Mvs,
}

/// The running queries by worker-local index, and the sessions closed
/// meanwhile (one lock: a query never registers on a closed session).
#[derive(Default)]
struct LiveSet {
    queries: HashMap<u64, Live>,
    closed: HashSet<u64>,
}

impl LiveSet {
    /// Picks the queries `pick` selects for a cancellation with `reason`: a query without a
    /// context keeps the reason for [`EngineRuntime::attach`], the others are the caller's to
    /// cancel once the lock is released (a cancel wakes the query's tasks).
    fn pick(&mut self, reason: CancelReason, pick: &impl Fn(u64, &str) -> bool) -> Picked {
        let mut out = Picked::default();
        for l in self.queries.values_mut() {
            if !pick(l.session, &l.id) {
                continue;
            }
            match l.query.as_ref() {
                None => {
                    if l.pending.is_none() {
                        l.pending = Some(reason);
                        out.pending
                            .push((l.session, QueryId::minted(l.id.to_string())));
                    }
                }
                Some(q) => {
                    if let Some(q) = q.upgrade() {
                        out.running.push((
                            q,
                            l.session,
                            Arc::clone(&l.session_id),
                            Arc::clone(&l.id),
                        ));
                    }
                }
            }
        }
        out
    }
}

/// A query running on the runtime, from its `system.queries` row on.
struct Live {
    /// The number of the session that runs it, and its id.
    session: u64,
    session_id: Arc<str>,
    /// Its id in `system.queries`.
    id: Arc<str>,
    /// Who runs it and its tags, for cancel by tag.
    tagging: crate::action::Tagging,
    /// `None` until the query's context exists ([`EngineRuntime::attach`]).
    query: Option<Weak<QueryContext>>,
    /// A cancellation that came before the context: adopted at `attach`.
    pending: Option<CancelReason>,
}

/// How a reserved query goes on ([`EngineRuntime::attach`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Attached {
    /// It runs.
    Run,
    /// It was cancelled before its context existed: it ends at once.
    Cancelled(CancelReason),
    /// Its session closed meanwhile.
    Closed,
}

impl fmt::Debug for EngineRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EngineRuntime")
            .field("config", &self.pairs.len())
            .field("private", &self.private)
            .finish_non_exhaustive()
    }
}

/// Builds an [`EngineRuntime`].
#[must_use]
pub struct EngineRuntimeBuilder {
    pairs: Vec<(String, String)>,
    executor: Option<Arc<dyn Executor>>,
    catalogs: Option<crate::catalog_registry::CatalogSetup>,
    sinks: Vec<Arc<dyn crate::events::EventSink>>,
    #[cfg(test)]
    scheduler: Option<Arc<dyn Scheduler>>,
    secret_providers: Vec<Arc<dyn crate::secrets::SecretProviderFactory>>,
    #[cfg(feature = "streaming")]
    stream_sources: Vec<Arc<dyn crate::stream_sources::StreamSourceFactory>>,
    #[cfg(feature = "delta")]
    mv_store: Option<Arc<dyn crate::mv::store::MvStore>>,
}

impl fmt::Debug for EngineRuntimeBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EngineRuntimeBuilder")
            .field("config", &self.pairs.len())
            .finish_non_exhaustive()
    }
}

/// A running query a cancel picked: its context, session number, session id and row id.
type PickedQuery = (Arc<QueryContext>, u64, Arc<str>, Arc<str>);

/// What [`LiveSet::pick`] selected.
#[derive(Default)]
struct Picked {
    /// The queries that keep the reason until their context attaches.
    pending: Vec<(u64, QueryId)>,
    /// The running queries, still to cancel.
    running: Vec<PickedQuery>,
}

impl EngineRuntimeBuilder {
    /// Sets a configuration entry. Runtime-owned keys (cluster scope, and
    /// the `krishiv.memory.*`, `krishiv.spill.*` and `krishiv.io.*` keys)
    /// configure the runtime; any other key is the starting value of every
    /// session built on it, which a session may still change.
    ///
    /// ```
    /// let rt = krishiv_session::EngineRuntime::builder()
    ///     .config("krishiv.memory.limit", "1g")
    ///     .config("spark.sql.ansi.enabled", "false")
    ///     .build()?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn config(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.pairs.push((key.into(), value.into()));
        self
    }

    /// Runs every query of the runtime on `executor` (default: a
    /// [`TokioExecutor`] of the runtime's own).
    pub fn executor(mut self, executor: Arc<dyn Executor>) -> Self {
        self.executor = Some(executor);
        self
    }

    /// Declares the runtime's catalogs (design P3-T067 §2): parsed, checked and validated when
    /// the runtime is built, then shared by every session. Without it a runtime has none (an
    /// embedded runtime; `krishiv server` always passes one, in server mode).
    pub fn catalogs(mut self, setup: crate::catalog_registry::CatalogSetup) -> Self {
        self.catalogs = Some(setup);
        self
    }

    /// Registers a provider of secret values under its own name, which a scope then declares with
    /// `krishiv.secrets.<scope>.provider` (a later one of the same name replaces it).
    pub fn secret_provider(
        mut self,
        factory: Arc<dyn crate::secrets::SecretProviderFactory>,
    ) -> Self {
        self.secret_providers.push(factory);
        self
    }

    /// The runtime.
    ///
    /// # Errors
    /// Configuration errors; `INTERNAL_ERROR` if the executor's runtimes
    /// cannot start; every startup refusal of a catalog declaration
    /// ([`Self::catalogs`]) or a secret scope (`krishiv.secrets.<scope>.*`);
    /// `KRISHIV_CONNECTOR_DUPLICATE` for a stream source whose name is taken.
    pub fn build(self) -> Result<Arc<EngineRuntime>, KrishivError> {
        EngineRuntime::new(self, false)
    }

    /// Registers a connector's streaming source ([`crate::stream_sources`]): `readStream.format`
    /// finds it under its name in every session of the runtime.
    #[cfg(feature = "streaming")]
    pub fn stream_source(
        mut self,
        factory: Arc<dyn crate::stream_sources::StreamSourceFactory>,
    ) -> Self {
        self.stream_sources.push(factory);
        self
    }

    /// Runs every query of the runtime through `scheduler` instead of the
    /// in-process runner (tests of a distributed scheduler's feature mask).
    #[cfg(test)]
    pub(crate) fn scheduler(mut self, scheduler: Arc<dyn Scheduler>) -> Self {
        self.scheduler = Some(scheduler);
        self
    }

    /// Where materialized view definitions and refresh history are kept; without one they stay
    /// in memory and end with the process.
    #[cfg(feature = "delta")]
    pub fn mv_store(mut self, store: Arc<dyn crate::mv::store::MvStore>) -> Self {
        self.mv_store = Some(store);
        self
    }

    /// Registers a consumer of the runtime's query events (P3 E9, [`crate::events`]): it gets every
    /// transition of every query of every session, on its own thread, through a bounded queue that drops
    /// (and counts) rather than slow a query.
    pub fn event_sink(mut self, sink: Arc<dyn crate::events::EventSink>) -> Self {
        self.sinks.push(sink);
        self
    }
}

impl EngineRuntime {
    /// The process memory limit in bytes, and whether the configuration set it.
    #[cfg(feature = "unstable-ir")]
    pub(crate) fn loader_memory_limit(&self) -> (Option<u64>, bool) {
        use krishiv_memory::MemoryPool as _;
        let set = self
            .pairs
            .iter()
            .any(|(key, _)| key.eq_ignore_ascii_case("krishiv.memory.limit"));
        (self.memory_tree.limit().map(|b| b as u64), set)
    }

    /// The runtime's I/O scheduler; with an enforcing egress policy its stores connect only
    /// through policy clients scoped to the admin-set store endpoints (design P3-T067 §5.2).
    fn io_scheduler(
        config: &Config,
        executor: &Arc<dyn Executor>,
        egress: &Arc<krishiv_io::egress::EgressPolicy>,
    ) -> Result<Arc<IoScheduler>, KrishivError> {
        // Checked in every build: a refused admin endpoint fails startup.
        let store_scope = crate::egress::store_scope(egress, config)?;
        let io_config = IoConfig::from_config(config);
        let handle = executor.io_handle().clone();
        if !egress.enforced() {
            return Ok(IoScheduler::with_runtime(io_config, handle));
        }
        #[cfg(feature = "cloud")]
        {
            let proxy = crate::egress::egress_proxy(config);
            if proxy.is_some() {
                tracing::info!(
                    "egress policy: policy clients send through krishiv.io.egress.proxy; the \
                     proxy decides where requests may go"
                );
            }
            let clients =
                krishiv_io::SharedHttpClients::with_egress(krishiv_io::PolicyConnector::new(
                    store_scope,
                    krishiv_io::Redirects::Checked,
                    proxy,
                ));
            Ok(IoScheduler::with_runtime_and_http_clients(
                io_config, handle, clients,
            ))
        }
        // Without `cloud` no remote store is built, so no store request leaves the process.
        #[cfg(not(feature = "cloud"))]
        {
            let _ = store_scope;
            Ok(IoScheduler::with_runtime(io_config, handle))
        }
    }

    /// The store registry of one query over `config`. The only place that lets a registry open
    /// `hdfs://`: an embedded runtime, whose one caller is the process owner. A server
    /// ([`DeclMode::Server`](crate::catalog_decl::DeclMode)) refuses it whatever its egress
    /// settings say (ADR 0080).
    pub(crate) fn query_stores(&self, config: Arc<Config>) -> krishiv_io::StoreRegistry {
        let registry = krishiv_io::query_registry(config, &self.io);
        #[cfg(feature = "hdfs")]
        if self.opens_hdfs() {
            return registry.with_local_hdfs();
        }
        registry
    }

    /// Whether this runtime's registries may open `hdfs://` (see [`Self::query_stores`]).
    #[cfg(feature = "hdfs")]
    pub(crate) fn opens_hdfs(&self) -> bool {
        self.catalogs.mode() == crate::catalog_decl::DeclMode::Embedded
    }

    /// The egress policy fixed at startup (design P3-T067 §5): catalog clients scope it to
    /// their own declared hosts.
    #[must_use]
    pub fn egress_policy(&self) -> &Arc<krishiv_io::egress::EgressPolicy> {
        &self.egress
    }

    /// A builder with the defaults.
    pub fn builder() -> EngineRuntimeBuilder {
        EngineRuntimeBuilder {
            pairs: Vec::new(),
            executor: None,
            catalogs: None,
            sinks: Vec::new(),
            #[cfg(test)]
            scheduler: None,
            secret_providers: Vec::new(),
            #[cfg(feature = "streaming")]
            stream_sources: Vec::new(),
            #[cfg(feature = "delta")]
            mv_store: None,
        }
    }

    /// The `krishiv.compute.id` the usage records of this runtime's query events carry.
    #[must_use]
    pub fn compute_id(&self) -> &str {
        self.history.events().compute_id()
    }

    /// The runtime's event bus: a server emits its audit events here ([`crate::events::EventBus::audit`]),
    /// beside the query events the runtime emits itself.
    #[must_use]
    pub fn events(&self) -> &Arc<crate::events::EventBus> {
        self.history.events()
    }

    /// Query events waiting for their sinks (`krishiv_events_queue_depth`).
    #[must_use]
    pub fn event_queue_depth(&self) -> usize {
        self.history.events().queue_depth()
    }

    /// Whether this runtime writes finished queries' profiles to a history store (`krishiv.history.path`).
    #[must_use]
    pub fn keeps_profile_history(&self) -> bool {
        self.profile_history.is_some()
    }

    /// The stored profile of a finished query, read from this runtime's history store (`krishiv.history.path`):
    /// the newest one under that id. `None` when the runtime keeps no history, or the store does not hold the
    /// query: one that is still running, one whose profile the writer has not reached yet (it writes off the
    /// query's thread), or one trimmed away. Reads files, so an async caller runs it off its executor.
    ///
    /// # Errors
    /// The store's directory cannot be read.
    pub fn stored_profile(
        &self,
        query_id: &str,
    ) -> Result<Option<crate::StoredProfile>, KrishivError> {
        match &self.profile_history {
            Some(store) => crate::profile_history::read_stored(store.dir(), query_id),
            None => Ok(None),
        }
    }

    /// The declared catalogs (design P3-T067 §2.3): readiness checks read them (T066).
    #[must_use]
    pub fn catalogs(&self) -> &Arc<crate::catalog_registry::CatalogRegistry> {
        &self.catalogs
    }

    /// The secret scopes declared with `minRole = operator`, whose `USAGE` the operator role holds
    /// ([`crate::auth::RolePolicy::with_operator_scopes`]).
    #[must_use]
    pub fn operator_secret_scopes(&self) -> Arc<std::collections::BTreeSet<String>> {
        Arc::clone(self.secrets.operator_scopes())
    }

    /// The private runtime of a session built without one.
    pub(crate) fn private(
        pairs: Vec<(String, String)>,
        executor: Option<Arc<dyn Executor>>,
    ) -> Result<Arc<Self>, KrishivError> {
        let mut builder = Self::builder();
        builder.pairs = pairs;
        builder.executor = executor;
        Self::new(builder, true)
    }

    fn new(builder: EngineRuntimeBuilder, private: bool) -> Result<Arc<Self>, KrishivError> {
        let EngineRuntimeBuilder {
            pairs,
            executor,
            catalogs,
            sinks,
            #[cfg(test)]
            scheduler,
            secret_providers,
            #[cfg(feature = "streaming")]
            stream_sources,
            #[cfg(feature = "delta")]
            mv_store,
        } = builder;
        // Diagnostics first: installs the tokio-console subscriber when the
        // feature is on and `KRISHIV_TOKIO_CONSOLE=1`, a no-op otherwise.
        krishiv_exec::maybe_init_tokio_console();
        // A server runtime's catalogs come from its `CatalogSetup` only: a declaration among its
        // configuration would be listed by `SET` and declare nothing (review 58a2 M3).
        if catalogs
            .as_ref()
            .is_some_and(|c| c.mode() == crate::catalog_decl::DeclMode::Server)
            && let Some((key, _)) = pairs
                .iter()
                .find(|(k, _)| crate::catalog_decl::is_declaration_key(k))
        {
            return Err(CannotModifyStaticConfig {
                key: format!("\"{key}\""),
            }
            .into());
        }
        // The secret scopes are not configuration: taken out here, no session lists them.
        let (scopes, pairs): (Vec<_>, Vec<_>) = pairs
            .into_iter()
            .partition(|(k, _)| crate::secrets::is_secret_declaration_key(k));
        crate::conf::check_pairs(&pairs)?;
        let (config, _) = Config::from_pairs(pairs.iter().cloned())?;
        let mut others = pairs.clone();
        others.extend(catalogs.iter().flat_map(|c| c.settings().iter().cloned()));
        let secrets = Arc::new(crate::secrets::SecretScopes::build(
            &scopes,
            &config,
            &others,
            &secret_providers,
        )?);
        let executor: Arc<dyn Executor> = match executor {
            Some(e) => e,
            None => TokioExecutor::new(&ExecutorConfig::default().with_config(&config))?,
        };
        let memory_tree = TreePool::new(&MemoryConfig::from_config(&config));
        // The egress policy (design P3-T067 §5): fixed at startup; in force when
        // `krishiv.io.egress.privateAddresses = deny` (the server's default).
        let egress = crate::egress::egress_policy(&config, |k| std::env::var(k).ok())?;
        let io = Self::io_scheduler(&config, &executor, &egress)?;
        #[cfg(feature = "streaming")]
        let stream_sources = {
            let mode = catalogs.as_ref().map_or(
                crate::catalog_decl::DeclMode::Embedded,
                crate::catalog_registry::CatalogSetup::mode,
            );
            let mut deps = crate::stream_sources::StreamSourceDeps::new(mode, Arc::clone(&egress));
            deps.proxy = crate::egress::egress_proxy(&config);
            crate::stream_sources::StreamSources::build(stream_sources, deps)?
        };
        // Startup validation of the declared catalogs (R14): a refusal stops the build.
        let catalogs = Arc::new(match catalogs {
            Some(setup) => {
                crate::catalog_registry::CatalogRegistry::build(setup, &config, &egress)?
            }
            None => crate::catalog_registry::CatalogRegistry::empty(
                crate::catalog_decl::DeclMode::Embedded,
            ),
        });
        let mode = match catalogs.mode() {
            crate::catalog_decl::DeclMode::Server => krishiv_ext_package::Mode::Server,
            crate::catalog_decl::DeclMode::Embedded => krishiv_ext_package::Mode::Embedded,
        };
        let extensions = krishiv_ext_package::Settings::from_config(&config, mode)?;
        #[cfg(feature = "streaming")]
        let state_cache = krishiv_stream::recovery::StateCache::from_config(
            &config,
            Arc::<TreePool>::clone(&memory_tree) as Arc<dyn MemoryPool>,
        );
        io.attach_memory(&(Arc::<TreePool>::clone(&memory_tree) as Arc<dyn MemoryPool>));
        let local_roots: Arc<[std::path::PathBuf]> = crate::access::allowed_roots(&config)?.into();
        // With `krishiv.io.local.allowedRoots` set (server mode), neither reads nor listings follow
        // a link out of the roots (ADR 0046 §3a): the policy checks the paths as written, the store
        // the file or directory it opens, and what a glob or directory read finds below it.
        #[cfg(unix)]
        {
            let local = if local_roots.is_empty() {
                krishiv_io::SettledLocalFileSystem::new()
            } else {
                krishiv_io::SettledLocalFileSystem::confined(local_roots.to_vec())
            };
            let local = Arc::new(local);
            io.register_whole_listing_store(
                StoreId::new(crate::session::LOCAL_STORE),
                Arc::clone(&local) as Arc<dyn ObjectStore>,
            );
            io.register_staging_sweeper(StoreId::new(crate::session::LOCAL_STORE), local);
        }
        // Off Unix the roots are still read above, so a bad one refuses startup as on Unix; the access
        // policy checks every path against them, but a listing is not confined to them (the
        // confined store walks by device and inode).
        #[cfg(not(unix))]
        {
            io.register_store(
                StoreId::new(crate::session::LOCAL_STORE),
                Arc::new(krishiv_io::LocalDirsAsMissing::new(
                    object_store::local::LocalFileSystem::new(),
                )) as Arc<dyn ObjectStore>,
            );
        }
        let metrics = Arc::new(MetricsRegistry::new());
        let capacity = config
            .get(&SYSTEM_QUERIES_CAPACITY)
            .and_then(krishiv_common::config::ConfigValue::as_int)
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(crate::history::DEFAULT_CAPACITY);
        let profile_history = match config
            .get(&krishiv_common::config::HISTORY_PATH)
            .and_then(|v| v.as_str().map(str::to_owned))
            .filter(|p| !p.is_empty())
        {
            Some(dir) => {
                let max = config
                    .get(&krishiv_common::config::HISTORY_MAX_BYTES)
                    .and_then(krishiv_common::config::ConfigValue::as_size)
                    .unwrap_or(256 << 20);
                Some(Arc::new(crate::profile_history::ProfileHistory::open(
                    std::path::Path::new(&dir),
                    max,
                    config
                        .get(&krishiv_common::config::HISTORY_LITERALS)
                        .and_then(|v| v.as_str().map(|m| m != "keep"))
                        .unwrap_or(true),
                )?))
            }
            None => None,
        };
        let events = Arc::new(Self::event_bus(&config, sinks, &catalogs)?);
        let interval = config
            .get(&krishiv_common::config::EVENTS_PROGRESS_INTERVAL)
            .and_then(krishiv_common::config::ConfigValue::as_duration)
            .filter(|d| !d.is_zero() && events.is_active());
        // After `interval`: the store alone must not start the sampler, so `system.usage` gets progress rows only
        // where a sink was configured.
        let records = Arc::new(crate::records::RecordStore::default());
        events.register(Arc::clone(&records) as Arc<dyn crate::events::EventSink>);
        let results = if private {
            Arc::clone(crate::result_cache::global())
        } else {
            Arc::new(ResultCache::default())
        };
        let invalidation = crate::cache::Invalidation::new(Arc::clone(&results));
        let delta = Arc::new(crate::delta::DeltaCache::from_config(&config));
        // A root that is no storage location fails the start, not every deploy after it.
        crate::pipelines::managed_root(&config)?;
        let resource_groups = match config
            .get(&krishiv_common::config::WORKLOAD_RESOURCE_GROUPS_FILE)
            .and_then(krishiv_common::config::ConfigValue::as_str)
        {
            Some(path) => {
                let total = MemoryConfig::from_config(&config)
                    .limit
                    .unwrap_or(usize::MAX);
                Some(Arc::new(crate::resource_groups::ResourceGroups::from_file(
                    path, total,
                )?))
            }
            None => None,
        };
        let admission = resource_groups
            .clone()
            .map(|g| g as Arc<dyn crate::admission::AdmissionController>);
        let history = Arc::new(QueryHistory::new(capacity).with_events(events));
        let sampler = interval.and_then(|d| crate::progress::Sampler::start(&history, d));
        let work = Arc::new(crate::work_clock::WorkClock::default());
        #[cfg(test)]
        let scheduler: Arc<dyn Scheduler> = match scheduler {
            Some(scheduler) => scheduler,
            None => Arc::new(QueryRunner::new(Arc::clone(&executor))),
        };
        #[cfg(not(test))]
        let scheduler: Arc<dyn Scheduler> = Arc::new(QueryRunner::new(Arc::clone(&executor)));
        let runtime = Self {
            pairs,
            config: Arc::new(config),
            scheduler,
            executor,
            memory_tree,
            metrics,
            spill: Arc::new(Mutex::new(None)),
            formats: Arc::new(crate::vortex::formats()?),
            pipeline_runs: crate::pipelines::run::RunLocks::new(),
            local_roots,
            query_index: AtomicU64::new(0),
            session_seq: AtomicU64::new(0),
            draining: AtomicBool::new(false),
            history: Arc::clone(&history),
            _sampler: sampler,
            profile_history,
            records,
            catalog_store: Arc::new(InMemoryCatalogStore::with_hub(Arc::clone(&invalidation))),
            invalidation,
            warehouse: Arc::new(Warehouse::default()),
            results,
            deadlines: OnceLock::new(),
            live: Mutex::new(LiveSet::default()),
            admin_defaults: RwLock::default(),
            global_views: crate::catalog::GlobalViewSets::default(),
            sessions: Arc::default(),
            streams: Arc::new(crate::streams::StreamRegistry::with_clock(Arc::clone(
                &work,
            ))),
            ingest_streams: Arc::default(),
            admission,
            resource_groups,
            actions: Arc::new(crate::action::Actions::with_clock(Arc::clone(&work))),
            work,
            pushes: Arc::default(),
            io,
            egress,
            catalogs,
            extensions,
            secrets,
            #[cfg(feature = "streaming")]
            stream_sources,
            #[cfg(feature = "streaming")]
            state_cache,
            private,
            delta,
            #[cfg(feature = "delta")]
            mvs: mv_store.map(crate::mv::Mvs::new).unwrap_or_default(),
        };
        runtime.register_gauges()?;
        Ok(Arc::new(runtime))
    }

    /// Starts or ends the drain (design P3-T066 §5.1). While draining, a new query is refused
    /// with `KRISHIV_SERVER_DRAINING` unless it reads only `system.*`; queries already admitted
    /// are not touched. Every surface that runs statements through a session of this runtime is
    /// covered by it.
    pub fn set_draining(&self, draining: bool) {
        self.draining.store(draining, Ordering::Release);
    }

    /// Whether the drain is on ([`Self::set_draining`]).
    #[must_use]
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    /// Cancels every running query of every session with `reason` (the drain deadline uses
    /// [`CancelReason::Drain`]); how many ended, counting statements still being planned.
    pub fn cancel_all(&self, reason: CancelReason) -> usize {
        self.cancel_counted(reason, &|_, _| true).1
    }

    /// The memory root every session's pool and query hangs off.
    #[must_use]
    pub fn memory(&self) -> Arc<dyn MemoryPool> {
        Arc::<TreePool>::clone(&self.memory_tree)
    }

    /// A pool under the memory root for memory no query owns, such as a
    /// server's idle Python workers; bounded by the root alone.
    #[must_use]
    pub fn external_memory(&self, name: &str) -> Arc<dyn MemoryPool> {
        let cap = self.memory_tree.effective_limit().unwrap_or(usize::MAX);
        self.memory_tree.external(name, cap)
    }

    /// Adds a gauge the embedding program reads for the runtime's metrics
    /// (`/metrics` and OTLP); `None` reads emit no sample.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a name that is not an unlabelled gauge of the
    /// metric catalogue.
    pub fn add_gauge(
        &self,
        metric: &str,
        read: impl Fn() -> Option<u64> + Send + Sync + 'static,
    ) -> Result<(), KrishivError> {
        self.metrics.add_gauge(metric, Vec::new(), read)
    }

    /// The executor every query of the runtime runs on.
    #[must_use]
    pub fn executor(&self) -> &Arc<dyn Executor> {
        &self.executor
    }

    /// The engine's metrics snapshot (every session of the runtime reads
    /// the same one).
    #[must_use]
    pub fn metrics(&self) -> krishiv_exec::MetricsSnapshot {
        self.metrics.snapshot()
    }

    /// The process-wide I/O counters of this runtime's scheduler: requests,
    /// bytes and the read-latency histogram, every session's queries
    /// together (`krishiv_io::IoCounters`; a query's own are in its
    /// `system.queries` row).
    #[must_use]
    pub fn io_totals(&self) -> &krishiv_io::IoCounters {
        self.io.totals()
    }

    /// The configuration a session of this runtime starts from: the
    /// runtime's pairs, the defaults set at run time (`set_config_defaults`), then the session's. A runtime-owned key among the
    /// session's pairs fails with `CANNOT_MODIFY_STATIC_CONFIG`, as `SET` of
    /// one does (a private runtime's session passes none: its builder's
    /// pairs are the runtime's).
    pub(crate) fn session_config(
        &self,
        session_pairs: Vec<(String, String)>,
    ) -> Result<Config, KrishivError> {
        // In server mode a session never declares a catalog (decision 7).
        let server = self.catalogs.mode() == crate::catalog_decl::DeclMode::Server;
        if let Some((key, _)) = session_pairs.iter().find(|(k, _)| {
            runtime_owned(k)
                || crate::secrets::is_secrets_key(k)
                || (server && crate::catalog_decl::is_declaration_key(k))
        }) {
            return Err(CannotModifyStaticConfig {
                key: format!("\"{key}\""),
            }
            .into());
        }
        crate::conf::check_pairs(&session_pairs)?;
        let admin = Arc::clone(
            &self
                .admin_defaults
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        );
        let pairs = self
            .pairs
            .iter()
            .cloned()
            .chain(admin.iter().map(|(k, v)| (k.clone(), v.clone())))
            .chain(session_pairs);
        Ok(Config::from_pairs(pairs)?.0)
    }

    /// The number of a new session of this runtime.
    pub(crate) fn next_session(&self) -> u64 {
        self.session_seq.fetch_add(1, Ordering::Relaxed)
    }

    /// A worker-local index outside the registry: a streaming query, which
    /// `system.streams` lists, the ML loader's reads and tests that run a task
    /// directly. None has a `system.queries` row.
    #[cfg(any(test, feature = "streaming", feature = "unstable-ir"))]
    pub(crate) fn next_index(&self) -> u64 {
        self.query_index.fetch_add(1, Ordering::Relaxed)
    }

    /// Reserves the worker-local index of a new query of session `session`
    /// (`session_id`), `system.queries` row `id`, before its context
    /// exists: from here a cancellation of `id` is never lost.
    #[cfg(test)]
    pub(crate) fn reserve(&self, session: u64, session_id: &str, id: &str) -> u64 {
        self.reserve_tagged(session, session_id, id, crate::action::Tagging::none())
    }

    /// [`Self::reserve`] for a query that carries `tagging` (cancel by tag finds it from here on).
    pub(crate) fn reserve_tagged(
        &self,
        session: u64,
        session_id: &str,
        id: &str,
        tagging: crate::action::Tagging,
    ) -> u64 {
        let index = self.query_index.fetch_add(1, Ordering::Relaxed);
        let mut live = self.live.lock().unwrap_or_else(PoisonError::into_inner);
        // Entries of ended queries go as new ones arrive: not before the blocking
        // work they counted returns, which [`Self::running_by_tag`] reports.
        live.queries.retain(|_, l| {
            l.query
                .as_ref()
                .is_none_or(|q| q.upgrade().is_some_and(|q| !q.is_ended()))
        });
        live.queries.insert(
            index,
            Live {
                session,
                session_id: Arc::from(session_id),
                id: Arc::from(id),
                tagging,
                query: None,
                // The action running it hands over: a cancellation it already took is kept.
                // Lock order: `live` (held here) -> the action's state (`action.rs`).
                pending: crate::action::hand_over(session, id),
            },
        );
        index
    }

    /// Attaches `query`, reserved as `index`, decided under the lock
    /// [`Self::cancel_where`] and [`Self::cancel_session`] take. A deadline
    /// of `limit` from now applies when given. A query cancelled before it
    /// attaches ends with that reason, also when its session closed since; one
    /// with no reason is refused on a closed session.
    pub(crate) fn attach(
        &self,
        index: u64,
        query: &Arc<QueryContext>,
        limit: Option<crate::cancel::TimeLimit>,
    ) -> Attached {
        let attached = {
            let mut live = self.live.lock().unwrap_or_else(PoisonError::into_inner);
            let LiveSet { queries, closed } = &mut *live;
            match queries.get_mut(&index) {
                None => Attached::Closed,
                Some(l) if l.pending.is_none() && closed.contains(&l.session) => {
                    queries.remove(&index);
                    Attached::Closed
                }
                Some(l) => {
                    l.query = Some(Arc::downgrade(query));
                    l.pending.map_or(Attached::Run, Attached::Cancelled)
                }
            }
        };
        if attached == Attached::Run
            && let Some(limit) = limit
            && let Some((session_id, id)) = self.ids_of(index)
        {
            self.deadlines
                .get_or_init(|| Deadlines::start(&*self.executor, Arc::clone(&self.history)))
                .add(query, limit, &session_id, &id);
        }
        attached
    }

    /// The session id and row id of the query reserved as `index`.
    fn ids_of(&self, index: u64) -> Option<(Arc<str>, Arc<str>)> {
        let live = self.live.lock().unwrap_or_else(PoisonError::into_inner);
        live.queries
            .get(&index)
            .map(|l| (Arc::clone(&l.session_id), Arc::clone(&l.id)))
    }

    /// Cancels, with `reason`, every running query `pick` selects (by
    /// session number and row id), and every statement still being analyzed
    /// or planned (`action.rs`, by operation id); the ids of those it cancelled
    /// (a statement the caller gave no id is ended but not listed). A query
    /// whose context does not exist yet keeps the reason for `attach`.
    pub(crate) fn cancel_where(
        &self,
        reason: CancelReason,
        pick: impl Fn(u64, &str) -> bool,
    ) -> Vec<QueryId> {
        self.cancel_counted(reason, &pick).0
    }

    /// [`Self::cancel_where`], also counting what it ended: the queries and
    /// the statements still being analyzed, with an id or without.
    fn cancel_counted(
        &self,
        reason: CancelReason,
        pick: &impl Fn(u64, &str) -> bool,
    ) -> (Vec<QueryId>, usize) {
        let ids = self.cancel_queries(reason, pick);
        // Actions still analyzing or planning, and the rows of those that
        // handed over after the walk above (a reservation racing this cancel).
        let actions = self.actions.cancel_where(reason, pick);
        self.finish_cancel(reason, ids, actions)
    }

    /// Ends what the registry walk and the actions' pass picked: the rows the picked actions
    /// handed over are cancelled through the registry (one pass for all of them: nested actions
    /// repeat rows). Returns the ids and how many queries and statements ended.
    fn finish_cancel(
        &self,
        reason: CancelReason,
        mut ids: Vec<(u64, QueryId)>,
        actions: crate::action::ActionsCancelled,
    ) -> (Vec<QueryId>, usize) {
        if !actions.rows.is_empty() {
            let rows: std::collections::HashSet<(u64, &str)> =
                actions.rows.iter().map(|(s, r)| (*s, &**r)).collect();
            ids.extend(self.cancel_queries(reason, &|s, q| rows.contains(&(s, q))));
        }
        // Counted by (session, operation id): the same caller id in two sessions is two queries.
        let mut seen = std::collections::HashSet::new();
        ids.retain(|(s, id)| seen.insert((*s, id.as_str().to_owned())));
        let ended = ids.len() + actions.ended;
        let mut out: Vec<QueryId> = ids.into_iter().map(|(_, id)| id).collect();
        let mut listed: std::collections::HashSet<String> =
            out.iter().map(|id| id.as_str().to_owned()).collect();
        for id in actions.ids {
            if listed.insert(id.to_string()) {
                out.push(QueryId::minted(id.to_string()));
            }
        }
        (out, ended)
    }

    /// Cancels, with `reason`, every query and statement of the runtime whose session number and
    /// tagging `pick` accepts, and returns the ids of those it cancelled: statements still
    /// analyzing or queued (the action registry) and queries already running (the live set).
    pub(crate) fn cancel_tagged(
        &self,
        reason: CancelReason,
        pick: impl Fn(u64, &crate::action::Tagging) -> bool,
    ) -> Vec<QueryId> {
        let actions = self.actions.cancel_tagged(reason, &pick);
        // Running queries outlive their action, so they are picked from the live set by the
        // tagging reserved with them.
        let running: std::collections::HashSet<(u64, Arc<str>)> = self
            .live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .queries
            .values()
            .filter(|l| pick(l.session, &l.tagging))
            .map(|l| (l.session, Arc::clone(&l.id)))
            .collect();
        let ids = self.cancel_queries(reason, &|s, q| running.contains(&(s, Arc::from(q))));
        self.finish_cancel(reason, ids, actions).0
    }

    /// Whether the statements `selector` matches have ended, the blocking
    /// work they counted included, and the ids of those that have not.
    /// Statements are matched as [`Self::cancel_by_tag`] matches them:
    /// `caller`'s own, or every principal's with `all_principals`.
    ///
    /// The answer is a snapshot: a statement that arrives later is not in it.
    /// In any doubt it says "not ended".
    #[must_use]
    pub fn running_by_tag(
        &self,
        selector: &str,
        caller: &crate::Principal,
        all_principals: bool,
    ) -> RunningStatements {
        let owner = crate::sessions::owner_key(caller);
        let matches = |t: &crate::action::Tagging| {
            (all_principals || *t.owner == *owner)
                && t.tags
                    .iter()
                    .any(|(k, v)| crate::resource_groups::tag_matches(selector, k, v))
        };
        // The actions first, then the queries: a query is reserved before its
        // action ends, so a statement moving between them is seen in one.
        let actions = self.actions.unfinished(|_, t| matches(t));
        let mut ended = actions.is_empty();
        let mut query_ids: Vec<QueryId> = actions
            .into_iter()
            .flatten()
            .map(|id| QueryId::minted(id.to_string()))
            .collect();
        let live = self.live.lock().unwrap_or_else(PoisonError::into_inner);
        for l in live.queries.values().filter(|l| matches(&l.tagging)) {
            // No handle yet: reserved, about to run.
            if l.query
                .as_ref()
                .is_none_or(|q| q.upgrade().is_some_and(|q| !q.is_ended()))
            {
                ended = false;
                query_ids.push(QueryId::minted(l.id.to_string()));
            }
        }
        drop(live);
        query_ids.sort();
        query_ids.dedup();
        RunningStatements { ended, query_ids }
    }

    /// Cancels the queries and statements, of any session of the runtime, that carry a tag
    /// matching `selector`: a bare `k` matches a pair with key `k`, `k=v` the exact pair, and a
    /// Connect request tag (an opaque string, stored as the key of a pair) matches as written
    /// ([`crate::resource_groups::tag_matches`]). The caller's own queries (`caller`)
    /// end with `User` (`OPERATION_CANCELED`; ownership is the whole principal: kind, tenant, name
    /// and delegation, as for `system.queries`, never the name alone); with `all_principals` (the caller holds `Operate`
    /// on `System("sessions")`) other principals' queries end with `Admin`
    /// (`KRISHIV_QUERY_KILLED`). Returns the ids and no count of what was skipped, so a guessed
    /// tag reveals nothing about queries the caller may not touch. Not reachable from SQL.
    pub fn cancel_by_tag(
        &self,
        selector: &str,
        caller: &crate::Principal,
        all_principals: bool,
    ) -> Vec<crate::QueryId> {
        let owner = crate::sessions::owner_key(caller);
        let matches = |t: &crate::action::Tagging| {
            t.tags
                .iter()
                .any(|(k, v)| crate::resource_groups::tag_matches(selector, k, v))
        };
        let mut ids =
            self.cancel_tagged(CancelReason::User, |_, t| *t.owner == *owner && matches(t));
        if all_principals {
            ids.extend(
                self.cancel_tagged(CancelReason::Admin, |_, t| *t.owner != *owner && matches(t)),
            );
        }
        ids
    }

    /// [`Self::cancel_where`] over the registered queries only.
    fn cancel_queries(
        &self,
        reason: CancelReason,
        pick: &impl Fn(u64, &str) -> bool,
    ) -> Vec<(u64, QueryId)> {
        let picked = self
            .live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pick(reason, pick);
        self.cancel_picked(reason, picked)
    }

    /// Cancels the running queries of `picked`; the ids of those it ended and of those that
    /// keep `reason` for [`Self::attach`].
    fn cancel_picked(&self, reason: CancelReason, picked: Picked) -> Vec<(u64, QueryId)> {
        // Cancelled outside the lock: a cancel wakes the query's tasks.
        let mut ids = picked.pending;
        for (query, session, session_id, id) in picked.running {
            if cancel::apply(&query, reason, None, &self.history, &session_id, &id) {
                ids.push((session, QueryId::minted(id.to_string())));
            }
        }
        ids
    }

    /// Cancels the query `id` of any session of the runtime with `reason`
    /// (an operator's kill, a drain): `KRISHIV_QUERY_KILLED` for `Admin`,
    /// `Drain` and `Quota`, `OPERATION_CANCELED` for `User` and `ClientGone`,
    /// `KRISHIV_QUERY_TIMEOUT` for `Timeout`. Not reachable from SQL (an
    /// admin check belongs in front of it). Whether a running query was
    /// cancelled: `false` for an unknown or ended id. Equal caller ids in
    /// several sessions are all cancelled.
    pub fn cancel(&self, id: &crate::QueryId, reason: CancelReason) -> bool {
        !self
            .cancel_where(reason, |_, q| q == id.as_str())
            .is_empty()
    }

    /// [`Self::cancel`] limited to the query `id` of session `session_id`: the same id in another
    /// session is left running (an operator who was checked against one session's row must not
    /// end another owner's query).
    pub fn cancel_in_session(
        &self,
        session_id: &str,
        id: &crate::QueryId,
        reason: CancelReason,
    ) -> bool {
        let Some((session, _)) = self.sessions.find(session_id) else {
            return false;
        };
        !self
            .cancel_where(reason, |s, q| s == session && q == id.as_str())
            .is_empty()
    }

    /// Closes session `session`: cancels its running queries and the
    /// statements it is still analyzing with `reason` and refuses any query it
    /// reserves later; the number of both it ended.
    pub(crate) fn cancel_session(&self, session: u64, reason: CancelReason) -> usize {
        let pick = |s: u64, _: &str| s == session;
        // The closed mark and the reasons under one lock: a query attaching between them would
        // be refused as closed, without the reason it was ended for.
        let picked = {
            let mut live = self.live.lock().unwrap_or_else(PoisonError::into_inner);
            live.closed.insert(session);
            live.pick(reason, &pick)
        };
        let ids = self.cancel_picked(reason, picked);
        let actions = self.actions.cancel_where(reason, &pick);
        self.finish_cancel(reason, ids, actions).1
    }

    /// The queries each session is running now, counted in one pass.
    pub(crate) fn running_counts(&self) -> HashMap<u64, i64> {
        let live = self.live.lock().unwrap_or_else(PoisonError::into_inner);
        let mut counts = HashMap::new();
        for l in live.queries.values().filter(|l| {
            l.query
                .as_ref()
                .is_none_or(|q| q.upgrade().is_some_and(|q| !q.is_finished()))
        }) {
            *counts.entry(l.session).or_insert(0) += 1;
        }
        counts
    }

    /// The registry as `system.sessions` reads it.
    pub(crate) fn session_view(self: &Arc<Self>) -> Arc<crate::sessions::SessionView> {
        let runtime = Arc::clone(self);
        Arc::new(crate::sessions::SessionView {
            registry: Arc::clone(&self.sessions),
            running: Box::new(move || runtime.running_counts()),
            streams: Arc::clone(&self.streams),
            ingest_streams: Arc::clone(&self.ingest_streams),
        })
    }

    /// Ends the live session `session_id` for `end`: its running queries are
    /// cancelled with `reason`, it takes no new statement
    /// (`INVALID_HANDLE.SESSION_CLOSED`) and it moves to the ended ring.
    /// `None` for an id that is not live.
    fn end_session(
        &self,
        session_id: &str,
        reason: CancelReason,
        end: crate::sessions::End,
    ) -> Option<usize> {
        let (_, state) = self.sessions.find(session_id)?;
        self.end_state(&state, reason, end)
    }

    /// [`Self::end_session`] for the session `state` is of; `None` when it already ended.
    pub(crate) fn end_state(
        &self,
        state: &crate::session::SessionState,
        reason: CancelReason,
        end: crate::sessions::End,
    ) -> Option<usize> {
        // One caller ends it: a second kill, expire or `close` finds the flag set.
        if state.closed.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return None;
        }
        state.grant.end();
        #[cfg(feature = "streaming")]
        state.streams.request_close();
        let n = self.cancel_session(state.number, reason);
        self.sessions.retire(state.number, || {
            crate::sessions::SessionRow::of(state, Some(end), 0)
        });
        Some(n)
    }

    /// Ends session `session_id` as an administrator would (T066 `KillSession`,
    /// a drain deadline): with `reason` `Admin` or `Drain` its queries end
    /// `KRISHIV_QUERY_KILLED`, and the session's next call is
    /// `INVALID_HANDLE.SESSION_CLOSED`. The number of queries cancelled, or
    /// `None` for an unknown (or already ended) id. The privilege check and the
    /// audit line belong in front of it, as for [`Self::cancel`].
    pub fn kill_session(&self, session_id: &str, reason: CancelReason) -> Option<usize> {
        let end = match reason {
            CancelReason::Drain => crate::sessions::End::Killed("drain"),
            // A caller ending its own session (T066 `KillSession` of its own): recorded as a release.
            CancelReason::ClientGone => crate::sessions::End::Closed("release_session"),
            _ => crate::sessions::End::Killed("admin_kill"),
        };
        self.end_session(session_id, reason, end)
    }

    /// Ends session `session_id` as idle (the server's sweep): its queries
    /// are cancelled as for a vanished client. As [`Self::kill_session`]
    /// otherwise.
    pub fn expire_session(&self, session_id: &str) -> Option<usize> {
        self.end_session(
            session_id,
            CancelReason::ClientGone,
            crate::sessions::End::Expired,
        )
    }

    /// Whether `session_id` ended and is still remembered (a server answers
    /// `INVALID_HANDLE.SESSION_CLOSED` for it, `SESSION_NOT_FOUND` otherwise).
    pub fn session_ended(&self, session_id: &str) -> bool {
        self.sessions.ended(session_id)
    }

    /// Counts one piece of work a server holds for a client (an unfetched result) until the
    /// guard drops: [`Self::idle_since_ms`] is `None` meanwhile. Queries, actions and live
    /// streams count by themselves.
    pub fn begin_work(&self) -> crate::WorkGuard {
        self.work.begin()
    }

    /// Since when the runtime has had no work (Unix milliseconds), taken when the last work
    /// ended (the runtime's start when there never was any); `None` while there is some. A query
    /// of the `system` tables is work too, so a client that polls them keeps moving it.
    #[must_use]
    pub fn idle_since_ms(&self) -> Option<i64> {
        self.work.idle_since_ms()
    }

    /// The admitted queries of `class` that have not ended, of every session, whether or not
    /// `krishiv.metrics.enabled` is set.
    #[must_use]
    pub fn running_queries(&self, class: WorkloadClass) -> usize {
        self.work.running_in(class)
    }

    /// The queries waiting for admission, of every session.
    #[must_use]
    pub fn queued_queries(&self) -> usize {
        self.work.queued_total()
    }

    /// The number of running queries of session `session`: reserved, or
    /// attached and not finished (ended entries are only dropped lazily, by
    /// [`Self::reserve`]).
    pub(crate) fn running_in_session(&self, session: u64) -> usize {
        self.live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .queries
            .values()
            .filter(|l| {
                l.session == session
                    && l.query
                        .as_ref()
                        .is_none_or(|q| q.upgrade().is_some_and(|q| !q.is_finished()))
            })
            .count()
    }

    /// Forgets session `session` once it is gone (its closed mark).
    pub(crate) fn forget_session(&self, session: u64) {
        self.live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closed
            .remove(&session);
    }

    /// The query event bus of a runtime: the sinks the host linked, the JSON-lines file
    /// `krishiv.events.file.path` names, and the OpenLineage ones.
    fn event_bus(
        config: &Config,
        sinks: Vec<Arc<dyn crate::events::EventSink>>,
        catalogs: &crate::catalog_registry::CatalogRegistry,
    ) -> Result<crate::events::EventBus, KrishivError> {
        use krishiv_common::config as c;
        let bus = crate::events::EventBus::new(
            config
                .get(&c::COMPUTE_ID)
                .and_then(|v| v.as_str().map(|id| id.trim().to_owned()))
                .filter(|id| !id.is_empty())
                .unwrap_or_else(crate::events::host_name),
            config
                .get(&c::EVENTS_TEXT_MAX_BYTES)
                .and_then(c::ConfigValue::as_size)
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(4096),
            config
                .get(&c::EVENTS_QUEUE_CAPACITY)
                .and_then(c::ConfigValue::as_int)
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(10_000),
        );
        if let Some(path) = config
            .get(&c::EVENTS_FILE_PATH)
            .and_then(|v| v.as_str().map(str::to_owned))
            .filter(|p| !p.is_empty())
        {
            bus.register(Arc::new(crate::events::JsonLinesSink::new(
                std::path::PathBuf::from(path),
                config
                    .get(&c::EVENTS_FILE_MAX_BYTES)
                    .and_then(c::ConfigValue::as_size)
                    .unwrap_or(256 << 20),
                config
                    .get(&c::EVENTS_FILE_MAX_FILES)
                    .and_then(c::ConfigValue::as_int)
                    .and_then(|n| usize::try_from(n).ok())
                    .unwrap_or(8),
            )));
        }
        Self::register_http_sender(config, &bus)?;
        for sink in crate::events::openlineage::sinks(config, catalogs)?
            .into_iter()
            .chain(sinks)
        {
            bus.register(sink);
        }
        Ok(bus)
    }

    /// The HTTP sender of the event file, registered after the file sink so the bus flushes the file first.
    #[cfg(feature = "events-http")]
    fn register_http_sender(
        config: &Config,
        bus: &crate::events::EventBus,
    ) -> Result<(), KrishivError> {
        if let Some(settings) = crate::events::http::Settings::from_config(config)? {
            let sink = crate::events::http::HttpSink::start(settings)?;
            bus.set_http_counters(Arc::clone(sink.counters()));
            bus.register(Arc::new(sink));
        }
        Ok(())
    }

    /// Without the `events-http` feature an enabled sender is a startup error, never silently off.
    #[cfg(not(feature = "events-http"))]
    fn register_http_sender(
        config: &Config,
        _bus: &crate::events::EventBus,
    ) -> Result<(), KrishivError> {
        if krishiv_common::experimental::is_enabled(config, "events.http") {
            return Err(KrishivError::from(
                krishiv_common::error::KrishivInvalidConfigValue {
                    value: "'true'".to_owned(),
                    key: "\"krishiv.experimental.events.http\"".to_owned(),
                    reason: "this build has no `events-http` feature".to_owned(),
                },
            ));
        }
        Ok(())
    }

    /// Registers the engine gauges on the runtime's registry: closures over
    /// the owning components, evaluated at scrape time, never pushed. No
    /// gauge holds the runtime itself, so the runtime can end.
    fn register_gauges(&self) -> Result<(), KrishivError> {
        let metrics = &self.metrics;
        crate::streams::register_gauges(metrics, &self.streams)?;
        if let Some(history) = &self.profile_history {
            let history = Arc::clone(history);
            metrics.add_gauge("krishiv.history.write_failures", Vec::new(), move || {
                Some(history.failures())
            })?;
        }
        {
            let events = Arc::clone(self.history.events());
            metrics.add_gauge("krishiv.events.dropped", Vec::new(), move || {
                Some(events.dropped_total())
            })?;
        }
        if let Some(http) = self.history.events().http_counters() {
            use std::sync::atomic::Ordering::Relaxed;
            let c = Arc::clone(http);
            metrics.add_gauge("krishiv.events.http.sent", Vec::new(), move || {
                Some(c.sent.load(Relaxed))
            })?;
            let c = Arc::clone(http);
            metrics.add_gauge("krishiv.events.http.rejected", Vec::new(), move || {
                Some(c.rejected.load(Relaxed))
            })?;
            let c = Arc::clone(http);
            metrics.add_gauge("krishiv.events.http.lost_segments", Vec::new(), move || {
                Some(c.lost_segments.load(Relaxed))
            })?;
            let c = Arc::clone(http);
            metrics.add_gauge("krishiv.events.http.lag_bytes", Vec::new(), move || {
                Some(c.lag_bytes.load(Relaxed))
            })?;
            let c = Arc::clone(http);
            metrics.add_gauge("krishiv.events.http.last_success", Vec::new(), move || {
                Some(c.last_success_ms.load(Relaxed))
            })?;
        }
        {
            let events = Arc::clone(self.history.events());
            metrics.add_gauge("krishiv.events.queue_depth", Vec::new(), move || {
                u64::try_from(events.queue_depth()).ok()
            })?;
        }
        {
            let memory = Arc::clone(&self.memory_tree);
            metrics.add_gauge("krishiv.memory.reserved", Vec::new(), move || {
                u64::try_from(memory.reserved()).ok()
            })?;
        }
        {
            let memory = Arc::clone(&self.memory_tree);
            metrics.add_gauge("krishiv.memory.limit", Vec::new(), move || {
                memory.effective_limit().and_then(|l| u64::try_from(l).ok())
            })?;
        }
        {
            let io = Arc::clone(&self.io);
            metrics.add_gauge(
                "krishiv.cache.size",
                vec![("cache".to_owned(), "metadata".to_owned())],
                move || Some(io.cache().bytes()),
            )?;
        }
        {
            let spill = Arc::clone(&self.spill);
            metrics.add_gauge("krishiv.spill.disk.used", Vec::new(), move || {
                let slot = spill.lock().unwrap_or_else(PoisonError::into_inner);
                Some(slot.as_ref().map_or(0, SpillManager::used_bytes))
            })?;
        }
        metrics.add_gauge("krishiv.iceberg.signer.calls", Vec::new(), || {
            Some(krishiv_io::signer_calls::total())
        })?;
        #[cfg(feature = "delta")]
        {
            use krishiv_connectors_delta::engine::pool::LogPool;
            let pool = LogPool::process(&self.config);
            metrics.add_gauge("krishiv.delta.log_pool.wait_ms", Vec::new(), move || {
                Some(pool.waits().total_ms())
            })?;
            let cache = Arc::downgrade(&self.delta);
            metrics.add_gauge("krishiv.delta.snapshot_cache.hits", Vec::new(), move || {
                cache.upgrade().map(|c| c.hits())
            })?;
            let cache = Arc::downgrade(&self.delta);
            metrics.add_gauge(
                "krishiv.delta.snapshot_cache.misses",
                Vec::new(),
                move || cache.upgrade().map(|c| c.misses()),
            )?;
        }
        metrics.add_gauge(
            "krishiv.build.info",
            vec![
                ("version".to_owned(), env!("CARGO_PKG_VERSION").to_owned()),
                (
                    "git_sha".to_owned(),
                    option_env!("KRISHIV_GIT_SHA")
                        .unwrap_or("unknown")
                        .to_owned(),
                ),
            ],
            || Some(1),
        )?;
        for class in [
            WorkloadClass::Interactive,
            WorkloadClass::Batch,
            WorkloadClass::Background,
            WorkloadClass::Agent,
        ] {
            // A weak handle: a strong one would cycle the registry through its
            // own gauges and leak it (and the spill manager) forever.
            let registry = Arc::downgrade(metrics);
            metrics.add_gauge(
                "krishiv.query.active",
                vec![("class".to_owned(), class.as_str().to_owned())],
                move || registry.upgrade().map(|r| r.active_queries(class)),
            )?;
        }
        Ok(())
    }
}

/// Whether `key` belongs to the runtime rather than to a session: a cluster-scope entry (the
/// memory pool, the spill directory and the I/O scheduler are built from them). A session-scope
/// key is the session's, whatever its prefix.
pub(crate) fn runtime_owned(key: &str) -> bool {
    lookup(key).is_some_and(|entry| entry.scope == krishiv_common::config::Scope::Cluster)
}

#[cfg(test)]
mod tests {
    use krishiv_exec::{ExecConfig, QueryContext, QueryId, WorkloadClass};

    use super::*;

    /// An interval of `0` starts no sampling thread, though the events have a reader.
    #[test]
    fn a_progress_interval_of_zero_starts_no_sampler() {
        struct Sink;
        impl crate::events::EventSink for Sink {
            fn name(&self) -> &str {
                "sink"
            }
            fn deliver(&self, _: &[Arc<crate::events::EngineEvent>]) {}
        }
        for (interval, sampling) in [("0", false), ("1s", true)] {
            let rt = EngineRuntime::builder()
                .event_sink(Arc::new(Sink))
                .config("krishiv.events.progressInterval", interval)
                .build()
                .unwrap();
            assert_eq!(rt._sampler.is_some(), sampling, "{interval}");
        }
    }

    /// The record store alone, which every runtime has, starts no sampler.
    #[test]
    fn a_runtime_without_a_sink_starts_no_sampler() {
        let rt = EngineRuntime::builder()
            .config("krishiv.events.progressInterval", "1s")
            .build()
            .unwrap();
        assert!(rt._sampler.is_none());
    }

    /// A query reserved after its session closed is refused, and a
    /// cancellation that arrives between a query's row and its context, a
    /// close or a kill of its session included, is kept and applied when the
    /// context attaches.
    #[test]
    fn closing_and_cancelling_are_never_lost_in_the_start_window() {
        let rt = EngineRuntime::builder().build().unwrap();
        let query = |n: u64| {
            QueryContext::new(
                QueryId(n),
                WorkloadClass::Interactive,
                ExecConfig::default(),
                rt.memory().child("q", None),
            )
        };
        let i = rt.reserve(7, "s7", "a");
        let a = query(i);
        assert_eq!(rt.attach(i, &a, None), Attached::Run);
        // Reserved, context not attached yet: the cancel waits for it.
        let j = rt.reserve(7, "s7", "b");
        let ids = rt.cancel_where(CancelReason::User, |s, q| s == 7 && q == "b");
        assert_eq!(ids.len(), 1);
        let b = query(j);
        assert_eq!(
            rt.attach(j, &b, None),
            Attached::Cancelled(CancelReason::User)
        );
        // The caller applies it (`Session::attach`).
        assert!(b.cancel_with(CancelReason::User.error("b", None)));
        // Closing cancels the attached query and the reserved one, and refuses a later one.
        let k = rt.reserve(7, "s7", "c");
        // `a`, and `c` (reserved: its reason waits); `b` already ended.
        assert_eq!(rt.cancel_session(7, CancelReason::ClientGone), 2);
        assert!(a.is_cancelled());
        assert_eq!(
            a.check_cancelled().unwrap_err().error_class().name(),
            "OPERATION_CANCELED"
        );
        assert_eq!(
            rt.attach(k, &query(k), None),
            Attached::Cancelled(CancelReason::ClientGone)
        );
        let late = rt.reserve(7, "s7", "late");
        assert_eq!(rt.attach(late, &query(late), None), Attached::Closed);
        // An administrator's kill in that window keeps its own reason, and the first one wins.
        let killed = rt.reserve(9, "s9", "k");
        assert_eq!(rt.cancel_session(9, CancelReason::Admin), 1);
        assert_eq!(rt.cancel_session(9, CancelReason::ClientGone), 0);
        assert_eq!(
            rt.attach(killed, &query(killed), None),
            Attached::Cancelled(CancelReason::Admin)
        );
        // Other sessions are unaffected; a forgotten session's number is free.
        let m = rt.reserve(8, "s8", "d");
        let d = query(m);
        assert_eq!(rt.attach(m, &d, None), Attached::Run);
        rt.forget_session(7);
        let n = rt.reserve(7, "s7", "e");
        assert_eq!(rt.attach(n, &query(n), None), Attached::Run);
        // A kill by id reaches any session, with its own class.
        assert!(rt.cancel(&crate::QueryId::minted("d".to_owned()), CancelReason::Admin));
        assert!(!rt.cancel(
            &crate::QueryId::minted("zz".to_owned()),
            CancelReason::Admin
        ));
    }

    /// One I/O scheduler for every session of the runtime (design P2-E1 R3).
    #[test]
    fn sessions_share_the_runtimes_io_scheduler() {
        let rt = EngineRuntime::builder().build().unwrap();
        let a = crate::Session::builder()
            .runtime(Arc::clone(&rt))
            .build()
            .unwrap();
        let b = a.new_session();
        assert!(Arc::ptr_eq(&a.state.io, &rt.io));
        assert!(Arc::ptr_eq(&b.state.io, &rt.io));
        let gauges = rt
            .metrics()
            .gauges
            .iter()
            .filter(|g| g.name == "krishiv.cache.size")
            .count();
        assert_eq!(gauges, 1);
    }

    /// A reservation made inside an action hands it over: a cancel then ends
    /// the reserved query through the registry, names it once (the operation
    /// id is the row id) and leaves the action to its work; a cancel taken
    /// before the reservation is the reservation's pending reason.
    #[test]
    fn a_reservation_inside_an_action_takes_its_cancellation() {
        let rt = EngineRuntime::builder().build().unwrap();
        fn block<T>(f: impl std::future::Future<Output = T>) -> T {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(f)
        }
        // Reserved first, then cancelled: one id, and attach sees the reason.
        let guard = rt.actions.begin(7, Some("op"));
        let r = Arc::clone(&rt);
        let (index, ids) = block(guard.run(async move {
            let index = r.reserve(7, "s7", "op");
            let ids = r.cancel_where(CancelReason::User, |s, _| s == 7);
            Ok::<_, KrishivError>((index, ids))
        }))
        .unwrap();
        assert_eq!(ids.len(), 1, "{ids:?}");
        let query = QueryContext::new(
            QueryId(index),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            rt.memory().child("q", None),
        );
        assert_eq!(
            rt.attach(index, &query, None),
            Attached::Cancelled(CancelReason::User)
        );
        // Cancelled first (Admin), then reserved: the reservation keeps the reason.
        let guard = rt.actions.begin(8, Some("op2"));
        let ids = rt.cancel_where(CancelReason::Admin, |s, _| s == 8);
        assert_eq!(ids.len(), 1);
        let r = Arc::clone(&rt);
        let out = block(guard.run(async move { Ok::<_, KrishivError>(r.reserve(8, "s8", "op2")) }));
        // The race ended the action before the work was polled.
        assert_eq!(
            out.unwrap_err().error_class().name(),
            "KRISHIV_QUERY_KILLED"
        );
        // A closed session counts the statement it ended, id or not.
        let _guard = rt.actions.begin(9, None);
        assert_eq!(rt.cancel_session(9, CancelReason::ClientGone), 1);
    }
}
