// SPDX-License-Identifier: Apache-2.0
//! The Connect session manager (design P3-T001 §3.2; Spark's
//! `SparkConnectSessionManager`): sessions keyed by the authenticated
//! principal and the client's session id, created on first use by the RPCs
//! that create, tombstoned when released, swept when idle, capped before
//! admission.
//!
//! Spark keys by `(UserContext.user_id, session_id)`. Krishiv keys by the
//! authenticated caller instead (ADR 0046 §5, threat model T-A8): the
//! client's `user_id` is recorded, unverified, and never decides anything.
//! The key is the caller's [`SessionOwner`] (method, principal kind, tenant,
//! name and delegator; groups only for an impersonated principal, whose
//! act-as identity they pin, P3-T061). `maxSessionsPerPrincipal` counts
//! without those groups (`SessionOwner::cap_key`). A session id another owner holds is refused as
//! unknown (`INVALID_HANDLE.SESSION_NOT_FOUND`), the answer a lookup of an
//! unknown id gets, and writes a `krishiv::audit` denial record (ADR 0046
//! §3b: no existence oracle, but the denial is recorded); so does a release
//! of such an id (a no-op) and, through
//! [`SessionManager::audit_foreign_operation`], an operation id another
//! owner's session holds. These records are not counted in
//! `krishiv_auth_denied_total`, which counts `KRISHIV_INSUFFICIENT_PERMISSIONS`
//! refusals only (§8).
//!
//! A session's policy is fixed when it is built, from the caller's role. A
//! caller whose role differs from the role its live session was built with
//! (a role list changed, an OIDC group claim changed) never gets that
//! session: it is closed, without a tombstone, and the lookup goes on as if
//! the id were free, so a create builds a new session under the new role and
//! a client that saw the old one gets `INVALID_HANDLE.SESSION_CHANGED`; an
//! RPC that creates nothing gets `INVALID_HANDLE.SESSION_NOT_FOUND`. Two
//! clients of one owner using one session id under different roles at once
//! replace each other's session on every request (each keeps its own role).
//!
//! No lock is held across an `await`, nor while a session is built or
//! closed: the map lock guards lookups and inserts only. The one exception
//! is each session's statement gate ([`SessionEntry::shared`]), a tokio
//! `RwLock` built to be held across an `await`: `CloneSession` takes it
//! exclusively around the copy (`clone`).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use krishiv_common::PrincipalKind;
use krishiv_common::config::{
    CONNECT_EXECUTE_ABANDONED_TOMBSTONES, CONNECT_MAX_SESSIONS, CONNECT_MAX_SESSIONS_PER_PRINCIPAL,
    CONNECT_SESSION_IDLE_TIMEOUT, CONNECT_SESSION_TOMBSTONES, Config, ConfigValue,
};
use krishiv_common::error::{
    InvalidHandleSessionChanged, InvalidHandleSessionClosed, InvalidHandleSessionNotFound,
    KrishivComputeAccessCheckUnavailable, KrishivError, KrishivSessionLimit,
};
use krishiv_connect::wire::ClientVersion;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::auth::{Authenticated, Method, Role, Surface};
use krishiv_session::pipeline_graph::PipelineGraphBuilder;
use krishiv_session::pipelines::{FirstSent, RunWriter};
use krishiv_session::{DataFrame, QueryId, Session, SourceGuard, Transport};

use crate::artifacts::SessionArtifacts;
use crate::auth::SessionOwner;
use crate::auth::session_open::{Admitted, SessionOpenGate};
use crate::errors::SessionErrors;
use crate::operation::{Operation, Operations};
use crate::udf::{FunctionStore, SessionPython, UdfHost};

/// Builds the session an authenticated caller gets for a new session id:
/// its principal, and the policy of its role. The transport is the service the
/// session is for (`Connect`, or `FlightSql` through
/// [`SessionManager::get_or_create_with`], P3-T101 §2 H3), so the session can
/// label what it records (its denials count under `Surface::of(transport)`).
/// The profile is the one the manager's [`ProfileChoice`] picks for the new session, `None` for
/// the factory's own (its base session's). A caller with `read_only` (ON-E1) gets a read-only
/// session even from a factory that ignores the flag: the manager makes it one, a new session with
/// the factory session's rights. The factory's own session is then dropped, so session-local
/// state it set (settings, temporary views, registered functions) is not carried over and it
/// leaves a closed row in `system.sessions`; read `caller.read_only` yourself and build a
/// read-only session to keep that state.
pub type SessionFactory = dyn Fn(&Authenticated, Transport, Option<SparkProfile>) -> Result<Session, KrishivError>
    + Send
    + Sync;

/// How the manager picks the Spark profile of a new session (`krishiv.connect.sparkProfile`, ADR 0003
/// update 2026-11-27).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProfileChoice {
    /// The factory's own profile for every session (an embedded server's base session).
    #[default]
    Base,
    /// The profile of the Spark version a Connect client declares in `client_type` when the session
    /// is created (`spark/3.5.10` is 3.5); the factory's own when it declares none, and on other
    /// transports.
    Auto,
    /// This profile for every session, whatever the client declares.
    Pinned(SparkProfile),
}

impl ProfileChoice {
    /// The profile a new session takes for a client whose `client_type` is this, `None` for the
    /// factory's own.
    #[must_use]
    pub fn for_client(self, client_type: Option<&str>) -> Option<SparkProfile> {
        match self {
            Self::Base => None,
            Self::Auto => client_type
                .and_then(ClientVersion::from_client_type)
                .map(ClientVersion::profile),
            Self::Pinned(p) => Some(p),
        }
    }

    /// The choice a `krishiv.connect.sparkProfile` value names: `auto`, or a release line (`3.5` ..
    /// `4.3`); `None` for anything else.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        let value = value.trim();
        if value.eq_ignore_ascii_case("auto") {
            return Some(Self::Auto);
        }
        SparkProfile::from_line(value).map(Self::Pinned)
    }
}

/// The manager's limits and timers.
#[derive(Debug, Clone)]
pub struct SessionLimits {
    /// Live sessions in the whole server (`krishiv.connect.maxSessions`).
    pub max_sessions: usize,
    /// Live sessions of one principal
    /// (`krishiv.connect.maxSessionsPerPrincipal`).
    pub max_sessions_per_principal: usize,
    /// A session unused this long is released
    /// (`spark.connect.session.manager.defaultSessionTimeout`); `None`
    /// never expires.
    pub idle_timeout: Option<Duration>,
    /// How many released ids are remembered to answer
    /// `INVALID_HANDLE.SESSION_CLOSED`
    /// (`spark.connect.session.manager.closedSessionsTombstonesSize`).
    pub tombstones: usize,
    /// How many abandoned operation ids are remembered to answer
    /// `INVALID_HANDLE.OPERATION_ABANDONED`
    /// (`spark.connect.execute.manager.abandonedTombstonesSize`, 10,000).
    pub abandoned_tombstones: usize,
}

impl Default for SessionLimits {
    fn default() -> Self {
        Self {
            max_sessions: 1000,
            max_sessions_per_principal: 100,
            idle_timeout: Some(Duration::from_secs(60 * 60)),
            tombstones: 1000,
            abandoned_tombstones: 10_000,
        }
    }
}

impl SessionLimits {
    /// The limits `config` gives (`krishiv.connect.maxSessions`,
    /// `maxSessionsPerPrincipal`, `session.idleTimeout` with `0s` for never,
    /// `session.closedTombstones`); defaults otherwise.
    #[must_use]
    pub fn from_config(config: &Config) -> Self {
        let d = Self::default();
        let count = |e| {
            config
                .get(e)
                .and_then(ConfigValue::as_int)
                .and_then(|v| usize::try_from(v).ok())
        };
        let idle_timeout = match config
            .get(&CONNECT_SESSION_IDLE_TIMEOUT)
            .and_then(ConfigValue::as_duration)
        {
            Some(t) if t.is_zero() => None,
            Some(t) => Some(t),
            None => d.idle_timeout,
        };
        Self {
            max_sessions: count(&CONNECT_MAX_SESSIONS).unwrap_or(d.max_sessions),
            max_sessions_per_principal: count(&CONNECT_MAX_SESSIONS_PER_PRINCIPAL)
                .unwrap_or(d.max_sessions_per_principal),
            idle_timeout,
            tombstones: count(&CONNECT_SESSION_TOMBSTONES).unwrap_or(d.tombstones),
            abandoned_tombstones: count(&CONNECT_EXECUTE_ABANDONED_TOMBSTONES)
                .unwrap_or(d.abandoned_tombstones),
        }
    }
}

/// The loads of Python data sources a session keeps between the actions on their DataFrames.
const SOURCE_LOADS: usize = 5;

/// A live Connect session.
#[derive(Debug)]
pub struct SessionEntry {
    session: Session,
    /// The statement-API statements running in it now ([`StatementUse`]); the idle sweep
    /// keeps a session that has one.
    statements: AtomicUsize,
    /// Set once the statement API answered for this session, so it must be named by its
    /// server-side id from then on (ADR 0067, NB-E3).
    statement_answered: AtomicBool,
    caller: Authenticated,
    client_user_id: String,
    /// The session id the client sent: what Spark's own messages name (`SessionHolder.sessionId`).
    client_session_id: String,
    operations: Arc<Operations>,
    /// The errors sent on the session, for `FetchErrorDetails`.
    errors: Arc<SessionErrors>,
    /// The session's artifacts (`AddArtifacts`).
    artifacts: Arc<SessionArtifacts>,
    /// The session's Python UDFs (P3-T014): their runtime exists from the first passed `Usage` check on
    /// `System("udf")`; its workers stop when the session is closed.
    python: Arc<SessionPython>,
    /// The streaming queries this session started (P4 S20).
    #[cfg(feature = "streaming")]
    streams: crate::execute::streaming::Queries,
    /// The DataFrames the session holds for the client (`checkpoint_command`, Spark's
    /// `SessionHolder.dataFrameCache`): id to frame, ended by
    /// `remove_cached_remote_relation_command` or with the session. A frame's rows and files end
    /// when the last frame that reads them is dropped.
    cached_frames: Mutex<HashMap<String, DataFrame>>,
    /// The newest loads of Python data sources by plan id, oldest first, at most
    /// [`SOURCE_LOADS`]: a client sends the load again with every action on its DataFrame, and
    /// `partitions()` runs once per DataFrame. Ended with the session; a clone starts without.
    source_loads: Mutex<VecDeque<(String, Arc<SourceGuard>)>>,
    /// The dataflow graphs the client is defining (`pipeline_command`, Spark's
    /// `DataflowGraphRegistry`): id to graph, ended by `drop_dataflow_graph` or with the session.
    pipelines: Mutex<HashMap<String, Arc<HeldGraph>>>,
    /// The relations of `Catalog.createTable` the session ran (by `plan_id`): a client sends the
    /// relation again with every action, and the table is created once per relation.
    created_tables: tokio::sync::Mutex<crate::execute::catalog_call::CreatedTables>,
    /// Milliseconds since the manager's epoch at the last lookup.
    last_access: AtomicU64,
    /// Held shared by the RPCs that change the session's state while they
    /// do, exclusively by `CloneSession` around its copy.
    gate: tokio::sync::RwLock<()>,
    /// The aliases (lower-cased) of the DataFrame arguments that are temporary views right now.
    /// A statement holds its aliases from the moment its arguments become views until they are
    /// dropped: the views live in the session's one catalog, so two statements naming the same
    /// alias would otherwise replace and drop each other's. Statements with different aliases
    /// (what PySpark always sends: one fresh name per argument) do not wait for each other.
    /// A client that creates a view of the same name itself (`createOrReplaceTempView`, `dropTempView`)
    /// is not covered: that is the replace-and-drop rule seen concurrently.
    argument_views: Mutex<std::collections::HashSet<String>>,
    /// Woken when aliases are released.
    argument_views_freed: tokio::sync::Notify,
}

/// The aliases a statement holds (`SessionEntry::argument_views`); freed on drop.
pub(crate) struct ArgumentViews<'a> {
    entry: &'a SessionEntry,
    aliases: Vec<String>,
}

impl Drop for ArgumentViews<'_> {
    fn drop(&mut self) {
        let mut in_use = self
            .entry
            .argument_views
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for a in &self.aliases {
            in_use.remove(a);
        }
        drop(in_use);
        self.entry.argument_views_freed.notify_waiters();
    }
}

/// A dataflow graph the session holds.
pub(crate) struct HeldGraph {
    builder: Mutex<PipelineGraphBuilder>,
    /// Who started the graph, once it was started: the writer that start named, if it named one.
    started: Mutex<Option<Option<RunWriter>>>,
    /// Shared by every send of that start, so that one the pipeline no longer remembers is refused.
    pub(crate) first_sent: FirstSent,
}

impl std::fmt::Debug for HeldGraph {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldGraph")
            .field("started", &self.started)
            .finish_non_exhaustive()
    }
}

impl HeldGraph {
    fn new(builder: PipelineGraphBuilder) -> Self {
        Self {
            builder: Mutex::new(builder),
            started: Mutex::new(None),
            first_sent: FirstSent::default(),
        }
    }

    /// The graph's definition, locked.
    pub(crate) fn builder(&self) -> MutexGuard<'_, PipelineGraphBuilder> {
        self.builder.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Marks the graph as started for as long as it is held; `false` when it already was. Spark runs
    /// a graph at most once. A start that names the same `writer` as the first one is that start
    /// sent again, as after a lost answer: it passes, and the pipeline joins it to the first run.
    pub(crate) fn start(&self, writer: Option<&RunWriter>) -> bool {
        let mut started = self.started.lock().unwrap_or_else(PoisonError::into_inner);
        match &*started {
            None => {
                *started = Some(writer.cloned());
                true
            }
            Some(first) => writer.is_some() && first.as_ref() == writer,
        }
    }
}

/// One statement-API statement running in a kept session: the idle sweep keeps the session
/// while it lives, and the idle timeout counts from its end.
#[derive(Debug)]
pub(crate) struct StatementUse {
    manager: Arc<SessionManager>,
    entry: Arc<SessionEntry>,
}

impl StatementUse {
    pub(crate) fn new(manager: Arc<SessionManager>, entry: Arc<SessionEntry>) -> Self {
        entry.statements.fetch_add(1, Ordering::Relaxed);
        Self { manager, entry }
    }

    pub(crate) fn entry(&self) -> &Arc<SessionEntry> {
        &self.entry
    }
}

impl Drop for StatementUse {
    fn drop(&mut self) {
        self.entry
            .last_access
            .store(self.manager.now_ms(), Ordering::Relaxed);
        self.entry.statements.fetch_sub(1, Ordering::Release);
    }
}

impl SessionEntry {
    /// Whether the statement API already answered for this session.
    pub(crate) fn statement_answered(&self) -> bool {
        self.statement_answered.load(Ordering::Relaxed)
    }

    /// Records that it did.
    pub(crate) fn set_statement_answered(&self) {
        self.statement_answered.store(true, Ordering::Relaxed);
    }

    /// The `Catalog.createTable` relations this session ran.
    pub(crate) fn created_tables(
        &self,
    ) -> &tokio::sync::Mutex<crate::execute::catalog_call::CreatedTables> {
        &self.created_tables
    }

    /// Holds `frame` under `id` (a checkpoint's result).
    pub(crate) fn cache_frame(&self, id: String, frame: DataFrame) {
        self.cached_frames
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, frame);
    }

    /// The frame held under `id`.
    pub(crate) fn cached_frame(&self, id: &str) -> Option<DataFrame> {
        self.cached_frames
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(id)
            .cloned()
    }

    /// Lets go of the frame held under `id`; an id that is not held is not an error (Spark's
    /// `removeCachedDataFrame`). The frame is dropped outside the lock.
    pub(crate) fn remove_cached_frame(&self, id: &str) {
        let removed = self
            .cached_frames
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(id);
        drop(removed);
    }

    /// Keeps the load `name` of a Python data source after its operation, as the newest; the
    /// oldest above [`SOURCE_LOADS`] ends once no operation or view holds it either.
    pub(crate) fn keep_source(&self, name: &str, guard: &Arc<SourceGuard>) {
        let mut loads = self
            .source_loads
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let again = loads
            .iter()
            .position(|(held, _)| held == name)
            .and_then(|at| loads.remove(at));
        loads.push_back((name.to_owned(), Arc::clone(guard)));
        let oldest = (loads.len() > SOURCE_LOADS)
            .then(|| loads.pop_front())
            .flatten();
        // A guard's drop takes the catalog's locks and drops the plan: outside this one.
        drop(loads);
        drop((again, oldest));
    }

    /// Holds the dataflow graph `graph` under `id`.
    pub(crate) fn add_pipeline(&self, id: String, graph: PipelineGraphBuilder) {
        self.pipelines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, Arc::new(HeldGraph::new(graph)));
    }

    /// The dataflow graph held under `id`.
    pub(crate) fn pipeline(&self, id: &str) -> Option<Arc<HeldGraph>> {
        self.pipelines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(id)
            .cloned()
    }

    /// Lets go of the dataflow graph held under `id`, outside the lock; an id that is not held is
    /// not an error (Spark's `dropDataflowGraph`).
    pub(crate) fn remove_pipeline(&self, id: &str) {
        let removed = self
            .pipelines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(id);
        drop(removed);
    }

    /// The engine session.
    #[must_use]
    pub fn session(&self) -> &Session {
        &self.session
    }

    /// The server-side session id every response carries
    /// (`server_side_session_id`): the engine session's own id, distinct
    /// from the client's.
    #[must_use]
    pub fn server_side_id(&self) -> &str {
        self.session.id()
    }

    /// The caller the session was built for (its principal and role).
    #[must_use]
    pub fn caller(&self) -> &Authenticated {
        &self.caller
    }

    /// Whether the session was built for what `caller` may do now: the same role. A confirmed program's caller
    /// (MCP-E3) has no role of its own until the platform answers, and its key already pins the program, the
    /// user, the actor and the token, so its session stays the one the platform's answer built.
    fn built_for(&self, caller: &Authenticated) -> bool {
        caller.program.is_some() || self.caller.role == caller.role
    }

    /// The session id the client sent (Spark's `sessionId`, as opposed to the server-side one).
    #[must_use]
    pub fn client_session_id(&self) -> &str {
        &self.client_session_id
    }

    /// The `UserContext.user_id` the client sent when it created the
    /// session: recorded, never trusted.
    #[must_use]
    pub fn client_user_id(&self) -> &str {
        &self.client_user_id
    }

    /// The session's live operations (`ExecutePlan` calls).
    #[must_use]
    pub fn operations(&self) -> &Arc<Operations> {
        &self.operations
    }

    /// The errors sent on the session: [`SessionErrors::status`] turns an
    /// error into the status with its `errorId`.
    #[must_use]
    pub fn errors(&self) -> &Arc<SessionErrors> {
        &self.errors
    }

    /// The session's artifacts.
    #[must_use]
    pub fn artifacts(&self) -> &Arc<SessionArtifacts> {
        &self.artifacts
    }

    /// The statement gate, shared: the RPCs that change the session's state
    /// (`ExecutePlan` until its query is started, `AnalyzePlan`, `Config`;
    /// the commands of T012) hold it while they do, so a `CloneSession` of
    /// this session copies it between two of them, never in the middle of
    /// one. Each RPC holds the gate of its own session only and takes no
    /// other lock while it waits for it, so it cannot deadlock.
    pub async fn shared(&self) -> tokio::sync::RwLockReadGuard<'_, ()> {
        self.gate.read().await
    }

    /// Waits until none of `aliases` is in use by another statement and takes them all (see the
    /// field). One alias named twice is taken once. The guard frees them when dropped, also when
    /// the statement is cancelled; cancelling the wait takes nothing.
    pub(crate) async fn argument_views(&self, aliases: &[&str]) -> ArgumentViews<'_> {
        let mut wanted: Vec<String> = aliases.iter().map(|a| a.to_lowercase()).collect();
        wanted.sort();
        wanted.dedup();
        loop {
            let freed = self.argument_views_freed.notified();
            tokio::pin!(freed);
            // Registered before the check, so a release in between is not missed.
            freed.as_mut().enable();
            {
                let mut in_use = self
                    .argument_views
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if wanted.iter().all(|a| !in_use.contains(a)) {
                    in_use.extend(wanted.iter().cloned());
                    return ArgumentViews {
                        entry: self,
                        aliases: wanted,
                    };
                }
            }
            freed.await;
        }
    }

    /// The statement gate, exclusively (`CloneSession` around its copy).
    pub(crate) async fn exclusive(&self) -> tokio::sync::RwLockWriteGuard<'_, ()> {
        self.gate.write().await
    }

    /// The streaming queries this session started.
    #[cfg(feature = "streaming")]
    pub(crate) fn streams(&self) -> &crate::execute::streaming::Queries {
        &self.streams
    }

    /// The session's Python UDFs.
    pub(crate) fn python(&self) -> &SessionPython {
        self.python.as_ref()
    }

    /// Closes the session's operations, then the session (its queries
    /// cancelled), then its artifacts (their directory removed), then stops
    /// its Python UDF workers. Returns the operations it closed.
    fn close(&self) -> Vec<Arc<Operation>> {
        let ops = self.operations.close_all();
        self.session.close();
        self.artifacts.close();
        self.python.release();
        // The held DataFrames go with the session, whoever still holds the entry; dropped
        // outside the lock.
        let held = std::mem::take(
            &mut *self
                .cached_frames
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        drop(held);
        let loads = std::mem::take(
            &mut *self
                .source_loads
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        drop(loads);
        let graphs = std::mem::take(
            &mut *self
                .pipelines
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        drop(graphs);
        ops
    }
}

/// What the manager holds, for tests and `system.sessions` (T064).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManagerCounts {
    /// Live sessions.
    pub live: usize,
    /// Remembered released ids.
    pub tombstones: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Key {
    owner: SessionOwner,
    session_id: String,
}

/// An operation of a session (Spark's `ExecuteKey`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct OpKey {
    session: Key,
    operation: QueryId,
}

/// The live sessions of one principal: all of them, and those of each app acting for it (DP-E1).
#[derive(Debug, Default)]
struct OwnerCount {
    total: usize,
    apps: HashMap<String, usize>,
}

impl OwnerCount {
    /// The limit one more session (of `app`, if any) would pass, or `None` when it fits. One app
    /// has at most a quarter of `max`, all apps together at most three quarters, so an app never
    /// takes the sessions the person opens; each share is at least one session.
    fn full(&self, app: Option<&str>, max: usize) -> Option<usize> {
        if self.total >= max {
            return Some(max);
        }
        let app = app?;
        let (one, all) = ((max / 4).max(1), (max - max / 4).max(1));
        if self.apps.get(app).is_some_and(|n| *n >= one) {
            return Some(one);
        }
        (self.apps.values().sum::<usize>() >= all).then_some(all)
    }

    fn add(&mut self, app: Option<&str>) {
        self.total += 1;
        if let Some(app) = app {
            *self.apps.entry(app.to_owned()).or_insert(0) += 1;
        }
    }

    fn remove(&mut self, app: Option<&str>) {
        self.total = self.total.saturating_sub(1);
        if let Some(app) = app
            && let Some(n) = self.apps.get_mut(app)
        {
            *n = n.saturating_sub(1);
            if *n == 0 {
                self.apps.remove(app);
            }
        }
    }
}

#[derive(Default)]
struct Inner {
    live: HashMap<Key, Arc<SessionEntry>>,
    /// The owner holding each live session id.
    owners: HashMap<String, SessionOwner>,
    per_principal: HashMap<SessionOwner, OwnerCount>,
    closed: Tombstones<Key>,
    /// Abandoned operations (Spark's `abandonedTombstones`).
    abandoned: Tombstones<OpKey>,
    /// Set by [`SessionManager::close_all`]: no session is created after it.
    shut: bool,
}

/// A bounded set of released keys; the least recently used goes first, as
/// Spark's Guava cache with a maximum size and no expiry.
struct Tombstones<K> {
    stamp: HashMap<K, u64>,
    order: BTreeMap<u64, K>,
    next: u64,
}

impl<K> Default for Tombstones<K> {
    fn default() -> Self {
        Self {
            stamp: HashMap::new(),
            order: BTreeMap::new(),
            next: 0,
        }
    }
}

impl<K: Clone + Eq + std::hash::Hash> Tombstones<K> {
    fn contains(&mut self, key: &K) -> bool {
        // A lookup is an access: it refreshes the entry.
        let Some(old) = self.stamp.get(key).copied() else {
            return false;
        };
        self.order.remove(&old);
        self.next += 1;
        self.order.insert(self.next, key.clone());
        self.stamp.insert(key.clone(), self.next);
        true
    }

    fn insert(&mut self, key: K, capacity: usize) {
        if let Some(old) = self.stamp.remove(&key) {
            self.order.remove(&old);
        }
        if capacity == 0 {
            return;
        }
        self.next += 1;
        self.order.insert(self.next, key.clone());
        self.stamp.insert(key, self.next);
        while self.stamp.len() > capacity {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.stamp.remove(&oldest);
        }
    }
}

/// The Connect sessions of one server.
pub struct SessionManager {
    factory: Box<SessionFactory>,
    profiles: ProfileChoice,
    /// The server's Python UDF workers; `None` refuses Python UDFs.
    udfs: Option<Arc<dyn UdfHost>>,
    /// The catalog of persisted Python UDFs; `None`: nothing is persisted.
    function_store: Option<Arc<dyn FunctionStore>>,
    limits: SessionLimits,
    /// The platform's session-open check (MCP-E3); `None`: sessions open without one.
    open_gate: Option<Arc<SessionOpenGate>>,
    inner: Mutex<Inner>,
    epoch: Instant,
}

impl std::fmt::Debug for SessionManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionManager")
            .field("limits", &self.limits)
            .field("counts", &self.counts())
            .finish_non_exhaustive()
    }
}

impl SessionManager {
    /// A manager whose sessions `factory` builds.
    #[must_use]
    pub fn new(factory: Box<SessionFactory>, limits: SessionLimits) -> Self {
        Self {
            factory,
            profiles: ProfileChoice::default(),
            udfs: None,
            function_store: None,
            limits,
            open_gate: None,
            inner: Mutex::new(Inner::default()),
            epoch: Instant::now(),
        }
    }

    /// A manager whose sessions are new sessions of `base` (same runtime,
    /// profile and function registry; Spark's `baseSession.newSession()`).
    /// Every caller gets `base`'s principal and policy: the server without
    /// authentication (loopback only); with it, [`Self::new`] takes a factory
    /// that builds each caller's session (`Session::new_session_as`).
    #[must_use]
    pub fn from_base(base: Session, limits: SessionLimits) -> Self {
        Self::new(
            Box::new(move |caller: &Authenticated, _, profile| {
                let profile = profile.unwrap_or_else(|| base.spark_profile());
                // ON-E1: a caller that asked for less gets the base session's rights read-only.
                Ok(if caller.read_only {
                    base.new_read_only_session_with_profile(profile)
                } else if caller.no_paths {
                    base.new_no_paths_session_with_profile(profile)
                } else {
                    base.new_session_with_profile(profile)
                })
            }),
            limits,
        )
    }

    /// Picks each new session's Spark profile by `choice` (default [`ProfileChoice::Base`]).
    #[must_use]
    pub fn with_profile_choice(mut self, choice: ProfileChoice) -> Self {
        self.profiles = choice;
        self
    }

    /// Runs the Python UDFs of every session this manager builds on `host`'s workers (the server's one
    /// pool, `krishiv_udf_pool::Pool` on Linux): each session gets a runtime of its own, keyed by its
    /// principal and server-side id, once it passes the `Usage` check on `System("udf")`. Without a host,
    /// Python UDFs are refused (`KRISHIV_UNSUPPORTED_FEATURE`).
    #[must_use]
    pub fn with_udf_host(mut self, host: Arc<dyn UdfHost>) -> Self {
        self.udfs = Some(host);
        self
    }

    /// Keeps the Python UDFs a client persists (`krishiv.v1.PersistPythonFunction`) in `store`, per tenant, and
    /// loads a tenant's into its sessions (at a session's first request that passes the UDF privilege check).
    #[must_use]
    pub fn with_function_store(mut self, store: Arc<dyn FunctionStore>) -> Self {
        self.function_store = Some(store);
        self
    }

    /// Asks `gate` before every new session opens (MCP-E3, SES-E1a): [`Self::open_declared`] and
    /// [`Self::open_with`] run the check; a create that did not (the synchronous
    /// `get_or_create*`) is refused with `KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE`, fail closed.
    /// An existing session is returned without a check.
    #[must_use]
    pub fn with_open_gate(mut self, gate: Arc<SessionOpenGate>) -> Self {
        self.open_gate = Some(gate);
        self
    }

    /// Reports the close of every session's platform grant and waits at most `limit` for it, when the server stops
    /// ([`SessionOpenGate::close_grants`]). `true` when nothing is left to report.
    pub async fn close_grants(&self, limit: Duration) -> bool {
        match &self.open_gate {
            Some(gate) => gate.close_grants(limit).await,
            None => true,
        }
    }

    /// The limits in force.
    #[must_use]
    pub fn limits(&self) -> &SessionLimits {
        &self.limits
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// A new entry for `session`, built for `caller`, not yet in the map.
    /// `system.sessions` shows `transport` and the client's `user_id` as
    /// reported (ADR 0046 §5: recorded, unverified, never the identity).
    fn new_entry(
        &self,
        caller: &Authenticated,
        session: Session,
        (client_user_id, client_session_id): (&str, &str),
        python: SessionPython,
        transport: Transport,
    ) -> Arc<SessionEntry> {
        let python = Arc::new(python);
        session.set_persisted_functions(Arc::new(crate::udf::SqlPersist(Arc::clone(&python))));
        session.set_client_info(transport, None, Some(client_user_id), Some(session.id()));
        Arc::new(SessionEntry {
            errors: Arc::new(SessionErrors::new(session.conf())),
            artifacts: Arc::default(),
            session,
            caller: caller.clone(),
            client_user_id: client_user_id.to_owned(),
            client_session_id: client_session_id.to_owned(),
            operations: Arc::default(),
            python,
            #[cfg(feature = "streaming")]
            streams: Default::default(),
            cached_frames: Mutex::default(),
            source_loads: Mutex::default(),
            pipelines: Mutex::default(),
            created_tables: tokio::sync::Mutex::default(),
            last_access: AtomicU64::new(self.now_ms()),
            gate: tokio::sync::RwLock::new(()),
            argument_views: Mutex::default(),
            argument_views_freed: tokio::sync::Notify::new(),
            statements: AtomicUsize::new(0),
            statement_answered: AtomicBool::new(false),
        })
    }

    fn key(caller: &Authenticated, session_id: &str) -> Key {
        Key {
            owner: SessionOwner::of(caller),
            session_id: session_id.to_owned(),
        }
    }

    /// The live entry for `key` if it was built for `caller`'s role, stamped
    /// as an access (under the lock, so a sweep cannot release it in
    /// between). One built for another role leaves the map without a
    /// tombstone and goes to `retired`, to be closed after the lock is
    /// released (module docs).
    fn live_locked(
        &self,
        inner: &mut Inner,
        key: &Key,
        caller: &Authenticated,
        retired: &mut Option<Arc<SessionEntry>>,
    ) -> Option<Arc<SessionEntry>> {
        let entry = inner.live.get(key).map(Arc::clone)?;
        if entry.built_for(caller) {
            entry.last_access.store(self.now_ms(), Ordering::Relaxed);
            return Some(entry);
        }
        *retired = Self::remove_locked(inner, key);
        None
    }

    /// Closes a session [`Self::live_locked`] retired.
    fn close_retired(retired: Option<Arc<SessionEntry>>) {
        if let Some(entry) = retired {
            tracing::info!(
                target: "krishiv::connect",
                session = entry.server_side_id(),
                "closed a Connect session: its caller's role changed"
            );
            entry.close();
        }
    }

    /// The session `session_id` of `caller`, created when missing (the
    /// `ExecutePlan`, `AnalyzePlan` and `Config` RPCs).
    ///
    /// # Errors
    /// `INVALID_HANDLE.FORMAT` for an id that is not a UUID (on create),
    /// `INVALID_HANDLE.SESSION_CLOSED` for a released id,
    /// `INVALID_HANDLE.SESSION_NOT_FOUND` for an id another owner
    /// holds, `INVALID_HANDLE.SESSION_CHANGED` when `observed` is not the
    /// session's server-side id, `KRISHIV_SESSION_LIMIT` past a session
    /// cap, and whatever building the session fails with.
    pub fn get_or_create(
        &self,
        caller: &Authenticated,
        session_id: &str,
        observed: Option<&str>,
        client_user_id: &str,
    ) -> Result<Arc<SessionEntry>, KrishivError> {
        self.get_or_create_declared(caller, session_id, observed, client_user_id, None)
    }

    /// [`Self::get_or_create`] for a Connect client whose request's `client_type` is `client_type`:
    /// a new session takes the profile the manager's [`ProfileChoice`] picks for it. An existing
    /// session keeps its own.
    ///
    /// # Errors
    /// As [`Self::get_or_create`].
    pub fn get_or_create_declared(
        &self,
        caller: &Authenticated,
        session_id: &str,
        observed: Option<&str>,
        client_user_id: &str,
        client_type: Option<&str>,
    ) -> Result<Arc<SessionEntry>, KrishivError> {
        self.get_or_create_inner(
            caller,
            (session_id, observed, client_user_id),
            Transport::Connect,
            client_type,
            None,
        )
    }

    /// [`Self::get_or_create`] for a session of `transport` (P3-T101 §2 H3):
    /// a new session records `transport` in `system.sessions` and is built by
    /// the factory for it; the ADR 0046 §3b record of an id another owner holds
    /// names `Surface::of(transport)`. An existing session is returned
    /// whatever transport created it.
    ///
    /// # Errors
    /// As [`Self::get_or_create`].
    pub fn get_or_create_with(
        &self,
        caller: &Authenticated,
        session_id: &str,
        observed: Option<&str>,
        client_user_id: &str,
        transport: Transport,
    ) -> Result<Arc<SessionEntry>, KrishivError> {
        self.get_or_create_inner(
            caller,
            (session_id, observed, client_user_id),
            transport,
            None,
            None,
        )
    }

    /// [`Self::get_or_create_declared`] behind the platform's session-open check: when a gate is
    /// set ([`Self::with_open_gate`]) and `caller` has no live session `session_id`, the gate is
    /// asked first. Without a gate, the same as [`Self::get_or_create_declared`].
    ///
    /// # Errors
    /// As [`Self::get_or_create`], plus the gate's: `KRISHIV_COMPUTE_RUN_REQUIRED`,
    /// `KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE`.
    pub async fn open_declared(
        &self,
        caller: &Authenticated,
        session_id: &str,
        observed: Option<&str>,
        client_user_id: &str,
        client_type: Option<&str>,
    ) -> Result<Arc<SessionEntry>, KrishivError> {
        let admitted = self.admit_open(caller, session_id).await?;
        self.get_or_create_inner(
            caller,
            (session_id, observed, client_user_id),
            Transport::Connect,
            client_type,
            admitted,
        )
    }

    /// [`Self::get_or_create_with`] behind the platform's session-open check, as
    /// [`Self::open_declared`].
    ///
    /// # Errors
    /// As [`Self::open_declared`].
    pub async fn open_with(
        &self,
        caller: &Authenticated,
        session_id: &str,
        observed: Option<&str>,
        client_user_id: &str,
        transport: Transport,
    ) -> Result<Arc<SessionEntry>, KrishivError> {
        let admitted = self.admit_open(caller, session_id).await?;
        self.get_or_create_inner(
            caller,
            (session_id, observed, client_user_id),
            transport,
            None,
            admitted,
        )
    }

    /// Runs the gate when `caller` would create session `session_id`; the identity the session is built for (a
    /// confirmed program's is the platform's answer), `None` when nothing was asked.
    /// No gate, or an id that would not be created here (live for the caller's role, released, a
    /// shut manager, a malformed id), needs no call: the create path answers those itself.
    async fn admit_open(
        &self,
        caller: &Authenticated,
        session_id: &str,
    ) -> Result<Option<Admitted>, KrishivError> {
        let Some(gate) = &self.open_gate else {
            return Ok(None);
        };
        if QueryId::parse(session_id).is_err() || !self.would_create(caller, session_id) {
            return Ok(None);
        }
        gate.admit(caller, session_id).await.map(Some)
    }

    /// Whether `caller` has no live session `session_id` built for its role and may create one
    /// (not released, manager not shut, not another owner's id, within the session caps). Read
    /// only: nothing is stamped or retired. A create the caps or the id would refuse asks the
    /// platform nothing (review of 27cbed3d2, P3-1: a caller at its cap must not cost one
    /// uncached call per attempt); the create path then answers it with its own error.
    fn would_create(&self, caller: &Authenticated, session_id: &str) -> bool {
        let key = Self::key(caller, session_id);
        let mut inner = self.lock();
        match inner.live.get(&key) {
            // A live session of another role is retired by the create, which frees its slot:
            // the caps are checked again there.
            Some(entry) => !entry.built_for(caller) && !inner.shut,
            None => Self::check_create_locked(&mut inner, &key, &self.limits).is_ok(),
        }
    }

    fn get_or_create_inner(
        &self,
        caller: &Authenticated,
        (session_id, observed, client_user_id): (&str, Option<&str>, &str),
        transport: Transport,
        client_type: Option<&str>,
        admitted: Option<Admitted>,
    ) -> Result<Arc<SessionEntry>, KrishivError> {
        let surface = Surface::of(transport).unwrap_or(Surface::Connect);
        let key = Self::key(caller, session_id);
        if let Some(entry) = self.lookup(&key, caller, observed, surface)? {
            return Ok(entry);
        }
        // Validate before building: Spark's `validateSessionCreate`.
        QueryId::parse(session_id)?;
        if let Some(existing) = self.check_create(&key, caller, surface)? {
            Self::check_observed(&key, &existing, observed)?;
            return Ok(existing);
        }
        // MCP-E3, fail closed: with a gate, only a create the gate admitted builds a session.
        if let Some(gate) = &self.open_gate
            && admitted.is_none()
        {
            tracing::warn!(
                target: "krishiv::connect",
                compute_id = gate.compute_id(),
                "a session create skipped the platform's session-open check; refused"
            );
            return Err(KrishivComputeAccessCheckUnavailable {
                compute_id: gate.compute_id().to_owned(),
            }
            .into());
        }
        if self.open_gate.is_none() {
            refuse_unchecked_program(caller)?;
        }
        // The lookups above and below use what the connection asked for (`caller`); the session is
        // built for the identity the platform answered.
        let (admitted, guard) = admitted.map_or((None, None), |a| (Some(a.identity), a.guard));
        let identity = admitted.as_ref().unwrap_or(caller);
        // Built without the lock; a racing create of the same key wins and
        // this one is closed unused.
        let session = (self.factory)(identity, transport, self.profiles.for_client(client_type))?;
        // Fail closed: a factory that does not read `data_only` still gives a data-only session. The
        // gate's identity is a copy of the caller's, so it keeps the flag.
        let session = if identity.data_only && !session.is_data_only() {
            session.new_data_only_session_with_profile(session.spark_profile())
        } else {
            session
        };
        // ON-E1, fail closed: a factory that does not read `caller.read_only` (an embedder's own)
        // still hands a read-only caller a read-only session, with the factory session's rights.
        let session = if identity.read_only && !session.is_read_only() {
            session.new_read_only_session_with_profile(session.spark_profile())
        } else if identity.no_paths && !session.is_restricted() {
            session.new_no_paths_session_with_profile(session.spark_profile())
        } else {
            session
        };
        // DP-E2, fail closed the same way: such a factory that dropped the app opens nothing.
        crate::auth::app::ensure_kept(identity, &session)?;
        let python = SessionPython::new(
            self.udfs.as_ref(),
            &principal_id(identity),
            identity.principal.tenant.as_deref(),
            identity.method != Method::None,
            &session,
        )
        .with_store(self.function_store.as_ref());
        let entry = self.new_entry(
            identity,
            session,
            (client_user_id, session_id),
            python,
            transport,
        );
        // Closing an entry that loses the race or is refused below closes its grant too.
        if let Some(guard) = guard {
            entry.session().attach_grant(guard);
        }
        let mut retired = None;
        let raced = {
            let mut inner = self.lock();
            if let Some(existing) = self.live_locked(&mut inner, &key, caller, &mut retired) {
                Ok(Some(existing))
            } else {
                match Self::check_create_locked(&mut inner, &key, &self.limits) {
                    Err(e) => Err(e),
                    Ok(()) => {
                        Self::add_locked(&mut inner, &key, &entry);
                        Ok(None)
                    }
                }
            }
        };
        Self::close_retired(retired);
        match raced {
            Err(e) => {
                // Built, then refused by a check that changed meanwhile.
                entry.close();
                Err(audit_foreign(caller, "session", surface, e))
            }
            Ok(Some(existing)) => {
                entry.close();
                Self::check_observed(&key, &existing, observed)?;
                Ok(existing)
            }
            Ok(None) => {
                Self::check_observed(&key, &entry, observed)?;
                Ok(entry)
            }
        }
    }

    /// The live session `session_id` of `caller` (every RPC that does not
    /// create one).
    ///
    /// # Errors
    /// `INVALID_HANDLE.SESSION_CLOSED` for a released id,
    /// `INVALID_HANDLE.SESSION_NOT_FOUND` for an unknown one (or one another
    /// owner holds, or one built for another role of the caller),
    /// `INVALID_HANDLE.SESSION_CHANGED` when `observed` differs from its
    /// server-side id.
    pub fn get(
        &self,
        caller: &Authenticated,
        session_id: &str,
        observed: Option<&str>,
    ) -> Result<Arc<SessionEntry>, KrishivError> {
        self.get_observed(caller, session_id, observed, Surface::Connect)
    }

    /// [`Self::get`] for a request of `surface`, without a server-side id to
    /// compare (P3-T101 §2 H3): the ADR 0046 §3b record of an id another owner
    /// holds names `surface`.
    ///
    /// # Errors
    /// As [`Self::get`].
    pub fn get_with(
        &self,
        caller: &Authenticated,
        session_id: &str,
        surface: Surface,
    ) -> Result<Arc<SessionEntry>, KrishivError> {
        self.get_observed(caller, session_id, None, surface)
    }

    fn get_observed(
        &self,
        caller: &Authenticated,
        session_id: &str,
        observed: Option<&str>,
        surface: Surface,
    ) -> Result<Arc<SessionEntry>, KrishivError> {
        let key = Self::key(caller, session_id);
        if let Some(entry) = self.lookup(&key, caller, observed, surface)? {
            return Ok(entry);
        }
        let closed = self.lock().closed.contains(&key);
        Err(if closed {
            InvalidHandleSessionClosed {
                handle: session_id.to_owned(),
            }
            .into()
        } else {
            InvalidHandleSessionNotFound {
                handle: session_id.to_owned(),
            }
            .into()
        })
    }

    /// The kept statement-API session the caller saw as `observed`. Looks up only: a session
    /// that is gone is never made again (ADR 0067, NB-E3).
    ///
    /// # Errors
    /// `INVALID_HANDLE.SESSION_CLOSED` for one that ended; `INVALID_HANDLE.SESSION_CHANGED` for
    /// another server-side id, or an id this process does not hold for the caller.
    pub(crate) fn get_kept(
        &self,
        caller: &Authenticated,
        session_id: &str,
        observed: &str,
    ) -> Result<Arc<SessionEntry>, KrishivError> {
        self.get_observed(caller, session_id, Some(observed), Surface::Statement)
            .map_err(|e| {
                if e.error_class().name() == "INVALID_HANDLE.SESSION_NOT_FOUND" {
                    InvalidHandleSessionChanged {
                        handle: session_id.to_owned(),
                    }
                    .into()
                } else {
                    e
                }
            })
    }

    /// The live session, if there is one, without any check (Spark's
    /// `getIsolatedSessionIfPresent`). Counts as an access.
    #[must_use]
    pub fn get_if_present(
        &self,
        caller: &Authenticated,
        session_id: &str,
    ) -> Option<Arc<SessionEntry>> {
        let key = Self::key(caller, session_id);
        let mut retired = None;
        let entry = self.live_locked(&mut self.lock(), &key, caller, &mut retired);
        Self::close_retired(retired);
        entry
    }

    /// Releases session `session_id` of `caller` (`ReleaseSession`): it
    /// leaves the map, its id is tombstoned unless `allow_reconnect`, its
    /// operations are cancelled and it is closed (its queries cancelled). An unknown id is a no-op. Returns
    /// the released session's server-side id.
    pub fn release(
        &self,
        caller: &Authenticated,
        session_id: &str,
        allow_reconnect: bool,
    ) -> Option<String> {
        // Keyed by the owner alone: releasing ends the session whatever role
        // it was built with.
        let key = Self::key(caller, session_id);
        let entry = {
            let mut inner = self.lock();
            let Some(entry) = Self::remove_locked(&mut inner, &key) else {
                let foreign = Self::foreign_locked(&inner, &key);
                drop(inner);
                if foreign {
                    write_foreign_record(caller, "session", Surface::Connect);
                }
                return None;
            };
            if !allow_reconnect {
                inner.closed.insert(key.clone(), self.limits.tombstones);
            }
            entry
        };
        Some(self.close_released(&key, &entry, false))
    }

    /// [`Self::release`] without reconnect, only while `entry` is still the session of this id:
    /// compared and removed under one lock, so a session made under the id after the caller
    /// looked `entry` up is never ended. `false` if it was not.
    pub(crate) fn release_observed(
        &self,
        caller: &Authenticated,
        session_id: &str,
        entry: &Arc<SessionEntry>,
    ) -> bool {
        let key = Self::key(caller, session_id);
        {
            let mut inner = self.lock();
            let same = inner
                .live
                .get(&key)
                .is_some_and(|live| Arc::ptr_eq(live, entry));
            if !same || Self::remove_locked(&mut inner, &key).is_none() {
                return false;
            }
            inner.closed.insert(key.clone(), self.limits.tombstones);
        }
        self.close_released(&key, entry, false);
        true
    }

    /// Whether `owner` has the live session `session_id` (P3-T101 §2 H5). Not an
    /// access: unlike [`Self::get_if_present`] it does not stamp the session, so a
    /// caller that polls (Flight SQL's sweep) keeps no session from the idle
    /// timeout. Whatever role the session was built with.
    #[must_use]
    pub fn is_live(&self, owner: &SessionOwner, session_id: &str) -> bool {
        let key = Key {
            owner: owner.clone(),
            session_id: session_id.to_owned(),
        };
        self.lock().live.contains_key(&key)
    }

    /// Releases `owner`'s session `session_id` as [`Self::release`] does, for a
    /// caller outside any request (Flight SQL's sweep and provisional sessions,
    /// P3-T101 §2 H5, §3.2): keyed by the owner, it needs no `Authenticated`,
    /// writes no foreign-id record for an id it does not find, and tombstones as
    /// abandoned only the reattachable operations it cancels (one that is not
    /// can never be reattached). Returns the released session's server-side id.
    pub fn release_owned(
        &self,
        owner: &SessionOwner,
        session_id: &str,
        allow_reconnect: bool,
    ) -> Option<String> {
        let key = Key {
            owner: owner.clone(),
            session_id: session_id.to_owned(),
        };
        let entry = {
            let mut inner = self.lock();
            let entry = Self::remove_locked(&mut inner, &key)?;
            if !allow_reconnect {
                inner.closed.insert(key.clone(), self.limits.tombstones);
            }
            entry
        };
        Some(self.close_released(&key, &entry, true))
    }

    /// Removes `owner`'s session `session_id` again when its first statement was refused after
    /// the session was made for it: only while the map still holds `entry`, no other statement or
    /// operation uses it and no answer named it. No tombstone: no client was told of it.
    pub(crate) fn release_unused(
        &self,
        owner: &SessionOwner,
        session_id: &str,
        entry: &Arc<SessionEntry>,
    ) {
        let key = Key {
            owner: owner.clone(),
            session_id: session_id.to_owned(),
        };
        {
            let mut inner = self.lock();
            let unused = inner.live.get(&key).is_some_and(|live| {
                Arc::ptr_eq(live, entry)
                    && live.statements.load(Ordering::Acquire) == 1
                    && !live.statement_answered()
                    && live.operations.is_empty()
            });
            if !unused || Self::remove_locked(&mut inner, &key).is_none() {
                return;
            }
        }
        self.close_released(&key, entry, true);
    }

    /// Closes `entry`, which left the map as `key`, and tombstones the operations
    /// it cancelled as abandoned (Spark's `removeAllExecutionsForSession`): all of
    /// them, or with `reattachable_only` those a client could reattach to.
    /// Returns its server-side id.
    fn close_released(&self, key: &Key, entry: &SessionEntry, reattachable_only: bool) -> String {
        let id = entry.server_side_id().to_owned();
        let ops: Vec<_> = entry
            .close()
            .into_iter()
            .filter(|op| !reattachable_only || op.reattachable())
            .collect();
        if !ops.is_empty() {
            let mut inner = self.lock();
            for op in ops {
                inner.abandoned.insert(
                    OpKey {
                        session: key.clone(),
                        operation: op.id().clone(),
                    },
                    self.limits.abandoned_tombstones,
                );
            }
        }
        id
    }

    /// Whether operation `operation_id` of session `session_id` was
    /// abandoned (a reattach answers `INVALID_HANDLE.OPERATION_ABANDONED`).
    #[must_use]
    pub fn is_abandoned(
        &self,
        caller: &Authenticated,
        session_id: &str,
        operation_id: &str,
    ) -> bool {
        let Ok(operation) = QueryId::parse(operation_id) else {
            return false;
        };
        let key = OpKey {
            session: Self::key(caller, session_id),
            operation,
        };
        self.lock().abandoned.contains(&key)
    }

    /// Spark's periodic maintenance of executions
    /// (`SparkConnectExecutionManager.periodicMaintenance`, v4.3.0 lines
    /// 342-362): a sender past its deadline is detached first (its client
    /// may have stopped reading, so its stream is never polled again), then
    /// every reattachable operation with no stream attached for `timeout`
    /// is tombstoned as abandoned, removed and closed (its query
    /// interrupted, its responses and budgets returned). Returns how many.
    pub fn abandon_detached(&self, timeout: Duration) -> usize {
        let sessions: Vec<(Key, Arc<SessionEntry>)> = self
            .lock()
            .live
            .iter()
            .map(|(k, e)| (k.clone(), Arc::clone(e)))
            .collect();
        let mut abandoned = 0;
        for (key, entry) in sessions {
            for op in entry.operations().all() {
                op.replay().expire_sender(std::time::Instant::now());
                if self.abandon(&key, &entry, &op, timeout) {
                    abandoned += 1;
                }
            }
        }
        abandoned
    }

    /// Abandons `op` of session `key` if it has had no stream attached for
    /// `timeout` and is still registered: under the manager's lock it is
    /// interrupted (its final state decided), removed (which records that
    /// state) and tombstoned; it is closed after the lock is released, so
    /// its buffered responses are not freed under it. One a release removed first
    /// is left alone (Spark's `removeExecuteHolder` returns before the
    /// tombstone for a holder no longer in `executions`), so its reattach
    /// answers `OPERATION_NOT_FOUND`. Whether it was abandoned.
    fn abandon(
        &self,
        key: &Key,
        entry: &SessionEntry,
        op: &Arc<Operation>,
        timeout: Duration,
    ) -> bool {
        let expired = op
            .replay()
            .detached_since()
            .is_some_and(|since| since.elapsed() >= timeout);
        if !expired {
            return false;
        }
        {
            // The close, the removal (under the operations' lock, as a
            // release takes it) and the tombstone are one step under the
            // manager's lock: a racing reattach that no longer finds the
            // operation reads `is_abandoned` after it, so it finds it
            // abandoned rather than unknown (Spark's lines 158-166). One a
            // release removed first is left alone. Interrupted before it is
            // removed, so the state it is remembered with is the one the
            // compare-and-swap left (a query that finished just before stays
            // `SUCCEEDED`). Lock order: manager, then operations (as
            // `sweep`).
            let mut inner = self.lock();
            let registered = entry
                .operations()
                .get(op.id().as_str())
                .is_some_and(|o| Arc::ptr_eq(&o, op));
            if !registered {
                return false;
            }
            op.cancel();
            if !entry.operations().remove(op) {
                return false;
            }
            #[cfg(test)]
            crate::execute::hooks::abandon_recorded(op);
            inner.abandoned.insert(
                OpKey {
                    session: key.clone(),
                    operation: op.id().clone(),
                },
                self.limits.abandoned_tombstones,
            );
        }
        // A reattach between the expiry check and this close is closed with
        // it (its retry sees OPERATION_ABANDONED): Spark's
        // `periodicMaintenance` has the same window.
        op.close();
        tracing::info!(
            target: "krishiv::connect",
            operation = op.id().as_str(),
            "abandoned a detached Connect operation"
        );
        true
    }

    /// Releases every session idle past the timeout, running no query and
    /// holding no live operation (Spark's periodic maintenance; Krishiv also
    /// keeps a session whose query or response stream is still live). Returns how many it released.
    pub fn sweep(&self) -> usize {
        let Some(timeout) = self.limits.idle_timeout else {
            return 0;
        };
        let timeout = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        let now = self.now_ms();
        let expired: Vec<Arc<SessionEntry>> = {
            let mut inner = self.lock();
            let keys: Vec<Key> = inner
                .live
                .iter()
                .filter(|(_, e)| {
                    // The statement count first: once it reads zero (`Acquire`, paired with
                    // `StatementUse::drop`), the access time that statement stored is visible.
                    e.statements.load(Ordering::Acquire) == 0
                        && e.last_access
                            .load(Ordering::Relaxed)
                            .saturating_add(timeout)
                            <= now
                        && e.session.running_queries() == 0
                        && e.operations.is_empty()
                })
                .map(|(k, _)| k.clone())
                .collect();
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                if let Some(entry) = Self::remove_locked(&mut inner, &key) {
                    inner.closed.insert(key, self.limits.tombstones);
                    out.push(entry);
                }
            }
            out
        };
        for entry in &expired {
            tracing::info!(
                target: "krishiv::connect",
                session = entry.server_side_id(),
                "released an idle Connect session"
            );
            // It holds no operation (checked above).
            entry.close();
        }
        expired.len()
    }

    /// Closes every live session (shutdown): each one's operations and
    /// queries are cancelled, and no session is created afterwards (a create answers
    /// `INVALID_HANDLE.SESSION_CLOSED`). Returns how many.
    pub fn close_all(&self) -> usize {
        let entries: Vec<Arc<SessionEntry>> = {
            let mut inner = self.lock();
            inner.shut = true;
            inner.owners.clear();
            inner.per_principal.clear();
            inner.live.drain().map(|(_, e)| e).collect()
        };
        for entry in &entries {
            entry.close();
        }
        entries.len()
    }

    /// The running queries plus the active operations (still running, or
    /// read by an attached client) of all live sessions: zero once nothing
    /// is left to finish (shutdown waits for it). A detached operation that
    /// has ended does not count; closing its session releases it.
    #[must_use]
    pub fn busy(&self) -> usize {
        let entries: Vec<Arc<SessionEntry>> = self.lock().live.values().map(Arc::clone).collect();
        entries
            .iter()
            .map(|e| e.session.running_queries() + e.operations.active())
            .sum()
    }

    /// The work this manager's sessions hold: [`Self::busy`] plus their queries that wait for
    /// admission. A queued query of an operation already counts as that operation, so per session
    /// the larger of the two counts is taken. Like `busy`, a running Connect query counts as a
    /// query and as its operation: only zero is exact.
    #[must_use]
    pub fn held(&self) -> usize {
        let entries: Vec<Arc<SessionEntry>> = self.lock().live.values().map(Arc::clone).collect();
        entries
            .iter()
            .map(|e| {
                // Queued before running: a query admitted in between is counted, never missed.
                let queued = e.session.queued_queries();
                e.operations.active().max(queued) + e.session.running_queries()
            })
            .sum()
    }

    /// The running queries of all live sessions.
    #[must_use]
    pub fn running_queries(&self) -> usize {
        let entries: Vec<Arc<SessionEntry>> = self.lock().live.values().map(Arc::clone).collect();
        entries.iter().map(|e| e.session.running_queries()).sum()
    }

    /// Live sessions and tombstones.
    #[must_use]
    pub fn counts(&self) -> ManagerCounts {
        let inner = self.lock();
        ManagerCounts {
            live: inner.live.len(),
            tombstones: inner.closed.stamp.len(),
        }
    }

    /// The live entry for `key` built for `caller`'s role, checked against
    /// `observed`.
    fn lookup(
        &self,
        key: &Key,
        caller: &Authenticated,
        observed: Option<&str>,
        surface: Surface,
    ) -> Result<Option<Arc<SessionEntry>>, KrishivError> {
        let mut retired = None;
        let found = {
            let mut inner = self.lock();
            match self.live_locked(&mut inner, key, caller, &mut retired) {
                Some(e) => Ok(Some(e)),
                // Held by another owner: refused as unknown.
                None if Self::foreign_locked(&inner, key) => {
                    Err(KrishivError::from(InvalidHandleSessionNotFound {
                        handle: key.session_id.clone(),
                    }))
                }
                None => Ok(None),
            }
        };
        Self::close_retired(retired);
        let Some(entry) = found.map_err(|e| audit_foreign(caller, "session", surface, e))? else {
            return Ok(None);
        };
        Self::check_observed(key, &entry, observed)?;
        Ok(Some(entry))
    }

    /// Whether another owner holds `key`'s session id.
    fn foreign_locked(inner: &Inner, key: &Key) -> bool {
        inner
            .owners
            .get(&key.session_id)
            .is_some_and(|o| *o != key.owner)
    }

    /// Writes the denial record of ADR 0046 §3b when `operation_id`, unknown in
    /// `caller`'s session, is a live operation of another owner's session (the
    /// caller is answered as for an unknown id either way: `ReattachExecute`,
    /// `ReleaseExecute`, `Interrupt` by id). It looks through every live
    /// session (at most `krishiv.connect.maxSessions`), and runs on every
    /// unknown operation id, which includes a normal client's reattach or
    /// release after its operation finished.
    pub fn audit_foreign_operation(&self, caller: &Authenticated, operation_id: &str) {
        let owner = SessionOwner::of(caller);
        let others: Vec<Arc<SessionEntry>> = self
            .lock()
            .live
            .iter()
            .filter(|(k, _)| k.owner != owner)
            .map(|(_, e)| Arc::clone(e))
            .collect();
        if others
            .iter()
            .any(|e| e.operations().get(operation_id).is_some())
        {
            write_foreign_record(caller, "operation", Surface::Connect);
        }
    }

    fn check_observed(
        key: &Key,
        entry: &SessionEntry,
        observed: Option<&str>,
    ) -> Result<(), KrishivError> {
        match observed {
            Some(seen) if seen != entry.server_side_id() => Err(InvalidHandleSessionChanged {
                handle: key.session_id.clone(),
            }
            .into()),
            _ => Ok(()),
        }
    }

    /// The caps, checked before a session is built. A racing create that
    /// inserted the key since the lookup is returned instead: reusing it
    /// takes no slot, so the caps must not refuse it.
    fn check_create(
        &self,
        key: &Key,
        caller: &Authenticated,
        surface: Surface,
    ) -> Result<Option<Arc<SessionEntry>>, KrishivError> {
        let mut retired = None;
        let checked = {
            let mut inner = self.lock();
            match self.live_locked(&mut inner, key, caller, &mut retired) {
                Some(existing) => Ok(Some(existing)),
                None => Self::check_create_locked(&mut inner, key, &self.limits).map(|()| None),
            }
        };
        Self::close_retired(retired);
        checked.map_err(|e| audit_foreign(caller, "session", surface, e))
    }

    fn check_create_locked(
        inner: &mut Inner,
        key: &Key,
        limits: &SessionLimits,
    ) -> Result<(), KrishivError> {
        // Shutting down: a handler that passed the drain check before
        // `close_all` must not leave a session nothing will close.
        if inner.shut || inner.closed.contains(key) {
            return Err(InvalidHandleSessionClosed {
                handle: key.session_id.clone(),
            }
            .into());
        }
        if Self::foreign_locked(inner, key) {
            return Err(InvalidHandleSessionNotFound {
                handle: key.session_id.clone(),
            }
            .into());
        }
        if inner.live.len() >= limits.max_sessions {
            return Err(KrishivSessionLimit {
                limit_name: "krishiv.connect.maxSessions".to_owned(),
                limit: limits.max_sessions.to_string(),
            }
            .into());
        }
        let full = inner
            .per_principal
            .get(&key.owner.cap_key())
            .and_then(|count| count.full(key.owner.acting_app(), limits.max_sessions_per_principal))
            // A cap of 0 admits nobody, counted or not.
            .or_else(|| (limits.max_sessions_per_principal == 0).then_some(0));
        if let Some(limit) = full {
            return Err(KrishivSessionLimit {
                limit_name: "krishiv.connect.maxSessionsPerPrincipal".to_owned(),
                limit: limit.to_string(),
            }
            .into());
        }
        Ok(())
    }

    /// Publishes `entry` under `key` and counts it against its principal's cap; the
    /// reverse of [`Self::remove_locked`].
    fn add_locked(inner: &mut Inner, key: &Key, entry: &Arc<SessionEntry>) {
        inner.live.insert(key.clone(), Arc::clone(entry));
        inner
            .owners
            .insert(key.session_id.clone(), key.owner.clone());
        inner
            .per_principal
            .entry(key.owner.cap_key())
            .or_default()
            .add(key.owner.acting_app());
    }

    fn remove_locked(inner: &mut Inner, key: &Key) -> Option<Arc<SessionEntry>> {
        let entry = inner.live.remove(key)?;
        inner.owners.remove(&key.session_id);
        let cap = key.owner.cap_key();
        if let Some(count) = inner.per_principal.get_mut(&cap) {
            count.remove(key.owner.acting_app());
            if count.total == 0 {
                inner.per_principal.remove(&cap);
            }
        }
        Some(entry)
    }
}

mod clone;

/// `error` unchanged, after the ADR 0046 §3b denial record when it is the
/// `INVALID_HANDLE.SESSION_NOT_FOUND` of an id another owner holds (the only
/// `SESSION_NOT_FOUND` [`SessionManager::lookup`] and the create checks give),
/// on a request of `surface`.
fn audit_foreign(
    caller: &Authenticated,
    handle: &'static str,
    surface: Surface,
    error: KrishivError,
) -> KrishivError {
    if error.error_class().name() == "INVALID_HANDLE.SESSION_NOT_FOUND" {
        write_foreign_record(caller, handle, surface);
    }
    error
}

/// The `krishiv::audit` record of a refused id another principal holds: who
/// asked, on which surface, and what kind of id, never the id's owner.
fn write_foreign_record(caller: &Authenticated, handle: &'static str, surface: Surface) {
    tracing::warn!(
        target: "krishiv::audit",
        principal = %caller.principal.name,
        method = caller.method.as_str(),
        role = caller.role.map_or("none", Role::as_str),
        delegated_by = caller.principal.delegated_by.as_deref(),
        actor = caller.principal.actor.as_deref(),
        acting_app = caller.principal.acting_app.as_deref(),
        surface = surface.as_str(),
        handle,
        "refused an id another principal holds, answered as unknown"
    );
}

/// Refuses a confirmed program's session where no session-open check is set (MCP-E3): only the platform's
/// answer gives such a session its identity. The server's start refuses that configuration; this holds for an
/// embedder's own manager.
fn refuse_unchecked_program(caller: &Authenticated) -> Result<(), KrishivError> {
    if caller.program.is_none() {
        return Ok(());
    }
    tracing::warn!(
        target: "krishiv::connect",
        "a confirmed program asked for a session on a server without a session-open check; refused"
    );
    Err(KrishivComputeAccessCheckUnavailable {
        compute_id: String::new(),
    }
    .into())
}

#[cfg(test)]
mod tests;

/// The principal as the Python UDF runtime and the function catalog tell it apart: a user and a service of
/// one name are two principals (the persisted-function owner and the untenanted key).
pub(crate) fn principal_id(caller: &Authenticated) -> String {
    let kind = match caller.principal.kind {
        PrincipalKind::User => "user",
        PrincipalKind::Service => "service",
        _ => "other",
    };
    format!("{kind}:{}", caller.principal.name)
}
