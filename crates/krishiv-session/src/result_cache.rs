// SPDX-License-Identifier: Apache-2.0
//! The result cache of an engine runtime (P2-T094, `design/P2-T094-result-cache.md`; per runtime
//! since design P2-E1: sessions built alone share one process-wide store, a supplied runtime owns
//! its own, ADR 0037 §6 update).
//!
//! With `krishiv.resultCache.enabled` a query's rows are kept for later runs of the same query by
//! any session of the runtime: the key is [`CacheKey`] (normalized plan hash, pinned versions,
//! principal, policy version, resolution configuration) plus the identity of every permanent
//! table the plan reads and a digest of its files' names, sizes and versions, listed when the
//! query starts. A file changed, added or removed outside the engine is therefore another key;
//! the run reads the very files the key was built from. Only a plan that reads permanent catalog tables alone and calls no
//! non-deterministic function is cached; a temporary view, an in-memory registration or a read by
//! path is session-local or unversioned and is never stored here.
//!
//! Entries expire after `krishiv.resultCache.ttl` and are dropped at once by the calls that drop
//! relation-cache entries (`REFRESH TABLE`, `CLEAR CACHE`, every engine write to a table they
//! read). The byte cap is `krishiv.resultCache.maxBytes` (cluster scope: one cap for one shared store),
//! held outside the query memory pool: the
//! store is shared by sessions and outlives their pools. A fill guarded by the store's generation
//! (taken before the query is analyzed) is dropped if an invalidation ran meanwhile.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use futures::Stream;
use krishiv_common::config::{
    Config, ConfigValue, RESULT_CACHE_ENABLED, RESULT_CACHE_MAX_BYTES, RESULT_CACHE_TTL,
};
use krishiv_common::error::KrishivError;
use krishiv_plan::cache::CacheKey;
use krishiv_plan::{Expr, ExprNode, LogicalPlan, PlanNode, ReadSource, ResolvedExpr};

use crate::dataframe::Analysis;
use crate::events::SecurableRef;
use crate::session::{QueryEnv, RecordBatchStream, Session};
use crate::store::CatalogStore as _;
use crate::table_commands::TableName;

/// The identity of a permanent table's data: a drop and re-create changes `created_ms`, a moved
/// table changes `location`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct TableId {
    namespace: String,
    name: String,
    location: PathBuf,
    created_ms: i64,
}

/// A result-cache key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ResultKey {
    plan: CacheKey,
    tables: Vec<TableId>,
    /// The digest of the tables' files as listed for this query
    /// (`QueryCatalog::list_known_files`): a change made outside the engine is another key.
    files: u128,
    /// Every setting the session has set, but the cache's own: a setting can change a read or an
    /// execution in ways the analysis configuration of `plan` does not carry (a legacy flag, a
    /// read policy, `krishiv.deterministicOrder`), and listing the ones that do would miss one.
    /// Another value of any of them is another key.
    settings: Vec<(String, String)>,
}

/// The settings that do not segment the cache: its own.
fn is_cache_setting(key: &str) -> bool {
    key.starts_with("krishiv.resultCache.")
}

/// Every explicitly set setting of `config` but the cache's own, sorted.
fn key_settings(config: &Config) -> Vec<(String, String)> {
    let mut all: Vec<(String, String)> = config
        .explicit_registered()
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .chain(
            config
                .explicit_unregistered()
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v.to_owned())),
        )
        .filter(|(k, _)| !is_cache_setting(k))
        .collect();
    all.sort();
    all
}

/// The least a stored result is charged: the entry, its key and its table list.
const ENTRY_OVERHEAD: usize = 1024;

/// The settings of a query's configuration snapshot.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Settings {
    pub(crate) ttl: Duration,
    pub(crate) max_bytes: usize,
}

impl Settings {
    /// `Some` when `krishiv.resultCache.enabled` is set in `config`.
    pub(crate) fn of(config: &Config) -> Option<Self> {
        let enabled = config
            .get(&RESULT_CACHE_ENABLED)
            .and_then(ConfigValue::as_bool)
            .unwrap_or(false);
        enabled.then(|| Self {
            ttl: config
                .get(&RESULT_CACHE_TTL)
                .and_then(ConfigValue::as_duration)
                .unwrap_or(Duration::from_secs(24 * 60 * 60)),
            max_bytes: usize::try_from(
                config
                    .get(&RESULT_CACHE_MAX_BYTES)
                    .and_then(ConfigValue::as_size)
                    .unwrap_or(64 << 20),
            )
            .unwrap_or(usize::MAX),
        })
    }
}

#[derive(Debug)]
struct Entry {
    batches: Vec<RecordBatch>,
    stored: Instant,
    /// The `krishiv.resultCache.ttl` the entry was stored under (`0s`: never).
    ttl: Duration,
    bytes: usize,
    /// The lower-case names of the tables read (`namespace.name` and `name`).
    tables: Vec<String>,
    /// What the producing run read, reported again by a replay.
    reads: Arc<[SecurableRef]>,
}

#[derive(Debug, Default)]
struct State {
    entries: HashMap<ResultKey, Entry>,
    bytes: usize,
}

/// The store: one per process, see [`global`].
#[derive(Debug, Default)]
pub(crate) struct ResultCache {
    state: Mutex<State>,
    /// Served from the store, run because nothing usable was stored, stored, and dropped by an
    /// invalidation (counted per entry); for the process's whole life.
    hits: AtomicU64,
    misses: AtomicU64,
    stores: AtomicU64,
    invalidated: AtomicU64,
    /// Bumped by every invalidation, so a fill that started before one is not stored after it.
    generation: AtomicU64,
}

/// The process-wide store, shared by every session built without a runtime
/// (design P2-E1: a supplied runtime owns a store of its own,
/// [`crate::EngineRuntime`]).
pub(crate) fn global() -> &'static Arc<ResultCache> {
    static GLOBAL: OnceLock<Arc<ResultCache>> = OnceLock::new();
    GLOBAL.get_or_init(Arc::default)
}

/// The heap size of the reads an entry keeps.
fn reads_bytes(reads: &[SecurableRef]) -> usize {
    let text = |s: &Option<String>| s.as_ref().map_or(0, String::len);
    reads
        .iter()
        .map(|r| {
            size_of::<SecurableRef>()
                + r.kind.len()
                + r.name.len()
                + r.privilege.len()
                + r.columns
                    .iter()
                    .map(|c| size_of::<String>() + c.len())
                    .sum::<usize>()
                + [&r.catalog, &r.schema, &r.table, &r.format]
                    .into_iter()
                    .chain([
                        &r.table_uuid,
                        &r.snapshot_id,
                        &r.reference,
                        &r.outcome,
                        &r.location,
                    ])
                    .map(text)
                    .sum::<usize>()
        })
        .sum()
}

impl ResultCache {
    /// The generation to take before a query is analyzed.
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// The batches stored under `key` that are younger than `ttl` (`0s`: never expire), and
    /// their age. An expired entry is dropped.
    pub(crate) fn lookup(
        &self,
        key: &ResultKey,
        ttl: Duration,
    ) -> Option<(Vec<RecordBatch>, Duration, Arc<[SecurableRef]>)> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(entry) = state.entries.get(key) else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        let age = entry.stored.elapsed();
        if !ttl.is_zero() && age >= ttl {
            if let Some(gone) = state.entries.remove(key) {
                state.bytes = state.bytes.saturating_sub(gone.bytes);
            }
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        self.hits.fetch_add(1, Ordering::Relaxed);
        state
            .entries
            .get(key)
            .map(|e| (e.batches.clone(), age, Arc::clone(&e.reads)))
    }

    /// `(entries, bytes, hits, misses, stores, invalidated)` now.
    pub(crate) fn stats(&self) -> (usize, usize, u64, u64, u64, u64) {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        (
            state.entries.len(),
            state.bytes,
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
            self.stores.load(Ordering::Relaxed),
            self.invalidated.load(Ordering::Relaxed),
        )
    }

    /// The age of the entry for `key` if it would be served (no batches copied).
    pub(crate) fn age(&self, key: &ResultKey, ttl: Duration) -> Option<Duration> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let age = state.entries.get(key)?.stored.elapsed();
        (ttl.is_zero() || age < ttl).then_some(age)
    }

    /// Stores `batches` under `key` unless an invalidation ran after `generation`, they exceed
    /// `max_bytes`, or they would not fit once the oldest entries are dropped. Returns whether
    /// they were stored.
    #[expect(
        clippy::too_many_arguments,
        reason = "one value per thing the stored entry is checked against or keeps"
    )]
    pub(crate) fn insert(
        &self,
        key: ResultKey,
        batches: Vec<RecordBatch>,
        bytes: usize,
        generation: u64,
        max_bytes: usize,
        ttl: Duration,
        reads: Arc<[SecurableRef]>,
    ) -> bool {
        // An empty result still costs its entry: bounded by the cap, the count stays bounded.
        // What the entry keeps of the query's reads is held with its rows.
        let bytes = bytes
            .saturating_add(reads_bytes(&reads))
            .max(ENTRY_OVERHEAD);
        if bytes > max_bytes {
            return false;
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if self.generation.load(Ordering::Acquire) != generation {
            return false;
        }
        // Expired entries go first: nothing else would free one nobody asks for again.
        let mut freed = 0;
        state.entries.retain(|_, e| {
            let expired = !e.ttl.is_zero() && e.stored.elapsed() >= e.ttl;
            if expired {
                freed += e.bytes;
            }
            !expired
        });
        state.bytes = state.bytes.saturating_sub(freed);
        if let Some(old) = state.entries.remove(&key) {
            state.bytes = state.bytes.saturating_sub(old.bytes);
        }
        while state.bytes.saturating_add(bytes) > max_bytes {
            let Some(oldest) = state
                .entries
                .iter()
                .min_by_key(|(_, e)| e.stored)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(gone) = state.entries.remove(&oldest) {
                state.bytes = state.bytes.saturating_sub(gone.bytes);
            }
        }
        let tables = key
            .tables
            .iter()
            .flat_map(|t| {
                [
                    krishiv_types::fold_name(&format!("{}.{}", t.namespace, t.name)),
                    krishiv_types::fold_name(&t.name),
                ]
            })
            .collect();
        state.bytes += bytes;
        self.stores.fetch_add(1, Ordering::Relaxed);
        state.entries.insert(
            key,
            Entry {
                batches,
                stored: Instant::now(),
                ttl,
                bytes,
                tables,
                reads,
            },
        );
        true
    }

    /// Drops every entry that read the table `name` (`table` or `namespace.table`, any case).
    pub(crate) fn invalidate_table(&self, name: &str) {
        let lowered = krishiv_types::fold_name(name);
        let short = lowered.rsplit('.').next().unwrap_or(&lowered).to_owned();
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        self.generation.fetch_add(1, Ordering::AcqRel);
        let mut freed = 0;
        let before = state.entries.len();
        state.entries.retain(|_, e| {
            let hit = e.tables.iter().any(|t| *t == lowered || *t == short);
            if hit {
                freed += e.bytes;
            }
            !hit
        });
        self.invalidated
            .fetch_add((before - state.entries.len()) as u64, Ordering::Relaxed);
        state.bytes = state.bytes.saturating_sub(freed);
    }

    /// Drops the entries that read a table whose directory contains `path` or lies inside it:
    /// a write by path (`df.write().parquet(dir)`) into a table's files changes what it reads.
    pub(crate) fn invalidate_path(&self, path: &std::path::Path) {
        // Both sides in one form: the write's path has its links resolved, a table's location is
        // as it was stored (it may be relative or go through a link).
        let resolved =
            |p: &std::path::Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_owned());
        let path = resolved(path);
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        self.generation.fetch_add(1, Ordering::AcqRel);
        let mut freed = 0;
        let before = state.entries.len();
        state.entries.retain(|k, e| {
            let hit = k.tables.iter().any(|t| {
                let location = resolved(&t.location);
                location.starts_with(&path) || path.starts_with(&location)
            });
            if hit {
                freed += e.bytes;
            }
            !hit
        });
        self.invalidated
            .fetch_add((before - state.entries.len()) as u64, Ordering::Relaxed);
        state.bytes = state.bytes.saturating_sub(freed);
    }

    /// Drops every entry.
    pub(crate) fn clear(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        self.generation.fetch_add(1, Ordering::AcqRel);
        self.invalidated
            .fetch_add(state.entries.len() as u64, Ordering::Relaxed);
        state.entries.clear();
        state.bytes = 0;
    }

    /// Entries held, for tests.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entries
            .len()
    }
}

/// What a plan reads and calls, for eligibility.
#[derive(Default)]
pub(crate) struct Found {
    tables: Vec<Vec<String>>,
    files: bool,
    /// A call whose value is not a function of the data: a non-deterministic function, a clock or
    /// session function (the registry marks `current_timestamp` deterministic because Spark folds
    /// it per query), or a session-registered UDF (its identity is a name and a version the
    /// implementer chooses, not the code).
    pub(crate) nondeterministic: bool,
    pub(crate) session_udf: bool,
    /// The plan observes metrics (`Dataset.observe`): every action must run it, so its
    /// observation completes.
    pub(crate) observed: bool,
}

/// The functions that return a clock, the session or the environment: constant within a query,
/// different between runs, and marked deterministic by the registry.
const RUN_DEPENDENT: &[&str] = &[
    "current_timestamp",
    "now",
    "current_date",
    "curdate",
    "current_time",
    "localtimestamp",
    "localtime",
    "current_timezone",
    "current_user",
    "user",
    "session_user",
    "current_catalog",
    "current_database",
    "current_schema",
    "current_path",
    "version",
    "uuid",
    "reflect",
    "java_method",
    "try_reflect",
    "input_file_block_start",
    "input_file_block_length",
];

pub(crate) fn survey(plan: &Arc<LogicalPlan>) -> Found {
    enum Step<'a> {
        Plan(&'a Arc<LogicalPlan>),
        Expr(&'a Arc<Expr>),
    }
    let mut found = Found::default();
    // A plan or an expression several parents share is looked at once: a plan that shares its
    // inputs level by level has exponentially many paths.
    let mut plans = HashSet::new();
    let mut exprs = HashSet::new();
    let mut stack = vec![Step::Plan(plan)];
    while let Some(step) = stack.pop() {
        match step {
            Step::Plan(p) => {
                if !plans.insert(Arc::as_ptr(p)) {
                    continue;
                }
                if matches!(&p.node, PlanNode::CollectMetrics { .. }) {
                    found.observed = true;
                }
                // A refresh of the table's AI index changes the answer and
                // not the table.
                if matches!(
                    &p.node,
                    PlanNode::VectorSearch { .. } | PlanNode::KeywordSearch { .. }
                ) {
                    found.nondeterministic = true;
                }
                // Python UDFs that are relations, not calls.
                if matches!(
                    &p.node,
                    PlanNode::MapPartitions { .. }
                        | PlanNode::GroupMap { .. }
                        | PlanNode::CoGroupMap { .. }
                        | PlanNode::PythonTableFunction { .. }
                ) {
                    found.session_udf = true;
                }
                // An unseeded sample draws its seed per physical plan.
                if let PlanNode::Sample { seed: None, .. } = &p.node {
                    found.nondeterministic = true;
                }
                if let PlanNode::Scan(s) = &p.node {
                    match &s.source {
                        ReadSource::Table { name, .. } => found.tables.push(name.clone()),
                        // Content-addressed input: no file or table dependency.
                        ReadSource::Local(_) => {}
                        // Files by path, and any source added later, are assumed
                        // to read files.
                        _ => found.files = true,
                    }
                }
                p.for_each_child(&mut |c| stack.push(Step::Plan(c)));
                p.for_each_expr(&mut |e| stack.push(Step::Expr(e)));
            }
            Step::Expr(e) => {
                if !exprs.insert(Arc::as_ptr(e)) {
                    continue;
                }
                match &e.node {
                    ExprNode::Subquery { plan, .. } => stack.push(Step::Plan(plan)),
                    ExprNode::Resolved(ResolvedExpr::Function(f)) => {
                        // `unix_timestamp()` and `to_unix_timestamp()` without an argument mean
                        // "now" and run through their own registry entry.
                        let reads_clock = f.args.is_empty()
                            && matches!(f.id.name(), "unix_timestamp" | "to_unix_timestamp");
                        if !f.deterministic || reads_clock || RUN_DEPENDENT.contains(&f.id.name()) {
                            found.nondeterministic = true;
                        }
                        if matches!(
                            f.id,
                            krishiv_plan::FunctionId::Udf { .. }
                                | krishiv_plan::FunctionId::PythonUdf { .. }
                        ) {
                            found.session_udf = true;
                        }
                    }
                    _ => {}
                }
                e.for_each_child(&mut |c| stack.push(Step::Expr(c)));
            }
        }
    }
    found
}

impl Session {
    /// The result-cache key of an analyzed query, or why it must not be cached: it reads
    /// anything but permanent catalog tables, or calls a non-deterministic function.
    pub(crate) async fn result_verdict(&self, a: &Analysis) -> Result<ResultKey, &'static str> {
        let found = survey(a.analyzed.plan.root());
        if found.observed {
            return Err("it observes metrics");
        }
        if found.files {
            return Err("it reads files by path");
        }
        if found.nondeterministic {
            return Err("it calls a non-deterministic, clock or session function");
        }
        if found.session_udf {
            return Err("it calls a session-registered function");
        }
        let mut tables = Vec::new();
        for parts in &found.tables {
            let name = TableName::resolve(parts, &self.state.catalog.current_namespace(), &a.env)
                .map_err(|_| "it reads a table that does not resolve")?;
            // A temporary table's rows belong to the session, so a read of one is not kept. The check is
            // by bare name, which also leaves out a stored table of that name in any namespace.
            if !crate::catalog::is_global_key(&name.name)
                && self
                    .state
                    .catalog
                    .exists(&name.name, a.env.analysis.conf.case_sensitive)
            {
                return Err("it reads a temporary or in-memory table");
            }
            let table = self
                .state
                .catalog
                .store
                .table(&name.namespace, &name.name)
                .ok_or("it reads a table that is not in the catalog")?;
            if table.view.is_some() {
                return Err("it reads a view that is not inlined");
            }
            // Delta resolves the latest version per query (ADR 0037): the key would not see it.
            #[cfg(feature = "delta")]
            if crate::table_commands::is_delta_table(&table) {
                return Err("it reads a Delta table");
            }
            // Nor would it see a Lance table's latest version.
            if crate::lance::handles(&table.provider) {
                return Err("it reads a Lance table");
            }
            tables.push(TableId {
                namespace: table.namespace.clone(),
                name: table.name.clone(),
                location: table.location.clone(),
                created_ms: table.created_ms,
            });
        }
        tables.sort();
        tables.dedup();
        let settings = key_settings(&a.env.config);
        let files = Box::pin(a.env.catalog.list_known_files(a.analyzed.plan.root()))
            .await
            .ok_or("its files could not be listed")?;
        Ok(ResultKey {
            plan: CacheKey::of(&a.analyzed),
            tables,
            files,
            settings,
        })
    }

    /// [`Self::result_verdict`] as an option, for the action boundary.
    pub(crate) async fn result_key(&self, a: &Analysis) -> Option<ResultKey> {
        self.result_verdict(a).await.ok()
    }

    /// The line `EXPLAIN` prints about the result cache, when it is enabled for the query.
    pub(crate) async fn result_cache_note(&self, a: &Analysis) -> Option<String> {
        let settings = settings(&a.env)?;
        let verdict = match self.result_verdict(a).await {
            Err(why) => format!("not cached: {why}"),
            Ok(key) => match self.state.runtime.results.age(&key, settings.ttl) {
                Some(age) => format!("hit (metadata_age_ms={})", age.as_millis()),
                None => "miss (the result is stored when the query has run)".to_owned(),
            },
        };
        let (entries, bytes, hits, misses, stores, invalidated) =
            self.state.runtime.results.stats();
        Some(format!(
            "{verdict}\nstore: {entries} entries, {bytes} bytes; since start: {hits} hits, {misses} misses, {stores} stored, {invalidated} invalidated"
        ))
    }
}

/// `stream`, storing its batches under `key` in `cache` when it ends cleanly.
pub(crate) fn fill(
    cache: Arc<ResultCache>,
    stream: RecordBatchStream,
    key: ResultKey,
    generation: u64,
    settings: Settings,
    reads: Arc<[SecurableRef]>,
) -> RecordBatchStream {
    Box::pin(FillStream {
        cache,
        inner: stream,
        key: Some(key),
        batches: Vec::new(),
        bytes: 0,
        generation,
        max_bytes: settings.max_bytes,
        ttl: settings.ttl,
        abandoned: false,
        reads,
    })
}

struct FillStream {
    cache: Arc<ResultCache>,
    inner: RecordBatchStream,
    key: Option<ResultKey>,
    batches: Vec<RecordBatch>,
    bytes: usize,
    generation: u64,
    max_bytes: usize,
    ttl: Duration,
    abandoned: bool,
    reads: Arc<[SecurableRef]>,
}

impl Stream for FillStream {
    type Item = Result<RecordBatch, KrishivError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                if !self.abandoned {
                    // Whole buffers, not the slice a batch shows: a sliced batch keeps its parent alive.
                    self.bytes = self.bytes.saturating_add(batch.get_array_memory_size());
                    if self.bytes > self.max_bytes {
                        // Too big to keep: stop holding it.
                        self.abandoned = true;
                        self.batches = Vec::new();
                    } else {
                        self.batches.push(batch.clone());
                    }
                }
                Poll::Ready(Some(Ok(batch)))
            }
            Poll::Ready(Some(Err(e))) => {
                self.abandoned = true;
                self.batches = Vec::new();
                Poll::Ready(Some(Err(e)))
            }
            Poll::Ready(None) => {
                if !self.abandoned
                    && let Some(key) = self.key.take()
                {
                    let batches = std::mem::take(&mut self.batches);
                    let reads = std::mem::take(&mut self.reads);
                    self.cache.insert(
                        key,
                        batches,
                        self.bytes,
                        self.generation,
                        self.max_bytes,
                        self.ttl,
                        reads,
                    );
                }
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// A stream over the stored `batches`.
pub(crate) fn replay(batches: Vec<RecordBatch>) -> RecordBatchStream {
    use futures::StreamExt as _;
    futures::stream::iter(batches.into_iter().map(Ok)).boxed()
}

/// Whether `env`'s configuration asks for the result cache.
pub(crate) fn settings(env: &QueryEnv) -> Option<Settings> {
    Settings::of(&env.config)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use arrow_array::cast::AsArray;
    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use futures::executor::block_on;

    use super::*;
    use crate::{Principal, PrincipalKind, Session};
    use std::sync::OnceLock;

    fn session_as(user: &str) -> Session {
        let s = Session::builder()
            .principal(Principal::new(user, PrincipalKind::User))
            .build()
            .unwrap();
        s.conf().set("krishiv.resultCache.enabled", "true").unwrap();
        s
    }

    fn run(s: &Session, sql: &str) -> Vec<RecordBatch> {
        block_on(async { s.sql(sql).await.unwrap().collect().await.unwrap() })
    }

    fn rows(batches: &[RecordBatch]) -> usize {
        batches.iter().map(RecordBatch::num_rows).sum()
    }

    /// The key the session would cache `sql` under, or `None` when it must not.
    fn key_of(s: &Session, sql: &str) -> Option<ResultKey> {
        let (session, sql) = (s.clone(), sql.to_owned());
        block_on(s.on_executor(async move {
            let df = session.sql(&sql).await.unwrap();
            let a = df.analysis().await.unwrap();
            Ok::<_, KrishivError>(session.result_key(&a).await)
        }))
        .unwrap()
    }

    fn cached(key: &ResultKey) -> bool {
        global().lookup(key, Duration::ZERO).is_some()
    }

    fn table(s: &Session, name: &str, values: &str) {
        run(
            s,
            &format!("CREATE TABLE {name} USING parquet AS SELECT * FROM VALUES {values} AS v(a)"),
        );
    }

    #[test]
    fn it_is_off_by_default() {
        let s = Session::new().unwrap();
        table(&s, "rc_off", "(1), (2)");
        run(&s, "SELECT a FROM rc_off");
        let key = key_of(&s, "SELECT a FROM rc_off").unwrap();
        assert!(!cached(&key));
    }

    #[test]
    fn a_query_over_a_permanent_table_is_served_from_the_cache() {
        let s = session_as("ana");
        table(&s, "rc_hit", "(1), (2), (3)");
        let key = key_of(&s, "SELECT a FROM rc_hit WHERE a > 1").unwrap();
        assert!(!cached(&key));
        assert_eq!(rows(&run(&s, "SELECT a FROM rc_hit WHERE a > 1")), 2);
        assert!(cached(&key), "the rows were stored when the stream ended");
        // The second run is a hit: the stored batches are replayed.
        assert_eq!(rows(&run(&s, "SELECT a FROM rc_hit WHERE a > 1")), 2);
    }

    #[test]
    fn a_survey_visits_a_shared_input_once() {
        // 64 levels that read their input twice have 2^64 paths.
        let mut plan = Arc::new(LogicalPlan::new(PlanNode::OneRowRelation));
        for _ in 0..64 {
            plan = Arc::new(LogicalPlan::new(PlanNode::Union {
                inputs: vec![Arc::clone(&plan), plan],
                by_name: false,
                allow_missing_columns: false,
            }));
        }
        let found = survey(&plan);
        assert!(!found.files && !found.nondeterministic && found.tables.is_empty());
    }

    /// Stores an empty result under `key`.
    #[cfg(feature = "delta")]
    fn plant_empty(key: &ResultKey) {
        // The store is shared with the tests that run beside this one: an invalidation of theirs between the two
        // calls refuses the insert, so try again; the cap must not evict their entries.
        let plant = || {
            let generation = global().generation();
            global().insert(
                key.clone(),
                Vec::new(),
                0,
                generation,
                usize::MAX,
                Duration::ZERO,
                Arc::default(),
            )
        };
        assert!((0..1_000).any(|_| plant()), "the entry was never stored");
    }

    /// An uncached frame reads its sources: it neither stores its rows nor is served stored ones.
    #[cfg(feature = "delta")]
    #[test]
    fn an_uncached_frame_neither_fills_nor_reads_the_cache() {
        let s = session_as("ana");
        table(&s, "rc_uncached", "(1), (2), (3)");
        let sql = "SELECT a FROM rc_uncached";
        let key = key_of(&s, sql).unwrap();
        let uncached = || {
            block_on(async {
                let df = s.sql(sql).await.unwrap().uncached();
                df.collect().await.unwrap()
            })
        };
        assert_eq!(rows(&uncached()), 3);
        assert!(!cached(&key), "an uncached run stored its rows");
        // A planted empty result shows who is served from the cache.
        plant_empty(&key);
        assert_eq!(rows(&run(&s, sql)), 0, "a plain run is served the entry");
        assert_eq!(rows(&uncached()), 3);
    }

    #[test]
    fn writes_refresh_and_clear_drop_the_entries_that_read_the_table() {
        let s = session_as("ana");
        table(&s, "rc_inv", "(1), (2)");
        let sql = "SELECT a FROM rc_inv";
        for step in [
            "INSERT INTO rc_inv VALUES (3)",
            "REFRESH TABLE rc_inv",
            "CLEAR CACHE",
        ] {
            // The insert adds a file, so the next step's key is another one.
            let key = key_of(&s, sql).unwrap();
            run(&s, sql);
            assert!(cached(&key), "stored before `{step}`");
            run(&s, step);
            assert!(!cached(&key), "`{step}` dropped it");
        }
        // After the insert the next run sees the new row, not the old result.
        assert_eq!(rows(&run(&s, sql)), 3);
    }

    /// Writes `rows` ids, counted from 0, to the Parquet file at `path`.
    fn write_ids(path: &std::path::Path, rows: i32) {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        let ids = Int32Array::from_iter_values(0..rows);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids)]).unwrap();
        let file = std::fs::File::create(path).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    /// A refresh of a view over files that changed reads them, whatever the cache holds.
    #[cfg(feature = "delta")]
    #[test]
    fn a_view_refresh_reads_its_changed_files_and_not_the_cache() {
        // A Delta write uses Tokio's blocking pool.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let s = session_as("ana");
        let run =
            |sql: &str| rt.block_on(async { s.sql(sql).await.unwrap().collect().await.unwrap() });
        let dir = tempfile::tempdir().unwrap();
        let (files, view) = (dir.path().join("files"), dir.path().join("mv"));
        std::fs::create_dir(&files).unwrap();
        write_ids(&files.join("a.parquet"), 2);
        run(&format!(
            "CREATE TABLE rc_view_source (id INT) USING parquet LOCATION '{}'",
            files.display()
        ));
        let query = "SELECT id FROM rc_view_source";
        let (current_catalog, current_namespace) = s.state.catalog.position_parts();
        let definition = crate::mv::store::MvDefinition {
            query: query.to_owned(),
            current_catalog,
            current_namespace,
            primary_key: Vec::new(),
            every: None,
            incremental: "auto".to_owned(),
        };
        rt.block_on(s.create_materialized_view(&["rc_view".to_owned()], definition, &view))
            .unwrap();
        let stored = format!("SELECT id FROM delta.`{}`", view.display());
        assert_eq!(rows(&run(&stored)), 2);

        write_ids(&files.join("b.parquet"), 3);
        let key = key_of(&s, query).unwrap();
        plant_empty(&key);
        assert_eq!(rows(&run(query)), 0, "a plain run is served the entry");
        run("REFRESH MATERIALIZED VIEW rc_view");
        assert_eq!(rows(&run(&stored)), 5);
    }

    /// Audit finding F-22: a file replaced, added or removed by another program is seen by the
    /// next run, without `REFRESH TABLE`; unchanged files are still a hit.
    #[test]
    fn a_file_changed_outside_the_engine_is_another_key() {
        let s = session_as("ana");
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str| dir.path().join(name);
        write_ids(&file("a.parquet"), 10);
        run(
            &s,
            &format!(
                "CREATE TABLE rc_ext (id INT) USING parquet LOCATION '{}'",
                dir.path().display()
            ),
        );
        let sql = "SELECT sum(id) AS s FROM rc_ext";
        let sum = || {
            let batches = run(&s, sql);
            batches[0]
                .column(0)
                .as_primitive::<arrow_array::types::Int64Type>()
                .value(0)
        };
        assert_eq!(sum(), 45);
        let first = key_of(&s, sql).unwrap();
        assert!(cached(&first), "the run stored its rows");
        assert_eq!(sum(), 45);
        assert_eq!(key_of(&s, sql).unwrap(), first, "unchanged files, same key");

        // Of the same size, at another time.
        let size = std::fs::metadata(file("a.parquet")).unwrap().len();
        write_ids(&file("a.parquet"), 10);
        let written = std::fs::File::options()
            .write(true)
            .open(file("a.parquet"))
            .unwrap();
        assert_eq!(written.metadata().unwrap().len(), size);
        let later = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
        written.set_modified(later).unwrap();
        drop(written);
        let rewritten = key_of(&s, sql).unwrap();
        assert_ne!(rewritten, first, "a rewritten file of the same size");

        write_ids(&file("a.parquet"), 100);
        assert_ne!(key_of(&s, sql).unwrap(), rewritten);
        assert_eq!(sum(), 4950, "a replaced file");
        write_ids(&file("b.parquet"), 10);
        assert_eq!(sum(), 4995, "an added file");
        std::fs::remove_file(file("a.parquet")).unwrap();
        assert_eq!(sum(), 45, "a removed file");
    }

    /// A frame whose last run was a hit lists the files again in its next one.
    #[test]
    fn a_frame_answered_from_the_cache_sees_a_later_change() {
        let s = session_as("ana");
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("a.parquet");
        write_ids(&file, 10);
        run(
            &s,
            &format!(
                "CREATE TABLE rc_frame (id INT) USING parquet LOCATION '{}'",
                dir.path().display()
            ),
        );
        let df = block_on(s.sql("SELECT sum(id) AS s FROM rc_frame")).unwrap();
        let sum = || {
            block_on(df.collect()).unwrap()[0]
                .column(0)
                .as_primitive::<arrow_array::types::Int64Type>()
                .value(0)
        };
        assert_eq!((sum(), sum()), (45, 45), "a miss, then a hit");
        write_ids(&file, 100);
        assert_eq!(sum(), 4950, "a replaced file");
    }

    #[test]
    fn a_write_to_another_table_leaves_the_entry() {
        let s = session_as("ana");
        table(&s, "rc_keep", "(1)");
        table(&s, "rc_other", "(1)");
        let key = key_of(&s, "SELECT a FROM rc_keep").unwrap();
        run(&s, "SELECT a FROM rc_keep");
        run(&s, "INSERT INTO rc_other VALUES (2)");
        assert!(cached(&key));
    }

    #[test]
    fn what_is_not_deterministic_or_not_permanent_is_never_cached() {
        let s = session_as("ana");
        table(&s, "rc_nd", "(1)");
        assert!(key_of(&s, "SELECT a, rand() FROM rc_nd").is_none());
        assert!(key_of(&s, "SELECT uuid() AS u FROM rc_nd").is_none());
        // A temporary view over a permanent table is inlined: the plan scans the table, so its
        // key covers the view's query and it is eligible.
        run(&s, "CREATE TEMPORARY VIEW rc_tv AS SELECT a FROM rc_nd");
        assert!(key_of(&s, "SELECT a FROM rc_tv").is_some());
        // An in-memory registration, and a view over one, are session-local.
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        s.register_batches("rc_mem", schema, vec![batch]).unwrap();
        assert!(key_of(&s, "SELECT a FROM rc_mem").is_none());
        run(&s, "CREATE TEMPORARY VIEW rc_mv AS SELECT a FROM rc_mem");
        assert!(key_of(&s, "SELECT a FROM rc_mv").is_none());
        // A read by path has no version.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p").to_str().unwrap().to_owned();
        block_on(s.table("rc_nd").write().parquet(&path)).unwrap();
        assert!(key_of(&s, &format!("SELECT * FROM parquet.`{path}`")).is_none());
        // A plain deterministic one is eligible.
        assert!(key_of(&s, "SELECT a + 1 FROM rc_nd").is_some());
    }

    #[test]
    fn an_entry_expires_after_the_ttl() {
        let s = session_as("ana");
        table(&s, "rc_ttl", "(1)");
        let key = key_of(&s, "SELECT a FROM rc_ttl").unwrap();
        run(&s, "SELECT a FROM rc_ttl");
        assert!(global().lookup(&key, Duration::from_secs(3600)).is_some());
        std::thread::sleep(Duration::from_millis(20));
        assert!(
            global().lookup(&key, Duration::from_millis(5)).is_none(),
            "older than the ttl"
        );
        assert!(!cached(&key), "and dropped");
    }

    #[test]
    fn a_result_over_the_cap_is_not_stored() {
        // The cap is a runtime key: set when the session (its private runtime) is built.
        let s = Session::builder()
            .principal(Principal::new("ana", PrincipalKind::User))
            .config("krishiv.resultCache.maxBytes", "1")
            .build()
            .unwrap();
        s.conf().set("krishiv.resultCache.enabled", "true").unwrap();
        table(&s, "rc_cap", "(1), (2)");
        let key = key_of(&s, "SELECT a FROM rc_cap").unwrap();
        assert_eq!(rows(&run(&s, "SELECT a FROM rc_cap")), 2);
        assert!(!cached(&key));
    }

    #[test]
    fn a_fill_started_before_an_invalidation_is_dropped() {
        let cache = ResultCache::default();
        let s = session_as("ana");
        table(&s, "rc_race", "(1)");
        let key = key_of(&s, "SELECT a FROM rc_race").unwrap();
        let generation = cache.generation();
        cache.invalidate_table("other");
        assert!(
            !cache.insert(
                key.clone(),
                Vec::new(),
                10,
                generation,
                4096,
                Duration::ZERO,
                Arc::default(),
            ),
            "stale generation"
        );
        assert!(cache.insert(
            key,
            Vec::new(),
            10,
            cache.generation(),
            4096,
            Duration::ZERO,
            Arc::default(),
        ));
        assert_eq!(cache.len(), 1);
        // Oldest entries go first when the cap would be passed.
        let s2 = session_as("bob");
        table(&s2, "rc_race2", "(1)");
        let key2 = key_of(&s2, "SELECT a FROM rc_race2").unwrap();
        assert!(cache.insert(
            key2.clone(),
            Vec::new(),
            3500,
            cache.generation(),
            4096,
            Duration::ZERO,
            Arc::default(),
        ));
        assert_eq!(cache.len(), 1, "the first entry made room");
        assert!(cache.lookup(&key2, Duration::ZERO).is_some());
        cache.clear();
        assert_eq!(cache.len(), 0);
    }

    /// `ana` reads every table through the row filter `a > 1`; everyone else reads all of it.
    struct AnaFiltered;

    impl crate::AccessPolicy for AnaFiltered {
        fn version(&self) -> crate::PolicyVersion {
            crate::PolicyVersion(1)
        }

        fn check<'a>(
            &'a self,
            principal: &'a Principal,
            securable: &'a crate::Securable,
            privilege: crate::Privilege,
        ) -> crate::BoxFuture<'a, Result<crate::AccessDecision, KrishivError>> {
            let filtered = principal.name == "ana"
                && privilege == crate::Privilege::Select
                && matches!(securable, crate::Securable::Table(_));
            Box::pin(std::future::ready(Ok(if filtered {
                let filter = krishiv_sql::parse_and_lower_named_expression(
                    "a > 1",
                    &krishiv_sql::ParserOptions::default(),
                    krishiv_plan::SourceId(0),
                )
                .unwrap();
                crate::AccessDecision::AllowWith(krishiv_plan::analyzer::RowColumnPolicy {
                    row_filter: Some(filter),
                    ..Default::default()
                })
            } else {
                crate::AccessDecision::Allow
            })))
        }
    }

    /// E14: a filtered principal and an unfiltered one share the runtime, the table and the
    /// policy version; each is served its own stored rows.
    #[test]
    fn a_filtered_principal_never_shares_a_result_with_an_unfiltered_one() {
        let dir = tempfile::tempdir().unwrap();
        let rt = crate::EngineRuntime::builder()
            .config(
                "spark.sql.warehouse.dir",
                dir.path().join("wh").to_str().unwrap(),
            )
            .build()
            .unwrap();
        let as_user = |user: &str| {
            let s = Session::builder()
                .runtime(Arc::clone(&rt))
                .principal(Principal::new(user, PrincipalKind::User))
                .access_policy(Arc::new(AnaFiltered))
                .build()
                .unwrap();
            s.conf().set("krishiv.resultCache.enabled", "true").unwrap();
            s
        };
        let (ana, bob) = (as_user("ana"), as_user("bob"));
        table(&bob, "rc_filtered", "(1), (2), (3)");
        let sql = "SELECT a FROM rc_filtered";
        let (ka, kb) = (key_of(&ana, sql).unwrap(), key_of(&bob, sql).unwrap());
        assert_ne!(ka, kb);
        // The second round is answered from the store.
        for _ in 0..2 {
            assert_eq!(rows(&run(&bob, sql)), 3);
            assert_eq!(rows(&run(&ana, sql)), 2);
            for key in [&ka, &kb] {
                assert!(rt.results.lookup(key, Duration::ZERO).is_some());
            }
        }
    }

    #[test]
    fn principals_and_sessions_do_not_share_what_they_must_not() {
        let ana = session_as("ana");
        let bob = session_as("bob");
        table(&ana, "rc_who", "(1)");
        table(&bob, "rc_who", "(1), (2)");
        let sql = "SELECT a FROM rc_who";
        let (ka, kb) = (key_of(&ana, sql).unwrap(), key_of(&bob, sql).unwrap());
        assert_ne!(ka, kb, "another principal and other data: another key");
        // Each session still gets its own table's answer, cached or not, in either order.
        for _ in 0..2 {
            assert_eq!(rows(&run(&ana, sql)), 1);
            assert_eq!(rows(&run(&bob, sql)), 2);
        }
        // A relation cached in the session is substituted into the plans that match it: those
        // results depend on the session, so they stay out of the shared store.
        let q = "SELECT a FROM rc_who WHERE a < 5";
        let df = block_on(ana.sql(q)).unwrap().cache();
        block_on(df.collect()).unwrap(); // fills the session's relation (a fresh run, stored)
        let key = key_of(&ana, q).unwrap();
        global().clear();
        assert_eq!(rows(&run(&ana, q)), 1); // now served by substitution
        assert!(
            !cached(&key),
            "a plan that used the session's cached relation was not stored"
        );
    }

    fn explain(s: &Session, sql: &str) -> String {
        let batches = run(s, &format!("EXPLAIN {sql}"));
        let col = batches[0].column(0);
        match col.data_type() {
            DataType::Utf8View => col.as_string_view().value(0).to_owned(),
            DataType::LargeUtf8 => col.as_string::<i64>().value(0).to_owned(),
            _ => col.as_string::<i32>().value(0).to_owned(),
        }
    }

    #[test]
    fn explain_reports_the_cache_only_when_it_is_on() {
        let off = Session::new().unwrap();
        table(&off, "rc_ex_off", "(1)");
        assert!(!explain(&off, "SELECT a FROM rc_ex_off").contains("Result Cache"));

        let s = session_as("ana");
        table(&s, "rc_ex", "(1), (2)");
        let sql = "SELECT a FROM rc_ex";
        assert!(
            explain(&s, sql).contains("== Result Cache ==\nmiss"),
            "{}",
            explain(&s, sql)
        );
        run(&s, sql);
        let text = explain(&s, sql);
        assert!(
            text.contains("== Result Cache ==\nhit (metadata_age_ms="),
            "{text}"
        );
        let text = explain(&s, "SELECT a, rand() FROM rc_ex");
        assert!(
            text.contains("not cached: it calls a non-deterministic, clock or session function"),
            "{text}"
        );
        run(&s, "CREATE TEMPORARY VIEW rc_ex_v AS SELECT 1 AS a");
        let text = explain(&s, "SELECT a FROM rc_ex_v");
        assert!(!text.contains("hit (metadata_age_ms"), "{text}");
    }

    /// `add_one(x) = x + 1`, a session-registered function.
    #[derive(Debug)]
    struct AddOne;

    impl krishiv_udf_sdk::ScalarUdf for AddOne {
        fn name(&self) -> &str {
            "add_one"
        }

        fn version(&self) -> u32 {
            1
        }

        fn signature(&self) -> &krishiv_udf_sdk::Signature {
            static SIG: OnceLock<krishiv_udf_sdk::Signature> = OnceLock::new();
            SIG.get_or_init(|| {
                krishiv_udf_sdk::Signature::Exact(vec![krishiv_udf_sdk::UdfInputType::Exact(
                    krishiv_types::DataType::Integer,
                )])
            })
        }

        fn return_field(
            &self,
            _: &[krishiv_udf_sdk::ArgField],
        ) -> Result<krishiv_udf_sdk::ReturnField, krishiv_udf_sdk::UdfError> {
            Ok(krishiv_udf_sdk::ReturnField {
                data_type: krishiv_types::DataType::Integer,
                nullable: true,
            })
        }

        fn invoke(
            &self,
            args: &[krishiv_udf_sdk::UdfArg<'_>],
            _rows: usize,
            _: &krishiv_udf_sdk::InvokeContext,
        ) -> Result<arrow_array::ArrayRef, krishiv_udf_sdk::UdfError> {
            Ok(args[0].array())
        }
    }

    #[test]
    fn clock_session_and_udf_calls_are_never_cached() {
        let s = session_as("ana");
        table(&s, "rc_clock", "(1)");
        for call in [
            "current_timestamp()",
            "now()",
            "current_date()",
            "current_timezone()",
            "current_user()",
            "uuid()",
            "version()",
        ] {
            assert!(
                key_of(&s, &format!("SELECT a, {call} FROM rc_clock")).is_none(),
                "`{call}` made the query eligible"
            );
        }
        s.register_udf(AddOne).unwrap();
        assert!(key_of(&s, "SELECT add_one(a) FROM rc_clock").is_none());
        let why = block_on(s.on_executor({
            let s = s.clone();
            async move {
                let df = s.sql("SELECT add_one(a) FROM rc_clock").await.unwrap();
                let a = df.analysis().await.unwrap();
                Ok::<_, KrishivError>(s.result_verdict(&a).await.err())
            }
        }))
        .unwrap();
        assert_eq!(why, Some("it calls a session-registered function"));
    }

    #[test]
    fn a_temporary_table_over_a_stored_one_keeps_neither_result() {
        let dir = tempfile::tempdir().unwrap();
        let s = Session::builder()
            .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
            .config("krishiv.resultCache.enabled", "true")
            .build()
            .unwrap();
        let run = |sql: &str| {
            futures::executor::block_on(async { s.sql(sql).await?.collect().await }).unwrap()
        };
        let rows = |sql: &str| {
            run(sql)
                .iter()
                .map(arrow_array::RecordBatch::num_rows)
                .sum::<usize>()
        };
        run("CREATE TABLE shadowed (k INT) USING parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        let one = Arc::new(Int32Array::from(vec![7]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![one]).unwrap();
        s.register_batches("shadowed", schema, vec![batch]).unwrap();
        assert_eq!(rows("SELECT * FROM shadowed"), 1);
        assert_eq!(
            rows("SELECT * FROM default.shadowed"),
            0,
            "the stored table"
        );
        assert_eq!(rows("SELECT * FROM shadowed"), 1);
        assert!(
            key_of(&s, "SELECT * FROM shadowed").is_none(),
            "the temporary table is not result-cached"
        );
        assert!(
            key_of(&s, "SELECT * FROM default.shadowed").is_none(),
            "a qualified read beside a temporary table of the name is not result-cached"
        );
        assert!(s.drop_temp_view("shadowed"));
        assert_eq!(rows("SELECT * FROM shadowed"), 0);
        assert!(
            key_of(&s, "SELECT * FROM shadowed").is_some(),
            "the stored table is result-cached once the temporary table is gone"
        );
    }

    #[test]
    fn settings_that_change_rows_are_part_of_the_key() {
        let s = session_as("ana");
        table(&s, "rc_set", "(1)");
        let a = key_of(&s, "SELECT a FROM rc_set").unwrap();
        s.conf().set("krishiv.deterministicOrder", "true").unwrap();
        let b = key_of(&s, "SELECT a FROM rc_set").unwrap();
        assert_ne!(a, b);
        s.conf()
            .set("spark.sql.files.ignoreCorruptFiles", "true")
            .unwrap();
        assert_ne!(b, key_of(&s, "SELECT a FROM rc_set").unwrap());
    }

    #[test]
    fn partition_and_path_changes_drop_the_entry() {
        let s = session_as("ana");
        run(
            &s,
            "CREATE TABLE rc_part (a INT, p INT) USING parquet PARTITIONED BY (p)",
        );
        run(&s, "INSERT INTO rc_part VALUES (1, 1)");
        let sql = "SELECT a FROM rc_part";
        let key = key_of(&s, sql).unwrap();
        // The partitioned read may be unsupported: the entry is only stored when the query ran.
        if block_on(async { s.sql(sql).await.unwrap().collect().await }).is_ok() && cached(&key) {
            run(&s, "ALTER TABLE rc_part ADD PARTITION (p = 2)");
            assert!(!cached(&key), "ADD PARTITION dropped it");
        }
        // A write by path into an unpartitioned table's directory.
        table(&s, "rc_dir", "(1), (2)");
        let key = key_of(&s, "SELECT a FROM rc_dir").unwrap();
        run(&s, "SELECT a FROM rc_dir");
        assert!(cached(&key));
        let location = key.tables[0].location.clone();
        block_on(
            s.table("rc_dir")
                .write()
                .mode("append")
                .parquet(location.to_str().unwrap()),
        )
        .unwrap();
        assert!(
            !cached(&key),
            "a write by path into the table's directory dropped it"
        );
    }

    #[test]
    fn empty_results_cost_an_entry_and_expired_entries_go_on_insert() {
        let cache = ResultCache::default();
        let s = session_as("ana");
        table(&s, "rc_mem1", "(1)");
        let k1 = key_of(&s, "SELECT a FROM rc_mem1").unwrap();
        let k2 = key_of(&s, "SELECT a + 1 FROM rc_mem1").unwrap();
        let gen_ = cache.generation();
        // A cap that holds two empty entries only if each is charged at least its overhead.
        assert!(cache.insert(
            k1.clone(),
            Vec::new(),
            0,
            gen_,
            2 * ENTRY_OVERHEAD,
            Duration::from_millis(5),
            Arc::default(),
        ));
        std::thread::sleep(Duration::from_millis(15));
        // k1 expired: the next insert drops it without anyone asking for it.
        assert!(cache.insert(
            k2,
            Vec::new(),
            0,
            gen_,
            2 * ENTRY_OVERHEAD,
            Duration::ZERO,
            Arc::default()
        ));
        assert_eq!(cache.len(), 1);
        assert!(cache.lookup(&k1, Duration::ZERO).is_none());
    }

    #[test]
    fn the_store_counts_hits_misses_stores_and_invalidations() {
        let cache = ResultCache::default();
        let s = session_as("ana");
        table(&s, "rc_cnt", "(1)");
        let key = key_of(&s, "SELECT a FROM rc_cnt").unwrap();
        assert!(cache.lookup(&key, Duration::ZERO).is_none());
        assert!(cache.insert(
            key.clone(),
            Vec::new(),
            10,
            cache.generation(),
            1 << 20,
            Duration::ZERO,
            Arc::default(),
        ));
        assert!(cache.lookup(&key, Duration::ZERO).is_some());
        assert!(
            cache.lookup(&key, Duration::from_nanos(1)).is_none(),
            "expired counts as a miss"
        );
        assert!(cache.insert(
            key,
            Vec::new(),
            10,
            cache.generation(),
            1 << 20,
            Duration::ZERO,
            Arc::default(),
        ));
        cache.invalidate_table("rc_cnt");
        // entries, bytes, hits, misses, stores, invalidated
        assert_eq!(cache.stats(), (0, 0, 1, 2, 2, 1));
        cache.clear();
        assert_eq!(
            cache.stats().5,
            1,
            "clearing an empty store invalidates nothing"
        );
    }

    #[test]
    fn a_unix_timestamp_without_arguments_is_a_clock() {
        let s = session_as("ana");
        table(&s, "rc_unix", "(1)");
        assert!(key_of(&s, "SELECT unix_timestamp() - a FROM rc_unix").is_none());
        // With an argument it is a function of its input.
        assert!(
            key_of(
                &s,
                "SELECT unix_timestamp('2020-01-01 00:00:00') + a FROM rc_unix"
            )
            .is_some()
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_path_through_a_link_invalidates_the_table_behind_it() {
        let s = session_as("ana");
        table(&s, "rc_link", "(1)");
        let key = key_of(&s, "SELECT a FROM rc_link").unwrap();
        run(&s, "SELECT a FROM rc_link");
        assert!(cached(&key));
        let dir = tempfile::tempdir().unwrap();
        let link = dir.path().join("alias");
        std::os::unix::fs::symlink(&key.tables[0].location, &link).unwrap();
        let before = global().stats().5;
        global().invalidate_path(&link);
        assert!(!cached(&key), "the entry behind the link went");
        assert!(global().stats().5 > before, "and was counted");
    }

    #[test]
    fn a_requested_relation_cache_is_filled_even_when_the_result_cache_holds_the_query() {
        let s = session_as("ana");
        table(&s, "rc_rel", "(1), (2)");
        let sql = "SELECT a FROM rc_rel";
        run(&s, sql);
        assert!(
            cached(&key_of(&s, sql).unwrap()),
            "the shared store holds the result"
        );
        let df = block_on(s.sql(sql)).unwrap().cache();
        assert_eq!(rows(&block_on(df.collect()).unwrap()), 2);
        assert!(
            block_on(df.is_cached()).unwrap(),
            "cache() populated the session's snapshot"
        );
    }

    /// A runtime of its own with the result cache on, and a session of it.
    fn runtime_session(user: &str) -> (Arc<crate::EngineRuntime>, Session) {
        let rt = crate::EngineRuntime::builder()
            .config("krishiv.resultCache.enabled", "true")
            .build()
            .unwrap();
        let s = Session::builder()
            .runtime(Arc::clone(&rt))
            .principal(Principal::new(user, PrincipalKind::User))
            .build()
            .unwrap();
        (rt, s)
    }

    fn cached_in(rt: &crate::EngineRuntime, key: &ResultKey) -> bool {
        rt.results.lookup(key, Duration::ZERO).is_some()
    }

    /// Design P2-E1 R6: the sessions of one runtime share its store (and its
    /// permanent catalog, as Spark's `newSession()` does); the process store
    /// is not used; a write in one session drops the entry for all of them.
    #[test]
    fn the_sessions_of_a_runtime_share_its_result_cache() {
        let (rt, a) = runtime_session("ana");
        table(&a, "rc_rt", "(1), (2), (3)");
        let b = a.new_session();
        let sql = "SELECT a FROM rc_rt WHERE a > 1";
        let key = key_of(&b, sql).unwrap();
        assert_eq!(key_of(&a, sql), Some(key.clone()));
        assert_eq!(rows(&run(&a, sql)), 2);
        assert!(cached_in(&rt, &key), "stored in the runtime's store");
        assert!(!cached(&key), "never in the process store");
        let hits = rt.results.stats().2;
        assert_eq!(rows(&run(&b, sql)), 2);
        assert!(
            rt.results.stats().2 > hits,
            "the other session was served from it"
        );
        // A write in one session invalidates the entry for every session.
        run(&b, "INSERT INTO rc_rt VALUES (9)");
        assert!(!cached_in(&rt, &key));
        assert_eq!(rows(&run(&a, sql)), 3);
    }

    #[test]
    fn separately_built_runtimes_do_not_share_results() {
        let (rt1, a) = runtime_session("ana");
        let (rt2, b) = runtime_session("ana");
        table(&a, "rc_two", "(1), (2)");
        table(&b, "rc_two", "(1), (2)");
        let sql = "SELECT a FROM rc_two";
        run(&a, sql);
        let ka = key_of(&a, sql).unwrap();
        assert!(cached_in(&rt1, &ka));
        let kb = key_of(&b, sql).unwrap();
        assert!(
            !cached_in(&rt2, &kb),
            "the other runtime's store is untouched"
        );
        assert!(!cached_in(&rt2, &ka));
    }

    /// The cap is one setting for one shared store: the runtime's, never a
    /// session's.
    #[test]
    fn the_cap_is_a_runtime_setting() {
        let rt = crate::EngineRuntime::builder()
            .config("krishiv.resultCache.enabled", "true")
            .config("krishiv.resultCache.maxBytes", "1")
            .build()
            .unwrap();
        let s = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
        let e = s
            .conf()
            .set("krishiv.resultCache.maxBytes", "1g")
            .unwrap_err();
        assert_eq!(e.error_class().name(), "CANNOT_MODIFY_STATIC_CONFIG");
        let e = Session::builder()
            .runtime(Arc::clone(&rt))
            .config("krishiv.resultCache.maxBytes", "1g")
            .build()
            .unwrap_err();
        assert_eq!(e.error_class().name(), "CANNOT_MODIFY_STATIC_CONFIG");
        table(&s, "rc_rtcap", "(1), (2)");
        let sql = "SELECT a FROM rc_rtcap";
        run(&s, sql);
        assert!(
            !cached_in(&rt, &key_of(&s, sql).unwrap()),
            "over the runtime's cap"
        );
    }

    /// Permanent tables belong to the runtime (Spark 4.2.0: a `newSession()`
    /// child reads its parent's tables and the parent the child's; temporary
    /// views stay with their session).
    #[test]
    fn permanent_tables_are_shared_by_the_sessions_of_a_runtime() {
        let a = Session::new().unwrap();
        table(&a, "pt_parent", "(1)");
        run(&a, "CREATE TEMPORARY VIEW pt_view AS SELECT 2 AS b");
        let b = a.new_session();
        assert_eq!(rows(&run(&b, "SELECT * FROM pt_parent")), 1);
        table(&b, "pt_child", "(3), (4)");
        assert_eq!(rows(&run(&a, "SELECT * FROM pt_child")), 2);
        let e = block_on(b.sql("SELECT * FROM pt_view")).unwrap_err();
        assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND");
        // Sessions built alone keep catalogs of their own.
        let alone = Session::new().unwrap();
        let e = block_on(alone.sql("SELECT * FROM pt_parent")).unwrap_err();
        assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND");
    }

    /// A session's cached snapshot of a permanent table is dropped when
    /// another session of the runtime writes the table (Spark's shared
    /// `CacheManager`), and `CLEAR CACHE` in one session clears every
    /// session's.
    #[test]
    fn a_write_in_one_session_drops_another_sessions_cached_table() {
        let a = Session::new().unwrap();
        table(&a, "rc_shared", "(1), (2)");
        let b = a.new_session();
        run(&a, "CACHE TABLE rc_shared");
        assert_eq!(rows(&run(&a, "SELECT * FROM rc_shared")), 2);
        assert!(a.cache_reserved() > 0);
        run(&b, "INSERT INTO rc_shared VALUES (3)");
        assert_eq!(
            rows(&run(&a, "SELECT * FROM rc_shared")),
            3,
            "not a stale snapshot"
        );
        run(&a, "CACHE TABLE rc_shared");
        assert!(a.cache_reserved() > 0);
        run(&b, "CLEAR CACHE");
        assert_eq!(a.cache_reserved(), 0);
    }
}
