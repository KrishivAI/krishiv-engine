// SPDX-License-Identifier: Apache-2.0
//! Refreshes that keep operator state (design `0.4-M3-lake-mvs` §4): the view's delta plan runs as one
//! epoch of a triggered stream over the changes of its sources, from the checkpoint its last refresh left.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::config::{
    Config, ConfigEntry, ConfigValue, STREAM_RECOVERY_MAX_ANCESTORS,
    STREAM_RECOVERY_MAX_FAILED_STARTS, STREAM_RECOVERY_ON_CORRUPT_CHECKPOINT,
    STREAM_RECOVERY_VERIFY_STATE,
};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::change_source::ChangeSource;
use krishiv_exec::mv_table::{MvSink, MvTarget, SinkCommit, TableVersion};
use krishiv_exec::physical::{PhysNode, PhysicalPlan, stream_aggregate_rules};
use krishiv_exec::planner::{PlanningContext, TableProviderResolver, plan_incremental};
use krishiv_exec::{ExecConfig, QueryContext, QueryId, WorkloadClass};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_memory::{Clock as _, ConsumerHandle, SystemClock};
use krishiv_optimizer::ivm::IncrementalPlan;
use krishiv_plan::ivm::reason::{RefreshReason, RefreshReasons};
use krishiv_plan_codec::ReaderFeatures;
use krishiv_stream::aggregate::lower::StreamAggregateEval;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::coordinator::drive::{DriverEnv, OperatorNoData, Progress};
use krishiv_stream::generation::{OnCorruptCheckpoint, VerifyDepth};
use krishiv_stream::local::LocalCancel;
use krishiv_stream::metadata::CheckpointMetadata;
use krishiv_stream::recovery::{
    CheckpointLocation, QueryState, StartConfig, WriterClaim, instance_budget,
};
use krishiv_stream::refresh::lost::{has_checkpoint_of, lost_operators};
use krishiv_stream::refresh::lower::SourceRange;
use krishiv_stream::refresh::run::{RefreshEnd, RefreshRun, RefreshSource, run_refresh};
use krishiv_stream::refresh::start::{history_is_gone, source_names, state_does_not_fit};
use krishiv_stream::sinks::mv::{MvSinkSpec, MvWrite};
use krishiv_stream::source_ids::PlanSources;
use krishiv_types::stream::SinkId;
use object_store::local::LocalFileSystem;

use super::choose::mode_of;
use super::home::{MvHome, Told};
use super::pending::REMEMBER_US;
use super::refresh::{internal, quoted};
use super::store::{MvEntry, MvState, PendingRoot, PlanError, SourceMark};
use super::upkeep::planning_failed;
use crate::catalog::declared_pins::Pins;
use crate::dataframe::Analysis;
use crate::session::Session;

mod view;

pub(super) use view::View;

/// A source table as this refresh reads it.
pub(super) struct Source {
    /// Its name in the entry's source versions.
    pub(super) root: String,
    table_id: String,
    pub(super) version: i64,
    pub(super) changes: Arc<dyn ChangeSource>,
}

impl Source {
    /// Whether the changes since `read` lead to the version this refresh reads: it is the same table, whose history
    /// still holds the version of `read`.
    async fn goes_on_from(&self, read: &SourceMark) -> Result<bool, KrishivError> {
        let Ok(from) = i64::try_from(read.version) else {
            return Ok(false);
        };
        if read.table_id != self.table_id {
            return Ok(false);
        }
        let to = krishiv_plan::TableVersion(self.version);
        match (self.changes)
            .reaches(krishiv_plan::TableVersion(from), to)
            .await
        {
            Err(e) if history_is_gone(&e) => Ok(false),
            reached => reached,
        }
    }
}

/// A view that this build can keep up to date from its sources' changes.
pub(super) struct Maintained {
    plan: PhysicalPlan,
    /// One for each change scan of `plan`, left to right.
    pub(super) sources: Vec<Source>,
    /// The output columns that identify a row of the view.
    key: Option<Vec<usize>>,
}

impl Maintained {
    /// Reads the tables that `pins` names, by table id, at its snapshots: those a refresh of the same run committed.
    pub(super) fn pin(&mut self, pins: &Pins) {
        for source in &mut self.sources {
            if let Some(version) = pins.snapshot(&source.table_id) {
                source.version = version;
            }
        }
    }

    /// Whether the changes since `reads`, by root, lead to the versions this refresh reads, for every source.
    ///
    /// # Errors
    /// A table's history that cannot be read.
    async fn goes_on_from(
        &self,
        reads: &BTreeMap<String, SourceMark>,
    ) -> Result<bool, KrishivError> {
        for source in &self.sources {
            let goes_on = match reads.get(&source.root) {
                Some(read) => source.goes_on_from(read).await?,
                None => false,
            };
            if !goes_on {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Whether a refresh can go on with the root `pending`: [`Self::goes_on_from`] for what it began at and for what each
    /// refresh that took it over found, since an epoch may be open at any of them.
    ///
    /// # Errors
    /// A table's history that cannot be read.
    async fn goes_on_from_root(&self, pending: &PendingRoot) -> Result<bool, KrishivError> {
        if !self.goes_on_from(&pending.source_reads).await? {
            return Ok(false);
        }
        for mark in &pending.taken_over_at {
            let mut known = false;
            for source in (self.sources.iter()).filter(|s| s.table_id == mark.table_id) {
                known = true;
                if !source.goes_on_from(mark).await? {
                    return Ok(false);
                }
            }
            if !known {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn reads(&self) -> BTreeMap<String, SourceMark> {
        let read = |source: &Source| {
            let mark = SourceMark {
                table_id: source.table_id.clone(),
                version: u64::try_from(source.version).ok()?,
            };
            Some((source.root.clone(), mark))
        };
        self.sources.iter().filter_map(read).collect()
    }
}

/// One refresh to run on a checkpoint.
pub(super) struct Job<'a> {
    /// The view's quoted name.
    pub(super) mv: String,
    /// The folder of the checkpoint; made when it is not there.
    pub(super) root: &'a str,
    /// The id of the query that writes it.
    pub(super) query_id: &'a str,
    pub(super) schema: SchemaRef,
    /// The view's table.
    pub(super) table: Arc<dyn MvSink>,
    pub(super) table_id: &'a str,
    /// The table version checked before the refresh, whose rows the changes apply to. `None` replaces the rows.
    pub(super) checked: Option<TableVersion>,
}

/// What one run on a checkpoint did.
pub(super) struct Ran {
    /// The last epoch in the checkpoint; `None` when it had nothing to do.
    pub(super) epoch: Option<u64>,
    /// The rows it wrote.
    pub(super) rows: u64,
    /// The version its last commit made; `None` when it wrote nothing.
    pub(super) committed: Option<TableVersion>,
    /// What the checkpoint has read each source at, by its root.
    pub(super) reads: BTreeMap<String, SourceMark>,
    /// It finished a refresh that another run had begun, so newer versions may be left to read.
    pub(super) finished_open: bool,
}

/// A refresh that did not end.
pub(super) struct Stopped {
    error: KrishivError,
    /// Its statement was cancelled: nothing is wrong with the view.
    cancelled: bool,
}

impl From<KrishivError> for Stopped {
    fn from(error: KrishivError) -> Self {
        Self {
            error,
            cancelled: false,
        }
    }
}

/// A new checkpoint of the view in `home`: its folder and its query's id.
fn new_root(home: &dyn MvHome) -> Result<(String, String), KrishivError> {
    let id = uuid::Uuid::new_v4().to_string();
    let folder = (home.root_folder(&id))
        .ok_or_else(|| internal("a materialized view outside the local filesystem"))?;
    Ok((folder.to_string_lossy().into_owned(), id))
}

/// Deletes the checkpoints of the view in `home` that [`MvState::forget_old_roots`] is about to forget.
/// One that stays only takes room.
pub(super) fn delete_old_roots(home: &dyn MvHome, state: &MvState, now_us: i64) {
    let old = (state.abandoned_roots.iter())
        .filter(|root| now_us.saturating_sub(root.abandoned_us) > REMEMBER_US)
        // Only ever a folder this module named.
        .filter(|root| uuid::Uuid::try_parse(&root.query_id).is_ok());
    for folder in old.filter_map(|root| home.root_folder(&root.query_id)) {
        match std::fs::remove_dir_all(&folder) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                tracing::warn!(target: "krishiv::mv", error = %e,
                    "an old checkpoint of a materialized view was not deleted");
            }
            _ => {}
        }
    }
}

/// The root of the table `table_id` at `version` in the sources' versions by root. Two roots at one id and
/// version are copies of a table, which nothing here tells apart: `None`.
pub(super) fn root_at<'v>(
    versions: &'v BTreeMap<String, String>,
    table_id: &str,
    version: &str,
) -> Option<&'v str> {
    let at = format!("{table_id}@{version}");
    let mut roots = versions.iter().filter(|(_, v)| **v == at);
    let (root, _) = roots.next()?;
    roots.next().is_none().then_some(root.as_str())
}

/// Why the saved state cannot go on from what it has read, if it cannot: a source is another table now, was
/// taken back to an older version, or its history no longer has the version read.
///
/// # Errors
/// A table's history that cannot be read.
pub(super) async fn lost_source(
    state: &MvState,
    maintained: &Maintained,
) -> Result<Option<RefreshReason>, KrishivError> {
    let goes_on = maintained.goes_on_from(&state.source_reads).await?;
    Ok((!goes_on).then_some(RefreshReason::ExpiredSourceSnapshot))
}

/// Why a refresh that failed with `error` can still succeed as a recompute with new state, if it can. Only for the
/// errors of a run on a checkpoint: it reads tables through their change sources alone, so a version that is gone was
/// lost since the check before the run. The version a view's own query names is never one of them.
pub(super) fn recompute_after(error: &KrishivError) -> Option<RefreshReason> {
    if state_does_not_fit(error) {
        return Some(RefreshReason::MissingOperatorState);
    }
    match error.error_class() {
        ErrorClass::KrishivStreamCommitMarkLost => Some(RefreshReason::MissingOperatorState),
        ErrorClass::DeltaMissingChangeData => Some(RefreshReason::SourceChangesUnavailable),
        ErrorClass::DeltaLogFileNotFound => Some(RefreshReason::ExpiredSourceSnapshot),
        _ if history_is_gone(error) => Some(RefreshReason::ExpiredSourceSnapshot),
        _ => None,
    }
}

impl Session {
    /// The physical plan of `delta`, which the view's incremental refresh runs. The files of the view's query
    /// must be open.
    ///
    /// # Errors
    /// A plan that cannot be built.
    pub(super) fn delta_plan(
        &self,
        analysis: &Analysis,
        delta: &IncrementalPlan,
    ) -> Result<PhysicalPlan, KrishivError> {
        let env = &analysis.env;
        plan_incremental(delta.delta(), &self.incremental_context(env))
    }

    /// [`Self::delta_plan`] for a refresh of `entry`. `None` when it cannot be built and the view is recomputed for
    /// that: `told` then says so, and why.
    ///
    /// # Errors
    /// Those of [`planning_failed`].
    pub(super) fn delta_plan_or_reason(
        &self,
        analysis: &Analysis,
        delta: &IncrementalPlan,
        entry: &MvEntry,
        told: &mut Told,
    ) -> Result<Option<PhysicalPlan>, KrishivError> {
        let error = match self.delta_plan(analysis, delta) {
            Ok(plan) => return Ok(Some(plan)),
            Err(e) => e,
        };
        let recorded = PlanError::of(&error);
        let failed = planning_failed(mode_of(&entry.definition), &quoted(&entry.name), error)?;
        told.plan_error = Some(recorded);
        told.reasons =
            RefreshReasons::new((told.reasons).as_slice().iter().cloned().chain([failed]));
        Ok(None)
    }

    /// `plan`, the delta plan of `delta`, with its sources, or `None` when a refresh cannot follow one of them: then
    /// the view is recomputed. `versions` are the sources' versions by root (`Inputs::source_versions`).
    ///
    /// # Errors
    /// A source that cannot be opened.
    pub(super) fn maintained(
        analysis: &Analysis,
        delta: &IncrementalPlan,
        plan: PhysicalPlan,
        versions: &BTreeMap<String, String>,
    ) -> Result<Option<Maintained>, KrishivError> {
        let env = &analysis.env;
        if let Err(e) = source_names(&plan) {
            tracing::debug!(target: "krishiv::mv", "a view is recomputed: {e}");
            return Ok(None);
        }
        let mut scans = Vec::new();
        change_scans(plan.root(), &mut scans);
        let mut sources = Vec::with_capacity(scans.len());
        for scan in scans {
            let provider = env.catalog.provider(&scan.scan)?;
            let Some(changes) = provider.change_source(scan)? else {
                return Ok(None);
            };
            let Some((table_id, version)) = provider
                .identity()
                .and_then(|i| Some((i.table_uuid?, i.snapshot_id?)))
            else {
                return Ok(None);
            };
            let Some(root) = root_at(versions, &table_id, &version) else {
                return Ok(None);
            };
            let Ok(version) = version.parse() else {
                return Ok(None);
            };
            sources.push(Source {
                root: root.to_owned(),
                table_id,
                version,
                changes,
            });
        }
        // A view over no table has no changes to follow.
        Ok((!sources.is_empty()).then(|| Maintained {
            plan,
            sources,
            key: delta.output_key(),
        }))
    }

    /// Runs one refresh of `maintained` on the checkpoint of `job`.
    ///
    /// # Errors
    /// The refresh's error, or that of the statement when it is cancelled.
    pub(super) async fn maintain(
        &self,
        analysis: &Analysis,
        maintained: &Maintained,
        job: Job<'_>,
    ) -> Result<Ran, Stopped> {
        let reads = Arc::new(Mutex::new(None));
        let run = self.refresh_run(analysis, maintained, job, Arc::clone(&reads))?;
        let query = Arc::clone(&run.query);
        let end = run_to_end(run).await;
        query.cancel();
        let end = end?;
        // A refresh that found nothing new stands at the versions it was asked for.
        let reads = lock(&reads).take().unwrap_or_else(|| maintained.reads());
        let (rows, committed) = match end.commit {
            Some(report) => match report.commit {
                SinkCommit::Committed { version } => (report.rows, Some(version)),
                _ => (report.rows, None),
            },
            None => (0, None),
        };
        Ok(Ran {
            epoch: end.epoch.map(|epoch| epoch.0),
            rows,
            committed,
            reads,
            finished_open: end.finished_open,
        })
    }

    fn refresh_run(
        &self,
        analysis: &Analysis,
        maintained: &Maintained,
        job: Job<'_>,
        reads: Reads,
    ) -> Result<RefreshRun, KrishivError> {
        let state = &self.state;
        let folder = Path::new(job.root);
        std::fs::create_dir_all(folder)
            .map_err(|e| internal(format!("the view's checkpoint folder cannot be made: {e}")))?;
        let root = checkpoint_root(folder)?;
        let stream_id = uuid::Uuid::try_parse(job.query_id)
            .map_err(|e| internal(format!("the id of a view's checkpoint: {e}")))?;

        let config = state.conf.snapshot();
        let location = CheckpointLocation::Directory(folder.to_path_buf());
        let query_state = QueryState::choose(
            Some(&location),
            true,
            &config,
            &self.state.runtime.state_cache,
        )?;
        let now_ms = crate::system::now_ms();
        let mut start = start_config(&config, now_ms);
        start.state_backends = query_state.names();

        let query_id = QueryId(state.runtime.next_index());
        let pool = state
            .memory
            .child(&format!("view-refresh-{}", query_id.0), None);
        let query = QueryContext::new(
            query_id,
            WorkloadClass::Interactive,
            ExecConfig::from_config(&state.conf.effective()),
            Arc::clone(&pool),
        );
        let executor = Arc::clone(state.runtime.executor());
        let worker = self.worker(&analysis.env);
        let plan = maintained.plan.clone();
        let (moments, udafs) = stream_aggregate_rules(&plan, &worker);
        let eval = StreamAggregateEval {
            ansi: plan.env().ansi,
            moments,
            udafs,
        };
        let sources = maintained.sources.iter().map(|source| RefreshSource {
            source: Arc::clone(&source.changes),
            range: SourceRange {
                from: None,
                to: krishiv_plan::TableVersion(source.version),
            },
        });
        let tables: Vec<(String, String)> = (maintained.sources.iter())
            .map(|s| (s.root.clone(), s.table_id.clone()))
            .collect();
        let write = match job.checked {
            Some(checked) => MvWrite::Delta { checked },
            None => MvWrite::Overwrite,
        };
        Ok(RefreshRun {
            eval,
            sources: sources.collect(),
            sink: MvSinkSpec {
                mv: job.mv,
                sink_id: SinkId::default_single(),
                key: maintained.key.clone(),
                schema: job.schema,
                target: MvTarget {
                    table_id: job.table_id.to_owned(),
                    sink: job.table,
                },
                root,
                write,
                source_versions: BTreeMap::new(),
                lineage: None,
                max_attempts: None,
                check: None,
                memory: ConsumerHandle::register(Arc::clone(&pool), "view_commit", None),
            },
            source_versions: Box::new(move |versions| {
                let marks: BTreeMap<String, SourceMark> = (tables.iter().zip(versions))
                    .filter_map(|((root, table_id), version)| {
                        let version = u64::try_from(version.0).ok()?;
                        let table_id = table_id.clone();
                        Some((root.clone(), SourceMark { table_id, version }))
                    })
                    .collect();
                let texts = view::texts(&marks);
                *lock(&reads) = Some(marks);
                texts
            }),
            hold: false,
            parallelism: u32::try_from(executor.parallelism()).unwrap_or(u32::MAX),
            settings: state.conf.explicit_entries().into_iter().collect(),
            spark_line: state.conf.profile().line().to_owned(),
            metadata: CheckpointMetadata {
                query_id: krishiv_types::stream::QueryId(stream_id.as_u128()),
                created_at_ms: now_ms,
            },
            start,
            state: query_state,
            budget: instance_budget(&config),
            pool,
            plan_features: BTreeSet::new(),
            plan,
            worker,
            query,
            executor,
            clock: Arc::new(SystemClock::default()),
        })
    }

    /// Whether the checkpoint in `folder` names state files that are gone, and no damaged ones: only then may the view
    /// be recomputed without hiding a fault.
    ///
    /// # Errors
    /// The checkpoint cannot be read.
    pub(super) async fn state_is_gone(&self, folder: &str) -> Result<bool, KrishivError> {
        let folder = Path::new(folder);
        let config = self.state.conf.snapshot();
        let location = CheckpointLocation::Directory(folder.to_path_buf());
        let state = QueryState::choose(
            Some(&location),
            true,
            &config,
            &self.state.runtime.state_cache,
        )?;
        let depth = start_config(&config, 0).verify_state;
        let lost = lost_operators(&checkpoint_root(folder)?, &state, depth).await?;
        if !lost.is_empty() {
            let operators: Vec<u32> = lost.iter().map(|id| id.0).collect();
            tracing::warn!(target: "krishiv::mv", ?operators, folder = %folder.display(),
                "files of a materialized view's saved state are gone");
        }
        Ok(!lost.is_empty())
    }

    /// Whether the folder of a view's saved state is gone, or its checkpoint of `epoch` and every later one.
    ///
    /// # Errors
    /// The folder cannot be read.
    pub(super) async fn checkpoint_is_gone(
        &self,
        folder: &str,
        epoch: u64,
    ) -> Result<bool, KrishivError> {
        let folder = Path::new(folder);
        let exists = (folder.try_exists())
            .map_err(|e| internal(format!("the view's checkpoint folder cannot be read: {e}")))?;
        Ok(!exists || !has_checkpoint_of(&checkpoint_root(folder)?, epoch).await?)
    }

    fn incremental_context(&self, env: &crate::session::QueryEnv) -> PlanningContext {
        PlanningContext::new(
            Arc::clone(&env.catalog) as Arc<dyn TableProviderResolver>,
            Arc::clone(&env.config),
        )
        .with_query_start(self.query_start.unwrap_or_else(super::data_time::now_us))
        .with_sample_salt(env.sample_salt)
        .with_user(self.state.principal.name.as_str())
        .with_udfs(Arc::clone(&self.state.udfs))
        .with_inspection(false)
        .with_spark_version(self.state.profile.kernel_version())
    }
}

fn checkpoint_root(folder: &Path) -> Result<CheckpointRoot, KrishivError> {
    let files = LocalFileSystem::new_with_prefix(folder).map_err(|e| {
        internal(format!(
            "the view's checkpoint folder cannot be opened: {e}"
        ))
    })?;
    Ok(CheckpointRoot::new(
        Arc::new(files),
        object_store::path::Path::default(),
    ))
}

/// What a run read each source at, once it knows.
type Reads = Arc<Mutex<Option<BTreeMap<String, SourceMark>>>>;

fn lock<T>(slot: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    slot.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The change scans under `node`, left to right: the order the refresh binds its sources in.
fn change_scans<'p>(node: &'p PhysNode, scans: &mut Vec<&'p krishiv_exec::physical::ScanNode>) {
    if let PhysNode::StreamDeltaScan(scan) = node {
        scans.push(&scan.scan);
    }
    for child in node.children() {
        change_scans(child, scans);
    }
}

/// Stops a refresh whose statement went away.
struct StopOnDrop {
    cancel: Arc<Mutex<Option<LocalCancel>>>,
    task: tokio::task::AbortHandle,
}

impl StopOnDrop {
    fn stop(&self) {
        match &*lock(&self.cancel) {
            Some(cancel) => cancel.cancel(),
            // Nothing runs yet. What the checkpoint says stays valid whenever a run stops.
            None => self.task.abort(),
        }
    }
}

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Runs the refresh on the executor's I/O runtime, until it ends or its statement is cancelled.
async fn run_to_end(run: RefreshRun) -> Result<RefreshEnd, Stopped> {
    let cancel = Arc::new(Mutex::new(None));
    let started = Arc::clone(&cancel);
    let io = run.executor.io_handle().clone();
    let mut task = io.spawn(async move {
        run_refresh(run, &Surroundings, move |handle| {
            *lock(&started) = Some(handle);
        })
        .await
    });
    let stop = StopOnDrop {
        cancel,
        task: task.abort_handle(),
    };
    let mut cancelled = None;
    let ended = tokio::select! {
        ended = &mut task => ended,
        reason = crate::action::cancelled() => {
            cancelled = Some(reason);
            stop.stop();
            task.await
        }
    };
    match (ended, cancelled) {
        // It ended before the cancellation reached it.
        (Ok(Ok(Some(end))), _) => Ok(end),
        (_, Some(reason)) => Err(Stopped {
            error: crate::action::cancelled_error(reason),
            cancelled: true,
        }),
        (Ok(Err(e)), None) => Err(e.into()),
        (Ok(Ok(None)), None) => {
            Err(internal("a refresh stopped although nobody cancelled it").into())
        }
        (Err(e), None) => Err(internal(format!("a refresh's task failed: {e}")).into()),
    }
}

/// What the streaming driver asks of its surroundings, for a refresh: nobody follows its progress.
struct Surroundings;

impl DriverEnv for Surroundings {
    fn now_ms(&self) -> i64 {
        crate::system::now_ms()
    }

    fn sleep_until(&self, at_ms: i64) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            loop {
                let left = at_ms.saturating_sub(self.now_ms());
                let Ok(left @ 1..) = u64::try_from(left) else {
                    return;
                };
                // In steps, as the wall clock can be set.
                let until = Instant::now() + Duration::from_millis(left.min(60_000));
                match SystemClock::default().sleep_until(until) {
                    Ok(sleep) => sleep.await,
                    Err(e) => {
                        self.warn(&format!("the timer failed: {e}"));
                        return;
                    }
                }
            }
        })
    }

    fn operators(&self) -> Vec<OperatorNoData> {
        Vec::new()
    }

    fn progress(&self, _: Progress) {}

    fn warn(&self, message: &str) {
        tracing::warn!(target: "krishiv::mv", "{message}");
    }

    fn info(&self, message: &str) {
        tracing::info!(target: "krishiv::mv", "{message}");
    }
}

/// How the checkpoint of a view is opened, from the settings a streaming query uses.
fn start_config(config: &Config, started_at_ms: i64) -> StartConfig {
    let text = |entry: &ConfigEntry, value: &str| {
        config.get(entry).and_then(ConfigValue::as_str) == Some(value)
    };
    let count = |entry: &ConfigEntry| {
        (config.get(entry).and_then(ConfigValue::as_int))
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0)
    };
    let previous = text(&STREAM_RECOVERY_ON_CORRUPT_CHECKPOINT, "previous");
    StartConfig {
        on_corrupt_checkpoint: if previous {
            OnCorruptCheckpoint::Previous
        } else {
            OnCorruptCheckpoint::Fail
        },
        verify_state: if text(&STREAM_RECOVERY_VERIFY_STATE, "full") {
            VerifyDepth::Full
        } else {
            VerifyDepth::Structure
        },
        max_failed_starts: count(&STREAM_RECOVERY_MAX_FAILED_STARTS),
        max_ancestors: count(&STREAM_RECOVERY_MAX_ANCESTORS),
        destructive_hold_back: previous,
        state_format_version: 1,
        state_backends: Vec::new(),
        key_group_hash: 1,
        key_groups: KEY_GROUPS,
        plan_features: ReaderFeatures::all(),
        // The refresh names them from its plan.
        sources: PlanSources::Unnamed(1),
        started_at_ms,
        claim: WriterClaim::default(),
    }
}

#[cfg(test)]
pub(super) mod tests;
