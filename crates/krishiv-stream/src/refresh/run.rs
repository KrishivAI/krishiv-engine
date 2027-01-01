// SPDX-License-Identifier: Apache-2.0
//! One incremental refresh of a materialized view on this process, from its recovery to its end record:
//! [`run_refresh`] is the only entry the session calls (design `0.4-ivm-refresh-core-interface.md` §3).
//!
//! A refresh is a triggered query of one epoch over the coordinator and the checkpoint of every streaming query. What
//! a crash left comes first, and is then all the refresh does: the table commit of an epoch whose checkpoint is
//! durable, or the epoch that has a record but no checkpoint, at the versions that record names. The caller refreshes
//! again for the versions it wanted ([`RefreshEnd::finished_open`]).
//!
//! The first refresh reads whole tables, so it may take several epochs, each of at most
//! [`snapshot_bytes`](RefreshRun::snapshot_bytes) of every table. They only move the state: their rows stay staged
//! in the checkpoint, and one table commit after the last epoch writes them. The first of them fixes the versions,
//! and a refresh after a crash reads on at those.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{PhysicalPlan, WorkerContext};
use krishiv_exec::{Executor, QueryContext, Result};
use krishiv_memory::{Clock, MemoryPool};
use krishiv_plan::TableVersion;
use krishiv_state::{InstanceBudget, MemoryBackend, StateBackend};
use krishiv_types::stream::{EpochId, SinkId, SourceId};

use super::constant::{Constant, VERSION, leaves};
use super::io::{RefreshIo, SinkState, is_part};
use super::lower::{
    ChangeBinding, LoweredRefresh, RefreshState, SourceRange, lower_refresh, unsupported,
};
use super::start::{damaged_checkpoint, lower_assigned, source_names, state_plan};
use crate::aggregate::lower::StreamAggregateEval;
use crate::checkpoint_file::WriterId;
use crate::checkpoint_log::CheckpointLog;
use crate::checkpoint_root::CheckpointRoot;
use crate::coordinator::cadence::{self, Cadence};
use crate::coordinator::cut::NoDataRule;
use crate::coordinator::drive::DriverEnv;
use crate::coordinator::io::Offsets;
use crate::coordinator::retention::min_epochs_to_retain;
use crate::coordinator::run::{EpochBatchedLoop, EpochOutcome, LoopConfig};
use crate::coordinator::sweep::{SweepOutcome, Sweeper};
use crate::delta_scan::Position;
use crate::generation::{EndReason, FallBack};
use crate::ivm_state::internal;
use crate::local::{LocalCancel, LocalInput, LocalQuery, ManifestFacts};
use crate::lower::TaskRun;
use crate::metadata::CheckpointMetadata;
use crate::query::{
    Stored, local_start, no_data_batches, retention, stored_operators, watermarks, write_end,
};
use crate::recovery::{
    QueryState, StartConfig, Started, StateAssignment, StateStart, left_staged_warning, start,
};
use crate::released::ReleasedThrough;
use crate::sink::StagedCleanup;
use crate::sinks::mv::{MvCommitReport, MvSinkSpec, MvStreamSink, MvWrite};
use crate::source::ReadLimit;
use crate::trigger::{Profile, TriggeredKind};
use krishiv_exec::change_source::ChangeSource;
use krishiv_exec::ivm::weighted::LateRetraction;

#[cfg(test)]
mod tests;

/// The most checkpoints a view keeps. A refresh goes on from the newest only; the one before it tells a damaged
/// newest checkpoint from a view that never had one.
const KEPT_CHECKPOINTS: u32 = 2;

/// A table a refresh reads, for one scan of the plan.
#[derive(Debug, Clone)]
pub struct RefreshSource {
    /// Reads the changes, with the columns and the filter of the scan.
    pub source: Arc<dyn ChangeSource>,
    /// The versions to read. `from` counts only while the checkpoint has not read the scan: after that the
    /// checkpoint says where the view is.
    pub range: SourceRange,
}

/// Names the versions a table commit holds, given the version of each scan in the order of [`RefreshRun::sources`].
pub type SourceVersions = dyn Fn(&[TableVersion]) -> BTreeMap<String, String> + Send + Sync;

/// What one refresh runs with.
pub struct RefreshRun {
    /// The incremental plan.
    pub plan: PhysicalPlan,
    /// What the operators are built with.
    pub worker: WorkerContext,
    /// How the aggregates are evaluated.
    pub eval: StreamAggregateEval,
    /// What a retraction the saved state does not hold does (`krishiv.ivm.lateRetraction`).
    pub late: LateRetraction,
    /// One per scan of the plan, left to right. The constant relations of the plan are not among them.
    pub sources: Vec<RefreshSource>,
    /// The view's table. Its `root` is the checkpoint; its `source_versions` are set here.
    pub sink: MvSinkSpec,
    /// Names the versions the commit holds, which are not the asked ones when the refresh finishes an older one.
    pub source_versions: Box<SourceVersions>,
    /// Keep the changes in the checkpoint and do not touch the table; the next refresh that may commits them with
    /// its own, in one table commit.
    pub hold: bool,
    /// The most bytes of each table one epoch of the first refresh reads; `None` reads all in one epoch.
    pub snapshot_bytes: Option<u64>,
    /// The tasks of a fragment, and the state partitions of a new checkpoint.
    pub parallelism: u32,
    /// The session's settings.
    pub settings: BTreeMap<String, String>,
    /// The Spark version line of the session.
    pub spark_line: String,
    /// The metadata of a new checkpoint.
    pub metadata: CheckpointMetadata,
    /// The checks of the start; `sources` is set here from the plan.
    pub start: StartConfig,
    /// Where the state is.
    pub state: QueryState,
    /// The state instances of the process.
    pub budget: Arc<InstanceBudget>,
    /// The memory the state is counted against.
    pub pool: Arc<dyn MemoryPool>,
    /// The codec features the plan needs.
    pub plan_features: BTreeSet<String>,
    /// The query the tasks run in.
    pub query: Arc<QueryContext>,
    /// Runs the tasks.
    pub executor: Arc<dyn Executor>,
    /// Times the waits.
    pub clock: Arc<dyn Clock>,
}

impl fmt::Debug for RefreshRun {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RefreshRun")
            .field("sources", &self.sources)
            .field("sink", &self.sink)
            .field("hold", &self.hold)
            .field("parallelism", &self.parallelism)
            .finish_non_exhaustive()
    }
}

/// How a refresh ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshEnd {
    /// The epoch that ran; `None` when no table had a new version.
    pub epoch: Option<EpochId>,
    /// The table commit; `None` when none was tried.
    pub commit: Option<MvCommitReport>,
    /// The rows read, in the order of [`RefreshRun::sources`].
    pub rows_read: Vec<u64>,
    /// The refresh finished one that a crash left, at that one's versions; the asked ones were not read.
    pub finished_open: bool,
    /// The late retractions this refresh dropped ([`LateRetraction::WarnDrop`]), by weight. Above 0 the view may
    /// differ from its query until a full refresh.
    pub late_dropped: u64,
}

/// Runs one refresh. `None` when it was cancelled through the handle `on_started` gets.
///
/// # Errors
/// A plan that cannot be refreshed incrementally or a checkpoint that does not fit it
/// ([`state_does_not_fit`](super::start::state_does_not_fit)), a table that is not as the view left it, and every
/// failure of the sources, the operators, the checkpoint and the table. Nothing is lost by it: the next refresh goes
/// on from the checkpoint.
pub async fn run_refresh(
    mut run: RefreshRun,
    env: &dyn DriverEnv,
    on_started: impl FnOnce(LocalCancel),
) -> Result<Option<RefreshEnd>> {
    run.start.sources = source_names(&run.plan)?;
    let tables = with_constants(&mut run)?;
    let root = run.sink.root.clone();
    let log = CheckpointLog::new(root.clone(), WriterId::random());
    let metadata = log.open_metadata(run.metadata).await?;
    let state = state_plan(
        metadata.query_id,
        &described(&run)?,
        run.parallelism,
        // A delta scan has no identity and no high water mark a start could compare.
        Vec::new(),
    );
    let checks = StateStart::new(
        run.state.clone(),
        state,
        Arc::clone(&run.budget),
        Arc::clone(&run.pool),
        None,
    );
    // A start refused or failed in here has written its own end record.
    let started = start(&log, &run.start, &checks).await?;
    let backend = run.state.backend();
    let mut stateful = false;
    let result = match checks.assign(&started) {
        Ok(mut assignment) => {
            stateful = !assignment.operators.is_empty();
            // Held until the tasks have ended.
            let _claim = assignment.claim.take();
            if let Some(warning) = checks.definition_warning(&started) {
                env.warn(&warning);
            }
            let result = Box::pin(run_generation(
                run,
                &tables,
                Generation {
                    log: &log,
                    metadata: &metadata,
                    started: &started,
                    assignment: &assignment,
                },
                env,
                on_started,
            ))
            .await;
            // The tasks have dropped their state. Until it is closed it still writes to the view's folder, which the
            // caller may delete as soon as the refresh is over.
            if let Some(backend) = &backend {
                backend.settled().await;
            }
            result
        }
        Err(e) => Err(e),
    };
    let reason = match &result {
        Ok(_) => EndReason::Graceful,
        Err(e) => EndReason::Failed {
            error_class: e.error_class().name().to_owned(),
        },
    };
    let written = write_end(&log, &started, reason, !stateful).await;
    if let (Err(_), Err(end)) = (&result, &written) {
        // The refresh's own failure is the one to report.
        env.warn(&format!(
            "the end of the failed refresh was not recorded: {end}"
        ));
    }
    let end = result?;
    written?;
    if let Some(backend) = backend.filter(|_| stateful) {
        sweep(root, backend, started.generation, env).await;
    }
    Ok(end)
}

/// Removes the state of older refreshes that no kept checkpoint names. Every refresh opens its state anew, so without
/// this each would leave one more copy. What fails is a warning, and the next refresh tries it again.
async fn sweep(
    root: CheckpointRoot,
    backend: Arc<dyn StateBackend>,
    generation: u32,
    env: &dyn DriverEnv,
) {
    let failed = match Sweeper::new(Arc::new(root), backend, generation)
        .sweep()
        .await
    {
        SweepOutcome::Swept(report) => report.first_failure,
        SweepOutcome::UnreadableManifest(path) => Some(format!("{path} cannot be read")),
        SweepOutcome::Failed(e) => Some(e.to_string()),
        // No epoch ran, or another refresh has taken over.
        SweepOutcome::NoManifestYet | SweepOutcome::Superseded => None,
    };
    if let Some(failed) = failed {
        env.warn(&format!(
            "the saved state of older refreshes was not deleted: {failed}"
        ));
    }
}

/// Puts the constant relations of the plan among its sources, in the plan's order. The answer says which sources are
/// tables: the caller knows only those.
fn with_constants(run: &mut RefreshRun) -> Result<Vec<bool>> {
    let leaves = leaves(&run.plan);
    // Where the view has its tables at some version without a checkpoint, it has the constants as well.
    let from = (run.sources.iter().any(|s| s.range.from.is_some())).then_some(VERSION);
    let mut given = std::mem::take(&mut run.sources).into_iter();
    let mut tables = Vec::with_capacity(leaves.len());
    for leaf in leaves {
        let constant = Constant::of(leaf);
        tables.push(constant.is_none());
        run.sources.push(match constant {
            Some(constant) => RefreshSource {
                source: Arc::new(constant),
                range: SourceRange { from, to: VERSION },
            },
            None => given.next().ok_or_else(sources_do_not_fit)?,
        });
    }
    if given.next().is_some() {
        return Err(sources_do_not_fit());
    }
    Ok(tables)
}

/// The plan lowered only to learn its operators: nothing runs it.
fn described(run: &RefreshRun) -> Result<LoweredRefresh> {
    let state = RefreshState {
        backend: Arc::new(MemoryBackend::new()),
        restore: BTreeMap::new(),
        layouts: BTreeMap::new(),
        eval: run.eval.clone(),
        late: run.late,
    };
    let mut scans = (0..).map(SourceId).zip(&run.sources);
    let lowered = lower_refresh(&run.plan, &run.worker, &state, |_| {
        let (id, source) = scans.next().ok_or_else(sources_do_not_fit)?;
        Ok(ChangeBinding {
            id,
            source: Arc::clone(&source.source),
            range: source.range,
        })
    })?;
    if scans.next().is_some() {
        return Err(sources_do_not_fit());
    }
    Ok(lowered)
}

fn sources_do_not_fit() -> KrishivError {
    internal("a refresh was not given one change source for each scan of its plan")
}

/// What a refresh has to do, as its checkpoint says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Work {
    /// The checkpoint of the restored epoch is durable, its table commit is not known to be done.
    FinishCommit,
    /// An epoch has a record and no checkpoint.
    FinishEpoch,
    /// The first refresh ended inside the snapshots of its tables.
    FinishSnapshot,
    /// Nothing was left, and a table has a version the checkpoint has not read.
    New,
    /// Nothing was left and no table has a newer version: only held changes may need their table commit.
    NoNewVersion,
}

impl Work {
    /// Whether it is what a crash left, at the versions of the refresh that crashed.
    const fn is_left_over(self) -> bool {
        matches!(
            self,
            Self::FinishCommit | Self::FinishEpoch | Self::FinishSnapshot
        )
    }
}

/// The versions each scan reads: from where the checkpoint is, to `ends`, or to the asked version when `None`. A
/// scan that starts inside a snapshot has no version it reads from.
fn ranges(
    sources: &[(SourceId, RefreshSource)],
    restored: Option<&Offsets>,
    ends: Option<&Offsets>,
) -> Result<Vec<SourceRange>> {
    let at = |offsets: Option<&Offsets>, id: SourceId| {
        let offset = offsets.and_then(|o| o.iter().find(|(split, _)| split.source == id));
        offset.map_or(Ok(Position::Start), |(_, offset)| Position::of(offset))
    };
    let range = |(id, source): &(SourceId, RefreshSource)| {
        let from = match at(restored, *id)? {
            Position::Start => source.range.from,
            Position::Part(_) => None,
            Position::At(version) => Some(version),
        };
        let to = match ends {
            Some(_) => at(ends, *id)?
                .version()
                .ok_or_else(|| internal("an epoch of a refresh does not name all its tables"))?,
            None => source.range.to,
        };
        if from.is_some_and(|from| from.0 > to.0) {
            return Err(internal(format!(
                "a refresh was asked for version {} of a table the view already read up to version {}",
                to.0,
                from.map_or(0, |from| from.0),
            )));
        }
        Ok(SourceRange { from, to })
    };
    sources.iter().map(range).collect()
}

/// The warnings of a start.
fn warn_of_start(started: &Started, assignment: &StateAssignment, env: &dyn DriverEnv) {
    if let Some(kept) = &assignment.partitions_kept {
        env.warn(&format!(
            "the checkpoint has {} state partitions, so the configured {} is not used",
            kept.checkpointed, kept.configured
        ));
    }
    if started.failed_starts.warn() {
        env.warn(&format!(
            "the refresh failed to start {} times since its newest checkpoint",
            started.failed_starts.count
        ));
    }
    if started.depth_warning() {
        env.warn(&format!(
            "the newest checkpoint's state is {} snapshots deep",
            started.depth
        ));
    }
}

/// The generation a run took, and what it starts from.
#[derive(Clone, Copy)]
struct Generation<'a> {
    log: &'a CheckpointLog,
    metadata: &'a CheckpointMetadata,
    started: &'a Started,
    assignment: &'a StateAssignment,
}

/// Everything after the generation is taken.
#[expect(
    clippy::too_many_lines,
    reason = "one run in order: what to do, the tasks, the coordinator's configuration, the way out"
)]
async fn run_generation(
    run: RefreshRun,
    tables: &[bool],
    generation: Generation<'_>,
    env: &dyn DriverEnv,
    on_started: impl FnOnce(LocalCancel),
) -> Result<Option<RefreshEnd>> {
    let Generation {
        log,
        metadata,
        started,
        assignment,
    } = generation;
    // The epochs since the older checkpoint may already be in the table, under numbers a run from it would use again.
    if let Some(FallBack { skipped, .. }) = &started.fall_back {
        return Err(damaged_checkpoint(skipped));
    }
    if !started.removed_sources.is_empty() || started.sources.len() != run.sources.len() {
        return Err(unsupported(
            "an incremental refresh from the checkpoint of a view of other tables",
        ));
    }
    warn_of_start(started, assignment, env);
    let restored = started.restored.as_ref();
    let durable = restored.map(|m| m.epoch);
    let root = run.sink.root.clone();
    let sink_id = run.sink.sink_id.clone();
    let stored = Stored::read(&root, durable, &started.replay.chain).await?;
    let sink_state = SinkState::restored(
        restored.and_then(|m| m.sinks.get(&sink_id)),
        stored.committed,
    );
    let offsets = restored.map(|m| &m.source_offsets);
    let (work, ends) = match started.replay.chain.as_slice() {
        _ if sink_state.has_group() => (Work::FinishCommit, offsets),
        // The rows of one table at a newer version than the first epoch read of another are no view of either.
        [] if offsets.map(is_part).transpose()? == Some(true) => (Work::FinishSnapshot, offsets),
        [] => (Work::New, None),
        [_] => {
            let ends = stored.newest().and_then(|r| r.end_offsets.as_ref());
            let ends = ends.ok_or_else(|| internal("the record of a refresh has no end"))?;
            (Work::FinishEpoch, Some(ends))
        }
        _ => {
            return Err(internal(
                "a refresh left more than one epoch without a checkpoint",
            ));
        }
    };
    if run.hold && work == Work::FinishCommit {
        return Err(unsupported(
            "a refresh that leaves the table alone while the commit of the one before it is not finished",
        ));
    }
    // An epoch after the first commit holds only changes, which must never replace the whole table.
    let first_commit = match work {
        Work::FinishCommit => sink_state.never_committed(stored.committed),
        Work::FinishSnapshot => true,
        // The epoch may go on from one that ended inside the snapshots.
        _ => offsets.map(is_part).transpose()?.unwrap_or(true),
    };
    if matches!(run.sink.write, MvWrite::Overwrite) && !first_commit {
        return Err(unsupported(
            "a refresh that replaces the table from a checkpoint that already has its first refresh",
        ));
    }
    let sources: Vec<(SourceId, RefreshSource)> = (started.sources.iter().map(|s| s.id))
        .zip(run.sources)
        .collect();
    let ranges = ranges(&sources, offsets, ends)?;
    let work = match work {
        // Decided here and not by the epoch's cut, which takes every table for a new one once the records it goes on
        // from no longer hold the one that named their starts.
        Work::New if restored.is_some() && ranges.iter().all(|r| r.from == Some(r.to)) => {
            Work::NoNewVersion
        }
        work => work,
    };
    let versions: Vec<TableVersion> = (ranges.iter().zip(tables))
        .filter(|(_, table)| **table)
        .map(|(range, _)| range.to)
        .collect();
    let view = run.sink.mv.clone();
    let sink = Arc::new(MvStreamSink::new(MvSinkSpec {
        source_versions: (run.source_versions)(&versions),
        ..run.sink
    }));

    let conf_record = started.conf_record.as_ref().map(|r| &r.record);
    let conf = stored.conf(conf_record, &run.spark_line, &run.settings);
    // What the epoch runs under: the session's settings with the checkpoint's pinned ones on top.
    let mut settings = run.settings;
    settings.extend(conf.iter().map(|(k, v)| (k.clone(), v.clone())));

    let mut scans = sources.iter().zip(&ranges);
    let lowered = lower_assigned(
        &run.plan,
        &run.worker,
        (run.eval, run.late),
        assignment,
        restored.is_some(),
        |_| {
            let ((id, source), range) = scans.next().ok_or_else(sources_do_not_fit)?;
            Ok(ChangeBinding {
                id: *id,
                source: Arc::clone(&source.source),
                range: *range,
            })
        },
    )?;
    let count = if assignment.operators.is_empty() {
        run.parallelism
    } else {
        assignment.partitions
    };
    let released = ReleasedThrough::default();
    let tasks = lowered.tasks(
        &TaskRun {
            query_id: metadata.query_id,
            generation: started.generation,
            writer: log.writer(),
            conf: Arc::new(settings.clone()),
            query: Arc::clone(&run.query),
            executor: Arc::clone(&run.executor),
            released: released.clone(),
        },
        count,
    )?;
    let mut task_sources = BTreeMap::new();
    let mut aligned_tasks = Vec::new();
    for task in &tasks {
        match &task.input {
            LocalInput::Source(source) => {
                task_sources.insert(task.ctx.task, *source);
            }
            LocalInput::Edges(_) => aligned_tasks.push(task.ctx.task),
        }
    }
    let cadence = Cadence::from_conf(
        &settings,
        cadence::Profile::EpochBatched {
            trigger: Duration::ZERO,
        },
    )?;
    let config = LoopConfig {
        generation: started.generation,
        start_slot: started.start_slot,
        start_header: started.start_header.clone(),
        writer: log.writer(),
        sources: started.sources.clone(),
        tasks: task_sources.keys().copied().collect(),
        task_sources: task_sources.clone(),
        limit: run
            .snapshot_bytes
            .map_or(ReadLimit::All, ReadLimit::MaxBytes),
        conf,
        // `finish` closes the group: only then are the tables of a first refresh known to be read to their end.
        commit_every: u32::MAX,
        close_timeout: cadence.close_timeout,
        // A commit is tried again by the next refresh, which looks at the table first.
        commit_retry: Duration::ZERO,
        aligned_tasks,
        previous: None,
        destructive_hold_back: true,
        released,
        cancel_grace_period: cadence.cancel_grace_period,
    };
    let inner = LocalQuery {
        sources: lowered.sources().to_vec(),
        sink: Arc::<MvStreamSink>::clone(&sink),
        sink_id: sink_id.clone(),
        tasks,
        query: run.query,
        executor: run.executor,
        clock: run.clock,
        store: Arc::new(root),
        manifest: ManifestFacts {
            query_id: metadata.query_id,
            generation: started.generation,
            key_group_hash: run.start.key_group_hash,
            key_groups: run.start.key_groups,
            key_group_ranges: count,
            next_operator_id: restored
                .map_or(0, |m| m.next_operator_id)
                .max(assignment.next_operator_id),
            next_state_slot: restored
                .map_or(0, |m| m.next_state_slot)
                .max(assignment.next_state_slot),
            operators: stored_operators(assignment)?,
            plan_features: run.plan_features,
        },
        start: local_start(restored, &sink_id),
    }
    .start()?;
    on_started(inner.canceller());
    let mut io = RefreshIo {
        inner,
        query_id: metadata.query_id,
        sink: Arc::<MvStreamSink>::clone(&sink),
        sink_id: sink_id.clone(),
        hold: run.hold,
        restored: durable,
        task_sources,
        state: Mutex::new(sink_state),
    };

    let result = async {
        let mut epochs = EpochBatchedLoop::new(
            &io,
            &io,
            config,
            watermarks(&settings, stored.newest())?,
            NoDataRule::new(no_data_batches(&settings), true),
            EpochId::FIRST,
        )
        .with_profile(Profile::Triggered(TriggeredKind::Once).kind())
        .with_retention(
            retention(log, min_epochs_to_retain(&settings)?.min(KEPT_CHECKPOINTS)).await?,
        )
        .resume(stored.resume(&io.inner, restored, &started.replay).await?)?;
        let result = finish(&mut epochs, &io, work, env).await;
        epochs.wait_straggler().await;
        result
    }
    .await;
    // On every way out: a task with state would still hold it when the claim on the state goes back.
    io.inner.stop_tasks().await;
    let Some(epoch) = result? else {
        return Ok(None);
    };
    clean_staged(&io, &sink, log, started.generation, &sink_id, env).await;
    let late_dropped = io.late_dropped();
    if late_dropped > 0 {
        env.warn(&format!(
            "the refresh of {view} dropped {late_dropped} late retractions (krishiv.ivm.lateRetraction = warn_drop): \
             the view may differ from its query until a full refresh"
        ));
    }
    Ok(Some(RefreshEnd {
        epoch,
        commit: sink.take_report(),
        rows_read: (sources.iter().zip(tables))
            .filter(|(_, table)| **table)
            .map(|((id, _), _)| io.rows_read(*id))
            .collect(),
        finished_open: work.is_left_over(),
        late_dropped,
    }))
}

/// Does the work and ends the tasks: the last epoch that ran, or `None` when the refresh was cancelled.
async fn finish(
    epochs: &mut EpochBatchedLoop<'_>,
    io: &RefreshIo,
    work: Work,
    env: &dyn DriverEnv,
) -> Result<Option<Option<EpochId>>> {
    let ran = match work {
        Work::FinishCommit => io.restored,
        Work::NoNewVersion => None,
        Work::FinishEpoch | Work::FinishSnapshot | Work::New => {
            let now_us = env.now_ms().saturating_mul(1000);
            let mut ran = None;
            loop {
                match epochs.run_epoch(now_us, &[]).await? {
                    EpochOutcome::Ran(epoch) => ran = Some(epoch),
                    EpochOutcome::NoData => break,
                    EpochOutcome::Stopped | EpochOutcome::Cancelled => return Ok(None),
                }
                if !io.is_part() {
                    break;
                }
            }
            if io.is_part() {
                return Err(internal(
                    "a first refresh ended before its tables were read to their end",
                ));
            }
            ran
        }
    };
    // Also without a new version: an earlier refresh may have left its changes for this one to commit.
    if !io.hold && epochs.close_group().await?.is_none() {
        return Ok(None);
    }
    io.inner.end_tasks();
    if !epochs.wait_for_close().await {
        env.warn("a task of the finished refresh did not close in time and is being stopped");
    }
    Ok(Some(ran))
}

/// Deletes the staged files of older refreshes that no checkpoint needs. The refresh is done by then, so a failure is
/// a warning: the next refresh tries again.
async fn clean_staged(
    io: &RefreshIo,
    sink: &MvStreamSink,
    log: &CheckpointLog,
    generation: u32,
    sink_id: &SinkId,
    env: &dyn DriverEnv,
) {
    use crate::sink::StreamSink as _;

    let keep = io.held();
    let cleaned = async {
        let writers = log.start_writers().await?;
        let cleanup = StagedCleanup {
            generation,
            committed_through: io.committed_through(),
            floor: None,
            keep: &keep,
            writers: &writers,
        };
        sink.recover(io.query_id, sink_id, cleanup).await
    };
    match cleaned.await {
        Ok(left) => {
            if let Some(warning) = left_staged_warning(&BTreeMap::from([(sink_id.clone(), left)])) {
                env.warn(&warning);
            }
        }
        Err(e) => env.warn(&format!(
            "the staged files of older refreshes were not deleted: {e}"
        )),
    }
}
