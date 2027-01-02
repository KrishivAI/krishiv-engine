// SPDX-License-Identifier: Apache-2.0
//! One run of a streaming query on this process, from its recovery to its end record (DS-2 §2):
//! `run_query` is the only entry the session calls.
//!
//! The order is S0 §5.4's: the metadata file, the generation and the checks of
//! [`recovery::start`], the sink's staged leftovers, the tasks, the open group of the restored
//! manifest, the epochs that have a record but no manifest, then new epochs as the trigger says.
//! Whatever ends the run after its generation began, `generations/<g>.end` records it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::{
    InternalError, KrishivError, KrishivStreamSinkChanged, KrishivUnsupportedFeature,
};
use krishiv_exec::{Executor, QueryContext};
use krishiv_state::{StateOperatorId, StateSnapshot};
use krishiv_types::stream::{EpochId, EpochRecord, SinkId, SourceEntry, SourceSplit, WatermarkId};

use crate::checkpoint_file::{WriterId, concurrent_update};
use crate::checkpoint_log::CheckpointLog;
use crate::checkpoint_root::CheckpointRoot;
use crate::coordinator::cadence::{self, Cadence};
use crate::coordinator::cut::NoDataRule;
use crate::coordinator::drive::{DriveEnd, DriverConf, DriverEnv, SourceFacts, drive};
use crate::coordinator::retention::{Checkpoint, ManifestState, Retention, min_epochs_to_retain};
use crate::coordinator::run::{EpochBatchedLoop, LoopConfig, Resume};
use crate::coordinator::store::CheckpointStore;
use crate::coordinator::sweep::{RunSweep, Sweeper};
use crate::coordinator::watermark::{MultipleWatermarkPolicy, WatermarkTracker};
use crate::generation::{EndReason, GenerationEnd, GenerationStart, VerifyDepth};
use crate::local::{
    LocalCancel, LocalInput, LocalIo, LocalQuery, LocalStart, ManifestFacts, commits_staged,
};
use crate::lower::{LoweredQuery, TaskRun};
use crate::manifest::Manifest;
use crate::marked::{MarkStart, manifest_mark, open_marks};
use crate::marker::{decode_marker, marker_path};
use crate::metadata::CheckpointMetadata;
use crate::plan_check::{
    LINEAGE_VERSION, Matching, OnDefinitionChange, StoredOperator, check_manifest_operators,
};
use crate::record::{decode_record, pinned_conf};
use crate::recovery::{
    self, MarkReplay, Replay, ReplayOf, StartChecks, StartConfig, Started, StateAssignment,
    StateClaim, StateStart, VerifyError, check_replay, check_sources, left_staged_warning,
    source_warning, start,
};
use crate::released::ReleasedThrough;
use crate::sink::{PreparedTxn, StagedCleanup, StreamSink};
use crate::source::ReadLimit;
use crate::task::Stage;
use crate::trigger::{Profile, StreamTrigger, TriggeredKind};
use crate::txn_mark::ProgressMark;

#[cfg(test)]
pub(crate) mod tests;

/// The start checks of a query without state: a checkpoint that holds the state of an operator is
/// refused, as the plan has none to give it to.
#[derive(Debug, Clone, Copy, Default)]
pub struct Stateless;

impl StartChecks for Stateless {
    fn check_plan(&self, manifest: &Manifest) -> Result<(), KrishivError> {
        check_manifest_operators(
            &manifest.operators,
            &[],
            Matching::Ordinal,
            true,
            OnDefinitionChange::Spark,
        )
        .map(|_| ())
    }

    fn check_fall_back(
        &self,
        _restored: &Manifest,
        _cleaned_past: bool,
    ) -> Result<(), KrishivError> {
        Err(unsupported("falling back past a damaged checkpoint"))
    }

    fn ancestry_depth(&self, _snapshot: &StateSnapshot) -> Option<u16> {
        None
    }

    async fn verify(
        &self,
        _snapshot: &StateSnapshot,
        _depth: VerifyDepth,
    ) -> Result<(), VerifyError> {
        Ok(())
    }
}

/// The start checks of a run, and where the state its operators open comes from.
pub trait RunState: StartChecks {
    /// What each operator opens its state from. The run holds the claim until its tasks closed.
    ///
    /// # Errors
    ///
    /// The plan's operators do not fit the checkpoint, or their state exceeds a limit.
    fn assign(&self, _started: &Started) -> Result<StateAssignment, KrishivError> {
        Ok(StateAssignment::stateless())
    }

    /// The WARN of a start whose plan defines a restored operator otherwise than the checkpoint.
    fn definition_warning(&self, _started: &Started) -> Option<String> {
        None
    }

    /// Takes back the claim of a run that ended, for the next start.
    fn give_back(&self, _claim: Option<StateClaim>) {}

    /// What removes the durable state that older generations left, for the run of `generation`
    /// over the checkpoint `store`; `None` when the query has no durable state.
    fn sweeper(&self, _store: Arc<dyn CheckpointStore>, _generation: u32) -> Option<Sweeper> {
        None
    }
}

impl RunState for Stateless {}

impl RunState for StateStart {
    fn assign(&self, started: &Started) -> Result<StateAssignment, KrishivError> {
        StateStart::assign(self, started)
    }

    fn definition_warning(&self, started: &Started) -> Option<String> {
        StateStart::definition_warning(self, started)
    }

    fn give_back(&self, claim: Option<StateClaim>) {
        StateStart::give_back(self, claim);
    }

    fn sweeper(&self, store: Arc<dyn CheckpointStore>, generation: u32) -> Option<Sweeper> {
        StateStart::sweeper(self, store, generation)
    }
}

/// What a run is made of: the lowered plan, the sink, the trigger and the checkpoint.
pub struct QueryRun {
    /// The query's source, operators and output schema.
    pub lowered: LoweredQuery,
    /// Where the rows go.
    pub sink: Arc<dyn StreamSink>,
    /// The sink's id in the checkpoint.
    pub sink_id: SinkId,
    /// Spark's trigger as given.
    pub trigger: StreamTrigger,
    /// The source as the driver reports it.
    pub source: SourceFacts,
    /// How much one epoch reads.
    pub limit: ReadLimit,
    /// The number of tasks.
    pub parallelism: u32,
    /// The session's streaming settings at start. The pinned ones of the newest epoch record win.
    pub settings: BTreeMap<String, String>,
    /// The Spark release line (`"4.2"`), for the defaults of the pinned settings.
    pub spark_line: String,
    /// The encoded plan with its source. A sink whose tasks commit replays a recorded epoch only
    /// under the same one ([`StreamSink::marks`]); not read for any other sink.
    pub plan_identity: Vec<u8>,
    /// The checkpoint folder.
    pub root: CheckpointRoot,
    /// The metadata of a new checkpoint; a stored one wins.
    pub metadata: CheckpointMetadata,
    /// The settings of the recovery.
    pub start: StartConfig,
    /// The number of key-group ranges a manifest names.
    pub key_group_ranges: u32,
    /// The plan features a manifest names.
    pub plan_features: BTreeSet<String>,
    /// The query the tasks run in.
    pub query: Arc<QueryContext>,
    /// What the tasks run on.
    pub executor: Arc<dyn Executor>,
    /// The clock of the run's timeouts.
    pub clock: Arc<dyn krishiv_memory::Clock>,
}

impl std::fmt::Debug for QueryRun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryRun")
            .field("trigger", &self.trigger)
            .field("source", &self.source.name)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

/// Runs `run` until its trigger is done, it is cancelled or it fails.
///
/// `on_started` gets the cancel handle once the source and the sink are open and the tasks run; a
/// failure before that is a failure to start. The future is not `Send`: the caller gives the query
/// a thread of its own.
///
/// # Errors
/// A refused start (S0 §5.4), a source, sink, task or checkpoint failure, and
/// `KRISHIV_UNSUPPORTED_FEATURE` for a continuous or real-time trigger, a bounded trigger with a
/// source that refuses it, a start that would fall back past a damaged checkpoint, or state in more
/// than one task or partition.
pub async fn run_query<C: RunState + Sync>(
    mut run: QueryRun,
    checks: &C,
    env: &dyn DriverEnv,
    on_started: impl FnOnce(LocalCancel),
) -> Result<DriveEnd, KrishivError> {
    run.trigger.check_at_start(&run.settings)?;
    // The floor only sizes a continuous trigger, refused here.
    let profile = Profile::of_trigger(run.trigger, Duration::ZERO);
    if matches!(profile, Profile::Continuous { .. }) {
        return Err(unsupported("a continuous or real-time trigger"));
    }
    let bounded = matches!(
        run.trigger,
        StreamTrigger::Once | StreamTrigger::AvailableNow
    );
    if bounded && run.lowered.source().refuses_bounded_triggers() {
        return Err(unsupported(&format!(
            "Trigger.AvailableNow or Trigger.Once with the source {}, whose messages are still at the broker when the query starts",
            run.source.name
        )));
    }
    let writer = WriterId::random();
    let log = CheckpointLog::new(run.root.clone(), writer);
    let metadata = log.open_metadata(run.metadata).await?;
    let replay = match run.sink.marks() {
        None => None,
        Some(sink) => {
            if run.start.claim.expected_checkpoint.is_some() {
                // The epochs it gives up can be committed in the output already.
                return Err(crate::marked::refused(
                    "the start names a checkpoint to go back to, and the output cannot be taken \
                     back"
                        .to_owned(),
                ));
            }
            let of = ReplayOf {
                query: metadata.query_id,
                sink: &run.sink_id,
                plan: &run.plan_identity,
                parallelism: run.parallelism,
            };
            let replay = check_replay(&log, sink, &of).await?;
            run.start.txn_ids.clone_from(&replay.txn_ids);
            Some(replay)
        }
    };
    // A start refused or failed in here has written its own end record.
    let started = start(&log, &run.start, checks).await?;
    let mut stateful = false;
    let result = match checks.assign(&started) {
        Ok(mut assignment) => {
            stateful = !assignment.operators.is_empty();
            let claim = assignment.claim.take();
            if let Some(warning) = checks.definition_warning(&started) {
                env.warn(&warning);
            }
            let sweeper = checks.sweeper(Arc::new(run.root.clone()), started.generation);
            let warn = |message: &str| env.warn(message);
            let sweep = RunSweep::new(sweeper, &*run.clock, &warn);
            let generation = Generation {
                log: &log,
                metadata,
                started: &started,
                replay,
                assignment: &assignment,
                sweep: &sweep,
            };
            let result = run_generation(&run, generation, profile, env, on_started).await;
            checks.give_back(claim);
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
    match (result, written) {
        (Ok(end), Ok(())) => Ok(end),
        (Ok(_), Err(e)) | (Err(e), Ok(())) => Err(e),
        (Err(e), Err(end)) => {
            // The query's own failure is the one to report.
            env.warn(&format!(
                "the end of the failed run was not recorded: {end}"
            ));
            Err(e)
        }
    }
}

/// The generation a run took, and what it goes on from.
struct Generation<'a> {
    log: &'a CheckpointLog,
    metadata: CheckpointMetadata,
    started: &'a Started,
    /// What the start found to replay, when the sink's tasks commit with marks.
    replay: Option<MarkReplay>,
    assignment: &'a StateAssignment,
    sweep: &'a RunSweep<'a>,
}

impl Generation<'_> {
    /// Recovery steps 2 to 4 of a sink whose tasks commit: the newest mark per task.
    async fn open_marks(
        &self,
        run: &QueryRun,
    ) -> Result<Option<BTreeMap<u32, ProgressMark>>, KrishivError> {
        let (Some(sink), Some(replay)) = (run.sink.marks(), &self.replay) else {
            return Ok(None);
        };
        let restored = self.started.restored.as_ref();
        if restored.map(|m| m.epoch) != replay.durable
            || !self.started.replay.chain.iter().eq(replay.recorded.keys())
        {
            // A manifest or record came between the two reads: an older run is still going.
            return Err(concurrent_update(&GenerationStart::path(
                self.started.generation,
            )));
        }
        let mut in_manifest = Vec::new();
        if let Some(manifest) = restored.and_then(|m| m.sinks.get(&run.sink_id)) {
            for txn in &manifest.open {
                in_manifest.extend(manifest_mark(self.metadata.query_id, txn)?);
            }
        }
        // The task numbers of every earlier run on this topic: `start` merged them.
        let tasks = self
            .started
            .txn_ids
            .iter()
            .filter(|t| replay.txn_ids.iter().any(|own| own.same_topic(t)))
            .map(|t| t.ids)
            .max()
            .unwrap_or(replay.parallelism);
        let start = MarkStart {
            query: self.metadata.query_id,
            sink: &run.sink_id,
            generation: self.started.generation,
            restored: replay.durable,
            recorded: &replay.recorded,
            left_out: &replay.left_out,
            in_manifest: &in_manifest,
            tasks,
        };
        open_marks(sink, self.log, &start).await.map(Some)
    }
}

/// Everything after the generation is taken: restore, close the open group, replay, new epochs.
async fn run_generation(
    run: &QueryRun,
    generation: Generation<'_>,
    profile: Profile,
    env: &dyn DriverEnv,
    on_started: impl FnOnce(LocalCancel),
) -> Result<DriveEnd, KrishivError> {
    let started = generation.started;
    let query_id = generation.metadata.query_id;
    let log = generation.log;
    let assignment = generation.assignment;
    let sweep = generation.sweep;
    if started.fall_back.is_some() {
        return Err(unsupported("falling back past a damaged checkpoint"));
    }
    let restored = started.restored.as_ref();
    if let Some(kept) = &assignment.partitions_kept {
        env.warn(&format!(
            "the checkpoint has {} state partitions, so the configured {} is not used",
            kept.checkpointed, kept.configured
        ));
    }
    // The source was built, with its id, before the start read the checkpoint.
    if !matches!(started.sources.as_slice(), [s] if s.id == run.source.id) {
        return Err(unsupported(
            "a source whose id is not its place in the plan",
        ));
    }
    if let Some(manifest) = restored {
        check_source(run, manifest, env).await?;
    }
    if started.failed_starts.warn() {
        env.warn(&format!(
            "the query failed to start {} times since its newest checkpoint",
            started.failed_starts.count
        ));
    }
    if started.depth_warning() {
        env.warn(&format!(
            "the newest checkpoint's state is {} snapshots deep",
            started.depth
        ));
    }
    let stored = Stored::read(&run.root, restored.map(|m| m.epoch), &started.replay.chain).await?;
    if let Some(replay) = &generation.replay {
        stored.check_recorded(replay, restored)?;
    }
    let replayed = stored.replayed(restored.map(|m| m.epoch));
    for removed in &started.removed_sources {
        env.warn(&removed_source_warning(removed, replayed));
    }
    let conf_record = started.conf_record.as_ref().map(|r| &r.record);
    let conf = stored.conf(conf_record, &run.spark_line, &run.settings);
    // What the epochs run under: the session's settings with the checkpoint's pinned ones on top.
    let mut settings = run.settings.clone();
    settings.extend(conf.iter().map(|(k, v)| (k.clone(), v.clone())));

    let staged = commits_staged(run.sink.as_ref());
    // The marker of the restored group does not count then (S0 §5.4 step 4), and no surface rolls a
    // query of this run back.
    if staged && restored.is_some_and(|m| started.start_header.rollback_epoch == Some(m.epoch.0)) {
        return Err(unsupported(
            "a rolled back checkpoint with a sink that stages its rows",
        ));
    }
    let named = restored.map_or_else(Vec::new, |m| staged_txns(m, &run.sink_id));
    let counted = if staged {
        own_or_open(&named, run.sink.as_ref(), stored.committed)
    } else {
        Vec::new()
    };
    let mut start = local_start(restored, &run.sink_id, &counted, stored.committed);
    let closed_through = start.committed_through.max(stored.committed);
    if staged && !goes_on(&named, run.sink.as_ref()) {
        // It is the newest commit in another sink's target.
        start.committed_through = None;
    }
    if !staged {
        // `start` counts no staged group here, and the marker may know more than the manifest.
        refuse_dropped_rows(&named, closed_through)?;
    }
    // No task runs yet: this drops the rows that a failed run staged and no manifest names, before
    // their epochs are replayed.
    let writers = log.start_writers().await?;
    let left = run
        .sink
        .recover(
            query_id,
            &run.sink_id,
            StagedCleanup {
                generation: started.generation,
                writer: log.writer(),
                committed_through: start.committed_through,
                closed_through,
                floor: None,
                // Not the closed groups: they wait for nothing, and after a change of the sink this
                // one cannot read them.
                keep: &start.open,
                writers: &writers,
            },
        )
        .await?;
    if let Some(warning) = left_staged_warning(&BTreeMap::from([(run.sink_id.clone(), left)])) {
        env.warn(&warning);
    }

    let marks = generation.open_marks(run).await?;
    let parallelism = generation
        .replay
        .as_ref()
        .map_or(run.parallelism, |replay| replay.parallelism);
    if parallelism != run.parallelism {
        env.warn(&format!(
            "the query runs with {parallelism} tasks, as the epochs it replays did; the new number \
             of {} applies from its next start",
            run.parallelism
        ));
    }

    let released = ReleasedThrough::default();
    let tasks = run.lowered.tasks(
        &TaskRun {
            query_id,
            generation: started.generation,
            writer: log.writer(),
            conf: Arc::new(settings.clone()),
            query: Arc::clone(&run.query),
            executor: Arc::clone(&run.executor),
            released: released.clone(),
            first_epoch: start
                .restored
                .map_or(EpochId(0), |e| EpochId(e.0.saturating_add(1))),
        },
        parallelism,
        assignment,
    )?;
    let no_data_epochs = (tasks.iter().flat_map(|task| &task.stages))
        .filter_map(|stage| match stage {
            Stage::Stateful(op) => Some(op.no_data_epoch()),
            Stage::Stateless(_) => None,
        })
        .collect();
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
    let mut io = LocalQuery {
        sources: vec![Arc::clone(run.lowered.source())],
        sink: Arc::clone(&run.sink),
        sink_id: run.sink_id.clone(),
        tasks,
        query: Arc::clone(&run.query),
        executor: Arc::clone(&run.executor),
        clock: Arc::clone(&run.clock),
        store: Arc::new(run.root.clone()),
        manifest: ManifestFacts {
            query_id,
            generation: started.generation,
            key_group_hash: run.start.key_group_hash,
            key_groups: run.start.key_groups,
            key_group_ranges: if assignment.operators.is_empty() {
                run.key_group_ranges
            } else {
                assignment.partitions
            },
            next_operator_id: restored
                .map_or(0, |m| m.next_operator_id)
                .max(assignment.next_operator_id),
            next_state_slot: restored
                .map_or(0, |m| m.next_state_slot)
                .max(assignment.next_state_slot),
            operators: stored_operators(assignment)?,
            plan_features: run.plan_features.clone(),
        },
        start,
        marks,
    }
    .start()?;
    on_started(io.canceller());

    let epochs = async {
        let cadence = Cadence::from_conf(
            &settings,
            cadence::Profile::EpochBatched {
                trigger: match profile {
                    Profile::EpochBatched { interval } => interval,
                    _ => Duration::ZERO,
                },
            },
        )?;
        let config = LoopConfig {
            generation: started.generation,
            start_slot: started.start_slot,
            start_header: started.start_header.clone(),
            writer: log.writer(),
            sources: started.sources.clone(),
            tasks: task_sources.keys().copied().collect(),
            task_sources,
            limit: run.limit.clone(),
            conf,
            commit_every: cadence.commit_every,
            close_timeout: cadence.close_timeout,
            commit_retry: cadence.commit_retry,
            aligned_tasks,
            previous: None,
            destructive_hold_back: true,
            released,
            cancel_grace_period: cadence.cancel_grace_period,
            replay: generation
                .replay
                .as_ref()
                .map(|replay| replay.facts.clone()),
        };
        let mut epochs = EpochBatchedLoop::new(
            &io,
            &io,
            config,
            watermarks(
                &settings,
                run.lowered.delays_ms(),
                stored.newest(),
                restored,
            )?,
            NoDataRule::new(
                no_data_batches(&settings),
                profile == Profile::Triggered(TriggeredKind::Once),
            ),
            EpochId::FIRST,
        )
        .with_profile(profile.kind())
        .with_no_data_epochs(no_data_epochs)
        .with_retention(retention(log, &settings).await?)
        .resume(stored.resume(&io, restored, &started.replay).await?)?;

        let result = run_epochs(&mut epochs, &io, run, profile, &settings, env).await;
        // A cancelled `foreachBatch` call still running keeps the query active, so a new start of it
        // cannot overlap with the call (S0 §2.7).
        epochs.wait_straggler().await;
        result
    };
    let result = sweep.beside(Box::pin(epochs)).await;
    // On every way out: a task inside the user's `foreach` writer would write next to a new start,
    // and one with state would still hold it when the claim on the state goes back.
    io.stop_tasks().await;
    // A stopped query does not wait for a sweep.
    if matches!(result, Ok(DriveEnd::Terminated)) {
        sweep.last().await;
    }
    result
}

/// The manifest's entries of the operators that keep state.
pub(crate) fn stored_operators(
    assignment: &StateAssignment,
) -> Result<BTreeMap<StateOperatorId, StoredOperator>, KrishivError> {
    let mut stored = BTreeMap::new();
    for (index, operator) in assignment.operators.iter().enumerate() {
        let ordinal = u32::try_from(index).map_err(|_| InternalError {
            message: format!("operator {index} has no ordinal"),
        })?;
        stored.insert(
            operator.id,
            StoredOperator {
                ordinal,
                lineage_version: LINEAGE_VERSION,
                descriptor: operator.descriptor.clone(),
                places: operator.layout.states.clone(),
                ttl: None,
            },
        );
    }
    Ok(stored)
}

/// Closes the restored group, drives the epochs and ends the tasks.
async fn run_epochs(
    epochs: &mut EpochBatchedLoop<'_>,
    io: &LocalIo,
    run: &QueryRun,
    profile: Profile,
    settings: &BTreeMap<String, String>,
    env: &dyn DriverEnv,
) -> Result<DriveEnd, KrishivError> {
    // S0 §5.4 step 4: the manifest's open epochs are committed before any new epoch.
    if epochs.close_group().await?.is_none() {
        return Ok(DriveEnd::Cancelled);
    }
    let driver = DriverConf::from_settings(settings)?;
    let sources = std::slice::from_ref(&run.source);
    let end = drive(profile, driver, sources, epochs, env).await?;
    // A stop has closed the group itself, and its loop takes no more calls.
    let closed = match end {
        DriveEnd::Cancelled => false,
        DriveEnd::Stopped => true,
        _ => epochs.close_group().await?.is_some(),
    };
    if !closed {
        return Ok(DriveEnd::Cancelled);
    }
    io.end_tasks();
    if !epochs.wait_for_close().await {
        env.warn("a task of the finished query did not close in time and is being stopped");
    }
    Ok(end)
}

/// The log line for a source the query no longer has (D9): its name and id, and the epochs that
/// are replayed without it, whose rows from it are lost.
fn removed_source_warning(removed: &SourceEntry, replayed: Option<(EpochId, EpochId)>) -> String {
    let name = removed
        .name
        .as_deref()
        .map_or_else(String::new, |n| format!("`{n}` "));
    let lost = match replayed {
        None => String::new(),
        Some((first, last)) if first == last => {
            format!("; epoch {} is replayed without its rows", first.0)
        }
        Some((first, last)) => format!(
            "; epochs {} to {} are replayed without its rows",
            first.0, last.0
        ),
    };
    format!(
        "the checkpoint's source {name}(id {}) is no longer in the query; its id is not used \
         again{lost}",
        removed.id
    )
}

/// The checkpoint files a restart continues from.
pub(crate) struct Stored {
    /// The records from the open group on, oldest first, with their file bytes.
    records: Vec<(EpochRecord, Vec<u8>)>,
    /// The newest closed group.
    pub(crate) committed: Option<EpochId>,
    /// The groups above it whose marker file is damaged: committed again, their files left as they are.
    damaged: Vec<EpochId>,
}

impl Stored {
    pub(crate) async fn read(
        store: &dyn CheckpointStore,
        durable: Option<EpochId>,
        chain: &[EpochId],
    ) -> Result<Self, KrishivError> {
        let (committed, damaged) = newest_marker(store, durable).await?;
        // The durable epoch's record is always needed: the next epoch starts at its ends.
        let from = durable.map(|d| {
            committed
                .and_then(EpochId::next)
                .map_or(0, |c| c.0.min(d.0))
        });
        let mut epochs: Vec<u64> = store
            .list("epochs/")
            .await?
            .iter()
            .filter_map(|path| {
                path.strip_prefix("epochs/")?
                    .strip_suffix(".json")?
                    .parse()
                    .ok()
            })
            .filter(|e| from.is_none_or(|from| *e >= from))
            // A record past the durable epoch that the replay skips is never read.
            .filter(|e| durable.is_some_and(|d| *e <= d.0) || chain.contains(&EpochId(*e)))
            .collect();
        epochs.sort_unstable();
        let mut records = Vec::with_capacity(epochs.len());
        for epoch in epochs {
            // Listed but gone: an older run still cleans up, and `resume` names a missing record.
            let Some(bytes) = store
                .read(&crate::record::record_path(EpochId(epoch)))
                .await?
            else {
                continue;
            };
            records.push((decode_record(EpochId(epoch), &bytes)?.body, bytes));
        }
        Ok(Self {
            records,
            committed,
            damaged,
        })
    }

    /// The first and last recorded epoch past the `durable` one: the epochs this start replays.
    fn replayed(&self, durable: Option<EpochId>) -> Option<(EpochId, EpochId)> {
        let mut epochs = self
            .records
            .iter()
            .map(|(record, _)| record.context.epoch)
            .filter(|epoch| durable.is_none_or(|d| *epoch > d));
        let first = epochs.next()?;
        Some((first, epochs.next_back().unwrap_or(first)))
    }

    pub(crate) fn newest(&self) -> Option<&EpochRecord> {
        self.records.last().map(|(record, _)| record)
    }

    /// The pinned settings of the next epochs: the newest record's win, as in Spark, and a key it
    /// lacks takes the session's.
    pub(crate) fn conf(
        &self,
        pinned: Option<&EpochRecord>,
        line: &str,
        settings: &BTreeMap<String, String>,
    ) -> BTreeMap<String, String> {
        let mut conf = pinned_conf(line, |key| settings.get(key).cloned());
        if let Some(record) = pinned.or(self.newest()) {
            conf.extend(record.conf.clone());
        }
        conf
    }

    /// A run that still writes can add or replace a record between the replay check and this
    /// read; only the records the check passed are replayed.
    fn check_recorded(
        &self,
        replay: &MarkReplay,
        restored: Option<&Manifest>,
    ) -> Result<(), KrishivError> {
        let durable = restored.map(|m| m.epoch);
        for (record, _) in &self.records {
            let epoch = record.context.epoch;
            if durable.is_some_and(|d| epoch <= d) {
                continue;
            }
            let checked = replay.recorded.get(&epoch);
            if checked.is_none() || checked != record.replay.as_ref().map(|r| &r.id) {
                return Err(crate::checkpoint_file::concurrent_update(
                    &crate::record::record_path(epoch),
                ));
            }
        }
        Ok(())
    }

    /// What the loop continues from. The records past the manifest are replayed, not written
    /// again, so `io` is told their end offsets here.
    pub(crate) async fn resume(
        self,
        io: &LocalIo,
        restored: Option<&Manifest>,
        replay: &Replay,
    ) -> Result<Resume, KrishivError> {
        let durable = restored.map(|m| m.epoch);
        for group in &self.damaged {
            io.keep_damaged_marker(&marker_path(*group));
        }
        for (record, bytes) in &self.records {
            let epoch = record.context.epoch;
            if durable.is_none_or(|d| epoch > d) {
                io.remember_record(&crate::record::record_path(epoch), bytes)
                    .await?;
            }
        }
        Ok(Resume {
            records: self.records.into_iter().map(|(record, _)| record).collect(),
            durable,
            ended_splits: restored.map(ended_splits).unwrap_or_default(),
            cuts: Vec::new(),
            b_max: None,
            first_new: Some(replay.first_new),
            starts: replay.start_offsets.clone(),
            committed: self.committed,
            manifests: restored
                .map(|m| (m.epoch, m.source_offsets.clone()))
                .into_iter()
                .collect(),
            late_rows: restored.map(|m| m.late_rows.clone()).unwrap_or_default(),
            future_rows: restored.map(|m| m.future_rows.clone()).unwrap_or_default(),
            bad_records: restored.map_or(0, |m| m.bad_records),
            source_loss: restored.map(|m| m.source_loss.clone()).unwrap_or_default(),
            // The committed epoch's own: the durable manifest's is a later one while its group
            // is open, and unknown until that group commits.
            data_time_us: restored
                .filter(|m| self.committed == Some(m.epoch))
                .and_then(|m| m.data_time_us),
        })
    }
}

/// The newest group with a readable marker, and the groups above it with a damaged one. A damaged marker
/// counts as absent (S0 §5.4 step 4): the group is committed again, which the sink answers as already done.
async fn newest_marker(
    store: &dyn CheckpointStore,
    durable: Option<EpochId>,
) -> Result<(Option<EpochId>, Vec<EpochId>), KrishivError> {
    let mut groups: Vec<u64> = store
        .list("commits/")
        .await?
        .iter()
        .filter_map(|path| path.strip_prefix("commits/")?.parse().ok())
        .filter(|c| durable.is_some_and(|d| *c <= d.0))
        .collect();
    groups.sort_unstable();
    let mut damaged = Vec::new();
    for c in groups.into_iter().rev().map(EpochId) {
        let Some(bytes) = store.read(&marker_path(c)).await? else {
            continue;
        };
        match decode_marker(c, &bytes) {
            Ok(_) => return Ok((Some(c), damaged)),
            Err(e) if e.is_corrupt() => damaged.push(c),
            Err(e) => return Err(e.into()),
        }
    }
    Ok((None, damaged))
}

/// `staged` are the transactions the manifest names ([`staged_txns`]), `marked` the newest group
/// with a marker.
pub(crate) fn local_start(
    restored: Option<&Manifest>,
    sink_id: &SinkId,
    staged: &[PreparedTxn],
    marked: Option<EpochId>,
) -> LocalStart {
    let Some(manifest) = restored else {
        return LocalStart::default();
    };
    // A manifest is written before its group commits, so the marker may know more than it says.
    let (done, open): (Vec<_>, Vec<_>) = staged.iter().partition(|t| Some(t.epoch) <= marked);
    // Not the marker's epoch: a group without rows gets a marker and leaves the sink's mark alone.
    let held = done
        .iter()
        .filter(|t| t.has_file_actions)
        .map(|t| t.epoch)
        .max();
    let committed_through = manifest
        .sinks
        .get(sink_id)
        .and_then(|sink| sink.committed_through);
    LocalStart {
        offsets: manifest.source_offsets.clone(),
        committed_through: committed_through.max(held),
        restored: Some(manifest.epoch),
        open: open.into_iter().cloned().collect(),
    }
}

/// The transactions `manifest` names for the sink: its open ones and those of the groups it lists.
fn staged_txns(manifest: &Manifest, sink_id: &SinkId) -> Vec<PreparedTxn> {
    let sink = manifest.sinks.get(sink_id).filter(|sink| !sink.removed);
    sink.into_iter()
        .flat_map(|s| s.groups.iter().flat_map(|g| &g.txns).chain(&s.open))
        .cloned()
        .collect()
}

/// The transactions of `named` that count at the start of `sink`: without those of another kind of
/// sink whose group is closed. An open one stays, as its rows wait.
fn own_or_open(
    named: &[PreparedTxn],
    sink: &dyn StreamSink,
    marked: Option<EpochId>,
) -> Vec<PreparedTxn> {
    let counts = |txn: &&PreparedTxn| Some(txn.epoch) > marked || sink.stages_as(txn);
    named.iter().filter(counts).cloned().collect()
}

/// Whether the sink that wrote the checkpoint is of the kind of `sink`, which stages its rows. Such a
/// sink prepares a transaction in every epoch, also in one without rows, so the newest ones tell.
fn goes_on(named: &[PreparedTxn], sink: &dyn StreamSink) -> bool {
    let newest = named.iter().map(|txn| txn.epoch).max();
    let mut last = named.iter().filter(|txn| Some(txn.epoch) == newest);
    newest.is_some() && last.all(|txn| sink.stages_as(txn))
}

/// Refuses a sink that stages no rows while the checkpoint holds staged rows of the sink before it
/// above `through`, the newest group known to be committed: the source offsets are past them, so
/// nothing would write them any more.
fn refuse_dropped_rows(
    staged: &[PreparedTxn],
    through: Option<EpochId>,
) -> Result<(), KrishivError> {
    let waits = |txn: &&PreparedTxn| txn.has_file_actions && Some(txn.epoch) > through;
    match staged.iter().filter(waits).map(|txn| txn.epoch).min() {
        None => Ok(()),
        Some(epoch) => Err(KrishivStreamSinkChanged {
            epoch: epoch.0.to_string(),
            staged: "a sink that commits them after the checkpoint".to_owned(),
            now: "a sink that does not read them".to_owned(),
        }
        .into()),
    }
}

fn ended_splits(manifest: &Manifest) -> BTreeSet<SourceSplit> {
    manifest
        .ended_splits
        .iter()
        .flat_map(|(source, splits)| {
            splits.iter().map(|split| SourceSplit {
                source: *source,
                split: split.clone(),
            })
        })
        .collect()
}

/// The tracker of a query whose watermarks have these delays, at the later of the newest record's
/// watermark and the restored manifest's: the record was written before its epoch's rows were seen.
pub(crate) fn watermarks(
    settings: &BTreeMap<String, String>,
    delays_ms: &BTreeMap<WatermarkId, i64>,
    newest: Option<&EpochRecord>,
    restored: Option<&Manifest>,
) -> Result<WatermarkTracker, KrishivError> {
    let name = settings
        .get("spark.sql.streaming.multipleWatermarkPolicy")
        .map_or("min", String::as_str);
    let policy = MultipleWatermarkPolicy::from_conf(name).ok_or_else(|| InternalError {
        message: format!("the watermark policy '{name}' passed the settings check"),
    })?;
    let mut tracker = WatermarkTracker::epoch_batched(policy, delays_ms.clone());
    if let Some(record) = newest {
        let global_ms = restored
            .and_then(|m| m.watermarks.values().max())
            .map_or(i64::MIN, |us| us.div_euclid(1000));
        tracker.restore(record.context.watermark, global_ms);
    }
    Ok(tracker)
}

pub(crate) fn no_data_batches(settings: &BTreeMap<String, String>) -> bool {
    settings
        .get("spark.sql.streaming.noDataMicroBatches.enabled")
        .is_none_or(|v| !v.trim().eq_ignore_ascii_case("false"))
}

/// The retained manifests, from the ones found in the checkpoint.
pub(crate) async fn retention(
    log: &CheckpointLog,
    settings: &BTreeMap<String, String>,
) -> Result<Retention, KrishivError> {
    let mut view = log.view().await?;
    log.extend(&mut view).await?;
    while log.read_next(&mut view).await? {}
    let found: Vec<_> = view
        .candidates()
        .filter_map(|candidate| {
            let epoch = candidate.header.and_then(|h| h.epoch)?;
            let state = match candidate.manifest {
                Ok(_) => ManifestState::Usable,
                Err(_) => ManifestState::Unreadable,
            };
            let slot = candidate.slot;
            Some((
                Checkpoint {
                    epoch: EpochId(epoch),
                    slot,
                },
                state,
            ))
        })
        .collect();
    Ok(Retention::new(min_epochs_to_retain(settings)?, found))
}

/// Refuses a restart on a source that holds other data than the checkpoint's; with
/// `failOnDataLoss=false` it warns instead.
async fn check_source(
    run: &QueryRun,
    manifest: &Manifest,
    env: &dyn DriverEnv,
) -> Result<(), KrishivError> {
    let source = Arc::clone(run.lowered.source());
    let facts = [recovery::SourceFacts::read(source, run.source.name.clone()).await?];
    check_sources(&facts, manifest)?;
    if let Some(warning) = source_warning(&facts, manifest)? {
        env.warn(&warning);
    }
    Ok(())
}

/// Writes `generations/<g>.end`. A stateless query opened no state, so none is left behind;
/// `state_removed` is false for one that did, whose state stays for the sweep.
pub(crate) async fn write_end(
    log: &CheckpointLog,
    started: &Started,
    reason: EndReason,
    state_removed: bool,
) -> Result<(), KrishivError> {
    let restored = started.restored.as_ref().map(|m| m.epoch.0);
    let last_manifest = log
        .view()
        .await?
        .highest_epoch()?
        .map(|e| e.0)
        .filter(|e| restored.is_none_or(|r| *e > r));
    log.create_end(
        started.generation,
        &GenerationEnd {
            reason,
            verify: started.end_verify(false),
            state_removed,
            last_manifest,
        },
    )
    .await
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}
