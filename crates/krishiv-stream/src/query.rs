// SPDX-License-Identifier: Apache-2.0
//! One run of a streaming query on this process, from its recovery to its end record (DS-2 §2):
//! `run_query` is the only entry the session calls.
//!
//! The order is S0 §5.4's: the metadata file, the generation and the checks of
//! [`recovery::start`], the sink's staged leftovers, the tasks, the open group of the restored
//! manifest, the epochs that have a record but no manifest, then new epochs as the trigger says. A
//! real-time trigger and `krishiv.mode=continuous` run the continuous loop instead of the
//! epoch-batched one (`query/continuous.rs`); a restart may change between the two
//! (`query/switch.rs`).
//! Whatever ends the run after its generation began, `generations/<g>.end` records it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::{Executor, QueryContext};
use krishiv_state::{StateOperatorId, StateSnapshot};
use krishiv_types::stream::{
    EpochId, EpochRecord, ProfileKind, SinkId, SourceEntry, SourceSplit, WatermarkId, WatermarkView,
};

use crate::checkpoint_file::WriterId;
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
use crate::future_rows::{FutureRowsPolicy, record_policy, recorded_policy};
use crate::generation::{EndReason, GenerationEnd, VerifyDepth};
use crate::local::{LocalCancel, LocalInput, LocalIo, LocalQuery, LocalStart, ManifestFacts};
use crate::lower::{LoweredQuery, TaskRun};
use crate::manifest::Manifest;
use crate::marker::{decode_marker, marker_path};
use crate::metadata::CheckpointMetadata;
use crate::plan_check::{
    LINEAGE_VERSION, Matching, OnDefinitionChange, StoredOperator, check_manifest_operators,
};
use crate::record::{decode_record, pinned_conf};
use crate::recovery::{
    self, Replay, StartChecks, StartConfig, Started, StateAssignment, StateClaim, StateStart,
    VerifyError, check_sources, left_staged_warning, source_warning, start,
};
use crate::released::ReleasedThrough;
use crate::sink::{StagedCleanup, StreamSink};
use crate::source::ReadLimit;
use crate::task::Stage;
use crate::trigger::{ContinuousParity, Profile, RunTrigger, TriggeredKind};

mod continuous;
mod switch;
#[cfg(test)]
mod tests;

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
    /// Spark's trigger as given, or `krishiv.mode=continuous`.
    pub trigger: RunTrigger,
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
/// `KRISHIV_UNSUPPORTED_FEATURE` for a legacy continuous trigger, a continuous run (a real-time
/// trigger or `krishiv.mode=continuous`) with `foreachBatch` or with a watermark that is not on the
/// source's own column, a bounded trigger with a source that refuses it, a start that would fall
/// back past a damaged checkpoint, or state in more than one task or partition.
pub async fn run_query<C: RunState + Sync>(
    run: QueryRun,
    checks: &C,
    env: &dyn DriverEnv,
    on_started: impl FnOnce(LocalCancel),
) -> Result<DriveEnd, KrishivError> {
    run.trigger.check_at_start(&run.settings)?;
    let profile = run.trigger.profile(&run.settings)?;
    continuous::check_run(&run, profile)?;
    if run.trigger.bounded() && run.lowered.source().refuses_bounded_triggers() {
        return Err(unsupported(&format!(
            "Trigger.AvailableNow or Trigger.Once with the source {}, whose messages are still at the broker when the query starts",
            run.source.name
        )));
    }
    let writer = WriterId::random();
    let log = CheckpointLog::new(run.root.clone(), writer);
    let metadata = log.open_metadata(run.metadata).await?;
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
                metadata,
                started: &started,
                assignment: &assignment,
                sweep: &sweep,
            };
            let result = run_generation(&run, &log, generation, profile, env, on_started).await;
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
    metadata: CheckpointMetadata,
    started: &'a Started,
    assignment: &'a StateAssignment,
    sweep: &'a RunSweep<'a>,
}

/// Everything after the generation is taken: restore, close the open group, replay, new epochs.
async fn run_generation(
    run: &QueryRun,
    log: &CheckpointLog,
    generation: Generation<'_>,
    profile: Profile,
    env: &dyn DriverEnv,
    on_started: impl FnOnce(LocalCancel),
) -> Result<DriveEnd, KrishivError> {
    let Generation {
        metadata,
        started,
        assignment,
        sweep,
    } = generation;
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
    let mut stored =
        Stored::read(&run.root, restored.map(|m| m.epoch), &started.replay.chain).await?;
    if !run.lowered.delays_ms().is_empty()
        && !assignment.operators.is_empty()
        && let Some(epoch) =
            switch::open_epoch_of_another_loop(&stored, restored.map(|m| m.epoch), profile.kind())
    {
        return Err(unsupported(&format!(
            "a change between continuous and micro-batch execution while epoch {} of the last run, which has no checkpoint, is still to be replayed: a query with a watermark and state would take other rows for late. Start the query with its previous trigger, stop it after its next progress report, and then change the trigger. With `krishiv.mode=continuous`, set `krishiv.checkpointInterval` no longer than `krishiv.stream.epochInterval` for that run, so that every epoch has a checkpoint",
            epoch.0
        )));
    }
    let cuts = switch::switch(&mut stored, started, profile.kind());
    let replayed = stored.replayed(restored.map(|m| m.epoch));
    for removed in &started.removed_sources {
        env.warn(&removed_source_warning(removed, replayed));
    }
    let conf_record = started.conf_record.as_ref().map(|r| &r.record);
    let mut conf = stored.conf(conf_record, &run.spark_line, &run.settings);
    let mut replayed_policies = BTreeMap::new();
    if !run.lowered.delays_ms().is_empty() {
        replayed_policies = stored.replayed_policies(restored.map(|m| m.epoch))?;
        record_policy(&mut conf, &run.settings);
    }
    // What the epochs run under: the session's settings with the checkpoint's pinned ones on top.
    let mut settings = run.settings.clone();
    settings.extend(conf.iter().map(|(k, v)| (k.clone(), v.clone())));
    run.lowered.check_at_start(&settings, profile)?;

    let mut start = local_start(restored, &run.sink_id);
    start.replayed_policies = replayed_policies;
    // No task runs yet and no transaction of an older run is kept: this drops the rows that a
    // failed run of the same sink object staged, before their epochs are replayed.
    let writers = log.start_writers().await?;
    let left = run
        .sink
        .recover(
            metadata.query_id,
            &run.sink_id,
            StagedCleanup {
                generation: started.generation,
                committed_through: start.committed_through,
                floor: None,
                keep: &[],
                writers: &writers,
            },
        )
        .await?;
    if let Some(warning) = left_staged_warning(&BTreeMap::from([(run.sink_id.clone(), left)])) {
        env.warn(&warning);
    }

    let released = ReleasedThrough::default();
    let tasks = run.lowered.tasks(
        &TaskRun {
            query_id: metadata.query_id,
            generation: started.generation,
            writer: log.writer(),
            conf: Arc::new(settings.clone()),
            query: Arc::clone(&run.query),
            executor: Arc::clone(&run.executor),
            released: released.clone(),
        },
        run.parallelism,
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
    let query = LocalQuery {
        sources: vec![Arc::clone(run.lowered.source())],
        sink: Arc::clone(&run.sink),
        sink_id: run.sink_id.clone(),
        tasks,
        query: Arc::clone(&run.query),
        executor: Arc::clone(&run.executor),
        clock: Arc::clone(&run.clock),
        store: Arc::new(run.root.clone()),
        manifest: ManifestFacts {
            query_id: metadata.query_id,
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
    };
    let mut io = match profile {
        // The loop plans what each task reads; the tasks start with that plan.
        Profile::Continuous { .. } => query.prepare_continuous()?,
        Profile::EpochBatched { .. } | Profile::Triggered(_) => query.start()?,
    };
    on_started(io.canceller());

    let epochs = async {
        let batched =
            |trigger| Cadence::from_conf(&settings, cadence::Profile::EpochBatched { trigger });
        let cadence = match profile {
            // The settings' own intervals, and epochs that adapt.
            Profile::Continuous {
                spark: ContinuousParity::Krishiv,
                ..
            } => Cadence::from_conf(&settings, cadence::Profile::Continuous)?,
            Profile::Continuous {
                epoch_interval,
                checkpoint_interval,
                ..
            } => continuous::cadence(&settings, epoch_interval, checkpoint_interval)?,
            Profile::EpochBatched { interval } => batched(interval)?,
            Profile::Triggered(_) => batched(Duration::ZERO)?,
        };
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
        };
        let retention = retention(log, &settings).await?;
        let delays_ms = run.lowered.delays_ms();
        let newest = stored.newest();
        let watermarks = if matches!(profile, Profile::Continuous { .. }) {
            // One watermark at most (`continuous::check_run`), so the policy makes no difference.
            let tracker = WatermarkTracker::continuous(delays_ms.keys().copied());
            restore_watermarks(tracker, newest, restored)
        } else {
            watermarks(&settings, delays_ms, newest, restored)?
        };
        let resume = stored.resume(&io, restored, &started.replay).await?;
        if matches!(profile, Profile::Continuous { .. }) {
            let epochs = continuous::Epochs {
                config,
                cadence,
                retention,
                resume: Resume { cuts, ..resume },
                restored,
                watermarks,
            };
            return continuous::run_epochs(epochs, &io, env).await;
        }
        let mut epochs = EpochBatchedLoop::new(
            &io,
            &io,
            config,
            watermarks,
            NoDataRule::new(
                no_data_batches(&settings),
                profile == Profile::Triggered(TriggeredKind::Once),
            ),
            EpochId::FIRST,
        )
        .with_profile(profile.kind())
        .with_no_data_epochs(no_data_epochs)
        .with_retention(retention)
        .resume(resume)?;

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
    /// The records from the open group on, oldest first.
    records: Vec<EpochRecord>,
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
            records.push(decode_record(EpochId(epoch), &bytes)?.body);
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
            .map(|record| record.context.epoch)
            .filter(|epoch| durable.is_none_or(|d| *epoch > d));
        let first = epochs.next()?;
        Some((first, epochs.next_back().unwrap_or(first)))
    }

    /// The future-row limit of each epoch past the `durable` one whose record says it.
    fn replayed_policies(
        &self,
        durable: Option<EpochId>,
    ) -> Result<BTreeMap<EpochId, Option<FutureRowsPolicy>>, KrishivError> {
        let mut policies = BTreeMap::new();
        for record in &self.records {
            let epoch = record.context.epoch;
            if durable.is_none_or(|d| epoch > d)
                && let Some(policy) = recorded_policy(&record.conf)?
            {
                policies.insert(epoch, policy);
            }
        }
        Ok(policies)
    }

    pub(crate) fn newest(&self) -> Option<&EpochRecord> {
        self.records.last()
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
        for record in &self.records {
            if durable.is_none_or(|d| record.context.epoch > d) {
                io.remember(record).await?;
            }
        }
        Ok(Resume {
            records: self.records,
            durable,
            ended_splits: restored.map(ended_splits).unwrap_or_default(),
            cuts: Vec::new(),
            b_max: None,
            first_new: Some(replay.first_new),
            starts: replay.start_offsets.clone(),
            recorded: !(replay.chain.is_empty() && replay.skipped.is_empty()),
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

pub(crate) fn local_start(restored: Option<&Manifest>, sink_id: &SinkId) -> LocalStart {
    let Some(manifest) = restored else {
        return LocalStart::default();
    };
    LocalStart {
        offsets: manifest.source_offsets.clone(),
        committed_through: manifest
            .sinks
            .get(sink_id)
            .and_then(|sink| sink.committed_through),
        restored: Some(manifest.epoch),
        split_watermarks: switch::split_watermarks(manifest),
        watermark_us: manifest.watermarks.values().copied().max(),
        replayed_policies: BTreeMap::new(),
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
    let tracker = WatermarkTracker::epoch_batched(policy, delays_ms.clone());
    Ok(restore_watermarks(tracker, newest, restored))
}

/// `tracker` at the later of the newest record's watermark and the restored manifest's. The value
/// that makes a row of the next epoch late is the newest record's, as in Spark, except after a
/// continuous run: its operators had gone on to the manifest's and dropped rows by it.
fn restore_watermarks(
    mut tracker: WatermarkTracker,
    newest: Option<&EpochRecord>,
    restored: Option<&Manifest>,
) -> WatermarkTracker {
    if let Some(record) = newest {
        let global_ms = restored
            .and_then(|m| m.watermarks.values().max())
            .map_or(i64::MIN, |us| us.div_euclid(1000));
        let view = match record.profile {
            ProfileKind::Continuous => WatermarkView::both(
                (record.context.watermark.for_eviction_us).max(global_ms.saturating_mul(1000)),
            ),
            _ => record.context.watermark,
        };
        tracker.restore(view, global_ms);
    }
    tracker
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
