// SPDX-License-Identifier: Apache-2.0
//! One run of a streaming query on this process, from its recovery to its end record (DS-2 §2):
//! `run_query` is the only entry the session calls.
//!
//! The order is S0 §5.4's: the metadata file, the generation and the checks of
//! [`recovery::start`], the open groups of the restored manifest ([`SinkLedger::open`]), the tasks,
//! the epochs that have a record but no checkpoint, then new epochs as the trigger says. The sink's
//! staged leftovers are cleaned at the first commit, when this generation has a checkpoint.
//! Whatever ends the run after its generation began, `generations/<g>.end` records it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::{Executor, QueryContext};
use krishiv_state::{StateOperatorId, StateSnapshot};
use krishiv_types::stream::{EpochId, EpochRecord, SinkId, SourceEntry, SourceSplit};

use crate::checkpoint_file::WriterId;
use crate::checkpoint_log::CheckpointLog;
use crate::checkpoint_root::CheckpointRoot;
use crate::coordinator::cadence::{self, Cadence};
use crate::coordinator::cut::NoDataRule;
use crate::coordinator::drive::{DriveEnd, DriverConf, DriverEnv, SourceFacts, drive};
use crate::coordinator::retention::{Checkpoint, ManifestState, Retention, min_epochs_to_retain};
use crate::coordinator::run::{EpochBatchedLoop, LoopConfig, Resume};
use crate::coordinator::watermark::{MultipleWatermarkPolicy, WatermarkTracker};
use crate::generation::{EndReason, GenerationEnd, VerifyDepth};
use crate::local::{LocalCancel, LocalIo, LocalQuery, LocalStart, ManifestFacts};
use crate::log_view::LogView;
use crate::lower::{LoweredQuery, TaskRun};
use crate::manifest::Manifest;
use crate::metadata::CheckpointMetadata;
use crate::plan_check::{LINEAGE_VERSION, Matching, StoredOperator, check_manifest_operators};
use crate::record::pinned_conf;
use crate::recovery::{
    PlanSinks, SinkLedger, StartChecks, StartConfig, Started, StateAssignment, StateClaim,
    StateStart, VerifyError, manifest_offsets, start,
};
use crate::released::ReleasedThrough;
use crate::sink::StreamSink;
use crate::source::ReadLimit;
use crate::trigger::{Profile, StreamTrigger, TriggeredKind};

#[cfg(test)]
mod tests;

/// The start checks of a query without state: a checkpoint that holds the state of an operator is
/// refused, as the plan has none to give it to.
#[derive(Debug, Clone, Copy, Default)]
pub struct Stateless;

impl StartChecks for Stateless {
    fn check_plan(&self, manifest: &Manifest) -> Result<(), KrishivError> {
        check_manifest_operators(&manifest.operators, &[], Matching::Ordinal, true).map(|_| ())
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

    fn check_fall_back(
        &self,
        _restored: &Manifest,
        _cleaned_past: bool,
    ) -> Result<(), KrishivError> {
        Err(unsupported("falling back past a damaged checkpoint"))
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

    /// Takes back the claim of a run that ended, for the next start.
    fn give_back(&self, _claim: Option<StateClaim>) {}
}

impl RunState for Stateless {}

impl RunState for StateStart {
    fn assign(&self, started: &Started) -> Result<StateAssignment, KrishivError> {
        StateStart::assign(self, started)
    }

    fn give_back(&self, claim: Option<StateClaim>) {
        StateStart::give_back(self, claim);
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
    run: QueryRun,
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
    // A start refused or failed in here has written its own end record.
    let started = start(&log, &run.start, checks).await?;
    let mut stateful = false;
    let result = match checks.assign(&started) {
        Ok(mut assignment) => {
            stateful = !assignment.operators.is_empty();
            let claim = assignment.claim.take();
            let generation = Generation {
                metadata,
                started: &started,
                assignment: &assignment,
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
}

/// Everything after the generation is taken: commit the open groups, restore, replay, new epochs.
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
    let chain = &started.replay.chain;
    let replayed = chain.first().copied().zip(chain.last().copied());
    for removed in &started.removed_sources {
        env.warn(&removed_source_warning(removed, replayed));
    }
    // The newest record's pinned settings win, as in Spark; a key it lacks takes the session's.
    let newest = started.conf_record.as_ref().map(|stored| &stored.record);
    let mut conf = pinned_conf(&run.spark_line, |key| run.settings.get(key).cloned());
    if let Some(record) = newest {
        conf.extend(record.conf.clone());
    }
    // What the epochs run under: the session's settings with the checkpoint's pinned ones on top.
    let mut settings = run.settings.clone();
    settings.extend(conf.iter().map(|(k, v)| (k.clone(), v.clone())));
    let cadence = Cadence::from_conf(
        &settings,
        cadence::Profile::EpochBatched {
            trigger: match profile {
                Profile::EpochBatched { interval } => interval,
                _ => Duration::ZERO,
            },
        },
    )?;

    // S0 §5.4 step 4: the manifest's open epochs are committed before any new epoch.
    let sinks = PlanSinks::from([(run.sink_id.clone(), Arc::clone(&run.sink))]);
    let commit_every = Some(cadence.commit_every);
    let ledger = SinkLedger::open(log, started, metadata.query_id, sinks, commit_every).await?;
    let committed = ledger.committed();
    let start = local_start(restored, &run.sink_id, committed);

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
    let task_ids = tasks.iter().map(|t| t.ctx.task).collect();
    let io = LocalQuery {
        source: Arc::clone(run.lowered.source()),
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
            writer: log.writer(),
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
            operators: stored_operators(assignment)?,
            plan_features: run.plan_features.clone(),
        },
        ledger,
        start,
    }
    .start()?;
    on_started(io.canceller());

    let config = LoopConfig {
        generation: started.generation,
        start_slot: started.start_slot,
        start_header: started.start_header.clone(),
        writer: log.writer(),
        sources: started.sources.clone(),
        tasks: task_ids,
        aligned_tasks: Vec::new(),
        limit: run.limit.clone(),
        conf,
        commit_every: cadence.commit_every,
        close_timeout: cadence.close_timeout,
        commit_retry: cadence.commit_retry,
        previous: None,
        cancel_grace_period: cadence.cancel_grace_period,
        released,
        destructive_hold_back: run.start.destructive_hold_back,
    };
    let retention = retention(log, &settings).await?;
    let resume = resume(log, started, &io, committed).await?;
    let mut epochs = EpochBatchedLoop::new(
        &io,
        &io,
        config,
        watermarks(&settings, newest)?,
        NoDataRule::new(
            no_data_batches(&settings),
            profile == Profile::Triggered(TriggeredKind::Once),
        ),
        EpochId::FIRST,
    )
    .with_profile(profile.kind())
    .with_retention(retention)
    .resume(resume)?;

    let result = run_epochs(&mut epochs, &io, run, profile, &settings, env).await;
    if !assignment.operators.is_empty() {
        // The claim on the state goes back when this returns, so no task may still hold state. After
        // a clean end every task has closed already and this does not wait.
        io.abort_tasks();
        if !epochs.wait_for_close().await {
            env.warn("a stopped task of the query still held its state when the query ended");
        }
    }
    // A cancelled `foreachBatch` call still running keeps the query active, so a new start of it
    // cannot overlap with the call (S0 §2.7).
    epochs.wait_straggler().await;
    result
}

/// The manifest's entries of the operators that keep state.
fn stored_operators(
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
                ttl: None,
            },
        );
    }
    Ok(stored)
}

/// Drives the epochs and ends the tasks.
async fn run_epochs(
    epochs: &mut EpochBatchedLoop<'_>,
    io: &LocalIo,
    run: &QueryRun,
    profile: Profile,
    settings: &BTreeMap<String, String>,
    env: &dyn DriverEnv,
) -> Result<DriveEnd, KrishivError> {
    let driver = DriverConf::from_settings(settings)?;
    let sources = std::slice::from_ref(&run.source);
    let end = drive(profile, driver, sources, epochs, env).await;
    // Also for a run that failed: what the sinks left stays there either way.
    if let Some(left) = io.left_staged_warning() {
        env.warn(&left);
    }
    let end = end?;
    if end == DriveEnd::Cancelled || epochs.close_group().await?.is_none() {
        return Ok(DriveEnd::Cancelled);
    }
    io.end_tasks();
    if !epochs.wait_for_close().await {
        env.warn("a task of the finished query did not close in time and was stopped");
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

/// What the loop continues from: the restored epoch's record, whose ends the next epoch starts at,
/// then the records to replay. Those are not written again, so `io` is told their end offsets here.
async fn resume(
    log: &CheckpointLog,
    started: &Started,
    io: &LocalIo,
    committed: Option<EpochId>,
) -> Result<Resume, KrishivError> {
    let restored = started.restored.as_ref();
    let durable = restored.map(|m| m.epoch);
    let mut records = Vec::with_capacity(started.replay.chain.len() + 1);
    let mut manifests = BTreeMap::new();
    if let Some(epoch) = durable {
        let stored = log
            .record(epoch)
            .await?
            .ok_or_else(|| missing_record(epoch))??;
        records.push(stored.record);
        manifests = manifest_offsets(log, epoch).await?;
    }
    for epoch in &started.replay.chain {
        let stored = started
            .replay_files
            .records
            .get(epoch)
            .and_then(|read| read.as_ref().ok())
            .ok_or_else(|| missing_record(*epoch))?;
        io.remember_ends(&stored.record)?;
        records.push(stored.record.clone());
    }
    Ok(Resume {
        records,
        durable,
        ended_splits: restored.map(ended_splits).unwrap_or_default(),
        cuts: Vec::new(),
        committed,
        manifests,
        b_max: started.fall_back.as_ref().and(started.b_max).map(EpochId),
        first_new: Some(started.replay.first_new),
        starts: started.replay.start_offsets.clone(),
    })
}

fn missing_record(epoch: EpochId) -> InternalError {
    InternalError {
        message: format!(
            "the record of epoch {} was there when the query started and cannot be read now",
            epoch.0
        ),
    }
}

fn local_start(
    restored: Option<&Manifest>,
    sink_id: &SinkId,
    committed: Option<EpochId>,
) -> LocalStart {
    let Some(manifest) = restored else {
        return LocalStart::default();
    };
    LocalStart {
        offsets: manifest.source_offsets.clone(),
        committed_through: manifest
            .sinks
            .get(sink_id)
            .and_then(|sink| sink.committed_through)
            .max(committed),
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

/// The tracker of a query without watermark operators, at the newest record's watermark.
fn watermarks(
    settings: &BTreeMap<String, String>,
    newest: Option<&EpochRecord>,
) -> Result<WatermarkTracker, KrishivError> {
    let name = settings
        .get("spark.sql.streaming.multipleWatermarkPolicy")
        .map_or("min", String::as_str);
    let policy = MultipleWatermarkPolicy::from_conf(name).ok_or_else(|| InternalError {
        message: format!("the watermark policy '{name}' passed the settings check"),
    })?;
    let mut tracker = WatermarkTracker::epoch_batched(policy, BTreeMap::new());
    if let Some(record) = newest {
        tracker.restore(record.context.watermark, i64::MIN);
    }
    Ok(tracker)
}

fn no_data_batches(settings: &BTreeMap<String, String>) -> bool {
    settings
        .get("spark.sql.streaming.noDataMicroBatches.enabled")
        .is_none_or(|v| !v.trim().eq_ignore_ascii_case("false"))
}

/// The retained checkpoints, from the ones found in the log.
async fn retention(
    log: &CheckpointLog,
    settings: &BTreeMap<String, String>,
) -> Result<Retention, KrishivError> {
    let found = whole_log(log)
        .await?
        .candidates()
        .filter_map(|c| {
            let slot = c.slot;
            let (epoch, state) = match c.manifest {
                Ok(manifest) => (manifest.epoch, ManifestState::Usable),
                // An entry whose header cannot be read either names no epoch to retain.
                Err(_) => (EpochId(c.header?.epoch?), ManifestState::Unreadable),
            };
            Some((Checkpoint { epoch, slot }, state))
        })
        .collect::<Vec<_>>();
    Ok(Retention::new(min_epochs_to_retain(settings)?, found))
}

/// Every entry of the log.
async fn whole_log(log: &CheckpointLog) -> Result<LogView, KrishivError> {
    let mut view = LogView::new(log.slots(None).await?, None);
    while log.read_next(&mut view).await? {}
    Ok(view)
}

/// Writes `generations/<g>.end`. A stateless query opened no state, so none is left behind;
/// `state_removed` is false for one that did, whose state stays for the sweep.
async fn write_end(
    log: &CheckpointLog,
    started: &Started,
    reason: EndReason,
    state_removed: bool,
) -> Result<(), KrishivError> {
    let restored = started.restored.as_ref().map(|m| m.epoch.0);
    let last_manifest = whole_log(log)
        .await?
        .candidates()
        .filter_map(|c| c.manifest.ok())
        .map(|manifest| manifest.epoch.0)
        .max()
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
