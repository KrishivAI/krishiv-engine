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

use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::{Executor, QueryContext};
use krishiv_state::StateSnapshot;
use krishiv_types::stream::{EpochId, EpochRecord, SinkId, SourceSplit};

use crate::checkpoint_file::{WriterId, concurrent_update};
use crate::checkpoint_log::CheckpointLog;
use crate::checkpoint_root::CheckpointRoot;
use crate::coordinator::cadence::{self, Cadence};
use crate::coordinator::cut::NoDataRule;
use crate::coordinator::drive::{DriveEnd, DriverConf, DriverEnv, SourceFacts, drive};
use crate::coordinator::retention::{ManifestState, Retention, min_epochs_to_retain};
use crate::coordinator::run::{EpochBatchedLoop, LoopConfig, Resume};
use crate::coordinator::store::CheckpointStore;
use crate::coordinator::watermark::{MultipleWatermarkPolicy, WatermarkTracker};
use crate::generation::{EndReason, GenerationEnd, GenerationStart, VerifyDepth};
use crate::local::{LocalCancel, LocalIo, LocalQuery, LocalStart, ManifestFacts};
use crate::lower::{LoweredQuery, TaskRun};
use crate::manifest::Manifest;
use crate::marked::{MarkStart, manifest_mark, open_marks};
use crate::marker::{decode_marker, marker_path};
use crate::metadata::CheckpointMetadata;
use crate::plan_check::{Matching, check_manifest_operators};
use crate::record::{decode_record, pinned_conf};
use crate::recovery::{
    Replay, ReplayOf, StartChecks, StartConfig, Started, VerifyError, check_replay, start,
};
use crate::sink::StreamSink;
use crate::source::ReadLimit;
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
/// source that refuses it, or a start that would fall back past a damaged checkpoint.
pub async fn run_query<C: StartChecks + Sync>(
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
    let generation = Generation {
        log: &log,
        metadata,
        started: &started,
        replay,
    };
    let result = run_generation(&run, generation, profile, env, on_started).await;
    let reason = match &result {
        Ok(_) => EndReason::Graceful,
        Err(e) => EndReason::Failed {
            error_class: e.error_class().name().to_owned(),
        },
    };
    let written = write_end(&log, &started, reason).await;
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

/// A generation a start took.
struct Generation<'a> {
    log: &'a CheckpointLog,
    metadata: CheckpointMetadata,
    started: &'a Started,
    /// What the start found to replay, when the sink's tasks commit with marks.
    replay: Option<Replay>,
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
        if restored.map(|m| m.epoch) != replay.durable {
            // A manifest came between the two reads: an older run is still going.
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
    let writer = generation.log.writer();
    if started.fall_back.is_some() {
        return Err(unsupported("falling back past a damaged checkpoint"));
    }
    let restored = started.restored.as_ref();
    if restored.is_some_and(|m| !m.state.is_empty()) {
        return Err(unsupported("restoring operator state"));
    }
    // The source was built, with its id, before the start read the checkpoint.
    if !matches!(started.sources.as_slice(), [s] if s.id == run.source.id) {
        return Err(unsupported(
            "a source whose id is not its place in the plan",
        ));
    }
    for removed in &started.removed_sources {
        env.warn(&format!(
            "the checkpoint's source {} is no longer in the query; its id is not used again",
            removed
                .name
                .as_deref()
                .map_or_else(|| removed.id.to_string(), |n| format!("`{n}`"))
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
    let stored = Stored::read(&run.root, restored.map(|m| m.epoch)).await?;
    if let Some(replay) = &generation.replay {
        stored.check_recorded(replay, restored)?;
    }
    let conf = stored.conf(&run.spark_line, &run.settings);
    // What the epochs run under: the session's settings with the checkpoint's pinned ones on top.
    let mut settings = run.settings.clone();
    settings.extend(conf.iter().map(|(k, v)| (k.clone(), v.clone())));

    let start = local_start(restored, &run.sink_id);
    // No task runs yet and no transaction of an older run is kept: this drops the rows that a
    // failed run of the same sink object staged, before their epochs are replayed.
    run.sink
        .recover(
            query_id,
            &run.sink_id,
            started.generation,
            start.committed_through,
            None,
            &[],
        )
        .await?;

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

    let tasks = run.lowered.tasks(
        &TaskRun {
            query_id,
            generation: started.generation,
            conf: Arc::new(settings.clone()),
            query: Arc::clone(&run.query),
            executor: Arc::clone(&run.executor),
        },
        parallelism,
    );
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
            query_id,
            generation: started.generation,
            writer,
            key_group_hash: run.start.key_group_hash,
            key_groups: run.start.key_groups,
            key_group_ranges: run.key_group_ranges,
            next_operator_id: restored.map_or(0, |m| m.next_operator_id),
            plan_features: run.plan_features.clone(),
        },
        start,
        marks,
    }
    .start()?;
    on_started(io.canceller());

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
        writer,
        sources: started.sources.clone(),
        tasks: task_ids,
        limit: run.limit.clone(),
        conf,
        commit_every: cadence.commit_every,
        close_timeout: cadence.close_timeout,
        aligned_tasks: Vec::new(),
        previous: None,
        cancel_grace_period: cadence.cancel_grace_period,
        replay: generation.replay.map(|replay| replay.facts),
    };
    let mut epochs = EpochBatchedLoop::new(
        &io,
        &io,
        config,
        watermarks(&settings, stored.newest())?,
        NoDataRule::new(
            no_data_batches(&settings),
            profile == Profile::Triggered(TriggeredKind::Once),
        ),
        EpochId::FIRST,
    )
    .with_profile(profile.kind())
    .with_retention(retention(run, writer, &settings).await?)
    .resume(stored.resume(&io, restored)?)?;

    let result = run_epochs(&mut epochs, &io, run, profile, &settings, env).await;
    // A cancelled `foreachBatch` call still running keeps the query active, so a new start of it
    // cannot overlap with the call (S0 §2.7).
    epochs.wait_straggler().await;
    result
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
    if end == DriveEnd::Cancelled || epochs.close_group().await?.is_none() {
        return Ok(DriveEnd::Cancelled);
    }
    io.end_tasks();
    if !epochs.wait_for_close().await {
        env.warn("a task of the finished query did not close in time and was stopped");
    }
    Ok(end)
}

/// The checkpoint files a restart continues from.
struct Stored {
    /// The records from the open group on, oldest first, with their file bytes.
    records: Vec<(EpochRecord, Vec<u8>)>,
    /// The newest closed group.
    committed: Option<EpochId>,
    /// The groups above it whose marker file is damaged: committed again, their files left as they are.
    damaged: Vec<EpochId>,
}

impl Stored {
    async fn read(
        store: &dyn CheckpointStore,
        durable: Option<EpochId>,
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

    fn newest(&self) -> Option<&EpochRecord> {
        self.records.last().map(|(record, _)| record)
    }

    /// The pinned settings of the next epochs: the newest record's win, as in Spark, and a key it
    /// lacks takes the session's.
    fn conf(&self, line: &str, settings: &BTreeMap<String, String>) -> BTreeMap<String, String> {
        let mut conf = pinned_conf(line, |key| settings.get(key).cloned());
        if let Some(record) = self.newest() {
            conf.extend(record.conf.clone());
        }
        conf
    }

    /// A run that still writes can add or replace a record between the replay check and this
    /// read; only the records the check passed are replayed.
    fn check_recorded(
        &self,
        replay: &crate::recovery::Replay,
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
    fn resume(self, io: &LocalIo, restored: Option<&Manifest>) -> Result<Resume, KrishivError> {
        let durable = restored.map(|m| m.epoch);
        for group in &self.damaged {
            io.keep_damaged_marker(&marker_path(*group));
        }
        for (record, bytes) in &self.records {
            let epoch = record.context.epoch;
            if durable.is_none_or(|d| epoch > d) {
                io.remember_record(&crate::record::record_path(epoch), bytes)?;
            }
        }
        Ok(Resume {
            records: self.records.into_iter().map(|(record, _)| record).collect(),
            durable,
            ended_splits: restored.map(ended_splits).unwrap_or_default(),
            cuts: Vec::new(),
            committed: self.committed,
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

fn local_start(restored: Option<&Manifest>, sink_id: &SinkId) -> LocalStart {
    let Some(manifest) = restored else {
        return LocalStart::default();
    };
    LocalStart {
        offsets: manifest.source_offsets.clone(),
        ended_splits: ended_splits(manifest),
        committed_through: manifest
            .sinks
            .get(sink_id)
            .and_then(|sink| sink.committed_through),
        restored: Some(manifest.epoch),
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

/// The retained manifests, from the ones found in the checkpoint.
async fn retention(
    run: &QueryRun,
    writer: WriterId,
    settings: &BTreeMap<String, String>,
) -> Result<Retention, KrishivError> {
    let log = CheckpointLog::new(run.root.clone(), writer);
    let mut found = Vec::new();
    for epoch in log.manifest_epochs().await? {
        let state = match log.manifest(epoch).await? {
            Some(Ok(_)) => ManifestState::Usable,
            Some(Err(_)) => ManifestState::Unreadable,
            None => continue,
        };
        found.push((EpochId(epoch), state));
    }
    Ok(Retention::new(min_epochs_to_retain(settings)?, found))
}

/// Writes `generations/<g>.end`. A stateless query opened no state, so none is left behind.
async fn write_end(
    log: &CheckpointLog,
    started: &Started,
    reason: EndReason,
) -> Result<(), KrishivError> {
    let restored = started.restored.as_ref().map(|m| m.epoch.0);
    let last_manifest = log
        .manifest_epochs()
        .await?
        .into_iter()
        .max()
        .filter(|e| restored.is_none_or(|r| *e > r));
    log.create_end(
        started.generation,
        &GenerationEnd {
            reason,
            verify: started.end_verify(false),
            state_removed: true,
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
