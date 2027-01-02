// SPDX-License-Identifier: Apache-2.0
//! One process of the query: the real start, sink recovery, epoch loop and SlateDB state over a directory. Its one
//! task runs in the coordinator's place, so the process has a single thread that a kill point stops as a whole.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::path::Path as DirPath;
use std::sync::Arc;
use std::time::Duration;

use futures::future::{BoxFuture, join_all};
use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::stream::BarrierKind;
use krishiv_kernels::hash::routing::key_group_range;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::{
    InstanceBudget, SlateDbBackend, SlateDbOptions, StateOperatorId, StateSnapshot, StateStore,
};
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::coordinator::cut::NoDataRule;
use krishiv_stream::coordinator::io::{
    BatchSinkHook, CheckpointWriter, CoordinatorEvent, CoordinatorIo, Offsets,
};
use krishiv_stream::coordinator::retention::Retention;
use krishiv_stream::coordinator::run::{EpochBatchedLoop, EpochOutcome, LoopConfig, Resume};
use krishiv_stream::coordinator::store::CheckpointStore as _;
use krishiv_stream::coordinator::sweep::{SweepOutcome, Sweeper};
use krishiv_stream::coordinator::watermark::{MultipleWatermarkPolicy, WatermarkTracker};
use krishiv_stream::generation::{OnCorruptCheckpoint, VerifyDepth};
use krishiv_stream::manifest::ENGINE_VERSION;
use krishiv_stream::plan_check::{LINEAGE_VERSION, Matching, OnDefinitionChange, StoredOperator};
use krishiv_stream::record::decode_record;
use krishiv_stream::recovery::{
    FallBackFacts, OpenState, QueryState, SinkLedger, StartConfig, Started, StatePlan, StateStart,
    WriterClaim, manifest_offsets, start,
};
use krishiv_stream::source_ids::PlanSources;
use krishiv_stream::task::SourceControl;
use krishiv_stream::{
    BarrierAck, CheckpointLog, Manifest, PreparedTxn, ReadLimit, ReadUnit, ReleasedThrough,
    WriterId,
};
use krishiv_types::stream::{
    EpochId, QueryId, SourceId, SourceOffset, SourceSplit, SplitId, TaskId,
};
use object_store::path::Path;

use crate::kill::{FINISHED, Point, Trap, say};
use crate::query::{Kind, ROWS, apply, operator, places};
use crate::sink::{FileSink, Mode, PARTITIONS, sink_id};
use crate::skipped_entry;
use crate::store::{Files, KillStore, ROOT};
use crate::syncs::Disk;

const QUERY: QueryId = QueryId(0x5eed);
/// The one task: it hosts every partition.
const TASK: TaskId = TaskId {
    fragment: 0,
    partition: 0,
};
const MIB: usize = 1 << 20;

/// What one process is told to do.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Job {
    pub(crate) kind: Kind,
    pub(crate) mode: Mode,
    pub(crate) trap: Trap,
    /// On a location as a session opens it, and the sync that fails there (0: none).
    pub(crate) sync: Option<u64>,
    /// The number of this process, from 1.
    pub(crate) process: u8,
    /// The last epoch to commit.
    pub(crate) until: u64,
}

fn offset(rows: u64) -> SourceOffset {
    SourceOffset::new(1, &rows.to_be_bytes())
}

fn rows_of(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().unwrap())
}

/// The task's state, the epoch it last committed, and what its sink writer holds.
struct Worker {
    open: OpenState,
    last: Option<EpochId>,
    /// The output of epochs that closed without a checkpoint, as after a fall-back. The next checkpoint barrier
    /// hands it over, one transaction per epoch: the sink's mark can drop an epoch it already has, but not a part of
    /// a transaction that spans the mark.
    held: Vec<PreparedTxn>,
}

struct Io {
    kind: Kind,
    trap: Trap,
    generation: u32,
    store: Arc<KillStore>,
    state: QueryState,
    sink: Arc<FileSink>,
    ledger: SinkLedger,
    worker: tokio::sync::Mutex<Worker>,
    acks: tokio::sync::mpsc::UnboundedSender<BarrierAck>,
    inbox: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<BarrierAck>>,
}

impl Io {
    /// Runs the task's epoch: the output of each partition, and the committed state.
    async fn epoch(
        &self,
        epoch: EpochId,
        rows: Range<u64>,
    ) -> (Vec<Vec<String>>, Vec<StateSnapshot>) {
        let mut worker = self.worker.lock().await;
        let Worker { open, last, .. } = &mut *worker;
        let slots: Vec<_> = open.layouts[0].states.values().map(|p| p.slot).collect();
        let handles = open.handles.get_mut(&StateOperatorId(0)).unwrap();
        let mut output = Vec::new();
        for (p, handle) in (0..PARTITIONS).zip(handles) {
            if p == PARTITIONS / 2 {
                self.trap.at(Point::MidEpoch, epoch.0);
            }
            let groups = key_group_range(p, PARTITIONS);
            output.push(apply(self.kind, handle, &slots, groups, *last, rows.clone()).await);
        }
        self.store.committing(Some(epoch.0));
        let handles = open.handles.values_mut().flatten();
        let snapshots = join_all(handles.map(|handle| handle.commit_epoch(epoch))).await;
        self.store.committing(None);
        *last = Some(epoch);
        let snapshots = snapshots.into_iter().map(Result::unwrap).collect();
        (output, snapshots)
    }
}

impl CoordinatorIo for Io {
    fn send(&self, task: TaskId, msg: SourceControl) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            let SourceControl::StartEpoch {
                context,
                units,
                kind,
            } = msg
            else {
                return Ok(());
            };
            let epoch = context.epoch;
            let source_positions: Vec<_> = units
                .into_iter()
                .map(|(split, unit)| {
                    let end = offset(rows_of(&unit.descriptor[8..]));
                    (split, unit, end)
                })
                .collect();
            let [(_, unit, _)] = source_positions.as_slice() else {
                panic!("the source reads one unit an epoch");
            };
            let rows = rows_of(&unit.descriptor[..8])..rows_of(&unit.descriptor[8..]);
            let count = rows.end - rows.start;
            let (output, state) = self.epoch(epoch, rows).await;
            let txn = self.sink.stage(self.generation, epoch, &output);
            let prepared = {
                let held = &mut self.worker.lock().await.held;
                held.push(txn);
                match kind {
                    BarrierKind::Checkpoint => std::mem::take(held),
                    BarrierKind::EpochOnly => Vec::new(),
                }
            };
            let ack = BarrierAck {
                epoch,
                generation: self.generation,
                task,
                source_positions,
                event_time: Vec::new(),
                watermarks: Vec::new(),
                split_watermarks: Vec::new(),
                state,
                prepared,
                late_rows: Vec::new(),
                ended_splits: Vec::new(),
                new_splits: Vec::new(),
                rows_in: count,
                rows_out: count,
                key_load: Vec::new(),
                future_rows: Vec::new(),
                bad_records: 0,
                source_gaps: Vec::new(),
            };
            self.acks.send(ack).unwrap();
            Ok(())
        })
    }

    fn next_event(&self) -> BoxFuture<'_, CoordinatorEvent> {
        Box::pin(async move {
            let ack = self.inbox.lock().await.recv().await.unwrap();
            CoordinatorEvent::Ack(ack)
        })
    }

    fn initial_offset<'a>(
        &'a self,
        _split: &'a SourceSplit,
        _at_start: bool,
    ) -> BoxFuture<'a, Result<SourceOffset, KrishivError>> {
        Box::pin(async { Ok(offset(0)) })
    }

    fn latest_offset<'a>(
        &'a self,
        _source: SourceId,
        start: &'a Offsets,
        _limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        Box::pin(async move {
            Ok(start
                .iter()
                .map(|(split, from)| (split.clone(), offset(rows_of(&from.bytes) + ROWS)))
                .collect())
        })
    }

    fn splits(&self, source: SourceId) -> BoxFuture<'_, Result<Vec<SourceSplit>, KrishivError>> {
        Box::pin(async move {
            Ok(vec![SourceSplit {
                source,
                split: SplitId::new("s0"),
            }])
        })
    }

    /// The source only counts rows, so there is nothing to release.
    fn source_committed<'a>(
        &'a self,
        _source: SourceId,
        _epoch: EpochId,
        _offsets: &'a Offsets,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async { Ok(()) })
    }

    fn committed_is_destructive(&self, _source: SourceId) -> bool {
        false
    }

    fn read_units<'a>(
        &'a self,
        split: &'a SourceSplit,
        from: &'a SourceOffset,
        to: Option<&'a SourceOffset>,
    ) -> BoxFuture<'a, Result<Vec<ReadUnit>, KrishivError>> {
        Box::pin(async move {
            let to = to.unwrap();
            Ok(vec![ReadUnit {
                split: split.split.clone(),
                index: 0,
                version: 1,
                descriptor: [&from.bytes[..], &to.bytes[..]].concat().into(),
            }])
        })
    }

    fn combine_positions(
        &self,
        _split: &SourceSplit,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset, KrishivError> {
        Ok(units[0].1.clone())
    }

    fn batch_sink(&self) -> Option<&dyn BatchSinkHook> {
        None
    }

    fn writer(&self) -> &dyn CheckpointWriter {
        self
    }

    fn sleep(&self, time: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(time))
    }
}

impl CheckpointWriter for Io {
    fn manifest(
        &self,
        epoch: EpochId,
        acks: &[&BarrierAck],
        _ended: &BTreeSet<SourceSplit>,
    ) -> Result<Manifest, KrishivError> {
        let [ack] = acks else {
            panic!("one task acks an epoch");
        };
        let id = StateOperatorId(0);
        let stored = StoredOperator {
            ordinal: 0,
            lineage_version: LINEAGE_VERSION,
            descriptor: operator(self.kind),
            places: places(self.kind),
            ttl: None,
        };
        Ok(Manifest {
            query_id: QUERY,
            generation: self.generation,
            epoch,
            source_offsets: ack
                .source_positions
                .iter()
                .map(|(split, _, end)| (split.clone(), end.clone()))
                .collect(),
            state: BTreeMap::from([(id, ack.state.clone())]),
            watermarks: BTreeMap::new(),
            split_watermarks: BTreeMap::new(),
            ended_splits: BTreeMap::new(),
            key_group_hash: 1,
            key_groups: 4096,
            key_group_ranges: PARTITIONS,
            cleaned_through: BTreeMap::new(),
            staged_cleanup_floor: self.ledger.staged_cleanup_floor(),
            sinks: self.ledger.manifest_sinks(epoch, acks)?,
            operators: BTreeMap::from([(id, stored)]),
            next_operator_id: 1,
            next_state_slot: u32::try_from(places(self.kind).len()).unwrap_or(u32::MAX),
            engine_version: ENGINE_VERSION.to_owned(),
            plan_features: BTreeSet::new(),
            source_identities: BTreeMap::new(),
            high_water: BTreeMap::new(),
            late_rows: BTreeMap::new(),
            future_rows: BTreeMap::new(),
            bad_records: 0,
            source_loss: BTreeMap::new(),
            data_time_us: None,
            kept_from: None,
        })
    }

    fn seal(
        &self,
        epoch: EpochId,
        snapshots: Vec<StateSnapshot>,
    ) -> BoxFuture<'_, Result<Vec<StateSnapshot>, KrishivError>> {
        Box::pin(self.state.seal(epoch, snapshots))
    }

    fn commit(&self, epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(self.ledger.commit(epoch))
    }
}

fn start_config(state: &QueryState) -> StartConfig {
    StartConfig {
        on_corrupt_checkpoint: OnCorruptCheckpoint::Previous,
        verify_state: VerifyDepth::Structure,
        max_failed_starts: 100,
        max_ancestors: 64,
        destructive_hold_back: false,
        state_format_version: 1,
        state_backends: state.names(),
        key_group_hash: 1,
        key_groups: 4096,
        plan_features: krishiv_plan_codec::ReaderFeatures::all(),
        sources: PlanSources::Unnamed(1),
        started_at_ms: 1_765_000_000_000,
        claim: WriterClaim::default(),
    }
}

/// What the loop resumes from: the replay the start planned, and what is committed.
async fn resume(
    log: &CheckpointLog,
    files: &Files,
    started: &Started,
    committed: Option<EpochId>,
) -> Resume {
    let durable = started.restored.as_ref().map(|m| m.epoch);
    let mut records = Vec::new();
    for &epoch in durable.iter().chain(&started.replay.chain) {
        let bytes = files.read(&format!("epochs/{}.json", epoch.0)).await;
        // A replayed epoch has a record.
        let bytes = bytes.unwrap().unwrap();
        records.push(decode_record(epoch, &bytes).unwrap().body);
    }
    let manifests = match durable {
        Some(through) => manifest_offsets(log, through).await.unwrap(),
        None => BTreeMap::new(),
    };
    Resume {
        records,
        durable,
        committed,
        manifests,
        b_max: (started.fall_back.as_ref()).and(started.b_max).map(EpochId),
        first_new: Some(started.replay.first_new),
        starts: started.replay.start_offsets.clone(),
        ..Resume::default()
    }
}

/// Runs the query in `dir` until `job.until` is committed, or until its kill point holds it.
pub(crate) async fn run(dir: &DirPath, job: Job) {
    let disk = match job.sync {
        Some(nth) => Some(Disk::open(dir, nth).await),
        None => None,
    };
    let store = Arc::new(match &disk {
        Some(disk) => KillStore::over(disk.below(), job.trap),
        None => KillStore::new(dir, job.trap),
    });
    let writer = WriterId([job.process; 16]);
    let sink = Arc::new(FileSink {
        root: dir.join("sink"),
        mode: job.mode,
        writer,
        trap: job.trap,
    });
    let root = match &disk {
        Some(disk) => disk.root(),
        None => CheckpointRoot::new(Arc::clone(&store) as _, Path::from(ROOT)),
    };
    let log = CheckpointLog::new(root, writer);
    let options = SlateDbOptions {
        block_cache_bytes: 1 << 20,
        max_unflushed_bytes: 8 << 20,
        ..SlateDbOptions::default()
    };
    let state = match &disk {
        Some(disk) => disk.state(),
        None => QueryState::slatedb(SlateDbBackend::new(
            StateStore::for_tests(Arc::clone(&store) as _),
            Path::from(ROOT),
            &options,
        )),
    };
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(8192 * MIB),
        ..MemoryConfig::default()
    });
    let plan = StatePlan {
        query: QUERY,
        operators: vec![operator(job.kind)],
        matching: Matching::Ordinal,
        schema_check: true,
        on_definition_change: OnDefinitionChange::Spark,
        partitions: PARTITIONS,
        fall_back: FallBackFacts::default(),
        sources: Vec::new(),
    };
    let checks = StateStart::new(state.clone(), plan, InstanceBudget::new(1024), pool, None);
    let started = start(&log, &start_config(&state), &checks).await.unwrap();
    let generation = started.generation;
    job.trap.at(Point::AfterStart, 0);
    let open = checks.open(&started).await.unwrap();
    let sinks = BTreeMap::from([(sink_id(), Arc::clone(&sink) as _)]);
    let ledger = SinkLedger::open(&log, &started, QUERY, sinks, Some(1))
        .await
        .unwrap();

    let files = Files(Arc::clone(&store));
    let durable = started.restored.as_ref().map(|m| m.epoch);
    let resume = resume(&log, &files, &started, ledger.committed()).await;
    let (acks, inbox) = tokio::sync::mpsc::unbounded_channel();
    let io = Io {
        kind: job.kind,
        trap: job.trap,
        generation,
        store: Arc::clone(&store),
        state,
        sink,
        ledger,
        worker: tokio::sync::Mutex::new(Worker {
            open,
            last: durable,
            held: Vec::new(),
        }),
        acks,
        inbox: tokio::sync::Mutex::new(inbox),
    };
    let config = LoopConfig {
        generation,
        start_slot: started.start_slot,
        start_header: started.start_header.clone(),
        writer,
        sources: started.sources.clone(),
        tasks: vec![TASK],
        task_sources: BTreeMap::new(),
        aligned_tasks: Vec::new(),
        limit: ReadLimit::All,
        conf: BTreeMap::new(),
        commit_every: 1,
        close_timeout: Duration::from_secs(10),
        commit_retry: Duration::from_secs(60),
        previous: None,
        cancel_grace_period: Duration::from_secs(30),
        released: ReleasedThrough::default(),
        destructive_hold_back: false,
    };
    let mut epochs = EpochBatchedLoop::new(
        &io,
        &files,
        config,
        WatermarkTracker::epoch_batched(MultipleWatermarkPolicy::Min, BTreeMap::new()),
        NoDataRule::new(true, false),
        EpochId::FIRST,
    )
    // As the driver: else the sweep below reads no checkpoint of an earlier process.
    .with_retention(
        Retention::read(&log, 100, started.start_slot)
            .await
            .unwrap(),
    )
    .resume(resume)
    .unwrap();
    let mut now = 1_000_000 * i64::from(generation);
    loop {
        now += 1;
        match epochs.run_epoch(now, &[]).await.unwrap() {
            EpochOutcome::Ran(epoch) if epoch.0 == job.until => break,
            EpochOutcome::Ran(_) => {}
            other => panic!("the source always has rows: {other:?}"),
        }
    }
    if let Some(disk) = &disk {
        disk.epochs_over();
    }
    // The state of killed generations goes too, and what is left still restores (the next process checks that).
    let backend = io.state.backend().unwrap();
    let sweeper = Sweeper::new(
        Arc::new(Files(store)),
        backend,
        generation,
        epochs.log_position(),
    );
    let swept = sweeper.sweep().await;
    // A damaged checkpoint stops every sweep while its entry is in the log: what it names is unknown.
    match (skipped_entry(dir), &swept) {
        (None, SweepOutcome::Swept(_)) => {}
        (Some(damaged), SweepOutcome::UnreadableManifest(path)) if damaged == *path => {}
        (damaged, _) => panic!("damaged entry {damaged:?}, but the sweep gave {swept:?}"),
    }
    say(FINISHED);
}
