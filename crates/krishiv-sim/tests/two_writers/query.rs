// SPDX-License-Identifier: Apache-2.0
//! One process of the query: the real start, epoch loop, release and sweep over the shared state store. Its one task
//! runs in the coordinator's place, compares all rows with the model before each epoch, and there is no sink.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::future::{BoxFuture, LocalBoxFuture};
use futures::stream::TryStreamExt;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::BarrierKind;
use krishiv_kernels::hash::routing::key_group_range;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::key::{encode_key, slot_end, slot_start};
use krishiv_state::native::plain::PlainFiles;
use krishiv_state::native::{NativeBackend, NativeOptions};
use krishiv_state::{
    InstanceBudget, KeyGroup, KeyRef, StateBackend, StateHandle, StateOperatorId, StateSlot,
    StateSnapshot, StateStore, ValueSchemaId,
};
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::coordinator::cut::NoDataRule;
use krishiv_stream::coordinator::io::{
    BatchSinkHook, CheckpointWriter, CoordinatorEvent, CoordinatorIo, Offsets,
};
use krishiv_stream::coordinator::log_position::LogPosition;
use krishiv_stream::coordinator::retention::Retention;
use krishiv_stream::coordinator::run::{EpochBatchedLoop, EpochOutcome, LoopConfig, Resume};
use krishiv_stream::coordinator::sweep::{SweepOutcome, Sweeper};
use krishiv_stream::coordinator::watermark::{MultipleWatermarkPolicy, WatermarkTracker};
use krishiv_stream::generation::{OnCorruptCheckpoint, VerifyDepth};
use krishiv_stream::manifest::ENGINE_VERSION;
use krishiv_stream::metadata::CheckpointMetadata;
use krishiv_stream::plan_check::{
    LINEAGE_VERSION, Matching, OnDefinitionChange, OperatorDescriptor, OperatorKind, StoredOperator,
};
use krishiv_stream::record::decode_record;
use krishiv_stream::recovery::{
    BackgroundOutcome, FallBackFacts, OpenState, QueryState, SinkLedger, StartConfig, Started,
    StatePlan, StateStart, VerifyError, WriterClaim, manifest_offsets, start,
};
use krishiv_stream::source_ids::PlanSources;
use krishiv_stream::state_layout::StatePlace;
use krishiv_stream::task::SourceControl;
use krishiv_stream::{
    BarrierAck, CheckpointLog, Manifest, ReadLimit, ReadUnit, ReleasedThrough, WriterId,
};
use krishiv_types::stream::{
    EpochId, QueryId, SourceId, SourceOffset, SourceSplit, SplitId, TaskId,
};
use krishiv_types::{DataType, StructField};
use object_store::ObjectStore;
use object_store::path::Path;

use crate::gate::{Gate, Gated};

/// The checkpoint root in the store.
pub(crate) const ROOT: &str = "q";
const QUERY: QueryId = QueryId(0x5eed);
const OPERATOR: StateOperatorId = StateOperatorId(0);
const SLOT: StateSlot = StateSlot(0);
const PARTITIONS: u32 = 2;
const KEYS: u64 = 40;
/// Waiting writes of this size count as a full buffer, so that an epoch spills.
const FULL_AT: usize = 1 << 10;
const TASK: TaskId = TaskId {
    fragment: 0,
    partition: 0,
};

type Rows = BTreeMap<Bytes, Bytes>;

/// SplitMix64.
pub(crate) fn mix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn group_of(id: u64) -> u32 {
    u32::try_from(mix(id) % 4096).unwrap()
}

fn key_of(id: u64) -> Bytes {
    let group = KeyGroup::new(group_of(id)).unwrap();
    encode_key(group, SLOT, &id.to_be_bytes())
}

/// The key groups an epoch clears first, and its keys with their values, `None` to delete.
type Writes = (Option<Range<u32>>, Vec<(u64, Option<Bytes>)>);

/// What `epoch` writes: each key with its value, `None` to delete it. Every third epoch first clears the key groups
/// this gives.
fn writes(epoch: u64) -> Writes {
    let cleared = epoch.is_multiple_of(3).then(|| {
        let first = u32::try_from(mix(epoch) % 3072).unwrap();
        first..first + 1024
    });
    let write = |i| {
        let r = mix((epoch << 8) | i);
        let value = format!("e{epoch}-{i}-{}", "x".repeat(150));
        let value = (!(r >> 32).is_multiple_of(4)).then(|| Bytes::from(value));
        (r % KEYS, value)
    };
    (cleared, (0..16).map(write).collect())
}

/// The rows after `epoch`.
fn model(epoch: Option<EpochId>) -> Rows {
    let mut rows = BTreeMap::new();
    for epoch in epoch.into_iter().flat_map(|last| 0..=last.0) {
        let (cleared, writes) = writes(epoch);
        if let Some(cleared) = cleared {
            rows.retain(|id, _| !cleared.contains(&group_of(*id)));
        }
        for (id, value) in writes {
            match value {
                Some(value) => rows.insert(id, value),
                None => rows.remove(&id),
            };
        }
    }
    rows.into_iter().map(|(id, v)| (key_of(id), v)).collect()
}

/// More epochs than a process needs for its first checkpoint after a fall-back.
const MAX_EPOCHS: u64 = 50;

/// What one process is told to do.
#[derive(Debug, Clone)]
pub(crate) struct Job {
    /// The number of this process, from 1.
    pub(crate) process: u8,
    /// How many epochs it runs; more if it fell back and has no checkpoint of its own by then.
    pub(crate) epochs: u64,
    /// `krishiv.stream.minEpochsToRetain`.
    pub(crate) retain: u32,
    pub(crate) verify: VerifyDepth,
    /// After its second epoch a sweep runs that may fall asleep, then one more epoch, and then the process sleeps
    /// too. Awake again, it ends the sweep.
    pub(crate) sweep_aside: bool,
    /// The full check the start owes ends only after the last epoch. Until then the rows are not read.
    pub(crate) late_check: bool,
    /// The log has checkpoints whose state manifest is damaged, also if the start does not fall back.
    pub(crate) damaged: bool,
}

impl Job {
    pub(crate) fn new(process: u8, epochs: u64, retain: u32) -> Self {
        Self {
            process,
            epochs,
            retain,
            verify: VerifyDepth::Structure,
            sweep_aside: false,
            late_check: false,
            damaged: false,
        }
    }
}

/// A process that did all it was told to.
#[derive(Debug)]
pub(crate) struct Done {
    pub(crate) fell_back: bool,
    /// The late full check found the damage.
    pub(crate) found_damage: bool,
}

fn offset(rows: u64) -> SourceOffset {
    SourceOffset::new(1, &rows.to_be_bytes())
}

fn rows_of(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().unwrap())
}

fn operator() -> OperatorDescriptor {
    OperatorDescriptor::new(
        OperatorKind::StateStoreSave,
        vec![StructField::new("k", DataType::String, true)],
        vec![StructField::new("v", DataType::String, false)],
    )
    .with_lineage(7)
}

struct Worker {
    open: OpenState,
    /// The newest epoch that is committed.
    last: Option<EpochId>,
    /// The newest epoch whose rows are written. Like the real operators it commits nothing at an `EpochOnly` barrier,
    /// which the epochs that a start repeats have.
    written: Option<EpochId>,
}

impl Worker {
    /// The rows of the newest epoch must be the model's.
    async fn check(&self) -> Result<(), KrishivError> {
        let Some(last) = self.last else {
            return Ok(());
        };
        let mut rows = Rows::new();
        for (p, handle) in (0..PARTITIONS).zip(&self.open.handles[&OPERATOR]) {
            for id in key_group_range(p, PARTITIONS) {
                let group = KeyGroup::new(id).unwrap();
                let (from, to) = (slot_start(group, SLOT), slot_end(group, SLOT));
                // Groups without a key must be empty too, but one of them in 64 is enough.
                if id.is_multiple_of(64) || (0..KEYS).any(|k| group_of(k) == id) {
                    let found = handle.scan_range(KeyRef(&from), KeyRef(&to), last);
                    rows.extend(found.try_collect::<Vec<_>>().await?);
                }
            }
        }
        assert_eq!(rows, model(self.last), "the rows of epoch {}", last.0);
        Ok(())
    }

    fn write(handle: &mut dyn StateHandle, groups: &Range<u32>, epoch: EpochId) {
        let (cleared, writes) = writes(epoch.0);
        if let Some(cleared) = cleared {
            for g in cleared.start.max(groups.start)..cleared.end.min(groups.end) {
                // A delete for each group that can have rows.
                if (0..KEYS).any(|k| group_of(k) == g) {
                    let group = KeyGroup::new(g).unwrap();
                    let (from, to) = (slot_start(group, SLOT), slot_end(group, SLOT));
                    handle.delete_range(KeyRef(&from), KeyRef(&to));
                }
            }
        }
        for (id, value) in writes {
            if groups.contains(&group_of(id)) {
                match value {
                    Some(value) => handle.put(key_of(id), value),
                    None => handle.delete(key_of(id)),
                }
            }
        }
    }

    /// Writes one epoch that gets no checkpoint.
    fn epoch_only(&mut self, epoch: EpochId) {
        let handles = self.open.handles.get_mut(&OPERATOR).unwrap();
        for (p, handle) in (0..PARTITIONS).zip(handles) {
            Self::write(&mut **handle, &key_group_range(p, PARTITIONS), epoch);
        }
        self.written = Some(epoch);
    }

    /// Writes, commits and releases one epoch.
    async fn epoch(
        &mut self,
        epoch: EpochId,
        released: &ReleasedThrough,
    ) -> Result<Vec<StateSnapshot>, KrishivError> {
        let handles = self.open.handles.get_mut(&OPERATOR).unwrap();
        let mut snapshots = Vec::new();
        for (p, handle) in (0..PARTITIONS).zip(handles) {
            Self::write(&mut **handle, &key_group_range(p, PARTITIONS), epoch);
            handle.flush().await?;
            snapshots.push(released.commit(&mut **handle, epoch).await?);
        }
        self.last = Some(epoch);
        self.written = Some(epoch);
        Ok(snapshots)
    }
}

struct Io {
    generation: u32,
    reads: bool,
    state: QueryState,
    ledger: SinkLedger,
    released: ReleasedThrough,
    worker: tokio::sync::Mutex<Worker>,
    acks: tokio::sync::mpsc::UnboundedSender<BarrierAck>,
    inbox: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<BarrierAck>>,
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
            let source_positions = units
                .into_iter()
                .map(|(split, unit)| {
                    let end = offset(rows_of(&unit.descriptor[8..]));
                    (split, unit, end)
                })
                .collect();
            let mut worker = self.worker.lock().await;
            if self.reads {
                worker.check().await?;
            }
            let state = match kind {
                BarrierKind::Checkpoint => worker.epoch(epoch, &self.released).await?,
                BarrierKind::EpochOnly => {
                    worker.epoch_only(epoch);
                    Vec::new()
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
                prepared: Vec::new(),
                late_rows: Vec::new(),
                ended_splits: Vec::new(),
                new_splits: Vec::new(),
                rows_in: 1,
                rows_out: 0,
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
                .map(|(split, from)| (split.clone(), offset(rows_of(&from.bytes) + 1)))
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
        let place = StatePlace {
            slot: SLOT,
            value_schema: ValueSchemaId(0),
        };
        let stored = StoredOperator {
            ordinal: 0,
            lineage_version: LINEAGE_VERSION,
            descriptor: operator(),
            places: operator()
                .states
                .into_keys()
                .map(|name| (name, place))
                .collect(),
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
            state: BTreeMap::from([(OPERATOR, ack.state.clone())]),
            watermarks: BTreeMap::new(),
            split_watermarks: BTreeMap::new(),
            ended_splits: BTreeMap::new(),
            key_group_hash: 1,
            key_groups: 4096,
            key_group_ranges: PARTITIONS,
            cleaned_through: BTreeMap::new(),
            staged_cleanup_floor: self.ledger.staged_cleanup_floor(),
            sinks: self.ledger.manifest_sinks(epoch, acks)?,
            operators: BTreeMap::from([(OPERATOR, stored)]),
            next_operator_id: 1,
            next_state_slot: 1,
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

/// The state store of process `process` over `store`.
pub(crate) fn backend(store: Arc<dyn ObjectStore>, process: u8) -> NativeBackend {
    let high = u128::from(mix(u64::from(process))) << 64;
    let next = AtomicU64::new(0);
    let files = PlainFiles::new(StateStore::for_tests(store), Path::from(ROOT));
    NativeBackend::new(Arc::new(files), pool(), NativeOptions::default())
        .unwrap()
        .with_store_ids(move || high | u128::from(next.fetch_add(1, Ordering::Relaxed)))
        .with_full_buffer_at(FULL_AT)
}

fn pool() -> Arc<dyn MemoryPool> {
    TreePool::new(&MemoryConfig::default())
}

pub(crate) fn root(store: Arc<dyn ObjectStore>) -> CheckpointRoot {
    CheckpointRoot::new(store, Path::from(ROOT))
}

fn start_config(state: &QueryState, verify: VerifyDepth) -> StartConfig {
    StartConfig {
        on_corrupt_checkpoint: OnCorruptCheckpoint::Previous,
        verify_state: verify,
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
    root: &CheckpointRoot,
    started: &Started,
    committed: Option<EpochId>,
) -> Result<Resume, KrishivError> {
    let durable = started.restored.as_ref().map(|m| m.epoch);
    let mut records = Vec::new();
    for &epoch in durable.iter().chain(&started.replay.chain) {
        let bytes = root.get(&format!("epochs/{}.json", epoch.0)).await?;
        let bytes = bytes.ok_or_else(|| {
            KrishivError::from(InternalError {
                message: format!("no record of epoch {}", epoch.0),
            })
        })?;
        records.push(decode_record(epoch, &bytes).unwrap().body);
    }
    let manifests = match durable {
        Some(through) => manifest_offsets(log, through).await?,
        None => BTreeMap::new(),
    };
    Ok(Resume {
        records,
        durable,
        committed,
        manifests,
        b_max: (started.fall_back.as_ref()).and(started.b_max).map(EpochId),
        first_new: Some(started.replay.first_new),
        starts: started.replay.start_offsets.clone(),
        ..Resume::default()
    })
}

/// The full check of the checkpoint the run started from, and the end the run has if it finds damage.
async fn late_check(
    log: &CheckpointLog,
    started: &Started,
    state: &dyn StateBackend,
    last: Option<u64>,
) -> Result<bool, KrishivError> {
    assert!(
        started.background.is_some(),
        "the start of generation {} owes a full check of {:?}",
        started.generation,
        started.restored.as_ref().map(|m| m.epoch),
    );
    for snapshot in started.restored.iter().flat_map(|m| &m.state[&OPERATOR]) {
        let (file, cause) = match state.verify(snapshot, VerifyDepth::Full).await {
            Ok(()) => continue,
            Err(VerifyError::Store(e)) => return Err(e),
            Err(VerifyError::Damaged { file, cause }) => (file, cause),
            Err(VerifyError::Missing { file }) => (file, "missing".to_owned()),
        };
        let end = BackgroundOutcome::Bad { file, cause }.end(true, last);
        log.create_end(started.generation, &end.unwrap()).await?;
        return Ok(true);
    }
    Ok(false)
}

/// Starts the query on `store` and runs it as `job` says. A process whose epoch fails does not end at once: it
/// writes, commits, seals, releases and sweeps what it still can.
pub(crate) fn run(
    inner: Arc<object_store::memory::InMemory>,
    gate: Arc<Gate>,
    job: Job,
) -> LocalBoxFuture<'static, Result<Done, KrishivError>> {
    Box::pin(process(inner, gate, job))
}

async fn process(
    inner: Arc<object_store::memory::InMemory>,
    gate: Arc<Gate>,
    job: Job,
) -> Result<Done, KrishivError> {
    let store: Arc<dyn ObjectStore> = Arc::new(Gated {
        inner,
        gate: Arc::clone(&gate),
    });
    let writer = WriterId([job.process; 16]);
    let root = root(Arc::clone(&store));
    let log = CheckpointLog::new(root.clone(), writer);
    let state = QueryState::native(Arc::new(backend(store, job.process)));
    let plan = StatePlan {
        query: QUERY,
        operators: vec![operator()],
        matching: Matching::Ordinal,
        schema_check: true,
        on_definition_change: OnDefinitionChange::Spark,
        partitions: PARTITIONS,
        fall_back: FallBackFacts::default(),
        sources: Vec::new(),
    };
    let checks = StateStart::new(state.clone(), plan, InstanceBudget::new(1024), pool(), None);
    let metadata = CheckpointMetadata {
        query_id: QUERY,
        created_at_ms: 1_765_000_000_000,
    };
    log.open_metadata(metadata).await?;
    let config = start_config(&state, job.verify);
    let started = within("the start", Box::pin(start(&log, &config, &checks))).await?;
    let damaged = job.damaged || started.fall_back.is_some();
    let open = within("the open", checks.open(&started)).await?;
    let ledger = SinkLedger::open(&log, &started, QUERY, BTreeMap::new(), Some(1)).await?;
    let durable = started.restored.as_ref().map(|m| m.epoch);
    let resume = resume(&log, &root, &started, ledger.committed()).await?;
    let released = ReleasedThrough::default();
    let (acks, inbox) = tokio::sync::mpsc::unbounded_channel();
    let io = Io {
        generation: started.generation,
        reads: !job.late_check,
        state,
        ledger,
        released: released.clone(),
        worker: tokio::sync::Mutex::new(Worker {
            open,
            last: durable,
            written: durable,
        }),
        acks,
        inbox: tokio::sync::Mutex::new(inbox),
    };
    let config = LoopConfig {
        generation: started.generation,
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
        commit_retry: Duration::ZERO,
        previous: None,
        cancel_grace_period: Duration::from_secs(30),
        released: released.clone(),
        destructive_hold_back: false,
    };
    let mut retention = Retention::read(&log, job.retain, started.start_slot).await?;
    if job.late_check {
        retention.pin_start();
    }
    let mut epochs = EpochBatchedLoop::new(
        &io,
        &root,
        config,
        WatermarkTracker::epoch_batched(MultipleWatermarkPolicy::Min, BTreeMap::new()),
        NoDataRule::new(true, false),
        EpochId::FIRST,
    )
    .with_retention(retention)
    .resume(resume)?;
    let backend = io.state.backend().unwrap();
    let sweeper = Sweeper::new(
        Arc::new(root.clone()),
        Arc::clone(&backend),
        started.generation,
        epochs.log_position(),
    );
    let mut aside = None;
    for n in 1..=MAX_EPOCHS {
        // After a fall-back it first repeats the epochs of the runs before, without a checkpoint.
        let repeats = started.fall_back.is_some() && io.worker.lock().await.last == durable;
        if n > job.epochs && !repeats {
            break;
        }
        let now = 1_000_000 * i64::from(started.generation) + i64::try_from(n).unwrap();
        match within(&format!("epoch {n} of the run"), epochs.run_epoch(now, &[])).await {
            Ok(EpochOutcome::Ran(_)) => {}
            Ok(other) => panic!("the source always has rows: {other:?}"),
            Err(e) => {
                let mut worker = io.worker.lock().await;
                let next = EpochId(worker.written.map_or(0, |e| e.0 + 1));
                if let Ok(snapshots) = worker.epoch(next, &released).await {
                    let _sealed = io.state.seal(next, snapshots).await;
                }
                drop(worker);
                sweep_after_failure(&sweeper, &epochs.log_position()).await;
                return Err(e);
            }
        }
        if n == 2 && job.sweep_aside {
            let mut sweep = Box::pin(sweeper.sweep());
            if gate.sweep(sweep.as_mut()).await.is_none() {
                aside = Some(sweep);
            }
        } else if n == 2 {
            swept(&log, ended(&sweeper).await, &started, damaged, false).await?;
        }
    }
    if let Some(sweep) = aside {
        gate.sleep().await;
        let slept = tokio::time::timeout(HANGS, sweep).await;
        let _swept = slept.unwrap_or_else(|_| panic!("the sweep that slept hangs"));
    }
    let last = io.worker.lock().await.last;
    let found_damage =
        job.late_check && late_check(&log, &started, &*backend, last.map(|e| e.0)).await?;
    if !job.late_check {
        let worker = io.worker.lock().await;
        within("the last read", worker.check()).await?;
        drop(worker);
        if !job.sweep_aside {
            swept(&log, ended(&sweeper).await, &started, damaged, true).await?;
        }
    }
    Ok(Done {
        fell_back: started.fall_back.is_some(),
        found_damage,
    })
}

/// On the paused clock this passes at once when nothing can go on.
pub(crate) const HANGS: Duration = Duration::from_secs(1 << 20);

/// Names the step of a process that hangs: each has less time than the whole process.
async fn within<T>(step: &str, work: impl Future<Output = T>) -> T {
    (tokio::time::timeout(HANGS / 16, work).await).unwrap_or_else(|_| panic!("{step} hangs"))
}

/// The sweep of a run that failed. If the run failed while it made a checkpoint, the sweep waits for that one for ever
/// (`LogPosition::settled`), and whoever runs it drops it with the run.
async fn sweep_after_failure(sweeper: &Sweeper, position: &LogPosition) {
    let swept = tokio::time::timeout(Duration::from_secs(3_600), sweeper.sweep()).await;
    if swept.is_err() {
        let (begun, held) = (position.begun(), position.held());
        assert!(
            held.is_some_and(|h| h.newest < begun),
            "a sweep hangs with {held:?} and entry {begun} begun"
        );
    }
}

async fn ended(sweeper: &Sweeper) -> SweepOutcome {
    within(&format!("the sweep of {sweeper:?}"), sweeper.sweep()).await
}

/// The sweep of a process that nobody replaced ends and removes all it wants to. Before the first checkpoint of its own
/// a process sweeps nothing: one that fell back writes none for the epochs it repeats.
async fn swept(
    log: &CheckpointLog,
    outcome: SweepOutcome,
    started: &Started,
    damaged: bool,
    last: bool,
) -> Result<(), KrishivError> {
    let own = started.generation;
    match outcome {
        SweepOutcome::Swept(report) => {
            assert_eq!(report.failed, 0, "{:?}", report.first_failure);
            Ok(())
        }
        // A later process that fell back removed a checkpoint that this one still counts as its own.
        SweepOutcome::Failed(e)
            if format!("{e:?}").contains("/m/")
                && format!("{e:?}").contains("is missing")
                && log.newest_generation().await? > Some(own) =>
        {
            Ok(())
        }
        // The damaged checkpoint counts until the retention lets it go. Nobody knows which files it names, so nothing goes.
        SweepOutcome::Failed(e) if damaged => {
            let text = format!("{e:?}");
            assert!(
                text.contains("/m/") && text.contains("damaged"),
                "generation {own}: {text}"
            );
            Ok(())
        }
        SweepOutcome::Failed(e) => Err(e),
        // Its next epoch, if it has one, fails.
        SweepOutcome::Superseded => Ok(()),
        SweepOutcome::NoManifestYet if started.fall_back.is_some() && !last => Ok(()),
        // A later process removed a checkpoint that this one still counts as its own.
        SweepOutcome::UnreadableManifest(_) if log.newest_generation().await? > Some(own) => Ok(()),
        other => panic!("{other:?} in generation {own}"),
    }
}
