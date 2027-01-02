// SPDX-License-Identifier: Apache-2.0
//! Kill and restore of a stateful query over durable state (DS-1 tests T1-T3): the real start, the real epoch loop and
//! real SlateDB instances, with a test aggregate and a test join. A killed process is one whose futures and handles
//! are dropped where they stand; only the object store, the sink and the staged output outlive it.

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use futures::TryStreamExt as _;
use futures::future::{BoxFuture, join_all};
use object_store::{ObjectStore as _, PutMode};
use tokio::sync::{Notify, mpsc};

use super::durable::{PER_INSTANCE, durable};
use super::*;
use crate::ack::BarrierAck;
use crate::coordinator::cut::NoDataRule;
use crate::coordinator::io::{
    BatchSinkHook, CheckpointWriter, CoordinatorEvent, CoordinatorIo, Offsets,
};
use crate::coordinator::run::{EpochBatchedLoop, EpochOutcome, LoopConfig, Resume};
use crate::coordinator::store::{CheckpointStore, PutOutcome};
use crate::coordinator::watermark::{MultipleWatermarkPolicy, WatermarkTracker};
use crate::generation::FallBack;
use crate::log_entry::decode_entry;
use crate::record::decode_record;
use crate::source::{ReadLimit, ReadUnit};
use crate::task::SourceControl;
use krishiv_state::key::encode_key;
use krishiv_types::stream::{SourceId, SourceOffset, SourceSplit, SplitId, TaskId};

/// The rows of one epoch.
const ROWS: u64 = 64;
/// The one task: it hosts every partition, because the coordination of several tasks is tested in
/// `coordinator/run/tests.rs`.
const TASK: TaskId = TaskId {
    fragment: 0,
    partition: 0,
};

/// The stateful operator under test.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// A running count per key: one state.
    Count,
    /// An inner self-join of the even rows with the odd rows: two states.
    Join,
}

/// Where a process dies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kill {
    None,
    /// After the start opened its state, before its first epoch.
    AfterOpen,
    /// Every instance has flushed the epoch's writes, none has committed them.
    AfterFlush(u64),
    /// Every instance has committed the epoch, no ack was sent.
    AfterCommitEpoch(u64),
    /// The epoch's manifest is written, its output is not in the sink.
    BeforeSink(u64),
}

/// The key of row `i`.
fn key_of_row(i: u64) -> u64 {
    i * 7 % 37
}

/// The key group of `key`.
fn group_of(key: u64) -> u32 {
    u32::try_from(key * 7919 % 4096).unwrap()
}

/// What the sink holds after epoch `until`, computed without the engine.
fn expected_sink(kind: Kind, until: u64) -> BTreeMap<u64, Vec<String>> {
    let mut counts = BTreeMap::<u64, u64>::new();
    let mut seen = Vec::<u64>::new();
    (0..=until)
        .map(|epoch| {
            let rows = epoch * ROWS..(epoch + 1) * ROWS;
            let mut out = Vec::new();
            match kind {
                Kind::Count => {
                    for i in rows.clone() {
                        *counts.entry(key_of_row(i)).or_default() += 1;
                    }
                    let changed: BTreeSet<u64> = rows.map(key_of_row).collect();
                    out.extend(changed.iter().map(|k| format!("k{k}={}", counts[k])));
                }
                Kind::Join => {
                    for i in rows {
                        for &j in &seen {
                            if key_of_row(i) == key_of_row(j) && i % 2 != j % 2 {
                                let (l, r) = if i % 2 == 0 { (i, j) } else { (j, i) };
                                out.push(format!("{l}x{r}"));
                            }
                        }
                        seen.push(i);
                    }
                }
            }
            out.sort();
            (epoch, out)
        })
        .collect()
}

/// What outlives a process.
struct Cluster {
    store: Arc<InMemory>,
    state: QueryState,
    kind: Kind,
    partitions: u32,
    runs: AtomicU8,
    /// The output per epoch, as a reader of the sink sees it.
    sink: Mutex<BTreeMap<u64, Vec<String>>>,
    /// The output prepared by (generation, epoch).
    staged: Mutex<BTreeMap<(u32, u64), Vec<String>>>,
    /// The state files there were when an epoch started.
    listed: Mutex<BTreeMap<u64, BTreeSet<String>>>,
}

/// How a run started.
struct Ran {
    generation: u32,
    restored: Option<u64>,
    fall_back: Option<FallBack>,
}

impl Cluster {
    async fn new(kind: Kind, partitions: u32) -> Self {
        let (store, state) = durable();
        store
            .put(&Path::from("q/metadata"), PutPayload::from_static(b"{}"))
            .await
            .unwrap();
        Self {
            store,
            state,
            kind,
            partitions,
            runs: AtomicU8::new(0),
            sink: Mutex::default(),
            staged: Mutex::default(),
            listed: Mutex::default(),
        }
    }

    fn operator(&self) -> OperatorDescriptor {
        let mut operator = aggregate();
        if self.kind == Kind::Join {
            let schemas = operator
                .states
                .remove(OperatorDescriptor::DEFAULT_STATE)
                .unwrap();
            operator.kind = OperatorKind::SymmetricHashJoin;
            operator.states.insert("left".into(), schemas.clone());
            operator.states.insert("right".into(), schemas);
        }
        operator
    }

    /// The path of the head of the checkpoint log.
    async fn newest_entry(&self) -> String {
        let entries: Vec<String> = self
            .store
            .list(Some(&Path::from("q/log")))
            .map_ok(|o| o.location.to_string())
            .try_collect()
            .await
            .unwrap();
        entries.into_iter().max().expect("the log has entries")
    }

    async fn state_files(&self) -> BTreeSet<String> {
        self.store
            .list(Some(&Path::from("q/state")))
            .map_ok(|o| o.location.to_string())
            .try_collect()
            .await
            .unwrap()
    }

    /// Puts prepared output into the sink; an epoch it already holds must come out the same again.
    fn publish(&self, generation: u32, epoch: u64) {
        let output = self
            .staged
            .lock()
            .unwrap()
            .get(&(generation, epoch))
            .cloned()
            .unwrap_or_else(|| panic!("epoch {epoch} of generation {generation} was not staged"));
        let mut sink = self.sink.lock().unwrap();
        if let Some(before) = sink.get(&epoch) {
            assert_eq!(before, &output, "epoch {epoch} changed on its replay");
        }
        sink.insert(epoch, output);
    }

    /// One process: starts the query, runs it through epoch `until` or to its kill point, and is dropped without
    /// closing anything.
    async fn run(&self, until: u64, kill: Kill) -> Ran {
        let writer = WriterId([self.runs.fetch_add(1, Ordering::Relaxed); 16]);
        let log = CheckpointLog::new(
            CheckpointRoot::new(Arc::clone(&self.store) as _, Path::from("q")),
            writer,
        );
        let budget = InstanceBudget::new(1024);
        let pool = pool(1024 * PER_INSTANCE);
        let mut plan = plan(self.partitions);
        plan.operators = vec![self.operator()];
        let checks = starting(&self.state, plan, &budget, &pool);
        let started = start(&log, &config(&self.state), &checks).await.unwrap();
        let open = checks.open(&started).await.unwrap();
        let restored = started.restored.as_ref();
        let ran = Ran {
            generation: started.generation,
            restored: restored.map(|m| m.epoch.0),
            fall_back: started.fall_back.clone(),
        };
        if kill == Kill::AfterOpen {
            return ran;
        }

        // The writer recommits the restored checkpoint's output (S0 §5.4 step 4).
        if let Some(m) = restored {
            self.publish(m.generation, m.epoch.0);
        }
        let files = Files {
            store: &self.store,
            b_max: started.fall_back.as_ref().map(|f| f.b_max),
        };
        let resume = self.resume(&files, restored).await;

        let (acks, inbox) = mpsc::unbounded_channel();
        let io = Io {
            cluster: self,
            generation: started.generation,
            kill,
            killed: Notify::new(),
            worker: tokio::sync::Mutex::new(Worker {
                last: ran.restored.map(EpochId),
                open,
            }),
            acks,
            inbox: tokio::sync::Mutex::new(inbox),
        };
        let config = LoopConfig {
            generation: started.generation,
            writer,
            start_slot: started.start_slot,
            start_header: started.start_header.clone(),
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
            released: crate::ReleasedThrough::default(),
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
        .resume(resume)
        .unwrap();
        let mut now = 1_000_000 * i64::from(started.generation);
        loop {
            now += 1;
            tokio::select! {
                () = io.killed.notified() => break,
                outcome = epochs.run_epoch(now, &[]) => match outcome.unwrap() {
                    EpochOutcome::Ran(epoch) if epoch.0 == until => {
                        assert_eq!(kill, Kill::None, "the kill point was never reached");
                        break;
                    }
                    EpochOutcome::Ran(_) => {}
                    other => panic!("the source always has rows: {other:?}"),
                },
            }
        }
        ran
    }

    /// The records a loop resumes from: through the one after the restored checkpoint.
    async fn resume(&self, files: &Files<'_>, restored: Option<&Manifest>) -> Resume {
        let durable = restored.map(|m| m.epoch);
        let last = durable.map_or(0, |e| e.0 + 1);
        let mut records = Vec::new();
        for epoch in 0..=last {
            if let Some(bytes) = files.read(&format!("epochs/{epoch}.json")).await.unwrap() {
                records.push(decode_record(EpochId(epoch), &bytes).unwrap().body);
            }
        }
        if let Some(m) = restored {
            let record = records
                .iter()
                .find(|r| r.context.epoch == m.epoch)
                .expect("the restored epoch has a record");
            assert_eq!(record.end_offsets.as_ref(), Some(&m.source_offsets));
        }
        Resume {
            records,
            durable,
            ..Resume::default()
        }
    }

    fn assert_output(&self, until: u64) {
        assert_eq!(
            *self.sink.lock().unwrap(),
            expected_sink(self.kind, until),
            "{:?} over {} partitions",
            self.kind,
            self.partitions
        );
    }
}

/// The checkpoint files as the loop writes them.
struct Files<'a> {
    store: &'a InMemory,
    /// The highest manifest epoch a fall-back start found.
    b_max: Option<u64>,
}

impl Files<'_> {
    /// After a fall-back no manifest and no marker is created at an epoch the skipped manifests reached (S0 r16). The
    /// loop has no such rule until S2 adds it, so this store keeps it.
    fn withheld(&self, path: &str, bytes: &[u8]) -> bool {
        let epoch = if path.starts_with("log/") {
            decode_entry(bytes).unwrap().header.epoch
        } else {
            path.strip_prefix("commits/")
                .and_then(|name| name.parse::<u64>().ok())
        };
        matches!((epoch, self.b_max), (Some(e), Some(b)) if e <= b)
    }
}

impl CheckpointStore for Files<'_> {
    fn put_if_absent<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<PutOutcome, KrishivError>> {
        Box::pin(async move {
            if self.withheld(path, bytes) {
                return Ok(PutOutcome::Written);
            }
            let payload = PutPayload::from(bytes.to_vec());
            let path = Path::from(format!("q/{path}"));
            match self
                .store
                .put_opts(&path, payload, PutMode::Create.into())
                .await
            {
                Ok(_) => Ok(PutOutcome::Written),
                Err(object_store::Error::AlreadyExists { .. }) => Ok(PutOutcome::Exists),
                Err(e) => panic!("{e}"),
            }
        })
    }

    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>, KrishivError>> {
        Box::pin(async move {
            match self.store.get(&Path::from(format!("q/{path}"))).await {
                Ok(found) => Ok(Some(found.bytes().await.unwrap().to_vec())),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => panic!("{e}"),
            }
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KrishivError>> {
        Box::pin(async move {
            let mut names: Vec<String> = self
                .store
                .list(Some(&Path::from(format!("q/{prefix}"))))
                .map_ok(|o| o.location.as_ref().trim_start_matches("q/").to_owned())
                .try_collect()
                .await
                .unwrap();
            names.sort();
            Ok(names)
        })
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            self.store
                .delete(&Path::from(format!("q/{path}")))
                .await
                .unwrap();
            Ok(())
        })
    }
}

/// The state of the one task.
struct Worker {
    open: OpenState,
    /// The epoch its reads see.
    last: Option<EpochId>,
}

/// One process's coordinator io, with its task inside.
struct Io<'a> {
    cluster: &'a Cluster,
    generation: u32,
    kill: Kill,
    killed: Notify,
    worker: tokio::sync::Mutex<Worker>,
    acks: mpsc::UnboundedSender<BarrierAck>,
    inbox: tokio::sync::Mutex<mpsc::UnboundedReceiver<BarrierAck>>,
}

fn offset(rows: u64) -> SourceOffset {
    SourceOffset::new(1, &rows.to_be_bytes())
}

fn rows_of(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().unwrap())
}

/// The values the epoch the handle reads has under `keys`, which are sorted.
async fn load(
    handle: &mut Box<dyn krishiv_state::StateHandle>,
    keys: &[KeyRef<'_>],
    at: Option<EpochId>,
) -> Vec<Vec<u64>> {
    let Some(at) = at else {
        return vec![Vec::new(); keys.len()];
    };
    let read = handle.multi_get(keys, at);
    read.await
        .unwrap()
        .into_iter()
        .map(|value| {
            value.map_or_else(Vec::new, |v| {
                std::str::from_utf8(&v)
                    .unwrap()
                    .split(',')
                    .map(|n| n.parse().unwrap())
                    .collect()
            })
        })
        .collect()
}

/// One partition's epoch: reads what the last commit holds, writes the new values and flushes them. `slots` are those
/// of the operator's states, in the order of their names.
async fn apply(
    kind: Kind,
    handle: &mut Box<dyn krishiv_state::StateHandle>,
    slots: &[StateSlot],
    groups: Range<u32>,
    at: Option<EpochId>,
    rows: Range<u64>,
) -> Vec<String> {
    let mut keys = BTreeMap::new();
    for i in rows {
        let key = key_of_row(i);
        let group = group_of(key);
        if groups.contains(&group) {
            keys.entry((KeyGroup::new(group).unwrap(), key.to_be_bytes()))
                .or_insert_with(|| (key, Vec::new()))
                .1
                .push(i);
        }
    }
    let encoded = |slot: StateSlot| {
        let keys = keys.iter();
        keys.map(move |((group, key), _)| encode_key(*group, slot, key))
            .collect::<Vec<_>>()
    };
    let mut values = Vec::new();
    for slot in slots {
        let keys = encoded(*slot);
        let refs: Vec<KeyRef<'_>> = keys.iter().map(|k| KeyRef(k)).collect();
        values.push(load(handle, &refs, at).await);
    }
    let mut out = Vec::new();
    for (n, (key, rows)) in keys.values().enumerate() {
        match kind {
            Kind::Count => {
                let count = values[0][n].first().copied().unwrap_or(0) + rows.len() as u64;
                values[0][n] = vec![count];
                out.push(format!("k{key}={count}"));
            }
            Kind::Join => {
                for &i in rows {
                    let own = usize::from(i % 2 == 1);
                    out.extend(values[1 - own][n].iter().map(|&j| {
                        let (l, r) = if own == 0 { (i, j) } else { (j, i) };
                        format!("{l}x{r}")
                    }));
                    values[own][n].push(i);
                }
            }
        }
    }
    for (slot, values) in slots.iter().zip(&values) {
        for (key, values) in encoded(*slot).into_iter().zip(values) {
            if !values.is_empty() {
                let text: Vec<String> = values.iter().map(u64::to_string).collect();
                handle.put(key, bytes::Bytes::from(text.join(",")));
            }
        }
    }
    handle.flush().await.unwrap();
    out
}

impl Io<'_> {
    /// The process dies here: the caller never gets past this await.
    async fn kill_here(&self) {
        self.killed.notify_one();
        futures::future::pending::<()>().await;
    }

    /// One epoch of every partition: write, flush, commit, stage the output.
    async fn epoch(&self, epoch: EpochId, rows: Range<u64>) -> Vec<StateSnapshot> {
        let files = self.cluster.state_files().await;
        self.cluster.listed.lock().unwrap().insert(epoch.0, files);
        let mut worker = self.worker.lock().await;
        let Worker { open, last } = &mut *worker;
        let partitions = open.partitions;

        let slots = slots_of(open, StateOperatorId(0));
        let handles = open.handles.get_mut(&StateOperatorId(0)).unwrap();
        let mut applied = Vec::new();
        for (p, handle) in (0..partitions).zip(handles) {
            let groups = key_group_range(p, partitions);
            applied.push(apply(
                self.cluster.kind,
                handle,
                &slots,
                groups,
                *last,
                rows.clone(),
            ));
        }
        let mut output = join_all(applied).await.concat();
        output.sort();
        if self.kill == Kill::AfterFlush(epoch.0) {
            self.kill_here().await;
        }

        let mut commits = Vec::new();
        for handle in open.handles.values_mut().flatten() {
            commits.push(handle.commit_epoch(epoch));
        }
        let snapshots = join_all(commits).await;
        if self.kill == Kill::AfterCommitEpoch(epoch.0) {
            self.kill_here().await;
        }
        *last = Some(epoch);
        self.cluster
            .staged
            .lock()
            .unwrap()
            .insert((self.generation, epoch.0), output);
        snapshots.into_iter().map(Result::unwrap).collect()
    }
}

impl CoordinatorIo for Io<'_> {
    fn send(&self, task: TaskId, msg: SourceControl) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            let SourceControl::StartEpoch { context, units, .. } = msg else {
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
            let state = self.epoch(epoch, rows).await;
            self.acks
                .send(BarrierAck {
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
                    rows_in: count,
                    rows_out: count,
                    key_load: Vec::new(),
                    future_rows: Vec::new(),
                    bad_records: 0,
                    source_gaps: Vec::new(),
                })
                .unwrap();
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
            let to = to.expect("an epoch-batched read has an end");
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

impl CheckpointWriter for Io<'_> {
    fn manifest(
        &self,
        epoch: EpochId,
        acks: &[&BarrierAck],
        _ended: &BTreeSet<SourceSplit>,
    ) -> Result<Manifest, KrishivError> {
        let [ack] = acks else {
            panic!("one task acks an epoch");
        };
        let mut m = manifest(
            epoch.0,
            self.generation,
            self.cluster.partitions,
            ack.state.clone(),
        );
        for operator in m.operators.values_mut() {
            operator.descriptor = self.cluster.operator();
            let names = operator.descriptor.states.keys().cloned();
            operator.places = names.zip((0..).map(place)).collect();
            m.next_state_slot = u32::try_from(operator.places.len()).unwrap_or(u32::MAX);
        }
        m.source_offsets = ack
            .source_positions
            .iter()
            .map(|(split, _, end)| (split.clone(), end.clone()))
            .collect();
        Ok(m)
    }

    fn seal(
        &self,
        epoch: EpochId,
        snapshots: Vec<StateSnapshot>,
    ) -> BoxFuture<'_, Result<Vec<StateSnapshot>, KrishivError>> {
        Box::pin(self.cluster.state.seal(epoch, snapshots))
    }

    fn commit(&self, epoch: EpochId) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            if self.kill == Kill::BeforeSink(epoch.0) {
                self.kill_here().await;
            }
            self.cluster.publish(self.generation, epoch.0);
            Ok(())
        })
    }
}

/// Runs each kill in its own process, then one process through epoch 5: every restart restores the epoch named with
/// the kill before it, and the sink holds each row's effect once.
async fn killed(kind: Kind, partitions: u32, kills: &[(Kill, u64)]) {
    let cluster = Cluster::new(kind, partitions).await;
    let mut restored = None;
    for (n, &(kill, durable)) in kills.iter().enumerate() {
        let ran = cluster.run(5, kill).await;
        assert_eq!(ran.restored, restored, "the start before {kill:?}");
        assert_eq!(ran.generation as usize, n, "the start before {kill:?}");
        restored = Some(durable);
    }
    let ran = cluster.run(5, Kill::None).await;
    assert_eq!(ran.restored, restored);
    assert_eq!(ran.fall_back, None);
    cluster.assert_output(5);
}

/// What happens to the newest checkpoint of a stopped query.
#[derive(Debug, Clone, Copy)]
enum Damage {
    Manifest,
    StateFileGone,
    StateFileCut,
}

/// A query stopped after epoch 4 whose newest checkpoint is then damaged falls back to epoch 3 and replays.
async fn damaged(partitions: u32, damage: Damage) {
    let cluster = Cluster::new(Kind::Count, partitions).await;
    cluster.run(4, Kill::None).await;
    let file = match damage {
        Damage::Manifest => cluster.newest_entry().await,
        Damage::StateFileGone | Damage::StateFileCut => {
            let before = cluster.listed.lock().unwrap()[&4].clone();
            cluster
                .state_files()
                .await
                .into_iter()
                .find(|f| {
                    !before.contains(f)
                        && std::path::Path::new(f)
                            .extension()
                            .is_some_and(|x| x == "sst")
                })
                .expect("epoch 4 wrote a table")
        }
    };
    let path = Path::from(file.as_str());
    let bytes = cluster.store.get(&path).await.unwrap();
    let bytes = bytes.bytes().await.unwrap();
    match damage {
        Damage::Manifest => {
            // One byte of the body: the header of the log's head must stay readable.
            let mut bytes = bytes.to_vec();
            let at = bytes.len() - 3;
            bytes[at] ^= 1;
            cluster.store.put(&path, bytes.into()).await.unwrap();
        }
        Damage::StateFileGone => cluster.store.delete(&path).await.unwrap(),
        Damage::StateFileCut => {
            let half = PutPayload::from(bytes.slice(..bytes.len() / 2));
            cluster.store.put(&path, half).await.unwrap();
        }
    }

    let ran = cluster.run(6, Kill::None).await;
    assert_eq!(ran.restored, Some(3), "{damage:?}");
    let fall_back = ran.fall_back.expect("the start fell back");
    assert_eq!(fall_back.b_max, 4);
    let [skipped] = fall_back.skipped.as_slice() else {
        panic!("one manifest is skipped: {fall_back:?}");
    };
    assert_eq!(skipped.epoch, Some(4));
    let name = file.rsplit('/').next().unwrap();
    assert!(
        skipped.reason.contains(name),
        "{damage:?}: `{}` does not name {name}",
        skipped.reason
    );
    cluster.assert_output(6);
}

/// The tests at one partition count.
macro_rules! at_partitions {
    ($($module:ident = $partitions:literal),+ $(,)?) => {$(
        mod $module {
            use super::*;

            /// T1: the epoch's writes are flushed, not committed.
            #[tokio::test]
            async fn an_aggregate_killed_after_its_flush() {
                killed(Kind::Count, $partitions, &[(Kill::AfterFlush(3), 2)]).await;
            }

            /// T1c: the epoch is committed in every instance and has no manifest.
            #[tokio::test]
            async fn an_aggregate_killed_after_its_state_commit() {
                killed(Kind::Count, $partitions, &[(Kill::AfterCommitEpoch(3), 2)]).await;
            }

            /// T2: both sides of the join are restored, at both ends of the commit.
            #[tokio::test]
            async fn a_join_killed_before_its_manifest_and_before_its_sink() {
                killed(Kind::Join, $partitions, &[(Kill::AfterFlush(3), 2)]).await;
                killed(Kind::Join, $partitions, &[(Kill::BeforeSink(3), 3)]).await;
            }

            /// T2d: a replayed epoch commits, then the next one dies too.
            #[tokio::test]
            async fn a_join_killed_twice() {
                let kills = [(Kill::AfterFlush(2), 1), (Kill::AfterCommitEpoch(3), 2)];
                killed(Kind::Join, $partitions, &kills).await;
            }

            /// T2c: a start that dies once its state is open leaves the next start the same checkpoint.
            #[tokio::test]
            async fn a_start_killed_after_opening_its_state() {
                let cluster = Cluster::new(Kind::Join, $partitions).await;
                cluster.run(2, Kill::None).await;
                assert_eq!(cluster.run(5, Kill::AfterOpen).await.restored, Some(2));
                assert_eq!(cluster.run(5, Kill::None).await.restored, Some(2));
                cluster.assert_output(5);
            }

            /// T3: a damaged manifest.
            #[tokio::test]
            async fn a_damaged_manifest_falls_back_one_checkpoint() {
                damaged($partitions, Damage::Manifest).await;
            }

            /// T3b: a state file of the newest checkpoint is gone, or short.
            #[tokio::test]
            async fn a_damaged_state_file_falls_back_one_checkpoint() {
                damaged($partitions, Damage::StateFileGone).await;
                damaged($partitions, Damage::StateFileCut).await;
            }
        }
    )+};
}

at_partitions! {
    p3 = 3,
    p8 = 8,
    p200 = 200,
}

/// T9 (a): an aggregate and a join over 200 partitions start under the default limit.
#[tokio::test]
async fn two_operators_over_200_partitions_start_at_the_default_limit() {
    let cluster = Cluster::new(Kind::Join, 200).await;
    let budget = instance_budget(&Config::default());
    let pool = pool(1024 * PER_INSTANCE);
    let mut plan = plan(200);
    plan.operators.push(cluster.operator());
    let checks = starting(&cluster.state, plan, &budget, &pool);
    let log = CheckpointLog::new(
        CheckpointRoot::new(Arc::clone(&cluster.store) as _, Path::from("q")),
        WriterId([1; 16]),
    );
    let started = start(&log, &config(&cluster.state), &checks).await.unwrap();
    let open = checks.open(&started).await.unwrap();
    let handles: usize = open.handles.values().map(Vec::len).sum();
    assert_eq!((handles, budget.reserved()), (400, 400));
    drop(open.close().await);
    assert_eq!(budget.reserved(), 0);
}
