// SPDX-License-Identifier: Apache-2.0
//! The exactly-once protocol over an in-memory transactional sink: the task's side
//! ([`MarkedOutput`]), the gate ([`open_marks`]), and whole runs that fail at each point of a
//! task's commit and are started again (design P4-kafka-transactions §6).

use std::sync::atomic::{AtomicU32, Ordering};

use krishiv_exec::exchange::stream::BarrierFrame;
use krishiv_types::stream::{EpochContext, WatermarkView};
use object_store::memory::InMemory;
use object_store::path::Path;

use super::*;
use crate::checkpoint_file::WriterId;
use crate::checkpoint_root::CheckpointRoot;
use crate::context::StreamTaskContext;
use crate::generation::{EndReason, OnCorruptCheckpoint, VerifyDepth};
use crate::local::tests::{rows, sink_id, values};
use crate::lower::tests::{leaf, lowered};
use crate::query::run_query;
use crate::query::tests::{Checks, Env, Query};
use crate::sink::{
    Delivery, LeftStaged, StagedCleanup, StreamCommit, StreamCommitOutcome, StreamSink,
    StreamSinkWriter,
};
use crate::sinks::memory::{MemorySink, MemoryTables, OutputMode};
use crate::source::{ReadLimit, ReadUnit, SplitReader, StreamSource};
use crate::sources::memory::MemorySource;
use crate::trigger::StreamTrigger;
use arrow_schema::SchemaRef;
use futures::future::{BoxFuture, FutureExt as _};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use std::collections::{BTreeMap, BTreeSet};

/// Where a task's commit fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Point {
    /// While the rows are sent.
    Send,
    /// After the mark, before the transaction is committed.
    BeforeCommit,
    /// After the commit, before the task's ack.
    AfterCommit,
}

/// What the sink's cluster holds.
#[derive(Debug, Default)]
struct Cluster {
    /// The committed rows, in commit order.
    rows: Vec<i64>,
    /// The newest committed mark of each task.
    marks: BTreeMap<u32, ProgressMark>,
    /// How often each id was fenced; a writer of an earlier count is refused.
    fenced: BTreeMap<u32, u32>,
    /// The ranges `fence` was asked for.
    fences: Vec<Range<u32>>,
    /// The tasks that fail, and where.
    fail: BTreeMap<u32, Point>,
}

/// A sink whose tasks commit rows and mark in one step, as a Kafka transaction does.
#[derive(Debug, Clone)]
struct FakeSink {
    cluster: Arc<Mutex<Cluster>>,
    topic: &'static str,
    output: &'static str,
    /// Flushes seen, over every writer.
    flushes: Arc<AtomicU32>,
}

impl FakeSink {
    fn new() -> Self {
        Self {
            cluster: Arc::default(),
            topic: "progress",
            output: "out",
            flushes: Arc::default(),
        }
    }

    fn cluster(&self) -> MutexGuard<'_, Cluster> {
        self.cluster.lock().unwrap()
    }

    fn rows(&self) -> Vec<i64> {
        let mut rows = self.cluster().rows.clone();
        rows.sort_unstable();
        rows
    }

    /// Makes `tasks` fail at `point` from now on; none for an empty slice.
    fn fail(&self, tasks: &[u32], point: Point) {
        self.cluster().fail = tasks.iter().map(|task| (*task, point)).collect();
    }

    fn shared(&self) -> Arc<dyn StreamSink> {
        Arc::new(self.clone())
    }
}

fn broken(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

impl MarkedSink for FakeSink {
    fn target<'a>(&'a self, _: &'a QueryId, _: &'a SinkId) -> BoxFuture<'a, Result<MarkTarget>> {
        Box::pin(async {
            Ok(MarkTarget {
                cluster: "c1".into(),
                topic: self.topic.into(),
            })
        })
    }

    fn output_identity(&self) -> String {
        self.output.to_owned()
    }

    fn fence<'a>(
        &'a self,
        _: &'a QueryId,
        _: &'a SinkId,
        _: u32,
        tasks: Range<u32>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut cluster = self.cluster();
            for task in tasks.clone() {
                *cluster.fenced.entry(task).or_default() += 1;
            }
            cluster.fences.push(tasks);
            Ok(())
        })
    }

    fn read_marks<'a>(
        &'a self,
        _: &'a QueryId,
        _: &'a SinkId,
        _: MarkRead,
    ) -> BoxFuture<'a, Result<Vec<ProgressMark>>> {
        Box::pin(async { Ok(self.cluster().marks.values().cloned().collect()) })
    }

    fn task_writer(&self, key: &MarkKey) -> Result<Box<dyn MarkedWriter>> {
        let fenced = self.cluster().fenced.get(&key.task).copied();
        Ok(Box::new(FakeWriter {
            sink: self.clone(),
            task: key.task,
            fence: fenced.ok_or_else(|| broken("a task writes before its id is fenced"))?,
            open: Vec::new(),
        }))
    }
}

struct FakeWriter {
    sink: FakeSink,
    task: u32,
    fence: u32,
    open: Vec<i64>,
}

impl FakeWriter {
    /// The cluster, unless a later start took this writer's id or the task is to fail at `point`.
    fn at(&self, point: Point) -> Result<MutexGuard<'_, Cluster>> {
        let cluster = self.sink.cluster();
        if cluster.fenced.get(&self.task) != Some(&self.fence) {
            return Err(broken("fenced"));
        }
        if cluster.fail.get(&self.task) == Some(&point) {
            return Err(broken("the broker failed"));
        }
        Ok(cluster)
    }
}

impl MarkedWriter for FakeWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        Box::pin(async {
            drop(self.at(Point::Send)?);
            self.open.extend(values(std::slice::from_ref(batch.data())));
            Ok(())
        })
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        self.sink.flushes.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }

    fn commit<'a>(&'a mut self, mark: &'a ProgressMark) -> BoxFuture<'a, Result<()>> {
        Box::pin(async {
            let open = std::mem::take(&mut self.open);
            let mut cluster = self.at(Point::BeforeCommit)?;
            cluster.rows.extend(open);
            cluster.marks.insert(self.task, mark.clone());
            drop(cluster);
            self.at(Point::AfterCommit).map(drop)
        })
    }
}

impl StreamSink for FakeSink {
    fn delivery(&self) -> Delivery {
        Delivery::ExactlyOnce
    }

    fn writer(&self, _: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        Err(broken("this sink's tasks commit themselves"))
    }

    fn commit(
        &self,
        _: StreamCommit,
        _: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        Box::pin(async { Ok(StreamCommitOutcome::NoOp) })
    }

    fn recover<'a>(
        &'a self,
        _: QueryId,
        _: &'a SinkId,
        _: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged>> {
        Box::pin(async { Ok(LeftStaged::default()) })
    }

    fn abort<'a>(
        &'a self,
        _: QueryId,
        _: &'a SinkId,
        _: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn marks(&self) -> Option<&dyn MarkedSink> {
        Some(self)
    }
}

const QUERY: QueryId = QueryId(7);

fn key(task: u32) -> MarkKey {
    MarkKey {
        query_id: QUERY,
        sink_id: sink_id(),
        task,
    }
}

fn mark(task: u32, epoch: u64, record: u128, generation: u32) -> ProgressMark {
    ProgressMark {
        key: key(task),
        epoch: EpochId(epoch),
        record_id: RecordId(record),
        generation,
        parallelism: 2,
    }
}

// ---- the task's side ----

fn epoch_start(epoch: u64) -> StreamFrame {
    StreamFrame::EpochStart(Arc::new(EpochContext {
        epoch: EpochId(epoch),
        batch_timestamp_us: 0,
        watermark: WatermarkView::default(),
    }))
}

fn data(values: &[i64]) -> StreamFrame {
    StreamFrame::Data(Batch::new(rows(values)))
}

fn barrier(epoch: u64, kind: BarrierKind) -> StreamFrame {
    StreamFrame::Barrier(BarrierFrame {
        epoch: EpochId(epoch),
        kind,
    })
}

async fn output(sink: &FakeSink, last: Option<ProgressMark>) -> MarkedOutput {
    sink.fence(&QUERY, &sink_id(), 1, 0..1).await.unwrap();
    let records = RecordIds::default();
    for epoch in 0..5 {
        records.insert(EpochId(epoch), RecordId(100 + u128::from(epoch)));
    }
    MarkedOutput::new(
        sink.task_writer(&key(0)).unwrap(),
        key(0),
        1,
        2,
        records,
        last,
    )
}

async fn epoch(
    out: &mut MarkedOutput,
    e: u64,
    rows: &[i64],
    kind: BarrierKind,
) -> Option<PreparedTxn> {
    assert!(out.send(epoch_start(e)).await.unwrap().is_none());
    assert!(out.send(data(rows)).await.unwrap().is_none());
    out.send(barrier(e, kind)).await.unwrap()
}

#[tokio::test]
async fn a_checkpoint_commits_the_rows_of_its_epochs_with_one_mark() {
    let sink = FakeSink::new();
    let mut out = output(&sink, None).await;
    assert!(
        epoch(&mut out, 0, &[1], BarrierKind::EpochOnly)
            .await
            .is_none()
    );
    assert_eq!(sink.flushes.load(Ordering::SeqCst), 1);
    assert!(
        sink.rows().is_empty(),
        "an epoch-only barrier commits nothing"
    );

    let txn = epoch(&mut out, 1, &[2], BarrierKind::Checkpoint)
        .await
        .unwrap();
    assert_eq!(sink.rows(), [1, 2]);
    let expected = mark(0, 1, 101, 1);
    assert_eq!(sink.cluster().marks[&0], expected);
    assert_eq!(manifest_mark(QUERY, &txn).unwrap(), Some(expected));
    assert_eq!(txn.epoch, EpochId(1));
}

#[tokio::test]
async fn a_checkpoint_without_rows_repeats_the_last_mark() {
    let sink = FakeSink::new();
    let mut out = output(&sink, None).await;
    let empty = epoch(&mut out, 0, &[], BarrierKind::Checkpoint)
        .await
        .unwrap();
    assert_eq!(manifest_mark(QUERY, &empty).unwrap(), None);
    let one = epoch(&mut out, 1, &[1], BarrierKind::Checkpoint)
        .await
        .unwrap();
    let again = epoch(&mut out, 2, &[], BarrierKind::Checkpoint)
        .await
        .unwrap();
    assert_eq!(again.epoch, EpochId(2));
    let named = manifest_mark(QUERY, &again).unwrap().unwrap();
    assert_eq!(
        named,
        manifest_mark(QUERY, &one).unwrap().unwrap(),
        "no transaction was made for epoch 2"
    );
}

#[tokio::test]
async fn replayed_epochs_up_to_the_mark_are_dropped() {
    let sink = FakeSink::new();
    let mut out = output(&sink, Some(mark(0, 1, 101, 0))).await;
    epoch(&mut out, 0, &[1], BarrierKind::EpochOnly).await;
    let txn = epoch(&mut out, 1, &[2], BarrierKind::Checkpoint)
        .await
        .unwrap();
    assert!(sink.rows().is_empty());
    assert_eq!(
        manifest_mark(QUERY, &txn).unwrap(),
        Some(mark(0, 1, 101, 0))
    );
    epoch(&mut out, 2, &[3], BarrierKind::Checkpoint)
        .await
        .unwrap();
    assert_eq!(sink.rows(), [3]);
}

#[tokio::test]
async fn rows_that_no_barrier_commits_and_rows_without_an_epoch_are_errors() {
    let sink = FakeSink::new();
    let mut out = output(&sink, None).await;
    let error = out.send(data(&[1])).await.unwrap_err().to_string();
    assert!(error.contains("before its first epoch"), "{error}");
    epoch(&mut out, 0, &[1], BarrierKind::EpochOnly).await;
    let error = out.send(StreamFrame::End).await.unwrap_err().to_string();
    assert!(error.contains("no checkpoint barrier committed"), "{error}");

    let mut out = output(&sink, None).await;
    out.send(epoch_start(9)).await.unwrap();
    out.send(data(&[1])).await.unwrap();
    let barrier = barrier(9, BarrierKind::Checkpoint);
    let error = out.send(barrier).await.unwrap_err().to_string();
    assert!(error.contains("no record id for epoch 9"), "{error}");
    assert!(sink.rows().is_empty());
}

#[tokio::test]
async fn a_writer_from_before_a_fence_commits_nothing() {
    let sink = FakeSink::new();
    let mut old = output(&sink, None).await;
    epoch(&mut old, 0, &[1], BarrierKind::EpochOnly).await;
    let mut new = output(&sink, None).await;
    assert!(old.send(barrier(0, BarrierKind::Checkpoint)).await.is_err());
    epoch(&mut new, 0, &[1], BarrierKind::Checkpoint).await;
    assert_eq!(sink.rows(), [1]);
}

// ---- the gate ----

struct Gate {
    sink: FakeSink,
    log: CheckpointLog,
    recorded: BTreeMap<EpochId, RecordId>,
    left_out: BTreeSet<EpochId>,
}

impl Gate {
    /// Checkpoint 3 is restored and epoch 4 (record 104) is recorded above it.
    fn new(marks: &[ProgressMark]) -> Self {
        let sink = FakeSink::new();
        sink.cluster().marks = marks.iter().map(|m| (m.key.task, m.clone())).collect();
        let root = CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("q"));
        Self {
            sink,
            log: CheckpointLog::new(root, WriterId::random()),
            recorded: BTreeMap::from([(EpochId(4), RecordId(104))]),
            left_out: BTreeSet::new(),
        }
    }

    async fn open(&self, in_manifest: &[ProgressMark]) -> Result<BTreeMap<u32, ProgressMark>> {
        let start = MarkStart {
            query: QUERY,
            sink: &sink_id(),
            generation: 2,
            restored: Some(EpochId(3)),
            recorded: &self.recorded,
            left_out: &self.left_out,
            in_manifest,
            tasks: 2,
        };
        open_marks(&self.sink, &self.log, &start).await
    }

    async fn refusal(&self, in_manifest: &[ProgressMark]) -> String {
        self.open(in_manifest).await.unwrap_err().to_string()
    }
}

#[tokio::test]
async fn the_gate_opens_with_every_mark_of_the_sink() {
    let (covered, ahead) = (mark(0, 3, 103, 1), mark(1, 4, 104, 1));
    let gate = Gate::new(&[covered.clone(), ahead.clone()]);
    let marks = gate.open(std::slice::from_ref(&covered)).await.unwrap();
    assert_eq!(marks, BTreeMap::from([(0, covered), (1, ahead)]));
    assert_eq!(gate.sink.cluster().fences, std::slice::from_ref(&(0..2)));
}

#[tokio::test]
async fn ids_of_an_earlier_larger_run_are_fenced_before_their_marks_are_believed() {
    let gate = Gate::new(&[mark(6, 4, 104, 1)]);
    let marks = gate.open(&[]).await.unwrap();
    assert_eq!(gate.sink.cluster().fences, [0..2, 2..7]);
    assert_eq!(marks.keys().copied().collect::<Vec<_>>(), [6]);
}

#[tokio::test]
async fn a_mark_the_checkpoint_does_not_explain_is_refused() {
    let error = Gate::new(&[mark(0, 5, 105, 1)]).refusal(&[]).await;
    assert!(error.contains("no record of that epoch"), "{error}");
    assert!(error.contains("`at_least_once`"), "{error}");
    let error = Gate::new(&[mark(0, 4, 999, 1)]).refusal(&[]).await;
    assert!(error.contains("from another record"), "{error}");
}

#[tokio::test]
async fn a_mark_of_an_epoch_the_replay_leaves_out_is_refused() {
    let mut gate = Gate::new(&[mark(0, 5, 105, 1)]);
    gate.left_out.insert(EpochId(5));
    let error = gate.refusal(&[]).await;
    assert!(!error.contains("no record of that epoch"), "{error}");
    assert!(error.contains("epoch 5"), "{error}");
}

#[tokio::test]
async fn a_lost_mark_is_refused_only_with_epochs_above_the_checkpoint() {
    let named = [mark(0, 3, 103, 1)];
    for marks in [vec![], vec![mark(0, 2, 102, 1)]] {
        let mut gate = Gate::new(&marks);
        let error = gate.refusal(&named).await;
        assert!(error.contains("is lost or older"), "{error}");
        gate.recorded.clear();
        gate.open(&named).await.unwrap();
    }
}

fn generation_start() -> GenerationStart {
    GenerationStart {
        started_at_ms: 1,
        on_corrupt_checkpoint: OnCorruptCheckpoint::Previous,
        destructive_hold_back: false,
        verify: VerifyDepth::Structure,
        state_format_version: 1,
        txn_ids: Vec::new(),
    }
}

#[tokio::test]
async fn a_newer_generation_keeps_the_gate_closed() {
    // Its mark is already there.
    let error = Gate::new(&[mark(0, 4, 104, 3)]).refusal(&[]).await;
    assert!(error.contains("CONCURRENT_STREAM_LOG_UPDATE"), "{error}");
    // Only its generation file is.
    let gate = Gate::new(&[]);
    gate.log.create_start(2, &generation_start()).await.unwrap();
    gate.open(&[]).await.unwrap();
    gate.log.create_start(3, &generation_start()).await.unwrap();
    let error = gate.refusal(&[]).await;
    assert!(error.contains("CONCURRENT_STREAM_LOG_UPDATE"), "{error}");
}

// ---- whole runs ----

/// Adds two batches to the one split of the source, which task 0 reads, and runs the query.
async fn run_over(query: &Query, sink: &FakeSink, values: [i64; 2]) -> Result<()> {
    for value in values {
        query.source.add(rows(&[value])).unwrap();
    }
    query.available_now(sink.shared()).await.map(drop)
}

type Offsets = BTreeMap<SplitId, SourceOffset>;

/// Two memory sources as the splits `0` and `1` of one source, so that each of two tasks
/// reads rows of its own.
#[derive(Debug)]
struct TwoSplits([Arc<MemorySource>; 2]);

impl TwoSplits {
    fn of(&self, split: &SplitId) -> &MemorySource {
        &self.0[usize::from(*split == SplitId::new("1"))]
    }

    /// `offsets` of `split` alone, under the one name a memory source knows.
    fn inner(split: &str, offsets: &Offsets) -> Offsets {
        offsets
            .get(&SplitId::new(split))
            .map(|offset| (SplitId::new("0"), offset.clone()))
            .into_iter()
            .collect()
    }

    /// Both splits' answers under their own names.
    fn outer(ends: [Offsets; 2]) -> Offsets {
        ["0", "1"]
            .into_iter()
            .zip(ends)
            .flat_map(|(split, ends)| ends.into_values().map(|end| (SplitId::new(split), end)))
            .collect()
    }

    /// Runs the query of `query` with this source once, over what is there.
    async fn available_now(self: &Arc<Self>, query: &Query, sink: &FakeSink) -> Result<()> {
        let source: Arc<dyn StreamSource> = Arc::<Self>::clone(self);
        let mut run = query.run(sink.shared(), StreamTrigger::AvailableNow);
        run.lowered = lowered(leaf(), source, vec![0]).unwrap();
        run_query(run, &Checks, &Env::default(), |_| {})
            .await
            .map(drop)
    }

    /// Adds one batch to each split and runs the query over them.
    async fn run_over(
        self: &Arc<Self>,
        query: &Query,
        sink: &FakeSink,
        values: [i64; 2],
    ) -> Result<()> {
        for (source, value) in self.0.iter().zip(values) {
            source.add(rows(&[value])).unwrap();
        }
        self.available_now(query, sink).await
    }
}

impl StreamSource for TwoSplits {
    fn id(&self) -> SourceId {
        self.0[0].id()
    }
    fn schema(&self) -> SchemaRef {
        self.0[0].schema()
    }
    fn replayable(&self) -> bool {
        true
    }
    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        async { Ok(vec![SplitId::new("0"), SplitId::new("1")]) }.boxed()
    }
    fn initial_offset(
        &self,
        split: SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        self.of(&split)
            .initial_offset(SplitId::new("0"), at_query_start)
    }
    fn latest_offset<'a>(
        &'a self,
        start: &'a Offsets,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<Offsets>> {
        async move {
            let [first, second] = [Self::inner("0", start), Self::inner("1", start)];
            Ok(Self::outer([
                self.0[0].latest_offset(&first, limit).await?,
                self.0[1].latest_offset(&second, limit).await?,
            ]))
        }
        .boxed()
    }
    fn supports_available_now(&self) -> bool {
        true
    }
    fn prepare_available_now<'a>(&'a self, start: &'a Offsets) -> BoxFuture<'a, Result<Offsets>> {
        async move {
            let [first, second] = [Self::inner("0", start), Self::inner("1", start)];
            Ok(Self::outer([
                self.0[0].prepare_available_now(&first).await?,
                self.0[1].prepare_available_now(&second).await?,
            ]))
        }
        .boxed()
    }
    fn latest_offset_until<'a>(
        &'a self,
        start: &'a Offsets,
        limit: &'a ReadLimit,
        until: &'a Offsets,
    ) -> BoxFuture<'a, Result<Offsets>> {
        async move {
            let [first, second] = [Self::inner("0", start), Self::inner("1", start)];
            let [first_until, second_until] = [Self::inner("0", until), Self::inner("1", until)];
            Ok(Self::outer([
                self.0[0]
                    .latest_offset_until(&first, limit, &first_until)
                    .await?,
                self.0[1]
                    .latest_offset_until(&second, limit, &second_until)
                    .await?,
            ]))
        }
        .boxed()
    }
    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        // The unit carries the name asked for.
        self.of(&split).read_units(split, from, to)
    }
    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        self.of(&unit.split).reader(unit)
    }
    fn combine_positions(
        &self,
        split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        self.of(&split).combine_positions(split, units)
    }
    fn committed<'a>(&'a self, _offsets: &'a Offsets) -> BoxFuture<'a, Result<()>> {
        async { Ok(()) }.boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        false
    }
}

#[tokio::test]
async fn runs_without_a_failure_write_each_row_once() {
    let (query, sink) = (Query::new(), FakeSink::new());
    run_over(&query, &sink, [1, 2]).await.unwrap();
    run_over(&query, &sink, [3, 4]).await.unwrap();
    assert_eq!(sink.rows(), [1, 2, 3, 4]);
    assert!(matches!(query.end(1).await.reason, EndReason::Graceful));
}

#[tokio::test]
async fn a_failure_at_each_point_of_a_commit_loses_and_repeats_no_row() {
    for earlier_checkpoint in [false, true] {
        for point in [Point::Send, Point::BeforeCommit, Point::AfterCommit] {
            for tasks in [&[0][..], &[1], &[0, 1]] {
                let case = format!("{point:?} of {tasks:?}, checkpoint: {earlier_checkpoint}");
                let (query, sink) = (Query::new(), FakeSink::new());
                let second = MemorySource::new(SourceId(0), rows(&[]).schema());
                let source = Arc::new(TwoSplits([Arc::clone(&query.source), Arc::new(second)]));
                let mut expected = vec![3, 4, 5, 6];
                if earlier_checkpoint {
                    source.run_over(&query, &sink, [1, 2]).await.unwrap();
                    expected = vec![1, 2, 3, 4, 5, 6];
                }
                sink.fail(tasks, point);
                assert!(
                    source.run_over(&query, &sink, [3, 4]).await.is_err(),
                    "{case}"
                );
                // The next start fails at the same point, unless its task has nothing to write.
                let _ = source.available_now(&query, &sink).await;
                sink.fail(&[], point);
                source.run_over(&query, &sink, [5, 6]).await.expect(&case);
                assert_eq!(sink.rows(), expected, "{case}");
            }
        }
    }
}

#[tokio::test]
async fn epochs_without_a_checkpoint_pin_the_plan_the_output_and_the_topic() {
    let (query, sink) = (Query::new(), FakeSink::new());
    sink.fail(&[0, 1], Point::AfterCommit);
    run_over(&query, &sink, [1, 2]).await.unwrap_err();
    sink.fail(&[], Point::Send);
    let written = sink.rows();
    let names = query.names("generations/").await;

    let refused = async |sink: &FakeSink, plan: &[u8]| {
        let mut run = query.run(sink.shared(), StreamTrigger::AvailableNow);
        run.plan_identity = plan.to_vec();
        let end = run_query(run, &Checks, &Env::default(), |_| {}).await;
        end.unwrap_err().to_string()
    };
    let error = refused(&sink, b"other").await;
    assert!(error.contains("another plan, source or output"), "{error}");
    let mut other = sink.clone();
    other.output = "elsewhere";
    let error = refused(&other, b"plan").await;
    assert!(error.contains("another plan, source or output"), "{error}");
    let mut other = sink.clone();
    other.topic = "moved";
    let error = refused(&other, b"plan").await;
    assert!(error.contains("keeps its progress in topic"), "{error}");
    // Refused before a generation was taken, and nothing was written.
    assert_eq!(query.names("generations/").await, names);
    assert_eq!(sink.rows(), written);

    // After a checkpoint the plan may change.
    query.available_now(sink.shared()).await.unwrap();
    query.source.add(rows(&[3])).unwrap();
    let mut run = query.run(sink.shared(), StreamTrigger::AvailableNow);
    run.plan_identity = b"other".to_vec();
    run_query(run, &Checks, &Env::default(), |_| {})
        .await
        .unwrap();
    assert_eq!(sink.rows(), [1, 2, 3]);
}

#[tokio::test]
async fn a_start_from_a_named_checkpoint_is_refused() {
    let (query, sink) = (Query::new(), FakeSink::new());
    run_over(&query, &sink, [1, 2]).await.unwrap();
    let names = query.names("generations/").await;
    let mut run = query.run(sink.shared(), StreamTrigger::AvailableNow);
    run.start.claim.expected_checkpoint = Some(0);
    let end = run_query(run, &Checks, &Env::default(), |_| {}).await;
    let error = end.unwrap_err().to_string();
    assert!(error.contains("`at_least_once`"), "{error}");
    assert_eq!(query.names("generations/").await, names);
    assert_eq!(sink.rows(), [1, 2]);
}

#[tokio::test]
async fn a_replay_keeps_its_number_of_tasks() {
    for (first, next) in [(2, 5), (5, 2)] {
        let (query, sink) = (Query::new(), FakeSink::new());
        let run = async |parallelism: u32| {
            let mut run = query.run(sink.shared(), StreamTrigger::AvailableNow);
            run.parallelism = parallelism;
            let env = Env::default();
            let end = run_query(run, &Checks, &env, |_| {}).await;
            (end, env.warns.into_inner().unwrap())
        };
        for value in 1..=5 {
            query.source.add(rows(&[value])).unwrap();
        }
        sink.fail(&[0], Point::AfterCommit);
        run(first).await.0.unwrap_err();
        sink.fail(&[], Point::Send);
        let (end, warns) = run(next).await;
        end.unwrap();
        assert!(
            warns[0].contains(&format!("runs with {first} tasks")),
            "{warns:?}"
        );
        for value in 6..=10 {
            query.source.add(rows(&[value])).unwrap();
        }
        let (end, warns) = run(next).await;
        end.unwrap();
        assert!(warns.is_empty(), "{warns:?}");
        assert_eq!(
            sink.rows(),
            (1..=10).collect::<Vec<_>>(),
            "{first} -> {next}"
        );
    }
}

#[tokio::test]
async fn a_lost_progress_topic_is_refused_while_epochs_wait_for_a_checkpoint() {
    let (query, sink) = (Query::new(), FakeSink::new());
    run_over(&query, &sink, [1, 2]).await.unwrap();
    sink.fail(&[0, 1], Point::AfterCommit);
    run_over(&query, &sink, [3, 4]).await.unwrap_err();
    sink.fail(&[], Point::Send);
    let written = sink.rows();
    sink.cluster().marks.clear();
    let error = query.available_now(sink.shared()).await.unwrap_err();
    assert!(error.to_string().contains("is lost or older"), "{error}");
    assert_eq!(sink.rows(), written);
}

#[tokio::test]
async fn epochs_of_an_at_least_once_run_are_not_replayed_exactly_once() {
    let (query, sink) = (Query::new(), FakeSink::new());
    // A run of a sink without marks that ends before its first checkpoint.
    let calls: Arc<dyn StreamSink> = Arc::new(crate::sinks::foreach::ForeachBatchSink::new(
        sink_id(),
        Arc::new(|_, _: &[arrow_array::RecordBatch]| Err("failed".to_owned())),
    ));
    query.source.add(rows(&[1])).unwrap();
    query.available_now(calls).await.unwrap_err();
    let error = query.available_now(sink.shared()).await.unwrap_err();
    let error = error.to_string();
    assert!(error.contains("without exactly-once delivery"), "{error}");

    // Once such a run has made its checkpoint, the change is allowed.
    let tables = MemoryTables::new();
    let memory = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    query.available_now(Arc::new(memory)).await.unwrap();
    run_over(&query, &sink, [2, 3]).await.unwrap();
    assert_eq!(sink.rows(), [2, 3]);
}
