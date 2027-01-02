// SPDX-License-Identifier: Apache-2.0
//! The task loop: forwarding, the three times, backpressure through S1's channel, cancellation.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{
    AlignmentSpan, BarrierFrame, BarrierKind, LocalStreamChannel, StreamChannelConfig,
    StreamExchangeReader, StreamExchangeWriter, StreamFrame,
};
use krishiv_exec::physical::{PhysNode, StreamExchangePlan};
use krishiv_exec::{ExecConfig, OperatorId, QueryContext, QueryId, WorkloadClass};
use krishiv_memory::{Clock, MemoryConfig, MemoryError, MemoryPool, Reservation, TreePool};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{
    EdgeId, EpochContext, EpochId, SourceId, SourceOffset, SourceSplit, SplitId, TaskId,
    WatermarkView,
};

use crate::BarrierAck;
use crate::source::{ReadUnit, SplitEvent, SplitReader};

use super::*;

pub(super) fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
}

pub(super) fn batch(rows: i64) -> Batch {
    let col = Int64Array::from_iter_values(0..rows);
    Batch::new(RecordBatch::try_new(schema(), vec![Arc::new(col)]).unwrap())
}

/// `rows` values `start..start + rows`.
fn batch_from(start: i64, rows: i64) -> Batch {
    let col = Int64Array::from_iter_values(start..start + rows);
    Batch::new(RecordBatch::try_new(schema(), vec![Arc::new(col)]).unwrap())
}

/// The values of a `batch` column, in order.
pub(super) fn values(batch: &Batch) -> Vec<i64> {
    batch
        .data()
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec()
}

pub(super) fn query(pool: Arc<dyn MemoryPool>) -> Arc<QueryContext> {
    QueryContext::new(
        QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        pool,
    )
}

pub(super) fn pool(limit: usize) -> Arc<dyn MemoryPool> {
    TreePool::new(&MemoryConfig {
        limit: Some(limit),
        ..MemoryConfig::default()
    })
}

fn reservation(root: &Arc<dyn MemoryPool>, name: &str) -> Reservation {
    let q = root.child(name, None);
    let id = q.register("recv", None);
    Reservation::new(q, id)
}

/// A clock the test moves by hand.
#[derive(Debug)]
struct ManualClock {
    start: Instant,
    ns: AtomicU64,
}

impl ManualClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            start: Instant::now(),
            ns: AtomicU64::new(0),
        })
    }

    fn advance(&self, ns: u64) {
        self.ns.fetch_add(ns, Ordering::Relaxed);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Instant {
        self.start + Duration::from_nanos(self.ns.load(Ordering::Relaxed))
    }

    fn sleep_until(&self, _deadline: Instant) -> Result<BoxFuture<'static, ()>, MemoryError> {
        Ok(Box::pin(async {}))
    }
}

/// Frames from a list; each read moves the clock by `cost` ns.
struct ListInput {
    frames: VecDeque<StreamFrame>,
    clock: Option<(Arc<ManualClock>, u64)>,
}

impl ListInput {
    fn new(frames: impl IntoIterator<Item = StreamFrame>) -> Self {
        Self {
            frames: frames.into_iter().collect(),
            clock: None,
        }
    }
}

impl FrameInput for ListInput {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        if let Some((clock, cost)) = &self.clock {
            clock.advance(*cost);
        }
        let frame = self.frames.pop_front().map(|f| (0, f));
        Box::pin(async move { Ok(frame) })
    }
}

/// Keeps what it is sent; each send moves the clock by `cost` ns.
#[derive(Default)]
struct ListOutput {
    sent: Vec<StreamFrame>,
    clock: Option<(Arc<ManualClock>, u64)>,
    /// Logs `sent:<kind>` for each frame, after it is kept.
    log: Option<Log>,
}

impl FrameOutput for ListOutput {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        if let Some((clock, cost)) = &self.clock {
            clock.advance(*cost);
        }
        if let Some(log) = &self.log {
            log.push(format!(
                "sent:{}",
                kinds(std::slice::from_ref(&frame)).remove(0)
            ));
        }
        self.sent.push(frame);
        Box::pin(async { Ok(()) })
    }
}

/// Doubles every data frame; each accept moves the clock by `cost` ns.
struct Doubler {
    clock: Arc<ManualClock>,
    cost: u64,
    out: VecDeque<StreamFrame>,
}

impl Doubler {
    fn new(clock: Arc<ManualClock>, cost: u64) -> Self {
        Self {
            clock,
            cost,
            out: VecDeque::new(),
        }
    }
}

impl FrameStep for Doubler {
    fn accept<'a>(
        &'a mut self,
        _: usize,
        frame: StreamFrame,
        _: &'a StepInput<'a>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.clock.advance(self.cost);
        if let StreamFrame::Data(batch) = &frame {
            self.out.push_back(StreamFrame::Data(batch.clone()));
        }
        self.out.push_back(frame);
        Box::pin(async { Ok(()) })
    }

    fn next_output(&mut self) -> BoxFuture<'_, Result<Option<StreamFrame>, KrishivError>> {
        let next = self.out.pop_front();
        Box::pin(async move { Ok(next) })
    }

    fn take_ack(&mut self) -> Option<BarrierAck> {
        None
    }
}

fn kinds(frames: &[StreamFrame]) -> Vec<String> {
    frames
        .iter()
        .map(|f| match f {
            StreamFrame::Data(b) => format!("data{}", b.num_rows()),
            StreamFrame::Barrier(b) => format!("barrier{}", b.epoch.0),
            StreamFrame::Watermark(w) => format!("wm{}", w.event_time_us),
            StreamFrame::EpochStart(c) => format!("start{}", c.epoch.0),
            StreamFrame::End => "end".to_owned(),
        })
        .collect()
}

#[tokio::test]
async fn pass_through_forwards_in_order_and_stops_at_end() {
    let input = ListInput::new([
        StreamFrame::Data(batch(3)),
        StreamFrame::Data(batch(4)),
        StreamFrame::End,
        StreamFrame::Data(batch(9)),
    ]);
    let mut task = StreamTask::new(
        input,
        PassThrough::default(),
        ListOutput::default(),
        ManualClock::new(),
    );
    let times = task.run(&query(pool(1 << 20))).await.unwrap();
    let (input, _, output) = task.into_parts();
    assert_eq!(kinds(&output.sent), ["data3", "data4", "end"]);
    assert_eq!((times.rows_in, times.rows_out), (7, 7));
    assert!(times.bytes_in > 0 && times.bytes_in == times.bytes_out);
    // The frame after End was never read.
    assert_eq!(input.frames.len(), 1);
}

#[tokio::test]
async fn an_input_that_finishes_without_end_ends_the_task() {
    let mut task = StreamTask::new(
        ListInput::new([StreamFrame::Data(batch(2))]),
        PassThrough::default(),
        ListOutput::default(),
        ManualClock::new(),
    );
    let times = task.run(&query(pool(1 << 20))).await.unwrap();
    assert_eq!(times.rows_out, 2);
}

#[tokio::test]
async fn each_wait_is_timed_as_idle_busy_or_backpressured() {
    let clock = ManualClock::new();
    let mut input = ListInput::new([
        StreamFrame::Data(batch(1)),
        StreamFrame::Data(batch(1)),
        barrier(1),
        StreamFrame::End,
    ]);
    input.clock = Some((Arc::clone(&clock), 5));
    let output = ListOutput {
        sent: Vec::new(),
        clock: Some((Arc::clone(&clock), 7)),
        log: None,
    };
    let step = Doubler::new(Arc::clone(&clock), 100);
    let mut task = StreamTask::new(input, step, output, Arc::clone(&clock) as Arc<dyn Clock>);
    let meter = task.meter();
    let times = task.run(&query(pool(1 << 20))).await.unwrap();
    // Four reads, four steps (one on the barrier), six sends (two frames per data frame, the
    // barrier, End).
    assert_eq!(times.idle_ns, 4 * 5);
    assert_eq!(times.busy_ns, 4 * 100);
    assert_eq!(times.barrier_ns, 100);
    assert_eq!(times.backpressured_ns, 6 * 7);
    assert_eq!((times.rows_in, times.rows_out), (2, 4));
    assert_eq!(meter.read(), times);
}

#[tokio::test]
async fn an_operator_task_reports_its_busy_time_as_compute_time_once() {
    let clock = ManualClock::new();
    let mut input = ListInput::new([
        StreamFrame::Data(batch(1)),
        StreamFrame::Data(batch(2)),
        barrier(1),
        StreamFrame::End,
    ]);
    input.clock = Some((Arc::clone(&clock), 5));
    let output = ListOutput {
        sent: Vec::new(),
        clock: Some((Arc::clone(&clock), 7)),
        log: None,
    };
    let step = Doubler::new(Arc::clone(&clock), 100);
    let query = query(pool(1 << 20));
    let mut task = StreamTask::new(input, step, output, Arc::clone(&clock) as Arc<dyn Clock>)
        .for_operator(OperatorId(7));
    let times = task.run(&query).await.unwrap();
    let m = query.metrics().operators[&OperatorId(7)].metrics.clone();
    // Busy time only: idle (reads) and backpressured (sends) time are the task's.
    assert_eq!(m.compute_time, Duration::from_nanos(times.busy_ns));
    assert_eq!(m.compute_time, Duration::from_nanos(4 * 100));
    assert_eq!((m.rows_in, m.batches_in), (3, 2));
    assert_eq!((m.rows_out, m.batches_out), (6, 4));
    assert_eq!((m.drivers, m.max_driver_compute_time), (1, m.compute_time));
    // A second run (the input is finished) adds nothing: one task, one driver.
    task.run(&query).await.unwrap();
    let again = &query.metrics().operators[&OperatorId(7)].metrics;
    assert_eq!((again.drivers, again.compute_time), (1, m.compute_time));
    assert_eq!(again.rows_in, 3);
}

#[tokio::test]
async fn a_task_without_an_operator_reports_no_operator_metrics() {
    let query = query(pool(1 << 20));
    let mut task = StreamTask::new(
        ListInput::new([StreamFrame::Data(batch(2)), StreamFrame::End]),
        PassThrough::default(),
        ListOutput::default(),
        ManualClock::new(),
    );
    task.run(&query).await.unwrap();
    assert!(query.metrics().operators.is_empty());
}

/// Fails on rows; forwards control frames.
#[derive(Default)]
struct Failing {
    out: Option<StreamFrame>,
}

impl FrameStep for Failing {
    fn accept<'a>(
        &'a mut self,
        _: usize,
        frame: StreamFrame,
        _: &'a StepInput<'a>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        if matches!(frame, StreamFrame::Data(_)) {
            return Box::pin(async {
                Err(InternalError {
                    message: "step failed".to_owned(),
                }
                .into())
            });
        }
        self.out = Some(frame);
        Box::pin(async { Ok(()) })
    }

    fn next_output(&mut self) -> BoxFuture<'_, Result<Option<StreamFrame>, KrishivError>> {
        let next = self.out.take();
        Box::pin(async move { Ok(next) })
    }

    fn take_ack(&mut self) -> Option<BarrierAck> {
        None
    }
}

#[tokio::test]
async fn a_step_error_ends_the_task_and_sends_nothing_more() {
    let mut task = StreamTask::new(
        ListInput::new([StreamFrame::Data(batch(1)), StreamFrame::End]),
        Failing::default(),
        ListOutput::default(),
        ManualClock::new(),
    );
    let e = task.run(&query(pool(1 << 20))).await.unwrap_err();
    assert!(e.to_string().contains("step failed"), "{e}");
    assert!(task.into_parts().2.sent.is_empty());
}

#[tokio::test]
async fn an_operator_task_that_fails_still_reports_what_it_read() {
    let query = query(pool(1 << 20));
    let mut task = StreamTask::new(
        ListInput::new([StreamFrame::Data(batch(3)), StreamFrame::End]),
        Failing::default(),
        ListOutput::default(),
        ManualClock::new(),
    )
    .for_operator(OperatorId(2));
    task.run(&query).await.unwrap_err();
    let m = &query.metrics().operators[&OperatorId(2)].metrics;
    assert_eq!(
        (m.drivers, m.rows_in, m.batches_in, m.rows_out),
        (1, 3, 1, 0)
    );
}

const EDGE: EdgeId = EdgeId(3);

fn plan() -> StreamExchangePlan {
    StreamExchangePlan {
        edge: EDGE,
        input: Box::new(PhysNode::OneRow),
        keys: Vec::new(),
        schema: schema(),
    }
}

fn small() -> StreamChannelConfig {
    StreamChannelConfig {
        min_input_bytes: 1024,
        receiver_bytes: 4096,
        max_frame_bytes: 2048,
    }
}

/// A source task writing many frames into a stream exchange whose reader takes none: the task
/// stops reading its input once the receiver's credit is spent, the receiver holds no more than
/// its budget, and cancelling the query ends the stalled task and frees every byte.
#[tokio::test(start_paused = true)]
async fn a_receiver_that_reads_nothing_stops_the_task_and_cancel_frees_it() {
    let root = pool(1 << 20);
    let q = query(Arc::clone(&root));
    let channel = LocalStreamChannel::new(small());
    let reader =
        StreamExchangeReader::open(&channel, EDGE, 0, 0..1, reservation(&root, "r")).unwrap();
    let writer = StreamExchangeWriter::open(&channel, &plan(), 0, 1).unwrap();
    // The floor and the shared part, rounded up by the pool.
    let budget = root.reserved();
    assert!(budget >= 1024 + 4096, "{budget}");
    let frames: Vec<_> = (0..200).map(|_| StreamFrame::Data(batch(16))).collect();
    let mut task = StreamTask::new(
        ListInput::new(frames),
        PassThrough::default(),
        writer,
        Arc::new(krishiv_exec::TokioClock),
    );
    let meter = task.meter();
    // The query is cancelled while `run` waits inside a send (review: cancel the pending run,
    // never drop it).
    let (ran, ()) = tokio::join!(task.run(&q), async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let read = meter.read();
        assert!(read.rows_in > 0 && read.rows_in < 200 * 16, "{read:?}");
        assert!(
            read.held_bytes > 0,
            "the task waits inside a send: {read:?}"
        );
        // The frames buffered at the receiver fit in its budget: nothing more was reserved.
        assert_eq!(root.reserved(), budget);
        q.cancel();
    });
    let e = ran.unwrap_err();
    assert_eq!(
        e.error_class().name(),
        q.cancellation().error_class().name()
    );
    let again = task.run(&q).await.unwrap_err();
    assert!(
        again.to_string().contains("the task is finished"),
        "{again}"
    );
    drop(task);
    drop(reader);
    assert_eq!(root.reserved(), 0);
}

/// Three tasks in a line over two exchanges, the last one draining slowly: everything arrives in
/// order, and the middle task's backpressured time grows while the sink is slow.
#[tokio::test(start_paused = true)]
async fn rows_pass_a_chain_of_tasks_under_backpressure() {
    let root = pool(1 << 20);
    let q = query(Arc::clone(&root));
    let a = LocalStreamChannel::new(small());
    let b = LocalStreamChannel::new(small());
    let plan_b = StreamExchangePlan {
        edge: EdgeId(4),
        ..plan()
    };
    let mid_in = StreamExchangeReader::open(&a, EDGE, 0, 0..1, reservation(&root, "a")).unwrap();
    let mut sink_in =
        StreamExchangeReader::open(&b, EdgeId(4), 0, 0..1, reservation(&root, "b")).unwrap();
    let mut frames = vec![epoch_start(0)];
    frames.extend((0..50).map(|i| StreamFrame::Data(batch_from(i * 16, 16))));
    frames.push(StreamFrame::End);
    let clock: Arc<dyn Clock> = Arc::new(krishiv_exec::TokioClock);
    let mut source = StreamTask::new(
        ListInput::new(frames),
        PassThrough::default(),
        StreamExchangeWriter::open(&a, &plan(), 0, 1).unwrap(),
        Arc::clone(&clock),
    );
    let mut mid = StreamTask::new(
        mid_in,
        PassThrough::default(),
        StreamExchangeWriter::open(&b, &plan_b, 0, 1).unwrap(),
        clock,
    );
    let mid_meter = mid.meter();
    let sink = async {
        let mut seen = Vec::new();
        while let Some(frame) = sink_in.recv().await.unwrap() {
            if let StreamFrame::Data(batch) = frame {
                seen.extend(values(&batch));
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        seen
    };
    let (s, m, seen) = tokio::join!(source.run(&q), mid.run(&q), sink);
    assert_eq!(s.unwrap().rows_out, 50 * 16);
    assert_eq!(m.unwrap().rows_out, 50 * 16);
    // Every value once, in the order sent: no batch reordered, lost or repeated.
    assert_eq!(seen, (0..50 * 16).collect::<Vec<i64>>());
    assert!(mid_meter.read().backpressured_ns > 0);
}

// ---- Source input (review F2), cancel safety (F1), in-flight memory (F3) ----

/// A reader of `batch(1)` rows, `every` apart on tokio's clock, then `End` after `limit` rows;
/// `Idle` forever when `idle`. Cancel-safe: a row counts only once its sleep has finished.
struct TickReader {
    every: Duration,
    limit: u64,
    rows: Arc<AtomicU64>,
    polls: Arc<AtomicU64>,
    idle: bool,
}

impl TickReader {
    fn new(every: Duration, limit: u64) -> Self {
        Self {
            every,
            limit,
            rows: Arc::default(),
            polls: Arc::default(),
            idle: false,
        }
    }
}

impl SplitReader for TickReader {
    fn next(&mut self) -> BoxFuture<'_, krishiv_exec::Result<SplitEvent>> {
        self.polls.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            if self.idle {
                return Ok(SplitEvent::Idle);
            }
            if self.rows.load(Ordering::Relaxed) >= self.limit {
                return Ok(SplitEvent::End);
            }
            tokio::time::sleep(self.every).await;
            self.rows.fetch_add(1, Ordering::Relaxed);
            Ok(SplitEvent::Data(batch(1)))
        })
    }

    fn position(&self) -> SourceOffset {
        SourceOffset {
            version: 1,
            bytes: self.rows.load(Ordering::Relaxed).to_le_bytes().into(),
        }
    }
}

/// Control frames at fixed times (from the first read) on tokio's clock. Cancel-safe: the
/// deadlines are absolute and a frame is taken only once its time has come.
struct TimedControl {
    start: Option<tokio::time::Instant>,
    frames: VecDeque<(Duration, StreamFrame)>,
}

impl TimedControl {
    fn new(frames: impl IntoIterator<Item = (u64, StreamFrame)>) -> Self {
        Self {
            start: None,
            frames: frames
                .into_iter()
                .map(|(ms, f)| (Duration::from_millis(ms), f))
                .collect(),
        }
    }
}

impl FrameInput for TimedControl {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        let start = *self.start.get_or_insert_with(tokio::time::Instant::now);
        Box::pin(async move {
            let Some((at, _)) = self.frames.front() else {
                return futures::future::pending().await;
            };
            tokio::time::sleep_until(start + *at).await;
            Ok(self.frames.pop_front().map(|(_, f)| (0, f)))
        })
    }
}

/// `EpochStart(epoch)`: a reader refuses rows before it (S2 R4).
fn epoch_start(epoch: u64) -> StreamFrame {
    StreamFrame::EpochStart(Arc::new(EpochContext {
        epoch: EpochId(epoch),
        batch_timestamp_us: 0,
        watermark: WatermarkView::default(),
    }))
}

fn barrier(epoch: u64) -> StreamFrame {
    StreamFrame::Barrier(BarrierFrame {
        epoch: EpochId(epoch),
        kind: BarrierKind::EpochOnly,
    })
}

fn rows_at(offset: &SourceOffset) -> u64 {
    u64::from_le_bytes(offset.bytes.as_ref().try_into().unwrap())
}

/// A reader that always has rows does not starve a barrier request, and the reader's position
/// when the barrier comes out covers exactly the rows returned before it (the dropped read
/// lost none).
#[tokio::test(start_paused = true)]
async fn a_barrier_comes_through_a_busy_reader_with_an_exact_cut() {
    let reader = TickReader::new(Duration::from_millis(3), u64::MAX);
    let control = TimedControl::new([(10, barrier(1)), (20, StreamFrame::End)]);
    let clock: Arc<dyn Clock> = Arc::new(krishiv_exec::TokioClock);
    let mut input = SourceInput::new(reader, control, clock);
    let mut returned = 0u64;
    let mut cut = None;
    loop {
        match input.next().await.unwrap().unwrap().1 {
            StreamFrame::Data(b) => returned += b.num_rows() as u64,
            StreamFrame::Barrier(_) => {
                cut = Some(rows_at(&input.position()));
                assert_eq!(cut, Some(returned));
            }
            StreamFrame::End => break,
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(
        cut,
        Some(3),
        "rows at 3, 6 and 9 ms come before the 10 ms barrier"
    );
    assert_eq!(rows_at(&input.position()), returned);
    assert!(!input.reader_done());
}

/// An idle reader is asked again only after the backoff, the wait counts as idle time, and the
/// control input's frames still come through.
#[tokio::test(start_paused = true)]
async fn an_idle_source_backs_off_and_its_wait_is_idle_time() {
    let mut reader = TickReader::new(Duration::ZERO, 0);
    reader.idle = true;
    let polls = Arc::clone(&reader.polls);
    let control = TimedControl::new([(1_000, barrier(1)), (1_000, StreamFrame::End)]);
    let clock: Arc<dyn Clock> = Arc::new(krishiv_exec::TokioClock);
    let input = SourceInput::new(reader, control, Arc::clone(&clock));
    let mut task = StreamTask::new(input, PassThrough::default(), ListOutput::default(), clock);
    let times = task.run(&query(pool(1 << 20))).await.unwrap();
    let polls = polls.load(Ordering::Relaxed);
    let most = 1_000 / u64::try_from(DEFAULT_IDLE_BACKOFF.as_millis()).unwrap() + 2;
    assert!(polls > 1 && polls <= most, "{polls} polls, at most {most}");
    assert!(times.idle_ns >= 1_000_000_000, "{times:?}");
    assert_eq!(kinds(&task.into_parts().2.sent), ["barrier1", "end"]);
}

/// After the reader's unit ends, only control frames follow, and the task ends at their `End`.
#[tokio::test(start_paused = true)]
async fn a_finished_reader_leaves_the_control_input() {
    let reader = TickReader::new(Duration::from_millis(1), 2);
    let control = TimedControl::new([(50, barrier(1)), (60, StreamFrame::End)]);
    let clock: Arc<dyn Clock> = Arc::new(krishiv_exec::TokioClock);
    let input =
        SourceInput::new(reader, control, Arc::clone(&clock)).with_idle_backoff(Duration::ZERO);
    let mut task = StreamTask::new(input, PassThrough::default(), ListOutput::default(), clock);
    task.run(&query(pool(1 << 20))).await.unwrap();
    let (input, _, output) = task.into_parts();
    assert!(input.reader_done());
    assert_eq!(input.watermark_hint_us(), None);
    assert_eq!(kinds(&output.sent), ["data1", "data1", "barrier1", "end"]);
}

/// Cancelling a task in the middle of a sliced send (F1): the receiver gets the slices that went,
/// then fails because its sender is gone without `End`; it never sees the epoch's barrier. The
/// batch the task held was charged to its in-flight reservation (F3) and is freed with the task.
#[tokio::test(start_paused = true)]
async fn cancel_during_a_sliced_send_fails_the_receivers_epoch() {
    let root = pool(1 << 20);
    let q = query(Arc::clone(&root));
    let channel = LocalStreamChannel::new(small());
    let mut reader =
        StreamExchangeReader::open(&channel, EDGE, 0, 0..1, reservation(&root, "r")).unwrap();
    let writer = StreamExchangeWriter::open(&channel, &plan(), 0, 1).unwrap();
    let credit = root.reserved();
    let big = batch(4096);
    let big_bytes = big.data().get_array_memory_size();
    assert!(
        big_bytes > 4 * 4096,
        "{big_bytes}: the batch needs several slices"
    );
    let frames = [
        epoch_start(1),
        StreamFrame::Data(big),
        barrier(1),
        StreamFrame::End,
    ];
    let mut task = StreamTask::new(
        ListInput::new(frames),
        PassThrough::default(),
        writer,
        Arc::new(krishiv_exec::TokioClock),
    )
    .with_in_flight(reservation(&root, "task"));
    let meter = task.meter();
    let (ran, ()) = tokio::join!(task.run(&q), async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(
            root.reserved() >= credit + big_bytes,
            "the held batch is charged"
        );
        assert_eq!(
            usize::try_from(meter.read().held_bytes).unwrap(),
            big_bytes,
            "the task waits for credit mid-batch; nothing went whole"
        );
        q.cancel();
    });
    // The cancel ends the send in flight (`cancellable` wins over it).
    let e = ran.unwrap_err();
    assert_eq!(
        e.error_class().name(),
        q.cancellation().error_class().name()
    );
    drop(task);
    let mut rows = 0;
    let e = loop {
        match reader.recv().await {
            Ok(Some(StreamFrame::Data(b))) => rows += b.num_rows(),
            Ok(Some(StreamFrame::EpochStart(_))) => {}
            Ok(Some(other)) => panic!("only slices of the batch went: {other:?}"),
            Ok(None) => panic!("the input must not finish cleanly"),
            Err(e) => break e,
        }
    };
    assert!(rows > 0 && rows < 4096, "{rows}");
    assert!(e.to_string().contains("without End"), "{e}");
    drop(reader);
    assert_eq!(root.reserved(), 0);
}

/// A `run` dropped mid-send (here by a timeout, without a cancel) leaves part of a batch unsent:
/// the task refuses to run again, so the epoch's barrier never follows the partial batch.
#[tokio::test(start_paused = true)]
async fn a_task_whose_run_was_dropped_mid_send_refuses_to_run_again() {
    let root = pool(1 << 20);
    let q = query(Arc::clone(&root));
    let channel = LocalStreamChannel::new(small());
    let mut reader =
        StreamExchangeReader::open(&channel, EDGE, 0, 0..1, reservation(&root, "r")).unwrap();
    let writer = StreamExchangeWriter::open(&channel, &plan(), 0, 1).unwrap();
    let frames = [
        epoch_start(1),
        StreamFrame::Data(batch(4096)),
        barrier(1),
        StreamFrame::End,
    ];
    let mut task = StreamTask::new(
        ListInput::new(frames),
        PassThrough::default(),
        writer,
        Arc::new(krishiv_exec::TokioClock),
    );
    let dropped = tokio::time::timeout(Duration::from_secs(5), task.run(&q)).await;
    assert!(dropped.is_err(), "the task waits for credit mid-batch");
    // Not cancelled: the second run would read the barrier and send it after the partial batch.
    let again = task.run(&q).await.unwrap_err();
    assert_eq!(again.error_class().name(), "INTERNAL_ERROR", "{again}");
    assert!(
        again.to_string().contains("the task is finished"),
        "{again}"
    );
    drop(task);
    let e = loop {
        match reader.recv().await {
            Ok(Some(StreamFrame::Data(_) | StreamFrame::EpochStart(_))) => {}
            Ok(Some(other)) => panic!("no barrier after a partial batch: {other:?}"),
            Ok(None) => panic!("the input must not finish cleanly"),
            Err(e) => break e,
        }
    };
    assert!(e.to_string().contains("without End"), "{e}");
}

fn text_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]))
}

/// Design test (d): a 1 MiB row through the default 256 KiB floor takes the oversized path, and
/// the epoch completes (no deadlock between the task's send and the receiver's credit).
#[tokio::test(start_paused = true)]
async fn a_row_larger_than_the_floor_goes_through_a_task_as_oversized() {
    let root = pool(64 << 20);
    let q = query(Arc::clone(&root));
    let channel = LocalStreamChannel::new(StreamChannelConfig::default());
    let mut reader =
        StreamExchangeReader::open(&channel, EDGE, 0, 0..1, reservation(&root, "r")).unwrap();
    let plan = StreamExchangePlan {
        schema: text_schema(),
        ..plan()
    };
    let writer = StreamExchangeWriter::open(&channel, &plan, 0, 1).unwrap();
    let row = "x".repeat(1 << 20);
    let big = Batch::new(
        RecordBatch::try_new(
            text_schema(),
            vec![Arc::new(arrow_array::StringArray::from(vec![row.as_str()]))],
        )
        .unwrap(),
    );
    let frames = [
        epoch_start(1),
        StreamFrame::Data(big.clone()),
        StreamFrame::Data(big),
        barrier(1),
        StreamFrame::End,
    ];
    let mut task = StreamTask::new(
        ListInput::new(frames),
        PassThrough::default(),
        writer,
        Arc::new(krishiv_exec::TokioClock),
    );
    let read = async {
        let mut got = Vec::new();
        while let Some(f) = reader.recv().await.unwrap() {
            got.push(f);
        }
        got
    };
    let (ran, got) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(task.run(&q), read)
    })
    .await
    .expect("no deadlock");
    ran.unwrap();
    assert_eq!(kinds(&got), ["start1", "data1", "data1", "barrier1", "end"]);
}

// ---- The S2 §2 seam: stepped emits, acks, the ended ack, cancel ----

fn ack(epoch: u64, source_positions: SourcePositions) -> BarrierAck {
    BarrierAck {
        epoch: EpochId(epoch),
        generation: 0,
        task: TaskId {
            fragment: 0,
            partition: 0,
        },
        source_positions,
        event_time: Vec::new(),
        watermarks: Vec::new(),
        split_watermarks: Vec::new(),
        ended_splits: Vec::new(),
        new_splits: Vec::new(),
        state: Vec::new(),
        prepared: Vec::new(),
        rows_in: 0,
        rows_out: 0,
        late_rows: Vec::new(),
        key_load: Vec::new(),
        future_rows: Vec::new(),
        bad_records: 0,
        source_gaps: Vec::new(),
        source_requests: Vec::new(),
    }
}

/// One ordered record of what a task's step built, its output sent and its ack sink took.
#[derive(Default, Clone)]
struct Log(Arc<std::sync::Mutex<Vec<String>>>);

impl Log {
    fn push(&self, event: String) {
        self.0.lock().unwrap().push(event);
    }

    fn events(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

/// Keeps the acks it is handed, and logs each as `ack<epoch>:<kind>`.
#[derive(Default, Clone)]
struct Acks(Arc<std::sync::Mutex<Vec<(BarrierAck, AckKind)>>>, Log);

impl Acks {
    fn taken(&self) -> Vec<(BarrierAck, AckKind)> {
        self.0.lock().unwrap().clone()
    }
}

impl AckSink for Acks {
    fn ack(&self, ack: BarrierAck, kind: AckKind) -> BoxFuture<'_, Result<(), KrishivError>> {
        self.1.push(format!("ack{}:{kind:?}", ack.epoch.0));
        self.0.lock().unwrap().push((ack, kind));
        Box::pin(async { Ok(()) })
    }
}

/// Logs each frame it is sent as `sent:<kind>` (with the pool's reservation when it holds a
/// pool) and drops it: nothing outside the task holds a batch.
struct LoggedOutput {
    log: Log,
    pool: Option<Arc<dyn MemoryPool>>,
}

impl FrameOutput for LoggedOutput {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        let kind = kinds(std::slice::from_ref(&frame)).remove(0);
        let event = match &self.pool {
            Some(pool) => format!("sent:{kind}@{}", pool.reserved()),
            None => format!("sent:{kind}"),
        };
        self.log.push(event);
        Box::pin(async { Ok(()) })
    }
}

/// Forwards every frame and acks every `Barrier` with the positions it was handed, and `End`
/// with the epoch it was in (the S2 barrier step's shape). At `End` it first emits `emit`
/// batches of `rows`, one per `next_output`, as a window close would.
#[derive(Default)]
struct Acking {
    out: VecDeque<StreamFrame>,
    emit: usize,
    rows: i64,
    epoch: u64,
    ack: Option<BarrierAck>,
    ack_at_end: bool,
    ending: bool,
    /// Logs `built` each time an emit batch is built.
    log: Option<Log>,
}

impl FrameStep for Acking {
    fn accept<'a>(
        &'a mut self,
        _: usize,
        frame: StreamFrame,
        at: &'a StepInput<'a>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        match &frame {
            StreamFrame::Barrier(b) => {
                self.epoch = b.epoch.0;
                self.ack = Some(ack(b.epoch.0, at.source_positions.to_vec()));
            }
            StreamFrame::End => {
                self.ending = self.ack_at_end;
                if self.ack_at_end {
                    self.ack = Some(ack(self.epoch + 1, Vec::new()));
                }
            }
            _ => {}
        }
        if !matches!(frame, StreamFrame::End) {
            self.out.push_back(frame);
        }
        Box::pin(async { Ok(()) })
    }

    fn next_output(&mut self) -> BoxFuture<'_, Result<Option<StreamFrame>, KrishivError>> {
        let next = if let Some(f) = self.out.pop_front() {
            Some(f)
        } else if self.emit > 0 && self.ending {
            // Built only when asked for: the step never holds more than one.
            self.emit -= 1;
            if let Some(log) = &self.log {
                log.push("built".to_owned());
            }
            Some(StreamFrame::Data(batch(self.rows)))
        } else if self.ending {
            self.ending = false;
            Some(StreamFrame::End)
        } else {
            None
        };
        Box::pin(async move { Ok(next) })
    }

    fn take_ack(&mut self) -> Option<BarrierAck> {
        self.ack.take()
    }
}

/// An emit whose outputs together are far larger than the task's memory limit runs within it:
/// one output is in flight at a time, charged until it is sent (S2 §2, review r2 F1).
#[tokio::test]
async fn a_stepped_emit_larger_than_the_memory_limit_runs_within_it() {
    let one = batch(1024).data().get_array_memory_size();
    let root = pool(one * 3);
    let q = query(Arc::clone(&root));
    let log = Log::default();
    let step = Acking {
        emit: 64,
        rows: 1024,
        ack_at_end: true,
        log: Some(log.clone()),
        ..Acking::default()
    };
    let acks = Acks(Arc::default(), log.clone());
    let output = LoggedOutput {
        log: log.clone(),
        pool: Some(Arc::clone(&root)),
    };
    let mut task = StreamTask::new(
        ListInput::new([barrier(1), StreamFrame::End]),
        step,
        output,
        Arc::new(krishiv_exec::TokioClock),
    )
    .with_in_flight(reservation(&root, "task"))
    .with_acks(Box::new(acks));
    let times = task.run(&q).await.unwrap();
    assert_eq!(
        times.rows_out,
        64 * 1024,
        "64 outputs of {one} bytes under a limit of 3"
    );
    // Each batch is built only after the one before it went, and is charged alone while it is
    // sent (the pool holds one batch's charge, rounded to its grant, never two); the barrier's
    // ack follows the barrier, and the ended ack `End`.
    let charged = times.bytes_out / 64;
    let events = log.events();
    let held: Vec<u64> = events
        .iter()
        .filter_map(|e| e.strip_prefix("sent:data1024@"))
        .map(|n| n.parse().unwrap())
        .collect();
    assert_eq!(held.len(), 64);
    assert!(
        held.iter().all(|h| *h >= charged && *h < 2 * charged),
        "one batch of {charged} bytes charged per send: {held:?}"
    );
    let mut want = vec!["sent:barrier1@0".to_owned(), "ack1:Barrier".to_owned()];
    for _ in 0..64 {
        want.extend(["built".to_owned(), "sent:data".to_owned()]);
    }
    want.extend(["sent:end@0".to_owned(), "ack2:Ended".to_owned()]);
    let shape: Vec<String> = events
        .iter()
        .map(|e| match e.strip_prefix("sent:data1024@") {
            Some(_) => "sent:data".to_owned(),
            None => e.clone(),
        })
        .collect();
    assert_eq!(shape, want);
    assert_eq!(root.reserved(), 0);
}

/// A source task's barrier ack holds the reader's position at the barrier: exactly the rows
/// sent before it, all of which went out before the ack did.
#[tokio::test(start_paused = true)]
async fn a_barrier_ack_holds_the_source_positions_at_its_cut() {
    let reader = TickReader::new(Duration::from_millis(3), u64::MAX);
    let control = TimedControl::new([(10, barrier(1)), (20, StreamFrame::End)]);
    let clock: Arc<dyn Clock> = Arc::new(krishiv_exec::TokioClock);
    let split = SourceSplit {
        source: SourceId(4),
        split: SplitId("p0".into()),
    };
    let unit = ReadUnit {
        split: split.split.clone(),
        index: 0,
        version: 1,
        descriptor: Arc::from(&b"p0"[..]),
    };
    let input = SourceInput::new(reader, control, Arc::clone(&clock))
        .with_unit(split.clone(), unit.clone());
    let log = Log::default();
    let acks = Acks(Arc::default(), log.clone());
    let output = ListOutput {
        log: Some(log.clone()),
        ..ListOutput::default()
    };
    let mut task = StreamTask::new(
        input,
        Acking {
            ack_at_end: true,
            ..Acking::default()
        },
        output,
        clock,
    )
    .with_acks(Box::new(acks.clone()));
    task.run(&query(pool(1 << 20))).await.unwrap();
    // Each ack is handed over right after its frame went: `Barrier(1)` then its ack, `End` then
    // the ended ack, last.
    let events = log.events();
    let at = |e: &str| events.iter().position(|x| x == e).unwrap();
    assert_eq!(at("ack1:Barrier"), at("sent:barrier1") + 1, "{events:?}");
    assert_eq!(
        &events[events.len() - 2..],
        ["sent:end", "ack2:Ended"],
        "{events:?}"
    );
    let sent = task.into_parts().2.sent;
    let before: usize = sent
        .iter()
        .take_while(|f| !matches!(f, StreamFrame::Barrier(_)))
        .map(|f| match f {
            StreamFrame::Data(b) => b.num_rows(),
            _ => 0,
        })
        .sum();
    let taken = acks.taken();
    assert_eq!(taken.len(), 2, "{taken:?}");
    let (barrier_ack, kind) = &taken[0];
    assert_eq!(*kind, AckKind::Barrier);
    assert_eq!(barrier_ack.source_positions.len(), 1);
    let (s, u, at) = &barrier_ack.source_positions[0];
    assert_eq!((s, u), (&split, &unit));
    assert_eq!(rows_at(at), before as u64);
    assert_eq!(
        before, 3,
        "rows at 3, 6 and 9 ms come before the 10 ms barrier"
    );
    let (ended, kind) = &taken[1];
    assert_eq!((ended.epoch.0, *kind), (2, AckKind::Ended));
    assert!(
        ended.source_positions.is_empty(),
        "only a barrier carries positions"
    );
}

/// R15: the ended task's last ack is taken after `End` went out and is handed over as `Ended`;
/// a stateless step (no ack) at a barrier hands nothing over.
#[tokio::test]
async fn an_ack_at_end_is_delivered_as_ended() {
    let log = Log::default();
    let acks = Acks(Arc::default(), log.clone());
    let mut task = StreamTask::new(
        ListInput::new([StreamFrame::Data(batch(2)), StreamFrame::End]),
        Acking {
            ack_at_end: true,
            epoch: 6,
            ..Acking::default()
        },
        LoggedOutput {
            log: log.clone(),
            pool: None,
        },
        ManualClock::new(),
    )
    .with_acks(Box::new(acks.clone()));
    task.run(&query(pool(1 << 20))).await.unwrap();
    let taken: Vec<_> = acks.taken().iter().map(|(a, k)| (a.epoch.0, *k)).collect();
    assert_eq!(taken, [(7, AckKind::Ended)]);
    assert_eq!(log.events(), ["sent:data2", "sent:end", "ack7:Ended"]);

    let quiet = Acks::default();
    let mut task = StreamTask::new(
        ListInput::new([barrier(1), StreamFrame::End]),
        PassThrough::default(),
        ListOutput::default(),
        ManualClock::new(),
    )
    .with_acks(Box::new(quiet.clone()));
    task.run(&query(pool(1 << 20))).await.unwrap();
    assert!(quiet.taken().is_empty());
}

/// A step that returns an ack in a task without an ack sink fails the task: the ack would be
/// lost, and with it the epoch's positions.
#[tokio::test]
async fn an_ack_without_a_sink_is_an_internal_error() {
    let mut task = StreamTask::new(
        ListInput::new([barrier(3), StreamFrame::End]),
        Acking::default(),
        ListOutput::default(),
        ManualClock::new(),
    );
    let e = task.run(&query(pool(1 << 20))).await.unwrap_err();
    assert_eq!(e.error_class().name(), "INTERNAL_ERROR", "{e}");
    assert!(e.to_string().contains("epoch 3 (Barrier)"), "{e}");
    assert!(e.to_string().contains("no ack sink"), "{e}");
}

/// Counts how often `next_output` started, finished and was dropped unfinished; each output
/// takes `slow` on tokio's clock, and the second one never finishes when `stall`.
#[derive(Default)]
struct Slow {
    pending: Option<StreamFrame>,
    calls: u32,
    stall: bool,
    started: Arc<AtomicU64>,
    finished: Arc<AtomicU64>,
    dropped: Arc<AtomicU64>,
}

/// Adds one to its counter when dropped before `done` was set.
struct DropGuard(Arc<AtomicU64>, bool);

impl Drop for DropGuard {
    fn drop(&mut self) {
        if !self.1 {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl FrameStep for Slow {
    fn accept<'a>(
        &'a mut self,
        _: usize,
        frame: StreamFrame,
        _: &'a StepInput<'a>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.pending = Some(frame);
        Box::pin(async { Ok(()) })
    }

    fn next_output(&mut self) -> BoxFuture<'_, Result<Option<StreamFrame>, KrishivError>> {
        self.started.fetch_add(1, Ordering::Relaxed);
        self.calls += 1;
        let stall = self.stall && self.calls == 2;
        Box::pin(async move {
            let mut guard = DropGuard(Arc::clone(&self.dropped), false);
            tokio::time::sleep(Duration::from_millis(5)).await;
            if stall {
                futures::future::pending::<()>().await;
            }
            guard.1 = true;
            self.finished.fetch_add(1, Ordering::Relaxed);
            Ok(self.pending.take())
        })
    }

    fn take_ack(&mut self) -> Option<BarrierAck> {
        None
    }
}

/// A step's future is dropped only when the task is cancelled: a slow `next_output` runs to its
/// end every time, and a cancel during one drops it and fails the task.
#[tokio::test(start_paused = true)]
async fn a_cancel_during_next_output_drops_it_and_nothing_else_does() {
    let step = Slow::default();
    let (started, finished, dropped) = (
        Arc::clone(&step.started),
        Arc::clone(&step.finished),
        Arc::clone(&step.dropped),
    );
    let mut task = StreamTask::new(
        ListInput::new([StreamFrame::Data(batch(1)), barrier(1), StreamFrame::End]),
        step,
        ListOutput::default(),
        Arc::new(krishiv_exec::TokioClock),
    );
    task.run(&query(pool(1 << 20))).await.unwrap();
    let calls = started.load(Ordering::Relaxed);
    assert_eq!(calls, 6, "two calls a frame: the output, then None");
    assert_eq!(finished.load(Ordering::Relaxed), calls);
    assert_eq!(dropped.load(Ordering::Relaxed), 0);

    let step = Slow {
        stall: true,
        ..Slow::default()
    };
    let dropped = Arc::clone(&step.dropped);
    let q = query(pool(1 << 20));
    let mut task = StreamTask::new(
        ListInput::new([StreamFrame::Data(batch(1)), StreamFrame::End]),
        step,
        ListOutput::default(),
        Arc::new(krishiv_exec::TokioClock),
    );
    let (ran, ()) = tokio::join!(task.run(&q), async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(
            dropped.load(Ordering::Relaxed),
            0,
            "still waiting in the step"
        );
        q.cancel();
    });
    let e = ran.unwrap_err();
    assert_eq!(
        e.error_class().name(),
        q.cancellation().error_class().name()
    );
    assert_eq!(dropped.load(Ordering::Relaxed), 1);
    let again = task.run(&q).await.unwrap_err();
    assert!(
        again.to_string().contains("the task is finished"),
        "{again}"
    );
    assert_eq!(
        task.into_parts().2.sent.len(),
        1,
        "only the first output went"
    );
}

/// A step that forwards its frames, and after them emits `extra`; at a barrier it keeps an ack of
/// `ack_skew` epochs after the barrier's.
#[derive(Default)]
struct Misstep {
    out: VecDeque<StreamFrame>,
    extra: Vec<StreamFrame>,
    ack_skew: u64,
    ack: Option<BarrierAck>,
}

impl FrameStep for Misstep {
    fn accept<'a>(
        &'a mut self,
        _: usize,
        frame: StreamFrame,
        _: &'a StepInput<'a>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        if let StreamFrame::Barrier(b) = &frame {
            self.ack = Some(ack(b.epoch.0 + self.ack_skew, Vec::new()));
        }
        let end = matches!(frame, StreamFrame::End);
        self.out.push_back(frame);
        if end {
            self.out.extend(self.extra.drain(..));
        }
        Box::pin(async { Ok(()) })
    }

    fn next_output(&mut self) -> BoxFuture<'_, Result<Option<StreamFrame>, KrishivError>> {
        let next = self.out.pop_front();
        Box::pin(async move { Ok(next) })
    }

    fn take_ack(&mut self) -> Option<BarrierAck> {
        self.ack.take()
    }
}

/// An ack after `Barrier(e)` that is not epoch `e`'s fails the task before it reaches the sink:
/// it would carry another epoch's positions under this barrier.
#[tokio::test]
async fn an_ack_of_another_epoch_than_its_barrier_is_an_internal_error() {
    let acks = Acks::default();
    let mut task = StreamTask::new(
        ListInput::new([barrier(4), StreamFrame::End]),
        Misstep {
            ack_skew: 1,
            ..Misstep::default()
        },
        ListOutput::default(),
        ManualClock::new(),
    )
    .with_acks(Box::new(acks.clone()));
    let e = task.run(&query(pool(1 << 20))).await.unwrap_err();
    assert_eq!(e.error_class().name(), "INTERNAL_ERROR", "{e}");
    assert!(
        e.to_string().contains("ack of epoch 5 after Barrier(4)"),
        "{e}"
    );
    assert!(acks.taken().is_empty());
}

/// An output after a sent `End` fails the task and is not sent: the task has ended, and a second
/// `End` would hand over a second `Ended` ack.
#[tokio::test]
async fn an_output_after_end_is_an_internal_error() {
    for extra in [StreamFrame::End, StreamFrame::Data(batch(1))] {
        let mut task = StreamTask::new(
            ListInput::new([StreamFrame::End]),
            Misstep {
                extra: vec![extra],
                ..Misstep::default()
            },
            ListOutput::default(),
            ManualClock::new(),
        );
        let e = task.run(&query(pool(1 << 20))).await.unwrap_err();
        assert_eq!(e.error_class().name(), "INTERNAL_ERROR", "{e}");
        assert!(e.to_string().contains("after its End went out"), "{e}");
        let sent = task.into_parts().2.sent;
        assert_eq!(kinds(&sent), kinds(&[StreamFrame::End]));
    }
}

/// A `run` future dropped (not cancelled, no error) while the step's `next_output` is pending
/// leaves the task poisoned: the frame was accepted and not drained, so a later `run` refuses.
#[tokio::test(start_paused = true)]
async fn a_run_dropped_inside_the_step_refuses_to_run_again() {
    let step = Slow {
        stall: true,
        ..Slow::default()
    };
    let dropped = Arc::clone(&step.dropped);
    let q = query(pool(1 << 20));
    let mut task = StreamTask::new(
        ListInput::new([StreamFrame::Data(batch(1)), StreamFrame::End]),
        step,
        ListOutput::default(),
        Arc::new(krishiv_exec::TokioClock),
    );
    let timed_out = tokio::time::timeout(Duration::from_secs(1), task.run(&q)).await;
    assert!(timed_out.is_err(), "the step stalls");
    assert_eq!(dropped.load(Ordering::Relaxed), 1, "dropped in next_output");
    let again = task.run(&q).await.unwrap_err();
    assert_eq!(again.error_class().name(), "INTERNAL_ERROR", "{again}");
    assert!(
        again.to_string().contains("the task is finished"),
        "{again}"
    );
}

// ---- Review of 05b96b6f6 (CodeRabbit): finished runs, dropped sends, timing, source reads ----

/// A `run` after one that sent `End` reads and sends nothing more and returns the same totals.
#[tokio::test]
async fn a_run_after_end_reads_and_sends_nothing() {
    let mut task = StreamTask::new(
        ListInput::new([
            StreamFrame::Data(batch(3)),
            StreamFrame::End,
            StreamFrame::Data(batch(9)),
        ]),
        PassThrough::default(),
        ListOutput::default(),
        ManualClock::new(),
    );
    let q = query(pool(1 << 20));
    let first = task.run(&q).await.unwrap();
    let again = task.run(&q).await.unwrap();
    assert_eq!(again, first);
    let (input, _, output) = task.into_parts();
    assert_eq!(kinds(&output.sent), ["data3", "end"]);
    assert_eq!(input.frames.len(), 1, "the frame after End is never read");
}

/// An output that never takes its frame.
struct StuckOutput;

impl FrameOutput for StuckOutput {
    fn send(&mut self, _: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(futures::future::pending())
    }
}

/// A `run` future dropped while a charged output waits to be sent gives the charge back and
/// zeroes the held-bytes gauge; the task is poisoned, not leaking.
#[tokio::test(start_paused = true)]
async fn a_run_dropped_during_a_charged_send_gives_the_charge_back() {
    let root = pool(1 << 20);
    let q = query(Arc::clone(&root));
    let mut task = StreamTask::new(
        ListInput::new([StreamFrame::Data(batch(1024)), StreamFrame::End]),
        PassThrough::default(),
        StuckOutput,
        Arc::new(krishiv_exec::TokioClock),
    )
    .with_in_flight(reservation(&root, "task"));
    let meter = task.meter();
    let timed_out = tokio::time::timeout(Duration::from_secs(1), async {
        let mut run = std::pin::pin!(task.run(&q));
        let waiting =
            futures::future::poll_fn(|cx| std::task::Poll::Ready(run.as_mut().poll(cx))).await;
        assert!(waiting.is_pending());
        assert!(meter.read().held_bytes > 0, "the send holds its batch");
        assert!(root.reserved() > 0, "and its charge");
        run.await
    })
    .await;
    assert!(timed_out.is_err(), "the send never finishes");
    assert_eq!(meter.read().held_bytes, 0);
    assert_eq!(root.reserved(), 0);
    let e = task.run(&q).await.unwrap_err();
    assert!(e.to_string().contains("the task is finished"), "{e}");
}

/// An input that waits `cost` ns on the clock, then fails.
struct FailingInput(Arc<ManualClock>, u64);

impl FrameInput for FailingInput {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        self.0.advance(self.1);
        Box::pin(async {
            Err(InternalError {
                message: "input broke".into(),
            }
            .into())
        })
    }
}

/// The wait for an input that then fails still counts as idle time.
#[tokio::test]
async fn a_failed_read_still_counts_its_wait_as_idle() {
    let clock = ManualClock::new();
    let mut task = StreamTask::new(
        FailingInput(Arc::clone(&clock), 5),
        PassThrough::default(),
        ListOutput::default(),
        Arc::clone(&clock) as Arc<dyn Clock>,
    );
    let meter = task.meter();
    let e = task.run(&query(pool(1 << 20))).await.unwrap_err();
    assert!(e.to_string().contains("input broke"), "{e}");
    assert_eq!(meter.read().idle_ns, 5);
}

/// A reader that always has a watermark hint ready.
struct HintReader(Arc<AtomicU64>);

impl SplitReader for HintReader {
    fn next(&mut self) -> BoxFuture<'_, krishiv_exec::Result<SplitEvent>> {
        let n = self.0.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move { Ok(SplitEvent::Watermark(i64::try_from(n).unwrap())) })
    }

    fn position(&self) -> SourceOffset {
        SourceOffset {
            version: 1,
            bytes: 0u64.to_le_bytes().into(),
        }
    }
}

/// A reader that always has a watermark hint ready still lets the executor run others and the
/// query's cancellation through: the read yields after a bounded run of hints, keeping the latest.
#[tokio::test(flavor = "current_thread")]
async fn a_source_flooded_with_watermark_hints_still_yields() {
    let reads = Arc::new(AtomicU64::new(0));
    let clock: Arc<dyn Clock> = Arc::new(krishiv_exec::TokioClock);
    let input = SourceInput::new(
        HintReader(Arc::clone(&reads)),
        TimedControl::new([]),
        Arc::clone(&clock),
    );
    let mut task = StreamTask::new(input, PassThrough::default(), ListOutput::default(), clock);
    let q = query(pool(1 << 20));
    // `join!` polls the run first; the cancel runs only once the run has yielded.
    let (ran, ()) = tokio::join!(task.run(&q), async { q.cancel() });
    let e = ran.unwrap_err();
    assert_eq!(
        e.error_class().name(),
        q.cancellation().error_class().name()
    );
    let reads = reads.load(Ordering::Relaxed);
    assert!(reads >= 64, "{reads} reads");
    let (input, _, output) = task.into_parts();
    assert_eq!(
        input.watermark_hint_us(),
        Some(i64::try_from(reads).unwrap() - 1)
    );
    assert!(output.sent.is_empty());
}

/// An idle back-off past the clock's range is an `INTERNAL_ERROR`, not a panic.
#[tokio::test]
async fn an_unrepresentable_idle_backoff_is_an_error() {
    let mut reader = TickReader::new(Duration::ZERO, 0);
    reader.idle = true;
    let clock: Arc<dyn Clock> = Arc::new(krishiv_exec::TokioClock);
    let input = SourceInput::new(reader, TimedControl::new([]), Arc::clone(&clock))
        .with_idle_backoff(Duration::MAX);
    let mut task = StreamTask::new(input, PassThrough::default(), ListOutput::default(), clock);
    let e = task.run(&query(pool(1 << 20))).await.unwrap_err();
    assert_eq!(e.error_class().name(), "INTERNAL_ERROR");
    assert!(e.to_string().contains("past the clock's range"), "{e}");
}

/// An input whose every barrier took `wait` to align.
struct AligningInput {
    inner: ListInput,
    wait: Duration,
    clock: Option<Arc<dyn Clock>>,
}

impl FrameInput for AligningInput {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        self.inner.next()
    }

    fn set_clock(&mut self, clock: &Arc<dyn Clock>) {
        self.clock = Some(Arc::clone(clock));
    }

    fn take_alignment(&mut self) -> Option<AlignmentSpan> {
        let start = self.clock.as_ref()?.now();
        Some(AlignmentSpan {
            start,
            end: start + self.wait,
        })
    }
}

/// The task's meter adds up the alignment of each barrier; an input that aligns nothing adds none.
#[tokio::test]
async fn the_alignment_of_each_barrier_is_metered() {
    let frames = || {
        ListInput::new([
            barrier(1),
            StreamFrame::Data(batch(1)),
            barrier(2),
            StreamFrame::End,
        ])
    };
    let aligning = AligningInput {
        inner: frames(),
        wait: Duration::from_nanos(30),
        clock: None,
    };
    let mut task = StreamTask::new(
        aligning,
        PassThrough::default(),
        ListOutput::default(),
        ManualClock::new(),
    );
    let times = task.run(&query(pool(1 << 20))).await.unwrap();
    assert_eq!(times.align_ns, 2 * 30);

    let mut task = StreamTask::new(
        frames(),
        PassThrough::default(),
        ListOutput::default(),
        ManualClock::new(),
    );
    let times = task.run(&query(pool(1 << 20))).await.unwrap();
    assert_eq!(times.align_ns, 0);
}
