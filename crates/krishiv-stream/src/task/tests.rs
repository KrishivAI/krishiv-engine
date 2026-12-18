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
    BarrierFrame, BarrierKind, LocalStreamChannel, StreamChannelConfig, StreamExchangeReader,
    StreamExchangeWriter, StreamFrame,
};
use krishiv_exec::physical::{PhysNode, StreamExchangePlan};
use krishiv_exec::{ExecConfig, OperatorId, QueryContext, QueryId, WorkloadClass};
use krishiv_memory::{Clock, MemoryConfig, MemoryError, MemoryPool, Reservation, TreePool};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EdgeId, EpochId, SourceOffset};

use crate::source::{SplitEvent, SplitReader};

use super::*;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
}

fn batch(rows: i64) -> Batch {
    let col = Int64Array::from_iter_values(0..rows);
    Batch::new(RecordBatch::try_new(schema(), vec![Arc::new(col)]).unwrap())
}

fn query(pool: Arc<dyn MemoryPool>) -> Arc<QueryContext> {
    QueryContext::new(
        QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        pool,
    )
}

fn pool(limit: usize) -> Arc<dyn MemoryPool> {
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
    fn next(&mut self) -> BoxFuture<'_, Result<Option<StreamFrame>, KrishivError>> {
        if let Some((clock, cost)) = &self.clock {
            clock.advance(*cost);
        }
        let frame = self.frames.pop_front();
        Box::pin(async move { Ok(frame) })
    }
}

/// Keeps what it is sent; each send moves the clock by `cost` ns.
#[derive(Default)]
struct ListOutput {
    sent: Vec<StreamFrame>,
    clock: Option<(Arc<ManualClock>, u64)>,
}

impl FrameOutput for ListOutput {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        if let Some((clock, cost)) = &self.clock {
            clock.advance(*cost);
        }
        self.sent.push(frame);
        Box::pin(async { Ok(()) })
    }
}

/// Doubles every data frame; each call moves the clock by `cost` ns.
struct Doubler {
    clock: Arc<ManualClock>,
    cost: u64,
}

impl FrameStep for Doubler {
    fn on_data(&mut self, batch: Batch, out: &mut Vec<StreamFrame>) -> Result<(), KrishivError> {
        self.clock.advance(self.cost);
        out.push(StreamFrame::Data(batch.clone()));
        out.push(StreamFrame::Data(batch));
        Ok(())
    }

    fn on_control(
        &mut self,
        frame: StreamFrame,
        out: &mut Vec<StreamFrame>,
    ) -> Result<(), KrishivError> {
        self.clock.advance(self.cost);
        out.push(frame);
        Ok(())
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
        PassThrough,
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
        PassThrough,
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
    };
    let step = Doubler {
        clock: Arc::clone(&clock),
        cost: 100,
    };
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
    };
    let step = Doubler {
        clock: Arc::clone(&clock),
        cost: 100,
    };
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
    // A second run (the input is finished) adds a driver and nothing else: no double count.
    task.run(&query).await.unwrap();
    let again = &query.metrics().operators[&OperatorId(7)].metrics;
    assert_eq!((again.drivers, again.compute_time), (2, m.compute_time));
    assert_eq!(again.rows_in, 3);
}

#[tokio::test]
async fn a_task_without_an_operator_reports_no_operator_metrics() {
    let query = query(pool(1 << 20));
    let mut task = StreamTask::new(
        ListInput::new([StreamFrame::Data(batch(2)), StreamFrame::End]),
        PassThrough,
        ListOutput::default(),
        ManualClock::new(),
    );
    task.run(&query).await.unwrap();
    assert!(query.metrics().operators.is_empty());
}

struct Failing;

impl FrameStep for Failing {
    fn on_data(&mut self, _: Batch, _: &mut Vec<StreamFrame>) -> Result<(), KrishivError> {
        Err(InternalError {
            message: "step failed".to_owned(),
        }
        .into())
    }

    fn on_control(
        &mut self,
        f: StreamFrame,
        out: &mut Vec<StreamFrame>,
    ) -> Result<(), KrishivError> {
        out.push(f);
        Ok(())
    }
}

#[tokio::test]
async fn a_step_error_ends_the_task_and_sends_nothing_more() {
    let mut task = StreamTask::new(
        ListInput::new([StreamFrame::Data(batch(1)), StreamFrame::End]),
        Failing,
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
        Failing,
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
        PassThrough,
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
    let mut frames: Vec<_> = (0..50).map(|_| StreamFrame::Data(batch(16))).collect();
    frames.push(StreamFrame::End);
    let clock: Arc<dyn Clock> = Arc::new(krishiv_exec::TokioClock);
    let mut source = StreamTask::new(
        ListInput::new(frames),
        PassThrough,
        StreamExchangeWriter::open(&a, &plan(), 0, 1).unwrap(),
        Arc::clone(&clock),
    );
    let mut mid = StreamTask::new(
        mid_in,
        PassThrough,
        StreamExchangeWriter::open(&b, &plan_b, 0, 1).unwrap(),
        clock,
    );
    let mid_meter = mid.meter();
    let sink = async {
        let mut rows = 0;
        while let Some(frame) = sink_in.recv().await.unwrap() {
            if let StreamFrame::Data(batch) = frame {
                rows += batch.num_rows();
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        rows
    };
    let (s, m, rows) = tokio::join!(source.run(&q), mid.run(&q), sink);
    assert_eq!(s.unwrap().rows_out, 50 * 16);
    assert_eq!(m.unwrap().rows_out, 50 * 16);
    assert_eq!(rows, 50 * 16);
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
    fn next(&mut self) -> BoxFuture<'_, Result<Option<StreamFrame>, KrishivError>> {
        let start = *self.start.get_or_insert_with(tokio::time::Instant::now);
        Box::pin(async move {
            let Some((at, _)) = self.frames.front() else {
                return futures::future::pending().await;
            };
            tokio::time::sleep_until(start + *at).await;
            Ok(self.frames.pop_front().map(|(_, f)| f))
        })
    }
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
        match input.next().await.unwrap().unwrap() {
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
    let mut task = StreamTask::new(input, PassThrough, ListOutput::default(), clock);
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
    let mut task = StreamTask::new(input, PassThrough, ListOutput::default(), clock);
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
    let frames = [StreamFrame::Data(big), barrier(1), StreamFrame::End];
    let mut task = StreamTask::new(
        ListInput::new(frames),
        PassThrough,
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
    let frames = [StreamFrame::Data(batch(4096)), barrier(1), StreamFrame::End];
    let mut task = StreamTask::new(
        ListInput::new(frames),
        PassThrough,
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
            Ok(Some(StreamFrame::Data(_))) => {}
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
        StreamFrame::Data(big.clone()),
        StreamFrame::Data(big),
        barrier(1),
        StreamFrame::End,
    ];
    let mut task = StreamTask::new(
        ListInput::new(frames),
        PassThrough,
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
    assert_eq!(kinds(&got), ["data1", "data1", "barrier1", "end"]);
}
