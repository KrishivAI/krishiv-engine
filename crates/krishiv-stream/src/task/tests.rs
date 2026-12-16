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
    LocalStreamChannel, StreamChannelConfig, StreamExchangeReader, StreamExchangeWriter,
    StreamFrame,
};
use krishiv_exec::physical::{PhysNode, StreamExchangePlan};
use krishiv_exec::{ExecConfig, QueryContext, QueryId, WorkloadClass};
use krishiv_memory::{Clock, MemoryConfig, MemoryError, MemoryPool, Reservation, TreePool};
use krishiv_types::batch::Batch;
use krishiv_types::stream::EdgeId;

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
    // Three reads, three steps, five sends (two frames per data frame, one End).
    assert_eq!(times.idle_ns, 3 * 5);
    assert_eq!(times.busy_ns, 3 * 100);
    assert_eq!(times.backpressured_ns, 5 * 7);
    assert_eq!((times.rows_in, times.rows_out), (2, 4));
    assert_eq!(meter.read(), times);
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
    let stalled = tokio::time::timeout(Duration::from_secs(5), task.run(&q)).await;
    assert!(stalled.is_err(), "the task should wait for credit");
    let read = meter.read();
    assert!(read.rows_in > 0 && read.rows_in < 200 * 16, "{read:?}");
    // The frames buffered at the receiver fit in its budget: nothing more was reserved.
    assert_eq!(root.reserved(), budget);
    q.cancel();
    let e = task.run(&q).await.unwrap_err();
    assert_eq!(
        e.error_class().name(),
        q.cancellation().error_class().name()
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
