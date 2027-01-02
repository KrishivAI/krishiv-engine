// SPDX-License-Identifier: Apache-2.0
//! Tests of [`BarrierStep`](super::BarrierStep): the drains and their order per profile, the
//! acks, stepped emission and memory.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::{Int64Array, RecordBatch};
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::stream::{
    BarrierFrame, BarrierKind, InputState, StreamFrame, WatermarkFrame,
};
use krishiv_exec::{
    ExecutorConfig, FlushOutput, LocalState, Operator, OperatorId, OperatorOutput, QueryContext,
    Result, TaskContext, TokioExecutor,
};
use krishiv_memory::{MemoryPool, Reservation};
use krishiv_state::{StateNamespace, StateOperatorId, StateSnapshot};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, EpochId, TaskId, WatermarkView};

use super::tests::{batch, pool, query, schema, values};
use super::{BarrierStep, EpochContexts, FrameStep, Stage, StepInput, WatermarkFrom};
use crate::context::StreamTaskContext;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::source::ReadUnit;
use krishiv_types::stream::{SourceId, SourceOffset, SourceSplit, SplitId};

mod bad;
mod future;
mod key_load;
mod kill;
mod late;

type Log = Arc<Mutex<Vec<String>>>;

fn exec(q: &Arc<QueryContext>, op: u32) -> Arc<TaskContext> {
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    Arc::new(TaskContext::for_stream(
        Arc::clone(q),
        executor,
        OperatorId(op),
        "barrier_test",
    ))
}

fn task(q: &Arc<QueryContext>) -> StreamTaskContext {
    StreamTaskContext {
        query: krishiv_types::stream::QueryId(7),
        task: TaskId {
            fragment: 2,
            partition: 3,
        },
        generation: 4,
        writer: crate::WriterId([1; 16]),
        conf: Arc::new(BTreeMap::new()),
        key_groups: 0..128,
        released: crate::ReleasedThrough::default(),
        exec: exec(q, 100),
    }
}

/// The per-epoch factory; counts the contexts it made.
fn contexts(q: &Arc<QueryContext>, made: Arc<Mutex<Vec<(u64, usize)>>>) -> EpochContexts {
    let q = Arc::clone(q);
    Box::new(move |ctx, stage| {
        made.lock().unwrap().push((ctx.epoch.0, stage));
        Ok(exec(&q, u32::try_from(stage).unwrap()))
    })
}

fn step(stages: Vec<Stage>, profile: WatermarkFrom) -> BarrierStep {
    let q = query(pool(1 << 30));
    BarrierStep::new(stages, profile, task(&q), contexts(&q, Arc::default())).unwrap()
}

fn start(epoch: u64, ts: i64, wm: i64) -> StreamFrame {
    StreamFrame::EpochStart(Arc::new(EpochContext {
        epoch: EpochId(epoch),
        batch_timestamp_us: ts,
        watermark: WatermarkView::both(wm),
    }))
}

fn barrier(epoch: u64, kind: BarrierKind) -> StreamFrame {
    StreamFrame::Barrier(BarrierFrame {
        epoch: EpochId(epoch),
        kind,
    })
}

fn watermark(us: i64) -> StreamFrame {
    StreamFrame::Watermark(WatermarkFrame {
        event_time_us: us,
        state: InputState::Active,
    })
}

const NONE: StepInput<'static> = StepInput {
    source_positions: &[],
    ended_splits: &[],
    source_gaps: &[],
    watermarks: &[],
    split_watermarks: &[],
    source_requests: &[],
};

/// Accepts `frame` and collects every output.
async fn feed(s: &mut BarrierStep, frame: StreamFrame) -> Result<Vec<StreamFrame>> {
    s.accept(0, frame, &NONE).await?;
    let mut out = Vec::new();
    while let Some(f) = s.next_output().await? {
        out.push(f);
    }
    Ok(out)
}

fn describe(frames: &[StreamFrame]) -> Vec<String> {
    frames
        .iter()
        .map(|f| match f {
            StreamFrame::Data(b) => format!("data{:?}", values(b)),
            StreamFrame::Barrier(b) => format!("barrier{}", b.epoch.0),
            StreamFrame::Watermark(w) => format!("wm{}", w.event_time_us),
            StreamFrame::EpochStart(c) => format!("start{}", c.epoch.0),
            StreamFrame::End => "end".to_owned(),
        })
        .collect()
}

fn one(v: i64) -> Batch {
    Batch::new(RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(vec![v]))]).unwrap())
}

/// Stateless: passes rows on, counts them, and its `finish` emits the epoch's count once.
struct Counter {
    safe: bool,
}

struct CounterState {
    rows: i64,
    finished: bool,
}

impl Operator for Counter {
    fn name(&self) -> &'static str {
        "counter"
    }
    fn schema(&self) -> arrow_schema::SchemaRef {
        schema()
    }
    fn local_state(&self, _ctx: &TaskContext) -> Result<LocalState> {
        Ok(Box::new(CounterState {
            rows: 0,
            finished: false,
        }))
    }
    fn execute(&self, input: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        let s = local.downcast_mut::<CounterState>().unwrap();
        s.rows += i64::try_from(input.num_rows()).unwrap_or(i64::MAX);
        Ok(OperatorOutput::NeedMoreInput(Some(input.clone())))
    }
    fn finish(&self, local: &mut LocalState) -> Result<Option<Batch>> {
        let s = local.downcast_mut::<CounterState>().unwrap();
        if s.finished {
            return Ok(None);
        }
        s.finished = true;
        Ok(Some(one(s.rows)))
    }
    fn stream_safe(&self) -> bool {
        self.safe
    }
}

/// Stateful: logs every call; `emit(Watermark)` gives `steps` one-row batches one at a time;
/// the first `process` needs memory; the barrier hands back `snapshots`.
struct Recorder {
    id: usize,
    log: Log,
    steps: i64,
    snapshots: usize,
    /// How often `prefetch` says it prepared only a slice.
    slices: usize,
}

struct RecorderState {
    prefetches: usize,
    left: i64,
    asked_memory: bool,
}

fn snapshot() -> StateSnapshot {
    StateSnapshot {
        namespace: StateNamespace {
            query: krishiv_types::stream::QueryId(7),
            operator: StateOperatorId(1),
        },
        groups: 0..128,
        epoch: EpochId(0),
        backend: Arc::from("memory"),
        format_version: 1,
        handle: Arc::from(&b"h"[..]),
        checksum: 0,
    }
}

impl Recorder {
    fn new(id: usize, log: &Log) -> Arc<Self> {
        Arc::new(Self {
            id,
            log: Arc::clone(log),
            steps: 0,
            snapshots: 0,
            slices: 0,
        })
    }
    fn note(&self, what: &str) {
        self.log.lock().unwrap().push(format!("{}:{what}", self.id));
    }
}

impl StreamStateOp for Recorder {
    fn schema(&self) -> arrow_schema::SchemaRef {
        schema()
    }
    fn local_state<'a>(&'a self, _ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        self.note("open");
        Box::pin(async {
            Ok(Box::new(RecorderState {
                prefetches: 0,
                left: 0,
                asked_memory: false,
            }) as LocalState)
        })
    }
    fn prefetch<'a>(
        &'a self,
        _input: u32,
        _batch: &'a Batch,
        budget: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        self.note("prefetch");
        let s = local.downcast_mut::<RecorderState>().unwrap();
        s.prefetches += 1;
        let step = if s.prefetches > self.slices {
            PrefetchStep::Ready
        } else {
            assert!(budget > 0, "a free pool gives a slice a budget");
            PrefetchStep::More
        };
        Box::pin(async move { Ok(step) })
    }
    fn process(&self, input: u32, batch: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        let s = local.downcast_mut::<RecorderState>().unwrap();
        if !s.asked_memory {
            s.asked_memory = true;
            self.note("need");
            return Ok(OperatorOutput::NeedMemory { bytes: 64 });
        }
        self.note(&format!("process{input}"));
        Ok(OperatorOutput::NeedMoreInput(Some(batch.clone())))
    }
    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        Box::pin(async move {
            let s = local.downcast_mut::<RecorderState>().unwrap();
            match trigger {
                EmitTrigger::EpochStart(c) => self.note(&format!("start{}", c.epoch.0)),
                EmitTrigger::Watermark(w) => {
                    if s.left == 0 {
                        self.note(&format!("wm{}/{}", w.for_late_events_us, w.for_eviction_us));
                        s.left = self.steps + 1;
                    }
                    s.left -= 1;
                    if s.left > 0 {
                        return Ok(EmitStep::Batch(one(1000 + s.left)));
                    }
                }
                EmitTrigger::ProcessingTime { now_us } => self.note(&format!("tick{now_us}")),
                EmitTrigger::Barrier(b) => {
                    self.note(&format!("barrier{}", b.epoch.0));
                    return Ok(EmitStep::Done(Some(vec![snapshot(); self.snapshots])));
                }
            }
            Ok(EmitStep::Done(None))
        })
    }
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        self.note(&format!("spill{target}"));
        Box::pin(async { Ok(0) })
    }
}

#[tokio::test]
async fn stateless_state_is_rebuilt_per_epoch_and_finished_at_the_barrier() {
    let q = query(pool(1 << 30));
    let made = Arc::new(Mutex::new(Vec::new()));
    let stages = vec![Stage::Stateless(Arc::new(Counter { safe: true }))];
    let mut s = BarrierStep::new(
        stages,
        WatermarkFrom::Record,
        task(&q),
        contexts(&q, Arc::clone(&made)),
    )
    .unwrap();
    let mut out = feed(&mut s, start(1, 0, 0)).await.unwrap();
    out.extend(feed(&mut s, StreamFrame::Data(batch(3))).await.unwrap());
    out.extend(feed(&mut s, StreamFrame::Data(batch(0))).await.unwrap());
    let split = SourceSplit {
        source: SourceId(1),
        split: SplitId("p0".into()),
    };
    let unit = ReadUnit {
        split: split.split.clone(),
        index: 0,
        version: 1,
        descriptor: Arc::from(&b"p0"[..]),
    };
    let ended = [split.clone()];
    let gaps = [crate::SourceGap {
        split: split.clone(),
        from: SourceOffset::new(1, b"3"),
        missing: Some(2),
    }];
    let requests = [(split.clone(), 7)];
    let at = [(split, unit, SourceOffset::new(1, b"9"))];
    s.accept(
        0,
        barrier(1, BarrierKind::EpochOnly),
        &StepInput {
            source_positions: &at,
            ended_splits: &ended,
            source_gaps: &gaps,
            source_requests: &requests,
            ..NONE
        },
    )
    .await
    .unwrap();
    while let Some(f) = s.next_output().await.unwrap() {
        out.push(f);
    }
    let ack = s.take_ack().unwrap();
    assert_eq!(
        (
            ack.epoch,
            ack.generation,
            ack.task.partition,
            ack.rows_in,
            ack.rows_out
        ),
        (EpochId(1), 4, 3, 3, 4)
    );
    assert_eq!(ack.source_positions, at.to_vec());
    assert_eq!(ack.ended_splits, ended.to_vec());
    assert_eq!(ack.source_gaps, gaps.to_vec());
    assert_eq!(ack.source_requests, requests.to_vec());
    assert!(ack.state.is_empty() && s.take_ack().is_none());
    out.extend(feed(&mut s, start(2, 0, 0)).await.unwrap());
    out.extend(feed(&mut s, StreamFrame::Data(batch(2))).await.unwrap());
    out.extend(
        feed(&mut s, barrier(2, BarrierKind::EpochOnly))
            .await
            .unwrap(),
    );
    assert_eq!(
        describe(&out),
        [
            "start1",
            "data[0, 1, 2]",
            "data[3]",
            "barrier1",
            "start2",
            "data[0, 1]",
            "data[2]",
            "barrier2"
        ]
    );
    assert_eq!(*made.lock().unwrap(), [(1, 0), (2, 0)]);
    assert!(format!("{s:?}").contains("BarrierStep"));
}

#[tokio::test]
async fn record_profile_applies_the_epoch_watermark_at_the_barrier() {
    let log = Log::default();
    let mut s = step(
        vec![Stage::Stateful(Recorder::new(0, &log))],
        WatermarkFrom::Record,
    );
    let mut out = feed(&mut s, start(1, 77, 5000)).await.unwrap();
    out.extend(feed(&mut s, watermark(9000)).await.unwrap());
    s.accept(5, StreamFrame::Data(batch(2)), &NONE)
        .await
        .unwrap();
    while let Some(f) = s.next_output().await.unwrap() {
        out.push(f);
    }
    out.extend(
        feed(&mut s, barrier(1, BarrierKind::EpochOnly))
            .await
            .unwrap(),
    );
    assert_eq!(
        describe(&out),
        ["start1", "wm9000", "data[0, 1]", "barrier1"]
    );
    assert_eq!(
        *log.lock().unwrap(),
        [
            "0:open",
            "0:start1",
            "0:prefetch",
            "0:need",
            "0:spill64",
            "0:process5",
            "0:wm5000/5000",
            "0:tick77",
            "0:barrier1"
        ]
    );
}

#[tokio::test]
async fn in_band_watermarks_reach_the_operators_as_they_advance() {
    let log = Log::default();
    let mut s = step(
        vec![Stage::Stateful(Recorder::new(0, &log))],
        WatermarkFrom::InBand,
    );
    let mut out = feed(&mut s, start(1, 11, i64::MIN)).await.unwrap();
    out.extend(feed(&mut s, watermark(5000)).await.unwrap());
    out.extend(feed(&mut s, watermark(3000)).await.unwrap());
    out.extend(feed(&mut s, watermark(8000)).await.unwrap());
    out.extend(
        feed(&mut s, barrier(1, BarrierKind::EpochOnly))
            .await
            .unwrap(),
    );
    assert_eq!(
        describe(&out),
        ["start1", "wm5000", "wm3000", "wm8000", "barrier1"]
    );
    assert_eq!(
        *log.lock().unwrap(),
        [
            "0:open",
            "0:start1",
            format!("0:wm{}/5000", i64::MIN).as_str(),
            "0:wm5000/8000",
            "0:tick11",
            "0:barrier1"
        ]
    );
}

#[tokio::test]
async fn epoch_start_reaches_the_last_stage_first_and_state_opens_once() {
    let log = Log::default();
    let mut s = step(
        vec![
            Stage::Stateful(Recorder::new(0, &log)),
            Stage::Stateless(Arc::new(Counter { safe: true })),
            Stage::Stateful(Recorder::new(2, &log)),
        ],
        WatermarkFrom::InBand,
    );
    feed(&mut s, start(1, 0, 0)).await.unwrap();
    feed(&mut s, barrier(1, BarrierKind::EpochOnly))
        .await
        .unwrap();
    feed(&mut s, start(2, 0, 0)).await.unwrap();
    let log = log.lock().unwrap();
    assert_eq!(
        log[..6],
        [
            "0:open",
            "2:open",
            "2:start1",
            "0:start1",
            "0:tick0",
            "0:barrier1"
        ]
    );
    assert_eq!(log[log.len() - 2..], ["2:start2", "0:start2"]);
    for open in ["0:open", "2:open"] {
        assert_eq!(log.iter().filter(|e| *e == open).count(), 1, "{open}");
    }
}

#[tokio::test]
async fn a_watermark_emit_is_stepped_through_the_later_stages() {
    let log = Log::default();
    let rec = Arc::new(Recorder {
        id: 0,
        log: Arc::clone(&log),
        steps: 3,
        snapshots: 0,
        slices: 0,
    });
    let mut s = step(
        vec![
            Stage::Stateful(rec),
            Stage::Stateless(Arc::new(Counter { safe: true })),
        ],
        WatermarkFrom::InBand,
    );
    feed(&mut s, start(1, 0, 0)).await.unwrap();
    s.accept(0, watermark(1000), &NONE).await.unwrap();
    // One output per call: the emit is asked for its next batch only after the last went out.
    let first = s.next_output().await.unwrap().unwrap();
    assert_eq!(describe(&[first]), ["data[1003]"]);
    let mut rest = Vec::new();
    while let Some(f) = s.next_output().await.unwrap() {
        rest.push(f);
    }
    assert_eq!(describe(&rest), ["data[1002]", "data[1001]", "wm1000"]);
    let out = feed(&mut s, barrier(1, BarrierKind::EpochOnly))
        .await
        .unwrap();
    assert_eq!(describe(&out), ["data[3]", "barrier1"]);
    assert_eq!(s.take_ack().unwrap().rows_out, 4);
}

#[tokio::test]
async fn only_a_checkpoint_barrier_carries_state() {
    let log = Log::default();
    let rec = Arc::new(Recorder {
        id: 0,
        log: Arc::clone(&log),
        steps: 0,
        snapshots: 2,
        slices: 0,
    });
    let mut s = step(vec![Stage::Stateful(rec)], WatermarkFrom::Record);
    feed(&mut s, start(1, 0, 0)).await.unwrap();
    feed(&mut s, barrier(1, BarrierKind::Checkpoint))
        .await
        .unwrap();
    assert_eq!(s.take_ack().unwrap().state, vec![snapshot(); 2]);
    feed(&mut s, start(2, 0, 0)).await.unwrap();
    let err = feed(&mut s, barrier(2, BarrierKind::EpochOnly))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("only a checkpoint"), "{err}");
}

#[tokio::test]
async fn end_mid_epoch_checkpoints_it_and_end_after_a_barrier_has_no_ack() {
    let log = Log::default();
    let rec = Arc::new(Recorder {
        id: 0,
        log: Arc::clone(&log),
        steps: 0,
        snapshots: 1,
        slices: 0,
    });
    let mut s = step(
        vec![
            Stage::Stateless(Arc::new(Counter { safe: true })),
            Stage::Stateful(rec),
        ],
        WatermarkFrom::Record,
    );
    feed(&mut s, start(1, 0, 0)).await.unwrap();
    feed(&mut s, StreamFrame::Data(batch(2))).await.unwrap();
    let out = feed(&mut s, StreamFrame::End).await.unwrap();
    assert_eq!(describe(&out), ["data[2]", "end"]);
    let ack = s.take_ack().unwrap();
    assert_eq!(
        (ack.epoch, ack.rows_in, ack.state.len()),
        (EpochId(1), 2, 1)
    );
    let err = feed(&mut s, StreamFrame::End).await.unwrap_err();
    assert!(err.to_string().contains("after End"), "{err}");

    let mut s = step(
        vec![Stage::Stateless(Arc::new(Counter { safe: true }))],
        WatermarkFrom::Record,
    );
    feed(&mut s, start(1, 0, 0)).await.unwrap();
    feed(&mut s, barrier(1, BarrierKind::EpochOnly))
        .await
        .unwrap();
    assert!(s.take_ack().is_some());
    let out = feed(&mut s, StreamFrame::End).await.unwrap();
    assert_eq!(describe(&out), ["end"]);
    assert!(s.take_ack().is_none());
}

#[tokio::test]
async fn protocol_violations_are_internal_errors() {
    let q = query(pool(1 << 30));
    let new = |stages| {
        BarrierStep::new(
            stages,
            WatermarkFrom::Record,
            task(&q),
            contexts(&q, Arc::default()),
        )
    };
    assert!(
        new(vec![])
            .unwrap_err()
            .to_string()
            .contains("at least one")
    );
    let unsafe_op = vec![Stage::Stateless(Arc::new(Counter { safe: false }))];
    assert!(
        new(unsafe_op)
            .unwrap_err()
            .to_string()
            .contains("not stream-safe")
    );
    assert!(
        format!("{:?}", Stage::Stateless(Arc::new(Counter { safe: true }))).contains("counter")
    );
    let log = Log::default();
    assert_eq!(
        format!("{:?}", Stage::Stateful(Recorder::new(0, &log))),
        "Stateful"
    );

    let mut s = step(
        vec![Stage::Stateless(Arc::new(Counter { safe: true }))],
        WatermarkFrom::Record,
    );
    let err = feed(&mut s, StreamFrame::Data(batch(1))).await.unwrap_err();
    assert!(err.to_string().contains("outside an epoch"), "{err}");
    let err = feed(&mut s, barrier(1, BarrierKind::EpochOnly))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("outside an epoch"), "{err}");
    feed(&mut s, start(1, 0, 0)).await.unwrap();
    let err = feed(&mut s, start(2, 0, 0)).await.unwrap_err();
    assert!(err.to_string().contains("inside an open epoch"), "{err}");
    let err = feed(&mut s, barrier(3, BarrierKind::EpochOnly))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("ends epoch 1"), "{err}");
}

/// Stateless with a flush phase: `execute` needs memory once and then finds it as credit;
/// `flush` asks for more than the pool has (no credit, its fallback), goes on `continues` times,
/// then gives one batch.
struct Flusher {
    continues: u32,
}

struct FlusherState {
    reservation: Reservation,
    asked: bool,
    ended: bool,
    flushed: u32,
}

impl Operator for Flusher {
    fn schema(&self) -> arrow_schema::SchemaRef {
        schema()
    }
    fn local_state(&self, ctx: &TaskContext) -> Result<LocalState> {
        Ok(Box::new(FlusherState {
            reservation: ctx.consumer().reservation(),
            asked: false,
            ended: false,
            flushed: 0,
        }))
    }
    fn execute(&self, input: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        let s = local.downcast_mut::<FlusherState>().unwrap();
        if !s.asked {
            s.asked = true;
            return Ok(OperatorOutput::NeedMemory { bytes: 4096 });
        }
        s.reservation.try_grow(4096).map_err(KrishivError::from)?;
        Ok(OperatorOutput::NeedMoreInput(Some(input.clone())))
    }
    fn needs_flush(&self) -> bool {
        true
    }
    fn stream_safe(&self) -> bool {
        true
    }
    fn end_input<'a>(
        &'a self,
        local: &'a mut LocalState,
        _ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        local.downcast_mut::<FlusherState>().unwrap().ended = true;
        Box::pin(async { Ok(()) })
    }
    fn flush<'a>(
        &'a self,
        local: &'a mut LocalState,
        _ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<FlushOutput>> {
        let s = local.downcast_mut::<FlusherState>().unwrap();
        assert!(s.ended);
        s.flushed += 1;
        let batch_at = self.continues + 2;
        Box::pin(async move {
            Ok(match s.flushed {
                1 => FlushOutput::NeedMemory { bytes: 1 << 40 },
                n if n < batch_at => FlushOutput::Continue,
                n if n == batch_at => FlushOutput::Batch(one(-1)),
                _ => FlushOutput::Done,
            })
        })
    }
}

#[tokio::test]
async fn stateless_memory_is_reserved_as_credit_and_flush_falls_back() {
    let root: Arc<dyn MemoryPool> = pool(1 << 20);
    let q = query(Arc::clone(&root));
    let mut s = BarrierStep::new(
        vec![Stage::Stateless(Arc::new(Flusher { continues: 1 }))],
        WatermarkFrom::Record,
        task(&q),
        contexts(&q, Arc::default()),
    )
    .unwrap();
    feed(&mut s, start(1, 0, 0)).await.unwrap();
    let out = feed(&mut s, StreamFrame::Data(batch(1))).await.unwrap();
    assert_eq!(describe(&out), ["data[0]"]);
    let out = feed(&mut s, barrier(1, BarrierKind::EpochOnly))
        .await
        .unwrap();
    assert_eq!(describe(&out), ["data[-1]", "barrier1"]);
}

/// A long run of turns without a frame gives the runtime a turn, so a cancellation is seen.
#[tokio::test]
async fn a_long_flush_yields_between_its_turns() {
    let q = query(pool(1 << 20));
    let mut s = BarrierStep::new(
        vec![Stage::Stateless(Arc::new(Flusher { continues: 200 }))],
        WatermarkFrom::Record,
        task(&q),
        contexts(&q, Arc::default()),
    )
    .unwrap();
    feed(&mut s, start(1, 0, 0)).await.unwrap();
    let mut pending = 0;
    let out = {
        let mut step = std::pin::pin!(feed(&mut s, barrier(1, BarrierKind::EpochOnly)));
        std::future::poll_fn(|cx| {
            let polled = step.as_mut().poll(cx);
            pending += u32::from(polled.is_pending());
            polled
        })
        .await
        .unwrap()
    };
    assert_eq!(describe(&out), ["data[-1]", "barrier1"]);
    assert!(pending >= 3, "{pending} yields in 200 turns");
}

/// Pins one row of the batch per `prefetch` and is refused memory once, in its second slice.
struct Slicer {
    log: Log,
}

#[derive(Default)]
struct SlicerState {
    at: usize,
    refused: bool,
}

impl Slicer {
    fn note(&self, what: String) {
        self.log.lock().unwrap().push(what);
    }
}

impl StreamStateOp for Slicer {
    fn schema(&self) -> arrow_schema::SchemaRef {
        schema()
    }
    fn local_state<'a>(&'a self, _ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async { Ok(Box::new(SlicerState::default()) as LocalState) })
    }
    fn prefetch<'a>(
        &'a self,
        input: u32,
        batch: &'a Batch,
        budget: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        assert!(budget > 0);
        let at = local.downcast_ref::<SlicerState>().unwrap().at;
        self.note(format!("prefetch{input}:{at}"));
        let last = at + 1 == batch.num_rows();
        Box::pin(async move {
            Ok(if last {
                PrefetchStep::Ready
            } else {
                PrefetchStep::More
            })
        })
    }
    fn process(&self, _: u32, batch: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        let s = local.downcast_mut::<SlicerState>().unwrap();
        if s.at == 1 && !s.refused {
            s.refused = true;
            self.note("need".to_owned());
            return Ok(OperatorOutput::NeedMemory { bytes: 64 });
        }
        self.note(format!("process{}", s.at));
        let row = Batch::new(batch.data().slice(s.at, 1));
        s.at = (s.at + 1) % batch.num_rows();
        // The first slice has no output: the batch must stay pending all the same.
        Ok(OperatorOutput::NeedMoreInput((s.at != 1).then_some(row)))
    }
    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        if matches!(trigger, EmitTrigger::Barrier(_)) {
            self.note("barrier".to_owned());
        }
        Box::pin(async { Ok(EmitStep::Done(None)) })
    }
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }
}

#[tokio::test]
async fn a_batch_runs_in_slices_until_its_last_prefetch() {
    let log = Log::default();
    let slicer = Arc::new(Slicer {
        log: Arc::clone(&log),
    });
    let mut s = step(vec![Stage::Stateful(slicer)], WatermarkFrom::Record);
    let mut out = feed(&mut s, start(1, 0, 0)).await.unwrap();
    out.extend(feed(&mut s, StreamFrame::Data(batch(3))).await.unwrap());
    out.extend(
        feed(&mut s, barrier(1, BarrierKind::EpochOnly))
            .await
            .unwrap(),
    );
    assert_eq!(describe(&out), ["start1", "data[1]", "data[2]", "barrier1"]);
    assert_eq!(
        *log.lock().unwrap(),
        [
            "prefetch0:0",
            "process0",
            "prefetch0:1",
            "need",
            "process1",
            "prefetch0:2",
            "process2",
            "barrier"
        ]
    );
}

/// A stateful barrier emit that needs `NEED` bytes (a window close bigger than its cache):
/// `NeedMemory { bytes }` gets them in one round, and the retry's unused credit goes back to
/// the pool once the retry asks for no more.
struct Closer {
    root: Arc<dyn MemoryPool>,
    /// The pool's reserved bytes at each barrier emit.
    seen: Arc<Mutex<Vec<usize>>>,
}

struct CloserState {
    reservation: Reservation,
}

const NEED: usize = 4 << 20;

impl StreamStateOp for Closer {
    fn schema(&self) -> arrow_schema::SchemaRef {
        schema()
    }
    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        let reservation = ctx.exec.consumer().reservation();
        Box::pin(async move { Ok(Box::new(CloserState { reservation }) as LocalState) })
    }
    fn prefetch<'a>(
        &'a self,
        _input: u32,
        _batch: &'a Batch,
        _budget: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        Box::pin(async { Ok(PrefetchStep::Ready) })
    }
    fn process(
        &self,
        _input: u32,
        batch: &Batch,
        _local: &mut LocalState,
    ) -> Result<OperatorOutput> {
        Ok(OperatorOutput::NeedMoreInput(Some(batch.clone())))
    }
    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        Box::pin(async move {
            let EmitTrigger::Barrier(_) = trigger else {
                return Ok(EmitStep::Done(None));
            };
            let s = local.downcast_mut::<CloserState>().unwrap();
            let mut seen = self.seen.lock().unwrap();
            seen.push(self.root.reserved());
            if seen.len() == 1 {
                return Ok(EmitStep::NeedMemory { bytes: NEED });
            }
            // The retry uses a quarter of what it asked for.
            s.reservation
                .try_grow(NEED / 4)
                .map_err(KrishivError::from)?;
            Ok(EmitStep::Done(None))
        })
    }
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }
}

#[tokio::test]
async fn a_stateful_emit_gets_the_bytes_it_needs_at_once_and_returns_the_rest() {
    let root: Arc<dyn MemoryPool> = pool(64 << 20);
    let q = query(Arc::clone(&root));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let op = Arc::new(Closer {
        root: Arc::clone(&root),
        seen: Arc::clone(&seen),
    });
    let mut s = BarrierStep::new(
        vec![Stage::Stateful(op)],
        WatermarkFrom::Record,
        task(&q),
        contexts(&q, Arc::default()),
    )
    .unwrap();
    feed(&mut s, start(1, 0, 0)).await.unwrap();
    let out = feed(&mut s, barrier(1, BarrierKind::EpochOnly))
        .await
        .unwrap();
    assert_eq!(describe(&out), ["barrier1"]);
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2, "one NeedMemory, one retry");
    assert_eq!(seen[1] - seen[0], NEED, "all of it in one round");
    assert_eq!(root.reserved() - seen[0], NEED / 4, "the rest went back");
}

/// Question 7 of the 1a review: in band after a restore, the epoch's view carries the stored
/// watermark, so the first advance keeps rows below it late, and a watermark at or below it
/// moves nothing.
#[tokio::test]
async fn in_band_starts_from_the_epochs_watermark_after_a_restore() {
    let log = Log::default();
    let mut s = step(
        vec![Stage::Stateful(Recorder::new(0, &log))],
        WatermarkFrom::InBand,
    );
    feed(&mut s, start(4, 11, 7000)).await.unwrap();
    feed(&mut s, watermark(6000)).await.unwrap();
    feed(&mut s, watermark(9000)).await.unwrap();
    let notes = log.lock().unwrap().clone();
    assert!(notes.contains(&"0:wm7000/9000".to_owned()), "{notes:?}");
    assert!(!notes.iter().any(|n| n.contains("/6000")), "{notes:?}");
}

#[tokio::test]
async fn a_sliced_batch_is_finished_before_the_barrier_behind_it() {
    let q = query(pool(1 << 30));
    let log: Log = Log::default();
    let mut op = Recorder::new(0, &log);
    Arc::get_mut(&mut op).unwrap().slices = 1;
    let mut s = BarrierStep::new(
        vec![Stage::Stateful(op)],
        WatermarkFrom::Record,
        task(&q),
        contexts(&q, Arc::default()),
    )
    .unwrap();
    feed(&mut s, start(1, 0, 0)).await.unwrap();
    log.lock().unwrap().clear();
    let mut out = feed(&mut s, StreamFrame::Data(batch(3))).await.unwrap();
    out.extend(
        feed(&mut s, barrier(1, BarrierKind::EpochOnly))
            .await
            .unwrap(),
    );
    assert_eq!(
        describe(&out),
        ["data[0, 1, 2]", "data[0, 1, 2]", "barrier1"]
    );
    let seen = log.lock().unwrap().clone();
    assert_eq!(
        &seen[..6],
        [
            "0:prefetch",
            "0:need",
            "0:spill64",
            "0:process0",
            "0:prefetch",
            "0:process0",
        ]
    );
}

#[tokio::test]
async fn a_sliced_batch_is_prefetched_and_processed_until_ready() {
    let log = Log::default();
    let op = Arc::new(Recorder {
        id: 0,
        log: Arc::clone(&log),
        steps: 0,
        snapshots: 0,
        slices: 2,
    });
    let mut s = step(vec![Stage::Stateful(op)], WatermarkFrom::Record);
    feed(&mut s, start(1, 0, 0)).await.unwrap();
    log.lock().unwrap().clear();
    let out = feed(&mut s, StreamFrame::Data(one(1))).await.unwrap();
    assert_eq!(describe(&out), ["data[1]"; 3]);
    let mut calls = log.lock().unwrap().clone();
    calls.retain(|call| !call.starts_with("0:spill"));
    // The retry for memory keeps the prefetched slice; each processed slice is followed by the
    // next prefetch.
    assert_eq!(
        calls,
        [
            "0:prefetch",
            "0:need",
            "0:process0",
            "0:prefetch",
            "0:process0",
            "0:prefetch",
            "0:process0",
        ]
    );
}

/// Stateful: notes the watermark of each epoch it starts.
struct Starts(Arc<Recorder>, Arc<Mutex<Vec<WatermarkView>>>);

impl StreamStateOp for Starts {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.0.schema()
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        self.0.local_state(ctx)
    }

    fn prefetch<'a>(
        &'a self,
        port: u32,
        batch: &'a Batch,
        budget: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        self.0.prefetch(port, batch, budget, local)
    }

    fn process(&self, port: u32, batch: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        self.0.process(port, batch, local)
    }

    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        if let EmitTrigger::EpochStart(ctx) = trigger {
            self.1.lock().unwrap().push(ctx.watermark);
        }
        self.0.emit(trigger, local)
    }

    fn spill<'a>(
        &'a self,
        ctx: &'a StreamTaskContext,
        bytes: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        self.0.spill(ctx, bytes, local)
    }
}

/// The record of an epoch is written before the rows of the epoch before it are read, and after a
/// restart before those of the checkpoint's epoch: neither may take the watermark back.
#[tokio::test]
async fn an_epoch_in_band_starts_at_the_watermark_the_task_has_reached() {
    let (log, starts) = (Log::default(), Arc::default());
    let op = Starts(Recorder::new(0, &log), Arc::clone(&starts));
    let stages = vec![Stage::Stateful(Arc::new(op))];
    let mut s = step(stages, WatermarkFrom::InBand).with_watermark(5_000);
    feed(&mut s, start(1, 0, 2_000)).await.unwrap();
    // The records and the manifest keep whole milliseconds.
    feed(&mut s, watermark(9_999)).await.unwrap();
    feed(&mut s, barrier(1, BarrierKind::EpochOnly))
        .await
        .unwrap();
    let out = feed(&mut s, start(2, 0, 2_000)).await.unwrap();
    assert_eq!(
        *starts.lock().unwrap(),
        [WatermarkView::both(5_000), WatermarkView::both(9_000)]
    );
    let StreamFrame::EpochStart(sent) = &out[0] else {
        panic!("{:?}", describe(&out));
    };
    assert_eq!(sent.watermark, WatermarkView::both(2_000));
    let notes = log.lock().unwrap().clone();
    assert!(notes.contains(&"0:wm5000/9000".to_owned()), "{notes:?}");
}
