// SPDX-License-Identifier: Apache-2.0
//! Tests of the epoch-batched source input (S2 R3; T5), of a source task's cut at `End` (T6) and
//! of the continuous source input over its assigned units (R2, R3).

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_schema::SchemaRef;
use futures::future::{BoxFuture, pending};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind, StreamFrame};
use krishiv_exec::{LocalState, Operator, OperatorOutput, TaskContext};
use krishiv_memory::Clock;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{
    EpochContext, EpochId, SourceId, SourceOffset, SourceSplit, SplitId, WatermarkView,
};

use super::tests::{batch, pool, query, schema, values};
use super::{
    AckKind, AckSink, BarrierStep, ContinuousControl, ContinuousSourceInput, ControlInput,
    EpochSourceInput, FrameInput, FrameOutput, SourceControl, SourceCut, SourceInput, Stage,
    StreamTask, TaskAligner, WatermarkFrom,
};
use crate::ack::BarrierAck;
use crate::context::StreamTaskContext;
use crate::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};

const SOURCE: SourceId = SourceId(3);

/// How a [`UnitReader`] ends its unit: the descriptor's second byte.
const UNIT_END: u8 = 0;
const SPLIT_END: u8 = 1;
const IDLE_FIRST: u8 = 2;

/// A source whose units say what their reader does: descriptor `[rows, how]`.
#[derive(Debug, Default)]
struct UnitSource {
    opened: Mutex<Vec<(String, u32)>>,
    /// A split whose readers take this long to open.
    slow: Mutex<Option<(String, Duration)>>,
}

impl StreamSource for UnitSource {
    fn id(&self) -> SourceId {
        SOURCE
    }
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn replayable(&self) -> bool {
        true
    }
    fn splits(&self) -> BoxFuture<'_, krishiv_exec::Result<Vec<SplitId>>> {
        Box::pin(pending())
    }
    fn initial_offset(
        &self,
        _: SplitId,
        _: bool,
    ) -> BoxFuture<'_, krishiv_exec::Result<SourceOffset>> {
        Box::pin(pending())
    }
    fn latest_offset<'a>(
        &'a self,
        _: &'a BTreeMap<SplitId, SourceOffset>,
        _: &'a ReadLimit,
    ) -> BoxFuture<'a, krishiv_exec::Result<BTreeMap<SplitId, SourceOffset>>> {
        Box::pin(pending())
    }
    fn read_units(
        &self,
        _: SplitId,
        _: SourceOffset,
        _: Option<SourceOffset>,
    ) -> BoxFuture<'_, krishiv_exec::Result<Vec<ReadUnit>>> {
        Box::pin(pending())
    }
    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, krishiv_exec::Result<Box<dyn SplitReader>>> {
        self.opened
            .lock()
            .unwrap()
            .push((unit.split.0.to_string(), unit.index));
        let mut events = VecDeque::new();
        if unit.descriptor[1] == IDLE_FIRST {
            events.push_back(SplitEvent::Idle);
            events.push_back(SplitEvent::Watermark(5));
        }
        events.push_back(SplitEvent::Data(batch(i64::from(unit.descriptor[0]))));
        events.push_back(if unit.descriptor[1] == SPLIT_END {
            SplitEvent::SplitEnd
        } else {
            SplitEvent::End
        });
        let reader: Box<dyn SplitReader> = Box::new(UnitReader {
            events,
            done: false,
            index: unit.index,
            gaps: (unit.index == AFTER_A_GAP)
                .then(|| gap_before(split(&unit.split.0)))
                .into_iter()
                .collect(),
        });
        let wait = self
            .slow
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(split, _)| *split == unit.split.0.to_string())
            .map(|(_, wait)| *wait);
        Box::pin(async move {
            if let Some(wait) = wait {
                tokio::time::sleep(wait).await;
            }
            Ok(reader)
        })
    }
    fn combine_positions(
        &self,
        _: SplitId,
        _: &[(ReadUnit, SourceOffset)],
    ) -> krishiv_exec::Result<SourceOffset> {
        Err(InternalError {
            message: "not used".into(),
        }
        .into())
    }
    fn committed<'a>(
        &'a self,
        _: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, krishiv_exec::Result<()>> {
        Box::pin(pending())
    }
    fn committed_is_destructive(&self) -> bool {
        false
    }
}

/// The index of a unit whose reader finds a gap of two records before it.
const AFTER_A_GAP: u32 = 7;

fn gap_before(split: SourceSplit) -> crate::SourceGap {
    crate::SourceGap {
        split,
        from: SourceOffset::new(1, b"gap"),
        missing: Some(2),
    }
}

/// Plays its events; its position is `[index, done]`. Cancel-safe.
struct UnitReader {
    events: VecDeque<SplitEvent>,
    done: bool,
    index: u32,
    gaps: Vec<crate::SourceGap>,
}

impl SplitReader for UnitReader {
    fn next(&mut self) -> BoxFuture<'_, krishiv_exec::Result<SplitEvent>> {
        // Taken when polled, so a future dropped unpolled loses nothing (cancel-safe).
        Box::pin(async move {
            let event = self.events.pop_front().unwrap_or(SplitEvent::End);
            if self.events.is_empty() {
                self.done = true;
            }
            Ok(event)
        })
    }

    fn position(&self) -> SourceOffset {
        SourceOffset::new(1, &[u8::try_from(self.index).unwrap(), u8::from(self.done)])
    }

    fn take_gaps(&mut self) -> Vec<crate::SourceGap> {
        std::mem::take(&mut self.gaps)
    }

    fn requests(&self) -> Option<u64> {
        (self.index == AFTER_A_GAP).then_some(3)
    }
}

pub(super) fn split(name: &str) -> SourceSplit {
    SourceSplit {
        source: SOURCE,
        split: SplitId(name.into()),
    }
}

fn unit(name: &str, index: u32, rows: u8, how: u8) -> (SourceSplit, ReadUnit) {
    let split = split(name);
    let unit = ReadUnit {
        split: split.split.clone(),
        index,
        version: 1,
        descriptor: Arc::from(&[rows, how][..]),
    };
    (split, unit)
}

pub(super) fn context(epoch: u64) -> Arc<EpochContext> {
    Arc::new(EpochContext {
        epoch: EpochId(epoch),
        batch_timestamp_us: 0,
        watermark: WatermarkView::both(0),
    })
}

fn start_epoch(epoch: u64, units: Vec<(SourceSplit, ReadUnit)>) -> SourceControl {
    SourceControl::StartEpoch {
        context: context(epoch),
        units,
        kind: BarrierKind::Checkpoint,
    }
}

/// Plays its messages, then reports the channel closed.
struct Messages(VecDeque<SourceControl>);

impl ControlInput for Messages {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<SourceControl>, KrishivError>> {
        let message = self.0.pop_front();
        Box::pin(async move { Ok(message) })
    }
}

pub(super) fn clock() -> Arc<dyn Clock> {
    Arc::new(krishiv_exec::TokioClock)
}

fn input(
    messages: impl IntoIterator<Item = SourceControl>,
) -> (EpochSourceInput<Messages>, Arc<UnitSource>) {
    let source = Arc::new(UnitSource::default());
    let dynamic: Arc<dyn StreamSource> = Arc::clone(&source) as Arc<dyn StreamSource>;
    let input = EpochSourceInput::new(dynamic, Messages(messages.into_iter().collect()), clock())
        .with_idle_backoff(Duration::from_millis(1));
    (input, source)
}

/// A frame's short name, with the rows of a `Data`.
fn name(frame: &StreamFrame) -> String {
    match frame {
        StreamFrame::Data(b) => format!("data{:?}", values(b)),
        StreamFrame::Barrier(b) => format!("barrier{}", b.epoch.0),
        StreamFrame::Watermark(w) => format!("wm{}", w.event_time_us),
        StreamFrame::EpochStart(c) => format!("start{}", c.epoch.0),
        StreamFrame::End => "end".into(),
    }
}

/// Reads `input` to its end; the cut after each barrier or end.
async fn drain<I: FrameInput>(
    input: &mut I,
) -> Result<(Vec<String>, Vec<SourceCut>), KrishivError> {
    let mut frames = Vec::new();
    let mut cuts = Vec::new();
    while let Some((edge, frame)) = input.next().await? {
        assert_eq!(edge, 0);
        if matches!(frame, StreamFrame::Barrier(_) | StreamFrame::End) {
            cuts.push(input.barrier_cut());
        }
        frames.push(name(&frame));
    }
    Ok((frames, cuts))
}

fn position(index: u8) -> SourceOffset {
    SourceOffset::new(1, &[index, 1])
}

/// A gap that a unit's reader finds is in the cut of the epoch it read, and in no other.
#[tokio::test]
async fn a_readers_gap_is_in_its_epochs_cut() {
    let (mut input, _source) = input([
        start_epoch(1, vec![unit("a", AFTER_A_GAP, 1, UNIT_END)]),
        start_epoch(2, vec![unit("a", 8, 1, UNIT_END)]),
        SourceControl::End,
    ]);
    let (_, cuts) = drain(&mut input).await.unwrap();
    let gaps: Vec<_> = cuts.into_iter().map(|cut| cut.gaps).collect();
    assert_eq!(gaps, [vec![gap_before(split("a"))], vec![], vec![]]);
}

/// T5, the input: three units in two epochs are all read, each to its end, in order; the input
/// emits each `Barrier(e)` itself, and its cut holds each unit's end.
#[tokio::test]
async fn t5_epoch_batched_source_reads_every_unit_and_emits_its_barriers() {
    let (u0, u1, u2) = (
        unit("a", 0, 2, UNIT_END),
        unit("b", 0, 3, UNIT_END),
        unit("a", 1, 1, UNIT_END),
    );
    let (mut input, source) = input([
        start_epoch(1, vec![u0.clone(), u1.clone()]),
        start_epoch(2, vec![u2.clone()]),
        SourceControl::End,
    ]);
    let (frames, cuts) = drain(&mut input).await.unwrap();
    assert_eq!(
        frames,
        [
            "start1",
            "data[0, 1]",
            "data[0, 1, 2]",
            "barrier1",
            "start2",
            "data[0]",
            "barrier2",
            "end"
        ]
    );
    let with = |(s, u): (SourceSplit, ReadUnit), at| (s, u, at);
    assert_eq!(
        cuts,
        [
            SourceCut {
                positions: vec![with(u0, position(0)), with(u1, position(0))],
                ended_splits: Vec::new(),
                ..SourceCut::default()
            },
            SourceCut {
                positions: vec![with(u2, position(1))],
                ended_splits: Vec::new(),
                ..SourceCut::default()
            },
            SourceCut::default(),
        ]
    );
    let opened = source.opened.lock().unwrap().clone();
    assert_eq!(opened, [("a".into(), 0), ("b".into(), 0), ("a".into(), 1)]);
    assert!(input.next().await.unwrap().is_none(), "nothing after End");
}

/// A split's end is reported once, in the cut of the epoch it ended in; an idle reader is waited
/// for and its watermark hint kept.
#[tokio::test]
async fn a_split_end_goes_into_one_cut_and_an_idle_unit_is_waited_for() {
    let (mut input, _) = input([
        start_epoch(
            1,
            vec![
                unit("a", 0, 1, IDLE_FIRST),
                unit("b", 0, 1, SPLIT_END),
                unit("b", 1, 1, SPLIT_END),
            ],
        ),
        start_epoch(2, vec![unit("a", 1, 1, UNIT_END)]),
        SourceControl::End,
    ]);
    let (frames, cuts) = drain(&mut input).await.unwrap();
    assert_eq!(frames.iter().filter(|f| f.starts_with("data")).count(), 4);
    assert_eq!(cuts[0].ended_splits, [split("b")]);
    assert_eq!(cuts[0].positions.len(), 3);
    assert!(cuts[1].ended_splits.is_empty());
    assert_eq!(input.watermark_hint_us(), Some(5));
}

/// T5, the empty epoch: a task with no unit still emits `EpochStart(e)` and `Barrier(e)` with
/// an empty cut.
#[tokio::test]
async fn t5_a_task_without_units_still_starts_and_ends_each_epoch() {
    let (mut input, source) = input([
        start_epoch(1, Vec::new()),
        start_epoch(2, Vec::new()),
        SourceControl::End,
    ]);
    let (frames, cuts) = drain(&mut input).await.unwrap();
    assert_eq!(frames, ["start1", "barrier1", "start2", "barrier2", "end"]);
    assert!(cuts.iter().all(|c| *c == SourceCut::default()));
    assert!(source.opened.lock().unwrap().is_empty());
}

/// R16 (b): a `Release` between epochs is kept (the newest), not a frame; a `BarrierRequest` is
/// the continuous profile's and the epoch-batched input refuses it.
#[tokio::test]
async fn epoch_batched_input_keeps_releases_and_refuses_barrier_requests() {
    let (mut kept, _) = input([
        SourceControl::Release { epoch: EpochId(4) },
        // It reads only what an epoch assigns, so there is nothing to halt.
        SourceControl::Halt,
        start_epoch(1, Vec::new()),
        SourceControl::Release { epoch: EpochId(2) },
        SourceControl::End,
    ]);
    let (frames, _) = drain(&mut kept).await.unwrap();
    assert_eq!(frames, ["start1", "barrier1", "end"]);
    assert_eq!(kept.released_through(), Some(EpochId(4)));

    let (mut refused, _) = input([barrier_request(1)]);
    let err = drain(&mut refused).await.unwrap_err().to_string();
    assert!(
        err.contains("BarrierRequest EpochId(1) in the epoch-batched"),
        "{err}"
    );
}

fn barrier_request(epoch: u64) -> SourceControl {
    SourceControl::BarrierRequest {
        epoch: EpochId(epoch),
        kind: BarrierKind::EpochOnly,
        next: context(epoch + 1),
        units: Vec::new(),
        empty: Vec::new(),
        at_units_end: false,
    }
}

/// R3 continuous: a `BarrierRequest` becomes `Barrier(e)` then `EpochStart(e+1)`, a `Release` is
/// kept, `End` is `End` and the last frame.
#[tokio::test]
async fn continuous_control_turns_barrier_requests_into_frames() {
    let mut control = ContinuousControl::new(Messages(
        [
            barrier_request(1),
            SourceControl::Release { epoch: EpochId(1) },
            barrier_request(2),
            SourceControl::End,
        ]
        .into(),
    ));
    let (frames, _) = drain(&mut control).await.unwrap();
    assert_eq!(frames, ["barrier1", "start2", "barrier2", "start3", "end"]);
    assert_eq!(control.released_through(), Some(EpochId(1)));
    assert!(format!("{control:?}").contains("last_epoch: Some(EpochId(2))"));
    assert!(control.next().await.unwrap().is_none(), "nothing after End");
}

/// A control channel that closes before `End` lost its coordinator: the task fails, it does not
/// end as if its input were complete.
#[tokio::test]
async fn continuous_control_closed_before_end_is_an_error() {
    let mut control = ContinuousControl::new(Messages([barrier_request(1)].into()));
    let err = drain(&mut control).await.unwrap_err();
    assert!(err.to_string().contains("closed before End"), "{err}");
}

/// A replay planned after a fall-back skips epochs the task never sees: the request that closes
/// epoch 1 opens epoch 4, and the next one closes epoch 4.
#[tokio::test]
async fn continuous_control_follows_a_planned_replay_gap() {
    let over_the_gap = SourceControl::BarrierRequest {
        epoch: EpochId(1),
        kind: BarrierKind::EpochOnly,
        next: context(4),
        units: Vec::new(),
        empty: Vec::new(),
        at_units_end: true,
    };
    let mut control = ContinuousControl::new(Messages(
        [over_the_gap, barrier_request(4), SourceControl::End].into(),
    ))
    .starting_at(context(1));
    let (frames, _) = drain(&mut control).await.unwrap();
    assert_eq!(
        frames,
        ["start1", "barrier1", "start4", "barrier4", "start5", "end"]
    );
}

/// The continuous protocol errors: a `StartEpoch`, an epoch that does not grow, a `next` that is
/// not a later epoch, a request that does not close the epoch `next` opened.
#[tokio::test]
async fn continuous_control_protocol_violations_are_internal_errors() {
    for (messages, needle) in [
        (
            vec![start_epoch(1, Vec::new())],
            "StartEpoch EpochId(1) in the continuous",
        ),
        (
            vec![barrier_request(2), barrier_request(2)],
            "BarrierRequest EpochId(2)",
        ),
        (
            vec![SourceControl::BarrierRequest {
                epoch: EpochId(1),
                kind: BarrierKind::Checkpoint,
                next: context(1),
                units: Vec::new(),
                empty: Vec::new(),
                at_units_end: false,
            }],
            "(next EpochId(1))",
        ),
        (
            vec![barrier_request(1), barrier_request(3)],
            "BarrierRequest EpochId(3)",
        ),
    ] {
        let mut control = ContinuousControl::new(Messages(messages.into()));
        let err = drain(&mut control).await.unwrap_err().to_string();
        assert!(err.contains(needle), "{err}");
    }
}

/// The protocol errors: an epoch that does not grow, a unit of another source or another split,
/// a control input that closes before `End`.
#[tokio::test]
async fn control_protocol_violations_are_internal_errors() {
    let (mut repeat, _) = input([start_epoch(2, Vec::new()), start_epoch(2, Vec::new())]);
    let err = drain(&mut repeat).await.unwrap_err().to_string();
    assert!(err.contains("StartEpoch"), "{err}");

    let (other_source, u) = unit("a", 0, 1, UNIT_END);
    let foreign = SourceSplit {
        source: SourceId(9),
        ..other_source
    };
    let (mut wrong, _) = input([start_epoch(1, vec![(foreign, u.clone())])]);
    let err = drain(&mut wrong).await.unwrap_err().to_string();
    assert!(err.contains("is not one of source"), "{err}");

    let (mut mismatched, _) = input([start_epoch(1, vec![(split("b"), u)])]);
    let err = drain(&mut mismatched).await.unwrap_err().to_string();
    assert!(err.contains("is not one of source"), "{err}");

    let (mut closed, _) = input([start_epoch(1, Vec::new())]);
    let err = drain(&mut closed).await.unwrap_err().to_string();
    assert!(err.contains("closed before End"), "{err}");
}

/// Collects the frames it is sent.
#[derive(Default, Clone)]
struct Sent(Arc<Mutex<Vec<StreamFrame>>>);

impl FrameOutput for Sent {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        self.0.lock().unwrap().push(frame);
        Box::pin(async { Ok(()) })
    }
}

/// Keeps the acks it is handed.
#[derive(Default, Clone)]
struct Acked(Arc<Mutex<Vec<(BarrierAck, AckKind)>>>);

impl AckSink for Acked {
    fn ack(&self, ack: BarrierAck, kind: AckKind) -> BoxFuture<'_, Result<(), KrishivError>> {
        self.0.lock().unwrap().push((ack, kind));
        Box::pin(async { Ok(()) })
    }
}

/// A stream-safe operator that passes its rows on.
struct Pass;

impl Operator for Pass {
    fn name(&self) -> &'static str {
        "pass"
    }
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn local_state(&self, _: &TaskContext) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(()))
    }
    fn execute(&self, input: &Batch, _: &mut LocalState) -> krishiv_exec::Result<OperatorOutput> {
        Ok(OperatorOutput::NeedMoreInput(Some(input.clone())))
    }
    fn finish(&self, _: &mut LocalState) -> krishiv_exec::Result<Option<Batch>> {
        Ok(None)
    }
    fn stream_safe(&self) -> bool {
        true
    }
}

fn exec_context(q: &Arc<krishiv_exec::QueryContext>) -> Arc<TaskContext> {
    let executor =
        krishiv_exec::TokioExecutor::new(&krishiv_exec::ExecutorConfig::default()).unwrap();
    Arc::new(TaskContext::for_stream(
        Arc::clone(q),
        executor,
        krishiv_exec::OperatorId(1),
        "source_test",
    ))
}

fn task_context(partition: u32) -> StreamTaskContext {
    let q = query(pool(1 << 30));
    StreamTaskContext {
        query: krishiv_types::stream::QueryId(1),
        task: krishiv_types::stream::TaskId {
            fragment: 0,
            partition,
        },
        generation: 1,
        writer: crate::WriterId([1; 16]),
        conf: Arc::new(BTreeMap::new()),
        key_groups: 0..128,
        released: crate::ReleasedThrough::default(),
        exec: exec_context(&q),
    }
}

/// Runs a source task (one pass-through operator) over `input`; what it sent and acked.
pub(super) async fn run_source_task<I: FrameInput>(
    input: I,
    partition: u32,
) -> (Vec<StreamFrame>, Vec<(BarrierAck, AckKind)>) {
    let q = query(pool(1 << 30));
    let contexts_query = Arc::clone(&q);
    let step = BarrierStep::new(
        vec![Stage::Stateless(Arc::new(Pass))],
        WatermarkFrom::Record,
        task_context(partition),
        Box::new(move |_, _| Ok(exec_context(&contexts_query))),
    )
    .unwrap();
    let sent = Sent::default();
    let acked = Acked::default();
    let mut task =
        StreamTask::new(input, step, sent.clone(), clock()).with_acks(Box::new(acked.clone()));
    task.run(&q).await.unwrap();
    let frames = sent.0.lock().unwrap().clone();
    let acks = acked.0.lock().unwrap().clone();
    (frames, acks)
}

/// Plays a task's sent frames as one edge of a downstream task.
struct Replay(VecDeque<StreamFrame>);

impl FrameInput for Replay {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        let frame = self.0.pop_front().map(|f| (0, f));
        Box::pin(async move { Ok(frame) })
    }
}

/// T5 end to end: a source task with three units in two epochs and one with no unit both ack
/// every epoch (the first with its units' ends), so the aligner of the task downstream of both
/// passes each barrier once.
#[tokio::test]
async fn t5_both_source_tasks_ack_and_the_aligner_downstream_passes() {
    let (u0, u1, u2) = (
        unit("a", 0, 2, UNIT_END),
        unit("b", 0, 3, SPLIT_END),
        unit("a", 1, 1, UNIT_END),
    );
    let (busy, _) = input([
        start_epoch(1, vec![u0, u1]),
        start_epoch(2, vec![u2]),
        SourceControl::End,
    ]);
    let (empty, _) = input([
        start_epoch(1, Vec::new()),
        start_epoch(2, Vec::new()),
        SourceControl::End,
    ]);
    let (busy_sent, busy_acks) = run_source_task(busy, 0).await;
    let (empty_sent, empty_acks) = run_source_task(empty, 1).await;

    let shape =
        |acks: &[(BarrierAck, AckKind)]| -> Vec<(u64, AckKind, usize, Vec<SourceSplit>, u64)> {
            acks.iter()
                .map(|(a, k)| {
                    (
                        a.epoch.0,
                        *k,
                        a.source_positions.len(),
                        a.ended_splits.clone(),
                        a.rows_in,
                    )
                })
                .collect()
        };
    assert_eq!(
        shape(&busy_acks),
        [
            (1, AckKind::Barrier, 2, vec![split("b")], 5),
            (2, AckKind::Barrier, 1, Vec::new(), 1)
        ]
    );
    assert_eq!(
        shape(&empty_acks),
        [
            (1, AckKind::Barrier, 0, Vec::new(), 0),
            (2, AckKind::Barrier, 0, Vec::new(), 0)
        ]
    );

    let mut aligner = TaskAligner::new(vec![
        Box::new(Replay(busy_sent.into())) as Box<dyn FrameInput>,
        Box::new(Replay(empty_sent.into())),
    ])
    .unwrap();
    let mut seen = Vec::new();
    while let Some((_, frame)) = aligner.next().await.unwrap() {
        if !matches!(frame, StreamFrame::Data(_)) {
            seen.push(name(&frame));
        }
    }
    assert_eq!(seen, ["start1", "barrier1", "start2", "barrier2", "end"]);
}

/// T6 for a source task: a continuous source input's `End` carries its cut, so the ended ack
/// holds the reader's position after the rows sent since the last barrier, and the split its
/// reader ended.
#[tokio::test]
async fn t6_an_ended_source_task_acks_its_position_at_end() {
    let (s, u) = unit("a", 0, 0, SPLIT_END);
    let reader = UnitReader {
        events: [
            SplitEvent::Data(batch(2)),
            SplitEvent::Data(batch(1)),
            SplitEvent::SplitEnd,
        ]
        .into(),
        done: false,
        index: 0,
        gaps: Vec::new(),
    };
    let barrier = StreamFrame::Barrier(BarrierFrame {
        epoch: EpochId(1),
        kind: BarrierKind::Checkpoint,
    });
    // `None`: the control input is pending once, so the reader's next event wins the race.
    let control = Steps(
        [
            Some(StreamFrame::EpochStart(context(1))),
            None,
            Some(barrier),
            Some(StreamFrame::EpochStart(context(2))),
            None,
            None,
            Some(StreamFrame::End),
        ]
        .into(),
    );
    let input = SourceInput::new(reader, control, clock()).with_unit(s.clone(), u.clone());
    let (_, acks) = run_source_task(input, 0).await;
    let shape: Vec<_> = acks
        .iter()
        .map(|(a, k)| {
            (
                a.epoch.0,
                *k,
                a.source_positions.clone(),
                a.ended_splits.clone(),
                a.rows_in,
            )
        })
        .collect();
    assert_eq!(
        shape,
        [
            (
                1,
                AckKind::Barrier,
                vec![(s.clone(), u.clone(), SourceOffset::new(1, &[0, 0]))],
                Vec::new(),
                2
            ),
            (
                2,
                AckKind::Ended,
                vec![(s.clone(), u, position(0))],
                vec![s],
                1
            ),
        ]
    );
}

/// A scripted control input: `Some(frame)` is ready, `None` is pending once (waking itself).
struct Steps(VecDeque<Option<StreamFrame>>);

impl FrameInput for Steps {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        Box::pin(async move {
            loop {
                match self.0.pop_front() {
                    None => return Ok(None),
                    Some(Some(frame)) => return Ok(Some((0, frame))),
                    Some(None) => yield_now().await,
                }
            }
        })
    }
}

/// Pending once, waking itself.
async fn yield_now() {
    let mut yielded = false;
    futures::future::poll_fn(|cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await;
}

/// A control script: `Some(message)` is ready, `None` waits 5 ms (a dropped wait still
/// uses its entry up). The tests pause tokio's time, which [`clock`] reads too, so no wait is real.
struct Script(VecDeque<Option<SourceControl>>);

impl ControlInput for Script {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<SourceControl>, KrishivError>> {
        Box::pin(async move {
            loop {
                match self.0.pop_front() {
                    None => return Ok(None),
                    Some(Some(message)) => return Ok(Some(message)),
                    Some(None) => tokio::time::sleep(Duration::from_millis(5)).await,
                }
            }
        })
    }
}

/// `waits` script waits, then `message`.
fn after(waits: usize, message: SourceControl) -> impl Iterator<Item = Option<SourceControl>> {
    std::iter::repeat_n(None, waits).chain([Some(message)])
}

fn continuous_input(
    units: Vec<(SourceSplit, ReadUnit)>,
    script: impl IntoIterator<Item = Option<SourceControl>>,
) -> (ContinuousSourceInput<Script>, Arc<UnitSource>) {
    let source = Arc::new(UnitSource::default());
    let dynamic: Arc<dyn StreamSource> = Arc::clone(&source) as Arc<dyn StreamSource>;
    let control =
        ContinuousControl::new(Script(script.into_iter().collect())).starting_at(context(1));
    let input = ContinuousSourceInput::new(dynamic, control, units, clock())
        .unwrap()
        .with_idle_backoff(Duration::from_millis(1));
    (input, source)
}

/// R2 task side: the start's units are all read in the first epoch; a unit a `BarrierRequest`
/// assigns is opened after the `EpochStart` that follows it, so its rows fall in that epoch, and
/// from then on its position is in every cut; a split that ended is in one cut, then dropped.
#[tokio::test(start_paused = true)]
async fn r2_a_continuous_input_reads_its_units_and_opens_an_assigned_one_at_the_next_epoch() {
    let (a, b, c) = (
        unit("a", 0, 2, UNIT_END),
        unit("b", 0, 3, SPLIT_END),
        unit("c", 0, 4, UNIT_END),
    );
    let request = SourceControl::BarrierRequest {
        epoch: EpochId(1),
        kind: BarrierKind::Checkpoint,
        next: context(2),
        units: vec![c.clone()],
        empty: Vec::new(),
        at_units_end: false,
    };
    let script = after(8, request)
        .chain(after(8, barrier_request(2)))
        .chain(after(0, SourceControl::Release { epoch: EpochId(1) }))
        .chain(after(0, SourceControl::End));
    let (mut input, source) = continuous_input(vec![a.clone(), b.clone()], script);
    let (frames, cuts) = drain(&mut input).await.unwrap();
    let barrier1 = frames.iter().position(|f| f == "barrier1").unwrap();
    let mut first: Vec<_> = frames[1..barrier1].to_vec();
    first.sort();
    assert_eq!(frames[0], "start1");
    assert_eq!(first, ["data[0, 1, 2]", "data[0, 1]"]);
    assert_eq!(
        frames[barrier1..],
        [
            "barrier1",
            "start2",
            "data[0, 1, 2, 3]",
            "barrier2",
            "start3",
            "end"
        ]
    );
    let with = |(s, u): (SourceSplit, ReadUnit)| (s, u, position(0));
    assert_eq!(
        cuts,
        [
            SourceCut {
                positions: vec![with(a.clone()), with(b)],
                ended_splits: vec![split("b")],
                ..SourceCut::default()
            },
            SourceCut {
                positions: vec![with(a.clone()), with(c.clone())],
                ended_splits: Vec::new(),
                ..SourceCut::default()
            },
            SourceCut {
                positions: vec![with(a), with(c)],
                ended_splits: Vec::new(),
                ..SourceCut::default()
            },
        ]
    );
    let opened = source.opened.lock().unwrap().clone();
    assert_eq!(opened, [("a".into(), 0), ("b".into(), 0), ("c".into(), 0)]);
    assert_eq!(input.splits(), [split("a"), split("c")]);
    assert_eq!(input.released_through(), Some(EpochId(1)));
    assert!(format!("{input:?}").contains("started: true"));
}

/// A continuous input puts a reader's gap in one cut, and its request count, if it has one, in all.
#[tokio::test(start_paused = true)]
async fn a_continuous_cut_has_the_gaps_and_request_counts_of_its_readers() {
    let script = after(20, barrier_request(1)).chain(after(0, SourceControl::End));
    let units = vec![
        unit("a", AFTER_A_GAP, 1, UNIT_END),
        unit("b", 0, 1, UNIT_END),
    ];
    let (mut input, _) = continuous_input(units, script);
    let (_, cuts) = drain(&mut input).await.unwrap();
    let found: Vec<_> = (cuts.into_iter())
        .map(|cut| (cut.gaps, cut.requests))
        .collect();
    let counted = vec![(split("a"), 3)];
    assert_eq!(
        found,
        [
            (vec![gap_before(split("a"))], counted.clone()),
            (vec![], counted)
        ]
    );
}

/// An idle unit waits its backoff alone: another unit is read meanwhile; the idle unit's
/// watermark hint is kept (the lowest over the units that gave one).
#[tokio::test(start_paused = true)]
async fn an_idle_unit_does_not_hold_up_the_others() {
    let script = after(20, barrier_request(1)).chain(after(0, SourceControl::End));
    let (input, _) = continuous_input(
        vec![unit("a", 0, 2, IDLE_FIRST), unit("b", 0, 1, UNIT_END)],
        script,
    );
    let mut input = input.with_idle_backoff(Duration::from_millis(30));
    assert_eq!(input.watermark_hint_us(), None);
    let (frames, _) = drain(&mut input).await.unwrap();
    let at = |name: &str| frames.iter().position(|f| f == name).unwrap();
    assert!(at("data[0]") < at("data[0, 1]"), "{frames:?}");
    assert!(at("data[0, 1]") < at("barrier1"), "{frames:?}");
    assert_eq!(input.watermark_hint_us(), Some(5));
}

/// A slow open holds up neither the open units nor the control input: rows of `a` arrive while
/// `c` opens. The next barrier waits for `c`, so its cut has `c`'s position.
#[tokio::test(start_paused = true)]
async fn a_slow_open_does_not_hold_up_the_open_units_and_the_next_barrier_waits_for_it() {
    let c = unit("c", 0, 3, UNIT_END);
    let request = SourceControl::BarrierRequest {
        epoch: EpochId(1),
        kind: BarrierKind::Checkpoint,
        next: context(2),
        units: vec![c],
        empty: Vec::new(),
        at_units_end: false,
    };
    let script = after(0, request)
        .chain(after(0, SourceControl::Release { epoch: EpochId(1) }))
        .chain(after(8, barrier_request(2)))
        .chain(after(0, SourceControl::End));
    let (input, source) = continuous_input(vec![unit("a", 0, 2, IDLE_FIRST)], script);
    *source.slow.lock().unwrap() = Some(("c".into(), Duration::from_millis(200)));
    let mut input = input.with_idle_backoff(Duration::from_millis(10));
    let (frames, cuts) = drain(&mut input).await.unwrap();
    let at = |name: &str| frames.iter().position(|f| f == name).unwrap();
    assert!(at("start2") < at("data[0, 1]"), "{frames:?}");
    assert!(at("data[0, 1]") < at("barrier2"), "{frames:?}");
    let has_c = |cut: &SourceCut| cut.positions.iter().any(|(s, _, _)| *s == split("c"));
    assert_eq!(
        cuts.iter().map(has_c).collect::<Vec<_>>(),
        [false, true, true]
    );
    assert_eq!(input.released_through(), Some(EpochId(1)));
}

/// A `next` dropped while a unit's reader opens (an edge that loses a race) loses no unit: the
/// next call opens the same unit again, and the epoch's cut still holds it.
#[tokio::test(start_paused = true)]
async fn a_next_dropped_while_a_reader_opens_loses_no_unit() {
    let (a, b) = (unit("a", 0, 2, UNIT_END), unit("b", 0, 3, UNIT_END));
    let (mut input, source) = input([
        start_epoch(1, vec![a.clone(), b.clone()]),
        SourceControl::End,
    ]);
    *source.slow.lock().unwrap() = Some(("a".into(), Duration::from_millis(200)));
    let (_, frame) = input.next().await.unwrap().unwrap();
    assert_eq!(name(&frame), "start1");

    let dropped = tokio::time::timeout(Duration::from_millis(10), input.next()).await;
    assert!(dropped.is_err(), "the reader of `a` was still opening");
    assert_eq!(*source.opened.lock().unwrap(), [("a".to_owned(), 0)]);

    let (frames, cuts) = drain(&mut input).await.unwrap();
    assert_eq!(frames, ["data[0, 1]", "data[0, 1, 2]", "barrier1", "end"]);
    let read: Vec<_> = cuts[0].positions.iter().map(|(s, _, _)| s).collect();
    assert_eq!(read, [&a.0, &b.0]);
    assert_eq!(
        *source.opened.lock().unwrap(),
        [
            ("a".to_owned(), 0),
            ("a".to_owned(), 0),
            ("b".to_owned(), 0)
        ]
    );
}

/// Nothing is read before the first `EpochStart`, and a task without units still starts and
/// ends each epoch.
#[tokio::test(start_paused = true)]
async fn a_continuous_input_without_units_follows_its_control() {
    let script = after(2, barrier_request(1)).chain(after(0, SourceControl::End));
    let (mut input, source) = continuous_input(Vec::new(), script);
    let (frames, cuts) = drain(&mut input).await.unwrap();
    assert_eq!(frames, ["start1", "barrier1", "start2", "end"]);
    assert_eq!(cuts, [SourceCut::default(), SourceCut::default()]);
    assert!(source.opened.lock().unwrap().is_empty());
}

/// The protocol errors: a start unit or an assigned unit of another source, a request that does
/// not close the open epoch.
#[tokio::test(start_paused = true)]
async fn continuous_input_protocol_violations_are_internal_errors() {
    let (s, u) = unit("a", 0, 1, UNIT_END);
    let foreign = (
        SourceSplit {
            source: SourceId(9),
            ..s
        },
        u,
    );
    let source: Arc<dyn StreamSource> = Arc::new(UnitSource::default());
    let control = ContinuousControl::new(Script(VecDeque::new()));
    let err = ContinuousSourceInput::new(source, control, vec![foreign.clone()], clock())
        .unwrap_err()
        .to_string();
    assert!(err.contains("is not one of source"), "{err}");

    let assigning = SourceControl::BarrierRequest {
        epoch: EpochId(1),
        kind: BarrierKind::EpochOnly,
        next: context(2),
        units: vec![foreign],
        empty: Vec::new(),
        at_units_end: false,
    };
    let (mut input, _) = continuous_input(Vec::new(), after(0, assigning));
    let err = drain(&mut input).await.unwrap_err().to_string();
    assert!(err.contains("is not one of source"), "{err}");

    let (mut skipping, _) = continuous_input(Vec::new(), after(0, barrier_request(2)));
    let err = drain(&mut skipping).await.unwrap_err().to_string();
    assert!(err.contains("BarrierRequest EpochId(2)"), "{err}");
}

/// After a refused epoch no barrier follows: the barrier sent before still goes out, then no row
/// leaves the input, so none reaches a writer that no epoch would close.
#[tokio::test(start_paused = true)]
async fn a_halted_continuous_input_hands_on_no_further_row() {
    let units = || vec![unit("a", 0, 3, UNIT_END), unit("b", 0, 3, IDLE_FIRST)];
    let script = after(0, barrier_request(1))
        .chain(after(0, SourceControl::Halt))
        .chain(after(20, SourceControl::End));
    let (mut input, _) = continuous_input(units(), script);
    let (frames, _) = drain(&mut input).await.unwrap();
    assert_eq!(frames, ["start1", "barrier1", "start2", "end"]);

    // The same units without the halt are read in that time.
    let script = after(0, barrier_request(1)).chain(after(20, SourceControl::End));
    let (mut input, _) = continuous_input(units(), script);
    let (frames, _) = drain(&mut input).await.unwrap();
    assert!(frames.iter().any(|f| f.starts_with("data")), "{frames:?}");

    let script = after(0, SourceControl::Halt).chain(after(0, barrier_request(1)));
    let (mut late, _) = continuous_input(units(), script);
    let err = drain(&mut late).await.unwrap_err().to_string();
    assert!(err.contains("BarrierRequest EpochId(1)"), "{err}");
}

/// `barrier_request(epoch)` with `units` for the next epoch.
fn assigning_request(epoch: u64, units: Vec<(SourceSplit, ReadUnit)>, ends: bool) -> SourceControl {
    SourceControl::BarrierRequest {
        epoch: EpochId(epoch),
        kind: BarrierKind::EpochOnly,
        next: context(epoch + 1),
        units,
        empty: Vec::new(),
        at_units_end: ends,
    }
}

/// A halt is read while a barrier waits for a slow open: no row leaves the input after it, and the
/// barrier still goes out with every unit's position.
#[tokio::test(start_paused = true)]
async fn a_halt_behind_a_held_barrier_stops_the_readers_at_once() {
    // `a` backs off 50 ms before its rows; the halt comes at 10 ms, `c` is open at 200 ms.
    let script = || {
        after(
            0,
            assigning_request(1, vec![unit("c", 0, 3, UNIT_END)], false),
        )
        .chain(after(0, barrier_request(2)))
    };
    let run = async |script: Vec<Option<SourceControl>>| {
        let (input, source) = continuous_input(vec![unit("a", 0, 2, IDLE_FIRST)], script);
        *source.slow.lock().unwrap() = Some(("c".into(), Duration::from_millis(200)));
        let mut input = input.with_idle_backoff(Duration::from_millis(50));
        drain(&mut input).await.unwrap()
    };
    let halted = script()
        .chain(after(2, SourceControl::Halt))
        .chain(after(60, SourceControl::End));
    let (frames, cuts) = run(halted.collect()).await;
    assert_eq!(
        frames,
        ["start1", "barrier1", "start2", "barrier2", "start3", "end"]
    );
    let read: Vec<_> = cuts[1].positions.iter().map(|(s, _, _)| s).collect();
    assert_eq!(read, [&split("a"), &split("c")]);

    // Without the halt `a` is read while the barrier waits.
    let (frames, _) = run(script().chain(after(60, SourceControl::End)).collect()).await;
    let at = |name: &str| frames.iter().position(|f| f == name).unwrap();
    assert!(at("data[0, 1]") < at("barrier2"), "{frames:?}");
}

/// After a halt with no barrier held, `End` does not wait for the units not open yet.
#[tokio::test(start_paused = true)]
async fn an_end_after_a_halt_does_not_wait_for_units_to_open() {
    let script = after(0, SourceControl::Halt).chain(after(0, SourceControl::End));
    let units = vec![unit("a", 0, 2, UNIT_END), unit("b", 0, 2, UNIT_END)];
    let (mut input, source) = continuous_input(units, script);
    *source.slow.lock().unwrap() = Some(("a".into(), Duration::from_secs(3_600)));
    let drained = tokio::time::timeout(Duration::from_secs(1), drain(&mut input)).await;
    let (frames, _) = drained.expect("the input hangs").unwrap();
    assert_eq!(frames, ["start1", "end"]);
    assert!(!source.opened.lock().unwrap().iter().any(|(s, _)| s == "b"));
}

/// A replay barrier whose units did not end cannot come after a halt: its cut would be short of the
/// stored one, and nothing is read any more. The input fails and does not hang.
#[tokio::test(start_paused = true)]
async fn a_halt_behind_a_replay_barrier_fails_the_input() {
    let script = after(0, assigning_request(1, Vec::new(), true))
        .chain(after(2, SourceControl::Halt))
        .chain(after(0, SourceControl::End));
    let (input, _) = continuous_input(vec![unit("a", 0, 2, IDLE_FIRST)], script);
    let mut input = input.with_idle_backoff(Duration::from_millis(50));
    let drained = tokio::time::timeout(Duration::from_secs(1), drain(&mut input)).await;
    let error = drained.expect("the input hangs").unwrap_err().to_string();
    assert!(error.contains("halted before epoch 1"), "{error}");

    // Units that ended before it: the barrier went out.
    let script = after(0, assigning_request(1, Vec::new(), true))
        .chain(after(4, SourceControl::Halt))
        .chain(after(0, SourceControl::End));
    let (mut input, _) = continuous_input(vec![unit("a", 0, 2, UNIT_END)], script);
    let (frames, _) = drain(&mut input).await.unwrap();
    assert_eq!(
        frames,
        ["start1", "data[0, 1]", "barrier1", "start2", "end"]
    );
}

/// The requests read while a replay barrier is held wait behind it, each with its own units.
#[tokio::test(start_paused = true)]
async fn requests_behind_a_held_barrier_keep_their_order() {
    let (b, c) = (unit("b", 0, 1, UNIT_END), unit("c", 0, 3, UNIT_END));
    let script = after(0, assigning_request(1, vec![b], true))
        .chain(after(0, assigning_request(2, vec![c], true)))
        .chain(after(0, barrier_request(3)))
        .chain(after(20, SourceControl::End));
    let (mut input, _) = continuous_input(vec![unit("a", 0, 2, IDLE_FIRST)], script);
    let (frames, cuts) = drain(&mut input).await.unwrap();
    let expected = [
        "start1",
        "data[0, 1]",
        "barrier1",
        "start2",
        "data[0]",
        "barrier2",
        "start3",
    ];
    assert_eq!(frames[..7], expected);
    let splits =
        |cut: &SourceCut| -> Vec<_> { cut.positions.iter().map(|(s, _, _)| s.clone()).collect() };
    let cuts: Vec<_> = cuts.iter().map(splits).collect();
    assert_eq!(cuts[..3], [[split("a")], [split("b")], [split("c")]]);
}

/// R10 replay, task side: an `at_units_end` request is held until every unit open in the epoch
/// ended, though it arrives before any row; its cut holds each unit's end, then the units that
/// ended are dropped; the unit it assigns is read from the next epoch on. A timer's request
/// (`false`) closes the epoch at once.
#[tokio::test(start_paused = true)]
async fn r10_a_replay_barrier_waits_for_the_epochs_units_to_end() {
    let (a, b, c) = (
        unit("a", 0, 3, UNIT_END),
        unit("b", 0, 2, SPLIT_END),
        unit("c", 0, 1, UNIT_END),
    );
    let replay = SourceControl::BarrierRequest {
        epoch: EpochId(1),
        kind: BarrierKind::EpochOnly,
        next: context(2),
        units: vec![c.clone()],
        empty: Vec::new(),
        at_units_end: true,
    };
    // The waits also run while the first barrier is held; the second comes after `c` ended.
    let script = after(0, replay)
        .chain(after(20, barrier_request(2)))
        .chain(after(0, SourceControl::End));
    let (mut input, _) = continuous_input(vec![a.clone(), b.clone()], script);
    let (frames, cuts) = drain(&mut input).await.unwrap();
    let barrier1 = frames.iter().position(|f| f == "barrier1").unwrap();
    let mut first: Vec<_> = frames[1..barrier1].to_vec();
    first.sort();
    assert_eq!(first, ["data[0, 1, 2]", "data[0, 1]"]);
    assert_eq!(
        frames[barrier1..],
        ["barrier1", "start2", "data[0]", "barrier2", "start3", "end"]
    );
    let with = |(s, u): (SourceSplit, ReadUnit)| (s, u, position(0));
    assert_eq!(
        cuts,
        [
            SourceCut {
                positions: vec![with(a), with(b)],
                ended_splits: vec![split("b")],
                ..SourceCut::default()
            },
            SourceCut {
                positions: vec![with(c.clone())],
                ended_splits: Vec::new(),
                ..SourceCut::default()
            },
            SourceCut {
                positions: vec![with(c)],
                ended_splits: Vec::new(),
                ..SourceCut::default()
            },
        ]
    );
    assert_eq!(input.splits(), [split("c")]);

    // The same request from the timer closes epoch 1 before any row.
    let (a, b) = (unit("a", 0, 3, UNIT_END), unit("b", 0, 2, SPLIT_END));
    let script = after(0, barrier_request(1)).chain(after(8, SourceControl::End));
    let (mut input, _) = continuous_input(vec![a, b], script);
    let (frames, _) = drain(&mut input).await.unwrap();
    assert_eq!(frames[..3], ["start1", "barrier1", "start2"]);
}
