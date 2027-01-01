// SPDX-License-Identifier: Apache-2.0
//! Tests of the watermark assigner: the merge over the splits of a task, the frames a continuous
//! source task sends, and a start from a checkpoint whose splits were at different watermarks.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use futures::future::{BoxFuture, pending};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{
    BarrierKind, EpochAligner, InputState, StreamFrame, WatermarkFrame,
};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, SourceId, SourceOffset, SourceSplit, SplitId, WatermarkId};

use super::source_tests::{clock, context, run_source_task, split};
use super::{
    ContinuousControl, ContinuousSourceInput, ControlInput, SourceControl, WatermarkAssigner,
    ended_watermark_of, split_watermarks_of,
};
use crate::ack::BarrierAck;
use crate::coordinator::watermark::{TaskAck, WatermarkTracker};
use crate::future_rows::{EventTimeGuard, FutureRowsAction, FutureRowsPolicy};
use crate::late::EventTimeColumn;
use crate::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};

const S: i64 = 1_000_000;
const NONE: i64 = i64::MIN;
const ID: WatermarkId = WatermarkId(4);
use InputState::{Active, Idle, Paused};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
    ]))
}

/// Rows with these event times, microseconds.
fn rows(times: &[Option<i64>]) -> Batch {
    let numbers: Int64Array = (0i64..).take(times.len()).map(Some).collect();
    let times = TimestampMicrosecondArray::from(times.to_vec());
    Batch::new(RecordBatch::try_new(schema(), vec![Arc::new(numbers), Arc::new(times)]).unwrap())
}

/// An assigner one second behind the event times.
fn assigner(action: Option<FutureRowsAction>) -> WatermarkAssigner {
    let guard = EventTimeGuard {
        watermark: ID,
        column: EventTimeColumn::Timestamp(1),
        policy: action.map(|action| FutureRowsPolicy {
            max_ahead: Duration::from_secs(60),
            action,
        }),
    };
    WatermarkAssigner::new(guard, 1_000)
}

/// An assigner that reads the splits `names`.
fn reading(names: &[&str]) -> WatermarkAssigner {
    let mut assigner = assigner(None);
    assign(&mut assigner, names);
    assigner
}

fn assign(assigner: &mut WatermarkAssigner, names: &[&str]) {
    let splits: Vec<_> = names.iter().map(|name| split(name)).collect();
    assigner.start_epoch(0, &splits);
}

/// `name` gives a row at `seconds`.
fn see(assigner: &mut WatermarkAssigner, name: &str, seconds: i64) {
    let batch = rows(&[Some(seconds * S)]);
    assigner.observe(&split(name), &batch).unwrap();
}

fn frame(event_time_us: i64, state: InputState) -> Option<WatermarkFrame> {
    Some(WatermarkFrame {
        event_time_us,
        state,
    })
}

#[test]
fn the_slowest_split_sets_the_watermark() {
    let mut w = reading(&["a", "b"]);
    see(&mut w, "a", 100);
    assert_eq!(w.take_frame(), None, "`b` has no event time yet");
    assert_eq!(w.watermark(), (ID, NONE, Active));
    see(&mut w, "b", 11);
    assert_eq!(w.take_frame(), frame(10 * S, Active));
    assert_eq!(w.take_frame(), None, "a value is sent once");
    see(&mut w, "a", 200);
    assert_eq!(w.take_frame(), None);
    see(&mut w, "b", 5);
    assert_eq!(w.take_frame(), None, "a split never goes back");
    see(&mut w, "b", 300);
    assert_eq!(w.take_frame(), frame(199 * S, Active));
    assert_eq!(
        w.split_watermarks(),
        [(split("a"), 199 * S, Active), (split("b"), 299 * S, Active)]
    );
}

/// The largest event time of a batch counts, floored to a millisecond (also before 1970); nulls
/// do not count, and a batch of nulls leaves the split without a value.
#[test]
fn a_value_is_the_largest_event_time_in_whole_milliseconds_minus_the_delay() {
    let mut w = reading(&["a"]);
    w.observe(&split("a"), &rows(&[None, None])).unwrap();
    assert_eq!(w.watermark(), (ID, NONE, Active));
    w.observe(&split("a"), &rows(&[Some(-5_000), None, Some(-1)]))
        .unwrap();
    assert_eq!(w.take_frame(), frame(-1_000 - S, Active));
    w.observe(&split("a"), &rows(&[Some(3 * S + 1_999), Some(2 * S)]))
        .unwrap();
    assert_eq!(w.take_frame(), frame(2 * S + 1_000, Active));
}

#[test]
fn a_split_assigned_late_holds_the_watermark_and_never_lowers_it() {
    let mut w = reading(&["a"]);
    see(&mut w, "a", 20);
    assert_eq!(w.take_frame(), frame(19 * S, Active));
    assign(&mut w, &["b"]);
    see(&mut w, "a", 50);
    assert_eq!(w.take_frame(), None, "`b` has no event time yet");
    see(&mut w, "b", 3);
    assert_eq!(w.take_frame(), None, "`b` is behind the value sent");
    assert_eq!(w.watermark(), (ID, 19 * S, Active));
    see(&mut w, "b", 40);
    assert_eq!(w.take_frame(), frame(39 * S, Active));
    // Another unit of a split that is read already changes nothing.
    assign(&mut w, &["b"]);
    assert_eq!(w.watermark(), (ID, 39 * S, Active));
}

#[test]
fn an_idle_split_holds_the_watermark_back_unless_a_timeout_is_set() {
    let start = Instant::now();
    let at = |seconds| start + Duration::from_secs(seconds);
    let mut w = reading(&["a", "b"]);
    see(&mut w, "a", 20);
    w.found_nothing(&split("b"), start, at(1_000_000));
    assert_eq!(w.take_frame(), None, "off by default");

    let mut w = w.with_idle_after(Duration::from_secs(10));
    w.found_nothing(&split("b"), start, at(9));
    assert_eq!(w.take_frame(), None);
    w.found_nothing(&split("b"), start, at(10));
    assert_eq!(w.take_frame(), frame(19 * S, Active));
    // With every split idle the task says so, and keeps its value.
    w.found_nothing(&split("a"), start, at(10));
    assert_eq!(w.take_frame(), frame(19 * S, Idle));
    // A row makes its split count again, without lowering the watermark.
    see(&mut w, "b", 5);
    assert_eq!(w.take_frame(), frame(19 * S, Active));
    assert_eq!(
        w.split_watermarks(),
        [(split("a"), 19 * S, Idle), (split("b"), 4 * S, Active)]
    );
}

#[test]
fn a_split_that_ended_no_longer_counts() {
    let mut w = reading(&["a", "b"]);
    see(&mut w, "a", 20);
    see(&mut w, "b", 5);
    assert_eq!(w.take_frame(), frame(4 * S, Active));
    w.end_split(&split("b"));
    assert_eq!(w.take_frame(), frame(19 * S, Active));
    // Its value stays in the acks: the manifest needs it at a restart.
    assert_eq!(
        w.split_watermarks(),
        [(split("a"), 19 * S, Active), (split("b"), 4 * S, Idle)]
    );
    w.end_split(&split("a"));
    assert_eq!(w.take_frame(), frame(19 * S, Idle));
    assert_eq!(
        w.split_watermarks(),
        [(split("a"), 19 * S, Idle), (split("b"), 4 * S, Idle)]
    );
    // A slow split that ends last does not hide the value of a fast one.
    let mut w = reading(&["a", "b"]);
    see(&mut w, "a", 20);
    w.end_split(&split("a"));
    assert_eq!(w.take_frame(), None);
    w.end_split(&split("b"));
    assert_eq!(w.take_frame(), frame(19 * S, Idle));
}

#[test]
fn a_task_without_splits_is_idle() {
    let mut w = reading(&[]);
    assert_eq!(w.take_frame(), frame(NONE, Idle));
    assign(&mut w, &["a"]);
    assert_eq!(w.take_frame(), frame(NONE, Active));
}

/// A row in 2099 would move the watermark there for good: the guard's policy says what it counts
/// as, from the timestamp of its epoch.
#[test]
fn a_future_row_counts_as_the_policy_says() {
    let now = 1_798_156_800 * S;
    let mixed = rows(&[Some(now), Some(4_070_908_800 * S)]);
    for (action, expected) in [
        (None, 4_070_908_800 * S - S),
        (Some(FutureRowsAction::Ignore), now - S),
        (Some(FutureRowsAction::SideOutput), now - S),
        (Some(FutureRowsAction::Cap), now + 60 * S - S),
    ] {
        let mut w = assigner(action);
        w.start_epoch(now, &[split("a")]);
        w.observe(&split("a"), &mixed).unwrap();
        assert_eq!(w.take_frame(), frame(expected, Active), "{action:?}");
    }
}

#[test]
fn seeds_are_used_by_the_task_that_reads_the_split() {
    let seeds = BTreeMap::from([
        (split("a"), (19 * S, Active)),
        (split("b"), (4 * S, Idle)),
        (split("c"), (2 * S, Paused)),
        (split("other"), (S, Active)),
    ]);
    let mut w = assigner(None).with_seeds(split("a").source, seeds, &BTreeMap::new(), 1);
    assign(&mut w, &["a", "b"]);
    assert_eq!(w.take_frame(), frame(19 * S, Active), "`b` stays idle");
    assign(&mut w, &["c"]);
    assert_eq!(w.take_frame(), frame(19 * S, Paused));
    see(&mut w, "c", 30);
    assert_eq!(w.take_frame(), frame(19 * S, Active));
    // A seed is used once: a split that ended and is read again starts without a value.
    w.end_split(&split("a"));
    assign(&mut w, &["a"]);
    let values = w.split_watermarks();
    assert!(values.contains(&(split("a"), NONE, Active)));
    assert_eq!(values.len(), 3, "each split once: {values:?}");
}

/// The ended splits of another source have nothing to do with this task's rows.
#[test]
fn only_the_ended_splits_of_the_source_count_at_a_start() {
    let source = split("a").source;
    let other = SourceSplit {
        source: SourceId(source.0 + 1),
        split: split("a").split,
    };
    let seeds = BTreeMap::from([
        (split("a"), (19 * S, Idle)),
        (split("b"), (4 * S, Active)),
        (other.clone(), (90 * S, Idle)),
    ]);
    let ended = BTreeMap::from([
        (source, vec![split("a").split]),
        (other.source, vec![other.split]),
    ]);
    let mut w = assigner(None).with_seeds(source, seeds, &ended, 1);
    assign(&mut w, &["b"]);
    assert_eq!(w.take_frame(), frame(4 * S, Active));
    w.end_split(&split("b"));
    assert_eq!(w.take_frame(), frame(19 * S, Idle));
}

/// The watermark downstream of `tasks`, each of which sends its frame if it has one.
fn merged(
    aligner: &mut EpochAligner,
    tasks: &mut [&mut WatermarkAssigner],
) -> Option<(i64, InputState)> {
    for (input, task) in tasks.iter_mut().enumerate() {
        if let Some(frame) = task.take_frame() {
            aligner
                .accept(input, StreamFrame::Watermark(frame))
                .unwrap();
        }
    }
    let mut last = None;
    while let Some((_, frame)) = aligner.pop() {
        if let StreamFrame::Watermark(w) = frame {
            last = Some((w.event_time_us, w.state));
        }
    }
    last
}

/// `a` ended at 19 s before the stop, in a task of its own. The task of `b`, idle at 4 s, does not
/// take that value over: `b` holds the watermark back again once it has rows, so they are not late.
/// When all are idle or have ended, the value is 19 s, as without the stop.
#[test]
fn the_value_of_a_split_that_ended_does_not_move_another_task() {
    let source = split("a").source;
    let seeds = BTreeMap::from([
        (split("a"), (19 * S, Idle)),
        (split("b"), (4 * S, Idle)),
        (split("c"), (5 * S, Active)),
    ]);
    let ended = BTreeMap::from([(source, vec![split("a").split])]);
    let task = |names: &[&str]| {
        let mut w = assigner(None).with_seeds(source, seeds.clone(), &ended, 3);
        assign(&mut w, names);
        w
    };
    let (mut none, mut b, mut c) = (task(&[]), task(&["b"]), task(&["c"]));
    assert_eq!(b.watermark(), (ID, 4 * S, Idle));
    let mut aligner = EpochAligner::new("test", 3)
        .unwrap()
        .with_ended_watermark(ended_watermark_of(source, &seeds, &ended));
    for input in 0..3 {
        aligner
            .accept(input, StreamFrame::EpochStart(context(1)))
            .unwrap();
    }
    let mut now = |tasks: &mut [&mut WatermarkAssigner]| merged(&mut aligner, tasks);
    assert_eq!(now(&mut [&mut none, &mut b, &mut c]), Some((5 * S, Active)));
    see(&mut b, "b", 7);
    see(&mut c, "c", 19);
    assert_eq!(
        now(&mut [&mut none, &mut b, &mut c]),
        Some((6 * S, Active)),
        "`c` is at 18 s, and a row of `b` at 8 s is not late"
    );
    b.end_split(&split("b"));
    c.end_split(&split("c"));
    assert_eq!(now(&mut [&mut none, &mut b, &mut c]), Some((19 * S, Idle)));
}

#[test]
fn rows_of_a_split_that_is_not_read_are_an_internal_error() {
    let err = reading(&["a"])
        .observe(&split("b"), &rows(&[Some(S)]))
        .unwrap_err()
        .to_string();
    assert!(err.contains("which is not read"), "{err}");
}

/// One step of a run. The readers and the control input share the list and take a step only when it
/// is the first one, so the order of rows and barriers is fixed.
#[derive(Debug, Clone)]
enum Step {
    /// The split gives a row at this second.
    Row(&'static str, i64),
    /// The split has nothing for this many reads.
    Quiet(&'static str, u32),
    /// The split gives this many batches without rows, a millisecond apart.
    Empty(&'static str, u32),
    /// The split ends.
    SplitEnd(&'static str),
    /// The open epoch ends; the next one also reads these splits.
    Barrier(&'static [&'static str]),
    Stop,
}

type Steps = Arc<Mutex<VecDeque<Step>>>;

/// The unit `name`: the only one of the split `name`, or the second one of `b` for `b#1`.
fn unit(name: &str) -> (SourceSplit, ReadUnit) {
    let (of, index) = name.split_once('#').unwrap_or((name, "0"));
    let split = split(of);
    let unit = ReadUnit {
        split: split.split.clone(),
        index: index.parse().unwrap(),
        version: 1,
        descriptor: Arc::from(name.as_bytes()),
    };
    (split, unit)
}

struct StepControl {
    steps: Steps,
    epoch: u64,
}

impl ControlInput for StepControl {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<SourceControl>, KrishivError>> {
        Box::pin(async move {
            let step = {
                let mut steps = self.steps.lock().unwrap();
                match steps.front() {
                    Some(Step::Barrier(_) | Step::Stop) => steps.pop_front(),
                    _ => None,
                }
            };
            match step {
                Some(Step::Barrier(assigned)) => {
                    let epoch = self.epoch;
                    self.epoch += 1;
                    Ok(Some(SourceControl::BarrierRequest {
                        epoch: EpochId(epoch),
                        kind: BarrierKind::Checkpoint,
                        next: context(self.epoch),
                        units: assigned.iter().map(|name| unit(name)).collect(),
                        at_units_end: false,
                    }))
                }
                Some(_) => Ok(Some(SourceControl::End)),
                // A reader has the first step; the input asks again after it.
                None => pending().await,
            }
        })
    }
}

struct StepReader {
    steps: Steps,
    name: String,
}

impl SplitReader for StepReader {
    fn next(&mut self) -> BoxFuture<'_, krishiv_exec::Result<SplitEvent>> {
        Box::pin(async move {
            let empty = matches!(
                self.steps.lock().unwrap().front(),
                Some(Step::Empty(name, _)) if *name == self.name
            );
            if empty {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let event = {
                let mut steps = self.steps.lock().unwrap();
                match steps.front_mut() {
                    Some(Step::Row(name, seconds)) if *name == self.name => {
                        let batch = rows(&[Some(*seconds * S)]);
                        steps.pop_front();
                        Some(SplitEvent::Data(batch))
                    }
                    Some(Step::Quiet(name, reads)) if *name == self.name => {
                        *reads -= 1;
                        if *reads == 0 {
                            steps.pop_front();
                        }
                        Some(SplitEvent::Idle)
                    }
                    Some(Step::Empty(name, batches)) if *name == self.name => {
                        *batches -= 1;
                        if *batches == 0 {
                            steps.pop_front();
                        }
                        Some(SplitEvent::Data(rows(&[])))
                    }
                    Some(Step::SplitEnd(name)) if *name == self.name => {
                        steps.pop_front();
                        Some(SplitEvent::SplitEnd)
                    }
                    _ => None,
                }
            };
            match event {
                Some(event) => Ok(event),
                None => pending().await,
            }
        })
    }

    fn position(&self) -> SourceOffset {
        SourceOffset::new(1, &[])
    }
}

#[derive(Debug)]
struct StepSource(Steps);

impl StreamSource for StepSource {
    fn id(&self) -> SourceId {
        split("a").source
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
        let reader: Box<dyn SplitReader> = Box::new(StepReader {
            steps: Arc::clone(&self.0),
            name: String::from_utf8(unit.descriptor.to_vec()).unwrap(),
        });
        Box::pin(async move { Ok(reader) })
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

/// Runs the source task `partition` from `epoch` over `steps`: the frames it sent, by name, and
/// its acks.
async fn run(
    partition: u32,
    epoch: u64,
    splits: &[&str],
    assigner: WatermarkAssigner,
    steps: &[Step],
) -> (Vec<String>, Vec<BarrierAck>) {
    let steps: Steps = Arc::new(Mutex::new(steps.iter().cloned().collect()));
    let control = StepControl {
        steps: Arc::clone(&steps),
        epoch,
    };
    let input = ContinuousSourceInput::new(
        Arc::new(StepSource(Arc::clone(&steps))),
        ContinuousControl::new(control).starting_at(context(epoch)),
        splits.iter().map(|name| unit(name)).collect(),
        clock(),
    )
    .unwrap()
    .with_idle_backoff(Duration::from_millis(1))
    .with_watermark(assigner);
    let (frames, acks) = run_source_task(input, partition).await;
    assert!(steps.lock().unwrap().is_empty(), "every step was taken");
    (
        frames.iter().map(name).collect(),
        acks.into_iter().map(|(ack, _)| ack).collect(),
    )
}

fn name(frame: &StreamFrame) -> String {
    match frame {
        StreamFrame::Data(batch) => {
            let times = batch.data().column(1);
            let times = times
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            format!("row {}", times.value(0) / S)
        }
        StreamFrame::Barrier(b) => format!("barrier {}", b.epoch.0),
        StreamFrame::Watermark(w) if w.event_time_us == NONE => format!("none {:?}", w.state),
        StreamFrame::Watermark(w) => format!("watermark {} {:?}", w.event_time_us / S, w.state),
        StreamFrame::EpochStart(c) => format!("start {}", c.epoch.0),
        StreamFrame::End => "end".into(),
    }
}

/// The frame follows the rows that changed the value and precedes the barrier that closes their
/// epoch, whose ack holds the value and the one of each split. A split assigned at a barrier counts
/// from the next epoch on, and one that ended no longer does.
#[tokio::test(start_paused = true)]
async fn a_task_sends_its_watermark_between_the_rows_and_the_barrier() {
    use Step::{Barrier, Row, SplitEnd, Stop};
    let steps = [
        Row("a", 20),
        Row("b", 5),
        Barrier(&["c"]),
        Row("a", 30),
        SplitEnd("b"),
        Row("c", 9),
        Row("c", 26),
        Barrier(&[]),
        Stop,
    ];
    let (frames, acks) = run(0, 1, &["a", "b"], assigner(None), &steps).await;
    assert_eq!(
        frames,
        [
            "start 1",
            "row 20",
            "row 5",
            "watermark 4 Active",
            "barrier 1",
            "start 2",
            "row 30",
            "row 9",
            "watermark 8 Active",
            "row 26",
            "watermark 25 Active",
            "barrier 2",
            "start 3",
            "end",
        ]
    );
    assert_eq!(acks[0].watermarks, [(ID, 4 * S, Active)]);
    assert_eq!(
        acks[0].split_watermarks,
        [(split("a"), 19 * S, Active), (split("b"), 4 * S, Active)]
    );
    assert_eq!(acks[1].watermarks, [(ID, 25 * S, Active)]);
    assert_eq!(acks[1].ended_splits, [split("b")]);
    assert_eq!(
        acks[1].split_watermarks,
        [
            (split("a"), 29 * S, Active),
            (split("c"), 25 * S, Active),
            (split("b"), 4 * S, Idle)
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_task_without_splits_says_it_is_idle_before_its_first_barrier() {
    let steps = [Step::Barrier(&[]), Step::Stop];
    let (frames, acks) = run(0, 1, &[], assigner(None), &steps).await;
    assert_eq!(
        frames,
        ["start 1", "none Idle", "barrier 1", "start 2", "end"]
    );
    assert_eq!(acks[0].watermarks, [(ID, NONE, Idle)]);
}

/// The time without rows counts over several reads, and only with a timeout set.
#[tokio::test(start_paused = true)]
async fn a_quiet_split_stops_counting_after_the_timeout() {
    use Step::{Barrier, Quiet, Row, Stop};
    let steps = [
        Row("a", 10),
        Quiet("b", 40),
        Row("b", 5),
        Row("a", 12),
        Row("b", 20),
        Barrier(&[]),
        Stop,
    ];
    let timeout = assigner(None).with_idle_after(Duration::from_millis(20));
    let (frames, _) = run(0, 1, &["a", "b"], timeout, &steps).await;
    assert_eq!(
        frames[..8],
        [
            "start 1",
            "row 10",
            "watermark 9 Active",
            "row 5",
            "row 12",
            "row 20",
            "watermark 11 Active",
            "barrier 1",
        ]
    );
    let (frames, _) = run(0, 1, &["a", "b"], assigner(None), &steps).await;
    assert_eq!(
        frames[..8],
        [
            "start 1",
            "row 10",
            "row 5",
            "watermark 4 Active",
            "row 12",
            "row 20",
            "watermark 11 Active",
            "barrier 1",
        ]
    );
}

/// A split of two units is idle when both found nothing for the whole time. One that waits inside
/// its read may be about to give rows.
#[tokio::test(start_paused = true)]
async fn a_split_is_idle_only_while_each_of_its_units_finds_nothing() {
    use Step::{Barrier, Quiet, Row, Stop};
    let end = [Row("b", 5), Barrier(&[]), Stop];
    let task = |middle: Vec<Step>| {
        let steps = [&[Row("a", 10)], &middle[..], &end[..]].concat();
        let timeout = assigner(None).with_idle_after(Duration::from_millis(20));
        async move { run(0, 1, &["a", "b", "b#1"], timeout, &steps).await.0 }
    };
    // `b` looks once, then waits inside its read while `b#1` finds nothing for 60 ms.
    let waiting = task(vec![Quiet("b", 1), Quiet("b#1", 60)]).await;
    assert_eq!(
        waiting[..5],
        [
            "start 1",
            "row 10",
            "row 5",
            "watermark 4 Active",
            "barrier 1"
        ]
    );
    // Both look in turn.
    let turns = (0..60).flat_map(|_| [Quiet("b", 1), Quiet("b#1", 1)]);
    let both = task(turns.collect()).await;
    assert_eq!(
        both[..5],
        [
            "start 1",
            "row 10",
            "watermark 9 Active",
            "row 5",
            "barrier 1"
        ]
    );
}

/// Batches without rows do not keep a split from becoming idle (the operator chain drops them, so no frame shows them).
#[tokio::test(start_paused = true)]
async fn a_split_with_only_empty_batches_becomes_idle() {
    use Step::{Barrier, Empty, Row, Stop};
    let steps = [
        Row("a", 10),
        Empty("b", 40),
        Row("b", 5),
        Barrier(&[]),
        Stop,
    ];
    let timeout = assigner(None).with_idle_after(Duration::from_millis(20));
    let (frames, _) = run(0, 1, &["a", "b"], timeout, &steps).await;
    assert_eq!(
        frames[..5],
        [
            "start 1",
            "row 10",
            "watermark 9 Active",
            "row 5",
            "barrier 1"
        ]
    );
}

/// Folds the acks of an epoch as the coordinator does.
fn fold(tracker: &mut WatermarkTracker, acks: &[&BarrierAck]) -> i64 {
    let acks: Vec<_> = acks
        .iter()
        .map(|ack| TaskAck { ack, ended: false })
        .collect();
    tracker.observe(&acks).unwrap();
    tracker.global_ms()
}

/// A query stopped at a checkpoint with its splits at different watermarks goes on as if it had not
/// stopped, also when its splits are read by other tasks than before. `a` was at 19 s and gives only
/// an older row after the start: without its seed it would hold the watermark at 7 s.
#[tokio::test(start_paused = true)]
async fn a_restart_takes_each_split_up_at_its_own_watermark() {
    use Step::{Barrier, Row, Stop};
    let before = [Row("a", 10), Row("b", 5), Row("a", 20), Barrier(&[])];
    let after = [Row("b", 7), Row("a", 8), Row("b", 30), Barrier(&[]), Stop];
    let whole = [&before[..], &after[..]].concat();
    let (frames, acks) = run(0, 1, &["a", "b"], assigner(None), &whole).await;
    let mut tracker = WatermarkTracker::continuous([ID]);
    assert_eq!(fold(&mut tracker, &[&acks[0]]), 4_000);
    let at_checkpoint = tracker.clone();
    assert_eq!(fold(&mut tracker, &[&acks[1]]), 19_000);

    let stopped = [&before[..], &[Stop]].concat();
    let (_, first) = run(0, 1, &["a", "b"], assigner(None), &stopped).await;
    assert_eq!(first[0].split_watermarks, acks[0].split_watermarks);
    let (none, ended) = (BTreeMap::new(), BTreeSet::new());
    let seeds = split_watermarks_of(&none, &ended, [&first[0]]).unwrap();
    assert_eq!(
        seeds,
        BTreeMap::from([
            (split("a"), (19 * S, Active)),
            (split("b"), (4 * S, Active))
        ])
    );

    // One task reads both splits again. It repeats the value it stopped at, then sends the same.
    let seeded = || {
        assigner(None)
            .with_seeds(split("a").source, seeds.clone(), &BTreeMap::new(), 1)
            .with_floor(at_checkpoint.global_ms() * 1_000)
    };
    let (again, second) = run(0, 2, &["a", "b"], seeded(), &after).await;
    let start = frames.iter().position(|f| f == "start 2").unwrap();
    assert_eq!(again[..2], ["start 2", "watermark 4 Active"]);
    assert_eq!(again[2..], frames[start + 1..]);
    assert_eq!(second[0].watermarks, acks[1].watermarks);
    assert_eq!(second[0].split_watermarks, acks[1].split_watermarks);
    let mut restarted = at_checkpoint.clone();
    assert_eq!(fold(&mut restarted, &[&second[0]]), 19_000);

    // Each split has a task of its own.
    let (_, a) = run(0, 2, &["a"], seeded(), &[Row("a", 8), Barrier(&[]), Stop]).await;
    let only_b = [Row("b", 7), Row("b", 30), Barrier(&[]), Stop];
    let (_, b) = run(1, 2, &["b"], seeded(), &only_b).await;
    let mut moved = at_checkpoint.clone();
    assert_eq!(fold(&mut moved, &[&a[0], &b[0]]), 19_000);
    let together = split_watermarks_of(&seeds, &ended, [&a[0], &b[0]]).unwrap();
    assert_eq!(
        together,
        split_watermarks_of(&seeds, &ended, [&acks[1]]).unwrap()
    );

    // Two acks with one split: one of them is old.
    let err = split_watermarks_of(&seeds, &ended, [&a[0], &second[0]])
        .unwrap_err()
        .to_string();
    assert!(err.contains("two tasks acked"), "{err}");
}

/// `b` is assigned when the task is at 19 s, and is behind it at the checkpoint. Its value is the
/// lowest of the splits, but not what the task had sent.
#[tokio::test(start_paused = true)]
async fn a_restart_does_not_go_below_the_watermark_that_was_sent() {
    use Step::{Barrier, Row, Stop};
    let steps = [
        Row("a", 20),
        Barrier(&["b"]),
        Row("b", 5),
        Barrier(&[]),
        Stop,
    ];
    let (_, acks) = run(0, 1, &["a"], assigner(None), &steps).await;
    assert_eq!(acks[1].watermarks, [(ID, 19 * S, Active)]);
    let mut tracker = WatermarkTracker::continuous([ID]);
    assert_eq!(fold(&mut tracker, &[&acks[0]]), 19_000);
    assert_eq!(fold(&mut tracker, &[&acks[1]]), 19_000);
    let (none, ended) = (BTreeMap::new(), BTreeSet::new());
    let seeds = split_watermarks_of(&none, &ended, [&acks[1]]).unwrap();
    assert_eq!(seeds[&split("b")], (4 * S, Active));

    let start = assigner(None)
        .with_seeds(split("a").source, seeds, &BTreeMap::new(), 1)
        .with_floor(tracker.global_ms() * 1_000);
    let after = [Row("b", 6), Row("b", 40), Barrier(&[]), Stop];
    let (frames, acks) = run(0, 3, &["a", "b"], start, &after).await;
    assert_eq!(
        frames[..5],
        [
            "start 3",
            "watermark 19 Active",
            "row 6",
            "row 40",
            "barrier 3"
        ]
    );
    assert_eq!(acks[0].watermarks, [(ID, 19 * S, Active)]);
}

/// `a` ended at 19 s before the stop and no task reads it again. When `b` ends too, the task sends
/// 19 s, as it would have without the stop; the value outlives a second restart.
#[tokio::test(start_paused = true)]
async fn a_restart_keeps_the_value_of_a_split_that_ended() {
    use Step::{Barrier, Row, SplitEnd, Stop};
    let source = split("a").source;
    let steps = [Row("a", 20), Row("b", 5), SplitEnd("a"), Barrier(&[]), Stop];
    let (_, acks) = run(0, 1, &["a", "b"], assigner(None), &steps).await;
    assert_eq!(acks[0].ended_splits, [split("a")]);
    let ended = BTreeSet::from([split("a")]);
    let in_manifest = BTreeMap::from([(source, vec![split("a").split])]);
    let first = split_watermarks_of(&BTreeMap::new(), &ended, [&acks[0]]).unwrap();
    let expected = BTreeMap::from([(split("a"), (19 * S, Idle)), (split("b"), (4 * S, Active))]);
    assert_eq!(first, expected);

    let start = |seeds| {
        assigner(None)
            .with_seeds(source, seeds, &in_manifest, 1)
            .with_floor(4 * S)
    };
    let (_, acks) = run(0, 2, &["b"], start(first.clone()), &[Barrier(&[]), Stop]).await;
    assert_eq!(acks[0].split_watermarks, [(split("b"), 4 * S, Active)]);
    let second = split_watermarks_of(&first, &ended, [&acks[0]]).unwrap();
    assert_eq!(second, expected);

    let steps = [SplitEnd("b"), Barrier(&[]), Stop];
    let (frames, _) = run(0, 3, &["b"], start(second), &steps).await;
    assert_eq!(
        frames[..4],
        [
            "start 3",
            "watermark 4 Active",
            "watermark 19 Idle",
            "barrier 3"
        ]
    );
}
