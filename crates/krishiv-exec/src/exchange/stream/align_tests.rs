// SPDX-License-Identifier: Apache-2.0
//! Tests of [`EpochAligner`] (S2 R4, R5; design `0.4-S2-epoch-coordinator` §6 T1, T3, T4).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use krishiv_common::error::ErrorClass;
use krishiv_types::stream::{EpochContext, EpochId, WatermarkView};
use proptest::prelude::*;

use super::*;
use crate::exchange::stream::BarrierKind;

fn start(e: u64) -> StreamFrame {
    StreamFrame::EpochStart(Arc::new(EpochContext {
        epoch: EpochId(e),
        batch_timestamp_us: 0,
        watermark: WatermarkView::default(),
    }))
}

fn barrier(e: u64, kind: BarrierKind) -> StreamFrame {
    StreamFrame::Barrier(BarrierFrame {
        epoch: EpochId(e),
        kind,
    })
}

fn wm(us: i64, state: InputState) -> StreamFrame {
    StreamFrame::Watermark(WatermarkFrame {
        event_time_us: us,
        state,
    })
}

fn data() -> StreamFrame {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1_i64]))]);
    StreamFrame::Data(krishiv_types::batch::Batch::new(batch.unwrap()))
}

/// A short name of each queued frame, in order.
fn drain(a: &mut EpochAligner) -> Vec<String> {
    std::iter::from_fn(|| a.pop())
        .map(|(_, f)| match f {
            StreamFrame::Data(_) => "data".to_owned(),
            StreamFrame::EpochStart(c) => format!("start{}", c.epoch.0),
            StreamFrame::Barrier(b) => format!("barrier{}", b.epoch.0),
            StreamFrame::Watermark(w) => format!("wm{}:{:?}", w.event_time_us, w.state),
            StreamFrame::End => "end".to_owned(),
        })
        .collect()
}

fn internal_text(e: &krishiv_common::error::KrishivError) -> String {
    assert_eq!(e.error_class(), ErrorClass::InternalError, "{e}");
    e.to_string()
}

/// T1: two inputs whose `Barrier(e)` arrive far apart (input 1 keeps sending rows and
/// watermarks in between): the barrier is queued once, after the last input reached it, the
/// first input stays blocked until `release`, and of the two `EpochStart(e+1)` one is queued.
#[test]
fn t1_barriers_far_apart_align_once_and_one_epoch_start_passes() {
    let k = BarrierKind::EpochOnly;
    let mut a = EpochAligner::new("test", 2).unwrap();
    for i in 0..2 {
        assert_eq!(a.accept(i, start(0)).unwrap(), Step::Continue);
    }
    assert_eq!(drain(&mut a), ["start0"]);
    assert_eq!(a.accept(0, barrier(0, k)).unwrap(), Step::Block);
    assert!(a.is_blocked(0));
    for us in 1..=50 {
        a.accept(1, data()).unwrap();
        a.accept(1, wm(us * 1000, InputState::Active)).unwrap();
    }
    // Rows pass while input 0 waits; its watermark (no value yet) holds the merge at no value.
    let got = drain(&mut a);
    assert_eq!(got.iter().filter(|f| *f == "data").count(), 50);
    assert!(got.iter().all(|f| !f.starts_with("barrier")), "{got:?}");
    assert!(a.release().is_empty(), "nothing aligned yet");
    assert_eq!(a.accept(1, barrier(0, k)).unwrap(), Step::Block);
    assert_eq!(drain(&mut a), ["barrier0"]);
    // Still blocked until the owner's barrier step is done.
    assert!(a.is_blocked(0) && a.is_blocked(1));
    let e = a.accept(0, start(1)).unwrap_err();
    assert!(internal_text(&e).contains("blocked at a barrier"), "{e}");
    assert_eq!(a.release(), [0, 1]);
    assert!(a.release().is_empty(), "a release is one-shot");
    a.accept(1, start(1)).unwrap();
    a.accept(0, start(1)).unwrap();
    assert_eq!(drain(&mut a), ["start1"]);
}

/// An ended input counts as aligned, is never unblocked, and one `End` follows the last.
#[test]
fn an_ended_input_counts_as_aligned() {
    let k = BarrierKind::Checkpoint;
    let mut a = EpochAligner::new("test", 3).unwrap();
    for i in 0..3 {
        a.accept(i, start(4)).unwrap();
    }
    a.accept(0, barrier(4, k)).unwrap();
    a.accept(2, StreamFrame::End).unwrap();
    assert_eq!(drain(&mut a), ["start4"]);
    a.accept(1, barrier(4, k)).unwrap();
    assert_eq!(drain(&mut a), ["barrier4"]);
    assert_eq!(a.release(), [0, 1]);
    assert!(!a.is_blocked(2));
    a.accept(0, StreamFrame::End).unwrap();
    a.accept(1, StreamFrame::End).unwrap();
    assert_eq!(drain(&mut a), ["end"]);
    assert!(a.finished());
    let e = a.accept(1, data()).unwrap_err();
    assert!(internal_text(&e).contains("after its End"), "{e}");
}

/// T4: data or a watermark before the input's `EpochStart`, or after its barrier before the
/// next one; a kind that differs between inputs; a barrier of another epoch; an input out of range.
#[test]
fn t4_frames_outside_an_epoch_and_mixed_kinds_are_internal_errors() {
    for early in [data(), wm(5000, InputState::Active)] {
        let mut a = EpochAligner::new("test", 1).unwrap();
        let e = a.accept(0, early).unwrap_err();
        assert!(internal_text(&e).contains("before its EpochStart"), "{e}");
    }
    let mut a = EpochAligner::new("test", 1).unwrap();
    a.accept(0, start(0)).unwrap();
    a.accept(0, barrier(0, BarrierKind::EpochOnly)).unwrap();
    a.release();
    let e = a.accept(0, data()).unwrap_err();
    assert!(internal_text(&e).contains("before its EpochStart"), "{e}");

    let mut a = EpochAligner::new("test", 2).unwrap();
    a.accept(0, start(0)).unwrap();
    a.accept(1, start(0)).unwrap();
    a.accept(0, barrier(0, BarrierKind::EpochOnly)).unwrap();
    let e = a
        .accept(1, barrier(0, BarrierKind::Checkpoint))
        .unwrap_err();
    assert!(internal_text(&e).contains("another input's"), "{e}");

    let mut a = EpochAligner::new("test", 2).unwrap();
    a.accept(0, start(3)).unwrap();
    a.accept(1, start(3)).unwrap();
    a.accept(0, barrier(3, BarrierKind::EpochOnly)).unwrap();
    let e = a.accept(1, barrier(4, BarrierKind::EpochOnly)).unwrap_err();
    assert!(
        internal_text(&e).contains("barrier 4 of input 1 outside"),
        "{e}"
    );

    let mut a = EpochAligner::new("test", 2).unwrap();
    let e = a.accept(2, start(0)).unwrap_err();
    assert!(internal_text(&e).contains("frame from input 2"), "{e}");
    let e = EpochAligner::new("test", 0).unwrap_err();
    assert!(internal_text(&e).contains("no input"), "{e}");
}

/// A replay planned past a damaged checkpoint skips epochs: every input starts the same later
/// epoch, and an input that starts another one, or an epoch not above the last, is refused.
#[test]
fn a_planned_epoch_gap_aligns_when_every_input_skips_the_same_epochs() {
    let k = BarrierKind::EpochOnly;
    let after_epoch_1 = || {
        let mut a = EpochAligner::new("test", 2).unwrap();
        for i in 0..2 {
            a.accept(i, start(1)).unwrap();
        }
        for i in 0..2 {
            a.accept(i, barrier(1, k)).unwrap();
        }
        assert_eq!(drain(&mut a), ["start1", "barrier1"]);
        assert_eq!(a.release(), [0, 1]);
        a
    };
    let mut a = after_epoch_1();
    for i in 0..2 {
        a.accept(i, start(4)).unwrap();
        a.accept(i, data()).unwrap();
    }
    for i in 0..2 {
        a.accept(i, barrier(4, k)).unwrap();
    }
    assert_eq!(drain(&mut a), ["start4", "data", "data", "barrier4"]);

    let mut a = after_epoch_1();
    a.accept(0, start(4)).unwrap();
    let e = a.accept(1, start(2)).unwrap_err();
    assert!(
        internal_text(&e).contains("EpochStart 2 of input 1 where epoch 4 starts"),
        "{e}"
    );
    let mut a = after_epoch_1();
    let e = a.accept(0, start(1)).unwrap_err();
    assert!(
        internal_text(&e).contains("EpochStart 1 of input 0 after epoch 1"),
        "{e}"
    );
}

/// A falling watermark of one input is refused.
#[test]
fn a_falling_watermark_is_refused() {
    let mut a = EpochAligner::new("test", 1).unwrap();
    a.accept(0, start(0)).unwrap();
    a.accept(0, wm(9000, InputState::Active)).unwrap();
    let e = a.accept(0, wm(8000, InputState::Active)).unwrap_err();
    assert!(internal_text(&e).contains("fell from 9000 to 8000"), "{e}");
}

/// R5 cases: min over counted inputs; idle inputs drop out; all idle takes the max; `Paused`
/// when a counted one is; an ended input drops out like an idle one.
#[test]
fn r5_merge_cases() {
    let mut a = EpochAligner::new("test", 3).unwrap();
    for i in 0..3 {
        a.accept(i, start(0)).unwrap();
    }
    drain(&mut a);
    a.accept(0, wm(5000, InputState::Active)).unwrap();
    a.accept(1, wm(7000, InputState::Active)).unwrap();
    a.accept(2, wm(9000, InputState::Paused)).unwrap();
    // Input 1's value changes nothing while input 2 has none; input 2's first value lifts the
    // min to input 0's 5000, paused.
    assert_eq!(
        drain(&mut a),
        [format!("wm{}:Active", i64::MIN), "wm5000:Paused".to_owned()]
    );
    a.accept(0, wm(6000, InputState::Idle)).unwrap();
    assert_eq!(drain(&mut a), ["wm7000:Paused"]);
    a.accept(1, wm(8000, InputState::Idle)).unwrap();
    assert_eq!(drain(&mut a), ["wm9000:Paused"]);
    a.accept(2, StreamFrame::End).unwrap();
    // Every remaining input idle: the max of their last values, never below what was forwarded.
    assert_eq!(drain(&mut a), ["wm9000:Idle"]);
}

/// Each merged frame names its input: data its own, a control frame the input that completed it.
#[test]
fn popped_frames_name_their_input() {
    let k = BarrierKind::EpochOnly;
    let mut a = EpochAligner::new("test", 2).unwrap();
    a.accept(1, start(0)).unwrap();
    a.accept(0, start(0)).unwrap();
    a.accept(0, data()).unwrap();
    a.accept(1, data()).unwrap();
    a.accept(1, barrier(0, k)).unwrap();
    a.accept(0, barrier(0, k)).unwrap();
    let got: Vec<_> = std::iter::from_fn(|| a.pop()).map(|(i, _)| i).collect();
    assert_eq!(got, [1, 0, 1, 0]);
}

proptest! {
    /// T3: whatever the inputs send (each input's own watermarks never fall, states any), the
    /// merged value never regresses, and a frame is queued only when value or state changed.
    #[test]
    fn t3_forwarded_watermark_never_regresses(
        steps in prop::collection::vec((0..3_usize, 0..20_i64, 0..3_u8), 1..200),
    ) {
        let mut a = EpochAligner::new("test", 3).map_err(|e| TestCaseError::fail(e.to_string()))?;
        for i in 0..3 {
            a.accept(i, start(0)).map_err(|e| TestCaseError::fail(e.to_string()))?;
        }
        drain(&mut a);
        let mut last = [0_i64; 3];
        let mut forwarded: Option<(i64, InputState)> = None;
        for (input, rise, state) in steps {
            last[input] += rise * 1000;
            let state = match state { 0 => InputState::Active, 1 => InputState::Paused, _ => InputState::Idle };
            a.accept(input, wm(last[input], state)).map_err(|e| TestCaseError::fail(e.to_string()))?;
            while let Some((_, f)) = a.pop() {
                let StreamFrame::Watermark(w) = f else {
                    return Err(TestCaseError::fail("only watermarks expected"));
                };
                if let Some((v, s)) = forwarded {
                    prop_assert!(w.event_time_us >= v, "{} after {}", w.event_time_us, v);
                    prop_assert!((w.event_time_us, w.state) != (v, s), "a repeated frame");
                }
                forwarded = Some((w.event_time_us, w.state));
            }
        }
    }
}

/// S0 §1.2 rule 5: a barrier with no `EpochStart`, an `EpochStart` that goes back, one inside
/// an open epoch and one of another epoch than the started one are refused.
#[test]
fn epochs_out_of_order_are_internal_errors() {
    let k = BarrierKind::EpochOnly;
    let mut a = EpochAligner::new("test", 1).unwrap();
    let e = a.accept(0, barrier(0, k)).unwrap_err();
    assert!(
        internal_text(&e).contains("barrier 0 of input 0 outside"),
        "{e}"
    );

    let mut a = EpochAligner::new("test", 1).unwrap();
    a.accept(0, start(0)).unwrap();
    a.accept(0, barrier(0, k)).unwrap();
    a.release();
    let e = a.accept(0, start(0)).unwrap_err();
    assert!(
        internal_text(&e).contains("EpochStart 0 of input 0 after epoch 0"),
        "{e}"
    );

    // A gap is no error: a start skips the epoch numbers an undone run took.
    let mut a = EpochAligner::new("test", 1).unwrap();
    a.accept(0, start(0)).unwrap();
    a.accept(0, barrier(0, k)).unwrap();
    a.release();
    a.accept(0, start(7)).unwrap();

    let mut a = EpochAligner::new("test", 1).unwrap();
    a.accept(0, start(0)).unwrap();
    let e = a.accept(0, start(3)).unwrap_err();
    assert!(internal_text(&e).contains("inside its open epoch"), "{e}");

    let mut a = EpochAligner::new("test", 2).unwrap();
    a.accept(0, start(2)).unwrap();
    let e = a.accept(1, start(5)).unwrap_err();
    assert!(
        internal_text(&e).contains("EpochStart 5 of input 1 where epoch 2"),
        "{e}"
    );
}

/// An input that ends between two epochs changes the merged watermark; the change is held until
/// the next `EpochStart` is queued, so a second aligner fed the output accepts it.
#[test]
fn a_watermark_change_between_epochs_waits_for_the_next_epoch_start() {
    let k = BarrierKind::Checkpoint;
    let mut a = EpochAligner::new("test", 2).unwrap();
    a.accept(0, start(0)).unwrap();
    a.accept(1, start(0)).unwrap();
    a.accept(0, wm(5, InputState::Active)).unwrap();
    a.accept(1, wm(9, InputState::Active)).unwrap();
    a.accept(0, barrier(0, k)).unwrap();
    a.accept(1, barrier(0, k)).unwrap();
    assert_eq!(a.release(), [0, 1]);
    a.accept(0, StreamFrame::End).unwrap();
    let mut out: Vec<StreamFrame> = std::iter::from_fn(|| a.pop()).map(|(_, f)| f).collect();
    a.accept(1, start(1)).unwrap();
    let after: Vec<StreamFrame> = std::iter::from_fn(|| a.pop()).map(|(_, f)| f).collect();
    let names = |fs: &[StreamFrame]| -> Vec<String> {
        fs.iter()
            .map(|f| match f {
                StreamFrame::EpochStart(c) => format!("start{}", c.epoch.0),
                StreamFrame::Barrier(b) => format!("barrier{}", b.epoch.0),
                StreamFrame::Watermark(w) => format!("wm{}:{:?}", w.event_time_us, w.state),
                StreamFrame::Data(_) => "data".to_owned(),
                StreamFrame::End => "end".to_owned(),
            })
            .collect()
    };
    let tail = names(&out);
    assert_eq!(
        tail.last().map(String::as_str),
        Some("barrier0"),
        "{tail:?}"
    );
    assert_eq!(names(&after), ["start1", "wm9:Active"]);
    out.extend(after);
    let mut next = EpochAligner::new("next", 1).unwrap();
    for f in out {
        next.accept(0, f).unwrap();
        next.release();
    }
}

/// A clock the test moves by hand.
#[derive(Debug)]
struct HandClock {
    start: Instant,
    ms: AtomicU64,
}

impl HandClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            start: Instant::now(),
            ms: AtomicU64::new(0),
        })
    }

    fn advance(&self, ms: u64) {
        self.ms.fetch_add(ms, Ordering::Relaxed);
    }

    fn at(&self, ms: u64) -> Instant {
        self.start + Duration::from_millis(ms)
    }
}

impl Clock for HandClock {
    fn now(&self) -> Instant {
        self.at(self.ms.load(Ordering::Relaxed))
    }

    fn sleep_until(
        &self,
        _deadline: Instant,
    ) -> Result<futures::future::BoxFuture<'static, ()>, krishiv_memory::MemoryError> {
        Ok(Box::pin(async {}))
    }
}

/// The alignment span runs from the first input's barrier to the last one's, is taken once, and
/// belongs to its own epoch only.
#[test]
fn an_alignment_is_timed_from_the_first_barrier_to_the_last() {
    let k = BarrierKind::EpochOnly;
    let clock = HandClock::new();
    let mut a = EpochAligner::new("test", 3).unwrap();
    a.set_clock(Arc::<HandClock>::clone(&clock));
    for i in 0..3 {
        a.accept(i, start(0)).unwrap();
    }
    clock.advance(5);
    a.accept(1, barrier(0, k)).unwrap();
    clock.advance(10);
    a.accept(0, barrier(0, k)).unwrap();
    assert_eq!(a.take_alignment(), None, "still aligning");
    clock.advance(20);
    a.accept(2, barrier(0, k)).unwrap();
    clock.advance(40);
    let span = AlignmentSpan {
        start: clock.at(5),
        end: clock.at(35),
    };
    assert_eq!(a.take_alignment(), Some(span));
    assert_eq!(a.take_alignment(), None, "taken once");
}

/// An input that ends completes the alignment the others wait in.
#[test]
fn an_input_that_ends_completes_the_timed_alignment() {
    let clock = HandClock::new();
    let mut a = EpochAligner::new("test", 2).unwrap();
    a.set_clock(Arc::<HandClock>::clone(&clock));
    for i in 0..2 {
        a.accept(i, start(0)).unwrap();
    }
    a.accept(0, barrier(0, BarrierKind::EpochOnly)).unwrap();
    clock.advance(7);
    a.accept(1, StreamFrame::End).unwrap();
    let span = a.take_alignment().unwrap();
    assert_eq!(span.end - span.start, Duration::from_millis(7));
}

/// A clock that moves at every reading.
#[derive(Debug)]
struct TickingClock(Arc<HandClock>);

impl Clock for TickingClock {
    fn now(&self) -> Instant {
        self.0.advance(1);
        self.0.now()
    }

    fn sleep_until(
        &self,
        deadline: Instant,
    ) -> Result<futures::future::BoxFuture<'static, ()>, krishiv_memory::MemoryError> {
        self.0.sleep_until(deadline)
    }
}

/// A barrier that waits for no other input has an empty span, however long its handling takes:
/// the only input's, and the last open one's after the others ended.
#[test]
fn a_barrier_that_waits_for_no_input_has_an_empty_span() {
    for inputs in [1, 2] {
        let mut a = EpochAligner::new("test", inputs).unwrap();
        a.set_clock(Arc::new(TickingClock(HandClock::new())));
        for i in 1..inputs {
            a.accept(i, StreamFrame::End).unwrap();
        }
        a.accept(0, start(0)).unwrap();
        a.accept(0, barrier(0, BarrierKind::EpochOnly)).unwrap();
        let span = a.take_alignment().unwrap();
        assert_eq!(span.end, span.start, "{inputs} inputs");
    }
}

/// Without a clock nothing is timed.
#[test]
fn an_aligner_without_a_clock_times_nothing() {
    let mut a = EpochAligner::new("test", 2).unwrap();
    for i in 0..2 {
        a.accept(i, start(0)).unwrap();
    }
    for i in 0..2 {
        a.accept(i, barrier(0, BarrierKind::EpochOnly)).unwrap();
    }
    assert_eq!(a.take_alignment(), None);
}
