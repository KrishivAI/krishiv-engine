// SPDX-License-Identifier: Apache-2.0
//! [`EpochAligner`]: the one alignment state machine of a task's inputs (S2 R4, R5; S0 §1.1,
//! §1.2, §2.3). It is pure: it reads frames handed to it and queues the merged frames, and it
//! asks its owner to block or unblock an input, which the owner applies to whatever delivers
//! the frames. [`StreamExchangeReader`](super::StreamExchangeReader) owns one per edge (its
//! inputs are the edge's upstream tasks, blocked on its
//! [`StreamReceiver`](super::StreamReceiver)); the task aligner in `krishiv-stream` owns one
//! across the task's edges (its inputs are the edges' readers). There is no second copy.
//!
//! - `Data` passes through.
//! - **Alignment**: a `Barrier(e)` blocks its input ([`Step::Block`]); once every input that has
//!   not ended delivered `Barrier(e)`, one `Barrier(e)` is queued. After the owner's barrier step
//!   it calls [`release`](EpochAligner::release), which names the inputs to unblock. An input
//!   that sent `End` counts as aligned. A frame of a blocked input is refused, so watermarks never
//!   merge across a barrier.
//! - **`EpochStart` dedup**: the first `EpochStart` of an epoch is queued, the same epoch's others
//!   are dropped. `Data` and `Watermark` of an input before its `EpochStart` (or after its barrier,
//!   before the next `EpochStart`) are refused, and so are an input's `EpochStart` while its epoch
//!   is open, one that is not above the last aligned barrier's epoch or not the epoch another
//!   input started since, and a barrier of an input whose epoch is not open or of another epoch
//!   than the one started (S0 §1.2 rule 5).
//! - **Watermark merge** (R5): the value is `max(previous, min over the counted inputs)`, counted =
//!   neither `Idle` nor ended; with none counted `max(previous, max over the inputs' last
//!   values)`. The frame is `Idle` when no input is counted, `Paused` when a counted one is, else
//!   `Active`. `i64::MIN` is "no value yet". A frame is queued only when value or state changed,
//!   and only inside an epoch: a change between a barrier and the next `EpochStart` (an input's
//!   `End` there) is held and queued right after that `EpochStart`.
//! - **Epoch gaps**: the epoch after `Barrier(e)` is usually e+1, but a replay planned past a
//!   damaged checkpoint skips the epochs of another branch, so any later epoch may start. Every
//!   input must start the same one; the source checks it against the coordinator's plan.
//! - **`End`**: one `End` once every input ended.
//!
//! A protocol violation (epochs that differ across inputs or do not rise, barrier kinds that
//! differ across inputs, a watermark that falls, a frame after `End` or while blocked) is
//! `INTERNAL_ERROR`.
//!
//! The one thing it reads besides its frames is a clock, and only when its owner gave it one
//! ([`set_clock`](EpochAligner::set_clock)): it times each alignment for the owner's metrics
//! ([`AlignmentSpan`]). No frame it queues depends on it.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

use krishiv_memory::Clock;
use krishiv_types::stream::EpochId;

use super::{BarrierFrame, InputState, StreamFrame, WatermarkFrame};
use crate::error::{Result, internal};

/// What the owner does with the input a frame came from after [`EpochAligner::accept`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Keep delivering the input's frames.
    Continue,
    /// Deliver no frame of the input until [`EpochAligner::release`] names it.
    Block,
}

/// What the aligner knows of one input.
#[derive(Debug, Clone, Copy)]
struct InputView {
    ended: bool,
    /// The input delivered the barrier now being aligned, or one aligned but not yet released.
    aligned: bool,
    /// The input sent its `EpochStart` and no barrier since: only then may it send data and
    /// watermarks (S2 R4).
    open: bool,
    /// The last watermark value and state it sent.
    wm: i64,
    state: InputState,
}

/// The alignment state machine of one task's inputs (see the module docs).
#[derive(Debug)]
pub struct EpochAligner {
    /// Names the owner in errors, e.g. `stream exchange`.
    what: &'static str,
    inputs: Vec<InputView>,
    /// The merged frames, each with the input whose frame produced it.
    out: VecDeque<(usize, StreamFrame)>,
    /// The barrier being aligned: its epoch and kind (every input sends the same kind).
    pending: Option<BarrierFrame>,
    last_barrier: Option<EpochId>,
    /// A barrier was queued; its inputs stay blocked until [`release`](Self::release).
    release_pending: bool,
    started: Option<EpochId>,
    forwarded_wm: i64,
    emitted_wm: Option<(i64, InputState)>,
    /// The merged output is inside an epoch: its `EpochStart` was queued and its barrier not yet.
    out_open: bool,
    /// A watermark change waits for the next `EpochStart` (see the module docs).
    held_wm: bool,
    finished: bool,
    /// Times the alignments, when the owner wants them timed.
    clock: Option<Arc<dyn Clock>>,
    /// When the first barrier of the pending alignment was accepted.
    aligning_since: Option<Instant>,
    /// The last finished alignment, until the owner takes it.
    aligned_span: Option<AlignmentSpan>,
}

/// How long one barrier took to align: from the first input's `Barrier(e)` to the frame that
/// completed it (the last input's barrier, or its `End`). With one input it is empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AlignmentSpan {
    /// When the first barrier was accepted.
    pub start: Instant,
    /// When the merged barrier was queued.
    pub end: Instant,
}

impl EpochAligner {
    /// An aligner over `inputs` inputs, numbered `0..inputs`; `what` names its owner in errors.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for no input.
    pub fn new(what: &'static str, inputs: usize) -> Result<Self> {
        if inputs == 0 {
            return Err(internal(format!("{what}: no input to align")));
        }
        let view = InputView {
            ended: false,
            aligned: false,
            open: false,
            wm: i64::MIN,
            state: InputState::Active,
        };
        Ok(Self {
            what,
            inputs: vec![view; inputs],
            out: VecDeque::new(),
            pending: None,
            last_barrier: None,
            release_pending: false,
            started: None,
            forwarded_wm: i64::MIN,
            emitted_wm: None,
            out_open: false,
            held_wm: false,
            finished: false,
            clock: None,
            aligning_since: None,
            aligned_span: None,
        })
    }

    /// Times the alignments that begin from now on by `clock`. Without one, none is timed.
    pub fn set_clock(&mut self, clock: Arc<dyn Clock>) {
        self.clock = Some(clock);
    }

    /// The span of the last aligned barrier, taken: `None` until the next one aligns, and always
    /// without a [clock](Self::set_clock). One that is not taken gives way to the next.
    pub fn take_alignment(&mut self) -> Option<AlignmentSpan> {
        self.aligned_span.take()
    }

    /// The number of inputs.
    #[must_use]
    pub fn inputs(&self) -> usize {
        self.inputs.len()
    }

    /// The next merged frame, if one is queued, with the input whose frame produced it: a
    /// `Data` frame's own input; for a merged control frame the input whose frame completed it
    /// (the last to align, the first `EpochStart`, the watermark that changed the merge, the
    /// last `End`).
    pub fn pop(&mut self) -> Option<(usize, StreamFrame)> {
        self.out.pop_front()
    }

    /// Every input ended and the merged `End` was queued.
    #[must_use]
    pub fn finished(&self) -> bool {
        self.finished
    }

    /// Input `input` is blocked at a barrier: the owner must not deliver its frames.
    #[must_use]
    pub fn is_blocked(&self, input: usize) -> bool {
        self.inputs
            .get(input)
            .is_some_and(|v| v.aligned && !v.ended)
    }

    /// Input `input` sent its `End`: the owner must not deliver its frames.
    #[must_use]
    pub fn has_ended(&self, input: usize) -> bool {
        self.inputs.get(input).is_some_and(|v| v.ended)
    }

    /// Ends the aligned barrier's block once the owner ran its barrier step: returns the inputs
    /// to unblock (the ones that have not ended), in input order; empty when no barrier is
    /// waiting for release.
    pub fn release(&mut self) -> Vec<usize> {
        if !self.release_pending {
            return Vec::new();
        }
        self.release_pending = false;
        let mut unblock = Vec::new();
        for (i, v) in self.inputs.iter_mut().enumerate() {
            v.aligned = false;
            if !v.ended {
                unblock.push(i);
            }
        }
        unblock
    }

    /// Takes one frame of input `input` (`0..inputs`).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a protocol violation (see the module docs) or an input out of range.
    pub fn accept(&mut self, input: usize, frame: StreamFrame) -> Result<Step> {
        let what = self.what;
        let Some(view) = self.inputs.get(input).copied() else {
            return Err(internal(format!("{what}: frame from input {input}")));
        };
        if view.ended {
            return Err(internal(format!(
                "{what}: frame of input {input} after its End"
            )));
        }
        if view.aligned {
            return Err(internal(format!(
                "{what}: frame of input {input} while it is blocked at a barrier"
            )));
        }
        if matches!(frame, StreamFrame::Data(_) | StreamFrame::Watermark(_)) && !view.open {
            return Err(internal(format!(
                "{what}: a data or watermark frame of input {input} before its EpochStart"
            )));
        }
        match frame {
            StreamFrame::Data(batch) => self.out.push_back((input, StreamFrame::Data(batch))),
            StreamFrame::EpochStart(ctx) => {
                if view.open {
                    return Err(internal(format!(
                        "{what}: EpochStart {} of input {input} inside its open epoch",
                        ctx.epoch.0
                    )));
                }
                if let Some(last) = self.last_barrier
                    && ctx.epoch <= last
                {
                    return Err(internal(format!(
                        "{what}: EpochStart {} of input {input} after epoch {}",
                        ctx.epoch.0, last.0
                    )));
                }
                // The epoch another input started since the last aligned barrier.
                let open = self
                    .started
                    .filter(|e| self.last_barrier.is_none_or(|last| *e > last));
                if let Some(open) = open
                    && open != ctx.epoch
                {
                    return Err(internal(format!(
                        "{what}: EpochStart {} of input {input} where epoch {} starts",
                        ctx.epoch.0, open.0
                    )));
                }
                self.inputs[input].open = true;
                if self.started.is_none_or(|e| ctx.epoch > e) {
                    self.started = Some(ctx.epoch);
                    self.out.push_back((input, StreamFrame::EpochStart(ctx)));
                    self.out_open = true;
                    if std::mem::take(&mut self.held_wm) {
                        self.merge_watermark(input);
                    }
                }
            }
            StreamFrame::Watermark(w) => {
                if w.event_time_us < view.wm {
                    return Err(internal(format!(
                        "{what}: watermark of input {input} fell from {} to {}",
                        view.wm, w.event_time_us
                    )));
                }
                self.inputs[input].wm = w.event_time_us;
                self.inputs[input].state = w.state;
                self.merge_watermark(input);
            }
            StreamFrame::Barrier(b) => {
                if !view.open || self.started != Some(b.epoch) {
                    return Err(internal(format!(
                        "{what}: barrier {} of input {input} outside its epoch",
                        b.epoch.0
                    )));
                }
                // One reading: a barrier that waits for no other input has an empty span.
                let now = self.now();
                self.check_barrier(input, b, now)?;
                self.inputs[input].aligned = true;
                self.inputs[input].open = false;
                self.try_align(input, now);
                return Ok(Step::Block);
            }
            StreamFrame::End => {
                self.inputs[input].ended = true;
                let all_ended = self.inputs.iter().all(|v| v.ended);
                if self.emitted_wm.is_some() && !all_ended {
                    self.merge_watermark(input);
                }
                if self.pending.is_some() {
                    self.try_align(input, self.now());
                }
                if all_ended {
                    self.out.push_back((input, StreamFrame::End));
                    self.finished = true;
                }
            }
        }
        Ok(Step::Continue)
    }

    /// Checks `b` against the barrier being aligned (same epoch, same kind) or, when none is,
    /// against the last aligned one (a later epoch), and makes it the one being aligned.
    fn check_barrier(&mut self, input: usize, b: BarrierFrame, now: Option<Instant>) -> Result<()> {
        let what = self.what;
        if let Some(p) = &self.pending {
            if p.epoch != b.epoch {
                return Err(internal(format!(
                    "{what}: barrier {} of input {input} while aligning {}",
                    b.epoch.0, p.epoch.0
                )));
            }
            if p.kind != b.kind {
                return Err(internal(format!(
                    "{what}: barrier {} of input {input} is {:?}, another input's is {:?}",
                    b.epoch.0, b.kind, p.kind
                )));
            }
            return Ok(());
        }
        if let Some(last) = self.last_barrier
            && b.epoch <= last
        {
            return Err(internal(format!(
                "{what}: barrier {} after {}",
                b.epoch.0, last.0
            )));
        }
        self.pending = Some(b);
        self.aligning_since = now;
        Ok(())
    }

    fn now(&self) -> Option<Instant> {
        self.clock.as_ref().map(|clock| clock.now())
    }

    /// Queues the pending barrier once every input that has not ended has delivered it, at `now`.
    fn try_align(&mut self, input: usize, now: Option<Instant>) {
        let Some(b) = self.pending else { return };
        if self.inputs.iter().all(|v| v.ended || v.aligned) && !self.inputs.iter().all(|v| v.ended)
        {
            self.pending = None;
            self.last_barrier = Some(b.epoch);
            self.release_pending = true;
            self.out_open = false;
            self.aligned_span = (self.aligning_since.take().zip(now))
                .map(|(start, end)| AlignmentSpan { start, end });
            self.out.push_back((input, StreamFrame::Barrier(b)));
        }
    }

    fn merge_watermark(&mut self, input: usize) {
        let counted: Vec<_> = self
            .inputs
            .iter()
            .filter(|v| !v.ended && v.state != InputState::Idle)
            .collect();
        let (value, state) = if counted.is_empty() {
            let max = self.inputs.iter().map(|v| v.wm).max().unwrap_or(i64::MIN);
            (max, InputState::Idle)
        } else {
            let min = counted.iter().map(|v| v.wm).min().unwrap_or(i64::MIN);
            let state = if counted.iter().any(|v| v.state == InputState::Paused) {
                InputState::Paused
            } else {
                InputState::Active
            };
            (min, state)
        };
        self.forwarded_wm = self.forwarded_wm.max(value);
        let now = (self.forwarded_wm, state);
        if !self.out_open {
            self.held_wm = self.emitted_wm != Some(now);
            return;
        }
        if self.emitted_wm != Some(now) {
            self.emitted_wm = Some(now);
            self.out.push_back((
                input,
                StreamFrame::Watermark(WatermarkFrame {
                    event_time_us: now.0,
                    state,
                }),
            ));
        }
    }
}

#[cfg(test)]
#[path = "align_tests.rs"]
mod tests;
