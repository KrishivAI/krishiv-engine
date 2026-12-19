// SPDX-License-Identifier: Apache-2.0
//! [`StreamExchangeReader`]: the receiving side of a
//! [`PhysNode::StreamExchangeSource`](crate::physical::PhysNode) in one task
//! (0.4 S1, S0 §1.1, §1.2, §2.3). It turns the frames of every input of a
//! [`StreamReceiver`] into the one frame sequence a task sees:
//!
//! - `Data` passes through.
//! - **Alignment** (§2.3): a `Barrier(e)` blocks its input; once every input
//!   that has not ended delivered `Barrier(e)`, one `Barrier(e)` is returned
//!   and the inputs are unblocked by the next [`recv`](StreamExchangeReader::recv),
//!   after the caller's barrier step. An input that sent `End` counts as aligned.
//! - **`EpochStart` dedup** (§1.2 rule 5): the first `EpochStart` of an epoch
//!   is returned, the same epoch's others are dropped.
//! - **Watermark merge** (§1.1): the value is `max(previous, min over the
//!   counted inputs)`, counted = neither `Idle` nor ended; with none counted
//!   `max(previous, max over the inputs' last values)`. The frame is `Idle`
//!   when no input is counted, `Paused` when a counted one is, else `Active`.
//!   `i64::MIN` is "no value yet". A frame is returned only when value or state
//!   changed.
//! - **`End`**: one `End` once every input ended.
//!
//! A protocol violation (barrier epochs that differ across inputs or skip an
//! epoch, a watermark that falls, a frame after `End`) is `INTERNAL_ERROR`.

use std::collections::VecDeque;
use std::ops::Range;

use krishiv_memory::Reservation;
use krishiv_types::stream::{EdgeId, EpochId};

use super::{BarrierFrame, InputState, StreamChannel, StreamFrame, StreamReceiver, WatermarkFrame};
use crate::error::{Result, internal};

/// What the reader knows of one input.
#[derive(Debug, Clone, Copy)]
struct InputView {
    ended: bool,
    /// The input delivered the barrier now being aligned.
    aligned: bool,
    /// The input sent its `EpochStart` and no barrier since: only then may it send data and
    /// watermarks (S2 R4).
    open: bool,
    /// The last watermark value and state it sent.
    wm: i64,
    state: InputState,
}

/// The merging reader of one task's inputs (see the module docs).
pub struct StreamExchangeReader {
    rx: Box<dyn StreamReceiver>,
    first: u32,
    inputs: Vec<InputView>,
    out: VecDeque<StreamFrame>,
    /// The barrier being aligned: its epoch and kind (every input sends the same kind).
    pending: Option<BarrierFrame>,
    last_barrier: Option<EpochId>,
    unblock_pending: bool,
    started: Option<EpochId>,
    forwarded_wm: i64,
    emitted_wm: Option<(i64, InputState)>,
    finished: bool,
}

impl std::fmt::Debug for StreamExchangeReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamExchangeReader")
            .field("inputs", &self.inputs.len())
            .field("pending", &self.pending)
            .finish_non_exhaustive()
    }
}

impl StreamExchangeReader {
    /// The reader of task `to` over `inputs` of `edge`; the channel's floors
    /// and shared part are reserved on `memory`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for no input; the channel's error for a receiver it
    /// cannot build.
    pub fn open(
        channel: &dyn StreamChannel,
        edge: EdgeId,
        to: u32,
        inputs: Range<u32>,
        memory: Reservation,
    ) -> Result<Self> {
        if inputs.is_empty() {
            return Err(internal(format!(
                "stream exchange on edge {}: task {to} has no input",
                edge.0
            )));
        }
        let view = InputView {
            ended: false,
            aligned: false,
            open: false,
            wm: i64::MIN,
            state: InputState::Active,
        };
        let count = (inputs.end - inputs.start) as usize;
        let first = inputs.start;
        let rx = channel.receiver(edge, to, inputs, memory)?;
        Ok(Self {
            rx,
            first,
            inputs: vec![view; count],
            out: VecDeque::new(),
            pending: None,
            last_barrier: None,
            unblock_pending: false,
            started: None,
            forwarded_wm: i64::MIN,
            emitted_wm: None,
            finished: false,
        })
    }

    /// The next frame of the merged stream; `None` after the `End`.
    ///
    /// # Errors
    /// A protocol violation or the channel's error.
    pub async fn recv(&mut self) -> Result<Option<StreamFrame>> {
        loop {
            if let Some(frame) = self.out.pop_front() {
                return Ok(Some(frame));
            }
            if self.finished {
                return Ok(None);
            }
            if self.unblock_pending {
                self.unblock_pending = false;
                for (input, v) in (self.first..).zip(self.inputs.iter_mut()) {
                    v.aligned = false;
                    if !v.ended {
                        self.rx.unblock(input);
                    }
                }
            }
            let Some((input, frame)) = self.rx.recv().await? else {
                return Err(internal(
                    "stream exchange: every input closed before the merged End".to_owned(),
                ));
            };
            self.handle(input, frame)?;
        }
    }

    fn slot(&self, input: u32) -> Result<usize> {
        input
            .checked_sub(self.first)
            .map(|i| i as usize)
            .filter(|i| *i < self.inputs.len())
            .ok_or_else(|| internal(format!("stream exchange: frame from input {input}")))
    }

    fn handle(&mut self, input: u32, frame: StreamFrame) -> Result<()> {
        let i = self.slot(input)?;
        if self.inputs[i].ended {
            return Err(internal(format!(
                "stream exchange: frame of input {input} after its End"
            )));
        }
        if matches!(frame, StreamFrame::Data(_) | StreamFrame::Watermark(_)) && !self.inputs[i].open
        {
            return Err(internal(format!(
                "stream exchange: a data or watermark frame of input {input} before its EpochStart"
            )));
        }
        match frame {
            StreamFrame::Data(batch) => self.out.push_back(StreamFrame::Data(batch)),
            StreamFrame::EpochStart(ctx) => {
                self.inputs[i].open = true;
                if self.started.is_none_or(|e| ctx.epoch > e) {
                    self.started = Some(ctx.epoch);
                    self.out.push_back(StreamFrame::EpochStart(ctx));
                }
            }
            StreamFrame::Watermark(w) => {
                let view = &mut self.inputs[i];
                if w.event_time_us < view.wm {
                    return Err(internal(format!(
                        "stream exchange: watermark of input {input} fell from {} to {}",
                        view.wm, w.event_time_us
                    )));
                }
                view.wm = w.event_time_us;
                view.state = w.state;
                self.merge_watermark();
            }
            StreamFrame::Barrier(b) => {
                if let Some(p) = &mut self.pending {
                    if p.epoch != b.epoch {
                        return Err(internal(format!(
                            "stream exchange: barrier {} of input {input} while aligning {}",
                            b.epoch.0, p.epoch.0
                        )));
                    }
                    if p.kind != b.kind {
                        return Err(internal(format!(
                            "stream exchange: barrier {} of input {input} is {:?}, another input's is {:?}",
                            b.epoch.0, b.kind, p.kind
                        )));
                    }
                } else {
                    if let Some(last) = self.last_barrier
                        && last.0.checked_add(1) != Some(b.epoch.0)
                    {
                        return Err(internal(format!(
                            "stream exchange: barrier {} after {}",
                            b.epoch.0, last.0
                        )));
                    }
                    self.pending = Some(b);
                }
                self.inputs[i].aligned = true;
                self.inputs[i].open = false;
                self.rx.block(input);
                self.try_align();
            }
            StreamFrame::End => {
                self.inputs[i].ended = true;
                if self.emitted_wm.is_some() && !self.inputs.iter().all(|v| v.ended) {
                    self.merge_watermark();
                }
                self.try_align();
                if self.inputs.iter().all(|v| v.ended) {
                    self.out.push_back(StreamFrame::End);
                    self.finished = true;
                }
            }
        }
        Ok(())
    }

    /// Returns the pending barrier once every input that has not ended has
    /// delivered it.
    fn try_align(&mut self) {
        let Some(b) = self.pending else { return };
        if self.inputs.iter().all(|v| v.ended || v.aligned) && !self.inputs.iter().all(|v| v.ended)
        {
            self.pending = None;
            self.last_barrier = Some(b.epoch);
            self.unblock_pending = true;
            self.out.push_back(StreamFrame::Barrier(b));
        }
    }

    fn merge_watermark(&mut self) {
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
        if self.emitted_wm != Some(now) {
            self.emitted_wm = Some(now);
            self.out.push_back(StreamFrame::Watermark(WatermarkFrame {
                event_time_us: now.0,
                state,
            }));
        }
    }
}
