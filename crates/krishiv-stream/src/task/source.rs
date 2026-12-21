// SPDX-License-Identifier: Apache-2.0
//! [`SourceInput`]: the input of a source task (S3, review F2). A source task has no stream
//! exchange in front of it, so its control frames (`EpochStart`, `Barrier`, `End`) come from a
//! separate control input: a test's list in S3-A, S2's epoch coordinator later. The input races
//! the split reader's `next` against that control input, so a barrier request reaches the task
//! while its reader has nothing to give; it never races a send, because [`StreamTask`] reads its
//! input only after everything the step produced has been sent (the loop's cancel-safety rule).
//!
//! So the cut is exact: when the step sees a `Barrier` from this input, [`SourceInput::position`]
//! covers exactly the rows returned before it, all of which have already been sent downstream,
//! including a batch the task held while it waited for credit.
//!
//! [`SplitEvent::Idle`] backs off for [`DEFAULT_IDLE_BACKOFF`] on the task's clock (raced against
//! the control input too), so an idle source does not spin a core; the wait counts as the
//! task's *idle* time. A source's watermark hint is kept for S5, which decides the watermark
//! frames a source task sends.
//!
//! [`StreamTask`]: super::StreamTask

use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use futures::future::{BoxFuture, Either, select};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::StreamFrame;
use krishiv_memory::Clock;
use krishiv_types::stream::{SourceOffset, SourceSplit};

use super::FrameInput;
use super::run::SourcePositions;
use crate::source::{ReadUnit, SplitEvent, SplitReader};

/// How long a source input waits after its reader reports [`SplitEvent::Idle`] before it asks
/// again (unless a control frame comes first).
pub const DEFAULT_IDLE_BACKOFF: Duration = Duration::from_millis(10);

/// A source task's input: rows from a [`SplitReader`], control frames from a control input
/// (see the module docs). The control input's `next` must be cancel-safe, as the reader's is.
pub struct SourceInput<R, C> {
    reader: R,
    control: C,
    clock: Arc<dyn Clock>,
    idle_backoff: Duration,
    reader_done: bool,
    watermark_hint_us: Option<i64>,
    unit: Option<(SourceSplit, ReadUnit)>,
}

impl<R, C> std::fmt::Debug for SourceInput<R, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceInput")
            .field("idle_backoff", &self.idle_backoff)
            .field("reader_done", &self.reader_done)
            .field("watermark_hint_us", &self.watermark_hint_us)
            .finish_non_exhaustive()
    }
}

impl<R: SplitReader, C: FrameInput> SourceInput<R, C> {
    /// An input over `reader` and `control`, backing off on `clock` when the reader is idle.
    pub fn new(reader: R, control: C, clock: Arc<dyn Clock>) -> Self {
        Self {
            reader,
            control,
            clock,
            idle_backoff: DEFAULT_IDLE_BACKOFF,
            reader_done: false,
            watermark_hint_us: None,
            unit: None,
        }
    }

    /// The same input with another idle backoff.
    #[must_use]
    pub fn with_idle_backoff(mut self, backoff: Duration) -> Self {
        self.idle_backoff = backoff;
        self
    }

    /// The same input, reading `unit` of `split`: its barriers report the reader's position for
    /// that unit ([`FrameInput::barrier_positions`]).
    #[must_use]
    pub fn with_unit(mut self, split: SourceSplit, unit: ReadUnit) -> Self {
        self.unit = Some((split, unit));
        self
    }

    /// The reader's offset after the last row this input returned: the cut of a barrier the
    /// step has just seen (see the module docs).
    pub fn position(&self) -> SourceOffset {
        self.reader.position()
    }

    /// The source's latest watermark hint, microseconds (S5 turns it into frames).
    pub fn watermark_hint_us(&self) -> Option<i64> {
        self.watermark_hint_us
    }

    /// Whether the reader has reported the end of its unit; only control frames follow.
    pub fn reader_done(&self) -> bool {
        self.reader_done
    }

    async fn next_frame(&mut self) -> Result<Option<StreamFrame>, KrishivError> {
        // Ready watermark hints in a row since the last yield; past `WATERMARK_RUN` the read yields
        // once to the executor, so a reader that is always ready does not hold the thread and the
        // caller's cancellation race gets polled.
        let mut hints = 0usize;
        loop {
            if self.reader_done {
                return control_frame(self.control.next().await);
            }
            // The control input is polled first, so a pending barrier is not starved by a
            // reader that always has rows.
            let event = match select(self.control.next(), self.reader.next()).await {
                Either::Left((control, _)) => return control_frame(control),
                Either::Right((event, _)) => event?,
            };
            match event {
                SplitEvent::Data(batch) => return Ok(Some(StreamFrame::Data(batch))),
                SplitEvent::Watermark(us) => {
                    self.watermark_hint_us = Some(us);
                    hints += 1;
                    if hints >= WATERMARK_RUN {
                        hints = 0;
                        yield_once().await;
                    }
                }
                SplitEvent::End => self.reader_done = true,
                SplitEvent::Idle => {
                    let deadline = self.clock.now().checked_add(self.idle_backoff).ok_or_else(
                        || InternalError {
                            message: format!(
                                "stream source: the idle back-off {:?} is past the clock's range",
                                self.idle_backoff
                            ),
                        },
                    )?;
                    let sleep = self.clock.sleep_until(deadline)?;
                    if let Either::Left((control, _)) = select(self.control.next(), sleep).await {
                        return control_frame(control);
                    }
                }
            }
        }
    }
}

/// Ready watermark hints a source input reads in a row before it yields to the executor.
const WATERMARK_RUN: usize = 64;

/// Returns `Pending` once (waking itself at once), then `Ready`: one turn back to the executor.
async fn yield_once() {
    let mut yielded = false;
    futures::future::poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

/// A control input's frame, without its input index (a source task has one input).
fn control_frame(
    next: Result<Option<(usize, StreamFrame)>, KrishivError>,
) -> Result<Option<StreamFrame>, KrishivError> {
    next.map(|frame| frame.map(|(_, frame)| frame))
}

impl<R: SplitReader, C: FrameInput> FrameInput for SourceInput<R, C> {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        Box::pin(async move { Ok(self.next_frame().await?.map(|frame| (0, frame))) })
    }

    fn barrier_positions(&self) -> SourcePositions {
        self.unit
            .iter()
            .map(|(split, unit)| (split.clone(), unit.clone(), self.reader.position()))
            .collect()
    }
}
