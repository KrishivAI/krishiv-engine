// SPDX-License-Identifier: Apache-2.0
//! The inputs of a source task: [`SourceInput`] (continuous) and [`EpochSourceInput`]
//! (epoch-batched / triggered, S2 R3).
//!
//! [`SourceInput`] (S3, review F2): a source task has no stream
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
//! frames a source task sends. [`SplitEvent::SplitEnd`] ends the reader too and puts its split
//! in the next cut's `ended_splits`.
//!
//! [`EpochSourceInput`] (S2 R3): the coordinator sends [`SourceControl::StartEpoch`] with the
//! epoch's units; the input emits `EpochStart(e)`, reads each unit in order to its end, then
//! emits `Barrier(e)` itself (no barrier request exists in this profile, so none cuts a unit
//! short). Its cut holds each unit's end position and the splits that ended. An empty `units`
//! still emits `EpochStart(e)` and `Barrier(e)`, so every task downstream aligns. It reads its
//! control input only between epochs: a `StartEpoch` the coordinator sent early waits there.
//!
//! [`StreamTask`]: super::StreamTask

use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use futures::future::{BoxFuture, Either, select};
use krishiv_common::error::{InternalError, KrishivError};
use std::collections::VecDeque;

use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind, StreamFrame};
use krishiv_memory::Clock;
use krishiv_types::stream::{EpochContext, EpochId, SourceId, SourceOffset, SourceSplit};

use super::FrameInput;
use super::run::SourceCut;
use crate::source::{ReadUnit, SplitEvent, SplitReader, StreamSource};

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
    split_ended: bool,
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
            split_ended: false,
        }
    }

    /// The same input with another idle backoff.
    #[must_use]
    pub fn with_idle_backoff(mut self, backoff: Duration) -> Self {
        self.idle_backoff = backoff;
        self
    }

    /// The same input, reading `unit` of `split`: its cuts report the reader's position for that
    /// unit, and the split once the reader reports [`SplitEvent::SplitEnd`]
    /// ([`FrameInput::barrier_cut`]).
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
                SplitEvent::SplitEnd => {
                    self.reader_done = true;
                    self.split_ended = true;
                }
                SplitEvent::Idle => {
                    let sleep = idle_sleep(self.clock.as_ref(), self.idle_backoff)?;
                    if let Either::Left((control, _)) = select(self.control.next(), sleep).await {
                        return control_frame(control);
                    }
                }
            }
        }
    }
}

/// The wait after a reader's [`SplitEvent::Idle`].
pub(super) fn idle_sleep(
    clock: &dyn Clock,
    backoff: Duration,
) -> Result<BoxFuture<'static, ()>, KrishivError> {
    let deadline = clock
        .now()
        .checked_add(backoff)
        .ok_or_else(|| InternalError {
            message: format!(
                "stream source: the idle back-off {backoff:?} is past the clock's range"
            ),
        })?;
    Ok(clock.sleep_until(deadline)?)
}

/// Ready watermark hints a source input reads in a row before it yields to the executor.
pub(super) const WATERMARK_RUN: usize = 64;

/// Returns `Pending` once (waking itself at once), then `Ready`: one turn back to the executor.
pub(super) async fn yield_once() {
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

    fn barrier_cut(&mut self) -> SourceCut {
        let gaps = self.reader.take_gaps();
        let Some((split, unit)) = &self.unit else {
            return SourceCut {
                gaps,
                ..SourceCut::default()
            };
        };
        let ended = std::mem::take(&mut self.split_ended);
        SourceCut {
            positions: vec![(split.clone(), unit.clone(), self.reader.position())],
            ended_splits: if ended {
                vec![split.clone()]
            } else {
                Vec::new()
            },
            gaps,
            ..SourceCut::default()
        }
    }
}

/// What the coordinator sends an epoch-batched source task (S2 R3).
#[derive(Debug, Clone)]
pub enum SourceControl {
    /// Read epoch `context.epoch`: `units` in order, each to its end, then `Barrier` of `kind`.
    StartEpoch {
        /// The epoch's context, sent on in `EpochStart`.
        context: Arc<EpochContext>,
        /// The task's units of the epoch, in read order; may be empty.
        units: Vec<(SourceSplit, ReadUnit)>,
        /// The kind of the epoch's barrier (the record fixes it).
        kind: BarrierKind,
    },
    /// Continuous (R3): emit `Barrier(epoch)` of `kind` at the current position, then
    /// `EpochStart` with `next`. An epoch-batched input refuses it (`INTERNAL_ERROR`).
    BarrierRequest {
        /// The epoch the barrier closes.
        epoch: EpochId,
        /// The barrier's kind (the record fixes it).
        kind: BarrierKind,
        /// The next epoch's context, sent on in `EpochStart`; its epoch is `epoch + 1`, or a
        /// later one when a planned replay skips epochs.
        next: Arc<EpochContext>,
        /// Splits newly assigned to the task (R2): read from `next` on. Their starts are in
        /// `next`'s record; usually empty. Open-ended, except in a replay epoch (R10): there
        /// they end at `next`'s cut.
        units: Vec<(SourceSplit, ReadUnit)>,
        /// The task's splits without rows in `next`, a replay epoch (R10): no unit reads them, but
        /// each holds the task's watermark back as it did in the first run, or rows of it in a
        /// later epoch would be late.
        empty: Vec<SourceSplit>,
        /// R10 replay: the barrier waits until every unit open in `epoch` reported `End` or
        /// `SplitEnd` (bounded units that end at the epoch's cut), and the units that ended are
        /// dropped after its cut. Only [`ContinuousSourceInput`](super::ContinuousSourceInput)
        /// holds it; a timer's request is `false`.
        at_units_end: bool,
    },
    /// The manifest of `epoch` left retention (R16 (b)): the task may drop its state snapshots
    /// up to it. Kept as [`released_through`](EpochSourceInput::released_through) until S7's
    /// state hand-off reads it.
    Release {
        /// The newest epoch released.
        epoch: EpochId,
    },
    /// Continuous: no barrier follows, because the run was refused its next epoch. The task reads
    /// no further row and waits; the barriers sent before this message still go out, except one
    /// with `at_units_end` whose units did not end, which fails the task. An epoch-batched input, which reads only what an epoch assigns, ignores it.
    Halt,
    /// No more epochs: the task sends `End` (only between epochs).
    End,
}

/// Keeps the newest released epoch (R16 (b)).
pub(super) fn release(through: &mut Option<EpochId>, epoch: EpochId) {
    if through.is_none_or(|t| epoch > t) {
        *through = Some(epoch);
    }
}

/// Where an epoch-batched source task's [`SourceControl`] messages come from; `None` once the
/// coordinator is gone. Read only between epochs.
pub trait ControlInput: Send {
    /// The next message.
    ///
    /// # Errors
    /// The channel's error.
    fn next(&mut self) -> BoxFuture<'_, Result<Option<SourceControl>, KrishivError>>;
}

/// An epoch-batched source task's input (see the module docs).
pub struct EpochSourceInput<C> {
    source: Arc<dyn StreamSource>,
    control: C,
    clock: Arc<dyn Clock>,
    idle_backoff: Duration,
    state: EpochState,
    last_epoch: Option<EpochId>,
    cut: SourceCut,
    watermark_hint_us: Option<i64>,
    released_through: Option<EpochId>,
}

/// Where an [`EpochSourceInput`] is.
enum EpochState {
    /// Between epochs: the next frame comes from a control message.
    Between,
    /// Reading an epoch's units; `reader` is the open one.
    Reading {
        barrier: BarrierFrame,
        units: VecDeque<(SourceSplit, ReadUnit)>,
        reader: Option<(SourceSplit, ReadUnit, Box<dyn SplitReader>)>,
    },
    /// `End` went out.
    Ended,
}

impl<C> std::fmt::Debug for EpochSourceInput<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EpochSourceInput")
            .field("source", &self.source)
            .field("last_epoch", &self.last_epoch)
            .field("cut", &self.cut)
            .finish_non_exhaustive()
    }
}

impl<C: ControlInput> EpochSourceInput<C> {
    /// An input reading `source`'s units as `control` assigns them, backing off on `clock` when
    /// a reader is idle.
    pub fn new(source: Arc<dyn StreamSource>, control: C, clock: Arc<dyn Clock>) -> Self {
        Self {
            source,
            control,
            clock,
            idle_backoff: DEFAULT_IDLE_BACKOFF,
            state: EpochState::Between,
            last_epoch: None,
            cut: SourceCut::default(),
            watermark_hint_us: None,
            released_through: None,
        }
    }

    /// The same input with another idle backoff.
    #[must_use]
    pub fn with_idle_backoff(mut self, backoff: Duration) -> Self {
        self.idle_backoff = backoff;
        self
    }

    /// The source's latest watermark hint, microseconds (S5 turns it into frames).
    pub fn watermark_hint_us(&self) -> Option<i64> {
        self.watermark_hint_us
    }

    /// The newest epoch a [`SourceControl::Release`] named (R16 (b)).
    pub fn released_through(&self) -> Option<EpochId> {
        self.released_through
    }

    async fn next_frame(&mut self) -> Result<Option<StreamFrame>, KrishivError> {
        let mut hints = 0usize;
        loop {
            match &mut self.state {
                EpochState::Ended => return Ok(None),
                EpochState::Between => return self.start().await.map(Some),
                EpochState::Reading {
                    barrier,
                    units,
                    reader,
                } => {
                    let Some((split, unit, open)) = reader else {
                        let Some((_, unit)) = units.front() else {
                            let barrier = *barrier;
                            self.state = EpochState::Between;
                            return Ok(Some(StreamFrame::Barrier(barrier)));
                        };
                        // The unit leaves the queue only once its reader is open, so a dropped
                        // `next` (a cancel) loses no unit.
                        let open = self.source.reader(unit.clone()).await?;
                        let Some((split, unit)) = units.pop_front() else {
                            return Err(InternalError {
                                message: "the epoch's next unit vanished".to_owned(),
                            }
                            .into());
                        };
                        *reader = Some((split, unit, open));
                        continue;
                    };
                    let ended = match open.next().await? {
                        SplitEvent::Data(batch) => return Ok(Some(StreamFrame::Data(batch))),
                        SplitEvent::Watermark(us) => {
                            self.watermark_hint_us = Some(us);
                            hints += 1;
                            if hints >= WATERMARK_RUN {
                                hints = 0;
                                yield_once().await;
                            }
                            continue;
                        }
                        SplitEvent::Idle => {
                            idle_sleep(self.clock.as_ref(), self.idle_backoff)?.await;
                            continue;
                        }
                        SplitEvent::End => false,
                        SplitEvent::SplitEnd => true,
                    };
                    let position = open.position();
                    self.cut.gaps.extend(open.take_gaps());
                    if ended && !self.cut.ended_splits.contains(split) {
                        self.cut.ended_splits.push(split.clone());
                    }
                    self.cut
                        .positions
                        .push((split.clone(), unit.clone(), position));
                    *reader = None;
                }
            }
        }
    }

    /// Between epochs: the next control message as a frame.
    async fn start(&mut self) -> Result<StreamFrame, KrishivError> {
        loop {
            let message = self.control.next().await?.ok_or_else(|| InternalError {
                message: "stream source: the control input closed before End".into(),
            })?;
            return match message {
                SourceControl::Release { epoch } => {
                    release(&mut self.released_through, epoch);
                    continue;
                }
                SourceControl::Halt => continue,
                SourceControl::BarrierRequest { epoch, .. } => Err(InternalError {
                    message: format!(
                        "stream source: BarrierRequest {epoch:?} in the epoch-batched profile"
                    ),
                }
                .into()),
                SourceControl::End => {
                    self.state = EpochState::Ended;
                    Ok(StreamFrame::End)
                }
                SourceControl::StartEpoch {
                    context,
                    units,
                    kind,
                } => {
                    let epoch = context.epoch;
                    if self.last_epoch.is_some_and(|last| epoch <= last) {
                        return Err(InternalError {
                            message: format!(
                                "stream source: StartEpoch {epoch:?} after epoch {:?}",
                                self.last_epoch
                            ),
                        }
                        .into());
                    }
                    check_units(self.source.id(), &units)?;
                    self.last_epoch = Some(epoch);
                    self.state = EpochState::Reading {
                        barrier: BarrierFrame { epoch, kind },
                        units: units.into(),
                        reader: None,
                    };
                    Ok(StreamFrame::EpochStart(context))
                }
            };
        }
    }
}

impl<C: ControlInput> FrameInput for EpochSourceInput<C> {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        Box::pin(async move { Ok(self.next_frame().await?.map(|frame| (0, frame))) })
    }

    fn barrier_cut(&mut self) -> SourceCut {
        std::mem::take(&mut self.cut)
    }
}

/// Refuses a unit of another source, or one whose split is not its own (`INTERNAL_ERROR`).
pub(super) fn check_units(
    id: SourceId,
    units: &[(SourceSplit, ReadUnit)],
) -> Result<(), KrishivError> {
    match units
        .iter()
        .find(|(split, unit)| split.source != id || split.split != unit.split)
    {
        Some((split, unit)) => Err(InternalError {
            message: format!(
                "stream source: unit {unit:?} of split {split:?} is not one of source {id:?}'s"
            ),
        }
        .into()),
        None => Ok(()),
    }
}

/// What [`ContinuousControl::step`] read.
#[derive(Debug)]
pub(super) enum ControlStep {
    Frame(StreamFrame),
    /// A [`SourceControl::Halt`].
    Halted,
    /// Nothing follows `End`.
    Ended,
}

/// A continuous source task's control input (R3): turns the coordinator's
/// [`SourceControl::BarrierRequest`] into `Barrier(e)` then `EpochStart(e+1)` for a
/// [`SourceInput`], `End` into `End`, and keeps the newest [`SourceControl::Release`]. A
/// `StartEpoch` is the epoch-batched profile's and is refused (`INTERNAL_ERROR`). Cancel safe
/// when its [`ControlInput`] is: the `EpochStart` waits in the input until the next call.
pub struct ContinuousControl<C> {
    control: C,
    pending: Option<Arc<EpochContext>>,
    last_epoch: Option<EpochId>,
    open_epoch: Option<EpochId>,
    released_through: Option<EpochId>,
    assigned: Vec<(SourceSplit, ReadUnit)>,
    empty: Vec<SourceSplit>,
    at_units_end: bool,
    ended: bool,
    halted: bool,
}

impl<C> std::fmt::Debug for ContinuousControl<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContinuousControl")
            .field("last_epoch", &self.last_epoch)
            .field("released_through", &self.released_through)
            .finish_non_exhaustive()
    }
}

impl<C: ControlInput> ContinuousControl<C> {
    /// Frames from `control`'s messages.
    pub fn new(control: C) -> Self {
        Self {
            control,
            pending: None,
            last_epoch: None,
            open_epoch: None,
            released_through: None,
            assigned: Vec::new(),
            empty: Vec::new(),
            at_units_end: false,
            ended: false,
            halted: false,
        }
    }

    /// The same control input, starting at `first` (the run's first epoch, from the
    /// coordinator's start): its first frame is `EpochStart(first)`, and every
    /// `BarrierRequest` must close the epoch open at the time.
    #[must_use]
    pub fn starting_at(mut self, first: Arc<EpochContext>) -> Self {
        self.open_epoch = Some(first.epoch);
        self.pending = Some(first);
        self
    }

    /// Takes the units newly assigned by the requests read so far (R2), in arrival order: the
    /// task reads them from the `EpochStart` that followed their request on.
    pub fn take_assigned(&mut self) -> Vec<(SourceSplit, ReadUnit)> {
        std::mem::take(&mut self.assigned)
    }

    /// Takes the splits without rows that the requests read so far named, as
    /// [`take_assigned`](Self::take_assigned) does.
    pub(super) fn take_empty(&mut self) -> Vec<SourceSplit> {
        std::mem::take(&mut self.empty)
    }

    /// Whether the last `Barrier` returned waits for the epoch's units to end (R10 replay).
    pub(super) fn at_units_end(&self) -> bool {
        self.at_units_end
    }

    /// Whether a [`SourceControl::Halt`] was read: no further row may leave the input.
    pub(super) fn halted(&self) -> bool {
        self.halted
    }

    /// The newest epoch a [`SourceControl::Release`] named (R16 (b)).
    pub fn released_through(&self) -> Option<EpochId> {
        self.released_through
    }

    /// The next frame, or the word that a [`SourceControl::Halt`] was read: the input that races
    /// this one against its readers must see it before it polls them again.
    pub(super) async fn step(&mut self) -> Result<ControlStep, KrishivError> {
        if let Some(next) = self.pending.take() {
            return Ok(ControlStep::Frame(StreamFrame::EpochStart(next)));
        }
        if self.ended {
            return Ok(ControlStep::Ended);
        }
        loop {
            let Some(message) = self.control.next().await? else {
                // Only `End` ends the task: read as an end, a lost coordinator would let it
                // finish as if every row had been read.
                return Err(InternalError {
                    message: "stream source: the control input closed before End".to_owned(),
                }
                .into());
            };
            return match message {
                SourceControl::Release { epoch } => {
                    release(&mut self.released_through, epoch);
                    continue;
                }
                SourceControl::Halt => {
                    self.halted = true;
                    Ok(ControlStep::Halted)
                }
                SourceControl::End => {
                    self.ended = true;
                    Ok(ControlStep::Frame(StreamFrame::End))
                }
                SourceControl::StartEpoch { context, .. } => Err(InternalError {
                    message: format!(
                        "stream source: StartEpoch {:?} in the continuous profile",
                        context.epoch
                    ),
                }
                .into()),
                SourceControl::BarrierRequest {
                    epoch,
                    kind,
                    next,
                    units,
                    empty,
                    at_units_end,
                } => {
                    if self.halted
                        || self.last_epoch.is_some_and(|last| epoch <= last)
                        || self.open_epoch.is_some_and(|open| epoch != open)
                        // A planned replay (ADR 0085) may skip epochs: `next` only has to be later,
                        // and the request after this one has to close it.
                        || next.epoch <= epoch
                    {
                        return Err(InternalError {
                            message: format!(
                                "stream source: BarrierRequest {epoch:?} (next {:?}) after epoch {:?}",
                                next.epoch, self.last_epoch
                            ),
                        }
                        .into());
                    }
                    self.last_epoch = Some(epoch);
                    self.open_epoch = Some(next.epoch);
                    self.pending = Some(next);
                    self.assigned.extend(units);
                    self.empty.extend(empty);
                    self.at_units_end = at_units_end;
                    Ok(ControlStep::Frame(StreamFrame::Barrier(BarrierFrame {
                        epoch,
                        kind,
                    })))
                }
            };
        }
    }
}

impl<C: ControlInput> FrameInput for ContinuousControl<C> {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        Box::pin(async move {
            loop {
                match self.step().await? {
                    ControlStep::Frame(frame) => return Ok(Some((0, frame))),
                    ControlStep::Halted => {}
                    ControlStep::Ended => return Ok(None),
                }
            }
        })
    }
}
