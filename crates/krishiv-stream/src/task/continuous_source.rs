// SPDX-License-Identifier: Apache-2.0
//! [`ContinuousSourceInput`]: a continuous source task's input over every unit assigned to it
//! (S2 R2, R3).
//!
//! The task starts with the open-ended units the coordinator's start gave it, and gains one per
//! unit a [`SourceControl::BarrierRequest`](super::SourceControl::BarrierRequest) assigns: the
//! request's `Barrier(e)` cuts before the new unit is read, and its reader is opened after
//! `EpochStart(e+1)`, so the unit's rows all fall in `e+1` or later. The open races the other
//! readers and the control input, so a slow one stops neither; a `Barrier` or `End` that comes
//! meanwhile is held until the unit is open, so its cut holds the unit's position (from the
//! record's start on, R2). The control input is read on while a frame is held, and the frames that
//! follow it wait behind it, in order.
//!
//! Its readers race each other and the control input, the control input first (as in
//! [`SourceInput`](super::SourceInput)), so a barrier request is never starved; the readers are
//! polled from a rotating first one, so one always-ready reader does not starve the others. A
//! reader that reports [`SplitEvent::Idle`] waits the backoff on the task's clock alone: the
//! other readers keep reading. The wait is kept with the reader, so a dropped `next` (the race
//! with cancellation) loses neither rows nor the wait's deadline. No reader is read before the
//! first `EpochStart`.
//!
//! The cut at a `Barrier` or `End` holds every open unit's position; a unit whose reader
//! reported [`SplitEvent::SplitEnd`] is in that cut once, with its split in `ended_splits`, and
//! is then dropped. A unit that reported [`SplitEvent::End`] keeps its last position in every
//! cut.
//!
//! A request with `at_units_end` (R10 replay: the epoch's units are bounded, ending at its cut)
//! is held: the units are read until every one reported `End` or `SplitEnd`; then its `Barrier` is
//! returned, and after that barrier's cut every unit that ended is dropped.
//!
//! With a [`WatermarkAssigner`] the input also sends the task's watermark, and its cuts hold the
//! watermark of each split.
//!
//! A [`SourceControl::Halt`](super::SourceControl::Halt) works at once, also while a frame is held:
//! no unit is read again, so no further row leaves the input. A batch handed on before it is still
//! written. What the barriers requested before it then get:
//! - A held barrier still needs each unit's position, so the units left are opened, but not read.
//! - A held `at_units_end` barrier whose units did not end can no longer come: its cut is the epoch's
//!   recorded end, and the rows up to there are not read. The input fails, which ends the run with the
//!   refusal that halted it; the epoch is replayed again at the next start.
//! - Without a barrier held, the units left are not opened, and the input waits for `End`.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::future::{BoxFuture, pending, select, select_all};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::StreamFrame;
use krishiv_memory::Clock;
use krishiv_types::stream::{EpochId, SourceSplit};

use super::FrameInput;
use super::run::SourceCut;
use super::source::{
    ContinuousControl, ControlInput, ControlStep, DEFAULT_IDLE_BACKOFF, WATERMARK_RUN, check_units,
    idle_sleep, yield_once,
};
use super::watermark_assigner::WatermarkAssigner;
use crate::source::{ReadUnit, SplitEvent, SplitReader, StreamSource};

/// One unit the task reads.
struct OpenUnit {
    split: SourceSplit,
    unit: ReadUnit,
    reader: Box<dyn SplitReader>,
    /// The reader reported `End` or `SplitEnd`.
    done: bool,
    /// The reader reported `SplitEnd`: the next cut names the split, then the unit is dropped.
    split_ended: bool,
    /// The backoff after an `Idle`, kept so a dropped read keeps its deadline.
    idle: Option<BoxFuture<'static, ()>>,
    /// The first `Idle` since the unit's last rows.
    idle_since: Option<Instant>,
    watermark_hint_us: Option<i64>,
}

/// A reader being opened, kept so a dropped `next` does not lose the unit.
type Opening = (
    SourceSplit,
    ReadUnit,
    BoxFuture<'static, krishiv_exec::Result<Box<dyn SplitReader>>>,
);

/// A control frame that waits for its turn, with what its request said.
struct Queued {
    frame: StreamFrame,
    /// An `EpochStart`'s: the units read from it on.
    units: Vec<(SourceSplit, ReadUnit)>,
    /// An `EpochStart`'s: the splits of the task without rows in it (a replayed epoch).
    empty: Vec<SourceSplit>,
    /// A `Barrier`'s: it waits for the epoch's units to end.
    at_units_end: bool,
}

/// What a turn of the input's race gave.
enum Turn {
    Control(Result<ControlStep, KrishivError>),
    Opened(krishiv_exec::Result<Box<dyn SplitReader>>),
    Read(usize, krishiv_exec::Result<SplitEvent>),
}

/// A continuous source task's input over every unit assigned to it (see the module docs).
pub struct ContinuousSourceInput<C> {
    source: Arc<dyn StreamSource>,
    control: ContinuousControl<C>,
    clock: Arc<dyn Clock>,
    idle_backoff: Duration,
    units: Vec<OpenUnit>,
    to_open: VecDeque<(SourceSplit, ReadUnit)>,
    /// The splits without rows in the first epoch, until it starts.
    empty: Vec<SourceSplit>,
    opening: Option<Opening>,
    started: bool,
    first: usize,
    /// The control frames not returned yet, in order: the first waits for the units to open or
    /// (`at_units_end`) to end, the others for the first. At most the coordinator's barriers in
    /// flight.
    queue: VecDeque<Queued>,
    /// The next cut drops every unit that ended (it closes a held barrier's epoch).
    drop_ended: bool,
    /// The task's watermark, if it assigns one.
    watermark: Option<WatermarkAssigner>,
}

impl<C> std::fmt::Debug for ContinuousSourceInput<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let units: Vec<_> = self.units.iter().map(|u| &u.split).collect();
        f.debug_struct("ContinuousSourceInput")
            .field("source", &self.source)
            .field("units", &units)
            .field("to_open", &self.to_open.len())
            .field("started", &self.started)
            .field("queued", &self.queue.len())
            .finish_non_exhaustive()
    }
}

impl<C: ControlInput> ContinuousSourceInput<C> {
    /// An input reading `units` of `source` from the first `EpochStart` on, and every unit
    /// `control` assigns later; it backs off on `clock` when a reader is idle.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a unit is not one of `source`'s.
    pub fn new(
        source: Arc<dyn StreamSource>,
        control: ContinuousControl<C>,
        units: Vec<(SourceSplit, ReadUnit)>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, KrishivError> {
        check_units(source.id(), &units)?;
        Ok(Self {
            source,
            control,
            clock,
            idle_backoff: DEFAULT_IDLE_BACKOFF,
            units: Vec::new(),
            to_open: units.into(),
            empty: Vec::new(),
            opening: None,
            started: false,
            first: 0,
            queue: VecDeque::new(),
            drop_ended: false,
            watermark: None,
        })
    }

    /// The same input with another idle backoff.
    #[must_use]
    pub fn with_idle_backoff(mut self, backoff: Duration) -> Self {
        self.idle_backoff = backoff;
        self
    }

    /// The same input, which sends the watermark `assigner` makes of its rows: the frame that
    /// carries a new value follows the frame that changed it.
    #[must_use]
    pub fn with_watermark(mut self, assigner: WatermarkAssigner) -> Self {
        self.watermark = Some(assigner);
        self
    }

    /// The same input, whose task also has the splits `empty`, without rows in the first epoch: they
    /// count for its watermark ([`SourceControl::BarrierRequest`](super::SourceControl)).
    #[must_use]
    pub fn with_empty_splits(mut self, empty: Vec<SourceSplit>) -> Self {
        self.empty = empty;
        self
    }

    /// The splits of the units the task reads now, in the order they were opened.
    pub fn splits(&self) -> Vec<SourceSplit> {
        self.units.iter().map(|u| u.split.clone()).collect()
    }

    /// The lowest latest watermark hint over the units that gave one, microseconds. The
    /// [`WatermarkAssigner`] does not use it.
    pub fn watermark_hint_us(&self) -> Option<i64> {
        self.units.iter().filter_map(|u| u.watermark_hint_us).min()
    }

    /// The newest epoch a `Release` named (R16 (b)).
    pub fn released_through(&self) -> Option<EpochId> {
        self.control.released_through()
    }

    /// Starts opening the next waiting unit, one at a time; the open is kept across a dropped
    /// call.
    fn start_opening(&mut self) {
        if self.opening.is_some() {
            return;
        }
        let Some((split, unit)) = self.to_open.pop_front() else {
            return;
        };
        let source = Arc::clone(&self.source);
        let at = unit.clone();
        self.opening = Some((
            split,
            unit,
            Box::pin(async move { source.reader(at).await }),
        ));
    }

    /// Whether a unit of the epoch has no reader yet.
    fn units_opening(&self) -> bool {
        self.opening.is_some() || !self.to_open.is_empty()
    }

    /// Queues what the control input gave, with the units its request assigned; `false` once
    /// nothing follows.
    fn queue_control(&mut self, step: ControlStep) -> Result<bool, KrishivError> {
        let frame = match step {
            ControlStep::Frame(frame) => frame,
            ControlStep::Halted => return Ok(true),
            ControlStep::Ended => return Ok(false),
        };
        let mut queued = Queued {
            units: Vec::new(),
            empty: Vec::new(),
            at_units_end: false,
            frame,
        };
        match &queued.frame {
            StreamFrame::EpochStart(_) => {
                queued.units = self.control.take_assigned();
                check_units(self.source.id(), &queued.units)?;
                queued.empty = self.control.take_empty();
            }
            StreamFrame::Barrier(_) => queued.at_units_end = self.control.at_units_end(),
            _ => {}
        }
        self.queue.push_back(queued);
        Ok(true)
    }

    /// The first queued frame, once what it waits for is over: for a frame with a cut every unit
    /// is open and, for an `at_units_end` barrier, ended. An `EpochStart` hands over its units.
    fn take_queued(&mut self) -> Option<StreamFrame> {
        let first = self.queue.front()?;
        let waits = match &first.frame {
            StreamFrame::Barrier(_) | StreamFrame::End => {
                (self.started && self.units_opening())
                    || (first.at_units_end && self.units.iter().any(|u| !u.done))
            }
            _ => false,
        };
        if waits {
            return None;
        }
        let first = self.queue.pop_front()?;
        if let StreamFrame::EpochStart(context) = &first.frame {
            self.to_open.extend(first.units);
            self.empty.extend(first.empty);
            let empty = std::mem::take(&mut self.empty);
            if let Some(watermark) = &mut self.watermark {
                let assigned = self.to_open.iter().map(|(split, _)| split);
                watermark.start_epoch(
                    (context.epoch, context.batch_timestamp_us),
                    assigned.chain(&empty),
                );
            }
            self.started = true;
        }
        self.drop_ended |= first.at_units_end;
        Some(first.frame)
    }

    /// What a halt leaves to do (see the module docs): the units left are opened only for a
    /// barrier that is held.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the first held barrier waits for units that are not read any more.
    fn after_halt(&mut self) -> Result<(), KrishivError> {
        if let Some(Queued {
            frame: StreamFrame::Barrier(barrier),
            at_units_end: true,
            ..
        }) = self.queue.front()
        {
            return Err(InternalError {
                message: format!(
                    "stream source: the run was halted before epoch {} was read again to its end",
                    barrier.epoch.0
                ),
            }
            .into());
        }
        let barrier = |q: &Queued| matches!(q.frame, StreamFrame::Barrier(_));
        if !self.queue.iter().any(barrier) {
            self.to_open.clear();
            self.opening = None;
        }
        Ok(())
    }

    /// Tells the assigner that the unit `index` had nothing to read. Its split may be idle only
    /// when none of the split's units has rows or waits for its reader.
    fn found_nothing(&mut self, index: usize) {
        let now = self.clock.now();
        let Some(open) = self.units.get_mut(index) else {
            return;
        };
        open.idle_since.get_or_insert(now);
        let split = &self.units[index].split;
        let opening = self.opening.iter().map(|(split, _, _)| split);
        let waiting = self.to_open.iter().map(|(split, _)| split);
        if opening.chain(waiting).any(|s| s == split) {
            return;
        }
        let since = self
            .units
            .iter()
            .filter(|u| !u.done && u.split == *split)
            .try_fold(None, |latest, u| Some(latest.max(Some(u.idle_since?))));
        if let (Some(watermark), Some(Some(since))) = (&mut self.watermark, since) {
            watermark.found_nothing(split, since, now);
        }
    }

    async fn next_frame(&mut self) -> Result<Option<StreamFrame>, KrishivError> {
        let mut hints = 0usize;
        loop {
            // First of all, so the new value is in the epoch of the rows that made it, before the
            // barrier whose cut holds it.
            if let Some(frame) = self
                .watermark
                .as_mut()
                .and_then(WatermarkAssigner::take_frame)
            {
                return Ok(Some(StreamFrame::Watermark(frame)));
            }
            if let Some(frame) = self.take_queued() {
                return Ok(Some(frame));
            }
            if !self.started {
                let step = self.control.step().await?;
                if !self.queue_control(step)? {
                    return Ok(None);
                }
                continue;
            }
            let halted = self.control.halted();
            if halted {
                self.after_halt()?;
                // An `End` that waited for the units dropped just now.
                if let Some(frame) = self.take_queued() {
                    return Ok(Some(frame));
                }
            }
            self.start_opening();
            let live: Vec<usize> = (0..self.units.len())
                .map(|i| (self.first + i) % self.units.len())
                .filter(|&i| !halted && !self.units[i].done)
                .collect();
            self.first = self.first.wrapping_add(1);
            let turn = {
                let mut slots: Vec<Option<&mut OpenUnit>> =
                    self.units.iter_mut().map(Some).collect();
                let reads: Vec<_> = live
                    .iter()
                    .filter_map(|&i| slots.get_mut(i)?.take().map(|open| Box::pin(read(i, open))))
                    .collect();
                // Nothing follows a queued `End`.
                let last = (self.queue.back()).is_some_and(|q| matches!(q.frame, StreamFrame::End));
                let control = (!last).then_some(&mut self.control);
                let opening = self.opening.as_mut();
                let control = std::pin::pin!(async {
                    match control {
                        Some(control) => Turn::Control(control.step().await),
                        None => pending().await,
                    }
                });
                let opened = std::pin::pin!(async {
                    match opening {
                        Some((_, _, open)) => Turn::Opened(open.await),
                        None => pending().await,
                    }
                });
                let read = std::pin::pin!(async {
                    if reads.is_empty() {
                        return pending().await;
                    }
                    let (index, event) = select_all(reads).await.0;
                    Turn::Read(index, event)
                });
                // The control input first, so a pending barrier is not starved and no reader is
                // polled in the turn that reads a halt: a row read then would be dropped, with its
                // position in the cut of a barrier that is held.
                select(control, select(opened, read).map(|e| e.factor_first().0))
                    .await
                    .factor_first()
                    .0
            };
            let (index, event) = match turn {
                Turn::Control(step) => {
                    if !self.queue_control(step?)? {
                        return Ok(None);
                    }
                    continue;
                }
                Turn::Opened(reader) => {
                    if let Some((split, unit, _)) = self.opening.take() {
                        self.units.push(OpenUnit {
                            split,
                            unit,
                            reader: reader?,
                            done: false,
                            split_ended: false,
                            idle: None,
                            idle_since: None,
                            watermark_hint_us: None,
                        });
                    }
                    continue;
                }
                Turn::Read(index, event) => (index, event),
            };
            // `index` is one of `live`, so in range.
            let open = &mut self.units[index];
            match event? {
                SplitEvent::Data(batch) => {
                    open.idle_since = None;
                    if let Some(watermark) = &mut self.watermark {
                        watermark.observe(&open.split, &batch)?;
                    }
                    return Ok(Some(StreamFrame::Data(batch)));
                }
                SplitEvent::Watermark(us) => {
                    open.watermark_hint_us = Some(us);
                    hints += 1;
                    if hints >= WATERMARK_RUN {
                        hints = 0;
                        yield_once().await;
                    }
                }
                SplitEvent::End => open.done = true,
                SplitEvent::SplitEnd => {
                    open.done = true;
                    open.split_ended = true;
                    if let Some(watermark) = &mut self.watermark {
                        watermark.end_split(&open.split);
                    }
                }
                SplitEvent::Idle => {
                    open.idle = Some(idle_sleep(self.clock.as_ref(), self.idle_backoff)?);
                    self.found_nothing(index);
                }
            }
        }
    }
}

/// One unit's next event, after its idle backoff if one is pending.
async fn read(index: usize, open: &mut OpenUnit) -> (usize, krishiv_exec::Result<SplitEvent>) {
    if let Some(wait) = &mut open.idle {
        wait.await;
        open.idle = None;
    }
    (index, open.reader.next().await)
}

impl<C: ControlInput> FrameInput for ContinuousSourceInput<C> {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        Box::pin(async move { Ok(self.next_frame().await?.map(|frame| (0, frame))) })
    }

    fn barrier_cut(&mut self) -> SourceCut {
        let mut cut = SourceCut::default();
        if let Some(watermark) = &self.watermark {
            cut.watermarks.push(watermark.watermark());
            cut.split_watermarks = watermark.split_watermarks();
        }
        for open in &mut self.units {
            cut.gaps.extend(open.reader.take_gaps());
            let requests = open.reader.requests();
            (cut.requests).extend(requests.map(|sent| (open.split.clone(), sent)));
            cut.positions.push((
                open.split.clone(),
                open.unit.clone(),
                open.reader.position(),
            ));
            if open.split_ended && !cut.ended_splits.contains(&open.split) {
                cut.ended_splits.push(open.split.clone());
            }
        }
        if std::mem::take(&mut self.drop_ended) {
            self.units.retain(|open| !open.done);
        } else {
            self.units.retain(|open| !open.split_ended);
        }
        cut
    }
}
