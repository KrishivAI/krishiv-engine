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
//! record's start on, R2).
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
//! is held: the control input is not read again and the units are read until every one reported
//! `End` or `SplitEnd`; then its `Barrier` is returned, and after that barrier's cut every unit
//! that ended is dropped.
//!
//! With a [`WatermarkAssigner`] the input also sends the task's watermark, and its cuts hold the
//! watermark of each split.
//!
//! After a [`SourceControl::Halt`](super::SourceControl::Halt) the input opens and reads nothing and
//! waits for `End`: no barrier follows, so no cut could hold a further row. A batch handed on before
//! it is still written.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::future::{BoxFuture, pending, select, select_all};
use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::stream::StreamFrame;
use krishiv_memory::Clock;
use krishiv_types::stream::{EpochId, SourceSplit};

use super::FrameInput;
use super::run::SourceCut;
use super::source::{
    ContinuousControl, ControlInput, DEFAULT_IDLE_BACKOFF, WATERMARK_RUN, check_units, idle_sleep,
    yield_once,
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

/// What a turn of the input's race gave.
enum Turn {
    Control(Result<Option<(usize, StreamFrame)>, KrishivError>),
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
    opening: Option<Opening>,
    started: bool,
    first: usize,
    /// A frame with a cut, waiting for the units to open or (`at_units_end`) to end.
    held: Option<StreamFrame>,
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
            .field("held", &self.held.is_some())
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
            opening: None,
            started: false,
            first: 0,
            held: None,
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

    /// The held frame, once what it waits for is over: every unit is open and, for an
    /// `at_units_end` barrier, ended.
    fn take_held(&mut self) -> Option<StreamFrame> {
        if self.units_opening() || (self.drop_ended && self.units.iter().any(|u| !u.done)) {
            return None;
        }
        self.held.take()
    }

    /// Takes the control input's frame: an `EpochStart` queues the units its request assigned;
    /// an `at_units_end` barrier is held (`None`) until the epoch's units ended, and a frame
    /// with a cut until every unit has a reader to give its position.
    fn control_frame(
        &mut self,
        next: Result<Option<(usize, StreamFrame)>, KrishivError>,
    ) -> Result<Option<Option<StreamFrame>>, KrishivError> {
        let frame = next?.map(|(_, frame)| frame);
        match &frame {
            Some(StreamFrame::EpochStart(context)) => {
                let assigned = self.control.take_assigned();
                check_units(self.source.id(), &assigned)?;
                self.to_open.extend(assigned);
                if let Some(watermark) = &mut self.watermark {
                    let assigned = self.to_open.iter().map(|(split, _)| split);
                    watermark.start_epoch(context.batch_timestamp_us, assigned);
                }
                self.started = true;
            }
            Some(StreamFrame::Barrier(_)) if self.control.at_units_end() => {
                self.held = frame;
                self.drop_ended = true;
                return Ok(None);
            }
            Some(StreamFrame::Barrier(_) | StreamFrame::End)
                if self.started && self.units_opening() =>
            {
                self.held = frame;
                return Ok(None);
            }
            _ => {}
        }
        Ok(Some(frame))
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
            if !self.started {
                let next = self.control.next().await;
                match self.control_frame(next)? {
                    Some(frame) => return Ok(frame),
                    None => continue,
                }
            }
            if let Some(held) = self.take_held() {
                return Ok(Some(held));
            }
            // After a halt only the control input is read. No barrier is held then: while one is,
            // the control input waits.
            let halted = self.control.halted();
            if !halted {
                self.start_opening();
            }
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
                // While a frame is held the control input waits.
                let control = self.held.is_none().then_some(&mut self.control);
                let opening = self.opening.as_mut();
                let control = std::pin::pin!(async {
                    match control {
                        Some(control) => Turn::Control(control.next().await),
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
                // The control input first, so a pending barrier is not starved.
                select(control, select(opened, read).map(|e| e.factor_first().0))
                    .await
                    .factor_first()
                    .0
            };
            let (index, event) = match turn {
                Turn::Control(control) => match self.control_frame(control)? {
                    Some(frame) => return Ok(frame),
                    None => continue,
                },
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
                // The halt was read in this very turn: the row is not handed on, and no cut follows
                // that could hold its position.
                Turn::Read(..) if self.control.halted() => continue,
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
