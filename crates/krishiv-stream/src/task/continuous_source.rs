// SPDX-License-Identifier: Apache-2.0
//! [`ContinuousSourceInput`]: a continuous source task's input over every unit assigned to it
//! (S2 R2, R3).
//!
//! The task starts with the open-ended units the coordinator's start gave it, and gains one per
//! unit a [`SourceControl::BarrierRequest`](super::SourceControl::BarrierRequest) assigns: the
//! request's `Barrier(e)` cuts before the new unit is read, and the reader is opened before
//! anything after `EpochStart(e+1)` is read, so the unit's rows all fall in `e+1` or later and
//! the next barrier's cut holds its position (from the record's start on, R2).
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

use std::sync::Arc;
use std::time::Duration;

use futures::future::{BoxFuture, Either, select, select_all};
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
    watermark_hint_us: Option<i64>,
}

/// A reader being opened, kept so a dropped `next` does not lose the unit.
type Opening = (
    SourceSplit,
    ReadUnit,
    BoxFuture<'static, krishiv_exec::Result<Box<dyn SplitReader>>>,
);

/// A continuous source task's input over every unit assigned to it (see the module docs).
pub struct ContinuousSourceInput<C> {
    source: Arc<dyn StreamSource>,
    control: ContinuousControl<C>,
    clock: Arc<dyn Clock>,
    idle_backoff: Duration,
    units: Vec<OpenUnit>,
    to_open: Vec<(SourceSplit, ReadUnit)>,
    opening: Option<Opening>,
    started: bool,
    first: usize,
    /// An `at_units_end` barrier waiting for the epoch's units to end.
    held: Option<StreamFrame>,
    /// The next cut drops every unit that ended (it closes a held barrier's epoch).
    drop_ended: bool,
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
            to_open: units,
            opening: None,
            started: false,
            first: 0,
            held: None,
            drop_ended: false,
        })
    }

    /// The same input with another idle backoff.
    #[must_use]
    pub fn with_idle_backoff(mut self, backoff: Duration) -> Self {
        self.idle_backoff = backoff;
        self
    }

    /// The splits of the units the task reads now, in the order they were opened.
    pub fn splits(&self) -> Vec<SourceSplit> {
        self.units.iter().map(|u| u.split.clone()).collect()
    }

    /// The lowest latest watermark hint over the units that gave one, microseconds (S5 turns
    /// it into frames).
    pub fn watermark_hint_us(&self) -> Option<i64> {
        self.units.iter().filter_map(|u| u.watermark_hint_us).min()
    }

    /// The newest epoch a `Release` named (R16 (b)).
    pub fn released_through(&self) -> Option<EpochId> {
        self.control.released_through()
    }

    /// Opens the units waiting to be read, one at a time, the pending open kept across a
    /// dropped call.
    async fn open_pending(&mut self) -> Result<(), KrishivError> {
        loop {
            if self.opening.is_none() {
                if self.to_open.is_empty() {
                    return Ok(());
                }
                let (split, unit) = self.to_open.remove(0);
                let source = Arc::clone(&self.source);
                let at = unit.clone();
                self.opening = Some((
                    split,
                    unit,
                    Box::pin(async move { source.reader(at).await }),
                ));
            }
            if let Some((split, unit, open)) = &mut self.opening {
                let reader = open.await;
                let (split, unit) = (split.clone(), unit.clone());
                self.opening = None;
                self.units.push(OpenUnit {
                    split,
                    unit,
                    reader: reader?,
                    done: false,
                    split_ended: false,
                    idle: None,
                    watermark_hint_us: None,
                });
            }
        }
    }

    /// Takes the control input's frame: an `EpochStart` queues the units its request assigned;
    /// an `at_units_end` barrier is held (`None`) until the epoch's units ended.
    fn control_frame(
        &mut self,
        next: Result<Option<(usize, StreamFrame)>, KrishivError>,
    ) -> Result<Option<Option<StreamFrame>>, KrishivError> {
        let frame = next?.map(|(_, frame)| frame);
        match &frame {
            Some(StreamFrame::EpochStart(_)) => {
                let assigned = self.control.take_assigned();
                check_units(self.source.id(), &assigned)?;
                self.to_open.extend(assigned);
                self.started = true;
            }
            Some(StreamFrame::Barrier(_)) if self.control.at_units_end() => {
                self.held = frame;
                self.drop_ended = true;
                return Ok(None);
            }
            _ => {}
        }
        Ok(Some(frame))
    }

    async fn next_frame(&mut self) -> Result<Option<StreamFrame>, KrishivError> {
        let mut hints = 0usize;
        loop {
            if !self.started {
                let next = self.control.next().await;
                match self.control_frame(next)? {
                    Some(frame) => return Ok(frame),
                    None => continue,
                }
            }
            self.open_pending().await?;
            let live: Vec<usize> = (0..self.units.len())
                .map(|i| (self.first + i) % self.units.len())
                .filter(|&i| !self.units[i].done)
                .collect();
            if live.is_empty() {
                if let Some(held) = self.held.take() {
                    return Ok(Some(held));
                }
                let next = self.control.next().await;
                match self.control_frame(next)? {
                    Some(frame) => return Ok(frame),
                    None => continue,
                }
            }
            self.first = self.first.wrapping_add(1);
            let outcome = {
                let mut slots: Vec<Option<&mut OpenUnit>> =
                    self.units.iter_mut().map(Some).collect();
                let reads: Vec<_> = live
                    .iter()
                    .filter_map(|&i| slots.get_mut(i)?.take().map(|open| Box::pin(read(i, open))))
                    .collect();
                if self.held.is_some() {
                    // A held barrier: the control input waits until the units ended.
                    Either::Right(select_all(reads).await.0)
                } else {
                    // The control input first, so a pending barrier is not starved.
                    match select(self.control.next(), select_all(reads)).await {
                        Either::Left((control, _)) => Either::Left(control),
                        Either::Right(((read, _, _), _)) => Either::Right(read),
                    }
                }
            };
            let (index, event) = match outcome {
                Either::Left(control) => match self.control_frame(control)? {
                    Some(frame) => return Ok(frame),
                    None => continue,
                },
                Either::Right(read) => read,
            };
            // `index` is one of `live`, so in range.
            let open = &mut self.units[index];
            match event? {
                SplitEvent::Data(batch) => return Ok(Some(StreamFrame::Data(batch))),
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
                }
                SplitEvent::Idle => {
                    open.idle = Some(idle_sleep(self.clock.as_ref(), self.idle_backoff)?);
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
        for open in &self.units {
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
