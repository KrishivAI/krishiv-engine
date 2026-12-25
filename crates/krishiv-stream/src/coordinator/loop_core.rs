// SPDX-License-Identifier: Apache-2.0
//! The parts of the coordinator's loop (S2 §4.5) both profiles share: one `select` over
//! [`CoordinatorIo::next_event`] and the write lane (R12), event and write handling, the R16 (a)
//! close waits, the R16 (b) manifest deletes and releases, and the R14 `foreachBatch` call.
//!
//! [`super::run::EpochBatchedLoop`] and the continuous loop each hold one [`LoopCore`].

use std::collections::{BTreeMap, BTreeSet};
use std::future::poll_fn;
use std::task::Poll;

use futures::future::{BoxFuture, Either, select};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::stream::{EpochId, SourceOffset, SourceSplit, TaskId};

use super::cut::Assignment;
use super::epoch::{AckOutcome, EpochTracker};
use super::io::{BatchSinkHook, CoordinatorEvent, CoordinatorIo};
use super::retention::{Leaving, Retention};
use super::run::{CloseOutcome, LoopConfig};
use super::store::{CheckpointStore, CreateOutcome};
use super::write::{WriteDone, WriteKind, WriteLane};
use crate::ack::BarrierAck;
use crate::manifest::Manifest;
use crate::source::ReadUnit;
use crate::task::{AckKind, SourceControl};

pub(crate) fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// Whose tasks a close wait waits for (R16 (a)).
#[derive(Debug, Clone, Copy)]
pub(crate) enum Generation {
    /// The previous generation's, before this one's first manifest.
    Previous,
    /// This generation's, when it ends.
    Own,
}

/// What the `select` yielded.
pub(crate) enum Step {
    Event(CoordinatorEvent),
    Write(WriteDone),
}

/// The state and waits both loops share; see the module docs.
pub(crate) struct LoopCore<'a> {
    pub(crate) io: &'a dyn CoordinatorIo,
    pub(crate) store: &'a dyn CheckpointStore,
    pub(crate) lane: WriteLane<'a>,
    pub(crate) config: LoopConfig,
    pub(crate) retention: Retention,
    pub(crate) tracker: EpochTracker,
    pub(crate) assignment: Assignment,
    /// This generation's tasks that reported `Closed` (R16 (a)).
    pub(crate) closed: BTreeSet<TaskId>,
    /// The previous generation's tasks that reported `Closed` (R16 (a)).
    pub(crate) closed_previous: BTreeSet<TaskId>,
    /// This generation's tasks whose worker is dead: not waited for (R16 (a)).
    pub(crate) dead: BTreeSet<TaskId>,
    /// An older generation's tasks whose worker is dead.
    pub(crate) dead_previous: BTreeSet<TaskId>,
    /// Losses of an older generation's tasks read by this one, dropped (R11).
    pub(crate) stale_losses: u64,
    /// Splits an ended task held that had not ended, with its last position of each, if it read
    /// one (R15): the loop gives them to a live task.
    pub(crate) orphaned: Vec<(SourceSplit, Vec<(ReadUnit, SourceOffset)>)>,
    pub(crate) close: CloseOutcome,
    /// A cancelled `foreachBatch` call that did not return within its grace (S0 §2.7): the
    /// attempt is not retried, and a new start waits for it.
    pub(crate) straggler: Option<BoxFuture<'a, Result<(), KrishivError>>>,
}

impl<'a> LoopCore<'a> {
    /// A core over `io` and `store`, with `max_in_flight_checkpoints` as R11's bound and
    /// `retention` as R16 (b)'s.
    pub(crate) fn new(
        io: &'a dyn CoordinatorIo,
        store: &'a dyn CheckpointStore,
        config: LoopConfig,
        max_in_flight_checkpoints: u32,
        retention: Retention,
    ) -> Self {
        let tracker = EpochTracker::new(config.generation, max_in_flight_checkpoints);
        let assignment = Assignment::new(config.tasks.iter().copied());
        Self {
            io,
            store,
            lane: WriteLane::new(store),
            config,
            retention,
            tracker,
            assignment,
            closed: BTreeSet::new(),
            closed_previous: BTreeSet::new(),
            dead: BTreeSet::new(),
            dead_previous: BTreeSet::new(),
            stale_losses: 0,
            orphaned: Vec::new(),
            close: CloseOutcome {
                tried: false,
                all_closed: None,
            },
            straggler: None,
        }
    }

    /// Whether a task `which` waits for has not reported `Closed` and is not on a dead worker.
    pub(crate) fn any_unclosed(&self, which: Generation) -> bool {
        let (tasks, closed, dead) = match which {
            Generation::Previous => (
                &self.config.previous_tasks,
                &self.closed_previous,
                &self.dead_previous,
            ),
            Generation::Own => (&self.config.tasks, &self.closed, &self.dead),
        };
        tasks
            .iter()
            .any(|t| !closed.contains(t) && !dead.contains(t))
    }

    /// Records a dead worker's task: this generation's, or an older one's (R16 (a)).
    pub(crate) fn on_dead(&mut self, task: TaskId, generation: u32) {
        let _new = if generation == self.config.generation {
            self.dead.insert(task)
        } else {
            self.dead_previous.insert(task)
        };
    }

    /// Records a `Closed`: this generation's, or an older one's (R16 (a)).
    pub(crate) fn on_closed(&mut self, task: TaskId, generation: u32) {
        let _new = if generation == self.config.generation {
            self.closed.insert(task)
        } else {
            self.closed_previous.insert(task)
        };
    }

    /// R16 (a) after a failure or at the generation's end: waits until every task of this
    /// generation not on a dead worker reported `Closed` or the timeout passed, reading only
    /// `Closed` and dead-worker losses (the attempt already ended). Returns whether all closed.
    pub(crate) async fn wait_for_close(&mut self) -> bool {
        // Not strict, so no error and no `Cancel` stop it.
        let all = matches!(
            self.close_wait(Generation::Own, false).await,
            Ok(Some(true))
        );
        self.close.all_closed = Some(all);
        all
    }

    /// The close wait (R16 (a)) for `which`'s tasks: `Some(all closed)`; `None` on `Cancel` when
    /// `strict`. A strict wait handles every event as the epoch does (a lost task fails the
    /// attempt); a lenient one only records `Closed` and dead workers.
    pub(crate) async fn close_wait(
        &mut self,
        which: Generation,
        strict: bool,
    ) -> Result<Option<bool>, KrishivError> {
        if !self.any_unclosed(which) {
            return Ok(Some(true));
        }
        let io = self.io;
        let mut timer = io.sleep(self.config.close_timeout);
        loop {
            let step = {
                let step = self.step();
                futures::pin_mut!(step);
                match select(step, &mut timer).await {
                    Either::Left((step, _)) => step,
                    Either::Right(((), _)) => return Ok(Some(false)),
                }
            };
            match step {
                Step::Event(event) if strict => {
                    if !self.on_event(event)? {
                        self.drain().await;
                        return Ok(None);
                    }
                }
                Step::Event(event) => match event {
                    CoordinatorEvent::Closed { task, generation } => {
                        self.on_closed(task, generation);
                    }
                    CoordinatorEvent::TaskLost {
                        task,
                        generation,
                        worker_dead: true,
                        ..
                    } => self.on_dead(task, generation),
                    _ => {}
                },
                Step::Write(done) => {
                    if strict {
                        let _ = Self::on_write(done)?;
                    }
                }
            }
            if !self.any_unclosed(which) {
                return Ok(Some(true));
            }
        }
    }

    /// R16 (b): `epoch`'s manifest is durable; deletes the manifests that left retention, oldest
    /// first, then releases the newest one deleted to every live source task.
    pub(crate) async fn release(&mut self, epoch: EpochId) -> Result<(), KrishivError> {
        let leaving = self.retention.durable(epoch);
        let mut back = Leaving::default();
        for gone in leaving.unreadable {
            if self.store.delete(&Manifest::path(gone)).await.is_err() {
                back.unreadable.push(gone);
            }
        }
        let mut released = None;
        for gone in leaving.release {
            if !back.release.is_empty() || self.store.delete(&Manifest::path(gone)).await.is_err() {
                back.release.push(gone);
            } else {
                released = Some(gone);
            }
        }
        if !back.is_empty() {
            self.retention.retry(back);
        }
        let Some(through) = released else {
            return Ok(());
        };
        let tasks: Vec<TaskId> = self.assignment.tasks().collect();
        for task in tasks {
            self.io
                .send(task, SourceControl::Release { epoch: through })
                .await?;
        }
        Ok(())
    }

    /// One turn of the `select` (R12): the next event or the next finished write.
    pub(crate) async fn step(&mut self) -> Step {
        let event = self.io.next_event();
        let write = self.lane.next();
        futures::pin_mut!(write);
        match select(event, write).await {
            Either::Left((event, _)) => Step::Event(event),
            Either::Right((done, _)) => Step::Write(done),
        }
    }

    /// R14: the `foreachBatch` call for `epoch`, reading events meanwhile (S0 §2.7). A failure
    /// recorded before the call returns (a lost task, a refused ack) or a `Cancel` cancels the
    /// call's actions; the call is still waited for, since it holds the retry, and its outcome,
    /// an error or a normal return, is dropped: the failure is returned, or `None` on `Cancel`.
    /// That wait lasts at most twice `cancelGracePeriod`; a call still running then is kept as
    /// the straggler, so the failure is not retryable (`retryable`). With no such event
    /// the call's own result is returned; its error is the user's. No write is in flight here:
    /// the record's create finished and the previous epoch's writes were waited for.
    pub(crate) async fn call_hook(
        &mut self,
        hook: &'a dyn BatchSinkHook,
        epoch: EpochId,
    ) -> Result<Option<()>, KrishivError> {
        let mut call = hook.call(epoch);
        let failure = loop {
            match select(self.io.next_event(), &mut call).await {
                Either::Right((result, _)) => return result.map(Some),
                Either::Left((event, _)) => match self.on_event(event) {
                    Ok(true) => {}
                    Ok(false) => break None,
                    Err(e) => break Some(e),
                },
            }
        };
        // The cancel's own error is not the attempt's failure: the failure recorded first is
        // (S0 §2.7), and a cancelled query stays cancelled.
        let mut cancel = Some(hook.cancel(epoch));
        let mut timer = self
            .io
            .sleep(self.config.cancel_grace_period.saturating_mul(2));
        let mut returned = false;
        poll_fn(|cx| {
            if let Some(c) = cancel.as_mut()
                && c.as_mut().poll(cx).is_ready()
            {
                cancel = None;
            }
            if !returned && call.as_mut().poll(cx).is_ready() {
                returned = true;
            }
            if (returned && cancel.is_none()) || timer.as_mut().poll(cx).is_ready() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        if !returned {
            self.straggler = Some(call);
        }
        failure.map_or(Ok(None), Err)
    }

    /// Checkpoint `epoch`'s manifest bytes: its acks and the ended tasks' carried ones (R15),
    /// without the positions of splits a live task reads now.
    pub(crate) fn manifest(&self, epoch: EpochId) -> Result<Vec<u8>, KrishivError> {
        let carried = self
            .tracker
            .carried_acks(epoch, |split| self.assignment.owner(split).is_none());
        let acks: Vec<&BarrierAck> = self.tracker.acks(epoch).chain(&carried).collect();
        self.io.writer().manifest(epoch, &acks)
    }

    /// Handles an event; `Ok(false)` on `Cancel`.
    pub(crate) fn on_event(&mut self, event: CoordinatorEvent) -> Result<bool, KrishivError> {
        match event {
            CoordinatorEvent::Ack(ack) => {
                let _outcome: AckOutcome = self.tracker.ack(ack, AckKind::Barrier)?;
            }
            CoordinatorEvent::Ended(ack) => {
                let (task, ended) = (ack.task, ack.ended_splits.clone());
                let mut positions: BTreeMap<SourceSplit, Vec<(ReadUnit, SourceOffset)>> =
                    BTreeMap::new();
                for (split, unit, at) in &ack.source_positions {
                    positions
                        .entry(split.clone())
                        .or_default()
                        .push((unit.clone(), at.clone()));
                }
                // R15: only a taken end drops the task (another generation's is dropped).
                if let AckOutcome::Taken { .. } = self.tracker.ack(ack, AckKind::Ended)? {
                    for split in self.assignment.remove_task(task) {
                        if !ended.contains(&split) {
                            let at = positions.remove(&split).unwrap_or_default();
                            self.orphaned.push((split, at));
                        }
                    }
                }
            }
            CoordinatorEvent::Closed { task, generation } => self.on_closed(task, generation),
            CoordinatorEvent::TaskLost {
                task,
                generation,
                worker_dead,
                error,
            } => {
                if worker_dead {
                    self.on_dead(task, generation);
                }
                // Another generation's loss is stale (R11): that attempt already ended.
                if generation == self.config.generation {
                    return Err(error);
                }
                self.stale_losses += 1;
            }
            CoordinatorEvent::Cancel => return Ok(false),
        }
        Ok(true)
    }

    /// Checks a finished write: only `Created` goes on (R13).
    pub(crate) fn on_write(done: WriteDone) -> Result<(EpochId, WriteKind), KrishivError> {
        match done.outcome {
            CreateOutcome::Created => Ok((done.epoch, done.kind)),
            CreateOutcome::AlreadyExists => Err(internal(format!(
                "the {:?} file of epoch {} was created by another writer",
                done.kind, done.epoch.0
            ))),
            CreateOutcome::Unknown(e) => Err(e),
        }
    }

    /// Waits for the write `(epoch, kind)`, reading events meanwhile; `None` on `Cancel`, once the
    /// write in flight finished (R12).
    pub(crate) async fn wait_write(
        &mut self,
        epoch: EpochId,
        kind: WriteKind,
    ) -> Result<Option<()>, KrishivError> {
        loop {
            match self.step().await {
                Step::Event(event) => {
                    if !self.on_event(event)? {
                        let _dropped = self.lane.fail();
                        self.drain().await;
                        return Ok(None);
                    }
                }
                Step::Write(done) => {
                    if Self::on_write(done)? == (epoch, kind) {
                        return Ok(Some(()));
                    }
                }
            }
        }
    }

    /// Waits for `sleep` (the driver's idle or interval wait, S4 §2) while reading events, so a
    /// `Cancel` or a task's loss is seen at once: `Some(())` when `sleep` finished, `None` on
    /// `Cancel` (the write in flight finished first, R12); a loss of this generation's task is
    /// the error `on_event` gives.
    pub(crate) async fn idle(
        &mut self,
        sleep: BoxFuture<'_, ()>,
    ) -> Result<Option<()>, KrishivError> {
        let mut sleep = sleep;
        loop {
            let step = {
                let step = self.step();
                futures::pin_mut!(step);
                match select(step, &mut sleep).await {
                    Either::Left((step, _)) => step,
                    Either::Right(((), _)) => return Ok(Some(())),
                }
            };
            match step {
                Step::Event(event) => {
                    if !self.on_event(event)? {
                        let _dropped = self.lane.fail();
                        self.drain().await;
                        return Ok(None);
                    }
                }
                Step::Write(done) => {
                    let _ = Self::on_write(done)?;
                }
            }
        }
    }

    /// Waits until every task `epoch` waits for acked; `None` on `Cancel`.
    pub(crate) async fn wait_acks(&mut self, epoch: EpochId) -> Result<Option<()>, KrishivError> {
        while !self.tracker.all_acked(epoch) {
            match self.step().await {
                Step::Event(event) => {
                    if !self.on_event(event)? {
                        self.drain().await;
                        return Ok(None);
                    }
                }
                Step::Write(done) => {
                    let _ = Self::on_write(done)?;
                }
            }
        }
        Ok(Some(()))
    }

    /// Lets the write in flight finish (R12); the queue was dropped or is empty.
    pub(crate) async fn drain(&mut self) {
        while self.lane.in_flight().is_some() {
            let _done = self.lane.next().await;
        }
    }
}
