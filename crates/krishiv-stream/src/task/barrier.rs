// SPDX-License-Identifier: Apache-2.0
//! [`BarrierStep`]: the [`FrameStep`] that runs a task's operators between barriers (S2 §2, S0
//! §2.6, §3.1, §3.2). A task's chain is a list of [`Stage`]s: stream-safe krishiv-exec operators
//! (stateless) and [`StreamStateOp`]s (stateful). The step pushes each batch through the chain,
//! one output per [`next_output`](FrameStep::next_output) (it always runs the deepest stage that
//! has input, so a stage's output reaches the end before the stage is asked again), and at
//! control frames it queues the stages' drains in order:
//!
//! - **`EpochStart(ctx)`**: the stateful stages' local state is opened once (the first epoch);
//!   the stateless stages' local state is rebuilt from a per-epoch krishiv-exec
//!   [`TaskContext`] the [`EpochContexts`] factory makes. The frame is forwarded first, then
//!   each stateful stage gets `emit(EpochStart)`, last stage first, so no stage sees rows before
//!   its own `EpochStart`. In band, a stage gets the context with the watermark this task has
//!   reached, which is past the context's own: the record is written before the rows of the epoch
//!   before it, so its value would take the late-row filter back. The next task gets the frame as
//!   it came.
//! - **`Watermark(w)`**: forwarded. In the [`WatermarkFrom::InBand`] (continuous) profile, a
//!   watermark past the last one first gives each stateful stage, in order,
//!   `emit(Watermark { for_late_events: last, for_eviction: w })`, in whole milliseconds: the
//!   records and the manifest keep no more, so a restart filters the same rows. The epoch-batched
//!   profile
//!   ([`WatermarkFrom::Record`]) takes the watermark from the epoch record instead.
//! - **`Barrier(b)`**: per stage in order, a stateless stage's `finish` until `None`, then (for
//!   `needs_flush`) `end_input` and `flush` until `Done`; a stateful stage's
//!   `emit(Watermark(ctx.watermark))` (Record profile only), `emit(ProcessingTime)` and
//!   `emit(Barrier)`. Each drain's output goes through the later stages before the next drain
//!   step. Then the barrier is forwarded with its ack and the stateless local state is dropped.
//! - **`End`** (S2 R15): inside an epoch, the barrier drains run as a checkpoint of that epoch,
//!   then `End` is forwarded with an [`AckKind::Ended`](super::AckKind::Ended) ack covering the
//!   rows after the last barrier. After a barrier (or before any epoch) there is nothing to
//!   cover, so `End` goes out with no ack.
//!
//! **Memory.** A stateless `NeedMemory { bytes }` is reserved through the stage's memory
//! consumer and parked as its grant credit (the operator's retry `try_grow` takes it), as the
//! pipeline driver does; `FlushOutput::NeedMemory` the same way without aborting a query (no
//! credit means the step takes its fallback). A stateful `NeedMemory` asks the operator to
//! `spill`; when that frees nothing the bytes are reserved as for a stateless stage. What a
//! `prefetch` slice pins is reserved before the call and held until that slice is processed.
//!
//! **Acks.** The ack of `Barrier(e)` carries the barrier's source positions, the rows read and
//! written since the last ack and, at a checkpoint barrier only, the stateful stages' state
//! snapshots (snapshots at an epoch-only barrier are an `INTERNAL_ERROR`). A chain with an
//! [`EventTimeGuard`] also acks its watermark's event-time statistics and future rows.
//!
//! The current timestamp of krishiv-exec expressions is still fixed at plan time; carrying the
//! epoch's batch timestamp into exec expressions goes through the per-epoch context factory
//! later.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind, InputState, StreamFrame};
use krishiv_exec::{FlushOutput, LocalState, Operator, OperatorOutput, TaskContext};
use krishiv_memory::{MemoryError, Reservation};
use krishiv_state::StateSnapshot;
use krishiv_types::bad_record::BadRecords;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, EpochId, SourceSplit, WatermarkId, WatermarkView};

use super::run::{FrameStep, SourcePositions, StepInput, cancellable};
use super::source::{WATERMARK_RUN, yield_once};
use crate::ack::{BarrierAck, EventTimeStats};
use crate::bad_records::BadRecordsWriter;
use crate::context::StreamTaskContext;
use crate::data_loss::SourceGap;
use crate::future_rows::{EventTimeGuard, FutureRowsAction, FutureRowsPolicy, FutureRowsWriter};
use crate::key_load::KeyLoad;
use crate::late_rows::LateRowsWriter;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::propagate::StatefulOpId;
use crate::sink::PreparedTxn;

/// One operator of a task's chain.
#[derive(Clone)]
pub enum Stage {
    /// A stream-safe krishiv-exec operator (S0 §3.1); its local state lives for one epoch.
    Stateless(Arc<dyn Operator>),
    /// A stateful streaming operator (S0 §3.2); its local state lives for the task.
    Stateful(Arc<dyn StreamStateOp>),
}

impl fmt::Debug for Stage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stateless(op) => write!(f, "Stateless({})", op.name()),
            Self::Stateful(_) => f.write_str("Stateful"),
        }
    }
}

/// Where the stateful stages' event-time watermark comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatermarkFrom {
    /// The epoch record (the epoch-batched profile): applied at the barrier; in-band watermark
    /// frames are only forwarded.
    Record,
    /// In-band watermark frames (the continuous profile), applied as they arrive.
    InBand,
}

/// Makes the krishiv-exec task context of one epoch for one stateless stage (its index in the
/// chain): the stage's memory consumer, spill files and executor for that epoch.
pub type EpochContexts =
    Box<dyn Fn(&EpochContext, usize) -> Result<Arc<TaskContext>, KrishivError> + Send + Sync>;

enum Slot {
    Stateless {
        op: Arc<dyn Operator>,
        ctx: Option<Arc<TaskContext>>,
        local: Option<LocalState>,
    },
    Stateful {
        op: Arc<dyn StreamStateOp>,
        local: Option<LocalState>,
    },
}

/// Most bytes of state one `prefetch` slice may pin before it returns `More`.
const PREFETCH_BUDGET: usize = 16 << 20;

/// Smallest budget worth a reservation; below it a slice gets none and pins one chunk.
const PREFETCH_FLOOR: usize = 64 << 10;

/// Reserves what the next slice pins and returns it with that budget: `PREFETCH_BUDGET`,
/// halved until the pool has twice that free, so `process` keeps room for what the slice adds.
fn reserve_slice(ctx: &TaskContext) -> (Reservation, usize) {
    let mut r = ctx.consumer().reservation();
    let mut budget = PREFETCH_BUDGET;
    while budget >= PREFETCH_FLOOR {
        if r.try_grow(2 * budget).is_ok() {
            r.shrink(budget);
            return (r, budget);
        }
        budget /= 2;
    }
    (r, 0)
}

struct Pending {
    input: u32,
    batch: Batch,
    /// What the last [`StreamStateOp::prefetch`] of this batch returned; `None` before the next
    /// one.
    prefetched: Option<PrefetchStep>,
    /// What the prefetched slice pins; dropped once the slice is processed.
    pinned: Option<Reservation>,
    /// Whether the stage's [`EventTime`] has read the batch.
    timed: bool,
}

/// The chain's watermark definition: the guard on one stage's input, and what it found since the
/// last ack.
struct EventTime {
    stage: usize,
    guard: EventTimeGuard,
    /// Where the future rows go, for [`FutureRowsAction::SideOutput`].
    side: Option<FutureRowsWriter>,
    stats: EventTimeStats,
    future_rows: u64,
}

impl EventTime {
    /// Takes what was found since the last ack: statistics and future rows, each left out when
    /// there is nothing to report.
    #[expect(clippy::type_complexity, reason = "the two fields of the ack")]
    fn take(&mut self) -> (Vec<(WatermarkId, EventTimeStats)>, Vec<(WatermarkId, u64)>) {
        let id = self.guard.watermark;
        let stats = std::mem::replace(&mut self.stats, EventTimeStats::EMPTY);
        let rows = std::mem::take(&mut self.future_rows);
        (
            Vec::from_iter((stats.count > 0).then_some((id, stats))),
            Vec::from_iter((rows > 0).then_some((id, rows))),
        )
    }
}

enum Drain {
    Emit {
        stage: usize,
        trigger: EmitTrigger,
    },
    Finish {
        stage: usize,
    },
    Flush {
        stage: usize,
        started: bool,
    },
    Forward {
        frame: StreamFrame,
        ack: Option<BarrierFrame>,
    },
    DropStateless,
}

/// What one drain step gave.
enum Drained {
    /// A batch from stage `.0`.
    Batch(usize, Batch),
    /// A frame to send.
    Frame(StreamFrame),
    /// Run the same drain again.
    Again,
    /// The drain is done.
    Done,
}

/// The barrier step: a task's operator chain between barriers (see the module docs).
pub struct BarrierStep {
    slots: Vec<Slot>,
    profile: WatermarkFrom,
    task: StreamTaskContext,
    contexts: EpochContexts,
    pending: Vec<Option<Pending>>,
    /// Per stage: memory was reserved for its retry; the grant is settled (unused credit
    /// returned) once the retry's step asks for no more.
    granted: Vec<bool>,
    drains: VecDeque<Drain>,
    epoch: Option<Arc<EpochContext>>,
    opened: bool,
    last_watermark: i64,
    ended: bool,
    positions: SourcePositions,
    ended_splits: Vec<SourceSplit>,
    source_gaps: Vec<SourceGap>,
    watermarks: Vec<(WatermarkId, i64, InputState)>,
    split_watermarks: Vec<(SourceSplit, i64, InputState)>,
    source_requests: Vec<(SourceSplit, u64)>,
    snapshots: Vec<StateSnapshot>,
    rows_in: u64,
    rows_out: u64,
    ack: Option<BarrierAck>,
    /// Late input rows per operator since the last ack.
    late_rows: BTreeMap<StatefulOpId, u64>,
    /// Hot and wide keys per operator, taken at the barrier.
    key_load: Vec<KeyLoad>,
    /// Where the late rows go; `None` drops them.
    side: Option<LateRowsWriter>,
    /// The watermarks this chain defines, at most one per stage.
    event_times: Vec<EventTime>,
    /// The epoch late and future rows belong to, and its recorded timestamp. Unlike `epoch` it
    /// stays set during the barrier's drains, where a later stage may still find such rows.
    rows_of: Option<(EpochId, i64)>,
    /// The future-row limits of replayed epochs that have their own, in place of the guards'.
    replayed_policies: BTreeMap<EpochId, Option<FutureRowsPolicy>>,
    /// Where the task's decoder and operators put the records they leave out.
    bad: Option<Arc<BadRecords>>,
    /// The dead-letter table; `None` only counts.
    bad_side: Option<BadRecordsWriter>,
    /// Records left out since the last ack.
    bad_records: u64,
}

impl fmt::Debug for BarrierStep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BarrierStep")
            .field("stages", &self.slots.len())
            .field("profile", &self.profile)
            .field("task", &self.task.task)
            .field("epoch", &self.epoch.as_ref().map(|c| c.epoch))
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

/// `us` down to a whole millisecond, the unit of the records and the manifest.
fn whole_ms(us: i64) -> i64 {
    us.saturating_sub(us.rem_euclid(1_000))
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

impl BarrierStep {
    /// A step over `stages` (in data-flow order) for the task `task`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for an empty chain (use [`PassThrough`](super::PassThrough)) or a
    /// stateless operator that is not `stream_safe` (a streaming `LIMIT`, a blocking sort).
    pub fn new(
        stages: Vec<Stage>,
        profile: WatermarkFrom,
        task: StreamTaskContext,
        contexts: EpochContexts,
    ) -> Result<Self, KrishivError> {
        if stages.is_empty() {
            return Err(internal(
                "a barrier step needs at least one operator".to_owned(),
            ));
        }
        let slots = stages
            .into_iter()
            .map(|s| match s {
                Stage::Stateless(op) if !op.stream_safe() => Err(internal(format!(
                    "operator {} is not stream-safe and cannot run in a streaming task",
                    op.name()
                ))),
                Stage::Stateless(op) => Ok(Slot::Stateless {
                    op,
                    ctx: None,
                    local: None,
                }),
                Stage::Stateful(op) => Ok(Slot::Stateful { op, local: None }),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let pending = slots.iter().map(|_| None).collect();
        let granted = slots.iter().map(|_| false).collect();
        Ok(Self {
            slots,
            profile,
            task,
            contexts,
            pending,
            granted,
            drains: VecDeque::new(),
            epoch: None,
            opened: false,
            last_watermark: i64::MIN,
            ended: false,
            positions: Vec::new(),
            ended_splits: Vec::new(),
            source_gaps: Vec::new(),
            watermarks: Vec::new(),
            split_watermarks: Vec::new(),
            source_requests: Vec::new(),
            snapshots: Vec::new(),
            rows_in: 0,
            rows_out: 0,
            ack: None,
            late_rows: BTreeMap::new(),
            key_load: Vec::new(),
            side: None,
            event_times: Vec::new(),
            rows_of: None,
            replayed_policies: BTreeMap::new(),
            bad: None,
            bad_side: None,
            bad_records: 0,
        })
    }

    /// Counts the records put into `bad` and writes the kept ones to `side`, whose transaction
    /// goes into the checkpoint's ack. The task's epoch contexts and its source's decoder must
    /// hold the same `bad` ([`TaskContext::with_bad_records`]).
    #[must_use]
    pub fn with_bad_records(
        mut self,
        bad: Arc<BadRecords>,
        side: Option<BadRecordsWriter>,
    ) -> Self {
        self.bad = Some(bad);
        self.bad_side = side;
        self
    }

    /// Takes what the decoder and the operators left out so far into the open epoch.
    async fn drain_bad(&mut self) -> Result<(), KrishivError> {
        let Some(bad) = &self.bad else {
            return Ok(());
        };
        self.bad_records = self.bad_records.saturating_add(bad.take_count());
        let records = bad.take();
        if let (Some(side), Some((epoch, _))) = (&mut self.bad_side, self.rows_of) {
            side.write(records, epoch).await?;
        }
        Ok(())
    }

    /// Writes the late rows to `side` instead of dropping them. Its transaction is prepared at
    /// the checkpoint barrier and goes into the ack beside the main sink's.
    #[must_use]
    pub fn with_side_output(mut self, side: LateRowsWriter) -> Self {
        self.side = Some(side);
        self
    }

    /// Starts an in-band task at the watermark `us` of the checkpoint it goes on from: rows that were
    /// late before the restart are late after it, also in an epoch whose record is older.
    #[must_use]
    pub fn with_watermark(mut self, us: i64) -> Self {
        self.last_watermark = self.last_watermark.max(us);
        self
    }

    /// Defines a watermark on the input of stage `stage`: `guard` reads the event times there and
    /// judges the rows. `side` takes the future rows when the guard's action is
    /// [`FutureRowsAction::SideOutput`]; its transaction goes into the checkpoint barrier's ack.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the chain has no such stage or the stage has a watermark already, and
    /// for `SideOutput` without `side` or after a stateful stage (which would have seen the rows
    /// already).
    pub fn with_event_time(
        mut self,
        stage: usize,
        guard: EventTimeGuard,
        side: Option<FutureRowsWriter>,
    ) -> Result<Self, KrishivError> {
        if stage >= self.slots.len() {
            return Err(internal(format!(
                "event times on stage {stage} of a chain of {}",
                self.slots.len()
            )));
        }
        if self.event_times.iter().any(|t| t.stage == stage) {
            return Err(internal(format!("two watermarks on stage {stage}")));
        }
        if guard
            .policy
            .is_some_and(|p| p.action == FutureRowsAction::SideOutput)
        {
            if side.is_none() {
                return Err(internal("future rows without a table".to_owned()));
            }
            if self.slots[..stage]
                .iter()
                .any(|s| matches!(s, Slot::Stateful { .. }))
            {
                return Err(internal(format!(
                    "future rows leave at stage {stage}, after a stateful stage"
                )));
            }
        }
        self.event_times.push(EventTime {
            stage,
            guard,
            side,
            stats: EventTimeStats::EMPTY,
            future_rows: 0,
        });
        Ok(self)
    }

    /// The same step, where the epochs in `replayed` have a future-row limit of their own. None of
    /// them may be [`FutureRowsAction::SideOutput`]: the step has no table for it.
    #[must_use]
    pub(crate) fn with_replayed_policies(
        mut self,
        replayed: BTreeMap<EpochId, Option<FutureRowsPolicy>>,
    ) -> Self {
        self.replayed_policies = replayed;
        self
    }

    /// Reads the event times of `p`, the input of stage `s`, once. Future rows that leave the
    /// query are taken out of the batch.
    async fn read_event_times(&mut self, s: usize, p: &mut Pending) -> Result<(), KrishivError> {
        let Some(time) = self.event_times.iter_mut().find(|t| t.stage == s) else {
            return Ok(());
        };
        if std::mem::replace(&mut p.timed, true) {
            return Ok(());
        }
        let (epoch, epoch_time_us) = self
            .rows_of
            .ok_or_else(|| internal("event times before the first epoch".to_owned()))?;
        let mut guard = time.guard;
        if let Some(policy) = self.replayed_policies.get(&epoch) {
            guard.policy = *policy;
        }
        let judged = guard.judge(p.batch.clone(), epoch_time_us)?;
        p.batch = judged.rows;
        time.stats.merge(&judged.stats);
        if let Some(future) = judged.future {
            time.future_rows = time.future_rows.saturating_add(future.rows);
            if let Some(side) = &mut time.side {
                side.write(future, epoch).await?;
            }
        }
        Ok(())
    }

    async fn on_epoch_start(&mut self, ctx: Arc<EpochContext>) -> Result<(), KrishivError> {
        if self.epoch.is_some() {
            return Err(internal(format!(
                "EpochStart({}) inside an open epoch",
                ctx.epoch.0
            )));
        }
        // In band, the epoch's view carries the watermark the coordinator holds (seeded from
        // the checkpoint at a restore, R7): a row below it stays late (S0 §1.1).
        // The record of the epoch is older than the rows the task has read since, so the stages
        // get the later value; the next task has its own.
        let own = if self.profile == WatermarkFrom::InBand {
            self.last_watermark = self.last_watermark.max(ctx.watermark.for_eviction_us);
            Arc::new(EpochContext {
                watermark: WatermarkView::both(self.last_watermark),
                ..(*ctx).clone()
            })
        } else {
            Arc::clone(&ctx)
        };
        if !self.opened {
            for slot in &mut self.slots {
                if let Slot::Stateful { op, local } = slot {
                    *local = Some(op.local_state(&self.task).await?);
                }
            }
            self.opened = true;
        }
        for (i, slot) in self.slots.iter_mut().enumerate() {
            if let Slot::Stateless { op, ctx: c, local } = slot {
                let exec = (self.contexts)(&own, i)?;
                *local = Some(op.local_state(&exec)?);
                *c = Some(exec);
            }
        }
        self.drains.push_back(Drain::Forward {
            frame: StreamFrame::EpochStart(ctx),
            ack: None,
        });
        for (stage, slot) in self.slots.iter().enumerate().rev() {
            if matches!(slot, Slot::Stateful { .. }) {
                self.drains.push_back(Drain::Emit {
                    stage,
                    trigger: EmitTrigger::EpochStart(Arc::clone(&own)),
                });
            }
        }
        self.rows_of = Some((own.epoch, own.batch_timestamp_us));
        self.epoch = Some(own);
        Ok(())
    }

    /// Queues the barrier drains of the open epoch, ended by `barrier`.
    fn barrier_drains(&mut self, barrier: BarrierFrame) -> Result<Arc<EpochContext>, KrishivError> {
        let Some(ctx) = self.epoch.take() else {
            return Err(internal(format!(
                "Barrier({}) outside an epoch",
                barrier.epoch.0
            )));
        };
        if ctx.epoch != barrier.epoch {
            return Err(internal(format!(
                "Barrier({}) ends epoch {}",
                barrier.epoch.0, ctx.epoch.0
            )));
        }
        for (stage, slot) in self.slots.iter().enumerate() {
            match slot {
                Slot::Stateless { op, .. } => {
                    self.drains.push_back(Drain::Finish { stage });
                    if op.needs_flush() {
                        self.drains.push_back(Drain::Flush {
                            stage,
                            started: false,
                        });
                    }
                }
                Slot::Stateful { .. } => {
                    if self.profile == WatermarkFrom::Record {
                        self.drains.push_back(Drain::Emit {
                            stage,
                            trigger: EmitTrigger::Watermark(ctx.watermark),
                        });
                    }
                    self.drains.push_back(Drain::Emit {
                        stage,
                        trigger: EmitTrigger::ProcessingTime {
                            now_us: ctx.batch_timestamp_us,
                        },
                    });
                    self.drains.push_back(Drain::Emit {
                        stage,
                        trigger: EmitTrigger::Barrier(barrier),
                    });
                }
            }
        }
        Ok(ctx)
    }

    fn accept_frame(
        &mut self,
        input: usize,
        frame: StreamFrame,
        at: &StepInput<'_>,
    ) -> Result<Option<Arc<EpochContext>>, KrishivError> {
        if self.ended {
            return Err(internal("a frame after End".to_owned()));
        }
        match frame {
            StreamFrame::Data(batch) => {
                if self.epoch.is_none() {
                    return Err(internal("rows outside an epoch".to_owned()));
                }
                self.rows_in += batch.num_rows() as u64;
                if batch.num_rows() > 0 {
                    let input = u32::try_from(input)
                        .map_err(|_| internal(format!("input index {input} out of range")))?;
                    self.pending[0] = Some(Pending {
                        input,
                        batch,
                        prefetched: None,
                        pinned: None,
                        timed: false,
                    });
                }
            }
            StreamFrame::EpochStart(ctx) => return Ok(Some(ctx)),
            StreamFrame::Watermark(w) => {
                let us = whole_ms(w.event_time_us);
                if self.profile == WatermarkFrom::InBand && us > self.last_watermark {
                    let view = WatermarkView {
                        for_late_events_us: self.last_watermark,
                        for_eviction_us: us,
                    };
                    for (stage, slot) in self.slots.iter().enumerate() {
                        if matches!(slot, Slot::Stateful { .. }) {
                            self.drains.push_back(Drain::Emit {
                                stage,
                                trigger: EmitTrigger::Watermark(view),
                            });
                        }
                    }
                    self.last_watermark = us;
                }
                self.drains.push_back(Drain::Forward {
                    frame: StreamFrame::Watermark(w),
                    ack: None,
                });
            }
            StreamFrame::Barrier(b) => {
                self.barrier_drains(b)?;
                self.positions = at.source_positions.to_vec();
                self.ended_splits = at.ended_splits.to_vec();
                self.source_gaps = at.source_gaps.to_vec();
                self.watermarks = at.watermarks.to_vec();
                self.split_watermarks = at.split_watermarks.to_vec();
                self.source_requests = at.source_requests.to_vec();
                self.drains.push_back(Drain::Forward {
                    frame: StreamFrame::Barrier(b),
                    ack: Some(b),
                });
                self.drains.push_back(Drain::DropStateless);
            }
            StreamFrame::End => {
                self.ended = true;
                let ack = match self.epoch.as_ref().map(|c| c.epoch) {
                    Some(epoch) => {
                        let b = BarrierFrame {
                            epoch,
                            kind: BarrierKind::Checkpoint,
                        };
                        self.barrier_drains(b)?;
                        self.positions = at.source_positions.to_vec();
                        self.ended_splits = at.ended_splits.to_vec();
                        self.source_gaps = at.source_gaps.to_vec();
                        self.watermarks = at.watermarks.to_vec();
                        self.split_watermarks = at.split_watermarks.to_vec();
                        self.source_requests = at.source_requests.to_vec();
                        Some(b)
                    }
                    None => None,
                };
                self.drains.push_back(Drain::Forward {
                    frame: StreamFrame::End,
                    ack,
                });
                self.drains.push_back(Drain::DropStateless);
            }
        }
        Ok(None)
    }

    /// A batch from stage `stage`: input of the next stage, or (past the last) the output.
    fn route(&mut self, stage: usize, batch: Batch) -> Option<StreamFrame> {
        if batch.num_rows() == 0 {
            return None;
        }
        if let Some(next) = self.pending.get_mut(stage + 1) {
            *next = Some(Pending {
                input: 0,
                batch,
                prefetched: None,
                pinned: None,
                timed: false,
            });
            return None;
        }
        self.rows_out += batch.num_rows() as u64;
        Some(StreamFrame::Data(batch))
    }

    /// Runs stage `s` once on its pending input; the output batch, if any.
    async fn run_stage(&mut self, s: usize) -> Result<Option<Batch>, KrishivError> {
        let Some(mut p) = self.pending[s].take() else {
            return Ok(None);
        };
        let rows = p.batch.num_rows();
        self.read_event_times(s, &mut p).await?;
        if p.batch.num_rows() == 0 && rows > 0 {
            return Ok(None); // Every row left for the future-row table.
        }
        let out = match &mut self.slots[s] {
            Slot::Stateless { op, ctx, local } => {
                let (Some(ctx), Some(local)) = (ctx.as_ref(), local.as_mut()) else {
                    return Err(internal("stateless operator state missing".to_owned()));
                };
                let out = op.execute(&p.batch, local)?;
                if let OperatorOutput::NeedMemory { bytes } = out {
                    reserve(ctx, bytes, true).await?;
                    self.granted[s] = true;
                    self.pending[s] = Some(p);
                    return Ok(None);
                }
                settle(&mut self.granted[s], ctx);
                out
            }
            Slot::Stateful { op, local } => {
                let local = local
                    .as_mut()
                    .ok_or_else(|| internal("stateful operator state missing".to_owned()))?;
                if p.prefetched.is_none() {
                    // The last slice's reservation goes before the next one is asked for.
                    p.pinned = None;
                    let (pinned, budget) = reserve_slice(&self.task.exec);
                    p.pinned = Some(pinned);
                    let step = op.prefetch(p.input, &p.batch, budget, local);
                    p.prefetched = Some(step.await?);
                }
                let out = op.process(p.input, &p.batch, local)?;
                if let OperatorOutput::NeedMemory { bytes } = out {
                    make_room(op.as_ref(), &self.task, bytes, local).await?;
                    self.granted[s] = true;
                    self.pending[s] = Some(p);
                    return Ok(None);
                }
                settle(&mut self.granted[s], &self.task.exec);
                for late in op.take_late(local) {
                    let count = self.late_rows.entry(late.operator).or_default();
                    *count = count.saturating_add(late.rows);
                    if let (Some(side), Some((epoch, _))) = (&mut self.side, self.rows_of) {
                        side.write(late, epoch).await?;
                    }
                }
                // A sliced batch stays pending until the slice after `Ready` is processed.
                match out {
                    OperatorOutput::NeedMoreInput(b)
                        if p.prefetched == Some(PrefetchStep::More) =>
                    {
                        p.prefetched = None;
                        p.pinned = None;
                        self.pending[s] = Some(p);
                        self.drain_bad().await?;
                        return Ok(b);
                    }
                    out => out,
                }
            }
        };
        self.drain_bad().await?;
        match out {
            OperatorOutput::NeedMoreInput(b) => Ok(b),
            OperatorOutput::HaveMoreOutput(b) => {
                self.pending[s] = Some(p);
                Ok(Some(b))
            }
            OperatorOutput::Finished(_) => Err(internal(
                "a streaming operator finished its input (it is not stream-safe)".to_owned(),
            )),
            OperatorOutput::NeedMemory { .. } => Ok(None),
        }
    }

    /// One step of the front drain.
    async fn run_drain(&mut self) -> Result<Drained, KrishivError> {
        let Some(front) = self.drains.front_mut() else {
            return Ok(Drained::Done);
        };
        match front {
            Drain::Emit { stage, trigger } => {
                let stage = *stage;
                let Slot::Stateful { op, local } = &mut self.slots[stage] else {
                    return Err(internal("emit on a stateless stage".to_owned()));
                };
                let local = local
                    .as_mut()
                    .ok_or_else(|| internal("stateful operator state missing".to_owned()))?;
                let step = op.emit(trigger, local).await?;
                if !matches!(step, EmitStep::NeedMemory { .. }) {
                    settle(&mut self.granted[stage], &self.task.exec);
                }
                match step {
                    EmitStep::Batch(b) => Ok(Drained::Batch(stage, b)),
                    EmitStep::Continue => Ok(Drained::Again),
                    EmitStep::NeedMemory { bytes } => {
                        make_room(op.as_ref(), &self.task, bytes, local).await?;
                        self.granted[stage] = true;
                        Ok(Drained::Again)
                    }
                    EmitStep::Done(snapshots) => {
                        let snapshots = snapshots.unwrap_or_default();
                        if matches!(trigger, EmitTrigger::Barrier(_)) {
                            self.key_load.extend(op.take_key_load(local));
                        }
                        match trigger {
                            EmitTrigger::Barrier(BarrierFrame {
                                kind: BarrierKind::Checkpoint,
                                ..
                            }) => self.snapshots.extend(snapshots),
                            _ if snapshots.is_empty() => {}
                            other => {
                                return Err(internal(format!(
                                    "state snapshots from emit({other:?}); only a checkpoint \
                                     barrier writes state"
                                )));
                            }
                        }
                        Ok(Drained::Done)
                    }
                }
            }
            Drain::Finish { stage } => {
                let stage = *stage;
                let Slot::Stateless { op, local, .. } = &mut self.slots[stage] else {
                    return Err(internal("finish on a stateful stage".to_owned()));
                };
                let local = local
                    .as_mut()
                    .ok_or_else(|| internal("stateless operator state missing".to_owned()))?;
                Ok(match op.finish(local)? {
                    Some(b) => Drained::Batch(stage, b),
                    None => Drained::Done,
                })
            }
            Drain::Flush { stage, started } => {
                let stage = *stage;
                let first = !*started;
                *started = true;
                let Slot::Stateless { op, ctx, local } = &mut self.slots[stage] else {
                    return Err(internal("flush on a stateful stage".to_owned()));
                };
                let (Some(ctx), Some(local)) = (ctx.as_ref(), local.as_mut()) else {
                    return Err(internal("stateless operator state missing".to_owned()));
                };
                if first {
                    op.end_input(local, ctx).await?;
                }
                let step = op.flush(local, ctx).await?;
                if !matches!(step, FlushOutput::NeedMemory { .. }) {
                    settle(&mut self.granted[stage], ctx);
                }
                match step {
                    FlushOutput::Batch(b) => Ok(Drained::Batch(stage, b)),
                    FlushOutput::Continue => Ok(Drained::Again),
                    FlushOutput::Done => Ok(Drained::Done),
                    FlushOutput::NeedMemory { bytes } => {
                        reserve(ctx, bytes, false).await?;
                        self.granted[stage] = true;
                        Ok(Drained::Again)
                    }
                }
            }
            Drain::Forward { .. } => {
                let Some(Drain::Forward { frame, ack }) = self.drains.pop_front() else {
                    return Ok(Drained::Done);
                };
                if let Some(b) = ack {
                    self.drain_bad().await?;
                    let mut prepared = Vec::new();
                    if b.kind == BarrierKind::Checkpoint {
                        if let Some(side) = &mut self.side {
                            prepared.push(side.prepare(b.epoch).await?);
                        }
                        for side in self.event_times.iter_mut().filter_map(|t| t.side.as_mut()) {
                            prepared.push(side.prepare(b.epoch).await?);
                        }
                        if let Some(side) = &mut self.bad_side {
                            prepared.push(side.prepare(b.epoch).await?);
                        }
                    }
                    self.ack = Some(self.take_ack_of(b, prepared));
                }
                Ok(Drained::Frame(frame))
            }
            Drain::DropStateless => {
                for slot in &mut self.slots {
                    if let Slot::Stateless { ctx, local, .. } = slot {
                        *local = None;
                        *ctx = None;
                    }
                }
                Ok(Drained::Done)
            }
        }
    }

    fn take_ack_of(&mut self, barrier: BarrierFrame, prepared: Vec<PreparedTxn>) -> BarrierAck {
        let mut event_time = Vec::new();
        let mut future_rows = Vec::new();
        for time in &mut self.event_times {
            let (stats, rows) = time.take();
            event_time.extend(stats);
            future_rows.extend(rows);
        }
        BarrierAck {
            epoch: barrier.epoch,
            generation: self.task.generation,
            task: self.task.task,
            source_positions: std::mem::take(&mut self.positions),
            event_time,
            watermarks: std::mem::take(&mut self.watermarks),
            split_watermarks: std::mem::take(&mut self.split_watermarks),
            state: std::mem::take(&mut self.snapshots),
            prepared,
            ended_splits: std::mem::take(&mut self.ended_splits),
            new_splits: Vec::new(),
            rows_in: std::mem::take(&mut self.rows_in),
            rows_out: std::mem::take(&mut self.rows_out),
            late_rows: std::mem::take(&mut self.late_rows).into_iter().collect(),
            key_load: std::mem::take(&mut self.key_load),
            future_rows,
            bad_records: std::mem::take(&mut self.bad_records),
            source_gaps: std::mem::take(&mut self.source_gaps),
            source_requests: std::mem::take(&mut self.source_requests),
        }
    }

    async fn next(&mut self) -> Result<Option<StreamFrame>, KrishivError> {
        let mut idle_turns = 0_usize;
        loop {
            // Stages and drains that are always ready never return to the executor: yield every
            // few turns without a frame, so the task's cancellation and its neighbours run.
            if idle_turns == WATERMARK_RUN {
                idle_turns = 0;
                yield_once().await;
            }
            idle_turns += 1;
            if let Some(s) = (0..self.pending.len())
                .rev()
                .find(|&s| self.pending[s].is_some())
            {
                if let Some(b) = self.run_stage(s).await?
                    && let Some(frame) = self.route(s, b)
                {
                    return Ok(Some(frame));
                }
                continue;
            }
            if self.drains.is_empty() {
                return Ok(None);
            }
            match self.run_drain().await? {
                Drained::Batch(s, b) => {
                    if let Some(frame) = self.route(s, b) {
                        return Ok(Some(frame));
                    }
                }
                Drained::Frame(frame) => return Ok(Some(frame)),
                Drained::Again => {}
                Drained::Done => {
                    self.drains.pop_front();
                }
            }
        }
    }
}

/// Reserves `bytes` through `ctx`'s memory consumer and parks them as its grant credit, so the
/// operator's retry takes them. `may_abort == false` (a flush step with a fallback): exhausted
/// memory leaves no credit, which the step sees.
async fn reserve(ctx: &TaskContext, bytes: usize, may_abort: bool) -> Result<(), KrishivError> {
    let mut r = ctx.consumer().reservation();
    let grown = cancellable(
        ctx.query(),
        Box::pin(async {
            Ok(if may_abort {
                r.grow(bytes).await
            } else {
                r.grow_without_abort(bytes).await
            })
        }),
    )
    .await?;
    match grown {
        Ok(()) => {
            r.shrink_to_credit(bytes);
            Ok(())
        }
        Err(MemoryError::Exhausted { .. }) if !may_abort => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// The retry a grant was for asked for no more: unused credit goes back to the pool.
fn settle(granted: &mut bool, ctx: &TaskContext) {
    if std::mem::take(granted) {
        ctx.consumer().settle_grant();
    }
}

/// A stateful stage's `NeedMemory`: spill its cache; when that frees nothing, reserve `bytes`
/// through the task's consumer.
async fn make_room(
    op: &dyn StreamStateOp,
    task: &StreamTaskContext,
    bytes: usize,
    local: &mut LocalState,
) -> Result<(), KrishivError> {
    let freed = op.spill(task, bytes, local).await?;
    if freed == 0 {
        reserve(&task.exec, bytes, true).await?;
    }
    Ok(())
}

impl FrameStep for BarrierStep {
    fn accept<'a>(
        &'a mut self,
        input: usize,
        frame: StreamFrame,
        at: &'a StepInput<'a>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            if let Some(ctx) = self.accept_frame(input, frame, at)? {
                self.on_epoch_start(ctx).await?;
            }
            Ok(())
        })
    }

    fn next_output(&mut self) -> BoxFuture<'_, Result<Option<StreamFrame>, KrishivError>> {
        Box::pin(self.next())
    }

    fn take_ack(&mut self) -> Option<BarrierAck> {
        self.ack.take()
    }
}
