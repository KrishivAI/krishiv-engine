// SPDX-License-Identifier: Apache-2.0
//! The first of two steps of a streaming aggregation: one state row per group and epoch, before the exchange.
//!
//! A key that most rows have sends them all to one task of the exchange. With a [`StreamPartialAggregate`] in front,
//! each upstream task sends that key once an epoch, as the state row its rows fold to, and the [`StreamAggregate`]
//! behind the exchange merges those rows ([`StreamAggregateInput::States`]).
//!
//! The groups live for one epoch and are given out at its barrier, so the operator has no state to write or restore.
//! Late rows are dropped here, by the epoch's watermark, and reported under the aggregate's own operator id: after the
//! fold nobody could count them. A group leaves before the barrier in two cases, and then more than one row of it may:
//! - the pool refuses the memory of the next batch: a partial result may always leave early, so nothing is spilled;
//! - a watermark comes inside an epoch and groups are closed by time: behind that watermark the merging step would take
//!   the group for a late one.
//!
//! A group has one running state over all of its rows, as in Spark 4.2.0: `AggUtils.planStreamingAggregation` puts a
//! `Partial` aggregate before the exchange, and `Sum.updateExpressions` adds row after row to its one buffer. So a
//! `BIGINT` sum that leaves the range on the way overflows even when a later row would bring it back. Groups that leave
//! early start again, so then the rows are added in other parts, and such an overflow may also not happen.
//!
//! [`StreamAggregate`]: super::StreamAggregate
//! [`StreamAggregateInput::States`]: super::StreamAggregateInput::States

use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_exec::aggregate::AggregateSpec;
use krishiv_exec::aggregate::keyed_state::{KeyedAggregate, KeyedGroups};
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_memory::Reservation;
use krishiv_state::StateOperatorId;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, WatermarkView};

use super::{
    OUTPUT_ROWS, STEP_BYTES, Scratch, Split, StreamAggregateOutput, StreamAggregateTime, internal,
    split_batch,
};
use crate::context::StreamTaskContext;
use crate::late_rows::LateRows;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};

/// What a [`StreamPartialAggregate`] is made from: the parts of the spec of the [`StreamAggregate`] that merges its rows.
///
/// [`StreamAggregate`]: super::StreamAggregate
#[derive(Debug, Clone)]
pub struct StreamPartialAggregateSpec {
    /// The id of the aggregate, under which late rows are reported.
    pub operator: StateOperatorId,
    /// The aggregate, with final output.
    pub aggregate: AggregateSpec,
    /// The event time among the grouping keys, if there is one.
    pub time: Option<StreamAggregateTime>,
    /// What the aggregate emits at a barrier: in complete mode no row is late.
    pub output: StreamAggregateOutput,
}

/// The partial aggregate of an epoch.
#[derive(Debug)]
pub struct StreamPartialAggregate {
    spec: StreamPartialAggregateSpec,
    keyed: KeyedAggregate,
}

/// One task's groups.
pub(super) struct Task {
    groups: KeyedGroups,
    /// Holds the bytes of `groups` and of one batch given out of them.
    pub(super) memory: Scratch,
    /// The groups given out so far, when `giving`.
    given: usize,
    /// Whether the groups are being given out; they take no row until they are all gone.
    giving: bool,
    /// Whether the batch at hand is in the groups already, so that it is not taken again once they are gone.
    folded: bool,
    /// The batch being taken without its late rows, and those; `None` when nothing in it is late.
    split: Option<(Batch, LateRows)>,
    /// Holds the bytes of `split`.
    pub(super) pinned: Reservation,
    epoch: Option<EpochId>,
    watermark: WatermarkView,
    /// The late rows dropped since the driver last took them.
    late: Vec<LateRows>,
}

/// One step of giving the groups out.
enum Given {
    Batch(Batch),
    NeedMemory(usize),
    /// Every group was given; the task is empty.
    All,
}

impl StreamPartialAggregate {
    /// Checks `spec` and makes the operator.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the event time is no grouping key, and what [`KeyedAggregate::new`] refuses.
    pub fn new(spec: StreamPartialAggregateSpec) -> Result<Self> {
        let keys = spec.aggregate.group_by.len();
        if let Some(time) = spec.time.filter(|time| time.key >= keys) {
            return Err(internal(format!(
                "a partial stream aggregate of {keys} grouping keys has the event time {time:?}"
            )));
        }
        let keyed = KeyedAggregate::new(spec.aggregate.clone())?;
        Ok(Self { spec, keyed })
    }

    /// The event time whose watermark makes rows late; `None` in complete mode, which drops none.
    fn evicts(&self) -> Option<StreamAggregateTime> {
        (self.spec.time).filter(|_| self.spec.output != StreamAggregateOutput::Complete)
    }

    /// Splits the late rows off `batch`, unless that is done; the bytes that are missing when memory is short.
    fn split_late(&self, batch: &Batch, task: &mut Task) -> Result<Option<usize>> {
        let Some(time) = self.evicts().filter(|_| task.split.is_none()) else {
            return Ok(None);
        };
        let column = (self.spec.aggregate.group_by.get(time.key).copied()).ok_or_else(|| {
            internal("the event time of a partial stream aggregate is no grouping key")
        })?;
        let view = task.watermark;
        match split_batch(batch, view, column, time.window, &mut task.pinned)? {
            Split::Refused(bytes) => {
                return Ok(Some(bytes.saturating_sub(task.pinned.size()).max(1)));
            }
            Split::Whole => task.pinned.shrink(task.pinned.size()),
            Split::Parts { kept, late, .. } => {
                let late = LateRows {
                    operator: self.spec.operator.0,
                    rows: late.num_rows() as u64,
                    batch: Some(late),
                    watermark_us: view.for_late_events_us,
                };
                task.split = Some((kept, late));
            }
        }
        Ok(None)
    }

    /// Folds `batch` into the groups; the bytes that are missing when memory is short, and then no row was taken. When
    /// the groups turn out larger than they were reserved for, and the pool has no more, the batch is in them and they
    /// are to be given out.
    fn take(&self, batch: &Batch, task: &mut Task) -> Result<Option<usize>> {
        if task.epoch.is_none() {
            return Err(internal(
                "a batch reached a partial stream aggregate before its epoch",
            ));
        }
        if !batch.is_unweighted() {
            return Err(internal(
                "a partial stream aggregate reads append-only input",
            ));
        }
        let (columns, given) = (
            self.spec.aggregate.input.fields().len(),
            batch.data().num_columns(),
        );
        if given != columns {
            return Err(internal(format!(
                "a partial stream aggregate of {columns} columns was given {given}"
            )));
        }
        if let Some(missing) = self.split_late(batch, task)? {
            return Ok(Some(missing));
        }
        let kept = (task.split.as_ref()).map_or(batch, |(kept, _)| kept);
        let (memory, room) = (&mut task.memory, task.groups.room(STEP_BYTES));
        let added = (task.groups).add(kept, &mut |total| memory.hold(room.with(total)))?;
        if !added {
            return Ok(Some(task.memory.refused));
        }
        // The rows are in the groups, so the copies go before more memory is asked for.
        (task.late).extend(task.split.take().map(|(_, late)| late));
        task.pinned.shrink(task.pinned.size());
        // The reservation was for a projection, which an aggregate UDF's state may pass.
        // When not even one group can leave, `give` asks for what it lacks beside the groups as they are now, so the
        // growth is in it; the batch stays in them, and `folded` says so, until there is room.
        let total = (task.groups.room(STEP_BYTES)).with(task.groups.memory_size());
        if task.memory.hold(total) {
            task.settle(total);
        } else {
            (task.folded, task.giving) = (true, true);
        }
        Ok(None)
    }

    /// The next groups, in first-seen order.
    fn give(&self, task: &mut Task) -> Result<Given> {
        let groups = task.groups.len();
        if task.given >= groups {
            task.groups = self.keyed.groups()?;
            (task.given, task.giving) = (0, false);
            task.memory.release();
            return Ok(Given::All);
        }
        task.giving = true;
        let held = task.groups.memory_size();
        let mut rows = (STEP_BYTES / (held / groups).max(1)).clamp(1, OUTPUT_ROWS);
        loop {
            let end = groups.min(task.given.saturating_add(rows));
            let (given, bound) = task.groups.cut(task.given..end)?;
            if given == 0 {
                return Err(internal("a partial stream aggregate gave no group"));
            }
            // Held before the rows are built; then again, as an aggregate UDF's state may be larger than its bound.
            if task.memory.hold(held.saturating_add(bound)) {
                let states = task.groups.states(task.given..task.given + given)?;
                let built = held.saturating_add(states.get_array_memory_size());
                if task.memory.hold(built) {
                    task.given += given;
                    return Ok(Given::Batch(Batch::new(states)));
                }
            }
            if given == 1 {
                return Ok(Given::NeedMemory(task.memory.refused));
            }
            rows = given / 2;
        }
    }

    /// Gives every group out, then ends the trigger.
    fn give_all(&self, task: &mut Task) -> Result<EmitStep> {
        Ok(match self.give(task)? {
            Given::Batch(batch) => EmitStep::Batch(batch),
            Given::NeedMemory(bytes) => EmitStep::NeedMemory { bytes },
            Given::All => EmitStep::Done(None),
        })
    }
}

impl Task {
    /// Lowers the held bytes to `total`.
    fn settle(&mut self, total: usize) {
        let memory = &mut self.memory.memory;
        memory.shrink(memory.size().saturating_sub(total));
    }
}

impl StreamStateOp for StreamPartialAggregate {
    /// The schema of the state rows: the grouping keys, then the partial states.
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.keyed.state_schema())
    }

    fn take_late(&self, local: &mut LocalState) -> Vec<LateRows> {
        task_of(local).map_or_else(|_| Vec::new(), |task| std::mem::take(&mut task.late))
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async move {
            Ok(Box::new(Task {
                groups: self.keyed.groups()?,
                memory: Scratch {
                    memory: ctx.exec.consumer().reservation(),
                    refused: 0,
                },
                given: 0,
                giving: false,
                folded: false,
                split: None,
                pinned: ctx.exec.consumer().reservation(),
                epoch: None,
                watermark: WatermarkView {
                    for_late_events_us: i64::MIN,
                    for_eviction_us: i64::MIN,
                },
                late: Vec::new(),
            }) as LocalState)
        })
    }

    /// Nothing: there is no committed state.
    fn prefetch<'a>(
        &'a self,
        _input: u32,
        _batch: &'a Batch,
        _budget: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        Box::pin(async { Ok(PrefetchStep::Ready) })
    }

    /// Takes `batch`; when it does not fit, the groups leave first, in any number of batches, and it is taken after.
    fn process(
        &self,
        _input: u32,
        batch: &Batch,
        local: &mut LocalState,
    ) -> Result<OperatorOutput> {
        let task = task_of(local)?;
        loop {
            if task.giving {
                match self.give(task)? {
                    Given::Batch(batch) => return Ok(OperatorOutput::HaveMoreOutput(batch)),
                    Given::NeedMemory(bytes) => return Ok(OperatorOutput::NeedMemory { bytes }),
                    Given::All => {}
                }
                if std::mem::take(&mut task.folded) {
                    return Ok(OperatorOutput::NeedMoreInput(None));
                }
            }
            let Some(bytes) = self.take(batch, task)? else {
                if task.folded {
                    continue;
                }
                return Ok(OperatorOutput::NeedMoreInput(None));
            };
            if task.groups.is_empty() {
                return Ok(OperatorOutput::NeedMemory { bytes });
            }
            task.giving = true;
        }
    }

    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        Box::pin(async move {
            let task = task_of(local)?;
            match trigger {
                EmitTrigger::EpochStart(epoch) => {
                    task.epoch = Some(epoch.epoch);
                    task.watermark = epoch.watermark;
                }
                EmitTrigger::Barrier(frame) => {
                    if task.epoch != Some(frame.epoch) {
                        return Err(internal(format!(
                            "a barrier of epoch {} reached a partial stream aggregate in {:?}",
                            frame.epoch.0, task.epoch
                        )));
                    }
                    return self.give_all(task);
                }
                EmitTrigger::Watermark(view) => {
                    if self.evicts().is_some() {
                        let step = self.give_all(task)?;
                        if !matches!(step, EmitStep::Done(_)) {
                            return Ok(step);
                        }
                    }
                    task.watermark = *view;
                }
                EmitTrigger::ProcessingTime { .. } => {}
            }
            Ok(EmitStep::Done(None))
        })
    }

    /// Nothing: short of memory, `process` gives the groups out.
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }
}

fn task_of(local: &mut LocalState) -> Result<&mut Task> {
    (local.downcast_mut::<Task>())
        .ok_or_else(|| internal("a partial stream aggregate was given another operator's state"))
}
