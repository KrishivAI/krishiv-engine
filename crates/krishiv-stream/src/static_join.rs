// SPDX-License-Identifier: Apache-2.0
//! The join of a stream with a table (S13 part B): each row of the stream meets the rows the table has in its epoch.
//!
//! The static side is a batch query. Its result is kept as the build of a hash join and probed by the stream's batches.
//! At the start of an epoch the first task asks [`StaticSide`] whether the table is still what the build was made from
//! and, if it is not, drops the build and makes another; the operator's other tasks take that one. Every task
//! so joins one epoch with one version. A task lets go of the build at the barrier, so the old build is gone before a new
//! one is made.
//!
//! The stream is the probe side and is the only side whose rows are returned without a match, so each output row leaves
//! with its input batch and nothing is left at a barrier. The operator keeps no state: a restart reads the table again.
//! The build does not spill; a static side that does not fit in memory fails the query.

use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use futures::lock::Mutex;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::physical::{
    PhysicalPlan, StreamStaticJoinPlan, WorkerContext, stream_static_join,
};
use krishiv_exec::{KeptBuild, KeptProbe, LocalState, OperatorOutput, Result, TaskContext};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, EpochId};

use crate::context::StreamTaskContext;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};

#[cfg(test)]
pub(crate) mod tests;

/// What a static side was when it was read. Only the [`StaticSide`] that made it compares it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaticStamp(pub Arc<[u8]>);

/// A static side as a query to run.
#[derive(Clone)]
pub struct StaticQuery {
    /// The plan the join is part of.
    pub plan: Arc<PhysicalPlan>,
    /// The join, whose build input is the static side.
    pub join: Arc<StreamStaticJoinPlan>,
    /// What its scans and expressions are resolved with.
    pub worker: WorkerContext,
}

impl fmt::Debug for StaticQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticQuery")
            .field("join", &self.join)
            .finish_non_exhaustive()
    }
}

/// The answer of a [`StaticSide`].
#[derive(Debug)]
pub enum StaticRead {
    /// The table is what the kept build was made from.
    Unchanged,
    /// There is no build yet, or the table changed.
    Changed {
        /// What the table is now.
        stamp: StaticStamp,
        /// The query that reads it.
        query: Box<StaticQuery>,
    },
}

/// Follows the tables of one join's static side from epoch to epoch.
pub trait StaticSide: fmt::Debug + Send + Sync {
    /// What the join reads in `epoch`; `kept` is the stamp of the build it holds, if any.
    fn read<'a>(
        &'a self,
        epoch: &'a EpochContext,
        kept: Option<&'a StaticStamp>,
    ) -> BoxFuture<'a, Result<StaticRead>>;
}

/// The static side of a query nobody follows the tables of: it is read again in every epoch.
#[derive(Debug)]
pub struct EveryEpoch(pub StaticQuery);

impl StaticSide for EveryEpoch {
    fn read<'a>(
        &'a self,
        _epoch: &'a EpochContext,
        _kept: Option<&'a StaticStamp>,
    ) -> BoxFuture<'a, Result<StaticRead>> {
        let read = StaticRead::Changed {
            stamp: StaticStamp(Arc::default()),
            query: Box::new(self.0.clone()),
        };
        Box::pin(async { Ok(read) })
    }
}

/// The build all tasks of the operator probe.
struct Current {
    epoch: EpochId,
    stamp: StaticStamp,
    build: KeptBuild,
}

/// The operator (see the module documentation).
pub struct StreamStaticJoinOp {
    side: Arc<dyn StaticSide>,
    /// The stream's columns.
    input: SchemaRef,
    schema: SchemaRef,
    /// Held while the build is made: the tasks that wait for it need that one.
    current: Mutex<Option<Current>>,
}

impl fmt::Debug for StreamStaticJoinOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamStaticJoinOp")
            .field("side", &self.side)
            .finish_non_exhaustive()
    }
}

/// One task's part: its probe, from the start of an epoch to its barrier.
struct JoinTask {
    exec: Arc<TaskContext>,
    epoch: Option<EpochId>,
    probe: Option<KeptProbe>,
}

fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

fn task_of(local: &mut LocalState) -> Result<&mut JoinTask> {
    local
        .downcast_mut::<JoinTask>()
        .ok_or_else(|| internal("a stream-static join was given another operator's state"))
}

impl StreamStaticJoinOp {
    /// The join of a stream with the columns `input` and `side`; its rows have the columns `schema`.
    #[must_use]
    pub fn new(side: Arc<dyn StaticSide>, input: SchemaRef, schema: SchemaRef) -> Self {
        Self {
            side,
            input,
            schema,
            current: Mutex::new(None),
        }
    }

    /// The build of `epoch`, made by the first task that asks.
    async fn build(&self, epoch: &EpochContext, exec: &TaskContext) -> Result<KeptBuild> {
        let mut current = self.current.lock().await;
        if let Some(c) = current.as_ref().filter(|c| c.epoch == epoch.epoch) {
            return Ok(c.build.clone());
        }
        let kept = current.as_ref().map(|c| &c.stamp);
        match (self.side.read(epoch, kept).await?, current.as_mut()) {
            (StaticRead::Unchanged, Some(c)) => {
                c.epoch = epoch.epoch;
                Ok(c.build.clone())
            }
            (StaticRead::Unchanged, None) => Err(internal(
                "a static side that was never read was called unchanged",
            )),
            (StaticRead::Changed { stamp, query }, _) => {
                // Before the new one is made, so that the query never holds both.
                *current = None;
                let build = self.run(&query, exec).await?;
                *current = Some(Current {
                    epoch: epoch.epoch,
                    stamp,
                    build: build.clone(),
                });
                Ok(build)
            }
        }
    }

    async fn run(&self, query: &StaticQuery, exec: &TaskContext) -> Result<KeptBuild> {
        let ready = stream_static_join(&query.plan, &query.join, &self.input, &query.worker)?;
        let made = ready.join.schema();
        if made.fields() != self.schema.fields() {
            return Err(internal(format!(
                "a stream-static join returns {:?} where the query has {:?}",
                made.fields(),
                self.schema.fields()
            )));
        }
        ready.join.keep_build_in(ready.input, exec).await
    }
}

impl StreamStateOp for StreamStaticJoinOp {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        let task = JoinTask {
            exec: Arc::clone(&ctx.exec),
            epoch: None,
            probe: None,
        };
        Box::pin(async { Ok(Box::new(task) as LocalState) })
    }

    /// Nothing: the build was made when the epoch started.
    fn prefetch<'a>(
        &'a self,
        _input: u32,
        _batch: &'a Batch,
        _budget: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        Box::pin(async { Ok(PrefetchStep::Ready) })
    }

    fn process(
        &self,
        _input: u32,
        batch: &Batch,
        local: &mut LocalState,
    ) -> Result<OperatorOutput> {
        let probe = task_of(local)?
            .probe
            .as_mut()
            .ok_or_else(|| internal("a batch reached a stream-static join before an epoch"))?;
        if !batch.is_unweighted() {
            return Err(internal(
                "a batch with row weights reached a stream-static join",
            ));
        }
        if batch.num_rows() == 0 {
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        probe.next(batch)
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
                    task.probe = None;
                    let build = self.build(epoch, &task.exec).await?;
                    task.probe = Some(build.probe_in(&task.exec));
                    task.epoch = Some(epoch.epoch);
                }
                EmitTrigger::Barrier(frame) => {
                    if task.epoch != Some(frame.epoch) {
                        return Err(internal(format!(
                            "a barrier of epoch {} reached a stream-static join in {:?}",
                            frame.epoch.0, task.epoch
                        )));
                    }
                    (task.epoch, task.probe) = (None, None);
                }
                EmitTrigger::Watermark(_) | EmitTrigger::ProcessingTime { .. } => {}
            }
            Ok(EmitStep::Done(None))
        })
    }

    /// Nothing: the build does not spill.
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }
}
