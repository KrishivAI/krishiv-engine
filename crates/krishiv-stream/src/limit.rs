// SPDX-License-Identifier: Apache-2.0
//! `LIMIT n` on a stream: the first `n` rows to arrive over the query's whole life pass, later ones are dropped.
//!
//! What is stored is one number, how many rows have passed. The query has one such count, so all rows go to the task
//! that owns the key group of the empty key ([`EMPTY_KEY_GROUP`]); any other task of the operator only passes barriers.
//! The count is written at a checkpoint barrier and only when it changed. A restart reads it back, so a limit reached
//! before the restart stays reached.
//!
//! Which rows are first is the order they arrive in, as in Spark. After the `n`-th row the operator still takes its
//! input: the sources go on, and the query ends only when it is stopped.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::future::BoxFuture;
use krishiv_common::error::{CannotLoadStateStoreUncategorized, InternalError, KrishivError};
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_kernels::hash::routing::EMPTY_KEY_GROUP;
use krishiv_state::key::encode_key;
use krishiv_state::{
    KeyGroup, KeyRef, StateBackend, StateHandle, StateNamespace, StateOperatorId, StateSnapshot,
};
use krishiv_types::batch::Batch;
use krishiv_types::stream::EpochId;

use crate::context::StreamTaskContext;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};

pub mod lower;
#[cfg(test)]
mod tests;

/// Reads see the last committed state.
const LAST_COMMIT: EpochId = EpochId(u64::MAX);

/// The flag byte of a value without a TTL stamp (S14); the count follows it as eight big-endian bytes.
const NO_TTL: u8 = 0x00;

/// The name of the state that holds the count.
const STATE_NAME: &str = "limit_count";

/// What a [`StreamLimit`] needs to know.
#[derive(Debug, Clone)]
pub struct StreamLimitSpec {
    /// The operator's id in the query's state.
    pub operator: StateOperatorId,
    /// The columns of the input and of the output.
    pub schema: SchemaRef,
    /// How many rows pass.
    pub limit: u64,
    /// Where the count is kept.
    pub backend: Arc<dyn StateBackend>,
    /// The snapshots to start from; empty for new state.
    pub restore: Vec<StateSnapshot>,
}

/// The operator (see the module documentation).
#[derive(Debug)]
pub struct StreamLimit {
    spec: StreamLimitSpec,
}

/// One task's state.
struct LimitTask {
    epoch: Option<EpochId>,
    /// Rows that passed over the query's life.
    passed: u64,
    /// `passed` as the last checkpoint has it.
    saved: u64,
    /// The state, on the task that owns the count.
    handle: Option<Box<dyn StateHandle>>,
}

fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

fn corrupt(message: String) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(internal(message))
}

fn task_of(local: &mut LocalState) -> Result<&mut LimitTask> {
    local
        .downcast_mut::<LimitTask>()
        .ok_or_else(|| internal("a stream limit was given another operator's state"))
}

fn count_key() -> Result<Bytes> {
    let group = KeyGroup::new(EMPTY_KEY_GROUP)
        .ok_or_else(|| internal("the key group of the empty key is out of range"))?;
    Ok(encode_key(group, &[]))
}

fn count_value(count: u64) -> Bytes {
    let mut value = Vec::with_capacity(9);
    value.push(NO_TTL);
    value.extend(count.to_be_bytes());
    value.into()
}

fn count_of(value: &[u8]) -> Result<u64> {
    match value.split_first() {
        Some((&NO_TTL, count)) => count.try_into().ok().map(u64::from_be_bytes),
        _ => None,
    }
    .ok_or_else(|| corrupt(format!("a stream limit's count of {} bytes", value.len())))
}

impl StreamLimit {
    /// The operator of `spec`.
    #[must_use]
    pub fn new(spec: StreamLimitSpec) -> Self {
        Self { spec }
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<LimitTask> {
        let mut task = LimitTask {
            epoch: None,
            passed: 0,
            saved: 0,
            handle: None,
        };
        let groups = &ctx.key_groups;
        if !groups.contains(&EMPTY_KEY_GROUP) {
            return Ok(task);
        }
        let namespace = StateNamespace {
            query: ctx.query,
            operator: self.spec.operator,
            name: STATE_NAME.into(),
        };
        // The groups can lie in several old tasks' snapshots; the backend checks that these cover them.
        let from: Vec<StateSnapshot> = self
            .spec
            .restore
            .iter()
            .filter(|s| {
                s.namespace == namespace
                    && s.groups.start < groups.end
                    && s.groups.end > groups.start
            })
            .cloned()
            .collect();
        if from.is_empty() && !self.spec.restore.is_empty() {
            return Err(internal(format!(
                "no snapshot of the stream limit's count covers key groups {}..{}",
                groups.start, groups.end
            )));
        }
        let handle = self
            .spec
            .backend
            .open(&namespace, ctx.generation, groups.clone(), &from)
            .await?;
        let key = count_key()?;
        let found = handle.multi_get(&[KeyRef(&key)], LAST_COMMIT).await?;
        if let Some(value) = found.into_iter().flatten().next() {
            task.passed = count_of(&value)?;
            task.saved = task.passed;
        }
        task.handle = Some(handle);
        Ok(task)
    }

    fn pass(&self, batch: &Batch, task: &mut LimitTask) -> Result<OperatorOutput> {
        if task.epoch.is_none() {
            return Err(internal("a batch reached a stream limit before an epoch"));
        }
        if !batch.is_unweighted() {
            return Err(internal("a batch with row weights reached a stream limit"));
        }
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        if task.handle.is_none() {
            return Err(internal(
                "rows reached a stream limit's task that does not own the count",
            ));
        }
        let left = self.spec.limit.saturating_sub(task.passed);
        let take = usize::try_from(left).map_or(rows, |left| left.min(rows));
        if take == 0 {
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        task.passed += take as u64;
        Ok(OperatorOutput::NeedMoreInput(Some(batch.slice(0, take)?)))
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut LimitTask) -> Result<EmitStep> {
        if task.epoch != Some(frame.epoch) {
            return Err(internal(format!(
                "a barrier of epoch {} reached a stream limit in {:?}",
                frame.epoch.0, task.epoch
            )));
        }
        if frame.kind == BarrierKind::EpochOnly {
            return Ok(EmitStep::Done(None));
        }
        let Some(handle) = &mut task.handle else {
            return Ok(EmitStep::Done(Some(Vec::new())));
        };
        if task.passed != task.saved {
            handle.put(count_key()?, count_value(task.passed));
        }
        let snapshot = handle.commit_epoch(frame.epoch).await?;
        task.saved = task.passed;
        Ok(EmitStep::Done(Some(vec![snapshot])))
    }
}

impl StreamStateOp for StreamLimit {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.spec.schema)
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async move { Ok(Box::new(self.start(ctx).await?) as LocalState) })
    }

    /// Nothing: the count was read when the task started.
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
        self.pass(batch, task_of(local)?)
    }

    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        Box::pin(async move {
            let task = task_of(local)?;
            match trigger {
                EmitTrigger::EpochStart(epoch) => task.epoch = Some(epoch.epoch),
                EmitTrigger::Barrier(frame) => return self.barrier(*frame, task).await,
                EmitTrigger::Watermark(_) | EmitTrigger::ProcessingTime { .. } => {}
            }
            Ok(EmitStep::Done(None))
        })
    }

    /// Nothing: the state is one number.
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }
}
