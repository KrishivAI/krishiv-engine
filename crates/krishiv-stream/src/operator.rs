// SPDX-License-Identifier: Apache-2.0
//! Stateful streaming operators (S0 §3.2). Stateless stream fragments reuse krishiv-exec's
//! `Operator` where `stream_safe()` is true (S0 §3.1).

use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_exec::exchange::stream::BarrierFrame;
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_state::StateSnapshot;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, NoDataEpoch, WatermarkView};

use crate::context::StreamTaskContext;
use crate::key_load::KeyLoad;
use crate::late_rows::LateRows;

/// A stateful streaming operator. Only the owning driver touches its `LocalState` (ADR 0007).
pub trait StreamStateOp: Send + Sync {
    /// The output schema (a weighted batch).
    fn schema(&self) -> SchemaRef;

    /// Opens the operator's state handles through `ctx` (from the manifest's snapshots on
    /// restore; `StateBackend::open` is the only restore path).
    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>>;

    /// Async, before [`process`](Self::process): reads the committed state that `batch` (of input
    /// `input`) touches, a sorted `multi_get` or a range scan, and pins it in `local`.
    ///
    /// `budget` is the bytes this call may pin. The driver reserves them from the task's memory
    /// before the call and holds them until the slice is processed; it is 0 when the pool has no
    /// room. An operator whose state for one batch can pass the budget stops there and returns
    /// [`PrefetchStep::More`]; one that needs no slices ignores it and returns
    /// [`PrefetchStep::Ready`].
    ///
    /// The sliced-batch contract (S0 §3.2). The driver:
    /// - repeats `prefetch`, then `process`, with the same `(input, batch)` while `prefetch`
    ///   returns `More`; the `process` after `Ready` finishes the batch;
    /// - delivers no barrier, watermark, tick or other batch between two slices.
    ///
    /// The operator:
    /// - keeps its cursor in `local` (it may stop inside one row's matches);
    /// - pins at least one chunk per call, even over the budget, so a batch always advances;
    /// - keeps a slice's entries pinned (not spillable) until `process` returns for that slice;
    ///   a `NeedMemory` moves neither the state nor the cursor.
    fn prefetch<'a>(
        &'a self,
        input: u32,
        batch: &'a Batch,
        budget: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>>;

    /// Sync and bounded (krishiv-exec rules: `NeedMemory` returns with the state unchanged, never
    /// half-applied). Filters late rows with the context's [`WatermarkView`]. Consumes the slice the
    /// last [`prefetch`](Self::prefetch) pinned; the batch is finished only after a `Ready` one.
    ///
    /// # Errors
    /// The operator cannot process the batch (an evaluation or state error of its
    /// own).
    fn process(&self, input: u32, batch: &Batch, local: &mut LocalState) -> Result<OperatorOutput>;

    /// Stepped emission, called until [`EmitStep::Done`]: closing windows and timers on a
    /// watermark, epoch-end output and the state write at a barrier, processing-time timers on a
    /// tick.
    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>>;

    /// Moves dirty cache entries to a spill run owned by the operator; returns the bytes freed
    /// (the arguments of `Operator::spill`).
    fn spill<'a>(
        &'a self,
        ctx: &'a StreamTaskContext,
        target: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>>;

    /// When this operator asks for an epoch with no new data (S2 R8). The default is
    /// [`NoDataEpoch::Never`].
    fn no_data_epoch(&self) -> NoDataEpoch {
        NoDataEpoch::Never
    }

    /// Whether this operator may write values that carry their own expiry time. A checkpoint of such a query names
    /// the feature [`STATE_TTL_FEATURE`](crate::manifest::STATE_TTL_FEATURE), so that a build that cannot read the
    /// values refuses it. The default is `false`.
    fn may_expire_state(&self) -> bool {
        false
    }

    /// The late input rows dropped since the last call, one entry per operator that dropped
    /// some. The step asks after each [`StreamStateOp::process`] that took its input, never
    /// after one that asked for memory, so an operator counts rows when it takes the batch.
    /// Counted are input rows, before any partial aggregation; Spark's
    /// `numRowsDroppedByWatermark` is a separate count.
    fn take_late(&self, _local: &mut LocalState) -> Vec<LateRows> {
        Vec::new()
    }

    /// Takes the hot and wide keys of the epoch, one [`KeyLoad`] per stateful operator in the
    /// chain. The task calls it once per barrier, after the last `emit` step.
    fn take_key_load(&self, _local: &mut LocalState) -> Vec<KeyLoad> {
        Vec::new()
    }
}

/// How far one [`StreamStateOp::prefetch`] got.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrefetchStep {
    /// Everything the rest of the batch needs is pinned: the next `process` finishes the batch.
    Ready,
    /// Stopped at the budget: `process` consumes this slice, then the driver calls `prefetch`
    /// again with the same batch.
    More,
}

/// Why [`StreamStateOp::emit`] is called.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EmitTrigger {
    /// An epoch starts: the operator takes its timestamp and watermark view.
    EpochStart(Arc<EpochContext>),
    /// A watermark advanced: emit and evict with `for_eviction_us`.
    Watermark(WatermarkView),
    /// An epoch ends; a checkpoint barrier also writes and commits the state.
    Barrier(BarrierFrame),
    /// A processing-time tick (at every barrier; on `krishiv.stream.timerTickInterval` in the
    /// continuous profile).
    ProcessingTime {
        /// The tick's time, microseconds.
        now_us: i64,
    },
}

/// One step of [`StreamStateOp::emit`].
#[derive(Debug)]
pub enum EmitStep {
    /// Output; call again.
    Batch(Batch),
    /// No output in this step (e.g. a state flush); call again.
    Continue,
    /// Out of memory: the driver spills this operator's cache, reserves `bytes` when that freed
    /// nothing, then calls again (as krishiv-exec's `NeedMemory { bytes }`).
    NeedMemory {
        /// The bytes the step needs.
        bytes: usize,
    },
    /// Emission for the trigger ended; checkpoint barriers carry the state snapshots.
    Done(Option<Vec<StateSnapshot>>),
}

#[cfg(test)]
mod tests;

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
}
