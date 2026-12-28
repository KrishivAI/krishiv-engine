// SPDX-License-Identifier: Apache-2.0
//! The sink contract (S0 §6.2): writers stage and prepare per epoch; the coordinator commits one
//! lake-commit group at a time, idempotently by a high-water mark per (query id, sink id).

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use krishiv_exec::Result;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use crate::context::StreamTaskContext;

/// A streaming sink type (not bound to one sink id: every call names it).
pub trait StreamSink: Send + Sync + fmt::Debug {
    /// The sink's guarantee.
    fn delivery(&self) -> Delivery;

    /// A writer for one task.
    ///
    /// # Errors
    /// When the writer cannot be built.
    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>>;

    /// Commits lake-commit group `key.c` as one table commit, merged by output mode. Idempotent by
    /// the stored mark of (query id, sink id): a no-op when it is `>= c`, otherwise only the txns
    /// prepared above it. Called in strictly increasing `c`, after the manifest holding `txns` is
    /// durable.
    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>>;

    /// Recovery only: deletes the staged objects of (`query_id`, `sink_id`) of generations before
    /// `generation`, in epochs above `committed_through`, that are not in `keep`, never staged
    /// data of a generation `<= floor.0` at an epoch `<= floor.1`.
    fn recover<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a SinkId,
        generation: u32,
        committed_through: Option<EpochId>,
        floor: Option<(u32, EpochId)>,
        keep: &'a [PreparedTxn],
    ) -> BoxFuture<'a, Result<()>>;

    /// Live case only: a checkpoint declined while the coordinator still holds the txns.
    fn abort<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a SinkId,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>>;
}

/// One task's writer.
pub trait StreamSinkWriter: Send {
    /// Stages rows, invisible until committed.
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>>;

    /// Exactly-once writers: at each checkpoint barrier; row-scoped at-least-once writers: at
    /// every barrier (with [`TxnPayload::None`]). After it returns, the writer never touches the
    /// objects of `epoch` again.
    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>>;

    /// [`Self::prepare`] for an epoch in which this task had no input partition. Spark starts no
    /// task there, so a writer that runs user code per partition does not run it.
    fn prepare_unassigned(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        self.prepare(epoch)
    }
}

/// A sink's delivery guarantee (S0 §6.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Delivery {
    /// Two-phase commit through the manifest (lake sinks, transactional Kafka).
    ExactlyOnce,
    /// At least once, "same batchId = same data" (`foreachBatch`): epoch-batched and triggered
    /// profiles only, refused in continuous.
    AtLeastOnceBatch,
    /// At least once, written as rows arrive (Kafka at-least-once, `foreach`, console, memory).
    AtLeastOnceRow,
    /// Duplicates are written, but the final state per key is right (a keyed Kafka sink, an
    /// upsert): meets an `idempotent` or `at_least_once` request (ADR 0016), not `exactly_once`.
    Idempotent,
}

impl Delivery {
    /// Whether the continuous profile may run the sink.
    #[must_use]
    pub const fn allowed_in_continuous(self) -> bool {
        !matches!(self, Self::AtLeastOnceBatch)
    }
}

/// What [`StreamSink::commit`] did; only the first two advance `committed_through`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamCommitOutcome {
    /// This call wrote the mark.
    Committed,
    /// The mark already was `>= c`.
    NoOp,
    /// NEW-EC dropped the empty group; no mark written.
    SkippedEmpty,
}

impl StreamCommitOutcome {
    /// Whether the sink's mark is now `>= c`.
    #[must_use]
    pub const fn advances_mark(self) -> bool {
        matches!(self, Self::Committed | Self::NoOp)
    }
}

/// The key of one group commit (commit-protocol §7.2 `CommitKey::Stream`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StreamCommit {
    /// The query.
    pub query_id: QueryId,
    /// The sink.
    pub sink_id: SinkId,
    /// The group (its lake-commit epoch).
    pub c: EpochId,
    /// The newest group whose mark the sink has on the table.
    pub committed_through: Option<EpochId>,
    /// True for every group committed in recovery.
    pub recovered: bool,
    /// Recovery: whether any recovered txn of the sink has file actions.
    pub recovered_set_has_files: bool,
}

/// One task's prepared, staged txn of one epoch.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PreparedTxn {
    /// The sink.
    pub sink_id: SinkId,
    /// The checkpoint epoch it was prepared in.
    pub epoch: EpochId,
    /// The generation that prepared it.
    pub generation: u32,
    /// The payload's format version.
    pub format_version: u8,
    /// Whether it stages a data or delete file add or remove.
    pub has_file_actions: bool,
    /// The txn's content.
    pub payload: TxnPayload,
}

/// A prepared txn's content; self-contained, so another process can commit it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TxnPayload {
    /// At-least-once: nothing to commit (never in the manifest).
    None,
    /// The txn inline.
    Inline(Arc<[u8]>),
    /// The path, under the checkpoint root, of a durable staged txn file.
    Staged(Arc<str>),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outcomes_and_profiles() {
        assert!(StreamCommitOutcome::Committed.advances_mark());
        assert!(StreamCommitOutcome::NoOp.advances_mark());
        assert!(!StreamCommitOutcome::SkippedEmpty.advances_mark());
        assert!(Delivery::ExactlyOnce.allowed_in_continuous());
        assert!(Delivery::AtLeastOnceRow.allowed_in_continuous());
        assert!(Delivery::Idempotent.allowed_in_continuous());
        assert!(!Delivery::AtLeastOnceBatch.allowed_in_continuous());
    }

    #[expect(dead_code, reason = "compile-time object-safety check")]
    fn object_safe(_: &dyn StreamSink, _: &dyn StreamSinkWriter) {}
}
