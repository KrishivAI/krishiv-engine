// SPDX-License-Identifier: Apache-2.0
//! The sink contract (S0 §6.2): writers stage and prepare per epoch; the coordinator commits one
//! lake-commit group at a time, idempotently by a high-water mark per (query id, sink id).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use krishiv_exec::Result;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use crate::checkpoint_file::WriterId;
use crate::context::StreamTaskContext;
use crate::marked::MarkedSink;
use crate::sink_run::{Settle, SinkRun};

/// Which staged objects of a sink a recovery deletes: those of a writer in `writers`, of a
/// generation before `generation`, in an epoch above `committed_through`, that are neither in
/// `keep` nor under `floor`. A sink whose staged objects become part of its target where they are
/// (data files of a table) must also keep those of the epochs up to `closed_through`.
#[derive(Debug, Clone, Copy)]
pub struct StagedCleanup<'a> {
    /// The generation that recovers.
    pub generation: u32,
    /// Its writer id, which a sink that fences older runs stores in its target.
    pub writer: WriterId,
    /// The newest epoch the sink is known to have committed.
    pub committed_through: Option<EpochId>,
    /// The newest epoch whose commit group this checkpoint closed, by whichever sink the query had
    /// then. It can be above `committed_through`, which is `None` after a change to another kind of
    /// sink: this sink's target may still hold what it committed before the change.
    pub closed_through: Option<EpochId>,
    /// Staged data of a generation `<= floor.0` at an epoch `<= floor.1` stays.
    pub floor: Option<(u32, EpochId)>,
    /// The transactions a manifest still holds.
    pub keep: &'a [PreparedTxn],
    /// The writers that started in this checkpoint root. After a move or a copy another root can
    /// stage into the same table directory: a generation number does not tell the two apart, and
    /// an object of any other writer stays and is counted in [`LeftStaged`].
    pub writers: &'a BTreeSet<WriterId>,
}

/// The staged objects a recovery left alone because their writer never started in this root.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LeftStaged {
    /// How many.
    pub files: u64,
    /// Their size together.
    pub bytes: u64,
}

/// A streaming sink type (not bound to one sink id: every call names it).
pub trait StreamSink: Send + Sync + fmt::Debug {
    /// The sink's guarantee.
    fn delivery(&self) -> Delivery;

    /// Whether the target itself refuses a commit with a lower writer token than the newest one it
    /// saw, or one that a rollback replaced. `false` unless the sink checks it: a user's code and
    /// a plain table cannot, and the start's report says so.
    fn enforces_writer_token(&self) -> bool {
        false
    }

    /// Whether a sink of this kind prepared `txn`, a transaction of a checkpoint that an earlier run
    /// wrote. Asked before [`Self::recover`]. When the newest ones are of another kind, the query
    /// changed its sink, and what the sink before committed says nothing about this sink's target.
    /// `true` unless the sink can tell them apart.
    fn stages_as(&self, txn: &PreparedTxn) -> bool {
        let _ = txn;
        true
    }

    /// A writer for one task.
    ///
    /// # Errors
    /// When the writer cannot be built.
    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>>;

    /// The sink's transactional side, when it is exactly-once by committing in its tasks: its
    /// tasks then write through [`MarkedSink::task_writer`], never through [`Self::writer`].
    fn marks(&self) -> Option<&dyn MarkedSink> {
        None
    }

    /// Commits lake-commit group `key.c` as one table commit, merged by output mode. Idempotent by
    /// the stored mark of (query id, sink id): a no-op when it is `>= c`, otherwise only the txns
    /// prepared above it. Called in strictly increasing `c`, after the manifest holding `txns` is
    /// durable; an [`Delivery::AtLeastOnceBatch`] sink is instead committed at the barrier step,
    /// before the manifest, so a stop between the two replays the epoch (S0 §6.2).
    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>>;

    /// Recovery only: deletes the staged objects of (`query_id`, `sink_id`) that `cleanup` allows
    /// and returns what it left because another root's writer staged it. The name of a staged
    /// object carries the [`WriterId`] of its generation
    /// ([`StreamTaskContext::writer`]).
    fn recover<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a SinkId,
        cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged>>;

    /// Live case only: a checkpoint declined while the coordinator still holds the txns.
    fn abort<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a SinkId,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>>;

    /// Whether the sink can hold rows back in `deferred/` of its [`SinkRun::folder`]. A query whose
    /// sink does not is refused while rows of an earlier one wait there.
    fn defers_rows(&self) -> bool {
        false
    }

    /// The run is the checkpoint's only one: called once, before [`Self::recover`] and the first
    /// [`Self::commit`].
    ///
    /// # Errors
    /// The run fails with it.
    fn open(&self, run: SinkRun) -> BoxFuture<'_, Result<()>> {
        let _ = run;
        Box::pin(std::future::ready(Ok(())))
    }

    /// The marker of group `key.c` is durable, and `oldest_manifest` is the oldest manifest kept:
    /// what only older groups need can go. An error is logged and the next group's call makes up for it,
    /// so a call must do what an earlier one left.
    fn closed<'a>(
        &'a self,
        key: &'a StreamCommit,
        oldest_manifest: EpochId,
    ) -> BoxFuture<'a, Result<()>> {
        let _ = (key, oldest_manifest);
        Box::pin(std::future::ready(Ok(())))
    }

    /// The sink's work between groups. Taken once, after the groups of earlier runs are committed; it
    /// runs beside [`Self::commit`] until the run ends, and is then dropped. An error fails
    /// the query, also an idle one.
    fn background(&self) -> Option<BoxFuture<'static, Result<()>>> {
        None
    }

    /// The end of a run that did not fail and was not cancelled, after the last group and after
    /// [`Self::background`] was dropped: brings what is held back into the tables and
    /// returns the names of the tables that still wait. Dropped on a cancel; a stop during
    /// [`Settle::Finish`] drops it and calls it again with [`Settle::Stop`].
    ///
    /// # Errors
    /// The run fails with it.
    fn settle(&self, how: Settle) -> BoxFuture<'_, Result<Vec<String>>> {
        let _ = how;
        Box::pin(std::future::ready(Ok(Vec::new())))
    }

    /// The sink's metrics, read when an epoch's progress is made. Does no IO.
    fn metrics(&self) -> BTreeMap<String, String> {
        BTreeMap::new()
    }
}

/// One task's writer.
pub trait StreamSinkWriter: Send {
    /// The rows from now on are of `epoch`, whose batch time is `at_us` (microseconds). Called
    /// before the first rows of every epoch, a replayed one too, and also for one in which this
    /// task has no input partition.
    ///
    /// # Errors
    /// The task fails with it.
    fn start_epoch(&mut self, epoch: EpochId, at_us: i64) -> Result<()> {
        let _ = (epoch, at_us);
        Ok(())
    }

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

impl TxnPayload {
    /// Whether the content is inline and looks like a compact JSON object or an array of
    /// them, also one that was cut off.
    /// It tells the sinks that write JSON from those that write a binary form: such a form can start
    /// with the same two bytes, but its lengths and flags are control bytes, and JSON holds none
    /// outside its white space.
    #[must_use]
    pub fn is_json(&self) -> bool {
        matches!(self, Self::Inline(bytes)
            if (bytes.starts_with(b"{\"") || bytes.starts_with(b"[{\"") || bytes[..] == *b"[]")
                && !bytes.iter().any(u8::is_ascii_control))
    }
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{
        Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
        StreamSink, StreamSinkWriter, TxnPayload,
    };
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

    #[test]
    fn json_is_told_from_a_binary_form_that_starts_like_it() {
        let inline = |bytes: &[u8]| TxnPayload::Inline(bytes.into());
        assert!(inline(br#"{"table":"t"}"#).is_json());
        assert!(inline(br#"{"table":"#).is_json(), "cut off");
        assert!(inline(br#"[{"table":"t"}]"#).is_json());
        assert!(inline(b"[]").is_json());
        for other in [&b""[..], b"[1]", b"\x07\0\0\0", b"{\"\x01\0\x09\0\0\0"] {
            assert!(!inline(other).is_json(), "{other:?}");
        }
        assert!(!TxnPayload::None.is_json());
        assert!(!TxnPayload::Staged("{\"".into()).is_json());
    }

    #[expect(dead_code, reason = "compile-time object-safety check")]
    fn object_safe(_: &dyn StreamSink, _: &dyn StreamSinkWriter) {}
}
