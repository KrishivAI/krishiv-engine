// SPDX-License-Identifier: Apache-2.0
//! Exactly-once sinks that commit in the task (design P4-kafka-transactions §3): each checkpoint is
//! one transaction per sink task, holding the rows and, last, the task's progress mark. The mark,
//! not the manifest, says what is committed, so nothing prepared is ever resumed.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError, KrishivStreamDeliveryUnsupported};
use krishiv_exec::Result;
use krishiv_exec::exchange::stream::{BarrierKind, StreamFrame};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, MarkTarget, QueryId, RecordId, SinkId};

use crate::checkpoint_file::concurrent_update;
use crate::checkpoint_log::CheckpointLog;
use crate::generation::GenerationStart;
use crate::sink::{PreparedTxn, TxnPayload};
use crate::txn_mark::{MarkError, MarkKey, MarkRefusal, MarkVerdict, MarkView, ProgressMark};

/// Which marks a read returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkRead {
    /// The marks committed now, without waiting for open transactions.
    Committed,
    /// The marks up to the topic's end as of the call. It waits until every transaction open below
    /// that end has ended, so it is called after the fencing.
    End,
}

/// The side of a [`crate::sink::StreamSink`] that commits transactions in its tasks.
pub trait MarkedSink: Send + Sync {
    /// Where the marks live. Creates the progress topic, or checks the one that exists.
    fn target<'a>(
        &'a self,
        query: &'a QueryId,
        sink: &'a SinkId,
    ) -> BoxFuture<'a, Result<MarkTarget>>;

    /// Where and how rows are written: the output topic and every option that changes a row's
    /// bytes or partition. A recorded epoch is replayed only under the same one. No secrets.
    fn output_identity(&self) -> String;

    /// Fences the transactional ids of `tasks`: whatever an earlier owner had open is aborted and
    /// it can commit nothing more. The producers are kept for [`Self::task_writer`].
    fn fence<'a>(
        &'a self,
        query: &'a QueryId,
        sink: &'a SinkId,
        generation: u32,
        tasks: Range<u32>,
    ) -> BoxFuture<'a, Result<()>>;

    /// The newest mark of every task of (`query`, `sink`).
    fn read_marks<'a>(
        &'a self,
        query: &'a QueryId,
        sink: &'a SinkId,
        read: MarkRead,
    ) -> BoxFuture<'a, Result<Vec<ProgressMark>>>;

    /// The writer of a fenced task. A task has one per generation.
    ///
    /// # Errors
    /// When the task was not fenced or its writer was already taken.
    fn task_writer(&self, key: &MarkKey) -> Result<Box<dyn MarkedWriter>>;
}

/// One task's transactional writer. After an error the attempt fails; nothing is sent again.
pub trait MarkedWriter: Send {
    /// Writes rows, beginning the transaction at the first ones after a commit.
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>>;

    /// Waits until the written rows are acknowledged, the transaction staying open.
    fn flush(&mut self) -> BoxFuture<'_, Result<()>>;

    /// Sends `mark` as the transaction's last record and commits it.
    fn commit<'a>(&'a mut self, mark: &'a ProgressMark) -> BoxFuture<'a, Result<()>>;
}

/// The ids of the epoch records a run holds, shared by the coordinator (which adds each record
/// before its epoch starts) and the sink tasks (which name it in their marks).
#[derive(Debug, Clone, Default)]
pub struct RecordIds(Arc<Mutex<BTreeMap<EpochId, RecordId>>>);

impl RecordIds {
    fn lock(&self) -> MutexGuard<'_, BTreeMap<EpochId, RecordId>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds the record of `epoch`.
    pub fn insert(&self, epoch: EpochId, id: RecordId) {
        self.lock().insert(epoch, id);
    }

    /// The id of the record of `epoch`.
    #[must_use]
    pub fn get(&self, epoch: EpochId) -> Option<RecordId> {
        self.lock().get(&epoch).copied()
    }

    /// Forgets the records through `epoch`, which a manifest covers.
    pub fn forget_through(&self, epoch: EpochId) {
        self.lock().retain(|e, _| *e > epoch);
    }
}

/// The end of a marked sink task's chain.
pub struct MarkedOutput {
    writer: Box<dyn MarkedWriter>,
    key: MarkKey,
    generation: u32,
    parallelism: u32,
    records: RecordIds,
    last: Option<ProgressMark>,
    epoch: Option<EpochId>,
    /// Rows were written since the last commit.
    dirty: bool,
}

impl fmt::Debug for MarkedOutput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MarkedOutput")
            .field("key", &self.key)
            .field("generation", &self.generation)
            .field("last", &self.last)
            .field("epoch", &self.epoch)
            .field("dirty", &self.dirty)
            .finish_non_exhaustive()
    }
}

impl MarkedOutput {
    /// The output of task `key` of `parallelism` tasks; `last` is the mark its start read.
    #[must_use]
    pub fn new(
        writer: Box<dyn MarkedWriter>,
        key: MarkKey,
        generation: u32,
        parallelism: u32,
        records: RecordIds,
        last: Option<ProgressMark>,
    ) -> Self {
        Self {
            writer,
            key,
            generation,
            parallelism,
            records,
            last,
            epoch: None,
            dirty: false,
        }
    }

    /// Takes one frame; a checkpoint barrier answers what the ack carries.
    ///
    /// # Errors
    /// The writer's error, and an internal error for a frame out of order.
    pub async fn send(&mut self, frame: StreamFrame) -> Result<Option<PreparedTxn>> {
        match frame {
            StreamFrame::EpochStart(ctx) => {
                self.epoch = Some(ctx.epoch);
                Ok(None)
            }
            StreamFrame::Data(batch) => {
                let epoch = self
                    .epoch
                    .ok_or_else(|| self.internal("got rows before its first epoch"))?;
                let committed = self.last.as_ref().is_some_and(|mark| epoch <= mark.epoch);
                if !committed && batch.num_rows() > 0 {
                    self.dirty = true;
                    self.writer.write(&batch).await?;
                }
                Ok(None)
            }
            StreamFrame::Barrier(barrier) => match barrier.kind {
                BarrierKind::EpochOnly => {
                    if self.dirty {
                        self.writer.flush().await?;
                    }
                    Ok(None)
                }
                BarrierKind::Checkpoint => self.checkpoint(barrier.epoch).await.map(Some),
            },
            // The rows after the last checkpoint barrier would stay in an open transaction.
            StreamFrame::End if self.dirty => {
                Err(self.internal("ended with rows that no checkpoint barrier committed"))
            }
            StreamFrame::Watermark(_) | StreamFrame::End => Ok(None),
        }
    }

    async fn checkpoint(&mut self, epoch: EpochId) -> Result<PreparedTxn> {
        if self.dirty {
            let record_id = self.records.get(epoch).ok_or_else(|| {
                self.internal(&format!(
                    "has no record id for epoch {}, which it is to commit",
                    epoch.0
                ))
            })?;
            let mark = ProgressMark {
                key: self.key.clone(),
                epoch,
                record_id,
                generation: self.generation,
                parallelism: self.parallelism,
            };
            self.writer.commit(&mark).await?;
            self.dirty = false;
            self.last = Some(mark);
        }
        let payload = match &self.last {
            Some(mark) => TxnPayload::Inline(mark.encode().map_err(|e| mark_error(&e))?.into()),
            None => TxnPayload::None,
        };
        Ok(PreparedTxn {
            sink_id: self.key.sink_id.clone(),
            epoch,
            generation: self.generation,
            format_version: MARK_PAYLOAD_VERSION,
            has_file_actions: false,
            payload,
        })
    }

    fn internal(&self, what: &str) -> KrishivError {
        InternalError {
            message: format!("the sink task {} {what}", self.key),
        }
        .into()
    }
}

/// The format version of a [`PreparedTxn`] whose payload is a mark; the mark's value carries its own.
pub const MARK_PAYLOAD_VERSION: u8 = 1;

/// The mark in a manifest's txn; `None` when it holds none.
///
/// # Errors
/// When the payload is not a mark.
pub fn manifest_mark(query: QueryId, txn: &PreparedTxn) -> Result<Option<ProgressMark>> {
    let bytes = match &txn.payload {
        TxnPayload::None => return Ok(None),
        TxnPayload::Inline(bytes) => bytes,
        TxnPayload::Staged(_) => {
            return Err(refused(
                "the checkpoint names staged output of this sink, which commits in its tasks"
                    .to_owned(),
            ));
        }
    };
    ProgressMark::decode_any(query, &txn.sink_id, bytes)
        .map(Some)
        .map_err(|e| mark_error(&e))
}

/// A start that cannot give exactly-once, with the way on.
#[must_use]
pub fn refused(reason: String) -> KrishivError {
    KrishivStreamDeliveryUnsupported {
        effective: "`at_least_once`".to_owned(),
        expected: "`exactly_once`".to_owned(),
        reason,
        fix: "To go on and accept that rows may be written twice, set \
              the sink option `krishiv.delivery` to `at_least_once`."
            .to_owned(),
    }
    .into()
}

/// A mark that cannot be read or written, as the refusal of an exactly-once
/// start ([`refused`]).
#[must_use]
pub fn mark_error(error: &MarkError) -> KrishivError {
    refused(error.to_string())
}

impl From<MarkRefusal> for KrishivError {
    fn from(refusal: MarkRefusal) -> Self {
        refused(refusal.to_string())
    }
}

/// What [`open_marks`] needs of the start.
#[derive(Debug, Clone)]
pub struct MarkStart<'a> {
    /// The query.
    pub query: QueryId,
    /// The sink.
    pub sink: &'a SinkId,
    /// This start's generation.
    pub generation: u32,
    /// The restored manifest's epoch, M.
    pub restored: Option<EpochId>,
    /// The records above M that this start runs again.
    pub recorded: &'a BTreeMap<EpochId, RecordId>,
    /// The other epochs above M with a file, see [`MarkView::left_out`].
    pub left_out: &'a BTreeSet<EpochId>,
    /// The marks the manifest names.
    pub in_manifest: &'a [ProgressMark],
    /// How many task numbers to fence: every number an earlier run or this one uses.
    pub tasks: u32,
}

/// Recovery steps 2 to 4 (§3): fences every task number, reads the marks up to the topic's end,
/// judges each, and checks that no other start came after this one. Until it returns, no row may
/// be written and no new epoch recorded. Answers the newest mark per task.
///
/// # Errors
/// The sink's or the store's error, [`MarkRefusal`], and the concurrent-update error when another
/// start is running.
pub async fn open_marks(
    sink: &dyn MarkedSink,
    log: &CheckpointLog,
    start: &MarkStart<'_>,
) -> Result<BTreeMap<u32, ProgressMark>> {
    let generation_path = GenerationStart::path(start.generation);
    let mut fenced = 0;
    let mut wanted = start.tasks;
    let marks = loop {
        if wanted > fenced {
            sink.fence(&start.query, start.sink, start.generation, fenced..wanted)
                .await?;
            fenced = wanted;
        }
        let marks = sink
            .read_marks(&start.query, start.sink, MarkRead::End)
            .await?;
        let view = MarkView {
            restored: start.restored,
            recorded: start.recorded,
            left_out: start.left_out,
            generation: start.generation,
            fenced,
        };
        for mark in &marks {
            let mut verdict = view.judge(mark);
            if verdict == MarkVerdict::ListAgain {
                verdict = MarkView::relisted(mark, log.has_record(mark.epoch).await?);
            }
            match verdict {
                MarkVerdict::Covered | MarkVerdict::DropThrough(_) => {}
                MarkVerdict::FenceAndReadAgain => {
                    wanted = wanted.max(mark.key.task.saturating_add(1));
                }
                MarkVerdict::Superseded | MarkVerdict::ListAgain => {
                    return Err(concurrent_update(&generation_path));
                }
                MarkVerdict::Refused(refusal) => return Err(refusal.into()),
            }
        }
        if wanted == fenced {
            break marks;
        }
    };
    let marks: BTreeMap<u32, ProgressMark> = marks.into_iter().map(|m| (m.key.task, m)).collect();
    let view = MarkView {
        restored: start.restored,
        recorded: start.recorded,
        left_out: start.left_out,
        generation: start.generation,
        fenced,
    };
    for named in start.in_manifest {
        view.check_lost(named, marks.get(&named.key.task))?;
    }
    if log
        .newest_generation()
        .await?
        .is_some_and(|newest| newest > start.generation)
    {
        return Err(concurrent_update(&generation_path));
    }
    Ok(marks)
}

#[cfg(test)]
mod tests;
