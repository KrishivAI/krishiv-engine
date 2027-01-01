// SPDX-License-Identifier: Apache-2.0
//! The writer of a streaming sink's commit (commit protocol §7.2 "The writer in the mark"): a
//! second `txn` action, app id `<query id>/<sink id>/writer`, whose version is the writer's
//! stamp, and the text form in `commitInfo.tags`. The `txn` is in every snapshot, so the
//! newest writer of the sink is known without a walk of the log.

use delta_kernel::Snapshot;
use krishiv_common::error::KrishivError;
use krishiv_exec::mv_table::{MvCommit, SINK_WRITER, SinkLineage, SinkMark, StoredWriter};

use super::winner::WinningCommit;
use crate::engine::DeltaEngine;
use crate::error::from_kernel;

/// The writer a sink's commit records, and the lineage it admits earlier commits by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriterTxn {
    mark: SinkMark,
    lineage: SinkLineage,
}

impl WriterTxn {
    /// The writer of `commit`; `None` when it names none.
    #[must_use]
    pub fn of(commit: &MvCommit) -> Option<Self> {
        Some(Self {
            mark: commit.mark().clone(),
            lineage: commit.writer()?.clone(),
        })
    }

    /// The `txn` app id.
    #[must_use]
    pub fn app_id(&self) -> String {
        self.mark.delta_writer_app_id()
    }

    /// The `txn` version.
    #[must_use]
    pub fn stamp(&self) -> i64 {
        self.lineage.current().delta_stamp()
    }

    /// The `commitInfo.tags` entry.
    #[must_use]
    pub fn tag(&self) -> (String, String) {
        (SINK_WRITER.to_owned(), self.lineage.current().to_text())
    }

    /// Refuses the commit when `snapshot`'s newest writer of the sink is not of the lineage.
    ///
    /// # Errors
    /// `KRISHIV_SINK_WRITER_CONFLICT`; a kernel failure.
    pub(crate) fn check_snapshot(
        &self,
        e: &DeltaEngine,
        snapshot: &Snapshot,
        table: &str,
    ) -> Result<(), KrishivError> {
        match stored(e, snapshot, &self.mark, table)? {
            Some(writer) => self.lineage.admit(&self.mark, table, &writer),
            None => Ok(()),
        }
    }

    /// Refuses the commit when a winner is the sink's commit by a run outside the lineage.
    ///
    /// # Errors
    /// `KRISHIV_SINK_WRITER_CONFLICT`.
    pub(crate) fn check_winners(
        &self,
        winners: &[WinningCommit],
        table: &str,
    ) -> Result<(), KrishivError> {
        winners
            .iter()
            .try_for_each(|w| self.check_txns(&w.txns, table))
    }

    /// Refuses the commit when one of `txns` is the sink's by a run outside the lineage.
    ///
    /// # Errors
    /// `KRISHIV_SINK_WRITER_CONFLICT`.
    pub(crate) fn check_txns(
        &self,
        txns: &[(String, Option<i64>)],
        table: &str,
    ) -> Result<(), KrishivError> {
        let app = self.app_id();
        for (_, stamp) in txns.iter().filter(|(id, _)| *id == app) {
            // A `txn` without a readable version is no stamp of any run.
            let writer = stamp.map_or_else(
                || StoredWriter::Text("an unreadable writer".to_owned()),
                StoredWriter::DeltaStamp,
            );
            self.lineage.admit(&self.mark, table, &writer)?;
        }
        Ok(())
    }
}

/// The newest writer of `mark` in `snapshot`; `None` when no commit recorded one.
pub(crate) fn stored(
    e: &DeltaEngine,
    snapshot: &Snapshot,
    mark: &SinkMark,
    table: &str,
) -> Result<Option<StoredWriter>, KrishivError> {
    snapshot
        .get_app_id_version(&mark.delta_writer_app_id(), e)
        .map(|v| v.map(StoredWriter::DeltaStamp))
        .map_err(|err| from_kernel(&err, table))
}
