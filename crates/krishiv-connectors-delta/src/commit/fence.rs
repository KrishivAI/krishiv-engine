// SPDX-License-Identifier: Apache-2.0
//! The writer token of a streaming sink's commit (ADR 0085): two more `txn` actions beside the
//! sink's mark, `<scope>/<sink id>/token` at the token and `<query id>/<sink id>/generation` at
//! the generation, and the text form in `commitInfo.tags`. Every attempt reads both from its
//! snapshot, and a lost race reads them from the winners, so a run whose token was replaced is
//! refused also when the newer run lands between its attempts.
//!
//! A table whose `delta.setTransactionRetentionDuration` drops old `txn`s forgets a token that
//! no commit renewed for that long: the check then has nothing to compare with.

use delta_kernel::Snapshot;
use krishiv_common::error::KrishivError;
use krishiv_exec::mv_table::{MvCommit, SINK_FENCE, SinkFence, StoredFence};

use super::winner::WinningCommit;
use crate::engine::DeltaEngine;
use crate::error::from_kernel;

/// The token and generation a sink's commit records, and refuses an older run's commit by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FenceTxn {
    fence: SinkFence,
    txns: Vec<(String, i64)>,
}

impl FenceTxn {
    /// The fence of `commit`; `None` when it carries none.
    ///
    /// # Errors
    /// The error of [`SinkFence::delta_txns`]: a number that is no Delta `txn` version.
    pub fn of(commit: &MvCommit) -> Result<Option<Self>, KrishivError> {
        commit
            .fence()
            .map(|fence| {
                Ok(Self {
                    txns: fence.delta_txns()?,
                    fence: fence.clone(),
                })
            })
            .transpose()
    }

    /// The `txn`s: app id and version.
    #[must_use]
    pub fn txns(&self) -> &[(String, i64)] {
        &self.txns
    }

    /// The `commitInfo.tags` entry.
    #[must_use]
    pub fn tag(&self) -> (String, String) {
        (SINK_FENCE.to_owned(), self.fence.to_text())
    }

    /// Refuses the commit when `snapshot` records a newer run of the sink.
    ///
    /// # Errors
    /// `KRISHIV_SINK_WRITER_FENCED`; a kernel failure.
    pub(crate) fn check_snapshot(
        &self,
        e: &DeltaEngine,
        snapshot: &Snapshot,
        table: &str,
    ) -> Result<(), KrishivError> {
        let read = |app: &str| {
            snapshot
                .get_app_id_version(app, e)
                .map_err(|err| from_kernel(&err, table))?
                .map(|v| self.number(Some(v), app, table))
                .transpose()
        };
        let stored = StoredFence {
            token: read(&self.fence.delta_token_app_id())?,
            generation: read(&self.fence.delta_generation_app_id())?,
        };
        self.fence.admit(table, stored)
    }

    /// Refuses the commit when a winner is a newer run's commit of the sink.
    ///
    /// # Errors
    /// `KRISHIV_SINK_WRITER_FENCED`.
    pub(crate) fn check_winners(
        &self,
        winners: &[WinningCommit],
        table: &str,
    ) -> Result<(), KrishivError> {
        for w in winners {
            let read = |app: &str| {
                w.txns
                    .iter()
                    .find(|(id, _)| id == app)
                    .map(|(_, v)| self.number(*v, app, table))
                    .transpose()
            };
            let stored = StoredFence {
                token: read(&self.fence.delta_token_app_id())?,
                generation: read(&self.fence.delta_generation_app_id())?,
            };
            // A winner that is no fenced commit of this sink says nothing about its runs.
            if stored.token.is_some() || stored.generation.is_some() {
                self.fence.admit(table, stored)?;
            }
        }
        Ok(())
    }

    /// A stored `txn` version as a token or generation; one that is missing or negative was
    /// written by no run and refuses the commit.
    fn number(&self, v: Option<i64>, app: &str, table: &str) -> Result<u64, KrishivError> {
        v.and_then(|v| u64::try_from(v).ok()).ok_or_else(|| {
            let v = v.map_or_else(|| "no version".to_owned(), |v| v.to_string());
            self.fence.unreadable(table, &format!("{app}: {v}"))
        })
    }
}
