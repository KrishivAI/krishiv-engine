// SPDX-License-Identifier: Apache-2.0
//! The checkpoint root of a full refresh, from before its first epoch until it is the view's state, and what
//! the next refresh does with one that a crash left behind (design `0.4-M3-lake-mvs` §4.1).

use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;

use crate::mv::choose::same_plan;
use crate::mv::home::is_newer;
use crate::mv::refresh::internal;
use crate::mv::store::{AbandonedRoot, MvEntry, MvState, PendingRoot, RootRef, SourceMark};

/// How long an abandoned root is remembered: as long as the view's table keeps a commit's mark.
pub(super) const REMEMBER_US: i64 = 14 * 24 * 60 * 60 * 1_000_000;

/// What a refresh does about the pending root it finds, before it chooses how to run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Pending {
    /// There is none.
    Nothing,
    /// It is of another plan or other tables: give it up ([`MvState::abandon_pending`]) and choose as if it were not there.
    Abandon,
    /// Its commit is in the view's table, at this version: record it ([`MvState::adopt_pending`]).
    Adopt { table_version: i64 },
    /// Its refresh crashed before that, or still runs in another process, which cannot be told apart: run it
    /// again on the same root under the same query id, so that only one of the two commits. The run itself
    /// finishes an epoch that is already prepared.
    TakeOver,
}

/// Decides about the pending root of `entry` for a refresh whose plan has the fingerprint `plan_fp` and whose
/// sources are at `sources`.
///
/// A commit in the table says itself what it read, so it is adopted whatever the sources are now. An epoch that
/// is only prepared does not: finished later, its rows would be recorded as those of the tables of today. Whether the
/// versions it read are still in the history of the tables is for the refresh that takes the root over to check, as
/// only an open source can tell.
///
/// `newest_commit` gives the version of the newest commit with the pending root's mark in the view's table. It is
/// asked only when the answer matters.
///
/// # Errors
/// Those of the lookup. Nothing may be concluded from a lookup that failed.
pub(super) async fn resolve(
    entry: &MvEntry,
    plan_fp: &str,
    sources: &BTreeMap<String, SourceMark>,
    newest_commit: impl AsyncFnOnce(&PendingRoot) -> Result<Option<i64>, KrishivError>,
) -> Result<Pending, KrishivError> {
    let state = &entry.state;
    let Some(pending) = &state.pending_root else {
        return Ok(Pending::Nothing);
    };
    if !same_plan(&pending.def_fp, plan_fp) {
        return Ok(Pending::Abandon);
    }
    if let Some(table_version) = newest_commit(pending).await?
        && is_newer(entry, table_version, state.table_version)
    {
        return Ok(Pending::Adopt { table_version });
    }
    let same_tables = !pending.source_reads.is_empty()
        && (pending.source_reads.iter()).all(|(root, began)| {
            (sources.get(root)).is_some_and(|now| now.table_id == began.table_id)
        });
    Ok(if same_tables {
        Pending::TakeOver
    } else {
        Pending::Abandon
    })
}

/// What a full refresh with saved state has to record once it committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Finished {
    /// The query it ran.
    pub(super) query: String,
    /// The last epoch in its root.
    pub(super) epoch: u64,
    /// The version of the view's table it committed.
    pub(super) table_version: i64,
    /// What it read each source at, by table root.
    pub(super) source_reads: BTreeMap<String, SourceMark>,
    /// The table's [`MvState::row_sum`] after the commit; `None` when it was not summed.
    pub(super) row_sum: Option<String>,
}

impl MvState {
    /// Notes the root of a full refresh. To be stored before the refresh's first epoch opens. A pending root
    /// that is still there is given up; the view's saved state stays until the new one is finished.
    pub(super) fn begin_pending(&mut self, pending: PendingRoot, now_us: i64) {
        self.abandon_pending(now_us);
        self.pending_root = Some(pending);
    }

    /// Notes that a refresh at `reads` goes on with the pending root. To be stored before it runs. The versions noted
    /// before stay: an epoch left open still reads them, and which refresh left one is not known.
    pub(super) fn take_over_pending(&mut self, reads: BTreeMap<String, SourceMark>) {
        let Some(pending) = &mut self.pending_root else {
            return;
        };
        for (root, mark) in reads {
            if pending.source_reads.get(&root) != Some(&mark)
                && !pending.taken_over_at.contains(&mark)
            {
                pending.taken_over_at.push(mark);
            }
        }
    }

    /// Gives up the pending root. Its refresher may still run elsewhere, so its query id is remembered.
    pub(crate) fn abandon_pending(&mut self, now_us: i64) {
        if let Some(pending) = self.pending_root.take() {
            self.remember(pending.query_id, now_us);
        }
    }

    /// Makes the pending root the view's saved state, after its refresh committed, and returns it. The plan
    /// recorded is the one the root was built from. The caller records the data time.
    ///
    /// # Errors
    /// An internal error, changing nothing, when there is no pending root.
    pub(super) fn finish_pending(
        &mut self,
        finished: Finished,
        now_us: i64,
    ) -> Result<PendingRoot, KrishivError> {
        let pending = self
            .pending_root
            .take()
            .ok_or_else(|| internal("a full refresh finished without a pending root"))?;
        let root = RootRef {
            location: pending.location.clone(),
            query_id: pending.query_id.clone(),
            epoch: finished.epoch,
            source_rows: pending.source_rows.clone(),
        };
        if let Some(replaced) = self.root.replace(root) {
            self.remember(replaced.query_id, now_us);
        }
        self.plan_fp = Some(pending.def_fp.clone());
        self.refreshed_def = Some(finished.query);
        self.table_version = Some(finished.table_version);
        self.source_versions = finished
            .source_reads
            .iter()
            .map(|(root, at)| (root.clone(), format!("{}@{}", at.table_id, at.version)))
            .collect();
        self.source_reads = finished.source_reads;
        self.row_sum = finished.row_sum;
        Ok(pending)
    }

    /// [`Self::finish_pending`] for the root of a refresh that committed and did not get to record it. When it
    /// started is not known, so neither is the view's data time.
    ///
    /// # Errors
    /// As [`Self::finish_pending`].
    pub(super) fn adopt_pending(
        &mut self,
        finished: Finished,
        now_us: i64,
    ) -> Result<PendingRoot, KrishivError> {
        let pending = self.finish_pending(finished, now_us)?;
        self.data_time_us = None;
        self.source_commit_time_us = None;
        Ok(pending)
    }

    /// Forgets the roots abandoned longer ago than the view's table keeps their marks. Only for a refresh that
    /// has already looked for their commits in the table: a view idle for longer still recognises one.
    pub(super) fn forget_old_roots(&mut self, now_us: i64) {
        self.abandoned_roots
            .retain(|r| now_us.saturating_sub(r.abandoned_us) <= REMEMBER_US);
    }

    fn remember(&mut self, query_id: String, now_us: i64) {
        self.abandoned_roots.push(AbandonedRoot {
            query_id,
            abandoned_us: now_us,
        });
    }
}

#[cfg(test)]
mod tests;
