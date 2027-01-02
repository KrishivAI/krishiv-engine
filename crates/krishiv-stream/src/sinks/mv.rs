// SPDX-License-Identifier: Apache-2.0
//! The sink of a materialized view's refresh (design `0.4-ivm-refresh-core-interface.md` §5,
//! `0.4-M3-lake-mvs.md` §3.2): [`MvStreamSink`], an exactly-once [`StreamSink`] over the lake
//! table of a view ([`MvSink`](krishiv_exec::mv_table::MvSink)).
//!
//! A task's writer stages its weighted rows as Arrow IPC files under the checkpoint root
//! (`sinks/<sink id>/staged/`); the prepared transaction lists them inline. The commit of a group
//! reads them back, adds up the weights of equal rows, shows the result to the [`CommitCheck`] and
//! makes one table commit: an overwrite or an incremental MERGE ([`MvWrite`]). A refresh that must
//! not touch the table yet closes no commit group: its transactions stay in the manifest, and the
//! next group holds them.
//!
//! A table that is not as the view left it is an error, never an outcome: an outcome would let the
//! coordinator write the group's marker. [`MvStreamSink::take_report`] tells the refresher which.
//!
//! The rows of one group are held in memory at the commit, on [`MvSinkSpec::memory`]; a change
//! that does not fit fails with `UNABLE_TO_ACQUIRE_MEMORY` and commits nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::FutureExt;
use futures::future::BoxFuture;
use krishiv_common::error::{
    KrishivError, KrishivMvConcurrentExternalWrite, KrishivMvTableHistoryExpired,
    KrishivMvTableMetadataUnsupported,
};
use krishiv_exec::Result;
use krishiv_exec::mv_table::{
    DeltaCounts, FullRefreshAction, MvCommit, MvDelta, MvTarget, SinkCommit, SinkLineage, SinkMark,
    TableCheck, TableVersion, commit_delta, commit_overwrite, mark_check,
};
use krishiv_memory::{ConsumerHandle, Reservation};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{QueryId, SinkId};

use crate::checkpoint_root::CheckpointRoot;
use crate::context::StreamTaskContext;
use crate::sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter,
};

mod consolidate;
mod staged;

use self::staged::{StagedName, StagedTxn, Writer};

/// How a refresh's commit changes the view's table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MvWrite {
    /// The staged rows are the whole view: they replace the table's (design M3 §2.5).
    Overwrite,
    /// The staged rows are the change since `checked`: an incremental MERGE, refused when another
    /// writer changed the table after that version.
    Delta {
        /// The table version the view's last refresh made.
        checked: TableVersion,
    },
}

/// A look at the rows of a commit before the table changes: the expectations of a pipeline, or a
/// limit on what one refresh may change.
pub trait CommitCheck: Send + Sync + fmt::Debug {
    /// `rows` are the group's rows as they will be written: under [`MvWrite::Overwrite`] the whole
    /// view, under [`MvWrite::Delta`] the change, a negative weight taking rows away. Not called
    /// for a group the table already holds.
    ///
    /// # Errors
    /// An error fails the refresh, and nothing is committed.
    fn check<'a>(&'a self, rows: &'a [Batch]) -> BoxFuture<'a, Result<()>>;
}

/// What an [`MvStreamSink`] writes, and where.
#[derive(Debug)]
pub struct MvSinkSpec {
    /// The view, quoted, as error messages name it.
    pub mv: String,
    /// The sink's id in its query.
    pub sink_id: SinkId,
    /// The view's output key, as column positions; `None` for a view that may hold equal rows.
    pub key: Option<Vec<usize>>,
    /// The view's columns, as its table stores them.
    pub schema: SchemaRef,
    /// The view's table.
    pub target: MvTarget,
    /// The checkpoint root of the view's query, for the staged rows.
    pub root: CheckpointRoot,
    /// What the commit does.
    pub write: MvWrite,
    /// The version of each source the refresh reads up to, recorded in the commit.
    pub source_versions: BTreeMap<String, String>,
    /// The committing run and those it took over from; `None` records and checks no writer.
    pub lineage: Option<SinkLineage>,
    /// How often a MERGE is tried after lost races; `None` for the default.
    pub max_attempts: Option<u64>,
    /// Called before the table changes.
    pub check: Option<Arc<dyn CommitCheck>>,
    /// Pays for the rows of a group while it commits.
    pub memory: Arc<ConsumerHandle>,
}

/// What the last commit of an [`MvStreamSink`] did, for the refresh history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MvCommitReport {
    /// The table's answer; [`SinkCommit::NotClean`] when the commit failed for it.
    pub commit: SinkCommit,
    /// The rows a MERGE changed; `None` for an overwrite and for a group already in the table.
    pub counts: Option<DeltaCounts>,
    /// The rows an overwrite wrote, or a MERGE took away and added together.
    pub rows: u64,
}

/// The exactly-once sink of a materialized view's refresh. See the [module docs](self).
#[derive(Debug)]
pub struct MvStreamSink {
    spec: MvSinkSpec,
    report: Mutex<Option<MvCommitReport>>,
}

impl MvStreamSink {
    /// The sink `spec` describes.
    #[must_use]
    pub fn new(spec: MvSinkSpec) -> Self {
        Self {
            spec,
            report: Mutex::new(None),
        }
    }

    /// What the last commit did, once; `None` when none reached the table.
    pub fn take_report(&self) -> Option<MvCommitReport> {
        self.lock_report().take()
    }

    fn lock_report(&self) -> std::sync::MutexGuard<'_, Option<MvCommitReport>> {
        self.report.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn mv_commit(&self, key: &StreamCommit) -> Result<MvCommit> {
        let mark = SinkMark::new(key.query_id.to_string(), key.sink_id.as_str())?;
        let mut commit = MvCommit::new(mark, key.c.0, self.spec.source_versions.clone());
        if let Some(lineage) = &self.spec.lineage {
            commit = commit.with_writer(lineage.clone());
        }
        if let Some(attempts) = self.spec.max_attempts {
            commit = commit.with_max_attempts(attempts);
        }
        Ok(commit)
    }

    async fn commit_group(
        &self,
        key: StreamCommit,
        mut txns: Vec<PreparedTxn>,
    ) -> Result<StreamCommitOutcome> {
        // A report left from another group would be taken for this one's.
        self.lock_report().take();
        let MvTarget { table_id, sink } = &self.spec.target;
        let commit = self.mv_commit(&key)?;
        // Before the files are read: a replay may find them gone.
        let own = sink.newest_own_commit(commit.mark()).await?;
        let in_this_table = mark_check(own.as_ref(), table_id, 0).is_some();
        if in_this_table
            && let (Some(lineage), Some(stored)) = (
                commit.writer(),
                own.as_ref().and_then(|o| o.writer.as_ref()),
            )
        {
            lineage.admit(commit.mark(), table_id, stored)?;
        }
        if let Some(done) = mark_check(own.as_ref(), table_id, commit.epoch()) {
            return self.finish(done, None, 0);
        }
        if matches!(self.spec.write, MvWrite::Delta { .. }) {
            // A group of several epochs whose first ones the table already holds.
            txns.retain(|t| mark_check(own.as_ref(), table_id, t.epoch.0).is_none());
        }
        let mut held = self.spec.memory.reservation();
        let rows = self.staged_rows(&txns, &mut held).await?;
        if let Some(check) = &self.spec.check {
            check.check(&rows).await?;
        }
        match &self.spec.write {
            MvWrite::Overwrite => {
                // As a bag: the weights become copies, and a row taken away more often than added
                // shows as a retraction.
                let all = MvDelta::with_reservation(&self.spec.mv, None, rows, &mut held)?;
                let taken = count(all.retractions());
                if taken > 0 {
                    return Err(
                        all.mismatch(taken, "a full recompute took away rows it did not add")
                    );
                }
                let written = count(all.inserts());
                let (schema, inserts) = (Arc::clone(&self.spec.schema), all.inserts().to_vec());
                let done =
                    commit_overwrite(sink.as_ref(), &commit, table_id, schema, inserts).await?;
                self.finish(done, None, written)
            }
            MvWrite::Delta { checked } => {
                let key = self.spec.key.clone();
                let delta = MvDelta::with_reservation(&self.spec.mv, key, rows, &mut held)?;
                let changed = count(delta.retractions()).saturating_add(count(delta.inserts()));
                let counts = delta.counts();
                let done =
                    commit_delta(sink.as_ref(), &commit, checked.clone(), table_id, &delta).await?;
                self.finish(done, Some(counts), changed)
            }
        }
    }

    /// The group's rows, one row per distinct value when any was taken away.
    async fn staged_rows(
        &self,
        txns: &[PreparedTxn],
        held: &mut Reservation,
    ) -> Result<Vec<Batch>> {
        let mut rows = Vec::new();
        for txn in txns {
            for file in StagedTxn::of(txn)?.files {
                rows.extend(
                    staged::read(
                        &self.spec.root,
                        &self.spec.mv,
                        txn,
                        &file,
                        &self.spec.schema,
                        held,
                    )
                    .await?,
                );
            }
        }
        // Rows only added need no matching: the table keeps equal rows apart, and a keyed MERGE
        // refuses a second insert of a key by itself.
        let taken_away = rows.iter().any(|b| match b.weights() {
            Weights::Const(w) => *w <= 0,
            Weights::Column(c) => c.values().iter().any(|w| *w <= 0),
        });
        if taken_away {
            rows = consolidate::consolidate(rows, held).await?;
        }
        Ok(rows)
    }

    /// Keeps the report, then turns the table's answer into the coordinator's.
    fn finish(
        &self,
        commit: SinkCommit,
        counts: Option<DeltaCounts>,
        rows: u64,
    ) -> Result<StreamCommitOutcome> {
        let wrote = matches!(commit, SinkCommit::Committed { .. });
        *self.lock_report() = Some(MvCommitReport {
            commit: commit.clone(),
            counts: counts.filter(|_| wrote),
            rows: if wrote { rows } else { 0 },
        });
        match commit {
            SinkCommit::Committed { .. } => Ok(StreamCommitOutcome::Committed),
            SinkCommit::NoOp { .. } => Ok(StreamCommitOutcome::NoOp),
            SinkCommit::SkippedEmpty => Ok(StreamCommitOutcome::SkippedEmpty),
            SinkCommit::NotClean(found) => Err(self.not_clean(&found)),
            other => Err(internal(format!(
                "the commit of {} ended in a way this build does not know: {other:?}",
                self.spec.mv
            ))),
        }
    }

    fn not_clean(&self, found: &TableCheck) -> KrishivError {
        let mv_name = self.spec.mv.clone();
        let by = |what: String| match found.writer() {
            Some(writer) => format!("{what}, by {writer}"),
            None => what,
        };
        let change = match found {
            TableCheck::HistoryExpired { .. } => {
                return KrishivMvTableHistoryExpired { mv_name }.into();
            }
            // Another refresh would meet the same refusal: say what to undo.
            TableCheck::MetadataChanged { change, .. }
                if self.spec.write == MvWrite::Overwrite
                    || change.full_refresh_action() == FullRefreshAction::Refuse =>
            {
                return KrishivMvTableMetadataUnsupported {
                    mv_name,
                    change: change.to_string(),
                }
                .into();
            }
            TableCheck::MetadataChanged { change, .. } => by(change.to_string()),
            _ => by("its rows changed".to_owned()),
        };
        KrishivMvConcurrentExternalWrite { mv_name, change }.into()
    }

    /// Deletes the staged files that no manifest names and no live writer of this root owns.
    async fn clean(&self, sink_id: &SinkId, cleanup: StagedCleanup<'_>) -> Result<LeftStaged> {
        let mut keep = BTreeSet::new();
        for txn in cleanup.keep {
            keep.extend(StagedTxn::of(txn)?.files.into_iter().map(|f| f.name));
        }
        let mut left = LeftStaged::default();
        let dir = staged::dir(sink_id);
        for name in self.spec.root.list(&dir).await? {
            // A name of another form is not this sink's to judge.
            let Some(parsed) = StagedName::parse(&name) else {
                continue;
            };
            if keep.contains(&name) {
                continue;
            }
            if !cleanup.writers.iter().any(|w| w.hex() == parsed.writer) {
                left.files = left.files.saturating_add(1);
                left.bytes = left.bytes.saturating_add(parsed.bytes);
                continue;
            }
            // The name does not say the epoch (see `staged`), so all of a generation the floor
            // covers stays.
            let under_floor = cleanup.floor.is_some_and(|(g, _)| parsed.generation <= g);
            if parsed.generation < cleanup.generation && !under_floor {
                self.spec.root.delete(&format!("{dir}/{name}")).await?;
            }
        }
        Ok(left)
    }
}

impl StreamSink for MvStreamSink {
    fn delivery(&self) -> Delivery {
        Delivery::ExactlyOnce
    }

    fn enforces_writer_token(&self) -> bool {
        self.spec.lineage.is_some()
    }

    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        Ok(Box::new(Writer::new(
            ctx,
            self.spec.root.clone(),
            self.spec.sink_id.clone(),
            Arc::clone(&self.spec.schema),
        )))
    }

    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        self.commit_group(key, txns).boxed()
    }

    fn recover<'a>(
        &'a self,
        _query_id: QueryId,
        sink_id: &'a SinkId,
        cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged>> {
        self.clean(sink_id, cleanup).boxed()
    }

    fn abort<'a>(
        &'a self,
        _query_id: QueryId,
        sink_id: &'a SinkId,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>> {
        async move {
            for txn in &txns {
                for file in StagedTxn::of(txn)?.files {
                    let path = format!("{}/{}", staged::dir(sink_id), file.name);
                    self.spec.root.delete(&path).await?;
                }
            }
            Ok(())
        }
        .boxed()
    }
}

fn count(batches: &[RecordBatch]) -> u64 {
    batches
        .iter()
        .map(|b| u64::try_from(b.num_rows()).unwrap_or(u64::MAX))
        .fold(0, u64::saturating_add)
}

fn internal(message: String) -> KrishivError {
    krishiv_common::error::InternalError { message }.into()
}

#[cfg(test)]
mod tests;
