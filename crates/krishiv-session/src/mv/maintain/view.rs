// SPDX-License-Identifier: Apache-2.0
//! A view's refresh over its saved state: which checkpoint it runs on, and what the entry records of it.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_delta::commit::RetryLimits;
use krishiv_connectors_delta::mv::source::SourceChange;
use krishiv_connectors_delta::mv::{DeltaMvTable, MvWriter};
use krishiv_exec::mv_table::{
    DELTA_MV_SOURCE_VERSIONS, MvSink, MvTable as _, OwnCommit, SinkMark, TableVersion,
};
use krishiv_plan::ivm::reason::{IncrementalMode, RefreshReason, RefreshReasons};
use krishiv_stream::refresh::start::state_is_damaged;

use super::{
    Job, Maintained, Ran, Stopped, late_retraction, lost_source, new_root, recompute_after,
};
use crate::dataframe::Analysis;
use crate::delta::DeltaReads;
use crate::mv::choose::mode_of;
use crate::mv::data_time::{Before, now_us};
use crate::mv::pending::{Finished, Pending, resolve};
use crate::mv::refresh::{
    Inputs, RETENTION, Refreshed, SINK, ViewWritten, internal, quoted, source_marks,
};
use crate::mv::refresher::RefreshMode;
use crate::mv::store::{MvEntry, MvState, PendingRoot, SourceMark};
use crate::session::Session;

/// How often one refresh runs: once for its own versions, and before that for what another run left open.
const ROUNDS: usize = 3;

/// What a refresh knows of its view when it runs on saved state.
pub(in crate::mv) struct View<'a> {
    pub(in crate::mv) analysis: &'a Analysis,
    pub(in crate::mv) maintained: &'a Maintained,
    /// The row counts the joins of `maintained` were ordered by, by source root.
    pub(in crate::mv) source_rows: &'a BTreeMap<String, u64>,
    pub(in crate::mv) location: &'a str,
    /// The columns of the view's table.
    pub(in crate::mv) schema: SchemaRef,
    pub(in crate::mv) plan_fp: &'a str,
    pub(in crate::mv) before: &'a Before,
    /// `Inputs::sources`.
    pub(in crate::mv) sources: &'a [(String, Option<i64>)],
}

impl Session {
    /// Settles what a refresh that did not end left in `entry`: records its commit when it is in the table, and
    /// gives its root up when nothing may go on with it. A root that is still pending after this is to be used
    /// by the next full refresh.
    ///
    /// # Errors
    /// The table or the store cannot be read or written.
    pub(in crate::mv) async fn settle_pending(
        &self,
        entry: &mut MvEntry,
        revision: &mut u64,
        mode: RefreshMode,
        inputs: &Inputs,
        location: &str,
    ) -> Result<(), KrishivError> {
        if entry.state.pending_root.is_none() {
            return Ok(());
        }
        let mut commit: Option<OwnCommit> = None;
        // Kept until the table is read: dropping it cancels the reads.
        let env = self.query_env();
        let table = self.view_sink(&env.catalog.delta, location)?;
        let sources = match &inputs.source_versions {
            Some(versions) => source_marks(versions)?,
            None => BTreeMap::new(),
        };
        let found = resolve(&entry.state, &inputs.plan_fp, &sources, async |pending| {
            commit = newest(&table, &pending.query_id).await?;
            commit.as_ref().map(version_of).transpose()
        })
        .await?;
        match (found, commit) {
            (Pending::Adopt { table_version }, Some(commit)) => {
                let finished = Finished {
                    query: entry.definition.query.clone(),
                    epoch: commit.epoch,
                    table_version,
                    source_reads: reads_of(&commit),
                    row_sum: None,
                };
                // The commit can have landed after the refresh that made it was gone.
                self.view_written(&entry.name);
                entry.state.adopt_pending(finished, now_us())?;
                *revision = self.save(entry.clone(), *revision)?;
            }
            (Pending::Abandon, _) => entry.state.abandon_pending(now_us()),
            (Pending::TakeOver, _) if mode == RefreshMode::Full => {
                entry.state.abandon_pending(now_us());
            }
            _ => {}
        }
        Ok(())
    }

    /// Refreshes the view on its saved state, or with new state when there are `reasons` to recompute it, which
    /// gets those found here too.
    ///
    /// # Errors
    /// Those of the run, and the one of an `INCREMENTAL ALWAYS` view that would need a recompute.
    pub(in crate::mv) async fn refresh_maintained(
        &self,
        view: &View<'_>,
        mut entry: MvEntry,
        mut revision: u64,
        reasons: &mut RefreshReasons,
    ) -> Result<Refreshed, KrishivError> {
        let name = quoted(&entry.name);
        let mode = mode_of(&entry.definition);
        if reasons.is_empty() {
            let lost = match lost_source(&entry.state, view.maintained) {
                None => changed_source(&entry.state, view).await?,
                lost => lost,
            };
            *reasons = RefreshReasons::new(lost);
        }
        // A saved root has a checkpoint of the newest epoch the view's table took. A run without it would use the
        // numbers of old epochs again, and the view would keep its old rows.
        let mut gone = false;
        if reasons.is_empty()
            && let Some(root) = &entry.state.root
        {
            let table = self.view_sink(&view.analysis.env.catalog.delta, view.location)?;
            let applied = newest(&table, &root.query_id).await?;
            let epoch = applied.map_or(root.epoch, |commit| commit.epoch.max(root.epoch));
            gone = self.checkpoint_is_gone(&root.location, epoch).await?;
        }
        if gone && let Some(root) = &entry.state.root {
            tracing::warn!(target: "krishiv::mv", view = %name, folder = %root.location,
                "the saved state of a materialized view is gone");
            *reasons = RefreshReasons::new([RefreshReason::MissingOperatorState]);
        }
        if reasons.is_empty() {
            // Its result may come from another plan than the one now chosen; nothing may go on with it.
            entry.state.abandon_pending(now_us());
            let stopped = match self.rounds(view, &mut entry, &mut revision, false).await {
                Ok(done) => return Ok(done),
                Err(stopped) => stopped,
            };
            let config = self.state.conf.snapshot();
            let late = late_retraction(&config)?;
            let again = if stopped.cancelled {
                None
            } else if self.lost_its_state(&entry.state, &stopped.error).await {
                Some(RefreshReason::MissingOperatorState)
            } else {
                recompute_after(&stopped.error, late, &config)
            };
            let Some(reason) = again else {
                // The state holds the changes that failed, and every later refresh would meet them first, even
                // when the sources have been corrected since. A recompute meets the sources as they are. After a
                // failure that says nothing of the changes, the next refresh goes on from the state.
                if !stopped.cancelled
                    && mode == IncrementalMode::Auto
                    && !may_pass_by_itself(&stopped.error)
                {
                    entry.state.abandon_roots(now_us());
                    self.save_after_failure(entry, revision);
                }
                return Err(stopped.error);
            };
            tracing::warn!(target: "krishiv::mv", view = %name, error = %stopped.error,
                "the saved state of a materialized view cannot be used: it is recomputed");
            *reasons = RefreshReasons::new([reason]);
        }
        if let Some(e) = reasons.mode_error(&name, mode) {
            return Err(e);
        }
        revision = self
            .view_table(&mut entry, revision, view.location, &view.schema)
            .await?;
        let stopped = match self
            .recompute(view, &mut entry, &mut revision, reasons, false)
            .await
        {
            Ok(done) => return Ok(done),
            Err(stopped) => stopped,
        };
        // Read in parts, an expression above an aggregate or an outer join also runs on what those give for the
        // first parts alone, rows the query does not have. Whether it is one of them that failed shows when the
        // sources are read whole.
        let stopped = if !stopped.cancelled
            && self.snapshot_part().is_some()
            && may_be_of_a_row(&stopped.error)
        {
            tracing::info!(target: "krishiv::mv", view = %name, error = %stopped.error,
                "the recompute of a materialized view failed on a row: it reads its sources again, not in parts");
            entry.state.abandon_pending(now_us());
            match self
                .recompute(view, &mut entry, &mut revision, reasons, true)
                .await
            {
                Ok(done) => return Ok(done),
                Err(stopped) => stopped,
            }
        } else {
            stopped
        };
        // As above: the next refresh reads the sources anew.
        if !stopped.cancelled && entry.state.pending_root.is_some() {
            entry.state.abandon_pending(now_us());
            self.save_after_failure(entry, revision);
        }
        Err(stopped.error)
    }

    /// Recomputes the view into the pending root, or into a new one when there is none; `whole` reads each source
    /// in one step whatever its size.
    async fn recompute(
        &self,
        view: &View<'_>,
        entry: &mut MvEntry,
        revision: &mut u64,
        reasons: &RefreshReasons,
        whole: bool,
    ) -> Result<Refreshed, Stopped> {
        // `VACUUM` keeps the versions noted here until the run is recorded.
        if entry.state.pending_root.is_some() {
            entry.state.take_over_pending(view.maintained.reads());
        } else {
            let (location, query_id) = new_root(view.location)?;
            let pending = PendingRoot {
                location,
                query_id,
                def_fp: view.plan_fp.to_owned(),
                deployment_version: None,
                reasons: reasons.as_slice().iter().map(ToString::to_string).collect(),
                overwrite: true,
                source_rows: view.source_rows.clone(),
                source_reads: view.maintained.reads(),
                taken_over_at: Vec::new(),
            };
            entry.state.begin_pending(pending, now_us());
        }
        *revision = self.save(entry.clone(), *revision)?;
        self.rounds(view, entry, revision, whole).await
    }

    /// Whether a refresh failed with `error` because files of the saved state are gone. Damaged files are not:
    /// for them `krishiv.stream.recovery.onCorruptCheckpoint` decides ([`recompute_after`]).
    async fn lost_its_state(&self, state: &MvState, error: &KrishivError) -> bool {
        let Some(root) = &state.root else {
            return false;
        };
        if error.error_class() != ErrorClass::CannotLoadStateStoreUncategorized {
            return false;
        }
        self.state_is_gone(&root.location)
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(target: "krishiv::mv", error = %e,
                    "the saved state of a materialized view was not checked");
                false
            })
    }

    /// Runs on the pending root, or else on the saved state, until the versions of this refresh are read.
    async fn rounds(
        &self,
        view: &View<'_>,
        entry: &mut MvEntry,
        revision: &mut u64,
        whole: bool,
    ) -> Result<Refreshed, Stopped> {
        let mut rows = 0_u64;
        let mut rows_are_a_sum = false;
        for round in 0..ROUNDS {
            let ran = self.round(view, entry, revision, whole).await?;
            rows_are_a_sum |= round > 0 && ran.rows > 0;
            rows = rows.saturating_add(ran.rows);
            // Another process can have read a source further than this refresh saw it.
            if !ran.finished_open || lost_source(&entry.state, view.maintained).is_some() {
                break;
            }
        }
        let state = &entry.state;
        Ok(Refreshed::Committed {
            table_version: (state.table_version)
                .ok_or_else(|| internal("a refresh ended without a table version"))?,
            rows,
            rows_are_a_sum,
            source_versions: state.source_versions.clone(),
            data_time_us: state.data_time_us,
        })
    }

    /// One run on the checkpoint, recorded in the entry.
    async fn round(
        &self,
        view: &View<'_>,
        entry: &mut MvEntry,
        revision: &mut u64,
        whole: bool,
    ) -> Result<Ran, Stopped> {
        let state = &entry.state;
        let (root, query_id, checked) = match (&state.pending_root, &state.root) {
            (Some(pending), _) => (&pending.location, &pending.query_id, None),
            (None, Some(root)) => {
                let version = (state.table_version)
                    .and_then(|version| u64::try_from(version).ok())
                    .ok_or_else(|| internal("saved state without a table version"))?;
                (&root.location, &root.query_id, Some(version))
            }
            (None, None) => return Err(internal("a refresh without a checkpoint").into()),
        };
        let table_id = (entry.table_id.as_deref())
            .ok_or_else(|| internal("a refresh of a view without a table"))?;
        let table = Arc::new(self.view_sink(&view.analysis.env.catalog.delta, view.location)?);
        let job = Job {
            mv: quoted(&entry.name),
            name: &entry.name,
            root,
            query_id,
            schema: Arc::clone(&view.schema),
            table: Arc::clone(&table) as Arc<dyn MvSink>,
            table_id,
            checked,
            whole,
        };
        let ran = {
            let _written = ViewWritten::new(self, &entry.name);
            self.maintain(view.analysis, view.maintained, job).await?
        };
        let newest = newest(&table, query_id).await?;
        let committed = newest.as_ref().map(version_of).transpose()?;

        let query = entry.definition.query.clone();
        let state = &mut entry.state;
        // Before `refreshed_def` changes: it says whether the last refresh ran this definition.
        view.before.record(state, &query, view.sources);
        if state.pending_root.is_some() {
            let finished = Finished {
                query,
                epoch: ran
                    .epoch
                    .ok_or_else(|| internal("a full refresh ended without an epoch"))?,
                table_version: committed
                    .ok_or_else(|| internal("the full refresh did not commit"))?,
                source_reads: ran.reads.clone(),
                row_sum: None,
            };
            state.finish_pending(finished, now_us())?;
        } else {
            let version = state.table_version.max(committed);
            if version != state.table_version {
                state.table_version = version;
                state.row_sum = None;
            }
            if let Some(root) = &mut state.root {
                // A run that only finished what an earlier one committed has no epoch of its own.
                let epoch = ran.epoch.max(newest.map(|commit| commit.epoch));
                root.epoch = epoch.map_or(root.epoch, |epoch| epoch.max(root.epoch));
            }
            state.source_versions = texts(&ran.reads);
            state.source_tables.clone_from(&state.source_versions);
            state.source_reads.clone_from(&ran.reads);
        }
        if ran.finished_open {
            // When that refresh read its sources is not known.
            state.data_time_us = None;
            state.source_commit_time_us = None;
        }
        *revision = self.save(entry.clone(), *revision)?;
        Ok(ran)
    }

    /// The view's table, to write. `tables` must live as long as it is used: dropping them cancels its calls.
    fn view_sink(&self, tables: &DeltaReads, location: &str) -> Result<DeltaMvTable, KrishivError> {
        let source = crate::table_commands::delta_source(location);
        let writer = MvWriter::new(Arc::clone(&self.state.memory), RetryLimits::default())
            .with_retention(RETENTION);
        Ok(tables.mv_table(&source)?.with_writer(writer))
    }

    /// Saves what a failed refresh gave up. The refresh's own error is the one to report.
    fn save_after_failure(&self, entry: MvEntry, revision: u64) {
        if let Err(e) = self.save(entry, revision) {
            tracing::warn!(target: "krishiv::mv", error = %e,
                "a failed refresh of a materialized view did not record that its state is of no use");
        }
    }
}

/// Whether the values of the rows can have made an expression fail. Spark's SQLSTATEs do not say it: text that does not
/// match the format of `to_number` is a syntax error (42). So every error may be one but those that the machine, the
/// stores, other writers, limits on the run, a cancel or a fault of the engine give, by the class of the SQLSTATE.
/// Spark's older errors (`_LEGACY_ERROR_TEMP_3243`, the bounds of `sequence`) have no SQLSTATE and may be one too.
fn may_be_of_a_row(error: &KrishivError) -> bool {
    const NEVER: [&str; 13] = [
        "08", "2D", "40", "53", "55", "56", "57", "58", "82", "HV", "HY", "KD", "XX",
    ];
    (error.sql_state()).is_none_or(|state| !NEVER.iter().any(|class| state.starts_with(class)))
}

/// Whether the same refresh may succeed later, with the same changes and the same state: a store, a connection, a
/// quota or another writer stood in its way. Not when memory ran out, which can come from the changes, and not when
/// the view's table was written by another.
fn may_pass_by_itself(error: &KrishivError) -> bool {
    const CLASSES: [&str; 8] = ["08", "2D", "40", "530", "531", "533", "534", "57"];
    if state_is_damaged(error)
        || error.error_class() == ErrorClass::KrishivMvConcurrentExternalWrite
    {
        return false;
    }
    let of_a_store = |error: &KrishivError| {
        matches!(
            error.error_class(),
            ErrorClass::KrishivObjectStoreRequestFailed
                | ErrorClass::KrishivObjectStoreAccessDenied
                | ErrorClass::KrishivCatalogFailure
        )
    };
    of_a_store(error)
        || error.causes().any(of_a_store)
        || (error.sql_state())
            .is_some_and(|state| CLASSES.iter().any(|class| state.starts_with(class)))
}

/// Why the changes of the sources do not lead from what the saved state read to the versions of this refresh, if they do
/// not. The plan does not show it: a column dropped and added again has its old name and type, and other values.
///
/// Rows removed without change data are left to the run, which reads exactly the versions it needs.
async fn changed_source(
    state: &MvState,
    view: &View<'_>,
) -> Result<Option<RefreshReason>, KrishivError> {
    let catalog = &view.analysis.env.catalog;
    let mut tables = None;
    for (root, now) in view.maintained.reads() {
        let Some(read) = state.source_reads.get(&root).filter(|read| **read != now) else {
            continue;
        };
        let tables = match &tables {
            Some(tables) => tables,
            None => tables.insert(
                catalog
                    .delta_columns_read(&view.analysis.analyzed.plan)
                    .await?,
            ),
        };
        let Some(table) = tables.get(&root) else {
            return Err(internal(
                "a view's source is not a table that its query reads",
            ));
        };
        let read = (catalog.delta.mv_table(&table.source)?)
            .source_changes(
                read.version,
                Some(now.version),
                &read.table_id,
                table.columns.as_ref(),
            )
            .await?;
        match read.change {
            SourceChange::SchemaChanged => return Ok(Some(RefreshReason::SourceSchemaChanged)),
            SourceChange::TableReplaced | SourceChange::HistoryExpired => {
                return Ok(Some(RefreshReason::ExpiredSourceSnapshot));
            }
            SourceChange::Unchanged
            | SourceChange::Appended
            | SourceChange::Changed
            | SourceChange::NoUndo(_) => {}
        }
    }
    Ok(None)
}

async fn newest(table: &DeltaMvTable, query_id: &str) -> Result<Option<OwnCommit>, KrishivError> {
    let mark = SinkMark::new(query_id.to_owned(), SINK.to_owned())?;
    table.newest_own_commit(&mark).await
}

fn version_of(commit: &OwnCommit) -> Result<i64, KrishivError> {
    match commit.version {
        TableVersion::Delta { version } => i64::try_from(version)
            .map_err(|_| internal("the table version does not fit the catalog entry")),
        _ => Err(internal("a Delta commit reported another format's version")),
    }
}

/// `<table id>@<version>` by root, as the entry and the table's commits write what was read.
pub(super) fn texts(reads: &BTreeMap<String, SourceMark>) -> BTreeMap<String, String> {
    reads
        .iter()
        .map(|(root, at)| (root.clone(), format!("{}@{}", at.table_id, at.version)))
        .collect()
}

/// What a commit says it read; nothing when it does not say, and then the view is recomputed.
fn reads_of(commit: &OwnCommit) -> BTreeMap<String, SourceMark> {
    let mut tags = commit.tags.iter();
    tags.find(|(key, _)| key == DELTA_MV_SOURCE_VERSIONS)
        .and_then(|(_, json)| serde_json::from_str::<BTreeMap<String, String>>(json).ok())
        .and_then(|versions| source_marks(&versions).ok())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::{
        CannotLoadStateStoreUncategorized, DivideByZero, KrishivMvConcurrentExternalWrite,
        KrishivObjectStoreRequestFailed,
    };

    use super::*;

    #[test]
    fn a_failure_of_the_store_says_nothing_of_the_changes() {
        let store = || {
            KrishivError::from(KrishivObjectStoreRequestFailed {
                path: "s3://b/f".to_owned(),
                attempts: "3".to_owned(),
                reason: "503".to_owned(),
            })
        };
        let state = || KrishivError::from(CannotLoadStateStoreUncategorized {});
        assert!(may_pass_by_itself(&store()));
        assert!(may_pass_by_itself(&state().with_cause(store())));
        assert!(may_pass_by_itself(
            &internal("a task failed".to_owned()).with_cause(store())
        ));

        // So does a checkpoint folder that cannot be opened.
        let dir = tempfile::tempdir().unwrap();
        let folder = super::super::checkpoint_root(&dir.path().join("none")).unwrap_err();
        assert!(may_pass_by_itself(&folder), "{folder}");

        // The same changes and the same state would fail again.
        let other = KrishivMvConcurrentExternalWrite {
            mv_name: "v".to_owned(),
            change: "a write".to_owned(),
        };
        let row = DivideByZero {
            config: String::new(),
        };
        for error in [
            state(),
            other.into(),
            row.into(),
            internal("a bug".to_owned()),
        ] {
            assert!(!may_pass_by_itself(&error), "{error}");
        }
    }
}
