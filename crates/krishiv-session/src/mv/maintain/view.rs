// SPDX-License-Identifier: Apache-2.0
//! A view's refresh over its saved state: which checkpoint it runs on, and what the entry records of it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_delta::mv::source::SourceChange;
use krishiv_exec::mv_table::{DELTA_MV_SOURCE_VERSIONS, ICEBERG_MV_SOURCE_VERSIONS, OwnCommit};
use krishiv_plan::TableVersion;
use krishiv_plan::ivm::reason::{IncrementalMode, RefreshReason, RefreshReasons};

use super::{Job, Maintained, Ran, Stopped, lost_source, new_root, recompute_after};
use crate::dataframe::Analysis;
use crate::mv::choose::mode_of;
use crate::mv::data_time::{Before, now_us};
use crate::mv::home::{MvHome, is_newer, newest, recorded_version, table_version};
use crate::mv::pending::{Finished, Pending, resolve};
use crate::mv::refresh::{Inputs, Refreshed, internal, quoted, source_marks};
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
    pub(in crate::mv) home: &'a dyn MvHome,
    /// The columns of the view's table.
    pub(in crate::mv) schema: SchemaRef,
    pub(in crate::mv) plan_fp: &'a str,
    pub(in crate::mv) before: &'a Before,
    /// `Inputs::sources`.
    pub(in crate::mv) sources: &'a [(String, Option<i64>)],
}

/// Whether the table may have the commit that `error` stopped the refresh at.
fn outcome_unknown(error: &KrishivError) -> bool {
    matches!(
        error.error_class(),
        ErrorClass::KrishivIcebergCommitStateUnknown | ErrorClass::KrishivDeltaCommitStateUnknown
    )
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
        home: &dyn MvHome,
    ) -> Result<(), KrishivError> {
        if entry.state.pending_root.is_none() {
            return Ok(());
        }
        let mut commit: Option<OwnCommit> = None;
        let table = home.table()?;
        let sources = match &inputs.source_versions {
            Some(versions) => source_marks(versions)?,
            None => BTreeMap::new(),
        };
        let found = resolve(entry, &inputs.plan_fp, &sources, async |pending| {
            commit = newest(table.as_ref(), &pending.query_id).await?;
            (commit
                .as_ref()
                .map(|commit| recorded_version(&commit.version)))
            .transpose()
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
                entry.state.adopt_pending(finished, now_us())?;
                *revision = home.save(entry.clone(), *revision)?;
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
            let lost = match lost_source(&entry.state, view.maintained).await? {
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
            let applied = newest(view.home.table()?.as_ref(), &root.query_id).await?;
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
            let stopped = match self.rounds(view, &mut entry, &mut revision).await {
                Ok(done) => return Ok(done),
                Err(stopped) => stopped,
            };
            // The next refresh finds out whether the table has the commit, and needs the state for it.
            let unknown = outcome_unknown(&stopped.error);
            let again = if stopped.cancelled || unknown {
                None
            } else if self.lost_its_state(&entry.state, &stopped.error).await {
                Some(RefreshReason::MissingOperatorState)
            } else {
                recompute_after(&stopped.error)
            };
            let Some(reason) = again else {
                // The state holds the changes that failed, and every later refresh would meet them first, even
                // when the sources have been corrected since. A recompute meets the sources as they are.
                if !stopped.cancelled && !unknown && mode == IncrementalMode::Auto {
                    entry.state.abandon_roots(now_us());
                    save_after_failure(view.home, entry, revision);
                }
                return Err(stopped.error);
            };
            tracing::info!(target: "krishiv::mv", view = %name, error = %stopped.error,
                "the saved state of a materialized view cannot be used: it is recomputed");
            *reasons = RefreshReasons::new([reason]);
        }
        if let Some(e) = reasons.mode_error(&name, mode) {
            return Err(e);
        }
        revision = (view.home)
            .writable(&mut entry, revision, &view.schema)
            .await?;
        // An epoch it prepared may be finished only when the changes since then can follow it.
        if let Some(pending) = &entry.state.pending_root
            && !view.maintained.goes_on_from_root(pending).await?
        {
            entry.state.abandon_pending(now_us());
        }
        // `VACUUM` keeps the versions noted here until the run is recorded.
        if entry.state.pending_root.is_some() {
            entry.state.take_over_pending(view.maintained.reads());
        } else {
            let (location, query_id) = new_root(view.home)?;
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
        revision = view.home.save(entry.clone(), revision)?;
        match self.rounds(view, &mut entry, &mut revision).await {
            Ok(done) => Ok(done),
            Err(stopped) => {
                // As above: the next refresh reads the sources anew, unless it has a commit to look for.
                if !stopped.cancelled
                    && !outcome_unknown(&stopped.error)
                    && entry.state.pending_root.is_some()
                {
                    entry.state.abandon_pending(now_us());
                    save_after_failure(view.home, entry, revision);
                }
                Err(stopped.error)
            }
        }
    }

    /// Whether a refresh failed with `error` because files of the saved state are gone. Damaged files are not: the
    /// refresh then reports its error.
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
    ) -> Result<Refreshed, Stopped> {
        let mut rows = 0_u64;
        for _ in 0..ROUNDS {
            let ran = self.round(view, entry, revision).await?;
            rows = rows.saturating_add(ran.rows);
            // Another process can have read a source further than this refresh saw it.
            if !ran.finished_open || lost_source(&entry.state, view.maintained).await?.is_some() {
                break;
            }
        }
        let state = &entry.state;
        Ok(Refreshed::Committed {
            table_version: (state.table_version)
                .ok_or_else(|| internal("a refresh ended without a table version"))?,
            rows,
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
    ) -> Result<Ran, Stopped> {
        let state = &entry.state;
        let (root, query_id, checked) = match (&state.pending_root, &state.root) {
            (Some(pending), _) => (&pending.location, &pending.query_id, None),
            (None, Some(root)) => {
                let version = (state.table_version)
                    .ok_or_else(|| internal("saved state without a table version"))?;
                (
                    &root.location,
                    &root.query_id,
                    Some(table_version(entry, version)?),
                )
            }
            (None, None) => return Err(internal("a refresh without a checkpoint").into()),
        };
        let table_id = (entry.table_id.as_deref())
            .ok_or_else(|| internal("a refresh of a view without a table"))?;
        let table = view.home.table()?;
        let job = Job {
            mv: quoted(&entry.name),
            root,
            query_id,
            schema: Arc::clone(&view.schema),
            table: Arc::clone(&table),
            table_id,
            checked,
        };
        let ran = self.maintain(view.analysis, view.maintained, job).await;
        // Right after the commit: the table changed even when a later step fails, and a run that failed may have
        // committed before.
        view.home.changed();
        let ran = ran?;
        // The commit's own answer: another writer may have taken the table back to an older version since, and the
        // state holds the changes all the same. Only a later commit of this query, by another process, is newer.
        let found = newest(table.as_ref(), query_id).await?;
        let committed = match (&ran.committed, &found) {
            (Some(_), Some(found)) if Some(found.epoch) > ran.epoch => Some(&found.version),
            (Some(made), _) => Some(made),
            (None, found) => found.as_ref().map(|commit| &commit.version),
        };
        let committed = committed.map(recorded_version).transpose()?;
        let newer = committed.filter(|found| is_newer(entry, *found, entry.state.table_version));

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
            if newer.is_some() {
                state.table_version = newer;
                state.row_sum = None;
            }
            if let (Some(root), Some(epoch)) = (&mut state.root, ran.epoch) {
                root.epoch = epoch;
            }
            state.source_versions = texts(&ran.reads);
            state.source_reads.clone_from(&ran.reads);
        }
        if ran.finished_open {
            // When that refresh read its sources is not known.
            state.data_time_us = None;
            state.source_commit_time_us = None;
        }
        *revision = view.home.save(entry.clone(), *revision)?;
        Ok(ran)
    }
}

/// Saves what a failed refresh gave up. The refresh's own error is the one to report.
fn save_after_failure(home: &dyn MvHome, entry: MvEntry, revision: u64) {
    if let Err(e) = home.save(entry, revision) {
        tracing::warn!(target: "krishiv::mv", error = %e,
            "a failed refresh of a materialized view did not record that its state is of no use");
    }
}

/// Why the changes of the sources do not lead from what the saved state read to the versions of this refresh, if they do
/// not. The plan does not show it: a column dropped and added again has its old name and type, and other values.
///
/// Each log is read up to the version this refresh pinned. What came after it is for the next refresh.
async fn changed_source(
    state: &MvState,
    view: &View<'_>,
) -> Result<Option<RefreshReason>, KrishivError> {
    let catalog = &view.analysis.env.catalog;
    let mut tables = None;
    let mut asked = BTreeSet::new();
    for source in &view.maintained.sources {
        let Some(read) = state.source_reads.get(&source.root) else {
            continue;
        };
        let from = i64::try_from(read.version)
            .map_err(|_| internal("the version of a source does not fit its table"))?;
        if from == source.version && read.table_id == source.table_id {
            continue;
        }
        let tables = match &tables {
            Some(tables) => tables,
            None => tables.insert(
                catalog
                    .delta_columns_read(&view.analysis.analyzed.plan)
                    .await?,
            ),
        };
        let Some(table) = tables.get(&source.root) else {
            // No Delta table: its change source knows the columns of every version.
            if !source.changes.same_columns(TableVersion(from)).await? {
                return Ok(Some(RefreshReason::SourceSchemaChanged));
            }
            continue;
        };
        // A table read twice is asked once, for the columns of both.
        if !asked.insert(source.root.as_str()) {
            continue;
        }
        let to = u64::try_from(source.version).map_err(|_| internal("a negative table version"))?;
        let read = (catalog.delta.mv_table(&table.source)?)
            .source_changes(
                read.version,
                Some(to),
                &read.table_id,
                table.columns.as_ref(),
            )
            .await?;
        match read.change {
            SourceChange::SchemaChanged => return Ok(Some(RefreshReason::SourceSchemaChanged)),
            SourceChange::TableReplaced | SourceChange::HistoryExpired => {
                return Ok(Some(RefreshReason::ExpiredSourceSnapshot));
            }
            SourceChange::NoUndo(_) => {
                return Ok(Some(RefreshReason::SourceChangesUnavailable));
            }
            SourceChange::Unchanged | SourceChange::Appended | SourceChange::Changed => {}
        }
    }
    Ok(None)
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
    tags.find(|(key, _)| key == DELTA_MV_SOURCE_VERSIONS || key == ICEBERG_MV_SOURCE_VERSIONS)
        .and_then(|(_, json)| serde_json::from_str::<BTreeMap<String, String>>(json).ok())
        .and_then(|versions| source_marks(&versions).ok())
        .unwrap_or_default()
}
