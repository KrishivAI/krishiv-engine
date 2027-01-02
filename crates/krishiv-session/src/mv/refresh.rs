// SPDX-License-Identifier: Apache-2.0
//! Refreshes of materialized views over Delta tables (design `0.4-M3-lake-mvs` §4).
//!
//! A refresh that commits is a full recompute: the view's query runs as its owner and its rows
//! overwrite the view's table through the sink's commit protocol, under the view's mark. A plain
//! `REFRESH` is skipped when the query, its sources' versions and the view's table are all as the
//! last commit left them (design §8). Not yet built: incremental maintenance, and the marker
//! commit that keeps an idle view's mark past the table's retention.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use futures::StreamExt as _;
use krishiv_common::error::{InternalError, KrishivError, TableOrViewAlreadyExists};
use krishiv_connectors_delta::commit::RetryLimits;
use krishiv_connectors_delta::mv::{DeltaMvTable, MvWriter};
use krishiv_exec::mv_table::{
    MvCommit, MvTable, SinkCommit, SinkMark, TableCheck, TableVersion, commit_overwrite,
};
use krishiv_memory::MemoryPool;
use krishiv_plan::analyzer::Privilege;
#[cfg(feature = "streaming-state")]
use krishiv_plan::ivm::reason::IncrementalMode;
use krishiv_plan::ivm::reason::{RefreshReason, RefreshReasons};
use krishiv_plan::{FINGERPRINT_VERSION, plan_fingerprint};
use krishiv_sql::StatementClass;
use krishiv_sql::ast::Statement;

use crate::dataframe::{Analysis, DataFrame};
use crate::mv::choose::{Choice, Found, choose, mode_of};
use crate::mv::data_time::{Before, now_us};
use crate::mv::refresher::{MvRefresher, RefreshMode, RefreshRequest};
use crate::mv::store::{
    ENTRY_FORMAT_VERSION, MvDefinition, MvEntry, MvFormat, MvName, MvOwner, MvState, MvStorage,
    PlanError, RefreshCost, RefreshTrigger, SourceMark, StoredMv,
};
use crate::result_cache::survey;
use crate::rows_reservation::RowsReservation;
use crate::session::Session;
use crate::store::CatalogStore as _;

/// How many refresh records a view keeps.
pub(super) const HISTORY_KEEP: usize = 100;

/// The table properties of a materialized view's Delta table (design §2.1).
const TABLE_PROPERTIES: [(&str, &str); 4] = [
    ("delta.enableDeletionVectors", "true"),
    ("delta.enableChangeDataFeed", "false"),
    ("delta.appendOnly", "false"),
    ("delta.setTransactionRetentionDuration", RETENTION),
];

/// How long the table keeps the sink's mark (design §2.4).
// `pending::REMEMBER_US` is the same time.
pub(super) const RETENTION: &str = "interval 14 days";

/// The sink's part of the mark of a view's commits: a refresh has one sink.
pub(super) const SINK: &str = "0";

/// How one successful refresh ended.
pub(super) enum Refreshed {
    Committed {
        table_version: i64,
        rows: u64,
        /// See [`RefreshRecord::rows_are_a_sum`](super::store::RefreshRecord::rows_are_a_sum).
        rows_are_a_sum: bool,
        source_versions: BTreeMap<String, String>,
        /// The view's data time, `None` when unknown.
        data_time_us: Option<i64>,
    },
    /// Nothing had changed: nothing was written.
    Skipped {
        source_versions: BTreeMap<String, String>,
        data_time_us: Option<i64>,
    },
}

/// What a refresh reads, taken before its query runs, so a source that changes during the run is
/// seen by the next refresh.
pub(super) struct Inputs {
    pub(super) plan_fp: String,
    /// `None` when the query's result can change while these do not: it is never skipped.
    pub(super) source_versions: Option<BTreeMap<String, String>>,
    /// The root of every Delta table read at its latest version, and when that was committed.
    sources: Vec<(String, Option<i64>)>,
    /// Every Delta table read, recorded as the view's lineage.
    source_tables: BTreeMap<String, String>,
}

pub(super) fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

pub(super) fn unsupported(feature: impl Into<String>) -> KrishivError {
    krishiv_common::error::KrishivUnsupportedFeature {
        feature: feature.into(),
    }
    .into()
}

/// The class and text of `e` for the view's history, which users read: the client form, with the
/// parameters of an operator-only class redacted. The full error goes to the log.
pub(super) fn recorded_error(name: &MvName, what: &str, e: &KrishivError) -> (String, String) {
    let client = e.for_client();
    let text = PlanError::of_client(&client);
    tracing::warn!(
        target: "krishiv::mv",
        view = %quoted(name),
        error_id = %client.error_id(),
        error = %e,
        "the {what} of a materialized view failed"
    );
    (text.class, text.message)
}

impl Session {
    /// The record of a new view `parts` over `definition`, with its table at the local directory
    /// `location`, after every check of the caller's rights. Nothing is written.
    ///
    /// # Errors
    /// A denial of `CREATE` on `location`, and a caller that acts for somebody else.
    pub(super) async fn new_view_entry(
        &self,
        parts: &[String],
        definition: MvDefinition,
        location: &Path,
    ) -> Result<MvEntry, KrishivError> {
        let principal = &self.state.principal;
        if principal.delegated_by.is_some() {
            return Err(unsupported("a materialized view owned through delegation"));
        }
        let checked = self
            .authorize_path(location, &[Privilege::Create], StatementClass::Ddl)
            .await?;
        Ok(MvEntry {
            entry_format_version: ENTRY_FORMAT_VERSION,
            id: crate::session::job_uuid(),
            name: self.mv_name(parts),
            owner: MvOwner::new(
                principal.name.clone(),
                principal.tenant.clone(),
                principal.kind,
            ),
            definition,
            storage: MvStorage::Lake {
                format: MvFormat::Delta,
                // The path the check resolved, so a later refresh writes where it was allowed.
                location: self.qualify_path(&checked.path.display().to_string())?,
                table_ident: None,
            },
            table_id: None,
            state: MvState::default(),
        })
    }

    /// Records `entry`.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_ALREADY_EXISTS` for a taken name.
    pub(super) fn record_view(&self, entry: MvEntry) -> Result<(), KrishivError> {
        let relation_name = quoted(&entry.name);
        match self.runtime().mvs.store.create(entry)? {
            Some(_) => Ok(()),
            None => Err(TableOrViewAlreadyExists { relation_name }.into()),
        }
    }

    /// The first refresh of the recorded view `name`. The view stays recorded when it fails, and
    /// `REFRESH MATERIALIZED VIEW` retries it.
    ///
    /// # Errors
    /// The refresh's errors.
    pub(super) async fn first_refresh(&self, name: &MvName) -> Result<(), KrishivError> {
        let request = RefreshRequest::new(RefreshTrigger::Create, RefreshMode::Auto);
        MvRefresher::new(self.clone())
            .refresh(name, request)
            .await?;
        Ok(())
    }

    /// A view with its table at any `location`, as no statement creates one.
    #[cfg(test)]
    pub(crate) async fn create_materialized_view(
        &self,
        parts: &[String],
        definition: MvDefinition,
        location: &Path,
    ) -> Result<(), KrishivError> {
        let entry = self.new_view_entry(parts, definition, location).await?;
        let name = entry.name.clone();
        self.record_view(entry)?;
        self.first_refresh(&name).await
    }

    /// `REFRESH MATERIALIZED VIEW`: `false`, doing nothing, when the principal owns no view of
    /// this name. Another principal's view reads as missing: the name is no existence oracle.
    ///
    /// # Errors
    /// The refresh's errors.
    pub(crate) async fn refresh_materialized_view(
        &self,
        parts: &[String],
        full: bool,
    ) -> Result<bool, KrishivError> {
        let name = self.mv_name(parts);
        let stored = self.runtime().mvs.store.get(&name)?;
        if !stored.is_some_and(|s| self.owns(&s.entry)) {
            return Ok(false);
        }
        let mode = if full {
            RefreshMode::Full
        } else {
            RefreshMode::Auto
        };
        let request = RefreshRequest::new(RefreshTrigger::Manual, mode);
        MvRefresher::new(self.clone())
            .refresh(&name, request)
            .await?;
        Ok(true)
    }

    /// Whether the principal, acting for itself, is the view's owner.
    pub(super) fn owns(&self, entry: &MvEntry) -> bool {
        let principal = &self.state.principal;
        principal.delegated_by.is_none()
            && entry.owner
                == MvOwner::new(
                    principal.name.clone(),
                    principal.tenant.clone(),
                    principal.kind,
                )
    }

    /// The full name of the view `parts` names, folded unless the session is case sensitive.
    pub(super) fn mv_name(&self, parts: &[String]) -> MvName {
        let case_sensitive = self.parser_options().case_sensitive;
        let fold = |p: &String| {
            if case_sensitive {
                p.clone()
            } else {
                p.to_lowercase()
            }
        };
        let mut position = self.state.catalog.current_position();
        match parts.len() {
            1 => {}
            2 => position.truncate(1),
            _ => position.clear(),
        }
        position.extend(parts.iter().cloned());
        position.iter().map(fold).collect()
    }

    /// Refreshes the view when there is something to do: recomputes it and overwrites its table, creating the
    /// table the first time. `reasons` gets those of a full refresh once they are known, so a refresh that
    /// fails after that is recorded with them, and `cost` what the cost rule found when it was asked.
    pub(super) async fn refresh_once(
        &self,
        stored: StoredMv,
        mode: RefreshMode,
        reasons: &mut RefreshReasons,
        plan_error: &mut Option<PlanError>,
        cost: &mut Option<RefreshCost>,
    ) -> Result<Refreshed, KrishivError> {
        #[cfg(not(feature = "streaming-state"))]
        let _ = cost;
        let StoredMv {
            mut entry,
            mut revision,
        } = stored;
        let location = self.check_refresh(&entry).await?;
        // Before the query resolves any source, so the data time is never newer than the rows.
        let before = Before::new(now_us(), &self.runtime().mvs.store.list()?);
        let (df, analysis) = self
            .mv_query(&entry.definition.query, Some(&quoted(&entry.name)))
            .await?;
        let inputs = inputs_of(&analysis).await?;
        #[cfg(feature = "streaming-state")]
        self.settle_pending(&mut entry, &mut revision, mode, &inputs, &location)
            .await?;
        let sink = sink_state(&entry, &analysis.env.catalog.delta, &location).await?;
        // Without a recorded version the table was not looked at.
        if entry.state.table_version.is_some() {
            #[cfg(feature = "streaming-state")]
            crate::mv::maintain::delete_old_roots(&location, &entry.state, now_us());
            entry.state.forget_old_roots(now_us());
        }
        let found = Found {
            entry: &entry,
            mode,
            plan_fp: &inputs.plan_fp,
            sources_unchanged: unchanged(&entry, &inputs).is_some(),
            sink,
        };
        #[cfg(feature = "streaming-state")]
        let mut delta = None;
        let choice = choose(&found, || {
            let plan = self
                .plan_reasons(&analysis, &entry.definition.primary_key)
                .inspect_err(|e| *plan_error = Some(PlanError::of(e)))?;
            #[cfg(feature = "streaming-state")]
            {
                delta = plan.delta;
            }
            Ok(plan.reasons)
        })?;
        *reasons = match choice {
            Choice::Skip => {
                // Nothing new is also news: the view is now known to be complete up to a later time.
                let query = entry.definition.query.clone();
                before.record(&mut entry.state, &query, &inputs.sources);
                let data_time_us = entry.state.data_time_us;
                let source_versions = entry.state.source_versions.clone();
                self.save(entry, revision)?;
                return Ok(Refreshed::Skipped {
                    source_versions,
                    data_time_us,
                });
            }
            Choice::Full(reasons) => reasons,
            Choice::Incremental => RefreshReasons::default(),
        };
        #[cfg(feature = "streaming-state")]
        if mode_of(&entry.definition) != IncrementalMode::Never
            && let (Some(delta), Some(versions)) = (&delta, &inputs.source_versions)
            && let Some(prepared) = {
                let asked = crate::mv::cost::Asked {
                    analysis: &analysis,
                    delta,
                    versions,
                    entry: &entry,
                    mode,
                };
                Box::pin(self.prepared(&asked, reasons, plan_error, cost)).await?
            }
        {
            let schema = df.schema().await?;
            let view = crate::mv::maintain::View {
                analysis: &analysis,
                maintained: &prepared.maintained,
                source_rows: &prepared.source_rows,
                location: &location,
                schema: nullable_schema(&schema),
                plan_fp: &inputs.plan_fp,
                before: &before,
                sources: &inputs.sources,
            };
            // Boxed: most refreshes of most builds do not get here.
            return Box::pin(self.refresh_maintained(&view, entry, revision, reasons)).await;
        }
        if reasons.is_empty() {
            // This build cannot run the delta plan, so state that another build saved is of no use to it.
            *reasons = RefreshReasons::new([RefreshReason::MissingOperatorState]);
        }
        if let Some(e) = reasons.mode_error(&quoted(&entry.name), mode_of(&entry.definition)) {
            return Err(e);
        }
        // The rows are recorded as the sources' versions, so no cached relation may stand in:
        // `refreshing` above keeps the frame off the relation cache and the result cache. They go to
        // the view and not to the client, so no result cap applies.
        let (schema, rows, reservation) = mv_rows(df.internal(), &self.state.memory).await?;
        let count = rows.iter().map(|b| b.num_rows() as u64).sum();

        let source = crate::table_commands::delta_source(&location);
        let env = self.query_env();
        revision = self
            .view_table(&mut entry, revision, &location, &schema)
            .await?;
        let table_id = (entry.table_id.clone())
            .ok_or_else(|| internal("the materialized view has no table"))?;

        let writer = MvWriter::new(Arc::clone(&self.state.memory), RetryLimits::default())
            .with_retention(RETENTION);
        let table: DeltaMvTable = env.catalog.delta.mv_table(&source)?.with_writer(writer);
        let mark = SinkMark::new(entry.id.clone(), SINK.to_owned())?;
        let newest = table.newest_own_commit(&mark).await?;
        let epoch = newest
            .map_or(0, |c| c.epoch)
            .max(entry.state.epoch)
            .checked_add(1)
            .ok_or_else(|| internal("the materialized view's epochs are used up"))?;
        let commit = MvCommit::new(mark, epoch, std::collections::BTreeMap::new());
        let done = {
            let _written = ViewWritten::new(self, &entry.name);
            commit_overwrite(&table, &commit, &table_id, schema, rows).await?
        };
        drop(reservation);
        let SinkCommit::Committed { version } = done else {
            return Err(internal(format!(
                "the full refresh did not commit: {done:?}"
            )));
        };
        let TableVersion::Delta { version } = version else {
            return Err(internal("a Delta commit reported another format's version"));
        };
        let table_version = i64::try_from(version)
            .map_err(|_| internal("the table version does not fit the catalog entry"))?;
        entry.state.table_version = Some(table_version);
        entry.state.row_sum = None;
        let query = entry.definition.query.clone();
        // Before `refreshed_def` changes: it says whether the last refresh ran this definition.
        before.record(&mut entry.state, &query, &inputs.sources);
        let data_time_us = entry.state.data_time_us;
        entry.state.refreshed_def = Some(query);
        entry.state.epoch = epoch;
        entry.state.plan_fp = Some(inputs.plan_fp);
        let source_versions = inputs.source_versions.unwrap_or_default();
        entry.state.source_versions.clone_from(&source_versions);
        entry.state.source_tables = inputs.source_tables;
        entry.state.source_reads = source_marks(&source_versions)?;
        // This commit saved no state, and the state from before it is not that of the rows now in the table.
        entry.state.abandon_roots(now_us());
        self.save(entry, revision)?;
        Ok(Refreshed::Committed {
            table_version,
            rows: count,
            rows_are_a_sum: false,
            source_versions,
            data_time_us,
        })
    }

    /// Creates the view's table with the columns of `schema` when it has none, records its id in `entry`, and
    /// returns the entry's new revision.
    pub(super) async fn view_table(
        &self,
        entry: &mut MvEntry,
        revision: u64,
        location: &str,
        schema: &SchemaRef,
    ) -> Result<u64, KrishivError> {
        if entry.table_id.is_some() {
            return Ok(revision);
        }
        let source = crate::table_commands::delta_source(location);
        let env = self.query_env();
        let new = new_view_table(&env.catalog.delta, &source, schema)?;
        crate::table_commands::create_local_root(&source).await?;
        // Refused when a table is already there: the view takes no existing table over.
        // The id of this CREATE, so a retry after a failed first refresh finds its own table.
        new.create_empty(&entry.id, None).await?;
        let id = env.catalog.delta.mv_table(&source)?.table_id().await?;
        entry.table_id = Some(id);
        self.save(entry.clone(), revision)
    }

    /// Refuses a session that cannot refresh `entry`, and returns the table's location.
    ///
    /// The query runs in the session, so the session stands where the view was defined: else
    /// its names could resolve to other tables. The caller checked the owner.
    pub(super) async fn check_refresh(&self, entry: &MvEntry) -> Result<String, KrishivError> {
        let (catalog, namespace) = self.state.catalog.position_parts();
        if catalog != entry.definition.current_catalog
            || namespace != entry.definition.current_namespace
        {
            return Err(unsupported(
                "REFRESH MATERIALIZED VIEW from another current schema than the view's",
            ));
        }
        let MvStorage::Lake {
            format: MvFormat::Delta,
            location,
            ..
        } = &entry.storage
        else {
            return Err(unsupported("a materialized view outside Delta"));
        };
        let url = url::Url::parse(location)
            .ok()
            .and_then(|u| u.to_file_path().ok())
            .ok_or_else(|| unsupported("a materialized view outside the local filesystem"))?;
        let managed = self.in_managed_table(&entry.name, &url);
        let asked = self.authorize_path(&url, &[Privilege::Modify], StatementClass::Ddl);
        let checked = crate::grants::engine_dir(managed, &url, asked).await?;
        // Callers read and write this path, never the recorded one.
        self.qualify_path(&checked.path.display().to_string())
    }

    /// Whether `location` is the directory the engine chose for the view `name`: that of its
    /// managed table in the catalog.
    fn in_managed_table(&self, name: &MvName, location: &Path) -> bool {
        let [catalog, namespace, view] = name.as_slice() else {
            return false;
        };
        catalog == crate::catalog::CATALOG
            && self
                .state
                .catalog
                .store
                .table(namespace, view)
                .is_some_and(|t| {
                    t.managed && t.view.is_none() && resolved(&t.location) == resolved(location)
                })
    }

    /// The view's query as a frame that reads its sources and no cached rows, and its analysis,
    /// for a principal that may read everything it shows and write what it reads. `view` as for [`Self::mv_frame`].
    pub(super) async fn mv_query(
        &self,
        query: &str,
        view: Option<&str>,
    ) -> Result<(DataFrame, Arc<Analysis>), KrishivError> {
        let df = self.mv_frame(query, view).await?.refreshing();
        let analysis = df.analysis().await?;
        self.authorize_shown_definer_reads(&analysis.analyzed)
            .await?;
        crate::access::refuse_guarded_write(self, &analysis.analyzed)?;
        Ok((df, analysis))
    }

    /// The view's query as a frame of this session. With the quoted name of the recorded `view`, a query that now
    /// reads something only this session knows is refused.
    async fn mv_frame(&self, query: &str, view: Option<&str>) -> Result<DataFrame, KrishivError> {
        // A definition that is not a query would run as a command.
        let statement = krishiv_sql::parse_statement(query, &self.parser_options())
            .map_err(|e| internal(format!("the view's definition does not parse: {e}")))?;
        let Statement::Query(parsed) = statement else {
            return Err(unsupported("a materialized view that is not a query"));
        };
        if let Some(view) = view {
            let env = self.query_env();
            Box::pin(self.refuse_session_reads(view, &parsed, &env)).await?;
        }
        // Boxed: a refresh is itself a statement, so the future would contain itself.
        Box::pin(self.sql_here_spanned(query, Vec::new())).await
    }

    /// Drops what the sessions keep of the view's rows from before a commit: cached relations and listed
    /// files, and for a table of the session catalog its statistics and its version, as any write does.
    pub(super) fn view_written(&self, name: &[String]) {
        if let [catalog, namespace, view] = name
            && catalog == crate::catalog::CATALOG
        {
            self.table_data_changed(namespace, view);
        }
        self.refresh_files();
    }

    /// Writes `entry` over `revision`, and returns the new revision.
    pub(super) fn save(&self, entry: MvEntry, revision: u64) -> Result<u64, KrishivError> {
        self.runtime()
            .mvs
            .store
            .replace(entry, revision)?
            .ok_or_else(|| internal("the materialized view changed during its refresh"))
    }
}

/// Calls [`Session::view_written`] when it is dropped. Held around a commit: one that failed or was cancelled can be in
/// the table all the same, and its rows replace the kept ones then too.
pub(super) struct ViewWritten<'a> {
    session: &'a Session,
    name: &'a [String],
}

impl<'a> ViewWritten<'a> {
    pub(super) fn new(session: &'a Session, name: &'a [String]) -> Self {
        Self { session, name }
    }
}

impl Drop for ViewWritten<'_> {
    fn drop(&mut self) {
        self.session.view_written(self.name);
    }
}

/// The directory that reads and writes of `path` really use, as [`MvStorage`] records it: `.` and `..` folded in the
/// text, then the links of its existing part resolved. A view's directory is made by its first refresh, so it may not
/// exist yet. The file system alone would say that `missing/../wh` is not there, although `wh` is.
pub(super) fn resolved(path: &Path) -> std::path::PathBuf {
    let folded = crate::access::lexical_dir(path).ok();
    let folded = folded.and_then(|at| {
        let local = at.display.strip_prefix("file:")?;
        Some(krishiv_exec::files::native_path(local))
    });
    links_resolved(folded.as_deref().unwrap_or(path))
}

/// `path` with the links of its existing part resolved.
fn links_resolved(path: &Path) -> std::path::PathBuf {
    if let Ok(real) = std::fs::canonicalize(path) {
        return real;
    }
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => links_resolved(parent).join(name),
        _ => path.to_owned(),
    }
}

/// The table of a new view with the columns of `schema`, checked and not created yet.
///
/// # Errors
/// A column name or type Delta cannot store.
pub(super) fn new_view_table(
    tables: &crate::delta::DeltaReads,
    source: &krishiv_plan::ReadSource,
    schema: &SchemaRef,
) -> Result<krishiv_connectors_delta::write::NewDeltaTable, KrishivError> {
    let properties = TABLE_PROPERTIES
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    tables.new_table(source, schema, Vec::new(), properties, None)
}

/// The view's table compared with what the catalog entry recorded (design §1 steps 2 and 3).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SinkState {
    /// Nothing but what the entry records, compactions and accepted metadata commits.
    AsRecorded,
    /// The view's own commit did not reach the entry, so the entry's state is not the table's.
    CommitNotRecorded,
    ModifiedExternally,
    HistoryExpired,
}

impl SinkState {
    pub(super) fn reason(self) -> Option<RefreshReason> {
        match self {
            Self::AsRecorded | Self::CommitNotRecorded => None,
            Self::ModifiedExternally => Some(RefreshReason::MvTableModifiedExternally),
            Self::HistoryExpired => Some(RefreshReason::MvTableHistoryExpired),
        }
    }
}

/// [`SinkState::AsRecorded`] too for a view that has not recorded a table version: there is
/// nothing to compare with, and its first refresh overwrites whatever is there.
async fn sink_state(
    entry: &MvEntry,
    tables: &crate::delta::DeltaReads,
    location: &str,
) -> Result<SinkState, KrishivError> {
    Ok(sink_state_at(entry, tables, location).await?.0)
}

/// [`sink_state`], and for a table [`SinkState::AsRecorded`] that the entry has a version of, the version it is at.
pub(super) async fn sink_state_at(
    entry: &MvEntry,
    tables: &crate::delta::DeltaReads,
    location: &str,
) -> Result<(SinkState, Option<u64>), KrishivError> {
    let (Some(since), Some(table_id)) = (entry.state.table_version, entry.table_id.as_deref())
    else {
        return Ok((SinkState::AsRecorded, None));
    };
    let since = u64::try_from(since).map_err(|_| internal("a negative table version"))?;
    let source = crate::table_commands::delta_source(location);
    let table = tables.mv_table(&source)?;
    // Saved state commits under its query's mark, a recompute without state under the view's.
    let (writer, epoch) = (entry.state.root.as_ref())
        .map_or((&entry.id, entry.state.epoch), |r| (&r.query_id, r.epoch));
    let mark = SinkMark::new(writer.clone(), SINK.to_owned())?;
    let check = table
        .check(TableVersion::Delta { version: since }, &mark, table_id)
        .await?;
    Ok(match check {
        TableCheck::HistoryExpired { .. } => (SinkState::HistoryExpired, None),
        TableCheck::Clean { head } => {
            let newest = table.newest_own_commit(&mark).await?;
            if newest.is_some_and(|c| c.epoch > epoch) {
                (SinkState::CommitNotRecorded, None)
            } else {
                let TableVersion::Delta { version } = head else {
                    return Err(internal("the version of a Delta table is of another kind"));
                };
                (SinkState::AsRecorded, Some(version))
            }
        }
        // A foreign commit or metadata change, and any verdict added later.
        _ => (SinkState::ModifiedExternally, None),
    })
}

/// The sources' versions when the view's definition, plan and sources are those it last
/// refreshed with.
fn unchanged(entry: &MvEntry, inputs: &Inputs) -> Option<BTreeMap<String, String>> {
    let state = &entry.state;
    (state.refreshed_def.as_ref() == Some(&entry.definition.query)
        && state.plan_fp.as_ref() == Some(&inputs.plan_fp)
        && inputs.source_versions.as_ref() == Some(&state.source_versions))
    .then(|| state.source_versions.clone())
}

/// Recorded source versions, `<table id>@<version>` by root, as marks.
pub(super) fn source_marks(
    versions: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, SourceMark>, KrishivError> {
    versions
        .iter()
        .map(|(root, at)| {
            let mark = at.rsplit_once('@').and_then(|(id, version)| {
                Some(SourceMark {
                    table_id: id.to_owned(),
                    version: version.parse().ok()?,
                })
            });
            mark.map(|mark| (root.clone(), mark))
                .ok_or_else(|| internal(format!("`{at}` is not a table version")))
        })
        .collect()
}

/// What `analysis` reads.
async fn inputs_of(analysis: &Analysis) -> Result<Inputs, KrishivError> {
    let env = &analysis.env;
    let plan = &analysis.analyzed.plan;
    let found = survey(plan.root());
    let source_versions = if found.nondeterministic || found.session_udf || found.observed {
        None
    } else {
        env.catalog.delta_versions(plan.root()).await?
    };
    Ok(Inputs {
        // The version is part of the value: a fingerprint of another version never compares
        // equal, so a release that changes the walk reads as a changed definition.
        plan_fp: format!(
            "{FINGERPRINT_VERSION}:{:032x}",
            plan_fingerprint(plan, env.analysis.profile, &env.analysis.conf).as_u128()
        ),
        source_versions,
        sources: env.catalog.delta_sources(plan.root()).await?,
        source_tables: env.catalog.delta_tables(plan.root()).await?,
    })
}

/// The rows of the view's query, with every field nullable as the view's table holds them.
async fn mv_rows(
    df: DataFrame,
    memory: &Arc<dyn MemoryPool>,
) -> Result<(SchemaRef, Vec<RecordBatch>, RowsReservation), KrishivError> {
    let schema = df.schema().await?;
    let schema = nullable_schema(&schema);
    let mut reservation = RowsReservation::new(memory);
    let mut rows = Vec::new();
    let mut stream = df.execute_stream().await?;
    while let Some(batch) = stream.next().await {
        let batch = as_view_rows(&batch?, &schema)?;
        reservation.reserve(batch.get_array_memory_size())?;
        rows.push(batch);
    }
    Ok((schema, rows, reservation))
}

/// `schema` as the view's table holds it: every field nullable.
pub(super) fn nullable_schema(schema: &Schema) -> SchemaRef {
    let fields: Fields = schema.fields().iter().map(nullable).collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// `batch` with its columns, by position, as those of `schema`.
fn as_view_rows(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, KrishivError> {
    if batch.num_columns() != schema.fields().len() {
        return Err(internal("the view's rows and its table differ in width"));
    }
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| arrow_cast::cast(column, field.data_type()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| internal(format!("cannot make a column nullable: {e}")))?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)
        .map_err(|e| internal(format!("cannot build the view's rows: {e}")))
}

pub(super) fn quoted(name: &[String]) -> String {
    name.iter()
        .map(|p| format!("`{}`", p.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(".")
}

/// `field` and every field inside it as nullable, except a map's key.
fn nullable(field: &FieldRef) -> FieldRef {
    let data_type = match field.data_type() {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(nullable).collect()),
        DataType::List(item) => DataType::List(nullable(item)),
        DataType::LargeList(item) => DataType::LargeList(nullable(item)),
        DataType::FixedSizeList(item, size) => DataType::FixedSizeList(nullable(item), *size),
        DataType::Map(entries, sorted) => DataType::Map(map_entries(entries), *sorted),
        other => other.clone(),
    };
    Arc::new(Field::new(field.name(), data_type, true).with_metadata(field.metadata().clone()))
}

/// A map's entries: the entry struct and the key stay required.
fn map_entries(entries: &FieldRef) -> FieldRef {
    let DataType::Struct(fields) = entries.data_type() else {
        return Arc::clone(entries);
    };
    let fields: Fields = fields
        .iter()
        .enumerate()
        .map(|(i, f)| if i == 0 { Arc::clone(f) } else { nullable(f) })
        .collect();
    Arc::new(
        entries
            .as_ref()
            .clone()
            .with_data_type(DataType::Struct(fields)),
    )
}

mod drift;
#[cfg(test)]
pub(super) mod tests;
