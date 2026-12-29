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
use std::time::Instant;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use futures::StreamExt as _;
use krishiv_common::error::{InternalError, KrishivError, TableOrViewAlreadyExists};
use krishiv_connectors_delta::commit::RetryLimits;
use krishiv_connectors_delta::mv::{DeltaMvTable, MvWriter};
use krishiv_exec::mv_table::{
    MvCommit, MvTable, SinkCommit, SinkMark, TableCheck, TableVersion, commit_overwrite,
};
use krishiv_memory::{ConsumerId, MemoryPool};
use krishiv_plan::analyzer::Privilege;
use krishiv_plan::{FINGERPRINT_VERSION, plan_fingerprint};
use krishiv_sql::StatementClass;
use krishiv_sql::ast::Statement;

use crate::dataframe::{Analysis, DataFrame};
use crate::mv::data_time::{Before, now_us};
use crate::mv::store::{
    ENTRY_FORMAT_VERSION, MvDefinition, MvEntry, MvFormat, MvName, MvOwner, MvState, MvStorage,
    RefreshOutcome, RefreshRecord, RefreshTrigger, StoredMv,
};
use crate::result_cache::survey;
use crate::session::Session;

/// How many refresh records a view keeps.
const HISTORY_KEEP: usize = 100;

/// The table properties of a materialized view's Delta table (design §2.1).
const TABLE_PROPERTIES: [(&str, &str); 4] = [
    ("delta.enableDeletionVectors", "true"),
    ("delta.enableChangeDataFeed", "false"),
    ("delta.appendOnly", "false"),
    ("delta.setTransactionRetentionDuration", RETENTION),
];

/// How long the table keeps the sink's mark (design §2.4).
const RETENTION: &str = "interval 14 days";

/// How one successful refresh ended.
enum Refreshed {
    Committed {
        table_version: i64,
        rows: u64,
        source_versions: BTreeMap<String, String>,
        /// The reason code of what the external-write check found, if anything.
        found: Option<&'static str>,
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
struct Inputs {
    plan_fp: String,
    /// `None` when the query's result can change while these do not: it is never skipped.
    source_versions: Option<BTreeMap<String, String>>,
    /// The root of every Delta table read at its latest version, and when that was committed.
    sources: Vec<(String, Option<i64>)>,
}

fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

fn unsupported(feature: impl Into<String>) -> KrishivError {
    krishiv_common::error::KrishivUnsupportedFeature {
        feature: feature.into(),
    }
    .into()
}

/// The class and text of `e` for the view's history, which users read: the client form, with the
/// parameters of an operator-only class redacted. The full error goes to the log.
fn recorded_error(name: &MvName, what: &str, e: &KrishivError) -> (String, String) {
    let client = e.for_client();
    tracing::warn!(
        target: "krishiv::mv",
        view = %quoted(name),
        error_id = %client.error_id(),
        error = %e,
        "the {what} of a materialized view failed"
    );
    (
        client.error().error_class().name().to_owned(),
        client.error().message().to_string(),
    )
}

impl Session {
    /// Records the materialized view `name` over `definition`, with its table at the local
    /// directory `location`, and runs its first refresh. The view stays recorded when that
    /// refresh fails, and `REFRESH MATERIALIZED VIEW` retries it.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_ALREADY_EXISTS` for a taken name, a denial of `CREATE` on `location`, and
    /// the errors of the first refresh.
    // `pipeline deploy` (design 0.4-M4) is the caller to come; SQL CREATE stays refused.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "called by pipeline deploy, which is not built yet"
        )
    )]
    pub(crate) async fn create_materialized_view(
        &self,
        parts: &[String],
        definition: MvDefinition,
        location: &Path,
    ) -> Result<(), KrishivError> {
        let name = self.mv_name(parts);
        let principal = &self.state.principal;
        if principal.delegated_by.is_some() {
            return Err(unsupported("a materialized view owned through delegation"));
        }
        let checked = self
            .authorize_path(location, &[Privilege::Create], StatementClass::Ddl)
            .await?;
        let entry = MvEntry {
            entry_format_version: ENTRY_FORMAT_VERSION,
            id: crate::session::job_uuid(),
            name: name.clone(),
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
        };
        if self.runtime().mvs.store.create(entry)?.is_none() {
            return Err(TableOrViewAlreadyExists {
                relation_name: quoted(&name),
            }
            .into());
        }
        self.run_refresh(&name, RefreshTrigger::Create, true).await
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
        self.run_refresh(&name, RefreshTrigger::Manual, full)
            .await?;
        Ok(true)
    }

    /// Whether the principal, acting for itself, is the view's owner.
    fn owns(&self, entry: &MvEntry) -> bool {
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
    fn mv_name(&self, parts: &[String]) -> MvName {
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

    /// One refresh of `name`, after those already running on it, recorded in its history.
    async fn run_refresh(
        &self,
        name: &MvName,
        trigger: RefreshTrigger,
        full: bool,
    ) -> Result<(), KrishivError> {
        let lock = self.runtime().mvs.lock_of(name);
        let _held = lock.lock().await;
        let store = Arc::clone(&self.runtime().mvs.store);
        let stored = store
            .get(name)?
            .ok_or_else(|| internal("the materialized view was removed during its refresh"))?;
        let id = stored.entry.id.clone();
        let initial = stored.entry.state.refreshed_def.is_none();
        let data_time_before_us = stored.entry.state.data_time_us;
        let started_us = now_us();
        let start = Instant::now();
        let result = self.refresh_once(stored, full).await;
        let (outcome, source_versions) = match &result {
            Ok(Refreshed::Committed {
                table_version,
                rows,
                source_versions,
                ..
            }) => (
                RefreshOutcome::Committed {
                    table_version: *table_version,
                    rows: *rows,
                },
                source_versions.clone(),
            ),
            Ok(Refreshed::Skipped {
                source_versions, ..
            }) => (RefreshOutcome::Skipped, source_versions.clone()),
            Err(e) => {
                let (class, message) = recorded_error(name, "refresh", e);
                (RefreshOutcome::Failed { class, message }, BTreeMap::new())
            }
        };
        let reason = match &result {
            Ok(Refreshed::Skipped { .. }) => Some("no_source_change"),
            _ if initial => Some("initial_refresh"),
            _ if !full => Some("incremental_unavailable"),
            _ => None,
        };
        let found = match &result {
            Ok(Refreshed::Committed { found, .. }) => *found,
            _ => None,
        };
        let data_time_after_us = match &result {
            Ok(
                Refreshed::Committed { data_time_us, .. } | Refreshed::Skipped { data_time_us, .. },
            ) => *data_time_us,
            Err(_) => data_time_before_us,
        };
        let reasons = reason.into_iter().chain(found).map(str::to_owned).collect();
        let record = RefreshRecord {
            started_us,
            duration_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            trigger,
            reasons,
            source_versions,
            outcome,
            data_time_before_us,
            data_time_after_us,
        };
        let recorded = store.record(name, &id, record, HISTORY_KEEP);
        // The refresh's own error is the one to report.
        let refreshed = result?;
        recorded?;
        if matches!(refreshed, Refreshed::Skipped { .. }) {
            // The refresh succeeded and is recorded: a store that fails the check does not undo it.
            if let Err(e) = self.check_drift_when_due(name, now_us()).await {
                tracing::warn!(
                    target: "krishiv::mv",
                    view = %quoted(name),
                    error = %e,
                    "the drift check of a materialized view was not recorded"
                );
            }
        }
        Ok(())
    }

    /// Recomputes the view and overwrites its table, creating the table the first time.
    async fn refresh_once(&self, stored: StoredMv, full: bool) -> Result<Refreshed, KrishivError> {
        let StoredMv {
            mut entry,
            mut revision,
        } = stored;
        let location = self.check_refresh(&entry).await?;
        if !full && entry.definition.incremental.eq_ignore_ascii_case("always") {
            return Err(krishiv_common::error::KrishivMvNotIncrementalizable {
                mv_name: quoted(&entry.name),
                reason: "incremental_unavailable".to_owned(),
            }
            .into());
        }
        // Before the query resolves any source, so the data time is never newer than the rows.
        let before = Before::new(now_us(), &self.runtime().mvs.store.list()?);
        let df = self.mv_frame(&entry.definition.query).await?.refreshing();
        let analysis = df.analysis().await?;
        self.authorize_shown_definer_reads(&analysis.analyzed)
            .await?;
        let inputs = inputs_of(&analysis).await?;
        let sink = sink_state(&entry, &analysis.env.catalog.delta, &location).await?;
        if !full
            && sink == SinkState::AsRecorded
            && let Some(source_versions) = unchanged(&entry, &inputs)
        {
            // Nothing new is also news: the view is now known to be complete up to a later time.
            let query = entry.definition.query.clone();
            before.record(&mut entry.state, &query, &inputs.sources);
            let data_time_us = entry.state.data_time_us;
            self.save(entry, revision)?;
            return Ok(Refreshed::Skipped {
                source_versions,
                data_time_us,
            });
        }
        // The rows are recorded as the sources' versions, so no cached relation may stand in:
        // `refreshing` above keeps the frame off the relation cache and the result cache. They go to
        // the view and not to the client, so no result cap applies.
        let (schema, rows, reservation) = mv_rows(df.internal(), &self.state.memory).await?;
        let count = rows.iter().map(|b| b.num_rows() as u64).sum();

        let source = crate::table_commands::delta_source(&location);
        let env = self.query_env();
        let table_id = if let Some(id) = entry.table_id.clone() {
            id
        } else {
            let properties = TABLE_PROPERTIES
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            let new =
                env.catalog
                    .delta
                    .new_table(&source, &schema, Vec::new(), properties, None)?;
            crate::table_commands::create_local_root(&source).await?;
            // Refused when a table is already there: the view takes no existing table over.
            // The id of this CREATE, so a retry after a failed first refresh finds its own table.
            new.create_empty(&entry.id, None).await?;
            let id = env.catalog.delta.mv_table(&source)?.table_id().await?;
            entry.table_id = Some(id.clone());
            revision = self.save(entry.clone(), revision)?;
            id
        };

        let writer = MvWriter::new(Arc::clone(&self.state.memory), RetryLimits::default())
            .with_retention(RETENTION);
        let table: DeltaMvTable = env.catalog.delta.mv_table(&source)?.with_writer(writer);
        let mark = SinkMark::new(entry.id.clone(), "0".to_owned())?;
        let newest = table.newest_own_commit(&mark).await?;
        let epoch = newest
            .map_or(0, |c| c.epoch)
            .max(entry.state.epoch)
            .checked_add(1)
            .ok_or_else(|| internal("the materialized view's epochs are used up"))?;
        let commit = MvCommit::new(mark, epoch, std::collections::BTreeMap::new());
        let done = commit_overwrite(&table, &commit, &table_id, schema, rows).await?;
        drop(reservation);
        let SinkCommit::Committed { version } = done else {
            return Err(internal(format!(
                "the full refresh did not commit: {done:?}"
            )));
        };
        let TableVersion::Delta { version } = version else {
            return Err(internal("a Delta commit reported another format's version"));
        };
        // Right after the commit: the table changed even when a later step fails.
        self.refresh_files();
        let table_version = i64::try_from(version)
            .map_err(|_| internal("the table version does not fit the catalog entry"))?;
        entry.state.table_version = Some(table_version);
        let query = entry.definition.query.clone();
        // Before `refreshed_def` changes: it says whether the last refresh ran this definition.
        before.record(&mut entry.state, &query, &inputs.sources);
        let data_time_us = entry.state.data_time_us;
        entry.state.refreshed_def = Some(query);
        entry.state.epoch = epoch;
        entry.state.plan_fp = Some(inputs.plan_fp);
        let source_versions = inputs.source_versions.unwrap_or_default();
        entry.state.source_versions.clone_from(&source_versions);
        self.save(entry, revision)?;
        Ok(Refreshed::Committed {
            table_version,
            rows: count,
            source_versions,
            found: sink.reason(),
            data_time_us,
        })
    }

    /// Refuses a session that cannot refresh `entry`, and returns the table's location.
    ///
    /// The query runs in the session, so the session stands where the view was defined: else
    /// its names could resolve to other tables. The caller checked the owner.
    async fn check_refresh(&self, entry: &MvEntry) -> Result<String, KrishivError> {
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
        let checked = self
            .authorize_path(&url, &[Privilege::Modify], StatementClass::Ddl)
            .await?;
        // Callers read and write this path, never the recorded one.
        self.qualify_path(&checked.path.display().to_string())
    }

    /// The view's query as a frame of this session.
    async fn mv_frame(&self, query: &str) -> Result<DataFrame, KrishivError> {
        // A definition that is not a query would run as a command.
        let statement = krishiv_sql::parse_statement(query, &self.parser_options())
            .map_err(|e| internal(format!("the view's definition does not parse: {e}")))?;
        if !matches!(statement, Statement::Query(_)) {
            return Err(unsupported("a materialized view that is not a query"));
        }
        // Boxed: a refresh is itself a statement, so the future would contain itself.
        Box::pin(self.sql_here_spanned(query, Vec::new())).await
    }

    /// Writes `entry` over `revision`, and returns the new revision.
    fn save(&self, entry: MvEntry, revision: u64) -> Result<u64, KrishivError> {
        self.runtime()
            .mvs
            .store
            .replace(entry, revision)?
            .ok_or_else(|| internal("the materialized view changed during its refresh"))
    }
}

/// The view's table compared with what the catalog entry recorded (design §1 steps 2 and 3).
#[derive(Clone, Copy, PartialEq, Eq)]
enum SinkState {
    /// Nothing but what the entry records, compactions and accepted metadata commits.
    AsRecorded,
    /// The view's own commit did not reach the entry, so the entry's state is not the table's.
    CommitNotRecorded,
    ModifiedExternally,
    HistoryExpired,
}

impl SinkState {
    fn reason(self) -> Option<&'static str> {
        match self {
            Self::AsRecorded | Self::CommitNotRecorded => None,
            Self::ModifiedExternally => Some("mv_table_modified_externally"),
            Self::HistoryExpired => Some("mv_table_history_expired"),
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
    let (Some(since), Some(table_id)) = (entry.state.table_version, entry.table_id.as_deref())
    else {
        return Ok(SinkState::AsRecorded);
    };
    let since = u64::try_from(since).map_err(|_| internal("a negative table version"))?;
    let source = crate::table_commands::delta_source(location);
    let table = tables.mv_table(&source)?;
    let mark = SinkMark::new(entry.id.clone(), "0".to_owned())?;
    let check = table
        .check(TableVersion::Delta { version: since }, &mark, table_id)
        .await?;
    Ok(match check {
        TableCheck::HistoryExpired { .. } => SinkState::HistoryExpired,
        TableCheck::Clean { .. } => {
            let newest = table.newest_own_commit(&mark).await?;
            if newest.is_some_and(|c| c.epoch > entry.state.epoch) {
                SinkState::CommitNotRecorded
            } else {
                SinkState::AsRecorded
            }
        }
        // A foreign commit or metadata change, and any verdict added later.
        _ => SinkState::ModifiedExternally,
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
    })
}

/// The rows of a refresh, charged to the engine's memory pool until they are written.
struct RowsReservation {
    pool: Arc<dyn MemoryPool>,
    consumer: ConsumerId,
    bytes: usize,
}

impl RowsReservation {
    fn new(memory: &Arc<dyn MemoryPool>) -> Self {
        let pool = memory.child("mv_refresh", None);
        let consumer = pool.register("mv_refresh", None);
        Self {
            pool,
            consumer,
            bytes: 0,
        }
    }

    fn reserve(&mut self, bytes: usize) -> Result<(), KrishivError> {
        self.pool.try_reserve(self.consumer, bytes)?;
        self.bytes = self.bytes.saturating_add(bytes);
        Ok(())
    }
}

impl Drop for RowsReservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.pool.release(self.consumer, self.bytes);
        }
        self.pool.unregister(self.consumer);
    }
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
fn nullable_schema(schema: &Schema) -> SchemaRef {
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

fn quoted(name: &[String]) -> String {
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
mod tests;
