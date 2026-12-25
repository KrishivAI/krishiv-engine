// SPDX-License-Identifier: Apache-2.0
//! Refreshes of materialized views over Delta tables (design `0.4-M3-lake-mvs` §4).
//!
//! Every refresh is a full recompute: the view's query runs as its owner and its rows overwrite
//! the view's table through the sink's commit protocol, under the view's mark.

use std::path::Path;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use krishiv_common::error::{InternalError, KrishivError, TableOrViewAlreadyExists};
use krishiv_connectors_delta::commit::RetryLimits;
use krishiv_connectors_delta::mv::{DeltaMvTable, MvWriter};
use krishiv_exec::mv_table::{MvCommit, MvTable, SinkCommit, SinkMark, commit_overwrite};
use krishiv_plan::analyzer::Privilege;
use krishiv_sql::StatementClass;
use krishiv_sql::ast::Statement;

use crate::mv::store::{
    ENTRY_FORMAT_VERSION, MvDefinition, MvEntry, MvFormat, MvName, MvOwner, MvState, MvStorage,
    RefreshOutcome, RefreshRecord, RefreshTrigger, StoredMv,
};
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

/// What one successful refresh committed.
struct Refreshed {
    table_version: i64,
    rows: u64,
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
        self.authorize_path(location, &[Privilege::Create], StatementClass::Ddl)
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
                location: self.qualify_path(&location.display().to_string())?,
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
        let mut reasons = Vec::new();
        if stored.entry.state.refreshed_def.is_none() {
            reasons.push("initial_refresh".to_owned());
        } else if !full {
            reasons.push("incremental_unavailable".to_owned());
        }
        let started_us = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX));
        let start = Instant::now();
        let result = self.refresh_once(stored, full).await;
        let outcome = match &result {
            Ok(done) => RefreshOutcome::Committed {
                table_version: done.table_version,
                rows: done.rows,
            },
            Err(e) => RefreshOutcome::Failed {
                class: e.error_class().name().to_owned(),
                message: e.message().to_string(),
            },
        };
        let record = RefreshRecord {
            started_us: i64::try_from(started_us).unwrap_or(i64::MAX),
            duration_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
            trigger,
            reasons,
            source_versions: std::collections::BTreeMap::new(),
            outcome,
        };
        let recorded = store.record(name, &id, record, HISTORY_KEEP);
        // The refresh's own error is the one to report.
        result?;
        recorded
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
        let (schema, rows) = self.mv_rows(&entry.definition.query).await?;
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
            new.create_empty(&crate::session::job_uuid(), None).await?;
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
        let SinkCommit::Committed { version } = done else {
            return Err(internal(format!(
                "the full refresh did not commit: {done:?}"
            )));
        };
        let krishiv_exec::mv_table::TableVersion::Delta { version } = version else {
            return Err(internal("a Delta commit reported another format's version"));
        };
        let table_version = i64::try_from(version)
            .map_err(|_| internal("the table version does not fit the catalog entry"))?;
        entry.state.table_version = Some(table_version);
        entry.state.refreshed_def = Some(entry.definition.query.clone());
        entry.state.epoch = epoch;
        self.save(entry, revision)?;
        Ok(Refreshed {
            table_version,
            rows: count,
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
        self.authorize_path(&url, &[Privilege::Modify], StatementClass::Ddl)
            .await?;
        Ok(location.clone())
    }

    /// The rows of the view's query, with every field nullable as the view's table holds them.
    async fn mv_rows(&self, query: &str) -> Result<(SchemaRef, Vec<RecordBatch>), KrishivError> {
        // A definition that is not a query would run as a command.
        let statement = krishiv_sql::parse_statement(query, &self.parser_options())
            .map_err(|e| internal(format!("the view's definition does not parse: {e}")))?;
        if !matches!(statement, Statement::Query(_)) {
            return Err(unsupported("a materialized view that is not a query"));
        }
        // Boxed: a refresh is itself a statement, so the future would contain itself.
        let df = Box::pin(self.sql_here_spanned(query, Vec::new())).await?;
        let schema = df.schema().await?;
        let fields: Fields = schema.fields().iter().map(nullable).collect();
        let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        let mut rows = Vec::new();
        for batch in df.collect().await? {
            let columns = batch
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(column, field)| arrow_cast::cast(column, field.data_type()))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| internal(format!("cannot make a column nullable: {e}")))?;
            rows.push(
                RecordBatch::try_new(Arc::clone(&schema), columns)
                    .map_err(|e| internal(format!("cannot build the view's rows: {e}")))?,
            );
        }
        Ok((schema, rows))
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

#[cfg(test)]
mod tests;
