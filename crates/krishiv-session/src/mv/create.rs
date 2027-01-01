// SPDX-License-Identifier: Apache-2.0
//! `CREATE MATERIALIZED VIEW` with Krishiv's maintenance clauses, for a view stored as a managed
//! Delta table in the session catalog.
//!
//! The statement checks everything first, then claims the name in the catalog, records the view
//! and runs its first refresh. When that refresh fails the view stays, without rows, and
//! `REFRESH MATERIALIZED VIEW` retries it. Spark's own form, without a maintenance clause, keeps
//! Spark's refusal: outside a pipeline Spark cannot run it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use krishiv_common::error::{
    ColumnAlreadyExists, KrishivError, LocationAlreadyExists, TableOrViewAlreadyExists,
    UnresolvedColumnWithSuggestion,
};
use krishiv_common::redact::RedactedSql;
use krishiv_plan::analyzer::AnalyzedPlan;
use krishiv_sql::ast::{
    CreatePipelineDataset, CreateTable, IncrementalMode, PipelineDatasetKind, Query,
    RefreshSchedule, ViewMaintenance,
};

use super::refresh::{new_view_table, nullable_schema, quoted, resolved, unsupported};
use super::store::{MvDefinition, MvEntry, MvFormat, MvName, MvStorage, MvStore};
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};
use crate::store::{CatalogStore as _, CatalogTable, CreateMode, StoreColumn, TableLayout};
use crate::table_commands::{TableName, check_new_name};

/// Whether `c` is a statement this module runs: a materialized view with a maintenance clause.
pub(crate) fn runs(c: &CreatePipelineDataset) -> bool {
    c.kind == PipelineDatasetKind::MaterializedView && c.maintenance.is_some()
}

impl Session {
    /// `CREATE MATERIALIZED VIEW [IF NOT EXISTS] name [PRIMARY KEY (..)] [REFRESH MANUAL]
    /// [INCREMENTAL AUTO|ALWAYS|NEVER] AS query`, `original` being the statement's text.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` naming a clause that does not run yet, the errors of the
    /// query and of a new table, and the first refresh's own.
    pub(crate) async fn exec_create_materialized_view(
        &self,
        c: &CreatePipelineDataset,
        original: &str,
        env: &QueryEnv,
        redacted: &RedactedSql,
    ) -> Result<DataFrame, KrishivError> {
        self.check_view_statement("CREATE MATERIALIZED VIEW")?;
        let (Some(maintenance), Some(query)) = (&c.maintenance, &c.table.as_query) else {
            return Err(unsupported("a materialized view without a query"));
        };
        if let Some(clause) = refused_clause(&c.table, maintenance) {
            return Err(unsupported(format!("{clause} on a materialized view")));
        }
        let every = match &maintenance.refresh {
            Some(RefreshSchedule::Every(every)) => {
                self.check_schedule(every)?;
                Some(every.clone())
            }
            _ => None,
        };
        self.check_incremental_always(c, env, redacted).await?;

        let name = self.table_name(&c.table.name, env)?;
        self.refuse_collated_namespace(&name)?;
        let store = &self.state.catalog.store;
        if !store.has_namespace(&name.namespace) {
            return Err(crate::catalog::schema_not_found(&name.namespace));
        }
        check_new_name(&name.namespace)?;
        check_new_name(&name.name)?;
        if store.table(&name.namespace, &name.name).is_some() {
            if c.table.if_not_exists {
                return self.empty_frame().await;
            }
            return Err(already_exists(&name));
        }

        let text = original
            .get(query.span.start..query.span.end)
            .unwrap_or_default();
        // `check_view_query` names what only this session knows, with the spans of the statement.
        let (df, analysis) = self.view_query(text, None).await?;
        self.check_view_query(&name, query, &analysis.analyzed, env)
            .await?;
        let (current_catalog, current_namespace) = self.state.catalog.position_parts();
        let definition = MvDefinition {
            query: text.to_owned(),
            current_catalog,
            current_namespace,
            primary_key: key_columns(
                maintenance,
                &analysis.analyzed,
                env.analysis.conf.case_sensitive,
            )?,
            every,
            incremental: mode_text(maintenance.incremental)?.to_owned(),
            settings: self.meaning_settings(),
        };

        let warehouse = self.warehouse_dir()?;
        let location = crate::store::managed_location(&warehouse, &name.namespace, &name.name);
        if resolved(&location).exists() {
            return Err(LocationAlreadyExists {
                identifier: name.quoted(),
                location: location.display().to_string(),
            }
            .into());
        }
        let columns = crate::char_write::output_columns(&analysis.analyzed, Some(true));
        let entry = self
            .new_managed_entry(&name, definition, &location, &df)
            .await?;
        let view = entry.name.clone();
        let table = catalog_table(&name, columns, c.table.comment.clone(), location, warehouse);
        if !self.claim_and_record(&name, table, entry, c.table.if_not_exists)? {
            return self.empty_frame().await;
        }
        self.first_refresh(&view).await?;
        self.empty_frame().await
    }

    /// Refuses a query that a stored view may not have: one with a column no table can hold, or
    /// that reads something only this session knows.
    async fn check_view_query(
        &self,
        name: &TableName,
        query: &Query,
        analyzed: &AnalyzedPlan,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        crate::char_write::refuse_indeterminate_schema(analyzed)?;
        env.catalog.check_reference_options(analyzed.plan.root())?;
        self.refuse_session_reads(&name.quoted(), query, env)
            .await?;
        let case_sensitive = env.analysis.conf.case_sensitive;
        for (i, column) in analyzed.output.iter().enumerate() {
            let repeated = analyzed
                .output
                .iter()
                .take(i)
                .any(|c| same_name(&c.name, &column.name, case_sensitive));
            if repeated {
                return Err(ColumnAlreadyExists {
                    column_name: quote(&column.name),
                }
                .into());
            }
        }
        Ok(())
    }

    /// Refuses the query of the view `view` (quoted) when it reads something only this session knows. A refresh asks
    /// again: a temporary view made since then may hide the table the view was defined on.
    ///
    /// # Errors
    /// `INVALID_TEMP_OBJ_REFERENCE` and its kind.
    pub(super) async fn refuse_session_reads(
        &self,
        view: &str,
        query: &Query,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let plan = krishiv_sql::lower_identified(
            query,
            self.next_source_id(),
            self.parser_options().case_sensitive,
            &env.identifier_spans,
        )
        .map_err(|e| e.error)?;
        if let Some(temp) = crate::catalog::reads_temporary(
            &self.state.catalog,
            plan.root(),
            env.analysis.conf.case_sensitive,
            self.session_qualifier(),
        ) {
            return Err(crate::view_session_refs::refusal(
                view,
                temp.in_view(),
                "VIEW",
            ));
        }
        self.refuse_session_objects(view, plan.root(), env).await
    }

    /// The record of the new view `name` in the engine's own directory `location`, once Delta is
    /// known to take the columns of `df`. Nothing is written.
    async fn new_managed_entry(
        &self,
        name: &TableName,
        definition: MvDefinition,
        location: &Path,
        df: &DataFrame,
    ) -> Result<MvEntry, KrishivError> {
        let parts = [
            crate::catalog::CATALOG.to_owned(),
            name.namespace.clone(),
            name.name.clone(),
        ];
        // The caller may create tables in the schema; the directory is the engine's choice.
        self.allow_managed_location(&name.namespace, &name.name, location);
        let entry = self.new_view_entry(&parts, definition, location);
        let entry = crate::grants::engine_dir(true, location, entry).await?;
        let schema = df.clone().internal().schema().await?;
        let schema = nullable_schema(&schema);
        let source = crate::table_commands::delta_source(
            &self.qualify_path(&location.display().to_string())?,
        );
        new_view_table(&self.query_env().catalog.delta, &source, &schema)?;
        Ok(entry)
    }

    /// Takes the name in the catalog, then records the view; the name is given back when the view
    /// cannot be recorded. `false`: with `IF NOT EXISTS`, somebody else took the name meanwhile.
    fn claim_and_record(
        &self,
        name: &TableName,
        table: CatalogTable,
        entry: MvEntry,
        if_not_exists: bool,
    ) -> Result<bool, KrishivError> {
        let store = &self.state.catalog.store;
        let mode = if if_not_exists {
            CreateMode::IfNotExists
        } else {
            CreateMode::ErrorIfExists
        };
        let location = table.location.clone();
        self.with_view_names(|| {
            if !store.create_table(table, mode)? {
                return Ok(false);
            }
            let claimed = store.table(&name.namespace, &name.name);
            let recorded = self.record_new_view(entry, &location);
            if let (Err(_), Some(claimed)) = (&recorded, &claimed) {
                store.drop_table_entry(claimed);
            }
            recorded.map(|()| true)
        })
    }

    /// Records the new view `entry`, whose table took the name in this session's catalog just now. It takes the place of
    /// a record only when that is of a view that had its table in the same directory `location`, and the directory is
    /// gone.
    ///
    /// Sessions of other processes may share the store and not the catalog. A record without a table may be of a view
    /// one of them is creating now, so it keeps the name; its owner completes it with `REFRESH MATERIALIZED VIEW`. The
    /// record is replaced only as it was read: of two sessions that find the same old one, one gets the name.
    fn record_new_view(&self, entry: MvEntry, location: &Path) -> Result<(), KrishivError> {
        let store = &self.runtime().mvs.store;
        let old = store.get(&entry.name)?.filter(|old| {
            old.entry.table_id.is_some()
                && delta_location(&old.entry) == delta_location(&entry)
                // One that cannot be looked at counts as there.
                && matches!(resolved(location).try_exists(), Ok(false))
        });
        let Some(old) = old else {
            return self.record_view(entry);
        };
        let relation_name = quoted(&entry.name);
        match store.replace(entry, old.revision)? {
            Some(_) => Ok(()),
            None => Err(TableOrViewAlreadyExists { relation_name }.into()),
        }
    }
}

/// The names of the views of the session catalog in `store` whose rows are in the directory of `table`. A view's table
/// is always a managed one.
pub(super) fn views_in(
    store: &dyn MvStore,
    table: &CatalogTable,
) -> Result<Vec<MvName>, KrishivError> {
    if !table.managed || table.view.is_some() {
        return Ok(Vec::new());
    }
    let place = resolved(&table.location);
    let views = store.list()?.into_iter().map(|stored| stored.entry);
    let held = views.filter(|entry| {
        entry
            .name
            .first()
            .is_some_and(|c| c == crate::catalog::CATALOG)
            && delta_location(entry)
                .and_then(|l| url::Url::parse(l).ok()?.to_file_path().ok())
                .is_some_and(|l| resolved(&l) == place)
    });
    Ok(held.map(|entry| entry.name).collect())
}

/// Where the view's Delta table is, `None` for any other storage.
fn delta_location(entry: &MvEntry) -> Option<&str> {
    match &entry.storage {
        MvStorage::Lake {
            format: MvFormat::Delta,
            location,
            ..
        } => Some(location),
        _ => None,
    }
}

/// The first clause of the statement that does not run yet, as written in SQL.
fn refused_clause(t: &CreateTable, m: &ViewMaintenance) -> Option<&'static str> {
    let delta = t.using.as_ref().is_none_or(
        |u| matches!(u.parts.as_slice(), [p] if p.value.eq_ignore_ascii_case(crate::delta::DELTA)),
    );
    let known_schedule = matches!(
        m.refresh,
        None | Some(RefreshSchedule::Manual | RefreshSchedule::Every(_))
    );
    [
        (t.or_replace || t.replace_only, "OR REPLACE"),
        (m.on_definition_change_error, "ON DEFINITION CHANGE ERROR"),
        (!known_schedule, "this REFRESH schedule"),
        (!delta, "USING with a format other than delta"),
        (t.temporary, "TEMPORARY"),
        (t.external, "EXTERNAL"),
        (!t.elements.is_empty(), "a column list"),
        (!t.options.is_empty(), "OPTIONS"),
        (!t.partitioned_by.is_empty(), "PARTITIONED BY"),
        (!t.cluster_by.is_empty(), "CLUSTER BY"),
        (t.bucket.is_some(), "CLUSTERED BY"),
        (t.skew.is_some(), "SKEWED BY"),
        (t.row_format.is_some(), "ROW FORMAT"),
        (t.file_format.is_some(), "STORED AS"),
        (t.location.is_some(), "LOCATION"),
        (t.collation.is_some(), "DEFAULT COLLATION"),
        (!t.tblproperties.is_empty(), "TBLPROPERTIES"),
    ]
    .into_iter()
    .find_map(|(written, clause)| written.then_some(clause))
}

/// The view's `INCREMENTAL` mode as its definition stores it.
fn mode_text(mode: Option<IncrementalMode>) -> Result<&'static str, KrishivError> {
    match mode {
        None | Some(IncrementalMode::Auto) => Ok("auto"),
        Some(IncrementalMode::Always) => Ok("always"),
        Some(IncrementalMode::Never) => Ok("never"),
        Some(_) => Err(unsupported("this INCREMENTAL mode on a materialized view")),
    }
}

/// The `PRIMARY KEY` columns under the names the query gives them. Whether the rows are unique on
/// them is the author's word, as for Spark's own unenforced keys.
fn key_columns(
    m: &ViewMaintenance,
    analyzed: &AnalyzedPlan,
    case_sensitive: bool,
) -> Result<Vec<String>, KrishivError> {
    m.primary_key
        .iter()
        .map(|key| {
            analyzed
                .output
                .iter()
                .find(|c| same_name(&c.name, &key.value, case_sensitive))
                .map(|c| c.name.clone())
                .ok_or_else(|| {
                    let names: Vec<_> = analyzed.output.iter().map(|c| quote(&c.name)).collect();
                    UnresolvedColumnWithSuggestion {
                        object_name: quote(&key.value),
                        proposal: names.join(", "),
                    }
                    .into()
                })
        })
        .collect()
}

fn same_name(a: &str, b: &str, case_sensitive: bool) -> bool {
    a == b || (!case_sensitive && krishiv_types::fold_name(a) == krishiv_types::fold_name(b))
}

fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn already_exists(name: &TableName) -> KrishivError {
    TableOrViewAlreadyExists {
        relation_name: name.quoted(),
    }
    .into()
}

/// The managed Delta table that makes the view readable by name.
fn catalog_table(
    name: &TableName,
    mut columns: Vec<StoreColumn>,
    comment: Option<String>,
    location: PathBuf,
    warehouse: PathBuf,
) -> CatalogTable {
    for column in &mut columns {
        column.data_type = column.data_type.as_nullable();
    }
    CatalogTable {
        namespace: name.namespace.clone(),
        name: name.name.clone(),
        managed: true,
        provider: crate::delta::DELTA.to_owned(),
        provider_written: crate::delta::DELTA.to_owned(),
        location,
        columns,
        options: BTreeMap::new(),
        properties: BTreeMap::new(),
        comment,
        created_ms: crate::table_commands::now_ms(),
        root: warehouse,
        view: None,
        layout: TableLayout::default(),
        column_stats: BTreeMap::new(),
        collation: None,
        created_with_path: None,
        incarnation: 0,
        data_version: 0,
        stamp: 0,
    }
}

#[cfg(test)]
pub(in crate::mv) mod tests;
