// SPDX-License-Identifier: Apache-2.0
//! Lance tables in DDL (design/lance.md section 9, row 9): `CREATE TABLE t [(columns)] USING lance
//! LOCATION 'p'` over an existing Lance table, `CREATE TEMPORARY VIEW v USING lance OPTIONS
//! (path 'p')`, and the refusal by name of the writes and DDL a Lance table does not take (its
//! `ALTER`s are in `lance_alter.rs`, its `INSERT`s in `lance_writes.rs`).
//!
//! The catalog keeps the columns the table had at `CREATE`, but a query reads them from the
//! table's manifest ([`Session::with_manifest_columns`], `QueryCatalog::load_table`).

use super::assign::names_match;
use super::located::{keep_not_null, schema_differences};
use super::*;
use crate::lance::LANCE;
use krishiv_common::error::{
    ErrorClass, IncompatibleDataForTableExtraColumns, TableOrViewAlreadyExists,
};
use krishiv_connectors_lance::LanceTable;

/// The refusal of `operation` on the Lance table `table` (quoted).
pub(crate) fn lance_write_refused(table: String, operation: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: table,
        operation: format!("{operation} on a Lance table (not supported yet)"),
    }
    .into()
}

/// Whether `table` is a Lance table.
pub(crate) fn is_lance_table(table: &CatalogTable) -> bool {
    table.provider.eq_ignore_ascii_case(LANCE)
}

/// The error of an `INSERT` into `table` (named `shown`) whose column list has a hidden column of
/// a Lance table, in place of `error`. Spark finds such a column, so it is not unresolved as any
/// other name the table lacks, and then refuses it as an extra one (`DML.json` of lance-spark).
pub(super) fn hidden_column_listed(
    error: KrishivError,
    table: &CatalogTable,
    shown: String,
    listed: &[String],
    case_sensitive: bool,
) -> KrishivError {
    if !is_lance_table(table) || error.error_class() != ErrorClass::UnresolvedColumnWithSuggestion {
        return error;
    }
    let own = |name: &String| {
        let mut columns = table.columns.iter();
        columns.any(|c| names_match(&c.name, name, case_sensitive))
    };
    let hidden = |name: &str| {
        LanceTable::names_hidden_column(name)
            || (!case_sensitive && LanceTable::names_hidden_column(&name.to_ascii_lowercase()))
    };
    let extra: Vec<&String> = listed.iter().filter(|name| !own(name)).collect();
    if !extra.iter().all(|name| hidden(name)) {
        return error;
    }
    let extra: Vec<String> = extra.into_iter().map(|name| format!("`{name}`")).collect();
    IncompatibleDataForTableExtraColumns {
        table_name: shown,
        extra_columns: extra.join(", "),
    }
    .into()
}

/// The store's form of the manifest's `columns`.
fn stored(columns: Vec<TableColumn>) -> Vec<StoreColumn> {
    columns
        .into_iter()
        .map(|c| StoreColumn::plain(c.name, c.data_type, c.nullable))
        .collect()
}

impl Session {
    /// `CREATE TABLE t [(columns)] USING lance LOCATION 'p'`: registers the Lance table at `p`,
    /// whose columns come from its manifest.
    ///
    /// # Errors
    /// The write refusals (no location, partitioning, bucketing, `COMMENT`, `TBLPROPERTIES`,
    /// options other than `path`); `TABLE_OR_VIEW_ALREADY_EXISTS`; `PATH_NOT_FOUND` for a
    /// location without a Lance table; `KRISHIV_UNSUPPORTED_FEATURE` for declared columns that
    /// differ from the table's; the table's read errors.
    #[expect(
        clippy::too_many_arguments,
        reason = "the CREATE TABLE dispatch hands over its resolved parts"
    )]
    pub(super) async fn create_lance_table(
        &self,
        mut table: CatalogTable,
        t: &CreateTable,
        mut declared: Vec<StoreColumn>,
        typed_partitions: &[&krishiv_sql::ast::PartitionColumn],
        name: &TableName,
        mode: CreateMode,
        located: bool,
    ) -> Result<(), KrishivError> {
        let refused = |operation: &str| Err(lance_write_refused(name.quoted(), operation));
        if self
            .state
            .catalog
            .store
            .table(&name.namespace, &name.name)
            .is_some()
        {
            return match mode {
                CreateMode::IfNotExists => Ok(()),
                _ => Err(TableOrViewAlreadyExists {
                    relation_name: name.quoted(),
                }
                .into()),
            };
        }
        if !located {
            return refused("CREATE TABLE without a LOCATION");
        }
        // A Lance table has neither partition columns nor buckets of its own.
        if !t.partitioned_by.is_empty() {
            return refused("CREATE TABLE ... PARTITIONED BY");
        }
        if t.bucket.is_some() {
            return refused("CREATE TABLE ... CLUSTERED BY");
        }
        if table.comment.is_some() {
            return refused("CREATE TABLE ... COMMENT over an existing Lance table");
        }
        if !table.properties.is_empty() {
            return refused("CREATE TABLE ... TBLPROPERTIES over an existing Lance table");
        }
        // A stored `version` or `tag` would pin every later read of the table.
        if table
            .options
            .keys()
            .any(|k| !k.eq_ignore_ascii_case("path"))
        {
            return refused("CREATE TABLE ... OPTIONS over an existing Lance table");
        }
        // The location is read before it is registered.
        match table.location.to_str() {
            Some(text) => {
                self.authorize_read_root(text).await?;
            }
            // Refused there, audited, before the policy is asked.
            None => {
                self.authorize_path(&table.location, &[Privilege::Select], StatementClass::Ddl)
                    .await?;
            }
        }
        let source = crate::catalog::table_source(&table);
        let columns = self.query_env().catalog.lance().columns(&source).await?;
        if !declared.is_empty() {
            keep_not_null(&mut declared, t, typed_partitions);
            let differences = schema_differences(&columns, &declared);
            if !differences.is_empty() {
                return Err(unsupported(&format!(
                    "a column list that differs from the columns of the Lance table at the \
                     location (leave it out to use the table's):\n{}",
                    differences.join("\n")
                )));
            }
        }
        table.columns = stored(columns);
        self.add_table(table, mode, false).await
    }

    /// `CREATE TEMPORARY VIEW v USING lance OPTIONS (path 'p')`: a temporary table over the Lance
    /// table at `p`, its columns from the manifest now.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for declared columns or no path; the table's read errors.
    pub(super) async fn create_lance_temp_view(
        &self,
        v: &CreatePermanentView,
        name: &str,
        env: &QueryEnv,
        original: &str,
    ) -> Result<(), KrishivError> {
        if !v.columns.is_empty() {
            return Err(unsupported("declared columns on a Lance temporary view"));
        }
        let mut options = options_of(refuse_secret_options(&v.options, original)?, original);
        // A server-scoped store key is `Manage` on the cluster, asked before the store is opened.
        self.authorize_store_options(
            StatementClass::Ddl,
            &self.state.conf.snapshot(),
            options.keys().map(String::as_str),
        )
        .await?;
        let path_key = options
            .keys()
            .find(|k| k.eq_ignore_ascii_case("path"))
            .cloned();
        let Some(path) = path_key.and_then(|k| options.remove(&k)) else {
            return Err(unsupported("a Lance temporary view without a path"));
        };
        let qualified = self.authorize_read_root(&path).await?;
        let source = krishiv_plan::ReadSource::files(
            LANCE,
            vec![OptionValue::from_user("path", qualified)],
            options
                .into_iter()
                .map(|(k, val)| {
                    let val = OptionValue::from_user(&k, val);
                    (k, val)
                })
                .collect(),
        );
        let columns = env.catalog.lance().columns(&source).await?;
        let case_sensitive = env.analysis.conf.case_sensitive;
        self.state.catalog.put(
            name,
            crate::catalog::TempTable::Files {
                source,
                columns,
                known: true,
                permanent: false,
                partitions: Some(Default::default()),
            },
            case_sensitive,
        );
        self.state.cache.forget_view(name, case_sensitive);
        Ok(())
    }

    /// A Lance `table` with the columns of its manifest now, which the statements that print a
    /// table's columns show; any other table as it is.
    ///
    /// # Errors
    /// The table's read errors.
    pub(crate) async fn with_manifest_columns(
        &self,
        table: Arc<CatalogTable>,
        env: &QueryEnv,
    ) -> Result<Arc<CatalogTable>, KrishivError> {
        if !is_lance_table(&table) {
            return Ok(table);
        }
        let source = crate::catalog::table_source(&table);
        let mut fresh = (*table).clone();
        let (columns, comments): (Vec<_>, Vec<_>) = env
            .catalog
            .lance()
            .commented_columns(&source)
            .await?
            .into_iter()
            .unzip();
        fresh.columns = stored(columns);
        for (column, comment) in fresh.columns.iter_mut().zip(comments) {
            // A comment only the catalog holds (declared over data written without one) stays.
            column.comment = comment.or_else(|| {
                let before = table.columns.iter().find(|c| c.name == column.name);
                before.and_then(|c| c.comment.clone())
            });
        }
        Ok(Arc::new(fresh))
    }
}
