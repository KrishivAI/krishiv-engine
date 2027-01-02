// SPDX-License-Identifier: Apache-2.0
//! SQL `USING name` for a connector written against `krishiv-connector-sdk` (experimental):
//! `CREATE TABLE`, the temporary view, and the read a stored entry stands for. Design:
//! `design/0.4-sdk-using.md`.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{
    IncompatibleDataForTableCannotFindData, IncompatibleDataForTableCannotSafelyCast, KrishivError,
    KrishivUnsupportedFeature, UnsupportedFeatureTableOperation,
};
use krishiv_common::secret::OptionValue;
use krishiv_io::SaveMode;
use krishiv_plan::analyzer::{ConnectorResolver, TableColumn};
use krishiv_plan::{LogicalPlan, PlanNode, ReadSource};
use krishiv_sql::ast::{CreatePermanentView, CreateTable, TableOption};
use krishiv_types::{StructField, StructType};

use super::options::options_of;
use super::provider::is_reserved_source;
use super::{CreateMode, InsertTarget, TableName, check_new_name, now_ms};
use crate::access::refuse_secret_options;
use crate::catalog::TempTable;
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};
use crate::store::{CatalogStore, CatalogTable, StoreColumn, TableLayout};

impl Session {
    /// The connector a `USING` provider names, lower case: a name the engine does not reserve that
    /// this session registered.
    pub(super) fn connector_named(&self, using: &str) -> Option<String> {
        (!is_reserved_source(using) && self.is_connector_format(using))
            .then(|| using.to_lowercase())
    }

    /// The columns of the connector `name` opened in analyze mode, checked against the declared
    /// ones when there are any.
    ///
    /// # Errors
    /// `KRISHIV_EXPERIMENTAL_FEATURE_DISABLED`, `KRISHIV_CONNECTOR_*`, and
    /// `INCOMPATIBLE_DATA_FOR_TABLE.*` for a column list the connector disagrees with.
    pub(super) async fn connector_columns(
        &self,
        table: &str,
        name: &str,
        options: &BTreeMap<String, OptionValue>,
        declared: &[TableColumn],
    ) -> Result<Vec<TableColumn>, KrishivError> {
        let env = self.query_env();
        let enabled = krishiv_common::experimental::is_enabled(&env.config, "connectorSdk");
        let resolver = krishiv_exec::connector::ConnectorSchemas::new(
            Arc::clone(&self.state.connectors),
            enabled,
        );
        let user = (!declared.is_empty()).then(|| struct_of(declared));
        let columns = resolver.schema(name, options, user.as_ref()).await?.columns;
        if !declared.is_empty() {
            check_declared(table, declared, &columns)?;
        }
        Ok(columns)
    }
}

impl Session {
    /// `CREATE [OR REPLACE] TEMPORARY VIEW v [(cols)] USING <connector> [OPTIONS (..)]`: a view
    /// over the connector's read.
    ///
    /// # Errors
    /// [`connector_options`]'s and [`Self::connector_columns`]'s.
    pub(super) async fn create_connector_temp_view(
        &self,
        v: &CreatePermanentView,
        // The written name and the catalog key, which is under `global_temp` for a global view.
        (name, key): (&str, &str),
        connector: String,
        declared: &[TableColumn],
        env: &QueryEnv,
        original: &str,
    ) -> Result<(), KrishivError> {
        let options = read_options(&connector_options(&v.options, original)?);
        let columns = self
            .connector_columns(&format!("`{name}`"), &connector, &options, declared)
            .await?;
        let source = ReadSource::connector(connector, options).with_schema(struct_of(&columns));
        let view = TempTable::sql_view(
            Arc::new(LogicalPlan::new(PlanNode::Read(source))),
            columns,
            None,
            krishiv_types::Collation::UTF8_BINARY,
        );
        let case_sensitive = env.analysis.conf.case_sensitive;
        self.state.catalog.put(key, view, case_sensitive);
        // A replaced view must not keep serving the rows of the old one.
        self.state.cache.forget_view(key, case_sensitive);
        Ok(())
    }

    /// `CREATE TABLE t [(cols)] USING <connector> [OPTIONS (..)]`: an external entry that holds the
    /// options and the schema. The connector keeps the data, so there is no directory, and the
    /// statements that need one are refused.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a query, partitioning, buckets, a location or a
    /// replace; then [`Self::connector_columns`]'s.
    pub(super) async fn create_connector_table(
        &self,
        t: &CreateTable,
        original: &str,
        connector: String,
        written: String,
    ) -> Result<(), KrishivError> {
        let env = self.query_env();
        let name = self.table_name(&t.name, &env)?;
        let refused = [
            (t.temporary, "temporary tables"),
            (t.or_replace || t.replace_only, "REPLACE TABLE"),
            (t.as_query.is_some(), "CREATE TABLE AS SELECT"),
            (!t.partitioned_by.is_empty(), "PARTITIONED BY"),
            (!t.cluster_by.is_empty(), "CLUSTER BY"),
            (t.bucket.is_some(), "CLUSTERED BY"),
            // The connector keeps the data, so nothing here would enforce one.
            (super::create::has_constraint(t), "CONSTRAINT"),
            (t.location.is_some(), "LOCATION (use `OPTIONS (path ...)`)"),
            (
                t.file_format.is_some() || t.row_format.is_some() || t.skew.is_some(),
                "Hive clauses",
            ),
        ];
        if let Some((_, operation)) = refused.iter().find(|(set, _)| *set) {
            return Err(UnsupportedFeatureTableOperation {
                table_name: name.quoted(),
                operation: (*operation).to_owned(),
            }
            .into());
        }
        self.refuse_collated_namespace(&name)?;
        check_new_name(&name.namespace)?;
        check_new_name(&name.name)?;
        self.check_namespace(&name)?;
        let mode = if t.if_not_exists {
            CreateMode::IfNotExists
        } else {
            CreateMode::ErrorIfExists
        };
        if self
            .state
            .catalog
            .store
            .table(&name.namespace, &name.name)
            .is_some()
        {
            // Nothing is opened for a table that is not created.
            if t.if_not_exists {
                return Ok(());
            }
            return Err(krishiv_common::error::TableOrViewAlreadyExists {
                relation_name: name.quoted(),
            }
            .into());
        }
        let options = connector_options(&t.options, original)?;
        let mut columns = self.columns_of(t, original)?;
        let declared: Vec<TableColumn> = columns
            .iter()
            .map(|c| TableColumn::new(c.name.clone(), c.data_type.clone(), c.nullable))
            .collect();
        let actual = self
            .connector_columns(
                &name.quoted(),
                &connector,
                &read_options(&options),
                &declared,
            )
            .await?;
        if columns.is_empty() {
            columns = actual
                .into_iter()
                .map(|c| StoreColumn::plain(c.name, c.data_type, c.nullable))
                .collect();
        }
        let table = CatalogTable {
            namespace: name.namespace.clone(),
            name: name.name.clone(),
            managed: false,
            provider: connector,
            provider_written: written,
            location: std::path::PathBuf::new(),
            columns,
            options,
            properties: options_of(&t.tblproperties, original),
            comment: t.comment.clone(),
            created_ms: now_ms(),
            root: self.warehouse_dir()?,
            created_with_path: None,
            view: None,
            layout: TableLayout::default(),
            column_stats: BTreeMap::new(),
            collation: None,
            incarnation: 0,
            data_version: 0,
            stamp: 0,
        };
        self.add_table(table, mode, false).await
    }
}

impl Session {
    /// `INSERT INTO` or `OVERWRITE` of a connector's table: the rows, already matched to the
    /// table's columns, go to the connector opened with the table's options. A writer's or the
    /// statement's own options go over them.
    ///
    /// # Errors
    /// [`Self::write_connector`]'s.
    pub(super) async fn insert_connector(
        &self,
        table: &CatalogTable,
        df: &DataFrame,
        target: &InsertTarget<'_>,
        dry: bool,
    ) -> Result<(), KrishivError> {
        let mut options = read_options(&table.options);
        for (key, value) in target.sql_options {
            options.insert(
                key.to_lowercase(),
                OptionValue::from_user(key, value.as_str()),
            );
        }
        for (key, value) in target.options.into_iter().flatten() {
            options.insert(key.to_lowercase(), value.clone());
        }
        let mode = if target.overwrite {
            SaveMode::Overwrite
        } else {
            SaveMode::Append
        };
        self.connector_write(df, &table.provider, mode, &options, Vec::new(), dry)
            .await
    }
}

/// `OPTIONS` of a connector's table or view as they are stored: keys lower case, and no secret,
/// since the entry keeps them as plain text.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` naming the key, never the value.
pub(super) fn connector_options(
    options: &[TableOption],
    original: &str,
) -> Result<BTreeMap<String, String>, KrishivError> {
    let mut out = BTreeMap::new();
    for (key, value) in options_of(refuse_secret_options(options, original)?, original) {
        // A stored store key would redirect every later read, so it is refused as a secret is.
        if krishiv_io::is_server_scoped_option(&key)
            || OptionValue::from_user(&key, value.as_str())
                .as_plain()
                .is_none()
        {
            return Err(KrishivUnsupportedFeature {
                feature: format!("secret table options (option `{key}`)"),
            }
            .into());
        }
        out.insert(key.to_lowercase(), value);
    }
    Ok(out)
}

/// Stored options as a read's.
pub(super) fn read_options(options: &BTreeMap<String, String>) -> BTreeMap<String, OptionValue> {
    options
        .iter()
        .map(|(k, v)| (k.clone(), OptionValue::from_user(k, v.as_str())))
        .collect()
}

/// The read a stored connector table stands for: its options and its stored schema.
pub(crate) fn table_read(table: &CatalogTable) -> ReadSource {
    let columns: Vec<TableColumn> = table
        .columns
        .iter()
        .map(|c| TableColumn::new(c.name.clone(), c.data_type.clone(), c.nullable))
        .collect();
    ReadSource::connector(table.provider.clone(), read_options(&table.options))
        .with_schema(struct_of(&columns))
}

/// Whether the stored entry is a connector's table: views aside, every other entry's provider is
/// one the engine reserves.
pub(crate) fn is_connector_table(table: &CatalogTable) -> bool {
    table.view.is_none() && !is_reserved_source(&table.provider)
}

/// The error of a command a connector's table does not take, with Spark's class for it.
pub(crate) fn refused(table: &CatalogTable, name: &TableName, operation: &str) -> KrishivError {
    use krishiv_common::error as errors;
    let legacy = |cmd: &str| {
        errors::LegacyErrorTemp1121 {
            cmd: cmd.to_owned(),
            table: table.provider.clone(),
        }
        .into()
    };
    match operation {
        "ANALYZE TABLE" | "MSCK REPAIR TABLE" | "ALTER TABLE RECOVER PARTITIONS" => {
            errors::NotSupportedCommandForV2Table {
                cmd: operation.to_owned(),
            }
            .into()
        }
        "TRUNCATE TABLE" => legacy("truncates"),
        "DELETE" => legacy("deletes"),
        _ => errors::UnsupportedFeatureTableOperation {
            table_name: name.quoted(),
            operation: operation.to_owned(),
        }
        .into(),
    }
}

fn struct_of(columns: &[TableColumn]) -> StructType {
    StructType::new(
        columns
            .iter()
            .map(|c| StructField::new(&c.name, c.data_type.clone(), c.nullable)),
    )
}

/// A declared column list must be the connector's schema: names (ignoring case), order and types.
fn check_declared(
    table: &str,
    declared: &[TableColumn],
    actual: &[TableColumn],
) -> Result<(), KrishivError> {
    let quoted = |n: &str| format!("`{}`", n.replace('`', "``"));
    for (i, want) in declared.iter().enumerate() {
        let Some(got) = actual
            .get(i)
            .filter(|got| got.name.eq_ignore_ascii_case(&want.name))
        else {
            return Err(IncompatibleDataForTableCannotFindData {
                table_name: table.to_owned(),
                col_name: quoted(&want.name),
            }
            .into());
        };
        if got.data_type.as_nullable() != want.data_type.as_nullable() {
            return Err(IncompatibleDataForTableCannotSafelyCast {
                table_name: table.to_owned(),
                col_name: quoted(&want.name),
                src_type: got.data_type.to_string(),
                target_type: want.data_type.to_string(),
            }
            .into());
        }
    }
    if let Some(extra) = actual.get(declared.len()) {
        return Err(IncompatibleDataForTableCannotFindData {
            table_name: table.to_owned(),
            col_name: quoted(&extra.name),
        }
        .into());
    }
    Ok(())
}
