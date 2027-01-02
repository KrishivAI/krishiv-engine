// SPDX-License-Identifier: Apache-2.0
//! `CREATE|ALTER|DROP SCHEMA`, `CREATE|DROP TABLE` and `ALTER TABLE ... RENAME TO` in a declared catalog (U2 / UC-8 step 3, design
//! `0.4-unity-uc8-ddl`): the statement's name has a declared catalog as its first part (or the
//! catalog is current, for a table), and the catalog's write half ([`CatalogWrite`]) makes the
//! change under the session's principal. A catalog without `option.write` refuses by name.
//!
//! `REPLACE TABLE` and `CREATE OR REPLACE TABLE` need a catalog that replaces a table in one step
//! ([`CatalogWrite::replaces_tables`]).
//!
//! Not here, refused by name: `CREATE TABLE LIKE`, `ALTER TABLE` other
//! than `RENAME TO` (the catalog refuses it), `TEMPORARY`, and the clauses a catalog table cannot hold.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_exec::planner::WriteMode;
use krishiv_plan::analyzer::{
    Catalog, CreateMode, NamespaceChange, NamespaceInfo, TableColumn, TableIdent,
};
use krishiv_sql::ast::{
    AlterNamespace, AlterNamespaceAction, CreateNamespace, CreateTable, DdlName, DropBehavior,
    DropNamespace, DropTable, TableElement,
};
use krishiv_types::{ArrayType, DataType, MapType, StructField, StructType};

use super::assign::names_match;
use super::{options_of, unsupported};
use crate::catalog::CATALOG;
use crate::dataframe::DataFrame;
use crate::session::Session;

/// A declared catalog, its canonical name and the namespace parts a statement names.
type NamespaceTarget = (Arc<dyn Catalog>, String, Vec<String>);

impl Session {
    /// The declared catalog (canonical name) and the namespace parts a `CREATE|DROP SCHEMA` names
    /// with a declared catalog first, or `None` for a session-catalog namespace.
    pub(crate) fn declared_namespace_target(
        &self,
        name: &krishiv_sql::ast::DdlName,
    ) -> Result<Option<NamespaceTarget>, KrishivError> {
        let env = self.query_env();
        let parts = crate::access::ddl_parts(name, &env)?;
        let [first, rest @ ..] = parts.as_slice() else {
            return Ok(None);
        };
        if rest.is_empty() || first.eq_ignore_ascii_case(CATALOG) {
            return Ok(None);
        }
        let declared = self.declared_catalogs();
        let (Some(canonical), Some(catalog)) = (declared.canonical(first), declared.catalog(first))
        else {
            return Ok(None);
        };
        Ok(Some((catalog, canonical, rest.to_vec())))
    }

    /// `CREATE SCHEMA` in a declared catalog; `None` when the name is not one.
    pub(crate) async fn declared_create_namespace(
        &self,
        n: &CreateNamespace,
        original: &str,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let Some((catalog, canonical, namespace)) = self.declared_namespace_target(&n.name)? else {
            return Ok(None);
        };
        if n.collation.is_some() {
            return Err(unsupported(
                "a DEFAULT COLLATION on a declared catalog's schema",
            ));
        }
        let Some(write) = catalog.as_write() else {
            return Err(refused(&canonical, "CREATE SCHEMA"));
        };
        let mut info = NamespaceInfo::default();
        info.comment.clone_from(&n.comment);
        info.location.clone_from(&n.location);
        info.properties = options_of(&n.properties, original);
        match write.create_namespace(&namespace, info).await {
            Ok(()) => {}
            Err(e) if n.if_not_exists && e.error_class().name() == "SCHEMA_ALREADY_EXISTS" => {}
            Err(e) => return Err(e),
        }
        Ok(Some(self.empty_frame().await?))
    }

    /// `ALTER SCHEMA ... SET PROPERTIES | SET LOCATION` and `COMMENT ON SCHEMA` in a declared
    /// catalog; `None` when the name is not one. As Spark's v2 commands, each is a property change.
    pub(crate) async fn declared_alter_namespace(
        &self,
        a: &AlterNamespace,
        original: &str,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let Some((catalog, canonical, namespace)) = self.declared_namespace_target(&a.name)? else {
            return Ok(None);
        };
        let set = |key: &str, value: String| NamespaceChange::SetProperty {
            key: key.to_owned(),
            value,
        };
        let changes: Vec<NamespaceChange> = match &a.action {
            AlterNamespaceAction::SetProperties(properties) => options_of(properties, original)
                .into_iter()
                .map(|(key, value)| NamespaceChange::SetProperty { key, value })
                .collect(),
            AlterNamespaceAction::SetLocation(l) => vec![set("location", l.clone())],
            // `IS NULL` is an empty comment, as Spark's parser reads it.
            AlterNamespaceAction::SetComment(c) => {
                vec![set("comment", c.clone().unwrap_or_default())]
            }
            _ => {
                return Err(unsupported(
                    "this ALTER SCHEMA action on a declared catalog",
                ));
            }
        };
        let Some(write) = catalog.as_write() else {
            return Err(refused(&canonical, "ALTER SCHEMA"));
        };
        write.alter_namespace(&namespace, &changes).await?;
        Ok(Some(self.empty_frame().await?))
    }

    /// `DROP SCHEMA` in a declared catalog; `None` when the name is not one.
    pub(crate) async fn declared_drop_namespace(
        &self,
        n: &DropNamespace,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let Some((catalog, canonical, namespace)) = self.declared_namespace_target(&n.name)? else {
            return Ok(None);
        };
        let Some(write) = catalog.as_write() else {
            return Err(refused(&canonical, "DROP SCHEMA"));
        };
        let cascade = matches!(n.behavior, Some(DropBehavior::Cascade));
        match write.drop_namespace(&namespace, cascade).await {
            Ok(()) => {}
            Err(e) if n.if_exists && e.error_class().name() == "SCHEMA_NOT_FOUND" => {}
            Err(e) => return Err(e),
        }
        Ok(Some(self.empty_frame().await?))
    }

    /// `CREATE TABLE` (columns or `AS SELECT`, `USING`, `LOCATION`, `COMMENT`) in a declared
    /// catalog; `None` when the name is no declared catalog's.
    ///
    /// `AS SELECT` stages the table, writes the query's rows and commits once, so the catalog
    /// never holds it without them.
    pub(crate) async fn declared_create_table(
        &self,
        t: &CreateTable,
        original: &str,
        ids: &[krishiv_sql::ast::Span],
    ) -> Result<Option<DataFrame>, KrishivError> {
        let env = self.query_env();
        let Some(parts) = self.declared_write_parts(&t.name, &env)? else {
            return Ok(None);
        };
        let Some(id) = ident(&parts) else {
            return Ok(None);
        };
        // The statement's I/O: a Hive metastore or Glue table's first metadata file is written here.
        let Some(catalog) = self
            .declared_catalogs()
            .for_query(self.procedure_inputs(), true)
            .catalog(&id.catalog)
        else {
            return Ok(None);
        };
        let Some(write) = catalog.as_write() else {
            return Err(refused(&id.catalog, "CREATE TABLE"));
        };
        if (t.or_replace || t.replace_only) && !write.replaces_tables()? {
            return Err(unsupported("CREATE OR REPLACE TABLE in a declared catalog"));
        }
        if t.temporary {
            return Err(unsupported("CREATE TEMPORARY TABLE"));
        }
        if t.bucket.is_some() {
            return Err(unsupported(
                "CLUSTERED BY ... BUCKETS in a declared catalog",
            ));
        }
        if !t.cluster_by.is_empty() {
            return Err(unsupported("CLUSTER BY in a declared catalog"));
        }
        if t.skew.is_some() {
            return Err(unsupported("SKEWED BY in a declared catalog"));
        }
        if t.row_format.is_some() || t.file_format.is_some() {
            return Err(unsupported(
                "ROW FORMAT and STORED AS in a declared catalog",
            ));
        }
        if !t.options.is_empty() {
            return Err(unsupported("OPTIONS in CREATE TABLE in a declared catalog"));
        }
        let (partitions, typed) = super::partition_fields(&t.partitioned_by)?;
        if !typed.is_empty() {
            return Err(unsupported("partition column types in CREATE TABLE"));
        }
        // Registering a Delta table writes no `_delta_log`, so a later read or write of it would fail: refused until
        // the initial commit is written (Spark's DeltaCatalog does). File sources drop NOT NULL, as Spark does.
        let provider: Option<String> = match &t.using {
            Some(using) => using
                .parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join(".")
                .into(),
            // An Iceberg catalog does not look at spark.sql.sources.default (Spark 4.1.0 with Iceberg 1.12.0, run).
            None if write.creates_iceberg()? => None,
            // Spark resolves a missing USING from spark.sql.sources.default.
            None => Some(self.provider_of(None)?),
        };
        let is = |format: &str| {
            provider
                .as_ref()
                .is_some_and(|p| p.eq_ignore_ascii_case(format))
        };
        if is("delta") {
            return Err(unsupported(
                "CREATE TABLE USING delta in a declared catalog (the Delta log is not written yet)",
            ));
        }
        let creates_iceberg = write.creates_iceberg()?;
        // The query of `AS SELECT` is analyzed before the catalog is asked about the table, as
        // Spark does; its columns are all nullable (`query.schema.asNullable`).
        let (described, analysis) = match &t.as_query {
            Some(query) => {
                let plan = krishiv_sql::lower_identified(
                    query,
                    self.next_source_id(),
                    self.parser_options().case_sensitive,
                    ids,
                )
                .map_err(|e| e.error)?;
                let df = DataFrame::new(self.clone(), Arc::clone(plan.root()));
                let mut analysis = df.action_analysis().await?;
                crate::char_write::refuse_indeterminate_schema(&analysis.analyzed)?;
                let mut described =
                    crate::char_write::output_columns(&analysis.analyzed, Some(true));
                let names: Vec<String> = described.iter().map(|c| c.name.clone()).collect();
                crate::partitions::check_duplicates(&names, env.analysis.conf.case_sensitive)?;
                // Iceberg has no byte or short: the table takes `int`, and so must the rows written.
                if (creates_iceberg || is("iceberg"))
                    && described
                        .iter()
                        .any(|c| c.data_type.any_type(&is_narrow_int))
                {
                    let columns: Vec<_> = described
                        .iter()
                        .map(|c| {
                            let column = df.col(&format!("`{}`", c.name.replace('`', "``")));
                            if c.data_type.any_type(&is_narrow_int) {
                                column.cast(widen_narrow_ints(&c.data_type)).alias(&c.name)
                            } else {
                                column
                            }
                        })
                        .collect();
                    analysis = df.select(columns).action_analysis().await?;
                    for c in &mut described {
                        c.data_type = widen_narrow_ints(&c.data_type);
                    }
                }
                (described, Some(analysis))
            }
            None => (self.columns_of(t, original)?, None),
        };
        // An Iceberg table keeps NOT NULL, of nested fields too. A CTAS declares no column and keeps none.
        let iceberg = t.as_query.is_none() && (creates_iceberg || is("iceberg"));
        let not_null = t
            .elements
            .iter()
            .filter_map(|e| match e {
                TableElement::Column(def) => Some(def.not_null),
                _ => None,
            })
            .chain(std::iter::repeat(false));
        let mut columns: Vec<TableColumn> = Vec::new();
        for (c, not_null) in described.into_iter().zip(not_null) {
            if c.default.is_some() || c.comment.is_some() {
                return Err(unsupported(
                    "column DEFAULT and COMMENT in a declared catalog",
                ));
            }
            columns.push(TableColumn {
                name: c.name,
                // A file source's schema is nullable at every level, as Spark's `asNullable` makes it.
                data_type: if iceberg {
                    c.data_type
                } else {
                    c.data_type.as_nullable()
                },
                nullable: c.nullable && !(iceberg && not_null),
                char_varchar: c.char_varchar,
            });
        }
        let mut properties: BTreeMap<String, String> = options_of(&t.tblproperties, original);
        if let Some(provider) = provider {
            properties.insert("provider".to_owned(), provider);
        }
        let mut info = krishiv_plan::analyzer::TableInfo::new(id, columns);
        info.comment.clone_from(&t.comment);
        info.location.clone_from(&t.location);
        info.properties = properties;
        // A partition column is named under the session's case rule; the catalog matches exactly.
        let case_sensitive = env.analysis.conf.case_sensitive;
        info.partition_columns = partitions
            .into_iter()
            .map(|p| {
                info.columns
                    .iter()
                    .find(|c| names_match(&c.name, &p, case_sensitive))
                    .map_or(p, |c| c.name.clone())
            })
            .collect();
        let mode = if t.replace_only {
            CreateMode::Replace
        } else if t.or_replace {
            CreateMode::CreateOrReplace
        } else if t.if_not_exists {
            CreateMode::IgnoreIfExists
        } else {
            CreateMode::ErrorIfExists
        };
        let Some(analysis) = analysis else {
            write.create_table(info, mode).await?;
            return Ok(Some(self.empty_frame().await?));
        };
        // The staged table is loaded by the analysis that is planned, where the writer looks.
        if let Some(meta) = analysis.env.catalog.stage_declared(info, mode).await? {
            // Spark writes a replaced table's rows as an overwrite of everything.
            let write = if mode.replaces() {
                WriteMode::Truncate
            } else {
                WriteMode::Append
            };
            self.run_declared_write(&analysis, &meta, write, BTreeMap::new())
                .await?;
        }
        Ok(Some(self.empty_frame().await?))
    }

    /// `DROP TABLE` in a declared catalog; `None` when the name is no declared catalog's.
    pub(crate) async fn declared_drop_table(
        &self,
        d: &DropTable,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let env = self.query_env();
        let Some(parts) = self.declared_write_parts(&d.name, &env)? else {
            return Ok(None);
        };
        let Some(id) = ident(&parts) else {
            return Ok(None);
        };
        let Some(catalog) = self.declared_catalogs().catalog(&id.catalog) else {
            return Ok(None);
        };
        let Some(write) = catalog.as_write() else {
            super::declared_views::refuse_drop_table_of_view(&*catalog, &id, &parts).await?;
            return Err(refused(&id.catalog, "DROP TABLE"));
        };
        let dropped = write.drop_table(&id, d.purge).await?;
        if !dropped {
            super::declared_views::refuse_drop_table_of_view(&*catalog, &id, &parts).await?;
        }
        if !dropped && !d.if_exists {
            return Err(krishiv_common::error::TableOrViewNotFound {
                relation_name: krishiv_common::names::quote_parts(&parts),
                search_path: self.search_path(),
            }
            .into());
        }
        Ok(Some(self.empty_frame().await?))
    }

    /// `ALTER TABLE cat.schema.t RENAME TO <to>` in a declared catalog, or `None` when `from` is not in one. As
    /// Spark's `RenameTableExec`, the new name is a name inside the table's catalog, taken as written: neither the
    /// current catalog nor the current schema is added.
    pub(crate) async fn declared_rename_table(
        &self,
        from: &DdlName,
        to: &DdlName,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let env = self.query_env();
        let Some(parts) = self.declared_write_parts(from, &env)? else {
            return Ok(None);
        };
        let Some(id) = ident(&parts) else {
            return Ok(None);
        };
        let Some(catalog) = self.declared_catalogs().catalog(&id.catalog) else {
            return Ok(None);
        };
        let Some(write) = catalog.as_write() else {
            return Err(refused(&id.catalog, "ALTER TABLE .. RENAME TO"));
        };
        let parts = crate::access::ddl_parts(to, &env)?;
        let Some(to) = crate::access::declared_new_name(&id.catalog, parts) else {
            return Ok(None);
        };
        write.rename_table(&id, &to).await?;
        Ok(Some(self.empty_frame().await?))
    }

    /// `DROP VIEW [IF EXISTS]` in a declared catalog; `None` when the name is no declared catalog's.
    /// A table of that name is left alone and reads as a missing view.
    pub(crate) async fn declared_drop_view(
        &self,
        name: &DdlName,
        if_exists: bool,
        env: &crate::session::QueryEnv,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let Some(id) = self
            .declared_write_parts(name, env)?
            .and_then(|parts| ident(&parts))
        else {
            return Ok(None);
        };
        let Some(catalog) = self.declared_catalogs().catalog(&id.catalog) else {
            return Ok(None);
        };
        // A name may be a metric view or an SQL view. A catalog that stores no SQL views, and
        // a name that is a metric view, take the metric view's drop and its errors.
        let sql = super::declared_sql_views::stored_views(&*catalog);
        let is_metric = match catalog.as_views() {
            Some(metric) if sql.is_some() => metric.load_metric_view(&id).await?.is_some(),
            _ => false,
        };
        let Some(views) = sql.filter(|_| !is_metric) else {
            let mut parts = vec![id.catalog];
            parts.extend(id.namespace);
            parts.push(id.name);
            self.drop_declared_view(&parts, if_exists, env).await?;
            return Ok(Some(self.empty_frame().await?));
        };
        if !views.writes_views() {
            return Err(refused(&id.catalog, "DROP VIEW"));
        }
        if !views.drop_view(&id).await? && !if_exists {
            // Spark names it without its catalog.
            let mut parts = id.namespace;
            parts.push(id.name);
            return Err(krishiv_common::error::ViewNotFound {
                relation_name: krishiv_common::names::quote_parts(&parts),
            }
            .into());
        }
        Ok(Some(self.empty_frame().await?))
    }
}

/// The table `parts` (catalog first); `None` for a name with no namespace.
pub(super) fn ident(parts: &[String]) -> Option<TableIdent> {
    match parts {
        [catalog, namespace @ .., name] if !namespace.is_empty() => Some(TableIdent {
            catalog: catalog.clone(),
            namespace: namespace.to_vec(),
            name: name.clone(),
        }),
        _ => None,
    }
}

/// A catalog without a write half refuses the statement by name.
pub(super) fn refused(catalog: &str, operation: &str) -> KrishivError {
    unsupported(&format!(
        "{operation} in the catalog `{catalog}` (it has no `option.write`)"
    ))
}

fn is_narrow_int(t: &DataType) -> bool {
    matches!(t, DataType::Byte | DataType::Short)
}

/// `t` with every `byte` and `short`, at any depth, typed `int`.
fn widen_narrow_ints(t: &DataType) -> DataType {
    match t {
        DataType::Byte | DataType::Short => DataType::Integer,
        DataType::Array(a) => {
            ArrayType::new(widen_narrow_ints(a.element_type()), a.contains_null()).into()
        }
        DataType::Map(m) => MapType::new(
            widen_narrow_ints(m.key_type()),
            widen_narrow_ints(m.value_type()),
            m.value_contains_null(),
        )
        .into(),
        DataType::Struct(s) => StructType::new(s.fields().iter().map(|f| {
            StructField::new(f.name(), widen_narrow_ints(f.data_type()), f.nullable())
                .with_metadata(f.metadata().clone())
        }))
        .into(),
        other => other.clone(),
    }
}
