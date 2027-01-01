// SPDX-License-Identifier: Apache-2.0
//! `CREATE|ALTER|DROP SCHEMA` and `CREATE|DROP TABLE` in a declared catalog (U2 / UC-8 step 3, design
//! `0.4-unity-uc8-ddl`): the statement's name has a declared catalog as its first part (or the
//! catalog is current, for a table), and the catalog's write half ([`CatalogWrite`]) makes the
//! change under the session's principal. A catalog without `option.write` refuses by name.
//!
//! Not here, refused by name: `CREATE OR REPLACE`, a CTAS, `CREATE TABLE LIKE`, `ALTER TABLE`
//! and `RENAME` (the catalog refuses them), `TEMPORARY`, and the clauses a catalog table cannot hold.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{
    Catalog, CreateMode, NamespaceChange, NamespaceInfo, TableColumn, TableIdent,
};
use krishiv_sql::ast::{
    AlterNamespace, AlterNamespaceAction, CreateNamespace, CreateTable, DdlName, DropBehavior,
    DropNamespace, DropTable, TableElement,
};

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
    fn declared_namespace_target(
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

    /// `CREATE TABLE` (columns, `USING`, `LOCATION`, `COMMENT`) in a declared catalog; `None`
    /// when the name is no declared catalog's.
    pub(crate) async fn declared_create_table(
        &self,
        t: &CreateTable,
        original: &str,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let env = self.query_env();
        let Some(parts) = self.declared_write_parts(&t.name, &env)? else {
            return Ok(None);
        };
        let Some(id) = ident(&parts) else {
            return Ok(None);
        };
        let Some(catalog) = self.declared_catalogs().catalog(&id.catalog) else {
            return Ok(None);
        };
        let Some(write) = catalog.as_write() else {
            return Err(refused(&id.catalog, "CREATE TABLE"));
        };
        if t.or_replace || t.replace_only {
            return Err(unsupported("CREATE OR REPLACE TABLE in a declared catalog"));
        }
        if t.temporary {
            return Err(unsupported("CREATE TEMPORARY TABLE"));
        }
        if t.as_query.is_some() {
            return Err(unsupported(
                "CREATE TABLE ... AS SELECT in a declared catalog",
            ));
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
        // the initial commit is written (Spark's DeltaCatalog does). The catalog decides about NOT NULL below.
        let provider = match &t.using {
            Some(using) => using
                .parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join("."),
            // Spark resolves a missing USING from spark.sql.sources.default.
            None => self.provider_of(None)?,
        };
        if provider.eq_ignore_ascii_case("delta") {
            return Err(unsupported(
                "CREATE TABLE USING delta in a declared catalog (the Delta log is not written yet)",
            ));
        }
        // An Iceberg catalog (V2) keeps `NOT NULL` at every level, whatever `USING` says; a catalog of file-source
        // tables drops it, as Spark does.
        let keeps_not_null = write.keeps_not_null()?;
        let not_null = t.elements.iter().filter_map(|e| match e {
            TableElement::Column(def) => Some(def.not_null),
            _ => None,
        });
        let mut columns: Vec<TableColumn> = Vec::new();
        for (c, not_null) in self.columns_of(t, original)?.into_iter().zip(not_null) {
            if c.default.is_some() || c.comment.is_some() {
                return Err(unsupported(
                    "column DEFAULT and COMMENT in a declared catalog",
                ));
            }
            columns.push(TableColumn {
                name: c.name,
                // A file source's schema is nullable at every level, as Spark's `asNullable` makes it.
                data_type: if keeps_not_null {
                    c.data_type
                } else {
                    c.data_type.as_nullable()
                },
                nullable: !(keeps_not_null && not_null),
                char_varchar: c.char_varchar,
            });
        }
        let mut properties: BTreeMap<String, String> = options_of(&t.tblproperties, original);
        properties.insert("provider".to_owned(), provider);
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
        let mode = if t.if_not_exists {
            CreateMode::IgnoreIfExists
        } else {
            CreateMode::ErrorIfExists
        };
        write.create_table(info, mode).await?;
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
