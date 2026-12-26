// SPDX-License-Identifier: Apache-2.0
//! CREATE, DROP and RENAME of a declared `sql` catalog with `option.write = true` (`ice-sql-4`), as Iceberg's
//! `JdbcCatalog` does them:
//!
//! - names keep their case, and a namespace has any number of levels; its parents need not exist. A level with a `.`
//!   cannot be stored, since the file joins levels with one;
//! - a new table goes to `<warehouse>/<level>/.../<table>`. The comment and location of a schema are stored as its
//!   properties and do not place its tables;
//! - `DROP TABLE` removes the row and keeps every file; `DROP TABLE ... PURGE` is refused;
//! - `DROP SCHEMA ... CASCADE` drops no tables: a schema that holds a table or a schema is not dropped.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use krishiv_common::error::{
    KrishivError, SchemaNotFound, TableOrViewAlreadyExists, TableOrViewNotFound,
};
use krishiv_common::names::quote_parts;
use krishiv_connectors_iceberg::CreateOutcome;
use krishiv_plan::analyzer::{BoxFuture, CreateMode, NamespaceInfo, TableIdent, TableInfo};
use krishiv_session::catalog_registry::{CallerWrite, CatalogCaller, ScanInputs};

use super::iceberg_ddl::{NewIceberg, create_iceberg, refused, table_properties};
use super::sql::{Inner, SqlCatalog, is, storable};
use super::sql_commit::SqlPointerStore;

/// Java's `Namespace` property keys for what `CREATE SCHEMA` gives in clauses of their own.
const COMMENT: &str = "comment";
const LOCATION: &str = "location";
/// The user that made a schema, which Spark adds to every `CREATE SCHEMA` (a statement cannot name it).
const OWNER: &str = "owner";

impl Inner {
    /// The quoted name of a schema.
    fn schema(&self, namespace: &[String]) -> String {
        let parts: Vec<String> = std::iter::once(&self.name)
            .chain(namespace)
            .cloned()
            .collect();
        quote_parts(&parts)
    }

    fn no_schema(&self, namespace: &[String]) -> KrishivError {
        SchemaNotFound {
            schema_name: self.schema(namespace),
        }
        .into()
    }

    /// The folder of a new table (`JdbcCatalog.defaultWarehouseLocation`).
    fn default_location(
        &self,
        namespace: &[String],
        table: &str,
        relation: &str,
    ) -> Result<String, KrishivError> {
        let warehouse = self
            .warehouse
            .as_deref()
            .map(|w| w.trim_end_matches('/'))
            .filter(|w| !w.is_empty())
            .ok_or_else(|| {
                refused(
                    relation,
                    "CREATE TABLE without LOCATION in a catalog without a warehouse",
                )
            })?;
        Ok(format!("{warehouse}/{}/{table}", namespace.join("/")))
    }
}

impl SqlCatalog {
    /// Runs a change on the blocking pool. Plans over the old state are analyzed again after it, also when it
    /// failed: a COMMIT that failed may have been saved.
    async fn change<T: Send + 'static>(
        &self,
        call: impl FnOnce(&Inner) -> Result<T, KrishivError> + Send + 'static,
    ) -> Result<T, KrishivError> {
        let epoch = Arc::clone(&self.epoch);
        self.blocking(move |c| {
            let done = call(c);
            epoch.fetch_add(1, Ordering::SeqCst);
            done
        })
        .await
    }

    async fn create(
        &self,
        info: TableInfo,
        mode: CreateMode,
        inputs: Option<ScanInputs>,
    ) -> Result<bool, KrishivError> {
        let (namespace, table) = (info.ident.namespace, info.ident.name);
        let relation = self.inner.relation(&namespace, &table);
        if !storable(&namespace) {
            return Err(self.inner.no_schema(&namespace));
        }
        let Some(inputs) = inputs else {
            return Err(refused(&relation, "CREATE TABLE outside a session"));
        };
        let properties = table_properties(&relation, info.comment, info.properties)?;
        let (given, names) = (
            info.location,
            (namespace.clone(), table.clone(), relation.clone()),
        );
        // The catalog file is asked before the metadata file is written; the insert checks both again.
        let location = self
            .blocking(move |c| {
                let (namespace, table, relation) = names;
                let file = c.file()?;
                if !file.namespace_exists(&namespace)? {
                    return Err(c.no_schema(&namespace));
                }
                match file.load_table(&namespace, &table) {
                    Ok(_) => return Ok(None),
                    Err(e) if is(&e, "TABLE_OR_VIEW_NOT_FOUND") => {}
                    Err(e) => return Err(e),
                }
                match given {
                    Some(l) => Ok(Some(l)),
                    None => c.default_location(&namespace, &table, &relation).map(Some),
                }
            })
            .await?;
        let outcome = match location {
            None => CreateOutcome::Exists,
            Some(location) => {
                let creator = Arc::new(SqlPointerStore {
                    catalog: Arc::clone(&self.inner),
                    namespace,
                    table,
                    relation: relation.clone(),
                    epoch: Arc::clone(&self.epoch),
                });
                let new = NewIceberg {
                    location,
                    columns: info.columns,
                    partition_columns: info.partition_columns,
                    properties,
                };
                create_iceberg(&inputs, creator, new).await?
            }
        };
        match (outcome, mode) {
            (CreateOutcome::Created, _) => Ok(true),
            (_, CreateMode::IgnoreIfExists) => Ok(false),
            _ => Err(TableOrViewAlreadyExists {
                relation_name: relation,
            }
            .into()),
        }
    }
}

impl CallerWrite for SqlCatalog {
    fn creates_iceberg(&self) -> bool {
        true
    }

    fn create_namespace<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
        info: NamespaceInfo,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            if !storable(namespace) {
                return Err(refused(
                    &self.inner.schema(namespace),
                    "CREATE SCHEMA with an empty level or a level that has a dot",
                ));
            }
            let mut properties = info.properties;
            let user = std::env::var("USER").unwrap_or_else(|_| "krishiv".to_owned());
            for (key, value) in [
                (COMMENT, info.comment),
                (LOCATION, info.location),
                (OWNER, Some(user)),
            ] {
                if let Some(value) = value {
                    properties.insert(key.to_owned(), value);
                }
            }
            let namespace = namespace.to_vec();
            self.change(move |c| c.file()?.create_namespace(&namespace, &properties))
                .await
        })
    }

    fn drop_namespace<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
        _cascade: bool,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            if !storable(namespace) {
                return Err(self.inner.no_schema(namespace));
            }
            let namespace = namespace.to_vec();
            self.change(move |c| c.file()?.drop_namespace(&namespace))
                .await
        })
    }

    fn create_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        info: TableInfo,
        mode: CreateMode,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        self.create_table_with(caller, info, mode, None)
    }

    fn create_table_with<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        info: TableInfo,
        mode: CreateMode,
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(self.create(info, mode, inputs))
    }

    fn drop_table<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        purge: bool,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            if !storable(&id.namespace) {
                return Ok(false);
            }
            if purge {
                return Err(refused(
                    &self.inner.relation(&id.namespace, &id.name),
                    "DROP TABLE ... PURGE",
                ));
            }
            let (namespace, name) = (id.namespace.clone(), id.name.clone());
            self.change(move |c| match c.file()?.drop_table(&namespace, &name) {
                Ok(()) => Ok(true),
                Err(e) if is(&e, "TABLE_OR_VIEW_NOT_FOUND") => Ok(false),
                Err(e) => Err(e),
            })
            .await
        })
    }

    fn rename_table<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        from: &'a TableIdent,
        to: &'a TableIdent,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let relation = self.inner.relation(&from.namespace, &from.name);
            if !storable(&from.namespace) {
                return Err(TableOrViewNotFound {
                    relation_name: relation,
                    search_path: String::new(),
                }
                .into());
            }
            if to.namespace.is_empty() {
                return Err(refused(&relation, "RENAME TO a name without a schema"));
            }
            if !storable(&to.namespace) {
                return Err(self.inner.no_schema(&to.namespace));
            }
            let (from, to) = (from.clone(), to.clone());
            // One transaction checks both names and moves the row, so a commit is before or after it, never lost.
            self.change(move |c| {
                c.file()?
                    .rename_table(&from.namespace, &from.name, &to.namespace, &to.name)
            })
            .await
        })
    }
}
