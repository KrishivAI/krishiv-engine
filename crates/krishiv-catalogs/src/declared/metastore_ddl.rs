// SPDX-License-Identifier: Apache-2.0
//! CREATE, DROP and RENAME of a declared Hive or Glue catalog whose declaration allows writes.
//!
//! New tables are Iceberg tables, whatever the format of the entries already there. The rules are those of
//! Iceberg's Spark catalog over the same metastore, with these differences:
//!
//! - an entry of another format is not dropped or renamed, it is refused by name;
//! - `DROP TABLE ... PURGE` is refused: nothing here deletes a table's files.
//!
//! `DROP SCHEMA ... CASCADE` drops no tables, as in Iceberg's catalogs: a schema that holds tables is not dropped.

use std::sync::Arc;

use krishiv_common::error::{
    KrishivError, SchemaAlreadyExists, SchemaNotEmpty, SchemaNotFound, TableOrViewAlreadyExists,
};
use krishiv_connectors_iceberg::TableCreator;
use krishiv_plan::analyzer::{BoxFuture, CreateMode, NamespaceInfo, TableIdent, TableInfo};
use krishiv_session::catalog_registry::{CallerWrite, CatalogCaller, LoadedDeclared, ScanInputs};

use super::iceberg_ddl::{NameState, TableStatement, refused, table_properties, written};
use super::metastore::{Metastore, MetastoreDeclared, MetastoreFormat, drop_answers};
use super::quoted;

/// What a request to drop a schema did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SchemaDrop {
    Dropped,
    Missing,
    NotEmpty,
}

/// The names of a rename, `(database, table)`, lower case, with the quoted new name for errors.
#[derive(Debug)]
pub(super) struct Rename<'a> {
    pub(super) from: (&'a str, &'a str),
    pub(super) to: (&'a str, &'a str),
    pub(super) from_relation: &'a str,
    pub(super) to_relation: &'a str,
}

/// The blocking DDL calls of one metastore client.
pub(super) trait MetastoreDdl: Metastore {
    /// Whether the declaration allows writes.
    fn writes(&self) -> bool;

    /// Where `database.table` is registered when it is created; `None` when the catalog is read-only.
    fn creator(
        &self,
        database: &str,
        table: &str,
        relation: &str,
        on_swapped: Arc<dyn Fn() + Send + Sync>,
    ) -> Option<Arc<dyn TableCreator>>;

    /// The folder of the database, `None` when it has none.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND`, or the client's failure.
    fn database_location(&self, database: &str) -> Result<Option<String>, KrishivError>;

    /// The declaration's `warehouse`.
    fn warehouse(&self) -> Option<&str>;

    /// Creates a database; `false` when it exists.
    ///
    /// # Errors
    /// A refused location or property, or the client's failure.
    fn create_database(&self, name: &str, info: &NamespaceInfo) -> Result<bool, KrishivError>;

    /// Drops an empty database.
    ///
    /// # Errors
    /// The client's failure.
    fn drop_database(&self, name: &str) -> Result<SchemaDrop, KrishivError>;

    /// Drops the entry of a table, never its files; `false` when there is none.
    ///
    /// # Errors
    /// The client's failure.
    fn drop_entry(&self, database: &str, table: &str, relation: &str)
    -> Result<bool, KrishivError>;

    /// Moves the entry of an Iceberg table to a name that was free a moment ago.
    ///
    /// # Errors
    /// The name is taken, a commit moved the table meanwhile, or the client's failure.
    fn rename_entry(&self, rename: &Rename<'_>) -> Result<(), KrishivError>;
}

/// The folder of a new table: `{database folder}/{table}`, else `{warehouse}/{database}.db/{table}`.
fn default_location<M: MetastoreDdl>(
    store: &M,
    database: &str,
    table: &str,
    relation: &str,
) -> Result<String, KrishivError> {
    let folder = |s: &str| {
        let s = s.trim_end_matches('/');
        (!s.is_empty()).then(|| s.to_owned())
    };
    if let Some(l) = store
        .database_location(database)?
        .as_deref()
        .and_then(folder)
    {
        return Ok(format!("{l}/{table}"));
    }
    match store.warehouse().and_then(folder) {
        Some(w) => Ok(format!("{w}/{database}.db/{table}")),
        None => Err(refused(
            relation,
            "CREATE TABLE without LOCATION, in a schema without a location, of a catalog without a warehouse",
        )),
    }
}

/// The new name of a rename, `(database, table)`: a leading catalog name is dropped, as Iceberg's catalogs do.
fn new_name(catalog: &str, to: &TableIdent) -> Option<(String, String)> {
    let database = match to.namespace.as_slice() {
        [database] => database,
        [c, database] if c == catalog => database,
        _ => return None,
    };
    Some((
        krishiv_types::fold_name(&database),
        krishiv_types::fold_name(&to.name),
    ))
}

impl<M: MetastoreDdl> MetastoreDeclared<M> {
    /// Drops the cached answers of a table when it is called.
    fn forget(&self, database: &str, table: &str) -> Arc<dyn Fn() + Send + Sync> {
        let (cache, epoch) = (Arc::clone(&self.cache), Arc::clone(&self.epoch));
        let (database, table) = (database.to_owned(), table.to_owned());
        Arc::new(move || drop_answers(&cache, &epoch, &database, &table))
    }

    fn schema(&self, database: &str) -> String {
        format!("{}.{}", quoted(&self.name), quoted(database))
    }

    /// The names of a table in a one-level namespace, lower case, with its quoted name.
    fn names(&self, id: &TableIdent) -> Option<(String, String, String)> {
        let [database] = id.namespace.as_slice() else {
            return None;
        };
        let (database, table) = (
            krishiv_types::fold_name(&database),
            krishiv_types::fold_name(&id.name),
        );
        let relation = self.relation(&database, &table);
        Some((database, table, relation))
    }

    /// Asks the catalog about the table of `info`, and the lower-case `(database, table)` it is kept as.
    async fn statement(
        &self,
        info: TableInfo,
        mode: CreateMode,
    ) -> Result<(TableStatement, (String, String)), KrishivError> {
        let written = written(&info.ident);
        let Some((database, table, relation)) = self.names(&info.ident) else {
            return Err(refused(
                &krishiv_common::names::quote_parts(&info.ident.namespace),
                "CREATE TABLE in a schema of more than one level",
            ));
        };
        let properties = table_properties(&relation, info.comment, info.properties)?;
        let given = info.location.clone();
        let names = (database.clone(), table.clone(), relation.clone());
        let state = self
            .blocking(relation.clone(), move |store| {
                let (database, table, relation) = names;
                // A missing schema is reported before anything about the table.
                match store.database_location(&database) {
                    Err(e) if mode == CreateMode::Replace && is_no_schema(&e) => {
                        return Ok(NameState::NoSchema);
                    }
                    known => known?,
                };
                if let Some(found) = store.load(&database, &table)? {
                    if mode.replaces() && !matches!(found.format, MetastoreFormat::Iceberg) {
                        return Err(refused(
                            &relation,
                            "REPLACE TABLE of a table that is not Iceberg",
                        ));
                    }
                    return Ok(NameState::Taken);
                }
                let location = match given {
                    Some(l) => l,
                    // Nothing is created, so a missing warehouse does not matter.
                    None if mode == CreateMode::Replace => String::new(),
                    None => default_location(&store, &database, &table, &relation)?,
                };
                Ok(NameState::Free { location })
            })
            .await?;
        let forget = || self.forget(&database, &table);
        let statement = TableStatement {
            creator: self.store.creator(&database, &table, &relation, forget()),
            pointer: self
                .store
                .pointer_store(&database, &table, &relation, forget()),
            relation,
            written,
            state,
            location: info.location,
            columns: info.columns,
            partition_columns: info.partition_columns,
            properties,
        };
        Ok((statement, (database, table)))
    }

    async fn create(
        &self,
        info: TableInfo,
        mode: CreateMode,
        inputs: Option<ScanInputs>,
    ) -> Result<bool, KrishivError> {
        let Some(inputs) = inputs else {
            let mut name = info.ident.namespace;
            name.push(info.ident.name);
            return Err(refused(
                &krishiv_common::names::quote_parts(&name),
                "CREATE TABLE outside a session",
            ));
        };
        let (statement, _) = self.statement(info, mode).await?;
        statement.run(mode, &inputs).await
    }
}

fn is_no_schema(e: &KrishivError) -> bool {
    e.error_class().name() == "SCHEMA_NOT_FOUND"
}

impl<M: MetastoreDdl> CallerWrite for MetastoreDeclared<M> {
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
            let [database] = namespace else {
                return Err(refused(
                    &krishiv_common::names::quote_parts(namespace),
                    "CREATE SCHEMA of more than one level",
                ));
            };
            let database = krishiv_types::fold_name(&database);
            let schema = self.schema(&database);
            let created = self
                .blocking(schema.clone(), move |s| s.create_database(&database, &info))
                .await?;
            if created {
                Ok(())
            } else {
                Err(SchemaAlreadyExists {
                    schema_name: schema,
                }
                .into())
            }
        })
    }

    fn drop_namespace<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
        _cascade: bool,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let [database] = namespace else {
                return Err(SchemaNotFound {
                    schema_name: krishiv_common::names::quote_parts(namespace),
                }
                .into());
            };
            let database = krishiv_types::fold_name(&database);
            let schema_name = self.schema(&database);
            match self
                .blocking(schema_name.clone(), move |s| s.drop_database(&database))
                .await?
            {
                SchemaDrop::Dropped => Ok(()),
                SchemaDrop::Missing => Err(SchemaNotFound { schema_name }.into()),
                SchemaDrop::NotEmpty => Err(SchemaNotEmpty { schema_name }.into()),
            }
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

    fn replaces_tables(&self) -> bool {
        true
    }

    fn stage_create_table<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        info: TableInfo,
        mode: CreateMode,
        inputs: ScanInputs,
    ) -> Option<BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>>> {
        Some(Box::pin(async move {
            let catalog = info.ident.catalog.clone();
            let (statement, (database, name)) = self.statement(info, mode).await?;
            let id = TableIdent {
                catalog,
                namespace: vec![database],
                name,
            };
            let loaded = (self.name.as_str(), &id, M::SOURCE);
            statement.stage(mode, &inputs, loaded).await
        }))
    }

    fn drop_table<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        purge: bool,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let Some((database, table, relation)) = self.names(id) else {
                return Ok(false);
            };
            if purge {
                return Err(refused(&relation, "DROP TABLE ... PURGE"));
            }
            let forget = self.forget(&database, &table);
            self.blocking(relation.clone(), move |store| {
                let Some(found) = store.load(&database, &table)? else {
                    return Ok(false);
                };
                if found.format != MetastoreFormat::Iceberg {
                    return Err(refused(
                        &relation,
                        "DROP TABLE of a table that is not an Iceberg table",
                    ));
                }
                let dropped = store.drop_entry(&database, &table, &relation);
                // An unclear failure may have dropped it.
                forget();
                dropped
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
            let not_found = |relation_name: String| -> KrishivError {
                krishiv_common::error::TableOrViewNotFound {
                    relation_name,
                    search_path: String::new(),
                }
                .into()
            };
            let Some((database, table, from_relation)) = self.names(from) else {
                return Err(not_found(quoted(&from.name)));
            };
            let Some((to_database, to_table)) = new_name(&self.name, to) else {
                return Err(refused(
                    &from_relation,
                    "RENAME TO a name that is not schema.table",
                ));
            };
            let to_relation = self.relation(&to_database, &to_table);
            let on_moved = self.forget(&database, &table);
            let on_named = self.forget(&to_database, &to_table);
            self.blocking(from_relation.clone(), move |store| {
                let Some(found) = store.load(&database, &table)? else {
                    return Err(not_found(from_relation));
                };
                if found.format != MetastoreFormat::Iceberg {
                    return Err(refused(
                        &from_relation,
                        "RENAME TABLE of a table that is not an Iceberg table",
                    ));
                }
                store.database_location(&to_database)?;
                if store.load(&to_database, &to_table)?.is_some() {
                    return Err(TableOrViewAlreadyExists {
                        relation_name: to_relation,
                    }
                    .into());
                }
                let renamed = store.rename_entry(&Rename {
                    from: (&database, &table),
                    to: (&to_database, &to_table),
                    from_relation: &from_relation,
                    to_relation: &to_relation,
                });
                // An unclear failure may have moved it.
                on_moved();
                on_named();
                renamed
            })
            .await
        })
    }
}
