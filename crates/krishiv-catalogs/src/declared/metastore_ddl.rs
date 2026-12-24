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

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{
    KrishivError, SchemaAlreadyExists, SchemaNotEmpty, SchemaNotFound, TableOrViewAlreadyExists,
};
use krishiv_connectors_iceberg::{CreateOutcome, NewTable, TableCreator, create_table};
use krishiv_plan::analyzer::{BoxFuture, CreateMode, NamespaceInfo, TableIdent, TableInfo};
use krishiv_session::catalog_registry::{CallerWrite, CatalogCaller, ScanInputs};
use krishiv_types::{StructField, StructType};

use super::file_scan::refused;
use super::metastore::{
    Metastore, MetastoreDeclared, MetastoreFormat, block_on, drop_answers, on_io,
};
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

/// The table properties Iceberg keeps: Spark's reserved keys go, a file format in USING becomes the default
/// write format (`Spark3Util.rebuildCreateProperties`).
fn table_properties(
    relation: &str,
    comment: Option<String>,
    given: BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, KrishivError> {
    const RESERVED: [&str; 6] = [
        "provider",
        "location",
        "owner",
        "external",
        "is_managed_location",
        "comment",
    ];
    let provider = given.get("provider").map(|p| p.to_lowercase());
    let given_comment = given.get("comment").cloned();
    let mut kept: BTreeMap<String, String> = given
        .into_iter()
        .filter(|(k, _)| !RESERVED.contains(&k.as_str()))
        .collect();
    match provider.as_deref() {
        None | Some("iceberg") => {}
        Some(format @ ("parquet" | "avro" | "orc")) => {
            kept.insert("write.format.default".to_owned(), format.to_owned());
        }
        Some(other) => {
            return Err(refused(
                relation,
                &format!("CREATE TABLE USING {other} (the catalog creates Iceberg tables)"),
            ));
        }
    }
    if let Some(c) = comment.or(given_comment) {
        kept.insert("comment".to_owned(), c);
    }
    Ok(kept)
}

/// The new name of a rename, `(database, table)`: a leading catalog name is dropped, as Iceberg's catalogs do.
fn new_name(catalog: &str, to: &TableIdent) -> Option<(String, String)> {
    let database = match to.namespace.as_slice() {
        [database] => database,
        [c, database] if c == catalog => database,
        _ => return None,
    };
    Some((database.to_lowercase(), to.name.to_lowercase()))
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
        let (database, table) = (database.to_lowercase(), id.name.to_lowercase());
        let relation = self.relation(&database, &table);
        Some((database, table, relation))
    }

    async fn create(
        &self,
        info: TableInfo,
        mode: CreateMode,
        inputs: Option<ScanInputs>,
    ) -> Result<bool, KrishivError> {
        let Some((database, table, relation)) = self.names(&info.ident) else {
            return Err(refused(
                &krishiv_common::names::quote_parts(&info.ident.namespace),
                "CREATE TABLE in a schema of more than one level",
            ));
        };
        let exists = |relation: String| match mode {
            CreateMode::IgnoreIfExists => Ok(false),
            _ => Err(TableOrViewAlreadyExists {
                relation_name: relation,
            }
            .into()),
        };
        let Some(inputs) = inputs else {
            return Err(refused(&relation, "CREATE TABLE outside a session"));
        };
        let properties = table_properties(&relation, info.comment, info.properties)?;
        let given = info.location;
        let names = (database.clone(), table.clone(), relation.clone());
        let location = self
            .blocking(relation.clone(), move |store| {
                let (database, table, relation) = names;
                // A missing schema is reported before anything about the table.
                store.database_location(&database)?;
                let location = match given {
                    Some(l) => l,
                    None => default_location(&store, &database, &table, &relation)?,
                };
                Ok(store.load(&database, &table)?.is_none().then_some(location))
            })
            .await?;
        let Some(location) = location else {
            return exists(relation);
        };
        let forget = self.forget(&database, &table);
        let Some(creator) = self.store.creator(&database, &table, &relation, forget) else {
            return Err(refused(&relation, "CREATE TABLE in a read-only catalog"));
        };
        let columns = StructType::new(
            info.columns
                .into_iter()
                .map(|c| StructField::new(c.name, c.data_type, c.nullable)),
        );
        let partitions = info.partition_columns;
        let (io, paths) = (inputs.io.clone(), Arc::clone(&inputs.paths));
        let outcome = on_io(&inputs, move |handle| {
            let new = NewTable::new(&location, &columns)
                .partitioned_by(&partitions)
                .with_properties(properties);
            block_on(handle, create_table(creator.as_ref(), io, paths, new))
        })
        .await?;
        match outcome {
            CreateOutcome::Created => Ok(true),
            _ => exists(relation),
        }
    }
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
            let database = database.to_lowercase();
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
            let database = database.to_lowercase();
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
