// SPDX-License-Identifier: Apache-2.0
//! `PaimonFactory`: a declared catalog of type `paimon`, a Paimon warehouse folder (`<uri>/<db>.db/<table>`).
//!
//! The warehouse keeps no list of its own: databases and tables are the folders below `uri`, read again on every
//! lookup. Names are used exactly as written, without case folding, because they are folder names. A table is handed
//! to the session as a location ([`LoadedDeclared::format`]); the session reads its columns and rows with the
//! query's own limits. With `option.write = true` the catalog has a write half.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_schema::{Field, Schema as ArrowSchema};
use krishiv_common::error::{
    KrishivError, KrishivInvalidConfigValue, KrishivUnsupportedFeature, SchemaAlreadyExists,
    SchemaNotEmpty, SchemaNotFound, TableOrViewAlreadyExists,
};
use krishiv_plan::analyzer::{
    BoxFuture, CreateMode, FileMetadata, NameForm, NamespaceInfo, TableIdent, TableInfo, TableKind,
    TableMeta, pin_without_time_travel,
};
use krishiv_plan::{Canonical, TableRead};
use krishiv_session::catalog_decl::{CatalogAuth, CatalogDecl, CatalogStorage, CatalogType};
use krishiv_session::catalog_registry::{
    CallerCatalog, CallerWrite, CatalogCaller, CatalogDeps, CatalogFactory, LoadedDeclared,
    ScanInputs,
};

use crate::{NewPaimonTable, PaimonFiles, PaimonWarehouse};

/// The field metadata key under which Spark, and the connector, keep a column's `CHAR(n)` or `VARCHAR(n)`.
const CHAR_VARCHAR: &str = "__CHAR_VARCHAR_TYPE_STRING";

/// The declaration key of `field`, as messages name it.
fn key_of(decl: &CatalogDecl, field: &str) -> String {
    format!("krishiv.catalog.{}.{field}", decl.name)
}

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

fn quoted(part: &str) -> String {
    format!("`{}`", part.replace('`', "``"))
}

/// `option.write` of `decl`: `true` or `false` in any case, `false` when absent.
fn writes(decl: &CatalogDecl) -> Result<bool, KrishivError> {
    match decl.options.get("write").map(|v| v.trim()) {
        None => Ok(false),
        Some(v) if v.eq_ignore_ascii_case("true") => Ok(true),
        Some(v) if v.eq_ignore_ascii_case("false") => Ok(false),
        Some(v) => Err(KrishivInvalidConfigValue {
            value: format!("'{v}'"),
            key: format!("\"{}\"", key_of(decl, "option.write")),
            reason: "expected true or false".to_owned(),
        }
        .into()),
    }
}

/// Builds the declared catalogs of type `paimon`.
#[derive(Debug, Default, Clone, Copy)]
pub struct PaimonFactory;

impl CatalogFactory for PaimonFactory {
    fn kind(&self) -> CatalogType {
        CatalogType::Paimon
    }

    fn validate(&self, decl: &CatalogDecl, _deps: &CatalogDeps) -> Result<(), KrishivError> {
        check(decl).map(|_| ())
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let writes = check(decl)?;
        let uri = uri(decl)?;
        let stores = deps.stores.as_ref().ok_or_else(|| {
            invalid(
                decl,
                "uri",
                "this runtime opens no storage for its catalogs",
            )
        })?;
        let root = stores.open(&key_of(decl, "uri"), uri)?;
        // A local folder is named as it was resolved: a link in the uri names the same files.
        let written = if uri.starts_with('/') || uri.starts_with("file:") {
            format!("file:///{}", root.path)
        } else {
            uri.trim_end_matches('/').to_owned()
        };
        let files = PaimonFiles::opened(root.store, &root.path, written).ok_or_else(|| {
            invalid(
                decl,
                "uri",
                "the folder must be written as plain text, without percent encoding",
            )
        })?;
        Ok(Arc::new(DeclaredPaimon {
            name: decl.name.clone(),
            warehouse: PaimonWarehouse::new(files)?,
            writes,
            changes: AtomicU64::new(0),
        }))
    }
}

/// Checks a declaration without opening anything, and says whether it may write.
fn check(decl: &CatalogDecl) -> Result<bool, KrishivError> {
    let writes = writes(decl)?;
    let root = uri(decl)?;
    let authority = root.split_once("://").map_or("", |(_, rest)| {
        rest.split_once('/').map_or(rest, |(host, _)| host)
    });
    if authority.contains('@') && authority.contains(':') {
        return Err(invalid(
            decl,
            "uri",
            "a uri may not hold a user name and password",
        ));
    }
    if decl.warehouse.is_some() {
        return Err(invalid(
            decl,
            "warehouse",
            "the warehouse of a paimon catalog is its uri",
        ));
    }
    if decl.storage == CatalogStorage::Vended {
        return Err(invalid(
            decl,
            "storage",
            "a paimon warehouse folder gives out no storage credentials",
        ));
    }
    if decl.auth != CatalogAuth::None {
        return Err(invalid(
            decl,
            "auth",
            "a paimon warehouse is a folder, and storage credentials come from the fs.* keys",
        ));
    }
    Ok(writes)
}

fn invalid(decl: &CatalogDecl, field: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: "(not shown)".to_owned(),
        key: format!("\"{}\"", key_of(decl, field)),
        reason: reason.to_owned(),
    }
    .into()
}

fn uri(decl: &CatalogDecl) -> Result<&str, KrishivError> {
    decl.uri
        .as_deref()
        .ok_or_else(|| invalid(decl, "uri", "this catalog type needs a uri"))
}

/// Moves the catalog's epoch when a change ends, however it ends: a failed change may have written something.
struct Moves<'a>(&'a AtomicU64);

impl Drop for Moves<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }
}

#[derive(Debug)]
struct DeclaredPaimon {
    name: String,
    warehouse: PaimonWarehouse,
    writes: bool,
    changes: AtomicU64,
}

impl DeclaredPaimon {
    fn relation(&self, path: &[String]) -> String {
        let mut name = quoted(&self.name);
        for part in path {
            name.push('.');
            name.push_str(&quoted(part));
        }
        name
    }

    fn table(&self, id: &TableIdent) -> String {
        let mut path = id.namespace.clone();
        path.push(id.name.clone());
        self.relation(&path)
    }

    fn missing(&self, namespace: &[String]) -> KrishivError {
        SchemaNotFound {
            schema_name: self.relation(namespace),
        }
        .into()
    }

    fn exists_error(&self, id: &TableIdent) -> KrishivError {
        TableOrViewAlreadyExists {
            relation_name: self.table(id),
        }
        .into()
    }

    /// The one database a namespace names: a warehouse has no nested databases.
    async fn database<'n>(&self, namespace: &'n [String]) -> Result<Option<&'n str>, KrishivError> {
        let [database] = namespace else {
            return Ok(None);
        };
        Ok(self
            .warehouse
            .database_exists(database)
            .await?
            .then_some(database.as_str()))
    }

    async fn found(&self, id: &TableIdent) -> Result<bool, KrishivError> {
        let [database] = id.namespace.as_slice() else {
            return Ok(false);
        };
        self.warehouse.table_exists(database, &id.name).await
    }

    /// The table without its columns, which the session reads from the table's own schema files.
    fn meta(&self, database: &str, name: &str) -> TableMeta {
        TableMeta {
            ident: TableIdent {
                catalog: self.name.clone(),
                namespace: vec![database.to_owned()],
                name: name.to_owned(),
            },
            columns: Vec::new(),
            pin: None,
            canonical: Canonical::Current,
            kind: TableKind::Table,
            file_metadata: FileMetadata::None,
            column_comments: BTreeMap::new(),
        }
    }
}

impl CallerCatalog for DeclaredPaimon {
    fn epoch(&self) -> u64 {
        self.changes.load(Ordering::Acquire)
    }

    fn as_write(&self) -> Option<&dyn CallerWrite> {
        self.writes.then_some(self)
    }

    fn refresh<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(self.found(id))
    }

    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            let loaded = self.load_declared(caller, id, read, form).await?;
            Ok(loaded.map(|loaded| loaded.meta))
        })
    }

    fn list_namespaces<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        parent: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<Vec<String>>>, KrishivError>> {
        Box::pin(async move {
            if parent.is_empty() {
                let databases = self.warehouse.databases().await?;
                return Ok(Some(databases.into_iter().map(|name| vec![name]).collect()));
            }
            Ok(self.database(parent).await?.map(|_| Vec::new()))
        })
    }

    fn list_tables<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        Box::pin(async move {
            if namespace.is_empty() {
                return Ok(Some(Vec::new()));
            }
            match self.database(namespace).await? {
                Some(database) => Ok(Some(self.warehouse.tables(database).await?)),
                None => Ok(None),
            }
        })
    }

    fn load_declared<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        self.load_declared_with(caller, id, read, form, None)
    }

    fn load_declared_with<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
        _inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        Box::pin(async move {
            let [database] = id.namespace.as_slice() else {
                return Ok(None);
            };
            if form.temporary_only || !self.found(id).await? {
                return Ok(None);
            }
            // A write that names a branch is refused, never sent to the table's main line.
            if matches!(read, TableRead::WriteBranch(_)) {
                pin_without_time_travel(id, &read)?;
            }
            if read.pin().is_some() || matches!(read, TableRead::Spec(_)) {
                return Err(unsupported(format!(
                    "time travel on the Paimon table {} of a declared catalog",
                    self.table(id)
                )));
            }
            Ok(Some(
                LoadedDeclared::format(
                    self.meta(database, &id.name),
                    "paimon",
                    self.warehouse.table_location(database, &id.name),
                )
                .read_only(!self.writes),
            ))
        })
    }
}

impl CallerWrite for DeclaredPaimon {
    /// paimon-spark 2.1.1 keeps `NOT NULL` on columns and on struct fields.
    fn keeps_not_null(&self) -> bool {
        true
    }

    fn create_namespace<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
        info: NamespaceInfo,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let relation = self.relation(namespace);
            let [database] = namespace else {
                return Err(unsupported(format!(
                    "the nested schema {relation} in a paimon catalog"
                )));
            };
            // Refused rather than dropped: a folder has no place to keep them.
            if info.location.is_some() || info.comment.is_some() || !info.properties.is_empty() {
                return Err(unsupported(format!(
                    "CREATE SCHEMA {relation} with a location, a comment or properties in a paimon catalog"
                )));
            }
            let _moves = Moves(&self.changes);
            if self.warehouse.database_exists(database).await? {
                return Err(SchemaAlreadyExists {
                    schema_name: relation,
                }
                .into());
            }
            self.warehouse.create_database(database).await
        })
    }

    fn drop_namespace<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
        cascade: bool,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let Some(database) = self.database(namespace).await? else {
                return Err(self.missing(namespace));
            };
            let _moves = Moves(&self.changes);
            if !cascade && !self.warehouse.tables(database).await?.is_empty() {
                return Err(SchemaNotEmpty {
                    schema_name: self.relation(namespace),
                }
                .into());
            }
            self.warehouse.drop_database(database, cascade).await
        })
    }

    fn create_table<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        info: TableInfo,
        mode: CreateMode,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let id = info.ident.clone();
            let Some(database) = self.database(&id.namespace).await? else {
                return Err(self.missing(&id.namespace));
            };
            if self.found(&id).await? {
                return match mode {
                    CreateMode::IgnoreIfExists => Ok(false),
                    _ => Err(self.exists_error(&id)),
                };
            }
            let table = new_table(info, &self.table(&id))?;
            let _moves = Moves(&self.changes);
            match self.warehouse.create_table(database, &id.name, table).await {
                Ok(()) => Ok(true),
                // Another writer made it between the look and the write.
                Err(error) if error.error_class().name() == "TABLE_OR_VIEW_ALREADY_EXISTS" => {
                    match mode {
                        CreateMode::IgnoreIfExists => Ok(false),
                        _ => Err(self.exists_error(&id)),
                    }
                }
                Err(error) => Err(error),
            }
        })
    }

    fn drop_table<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        _purge: bool,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let [database] = id.namespace.as_slice() else {
                return Ok(false);
            };
            let _moves = Moves(&self.changes);
            self.warehouse.drop_table(database, &id.name).await
        })
    }
}

/// What `CREATE TABLE` asks for, in the connector's words. `relation` names the table in a refusal.
fn new_table(info: TableInfo, relation: &str) -> Result<NewPaimonTable, KrishivError> {
    let mut options = info.properties;
    let provider = options.remove("provider");
    if !provider.is_some_and(|name| name.eq_ignore_ascii_case("paimon")) {
        return Err(unsupported(format!(
            "creating {relation} without USING paimon: a paimon catalog holds Paimon tables only"
        )));
    }
    if info.location.is_some() {
        return Err(unsupported(format!(
            "CREATE TABLE {relation} with a LOCATION: the tables of a paimon catalog live in its warehouse"
        )));
    }
    let mut fields = Vec::with_capacity(info.columns.len());
    for column in &info.columns {
        let field: Field = column
            .data_type
            .to_arrow_field(&column.name, column.nullable);
        fields.push(match &column.char_varchar {
            Some(text) => {
                let mut metadata = field.metadata().clone();
                metadata.insert(CHAR_VARCHAR.to_owned(), text.clone());
                field.with_metadata(metadata)
            }
            None => field,
        });
    }
    Ok(NewPaimonTable {
        columns: ArrowSchema::new(fields),
        partition_columns: info.partition_columns,
        options,
        comment: info.comment,
    })
}
