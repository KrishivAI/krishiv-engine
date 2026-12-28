// SPDX-License-Identifier: Apache-2.0
//! A declared Iceberg SQL catalog (`type = sql`, IF-2a PR 1): Iceberg's JDBC catalog on a SQLite file
//! ([`crate::iceberg_sql`]), the file PyIceberg's `SqlCatalog` and Java's `JdbcCatalog` open with the same `uri`.
//!
//! - **Declaration.** `uri` is `sqlite:///path` (SQLAlchemy's form) or `jdbc:sqlite:path` (Java's); in server mode the
//!   path is absolute and under `krishiv.io.local.allowedRoots`. `option.catalogName` is the `catalog_name` the rows
//!   carry (default: the declared name, what PyIceberg and Spark write for a catalog of that name). No `auth`, no
//!   vended storage: the file is local.
//! - **The file** is opened on the first call (made with the two tables when missing), not at startup, so a missing
//!   directory fails the query that used it and the next query tries again. Every call reads the file afresh, so a
//!   commit by PyIceberg is seen by the next query; there is no metadata cache.
//! - **Metadata.** A table's current metadata file is read from the local disk (an absolute path, `file:/` or
//!   `file:///`) or from an object store with the query's I/O; a load outside a query has none and refuses such a
//!   table (`KRISHIV_UNSUPPORTED_FEATURE`). The location policy checks it first (embedded: any absolute path; server:
//!   under the allowed roots; an object store as for a remote catalog). `krishiv.catalog.maxMetadataBytes` caps the
//!   file, and the document a gzip one (`write.metadata.compression-codec = gzip`) holds. Its schema becomes the columns and the snapshot read the version, as for a REST
//!   catalog; `VERSION AS OF` reads an older snapshot.
//! - **Reads** go through the Iceberg connector with the query's I/O and path placement.
//! - **Writes** need `option.write = true` (default `false`: the tables are read-only). The connector writes the next
//!   metadata file and the catalog moves the table's row to it (`sql_commit`). A table read at an older version
//!   takes no write.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use krishiv_common::error::{KrishivCatalogFailure, KrishivError, KrishivInvalidConfigValue};
use krishiv_connectors_iceberg::pointer_store::PointerStore;
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::{BoxFuture, NameForm, TableIdent, TableMeta};
use krishiv_session::catalog_decl::{
    CatalogAuth, CatalogDecl, CatalogStorage, CatalogType, DeclMode,
};
use krishiv_session::catalog_registry::{
    CallerCatalog, CallerWrite, CatalogCaller, CatalogDeps, CatalogFactory, LoadedDeclared,
    ScanInputs,
};

use super::local_iceberg::{Found, MetadataReader, as_uri, is_local, loaded, read_remote};
use super::sql_commit::SqlPointerStore;
use super::table::EmbeddedLocations;
use super::{key_of, quoted, unsupported, writes};
use crate::iceberg_sql::{IcebergSqlCatalog, TableEntry, sqlite_path};
use crate::location::{LocationPolicy, ServerLocations, check_location};

/// Builds `sql` catalogs (also spelled `sqlite`) over [`IcebergSqlCatalog`].
#[derive(Debug, Default, Clone, Copy)]
pub struct IcebergSqlFactory;

/// The file and the row name a declaration names.
struct Target {
    path: PathBuf,
    catalog_name: String,
}

fn invalid(decl: &CatalogDecl, field: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: format!("'{value}'"),
        key: format!("\"{}\"", key_of(decl, field)),
        reason: reason.to_owned(),
    }
    .into()
}

/// What an error calls a table of this catalog.
pub(super) const SQL_TABLE: &str = "the Iceberg SQL catalog table";

impl IcebergSqlFactory {
    fn target(decl: &CatalogDecl, deps: &CatalogDeps) -> Result<Target, KrishivError> {
        if !matches!(decl.auth, CatalogAuth::None) {
            return Err(unsupported(format!(
                "authentication for the SQL catalog `{}`: its file is local",
                decl.name
            )));
        }
        if decl.storage == CatalogStorage::Vended {
            return Err(unsupported(format!(
                "vended storage credentials for the SQL catalog `{}`",
                decl.name
            )));
        }
        let uri = decl.uri.as_deref().unwrap_or_default();
        let path = sqlite_path(uri).map_err(|reason| invalid(decl, "uri", uri, reason))?;
        if deps.mode == DeclMode::Server {
            let confined = path.is_absolute()
                && path.to_str().is_some_and(|p| {
                    ServerLocations::new(deps.local_roots.clone())
                        .check(&format!("file://{p}"))
                        .is_ok()
                });
            if !confined {
                return Err(invalid(
                    decl,
                    "uri",
                    uri,
                    "a server opens a SQL catalog file only at an absolute path under krishiv.io.local.allowedRoots",
                ));
            }
        }
        let catalog_name = match decl.options.get("catalogName").map(|v| v.trim()) {
            None => decl.name.clone(),
            Some("") => {
                return Err(invalid(
                    decl,
                    "option.catalogName",
                    "",
                    "the catalog_name of the rows cannot be empty",
                ));
            }
            Some(name) => name.to_owned(),
        };
        Ok(Target { path, catalog_name })
    }
}

impl CatalogFactory for IcebergSqlFactory {
    fn kind(&self) -> CatalogType {
        CatalogType::Sqlite
    }

    fn validate(&self, decl: &CatalogDecl, deps: &CatalogDeps) -> Result<(), KrishivError> {
        writes(decl)?;
        Self::target(decl, deps).map(|_| ())
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let target = Self::target(decl, deps)?;
        let policy: Arc<dyn LocationPolicy + Send + Sync> = if deps.mode == DeclMode::Embedded {
            Arc::new(EmbeddedLocations::default())
        } else {
            Arc::new(ServerLocations::new(deps.local_roots.clone()))
        };
        Ok(Arc::new(SqlCatalog {
            inner: Arc::new(Inner {
                name: decl.name.clone(),
                target,
                warehouse: decl.warehouse.clone(),
                file: Mutex::new(None),
                policy,
                max_metadata_bytes: deps.max_response_bytes,
            }),
            epoch: Arc::new(AtomicU64::new(0)),
            writes: writes(decl)?,
        }))
    }
}

/// A declared SQL catalog (module docs).
#[derive(Debug)]
pub(crate) struct SqlCatalog {
    pub(super) inner: Arc<Inner>,
    /// Moved by `REFRESH TABLE`, a commit and the DDL, so plans that read a table are analyzed again.
    pub(super) epoch: Arc<AtomicU64>,
    /// `option.write`.
    writes: bool,
}

/// What the blocking calls share.
pub(super) struct Inner {
    pub(super) name: String,
    target: Target,
    /// The declaration's `warehouse`: where new tables go.
    pub(super) warehouse: Option<String>,
    /// The file, once opened.
    file: Mutex<Option<Arc<IcebergSqlCatalog>>>,
    policy: Arc<dyn LocationPolicy + Send + Sync>,
    max_metadata_bytes: u64,
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlCatalog")
            .field("name", &self.name)
            .field("catalog_name", &self.target.catalog_name)
            .finish_non_exhaustive()
    }
}

/// Whether `e` is the refusal `class`, which a lookup answers as "not there".
pub(super) fn is(e: &KrishivError, class: &str) -> bool {
    e.error_class().name() == class
}

/// Whether `namespace` can be stored at all; one that cannot is not there.
pub(super) fn storable(namespace: &[String]) -> bool {
    !namespace.is_empty() && namespace.iter().all(|l| !l.is_empty() && !l.contains('.'))
}

/// A table's row, as far as the blocking half reads it.
enum Row {
    /// The metadata file is on the local disk and was read.
    Local(Box<Found>),
    /// The metadata file is on an object store, at this location, which passed the policy: a query reads it.
    Remote(String),
}

impl Inner {
    pub(super) fn relation(&self, namespace: &[String], name: &str) -> String {
        std::iter::once(self.name.as_str())
            .chain(namespace.iter().map(String::as_str))
            .chain(std::iter::once(name))
            .map(quoted)
            .collect::<Vec<_>>()
            .join(".")
    }

    /// The catalog over the file, opened on the first call that succeeds.
    pub(super) fn file(&self) -> Result<Arc<IcebergSqlCatalog>, KrishivError> {
        let mut file = self.file.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(open) = &*file {
            return Ok(Arc::clone(open));
        }
        let open = Arc::new(IcebergSqlCatalog::open(
            self.name.clone(),
            self.target.catalog_name.clone(),
            &self.target.path,
        )?);
        *file = Some(Arc::clone(&open));
        Ok(open)
    }

    /// Table `name` of `namespace`, or `None` when there is no such table.
    fn find(&self, namespace: &[String], name: &str) -> Result<Option<Row>, KrishivError> {
        if !storable(namespace) {
            return Ok(None);
        }
        let entry = match self.file()?.load_table(namespace, name) {
            Ok(entry) => entry,
            Err(e) if is(&e, "TABLE_OR_VIEW_NOT_FOUND") => return Ok(None),
            Err(e) => return Err(e),
        };
        let location = self.metadata_location(entry, namespace, name)?;
        let relation = self.relation(namespace, name);
        if !is_local(&location) {
            self.check_location(&location, &relation)?;
            return Ok(Some(Row::Remote(location)));
        }
        let metadata = self.read_metadata(&location, &relation)?;
        Ok(Some(Row::Local(Box::new(Found {
            metadata,
            metadata_location: location,
        }))))
    }

    /// Where the metadata of table `name`, whose row is `entry`, is.
    pub(super) fn metadata_location(
        &self,
        entry: TableEntry,
        namespace: &[String],
        name: &str,
    ) -> Result<String, KrishivError> {
        entry.metadata_location.ok_or_else(|| {
            self.failure(
                &self.relation(namespace, name),
                "the catalog file names no metadata file for the table".to_owned(),
            )
        })
    }

    /// A failure of the catalog itself at `relation`.
    pub(super) fn failure(&self, relation: &str, reason: String) -> KrishivError {
        KrishivCatalogFailure {
            catalog: quoted(&self.name),
            relation_name: relation.to_owned(),
            reason,
        }
        .into()
    }

    /// Refuses a location the policy refuses, a bare absolute path read as a `file:` URI.
    pub(super) fn check_location(
        &self,
        location: &str,
        relation: &str,
    ) -> Result<(), KrishivError> {
        check_location(&self.name, relation, &as_uri(location), &*self.policy)
    }

    /// The metadata document at `location`, a local file (module docs).
    fn read_metadata(
        &self,
        location: &str,
        relation: &str,
    ) -> Result<krishiv_connectors_iceberg::IcebergMetadata, KrishivError> {
        MetadataReader {
            catalog: &self.name,
            kind: "SQL catalog",
            policy: &*self.policy,
            max_bytes: self.max_metadata_bytes,
        }
        .read(location, relation)
    }
}

impl SqlCatalog {
    /// Runs `call` on the blocking pool (SQLite and the metadata read block); outside a runtime, here.
    pub(super) async fn blocking<T: Send + 'static>(
        &self,
        call: impl FnOnce(&Inner) -> Result<T, KrishivError> + Send + 'static,
    ) -> Result<T, KrishivError> {
        let inner = Arc::clone(&self.inner);
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => handle
                .spawn_blocking(move || call(&inner))
                .await
                .map_err(|_| unsupported("a SQL catalog call that did not finish".to_owned()))?,
            Err(_) => call(&inner),
        }
    }
}

impl CallerCatalog for SqlCatalog {
    fn as_write(&self) -> Option<&dyn CallerWrite> {
        self.writes.then_some(self)
    }

    fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        version: Option<TableVersion>,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            Ok(self
                .load_declared(caller, id, version, form)
                .await?
                .map(|l| l.meta))
        })
    }

    fn load_declared<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        version: Option<TableVersion>,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        self.load_declared_with(caller, id, version, form, None)
    }

    fn load_declared_with<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        version: Option<TableVersion>,
        form: NameForm,
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        Box::pin(async move {
            // No temporary relation lives here, and a table needs a namespace.
            if form.temporary_only || id.namespace.is_empty() {
                return Ok(None);
            }
            let (namespace, name) = (id.namespace.clone(), id.name.clone());
            let Some(row) = self.blocking(move |c| c.find(&namespace, &name)).await? else {
                return Ok(None);
            };
            let relation = self.inner.relation(&id.namespace, &id.name);
            let found = match (row, inputs) {
                (Row::Local(found), _) => *found,
                (Row::Remote(location), Some(inputs)) => read_remote(location, &inputs).await?,
                (Row::Remote(_), None) => {
                    return Err(unsupported(format!(
                        "describing {relation} outside a query: its metadata file is on an object store"
                    )));
                }
            };
            // Only the current version takes a write.
            let committer = (self.writes && version.is_none()).then(|| {
                Arc::new(SqlPointerStore {
                    catalog: Arc::clone(&self.inner),
                    namespace: id.namespace.clone(),
                    table: id.name.clone(),
                    relation: relation.clone(),
                    epoch: Arc::clone(&self.epoch),
                }) as Arc<dyn PointerStore>
            });
            loaded(
                &self.inner.name,
                id,
                version,
                found,
                relation,
                SQL_TABLE,
                committer,
            )
            .map(Some)
        })
    }

    fn invalidate(&self, _caller: &CatalogCaller, _id: &TableIdent) {
        self.epoch.fetch_add(1, Ordering::SeqCst);
    }

    fn refresh<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            self.invalidate(caller, id);
            let (namespace, name) = (id.namespace.clone(), id.name.clone());
            if namespace.is_empty() {
                return Ok(false);
            }
            Ok(self
                .blocking(move |c| c.find(&namespace, &name))
                .await?
                .is_some())
        })
    }

    fn list_namespaces<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        parent: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<Vec<String>>>, KrishivError>> {
        let parent = parent.to_vec();
        Box::pin(self.blocking(move |c| {
            if !parent.is_empty() && !storable(&parent) {
                return Ok(None);
            }
            match c.file()?.list_namespaces(&parent) {
                Ok(found) => Ok(Some(found)),
                Err(e) if is(&e, "SCHEMA_NOT_FOUND") => Ok(None),
                Err(e) => Err(e),
            }
        }))
    }

    fn list_tables<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        let namespace = namespace.to_vec();
        Box::pin(self.blocking(move |c| {
            if !storable(&namespace) {
                return Ok(None);
            }
            match c.file()?.list_tables(&namespace) {
                Ok(found) => Ok(Some(found)),
                Err(e) if is(&e, "SCHEMA_NOT_FOUND") => Ok(None),
                Err(e) => Err(e),
            }
        }))
    }
}
