// SPDX-License-Identifier: Apache-2.0
//! A declared Iceberg file-system catalog (`type = hadoop`, IF-2a PR 2, design `0.4-hms-glue.md` §6): the
//! warehouse layout of Spark's `HadoopCatalog` ([`crate::iceberg_hadoop`]), read with no catalog server.
//!
//! - **Declaration.** `warehouse` is an absolute path, `file:/path` or `file:///path` (Spark's alias:
//!   `spark.sql.catalog.<name>.type = hadoop` with its `warehouse`); in server mode it is under
//!   `krishiv.io.local.allowedRoots`. `option.write` is the only option; no `uri`, no `auth`, no vended storage. A
//!   warehouse on an object store is refused at startup: its reads need a store client the catalog does not have,
//!   and its commit needs an atomic create-if-absent of a name (use a `sql` or `iceberg-rest` catalog there).
//! - **Reads.** Each call walks the warehouse afresh (no cache), so another writer's commit is seen by the next
//!   query. Every directory and file is checked as what was opened against the location policy (embedded: any
//!   absolute path; server: under the allowed roots). The current metadata file is the one the version hint names
//!   or a later one, read as the SQL catalog reads it (capped, gzip or not) and opened through the Iceberg
//!   connector; `AS OF` clauses and `t.branch_x` names read another version
//!   (`iceberg_read.rs`), and metadata tables are refused.
//! - **Writes** need `option.write = true` (default `false`: refused at the capability check). A table loaded at its
//!   current version or at a branch then commits through [`super::hadoop_commit`]; one read at an older version never does. There is
//!   no `CREATE`, `DROP` or `ALTER` here.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_connectors_iceberg::{PointerStore, procedure as maintenance_procedure};
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{BoxFuture, NameForm, TableIdent, TableMeta};
use krishiv_plan::procedure::Procedure;
use krishiv_session::catalog_decl::{
    CatalogAuth, CatalogDecl, CatalogStorage, CatalogType, DeclMode,
};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, LoadedDeclared, ScanInputs,
};

use super::hadoop_commit::{HadoopPointerStore, HadoopProcedureTables};
use super::iceberg_read::{base_ident, describe, is_writable, write_branch};
use super::local_iceberg::{Found, MetadataReader, find_named, loaded};
use super::table::EmbeddedLocations;
use super::{key_of, unsupported, writes};
use crate::iceberg_hadoop::HadoopWarehouse;
use crate::location::{LocationPolicy, ServerLocations};

/// Builds `hadoop` catalogs over [`HadoopWarehouse`].
#[derive(Debug, Default, Clone, Copy)]
pub struct IcebergHadoopFactory;

fn invalid(decl: &CatalogDecl, field: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: format!("'{value}'"),
        key: format!("\"{}\"", key_of(decl, field)),
        reason: reason.to_owned(),
    }
    .into()
}

impl IcebergHadoopFactory {
    fn warehouse(
        decl: &CatalogDecl,
        deps: &CatalogDeps,
        policy: Arc<dyn LocationPolicy + Send + Sync>,
    ) -> Result<HadoopWarehouse, KrishivError> {
        if !matches!(decl.auth, CatalogAuth::None) {
            return Err(unsupported(format!(
                "authentication for the file-system catalog `{}`: its warehouse is local",
                decl.name
            )));
        }
        if decl.storage == CatalogStorage::Vended {
            return Err(unsupported(format!(
                "vended storage credentials for the file-system catalog `{}`",
                decl.name
            )));
        }
        let text = decl.warehouse.as_deref().unwrap_or_default();
        let warehouse = HadoopWarehouse::new(decl.name.clone(), text, policy)
            .map_err(|reason| invalid(decl, "warehouse", text, reason))?;
        let Some(root) = warehouse.local_root() else {
            return Err(unsupported(format!(
                "a file-system catalog on an object store (catalog `{}`): its tables are read from a local \
                 warehouse only, and the Iceberg spec deprecates its rename commit as unsafe on object stores; \
                 declare a `sql` (SQLite) or `iceberg-rest` catalog for tables on an object store",
                decl.name
            )));
        };
        if deps.mode == DeclMode::Server {
            let confined = root.to_str().is_some_and(|p| {
                ServerLocations::new(deps.local_roots.clone())
                    .check(&format!("file://{p}"))
                    .is_ok()
            });
            if !confined {
                return Err(invalid(
                    decl,
                    "warehouse",
                    text,
                    "a server opens a file-system catalog only under krishiv.io.local.allowedRoots",
                ));
            }
        }
        Ok(warehouse)
    }

    fn policy(deps: &CatalogDeps) -> Arc<dyn LocationPolicy + Send + Sync> {
        if deps.mode == DeclMode::Embedded {
            Arc::new(EmbeddedLocations::default())
        } else {
            Arc::new(ServerLocations::new(deps.local_roots.clone()))
        }
    }
}

impl CatalogFactory for IcebergHadoopFactory {
    fn kind(&self) -> CatalogType {
        CatalogType::Hadoop
    }

    fn validate(&self, decl: &CatalogDecl, deps: &CatalogDeps) -> Result<(), KrishivError> {
        writes(decl)?;
        Self::warehouse(decl, deps, Self::policy(deps)).map(|_| ())
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let policy = Self::policy(deps);
        let warehouse = Self::warehouse(decl, deps, Arc::clone(&policy))?;
        Ok(Arc::new(HadoopCatalog {
            inner: Arc::new(Inner {
                name: decl.name.clone(),
                warehouse,
                policy,
                max_metadata_bytes: deps.max_response_bytes,
            }),
            epoch: Arc::new(AtomicU64::new(0)),
            writes: writes(decl)?,
        }))
    }
}

/// A declared file-system catalog (module docs).
#[derive(Debug)]
pub(crate) struct HadoopCatalog {
    inner: Arc<Inner>,
    /// Moved by `REFRESH TABLE` and by a commit, so plans that read a table are analyzed again.
    epoch: Arc<AtomicU64>,
    /// `option.write`.
    writes: bool,
}

/// What the blocking calls share.
pub(super) struct Inner {
    pub(super) name: String,
    pub(super) warehouse: HadoopWarehouse,
    pub(super) policy: Arc<dyn LocationPolicy + Send + Sync>,
    max_metadata_bytes: u64,
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HadoopCatalog")
            .field("name", &self.name)
            .field("warehouse", &self.warehouse)
            .finish_non_exhaustive()
    }
}

impl Inner {
    pub(super) fn relation(&self, namespace: &[String], name: &str) -> String {
        std::iter::once(self.name.as_str())
            .chain(namespace.iter().map(String::as_str))
            .chain(std::iter::once(name))
            .map(super::quoted)
            .collect::<Vec<_>>()
            .join(".")
    }

    /// Table `name` of `namespace` with its current metadata, or `None` when there is no such table.
    pub(super) fn find(
        &self,
        namespace: &[String],
        name: &str,
    ) -> Result<Option<Found>, KrishivError> {
        let Some(current) = self.warehouse.current(namespace, name)? else {
            return Ok(None);
        };
        let relation = self.relation(namespace, name);
        let location = format!("file://{}", current.path.display());
        let metadata = MetadataReader {
            catalog: &self.name,
            kind: "file-system catalog",
            policy: &*self.policy,
            max_bytes: self.max_metadata_bytes,
        }
        .read(&location, &relation)?;
        Ok(Some(Found {
            metadata,
            metadata_location: location,
        }))
    }
}

impl HadoopCatalog {
    /// Runs `call` on the blocking pool (the file system blocks); outside a runtime, here.
    async fn blocking<T: Send + 'static>(
        &self,
        call: impl FnOnce(&Inner) -> Result<T, KrishivError> + Send + 'static,
    ) -> Result<T, KrishivError> {
        let inner = Arc::clone(&self.inner);
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => handle
                .spawn_blocking(move || call(&inner))
                .await
                .map_err(|e| {
                    KrishivError::from(krishiv_common::error::InternalError {
                        message: format!("a file-system catalog call did not finish: {e}"),
                    })
                })?,
            Err(_) => call(&inner),
        }
    }
}

impl CallerCatalog for HadoopCatalog {
    fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    fn base_table(&self, id: &TableIdent) -> Option<TableIdent> {
        base_ident(id)
    }

    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            Ok(self
                .load_declared(caller, id, read, form)
                .await?
                .map(|l| l.meta))
        })
    }

    fn load_declared<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        Box::pin(async move {
            // No temporary relation lives here, and a table needs a namespace.
            if form.temporary_only || id.namespace.is_empty() {
                return Ok(None);
            }
            let asked = id.clone();
            let Some(named) = self
                .blocking(move |c| {
                    find_named(&c.name, &asked, |namespace, name| c.find(namespace, name))
                })
                .await?
            else {
                return Ok(None);
            };
            let Some((meta, spec)) = describe(
                &self.inner.name,
                &named.namespace,
                &named.name,
                &named.found.metadata,
                caller.profile,
                named.selector,
                &read,
            )?
            else {
                return Ok(None);
            };
            let pointer = (self.writes && is_writable(&meta, &read)).then(|| {
                Arc::new(HadoopPointerStore::new(
                    Arc::clone(&self.inner),
                    &named.namespace,
                    &named.name,
                    Arc::clone(&self.epoch),
                )) as Arc<dyn PointerStore>
            });
            let relation = self.inner.relation(&named.namespace, &named.name);
            let branch = write_branch(&meta, &read);
            Ok(Some(loaded(
                meta,
                spec,
                named.found,
                relation,
                "the Iceberg file-system catalog table",
                pointer,
                branch,
            )))
        })
    }

    fn load_procedure<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        inputs: ScanInputs,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<Arc<dyn Procedure>>, KrishivError>> {
        let tables = Arc::new(HadoopProcedureTables {
            inner: Arc::clone(&self.inner),
            epoch: Arc::clone(&self.epoch),
            writes: self.writes,
            inputs,
            registrations: Mutex::new(Vec::new()),
        });
        Box::pin(async move { Ok(maintenance_procedure(name, tables)) })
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
                .blocking(move |c| c.warehouse.current(&namespace, &name))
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
        Box::pin(self.blocking(move |c| c.warehouse.list_namespaces(&parent)))
    }

    fn list_tables<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        let namespace = namespace.to_vec();
        Box::pin(self.blocking(move |c| c.warehouse.list_tables(&namespace)))
    }
}
