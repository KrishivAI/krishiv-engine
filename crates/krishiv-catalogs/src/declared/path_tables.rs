// SPDX-License-Identifier: Apache-2.0
//! Iceberg tables opened by the path of their directory (`spark.read.format("iceberg").load(path)`), without a declared catalog:
//! [`PathCatalog`], whose table names are qualified paths.
//!
//! The caller is authorized for one directory, and a table's metadata is input: it may name files anywhere. Every
//! file of the table (hint, metadata, manifests, data, deletes) therefore has to lie in the directory the caller named,
//! compared by whole path components, as written and with links resolved ([`TableRoot`]). A location the metadata claims
//! for the table widens nothing.

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use krishiv_common::error::{InternalError, KrishivCatalogTableUnsupported, KrishivError};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_iceberg::PointerStore;
use krishiv_exec::files::{LocatedPath, PathLocator};
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::{BoxFuture, NameForm, TableIdent, TableMeta};
use krishiv_session::catalog_registry::{CallerCatalog, CatalogCaller, LoadedDeclared, ScanInputs};

use super::local_iceberg::{Found, MetadataReader, loaded_within};
use super::path_commit::PathPointerStore;
use super::path_objects::{ObjectPointerStore, ProvenStores, find as find_object};
use super::quoted;
use crate::iceberg_hadoop::HadoopWarehouse;
use crate::location::{LocationPolicy, LocationRule, check_location};
use crate::opened::failure;

/// The local path of `location` (`file:/p` or `file:///p`), `None` for any other form.
fn local_path(location: &str) -> Option<&Path> {
    let rest = location
        .get(..5)
        .filter(|p| p.eq_ignore_ascii_case("file:"))
        .and_then(|_| location.get(5..))?;
    let path = rest.strip_prefix("//").unwrap_or(rest);
    path.starts_with('/').then(|| Path::new(path))
}

/// Whether `path` starts with a URI scheme other than `file`.
fn has_other_scheme(path: &str) -> bool {
    path.split_once(':').is_some_and(|(scheme, _)| {
        !scheme.is_empty() && !scheme.contains('/') && !scheme.eq_ignore_ascii_case("file")
    })
}

/// `path` with links resolved: its deepest part that exists, then the rest as written. `None` when a part is there but
/// cannot be resolved, such as a link to a missing file: creating it would follow the link.
fn resolve(path: &Path) -> Option<PathBuf> {
    let mut missing = Vec::new();
    let mut at = path;
    loop {
        if let Ok(real) = at.canonicalize() {
            return Some(missing.into_iter().rev().fold(real, |p, part| p.join(part)));
        }
        let absent = at
            .symlink_metadata()
            .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound);
        if !absent {
            return None;
        }
        missing.push(at.file_name()?.to_owned());
        at = at.parent()?;
    }
}

/// What every file of a table opened by its path is confined to.
pub(super) trait Root: LocationPolicy + std::fmt::Debug + Send + Sync {
    /// Whether `location` is the root itself.
    fn is_at(&self, location: &str) -> bool;
}

/// The directory a table was opened by. As a [`LocationPolicy`] it accepts the local files in it and nothing else.
#[derive(Debug)]
struct TableRoot {
    /// As the caller named it.
    written: PathBuf,
    /// With links resolved.
    canonical: PathBuf,
}

impl TableRoot {
    /// The root at the directory `written`.
    ///
    /// # Errors
    /// The file system's, `NotFound` for a missing directory included.
    fn open(written: &Path) -> std::io::Result<Self> {
        Ok(Self {
            written: written.to_path_buf(),
            canonical: written.canonicalize()?,
        })
    }
}

impl Root for TableRoot {
    fn is_at(&self, location: &str) -> bool {
        local_path(location).is_some_and(|p| resolve(p).as_ref() == Some(&self.canonical))
    }
}

impl LocationPolicy for TableRoot {
    fn check(&self, location: &str) -> Result<(), LocationRule> {
        let path = local_path(location).ok_or(LocationRule::OutsideTableRoot)?;
        if path.components().any(|c| c == Component::ParentDir) {
            return Err(LocationRule::PathEscape);
        }
        // The text first: whether a path outside exists is not looked up.
        if !path.starts_with(&self.written) && !path.starts_with(&self.canonical) {
            return Err(LocationRule::OutsideTableRoot);
        }
        if resolve(path).is_some_and(|p| p.starts_with(&self.canonical)) {
            Ok(())
        } else {
            Err(LocationRule::OutsideTableRoot)
        }
    }
}

/// The table's directory, inside what the server allows at all.
pub(super) struct RootedPolicy {
    root: Arc<dyn Root>,
    inner: Arc<dyn LocationPolicy + Send + Sync>,
}

impl RootedPolicy {
    /// `root`, inside `inner`.
    pub(super) fn new(root: Arc<dyn Root>, inner: Arc<dyn LocationPolicy + Send + Sync>) -> Self {
        Self { root, inner }
    }
}

impl std::fmt::Debug for RootedPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RootedPolicy")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl LocationPolicy for RootedPolicy {
    fn check(&self, location: &str) -> Result<(), LocationRule> {
        self.root.check(location)?;
        self.inner.check(location)
    }
}

/// The path placement of one table's scan: refuses every file outside the table's directory.
#[derive(Debug)]
pub(super) struct RootedPaths {
    inner: Arc<dyn PathLocator>,
    root: Arc<dyn Root>,
    catalog: String,
    relation: String,
}

impl RootedPaths {
    /// `inner`, confined to `root`, for the table errors name `relation`.
    pub(super) fn new(
        inner: Arc<dyn PathLocator>,
        root: Arc<dyn Root>,
        catalog: &str,
        relation: &str,
    ) -> Self {
        Self {
            inner,
            root,
            catalog: catalog.to_owned(),
            relation: relation.to_owned(),
        }
    }

    fn check(&self, location: &str) -> Result<(), KrishivError> {
        check_location(&self.catalog, &self.relation, location, &*self.root)
    }

    /// Refuses an object-store URL as written, before a store is built for it.
    fn check_written(&self, path: &str) -> Result<(), KrishivError> {
        if has_other_scheme(path) {
            self.check(path)?;
        }
        Ok(())
    }
}

impl PathLocator for RootedPaths {
    fn locate(&self, path: &str) -> Result<LocatedPath, KrishivError> {
        self.check_written(path)?;
        let at = self.inner.locate(path)?;
        self.check(&at.display)?;
        Ok(at)
    }

    fn locate_with_options(
        &self,
        path: &str,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<LocatedPath, KrishivError> {
        self.check_written(path)?;
        let at = self.inner.locate_with_options(path, options)?;
        self.check(&at.display)?;
        Ok(at)
    }

    fn qualified_display(&self, path: &str) -> Result<String, KrishivError> {
        self.check_written(path)?;
        let display = self.inner.qualified_display(path)?;
        self.check(&display)?;
        Ok(display)
    }
}

/// The catalog of the tables opened by path. A table's name is its directory's qualified path (`file:/a/b`) in the
/// empty namespace; it lists nothing. It writes to a table that exists only when the cluster's configuration allows it
/// (`krishiv.iceberg.pathTables.writes`).
pub(super) struct PathCatalog {
    name: String,
    policy: Arc<dyn LocationPolicy + Send + Sync>,
    max_metadata_bytes: u64,
    /// Moved by `invalidate`, so plans that read a table are analyzed again.
    epoch: Arc<AtomicU64>,
    writes: bool,
    /// The stores a conditional put was proved on.
    proven: ProvenStores,
}

impl std::fmt::Debug for PathCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PathCatalog")
            .field("name", &self.name)
            .field("writes", &self.writes)
            .finish_non_exhaustive()
    }
}

impl PathCatalog {
    /// The catalog the session registers as `name`; `policy` is what the deployment lets a local table be read from,
    /// `writes` whether tables can be written.
    pub(super) fn new(
        name: &str,
        policy: Arc<dyn LocationPolicy + Send + Sync>,
        max_metadata_bytes: u64,
        writes: bool,
    ) -> Self {
        Self {
            name: name.to_owned(),
            policy,
            max_metadata_bytes,
            epoch: Arc::new(AtomicU64::new(0)),
            writes,
            proven: ProvenStores::default(),
        }
    }
}

/// A table found at a path.
struct PathTable {
    found: Found,
    /// What its files are confined to.
    root: Arc<dyn Root>,
    /// The table's directory, as the warehouse its versions are read and committed through.
    warehouse: HadoopWarehouse,
    /// `root`, inside what the server allows.
    policy: Arc<dyn LocationPolicy + Send + Sync>,
}

/// Finds the table at the directory `path`. `None` when there is
/// no table there. Blocks on the file system.
fn find(
    catalog: &str,
    path: &str,
    policy: Arc<dyn LocationPolicy + Send + Sync>,
    max_bytes: u64,
) -> Result<Option<PathTable>, KrishivError> {
    let relation = quoted(path);
    if has_other_scheme(path) {
        return Err(KrishivCatalogTableUnsupported {
            catalog: quoted(catalog),
            relation_name: relation,
            feature: "opening an Iceberg table on an object store by its path outside a query"
                .to_owned(),
        }
        .into());
    }
    let Some(written) = local_path(path) else {
        return Ok(None);
    };
    // Before the directory is touched: a path the server does not serve is not told to exist or not.
    check_location(catalog, &relation, path, &*policy)?;
    let root: Arc<dyn Root> = match TableRoot::open(written) {
        Ok(root) => Arc::new(root),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            return Ok(None);
        }
        Err(e) => {
            return Err(failure(
                catalog,
                &relation,
                format!("its directory cannot be opened ({})", e.kind()),
            ));
        }
    };
    let policy: Arc<dyn LocationPolicy + Send + Sync> =
        Arc::new(RootedPolicy::new(Arc::clone(&root), policy));
    let warehouse = HadoopWarehouse::new(catalog, path, Arc::clone(&policy))
        .map_err(|reason| failure(catalog, &relation, reason.to_owned()))?;
    let Some(current) = warehouse.current_at_root(&relation)? else {
        return Ok(None);
    };
    let metadata_location = format!("file://{}", current.path.display());
    let metadata = MetadataReader {
        catalog,
        kind: "table path",
        policy: &*policy,
        max_bytes,
    }
    .read(&metadata_location, &relation)?;
    Ok(Some(PathTable {
        found: Found {
            metadata,
            metadata_location,
        },
        root,
        warehouse,
        policy,
    }))
}

impl CallerCatalog for PathCatalog {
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
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        version: Option<TableVersion>,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        Box::pin(async move {
            if form.temporary_only || !id.namespace.is_empty() {
                return Ok(None);
            }
            let (catalog, path) = (self.name.clone(), id.name.clone());
            let (policy, max) = (Arc::clone(&self.policy), self.max_metadata_bytes);
            let call = move || find(&catalog, &path, policy, max);
            let found = match tokio::runtime::Handle::try_current() {
                Ok(handle) => handle.spawn_blocking(call).await.map_err(|e| {
                    KrishivError::from(InternalError {
                        message: format!("opening a table by its path did not finish: {e}"),
                    })
                })??,
                Err(_) => call()?,
            };
            let Some(table) = found else {
                return Ok(None);
            };
            // A pinned version is read, never written.
            let pointer = (self.writes && version.is_none()).then(|| {
                Arc::new(PathPointerStore::new(
                    &self.name,
                    quoted(&id.name),
                    table.warehouse,
                    table.policy,
                    Arc::clone(&self.epoch),
                )) as Arc<dyn PointerStore>
            });
            loaded_within(
                &self.name,
                id,
                version,
                table.found,
                quoted(&id.name),
                "the Iceberg table opened by its path",
                pointer,
                Some(table.root),
            )
            .map(Some)
        })
    }

    fn load_declared_with<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        version: Option<TableVersion>,
        form: NameForm,
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        // An object store is reached through the query's own stores and credentials.
        let Some(inputs) = inputs.filter(|_| has_other_scheme(&id.name)) else {
            return self.load_declared(caller, id, version, form);
        };
        Box::pin(async move {
            if form.temporary_only || !id.namespace.is_empty() {
                return Ok(None);
            }
            let (policy, max) = (Arc::clone(&self.policy), self.max_metadata_bytes);
            let Some(table) = find_object(&self.name, &id.name, policy, max, &inputs).await? else {
                return Ok(None);
            };
            // A pinned version is read, never written.
            let pointer = (self.writes && version.is_none()).then(|| {
                Arc::new(ObjectPointerStore::new(
                    &table,
                    Arc::clone(&self.epoch),
                    Arc::clone(&self.proven),
                )) as Arc<dyn PointerStore>
            });
            loaded_within(
                &self.name,
                id,
                version,
                table.found,
                quoted(&id.name),
                "the Iceberg table opened by its path",
                pointer,
                Some(table.root),
            )
            .map(Some)
        })
    }

    fn invalidate(&self, _caller: &CatalogCaller, _id: &TableIdent) {
        self.epoch.fetch_add(1, Ordering::SeqCst);
    }
}
