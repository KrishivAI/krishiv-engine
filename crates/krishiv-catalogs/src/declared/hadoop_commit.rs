// SPDX-License-Identifier: Apache-2.0
//! Writes to the tables of a declared file-system catalog (`type = hadoop` with `option.write = true`):
//! [`HadoopPointerStore`], the connector's [`PointerStore`] over [`HadoopWarehouse::commit`], and
//! [`HadoopProcedureTables`], the tables its maintenance procedures open.
//!
//! - **The pointer** is the current `v<N>.metadata.json`, found afresh on every call. A swap gives the metadata file
//!   the connector staged the name of the next version, which one writer only can take.
//! - **Refused** before anything changes: a commit that moves the table's location, one that sets
//!   `write.metadata.path` (the next version would be looked for in a directory no reader opens), and a staged file
//!   with compressed metadata, whose name the plain `v<N>.metadata.json` would misstate.
//! - **Unknown outcomes** (an I/O error of the link that may have taken effect, a task that did not finish) are
//!   reported as such, so the connector probes the table and deletes nothing.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use krishiv_common::error::{KrishivError, KrishivIcebergProcedureTableNotFound};
use krishiv_connectors_iceberg::{
    IcebergTable, Pointer, PointerStore, ProcedureTables, Proposed, SiblingLocations,
    StorageRegistration, SwapOutcome,
};
use krishiv_plan::analyzer::BoxFuture;
use krishiv_session::catalog_registry::ScanInputs;

use super::hadoop::Inner;
use super::local_iceberg::as_uri;
use super::table::split_name;
use super::unsupported;
use crate::iceberg_hadoop::HadoopCommit;
use crate::location::check_location;
use crate::opened::failure;

/// The table property that moves the metadata files of other catalogs' tables.
pub(super) const METADATA_PATH: &str = "write.metadata.path";

/// The metadata pointer of one table of a file-system catalog (module docs).
#[derive(Clone)]
pub(super) struct HadoopPointerStore {
    inner: Arc<Inner>,
    namespace: Vec<String>,
    table: String,
    relation: String,
    /// The catalog's epoch: moved when a swap may have changed the table.
    epoch: Arc<AtomicU64>,
}

impl HadoopPointerStore {
    pub(super) fn new(
        inner: Arc<Inner>,
        namespace: &[String],
        table: &str,
        epoch: Arc<AtomicU64>,
    ) -> Self {
        Self {
            relation: inner.relation(namespace, table),
            inner,
            namespace: namespace.to_vec(),
            table: table.to_owned(),
            epoch,
        }
    }

    fn failure(&self, reason: String) -> KrishivError {
        failure(&self.inner.name, &self.relation, reason)
    }
}

impl fmt::Debug for HadoopPointerStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HadoopPointerStore")
            .field("relation", &self.relation)
            .finish_non_exhaustive()
    }
}

/// The file name a metadata location ends with.
pub(super) fn file_name(location: &str) -> &str {
    location.rsplit('/').next().unwrap_or_default()
}

/// Why a table kept in one directory (this catalog's, or one opened by its path) cannot commit `new`, if it cannot.
pub(super) fn refusal(new: &Proposed<'_>) -> Option<&'static str> {
    if new.metadata.location().trim_end_matches('/') != new.base.location().trim_end_matches('/') {
        return Some("a file-system table cannot be moved to another location");
    }
    if new.metadata.properties().contains_key(METADATA_PATH) {
        return Some(
            "a file-system table keeps its metadata in its own directory: \
             write.metadata.path cannot be set",
        );
    }
    if file_name(new.location).ends_with(".gz.metadata.json") {
        return Some(
            "compressed metadata files are not written for a file-system table: \
             unset write.metadata.compression-codec",
        );
    }
    None
}

#[async_trait]
impl PointerStore for HadoopPointerStore {
    fn name(&self) -> String {
        self.relation.clone()
    }

    async fn current(&self) -> Result<Pointer, KrishivError> {
        let this = self.clone();
        let found = tokio::task::spawn_blocking(move || {
            this.inner.warehouse.current(&this.namespace, &this.table)
        })
        .await
        .map_err(|e| self.failure(format!("the read did not finish ({e})")))??;
        let current = found.ok_or_else(|| self.failure("the table no longer exists".to_owned()))?;
        Ok(Pointer::new(
            format!("file://{}", current.path.display()),
            None,
        ))
    }

    fn check_location(&self, location: &str) -> Result<(), KrishivError> {
        check_location(
            &self.inner.name,
            &self.relation,
            &as_uri(location),
            &*self.inner.policy,
        )
    }

    async fn swap(&self, base: &Pointer, new: Proposed<'_>) -> SwapOutcome {
        if let Some(why) = refusal(&new) {
            return SwapOutcome::Failed(self.failure(why.to_owned()));
        }
        let (from, staged) = (
            file_name(&base.location).to_owned(),
            file_name(new.location).to_owned(),
        );
        let this = self.clone();
        let joined = tokio::task::spawn_blocking(move || {
            let done = this
                .inner
                .warehouse
                .commit(&this.namespace, &this.table, &from, &staged);
            // Here, not after the await: a dropped swap future must still move the epoch when the version was made.
            if matches!(done, Ok(HadoopCommit::Committed | HadoopCommit::Unknown(_))) {
                this.epoch.fetch_add(1, Ordering::SeqCst);
            }
            done
        })
        .await;
        match joined {
            Ok(Ok(HadoopCommit::Committed)) => SwapOutcome::Swapped,
            Ok(Ok(HadoopCommit::Conflict)) => SwapOutcome::Conflict,
            Ok(Ok(HadoopCommit::Failed(why))) => SwapOutcome::Failed(self.failure(why)),
            Ok(Ok(HadoopCommit::Unknown(why))) => SwapOutcome::Unknown(why),
            Ok(Err(e)) => SwapOutcome::Failed(e),
            // The task may have made the version before it stopped.
            Err(e) => {
                self.epoch.fetch_add(1, Ordering::SeqCst);
                SwapOutcome::Unknown(format!("the swap did not finish ({e})"))
            }
        }
    }
}

/// The tables a maintenance procedure of a file-system catalog works on: each opened at its current version with
/// the catalog's pointer store.
pub(super) struct HadoopProcedureTables {
    pub(super) inner: Arc<Inner>,
    pub(super) epoch: Arc<AtomicU64>,
    pub(super) writes: bool,
    pub(super) inputs: ScanInputs,
    /// Kept while the procedure runs: the storage registrations its files are read through.
    pub(super) registrations: Mutex<Vec<StorageRegistration>>,
}

impl fmt::Debug for HadoopProcedureTables {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HadoopProcedureTables")
            .field("catalog", &self.inner.name)
            .finish_non_exhaustive()
    }
}

impl HadoopProcedureTables {
    async fn blocking<T: Send + 'static>(
        &self,
        call: impl FnOnce(&Inner) -> Result<T, KrishivError> + Send + 'static,
    ) -> Result<T, KrishivError> {
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || call(&inner))
            .await
            .map_err(|e| {
                KrishivError::from(krishiv_common::error::InternalError {
                    message: format!("a file-system catalog call did not finish: {e}"),
                })
            })?
    }
}

impl ProcedureTables for HadoopProcedureTables {
    fn sibling_locations<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<SiblingLocations>, KrishivError>> {
        Box::pin(async move {
            let Some((namespace, table)) = split_name(&self.inner.name, name)? else {
                return Ok(None);
            };
            self.blocking(move |c| {
                let Some(names) = c.warehouse.list_tables(&namespace)? else {
                    return Ok(None);
                };
                let mut out = Vec::new();
                for other in names.into_iter().filter(|n| *n != table) {
                    if let Some(found) = c.find(&namespace, &other)? {
                        out.push((
                            format!("{}.{other}", namespace.join(".")),
                            found.metadata.location().to_owned(),
                        ));
                    }
                }
                Ok(Some(out))
            })
            .await
        })
    }

    fn open<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<IcebergTable, KrishivError>> {
        Box::pin(async move {
            let not_found = || -> KrishivError {
                KrishivIcebergProcedureTableNotFound {
                    table: format!("'{name}'"),
                    catalog: format!("'{}'", self.inner.name),
                }
                .into()
            };
            let (namespace, table) = split_name(&self.inner.name, name)?.ok_or_else(not_found)?;
            let (ns, t) = (namespace.clone(), table.clone());
            let found = self
                .blocking(move |c| c.find(&ns, &t))
                .await?
                .ok_or_else(not_found)?;
            if !self.writes {
                return Err(unsupported(format!(
                    "an Iceberg procedure on the table {} (the catalog is declared read-only: \
                     set option.write = true)",
                    self.inner.relation(&namespace, &table)
                )));
            }
            let registration =
                StorageRegistration::new(self.inputs.io.clone(), Arc::clone(&self.inputs.paths));
            let store = HadoopPointerStore::new(
                Arc::clone(&self.inner),
                &namespace,
                &table,
                Arc::clone(&self.epoch),
            );
            let opened = IcebergTable::from_metadata(
                &registration,
                &found.metadata,
                &found.metadata_location,
                &namespace,
                &table,
                &self.inputs.config,
            )?
            .with_pointer_store(Arc::new(store));
            self.registrations
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(registration);
            Ok(opened)
        })
    }
}
