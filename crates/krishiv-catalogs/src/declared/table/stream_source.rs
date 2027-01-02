// SPDX-License-Identifier: Apache-2.0
//! A table of a declared REST catalog as the source of a streaming query (`readStream.table`): the
//! connector's `IcebergStreamSource`, whose loader asks the catalog for the table again, as the
//! caller of the query, each time the source looks for new data. That load goes around the 30 s
//! table cache, and brings the vended credentials of the answer with it.

use std::sync::{Arc, Mutex, PoisonError};

use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::{
    IcebergStreamOptions, IcebergStreamSource, IcebergTable, StorageRegistration, TableLoader,
};
use krishiv_exec::files::PathLocator;
use krishiv_session::catalog_registry::{CatalogCaller, ScanInputs, StreamRead};
use krishiv_session::stream_sources::BuiltStreamSource;

use super::{Loaded, RestCatalog, RestTable, no_signer, signed_paths, unsupported, vended_paths};
use crate::declared::rest_caller;
use crate::declared::vended::VendedOp;

/// The catalog and the caller a stream loads its table with.
#[derive(Clone)]
pub(super) struct StreamReload {
    pub(super) catalog: RestCatalog,
    pub(super) caller: CatalogCaller,
    /// Whether the query loaded the table at its current state, not a branch, a tag or a snapshot.
    pub(super) current: bool,
}

/// One table of `StreamReload`, by its names in the catalog.
struct Reloaded {
    from: StreamReload,
    namespace: Vec<String>,
    name: String,
    relation: String,
    inputs: ScanInputs,
    /// The storage registrations of the newest loads, oldest first ([`KEPT`]).
    registrations: Mutex<Vec<StorageRegistration>>,
}

/// How many registrations stay: the load a micro-batch reads, and the one that looked for newer data
/// meanwhile. An older table still in use keeps its own storage; only new loads need the name.
const KEPT: usize = 2;

/// `table` as the source `read` asks for.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a branch, a tag or a version; a malformed option; the failures of reaching the
/// table's storage and of reading its current snapshot.
pub(super) async fn open(
    table: Arc<RestTable>,
    inputs: ScanInputs,
    read: StreamRead,
) -> Result<BuiltStreamSource, KrishivError> {
    // Each later load reads the table's current state, so the first one must be that too.
    if !table.stream.current {
        return Err(unsupported(format!(
            "reading a stream of a branch, a tag or a version of the table {}",
            table.relation
        )));
    }
    let options = IcebergStreamOptions::parse(&read.options)?;
    let limit = options.read_limit();
    let config = (*inputs.config).clone();
    let reload = Arc::new(Reloaded {
        from: table.stream.clone(),
        namespace: table.namespace.clone(),
        name: table.name.clone(),
        relation: table.relation.clone(),
        inputs,
        registrations: Mutex::new(Vec::new()),
    });
    // The snapshot the query was analyzed with gives the source its schema.
    let first = reload.table(&table.loaded).await?;
    let loader: TableLoader = {
        let reload = Arc::clone(&reload);
        Arc::new(move || {
            let reload = Arc::clone(&reload);
            Box::pin(async move { reload.newest().await })
        })
    };
    // As `open_iceberg`: the planning future is not provably `Send`, so it runs on the blocking pool.
    let unfinished = || {
        unsupported(format!(
            "reading a stream of the table {} (the open did not finish)",
            table.relation
        ))
    };
    let handle = tokio::runtime::Handle::try_current().map_err(|_| unfinished())?;
    let on = handle.clone();
    let source = handle
        .spawn_blocking(move || {
            on.block_on(IcebergStreamSource::open(
                read.id,
                first,
                loader,
                options,
                config,
                read.runner,
            ))
        })
        .await
        .map_err(|_| unfinished())??;
    let built = BuiltStreamSource::new(Arc::new(source), format!("iceberg {}", table.relation));
    Ok(match limit {
        Some(limit) => built.with_read_limit(limit),
        None => built,
    })
}

impl Reloaded {
    /// The table as the catalog has it now.
    async fn newest(&self) -> Result<IcebergTable, KrishivError> {
        let catalog = &self.from.catalog;
        let who = rest_caller(&self.from.caller);
        let (namespace, name) = (self.namespace.clone(), self.name.clone());
        // Read before the request, as `RestCatalog::loaded` does.
        let drops = catalog.vended.drops();
        let found = catalog
            .blocking(move |c| c.load_table_as(&who, &namespace, &name))
            .await?
            .ok_or_else(|| {
                catalog.fault(
                    &self.relation,
                    "the table a streaming query reads is gone from the catalog",
                )
            })?;
        let loaded = catalog.keep(&self.namespace, &self.name, found, drops, false)?;
        self.table(&loaded).await
    }

    /// The connector's table of one answer, over its own storage registration.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a table whose scans the catalog plans: this source reads
    /// the manifests itself, and a catalog that plans the scans may leave out files or rows on
    /// purpose. Asked of every load, as the catalog may start to do so while the query runs.
    async fn table(&self, loaded: &Loaded) -> Result<IcebergTable, KrishivError> {
        if loaded.server_plan {
            return Err(unsupported(format!(
                "reading a stream of the Iceberg REST table {}, whose scans the catalog plans",
                self.relation
            )));
        }
        let paths = self.paths(loaded).await?;
        let registration = StorageRegistration::new(self.inputs.io.clone(), paths);
        let table = IcebergTable::from_metadata(
            &registration,
            &loaded.metadata,
            &loaded.metadata_location,
            &self.namespace,
            &self.name,
            &self.inputs.config,
        )?;
        let mut kept = self
            .registrations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        kept.push(registration);
        let old = kept.len().saturating_sub(KEPT);
        kept.drain(..old);
        drop(kept);
        Ok(table)
    }

    /// The paths of a read, as a scan's: the signer's or the vended credentials of this answer,
    /// else the session's own.
    async fn paths(&self, loaded: &Loaded) -> Result<Arc<dyn PathLocator>, KrishivError> {
        let StreamReload {
            catalog, caller, ..
        } = &self.from;
        let signer = catalog.signer(caller, &self.namespace, &self.name, loaded);
        if loaded.signing && signer.is_none() {
            return Err(no_signer(&self.relation));
        }
        let access =
            catalog.vended_access(caller, &self.namespace, &self.name, loaded, VendedOp::Read);
        match &access {
            Some(read) if loaded.signing => {
                signed_paths(read, signer, loaded, &self.inputs, &self.relation)
            }
            Some(read) => vended_paths(read, loaded, &self.inputs, &self.relation).await,
            None => Ok(Arc::clone(&self.inputs.paths)),
        }
    }
}
