// SPDX-License-Identifier: Apache-2.0
//! What a scan of a declared Unity table opens (design `0.4-unity.md` §2, UC-1): a Delta table
//! through `krishiv-connectors-delta`, or unpartitioned Parquet files as a [`FileTable`].
//!
//! Locations are placed by the query's [`ScanInputs::paths`], so the session's confinement
//! applies to them; with `storage = vended`, by the table's vended paths (`vended.rs`) instead.
//! A `MANAGED` Delta table is opened with the commits UC's Delta API names ([`ManagedRead`]): its log alone
//! can be behind. Any other table whose log says it is catalog-managed is refused by the connector.
//! CSV and partitioned Parquet tables are refused until goldens from Spark with Unity Catalog's
//! connector say how it reads their options and partitions.
//!
//! A scan's provider never writes ([`ReadOnly`]). A write target (`open_for_write`, UC-6, §5) of a catalog
//! with `option.write = true` is an `EXTERNAL` Delta table opened with `READ_WRITE` access, written by the Delta
//! connector and committed to its `_delta_log` (UC tracks an external table by location only); managed, Parquet
//! and CSV tables are refused by name.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_schema::{Schema, SchemaRef};
use krishiv_common::error::{
    KrishivCatalogFailure, KrishivError, KrishivUnsupportedFeature,
    UnsupportedFeatureTableOperation,
};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_delta::engine::pool::LogPool;
use krishiv_connectors_delta::engine::{DeltaEngine, DeltaLimits};
use krishiv_connectors_delta::table::catalog::{CatalogCommit, CatalogTail};
use krishiv_connectors_delta::table::{DeltaTable, OpenOptions};
use krishiv_exec::files::{FileReads, KnownPartitions, PathLocator, native_path};
use krishiv_exec::planner::{FileTable, TableProvider};
use krishiv_exec::{CancellationToken, ScanPushdown};
use krishiv_io::FormatRegistry;
use krishiv_optimizer::TableStats;
use krishiv_plan::analyzer::{BoxFuture, TableColumn};
use krishiv_session::catalog_registry::{DeclaredTable, ScanInputs};
use krishiv_types::DataType;
use url::Url;

use super::store_options::StoreOptions;
use super::vended::VendedRead;
use crate::unity::{RestCaller, UnityClient, UnityFormat, UnityTable};

/// Asks UC's Delta API for the commits of one `MANAGED` Delta table, each time the table is opened.
#[derive(Debug)]
pub(super) struct ManagedRead {
    pub(super) client: Arc<UnityClient>,
    pub(super) caller: RestCaller,
    /// The catalog's quoted name, as errors print it.
    pub(super) catalog: String,
    pub(super) schema: String,
    pub(super) name: String,
}

impl ManagedRead {
    /// An error of this catalog about the table.
    pub(super) fn failed(&self, relation: &str, reason: &str) -> KrishivError {
        KrishivCatalogFailure {
            catalog: self.catalog.clone(),
            relation_name: relation.to_owned(),
            reason: reason.to_owned(),
        }
        .into()
    }

    /// Runs `ask` with the client, the caller, the schema and the table's name off the runtime's workers. It runs to
    /// its end even when the future is dropped; an error here does not say whether the request was sent.
    pub(super) async fn call<T: Send + 'static>(
        &self,
        relation: &str,
        ask: impl FnOnce(&UnityClient, &RestCaller, &str, &str) -> T + Send + 'static,
    ) -> Result<T, KrishivError> {
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| unsupported("using a Delta table outside an async runtime"))?;
        let client = Arc::clone(&self.client);
        let (caller, schema, name) = (self.caller.clone(), self.schema.clone(), self.name.clone());
        handle
            .spawn_blocking(move || ask(&client, &caller, &schema, &name))
            .await
            // The panic text stays out of the user's error.
            .map_err(|_| self.failed(relation, "the call did not finish"))
    }

    /// The latest version UC has accepted and the commits it has not published to the log yet.
    async fn tail(&self, relation: &str) -> Result<CatalogTail, KrishivError> {
        let failed = |reason: &str| self.failed(relation, reason);
        let table = self
            .call(relation, UnityClient::load_managed_table_as)
            .await??
            .ok_or_else(|| failed("the table was dropped while the query opened it"))?;
        let version = |v: i64| u64::try_from(v).map_err(|_| failed("a negative table version"));
        let commits = table
            .commits
            .into_iter()
            .map(|c| {
                Ok(CatalogCommit {
                    version: version(c.version)?,
                    size: u64::try_from(c.file_size)
                        .map_err(|_| failed("a negative commit file size"))?,
                    file_name: c.file_name,
                    last_modified: c.file_modified_ms,
                })
            })
            .collect::<Result<_, KrishivError>>()?;
        Ok(CatalogTail {
            commits,
            latest_version: table.latest_version.map(version).transpose()?,
        })
    }
}

/// One Unity table as a query loaded it.
#[derive(Debug)]
pub(super) struct UnityScan {
    /// The table's quoted three-part name, as errors print it.
    pub(super) relation: String,
    pub(super) table: UnityTable,
    /// `storage = vended`: the table's `temporary-table-credentials` read (`None` for `allowed-prefixes`).
    pub(super) vended: Option<VendedRead>,
    /// The same with `READ_WRITE`, for a write target (`None` unless the catalog writes with `storage = vended`).
    pub(super) vended_write: Option<VendedRead>,
    /// A `MANAGED` Delta table: where its commits are asked for.
    pub(super) managed: Option<ManagedRead>,
    /// `option.write = true` (UC-6).
    pub(super) writes: bool,
    /// The vended locators of the providers opened, kept while the query holds the table: each owns the query's
    /// store registry, whose stores are unregistered when it drops.
    pub(super) held: Mutex<Vec<Arc<dyn PathLocator>>>,
}

impl UnityScan {
    fn refused(&self, operation: &str) -> KrishivError {
        UnsupportedFeatureTableOperation {
            table_name: self.relation.clone(),
            operation: operation.to_owned(),
        }
        .into()
    }

    /// The Delta table at the location, at its latest version.
    async fn delta(&self, inputs: ScanInputs) -> Result<Arc<dyn TableProvider>, KrishivError> {
        let at = inputs.paths.locate(&self.table.location)?;
        // The messages name the table only: a catalog's location stays out of the user's error.
        let bad_root = || self.refused("reading the Delta table at its storage location");
        let root = if at.display.starts_with("file:") {
            Url::from_directory_path(native_path(&at.display)).map_err(|()| bad_root())?
        } else {
            let text = format!("{}/", at.display.trim_end_matches('/'));
            Url::parse(&text).map_err(|_| bad_root())?
        };
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| unsupported("reading a Delta table outside an async runtime"))?;
        // A dropped open ends its kernel calls; a finished one leaves the token alone.
        let cancel = CancelOnDrop::new();
        let engine = DeltaEngine::new(
            inputs.io,
            at.store,
            root,
            handle,
            DeltaLimits::from_config(&inputs.config),
            Arc::clone(&cancel.token),
            LogPool::process(&inputs.config),
        )?;
        // Before the log is read: UC drops a commit only once the log holds it.
        let catalog = match &self.managed {
            Some(managed) => Some(managed.tail(&self.relation).await?),
            None => None,
        };
        let options = OpenOptions {
            name: Some(self.relation.clone()),
            catalog,
            ..OpenOptions::default()
        };
        let table = DeltaTable::open_with(engine, options, &inputs.config).await?;
        cancel.disarm();
        self.check_columns(&table.schema())?;
        Ok(Arc::new(table))
    }

    /// The query was analyzed with Unity Catalog's columns: a log with others would be read
    /// under the wrong names or types.
    fn check_columns(&self, log: &SchemaRef) -> Result<(), KrishivError> {
        let columns = &self.table.meta.columns;
        let same = log.fields().len() == columns.len()
            && columns.iter().zip(log.fields()).all(|(c, f)| {
                c.name == *f.name() && DataType::from_arrow_field(f).is_ok_and(|t| t == c.data_type)
            });
        if same {
            Ok(())
        } else {
            Err(self.refused(
                "reading a Delta table whose columns in the log differ from the ones in Unity Catalog",
            ))
        }
    }

    /// The Parquet files under the location.
    async fn parquet(&self, inputs: ScanInputs) -> Result<Arc<dyn TableProvider>, KrishivError> {
        if !self.table.partition_columns.is_empty() {
            return Err(self.refused("reading a partitioned Parquet table of Unity Catalog"));
        }
        // The catalog names one directory, never a pattern.
        if self.table.location.contains(['*', '?', '[', ']', '{', '}']) {
            return Err(self.refused("reading a storage location with glob characters"));
        }
        let schema = arrow_schema_of(&self.table.meta.columns);
        let reads = FileReads::new(
            inputs.io.clone(),
            Arc::new(FormatRegistry::with_defaults()),
            Arc::clone(&inputs.paths),
            Arc::clone(&inputs.config),
        );
        let listing = reads
            .listing_known(
                "parquet",
                &[OptionValue::Plain(self.table.location.clone())],
                &BTreeMap::new(),
                Arc::clone(&schema),
                &KnownPartitions::default(),
            )
            .await?;
        let table = FileTable::open(
            Arc::clone(&listing.format),
            inputs.io,
            schema,
            listing.files.to_vec(),
            listing.options.clone(),
            &inputs.config,
            inputs.worker_slots,
        )
        .await?
        .with_path_roots(listing.path_roots.clone());
        Ok(Arc::new(table))
    }
}

impl UnityScan {
    /// The table's provider with `vended`'s access (or the query's own paths), as its format opens it.
    async fn opened(
        &self,
        mut inputs: ScanInputs,
        vended: Option<&VendedRead>,
    ) -> Result<Arc<dyn TableProvider>, KrishivError> {
        // `storage = vended`: the first answer is asked for here, never at load or `DESCRIBE` (design §4.2); only
        // its credentials and only under its prefix, refused before any storage request otherwise. UC's `file:`
        // answer has no credential: the session's own (embedded) paths read it.
        if let Some(v) = vended
            && let Some(paths) = v
                .paths(
                    &inputs,
                    None,
                    &self.table.location,
                    StoreOptions::default(),
                    &self.relation,
                )
                .await?
        {
            self.held
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(Arc::clone(&paths));
            inputs.paths = paths;
        }
        match self.table.format {
            UnityFormat::Delta => self.delta(inputs).await,
            UnityFormat::Parquet => self.parquet(inputs).await,
            UnityFormat::Csv => Err(self.refused("reading a CSV table of Unity Catalog")),
        }
    }

    /// What a write to this table is refused for, if anything (design `0.4-unity.md` §5): only `EXTERNAL` Delta
    /// tables are written. A managed table may be catalog-managed (its commits go through UC, UC-7); Parquet and
    /// CSV tables wait for goldens from Spark with Unity Catalog's connector.
    fn write_refusal(&self) -> Option<KrishivError> {
        match self.table.table_type.as_deref() {
            Some(t) if t.eq_ignore_ascii_case("EXTERNAL") => {}
            Some(_) => return Some(self.refused("writing a managed table of Unity Catalog")),
            None => {
                return Some(self.refused(
                    "writing a Unity Catalog table whose type the catalog does not give",
                ));
            }
        }
        match self.table.format {
            UnityFormat::Delta => None,
            UnityFormat::Parquet => Some(self.refused("writing a Parquet table of Unity Catalog")),
            UnityFormat::Csv => Some(self.refused("writing a CSV table of Unity Catalog")),
        }
    }
}

impl DeclaredTable for UnityScan {
    /// A read: `READ` access only, and a provider that never writes.
    fn open(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move {
            let provider = self.opened(inputs, self.vended.as_ref()).await?;
            Ok(Arc::new(ReadOnly(provider)) as Arc<dyn TableProvider>)
        })
    }

    /// A write target (UC-6): with `option.write = true` an `EXTERNAL` Delta table opens with `READ_WRITE` access
    /// and writes through the Delta connector (its file-system commit; a catalog-managed protocol is refused by the
    /// connector's gate). Without it the table opens as a read does, so the write is refused for the missing
    /// capability, as Spark refuses a table without it.
    fn open_for_write(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move {
            if !self.writes {
                return self.open(inputs).await;
            }
            if let Some(e) = self.write_refusal() {
                return Err(e);
            }
            self.opened(inputs, self.vended_write.as_ref()).await
        })
    }
}

/// A provider opened for a read: its scans and statistics, never a write (a `READ` answer must not serve one).
#[derive(Debug)]
struct ReadOnly(Arc<dyn TableProvider>);

// Every read method is forwarded; `capabilities`, `writer` and `row_level` stay at the trait's defaults on purpose
// (no write capability, a write refused, no row-level table), so a `READ` answer never serves a write.
impl TableProvider for ReadOnly {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        self.0.scan()
    }

    fn identity(&self) -> Option<krishiv_exec::planner::TableIdentity> {
        self.0.identity()
    }

    fn statistics(&self) -> Option<TableStats> {
        self.0.statistics()
    }

    fn scan_units(&self) -> Option<u64> {
        self.0.scan_units()
    }

    fn reads_rows_without_columns(&self) -> bool {
        self.0.reads_rows_without_columns()
    }

    fn pinned(&self) -> bool {
        self.0.pinned()
    }

    fn unique_keys(&self) -> Vec<Vec<String>> {
        self.0.unique_keys()
    }

    fn unit_spread(&self, column: &str) -> Option<f64> {
        self.0.unit_spread(column)
    }

    fn want_unique(&self, columns: &[String]) {
        self.0.want_unique(columns);
    }
}

fn arrow_schema_of(columns: &[TableColumn]) -> SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|c| c.data_type.to_arrow_field(c.name.clone(), c.nullable))
            .collect::<Vec<_>>(),
    ))
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

/// A cancellation fired when the holder is dropped before [`Self::disarm`].
struct CancelOnDrop {
    token: Arc<CancellationToken>,
    armed: bool,
}

impl CancelOnDrop {
    fn new() -> Self {
        Self {
            token: Arc::new(CancellationToken::new()),
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.token.cancel();
        }
    }
}
