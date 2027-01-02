// SPDX-License-Identifier: Apache-2.0
//! What a scan of a declared Unity table opens (design `0.4-unity.md` §2, UC-1): a Delta table
//! through `krishiv-connectors-delta`, or unpartitioned Parquet files as a [`FileTable`].
//!
//! Locations are placed by the query's [`ScanInputs::paths`], so the session's confinement
//! applies to them; with `storage = vended`, by the table's vended paths (`vended.rs`) instead. A
//! catalog-managed Delta table is refused by the connector's feature gate.
//! CSV and partitioned Parquet tables are refused until goldens from Spark with Unity Catalog's
//! connector say how it reads their options and partitions.
//!
//! A scan's provider never writes ([`ReadOnly`]). A write target (`open_for_write`, UC-6, §5) of a catalog
//! with `option.write = true` is an `EXTERNAL` Delta table opened with `READ_WRITE` access, written by the Delta
//! connector and committed to its `_delta_log` (UC tracks an external table by location only); managed, Parquet
//! and CSV tables are refused by name.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use arrow_schema::{Schema, SchemaRef};
use krishiv_common::error::{
    KrishivError, KrishivUnsupportedFeature, UnsupportedFeatureTableOperation,
};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_delta::engine::pool::LogPool;
use krishiv_connectors_delta::engine::{DeltaEngine, DeltaLimits};
use krishiv_connectors_delta::table::{DeltaTable, OpenOptions};
use krishiv_exec::change_source::ChangeSource;
use krishiv_exec::files::{FileReads, KnownPartitions, PathLocator, native_path};
use krishiv_exec::physical::ScanNode;
use krishiv_exec::planner::{FileTable, TableProvider};
use krishiv_exec::{CancellationToken, ScanPushdown};
use krishiv_io::FormatRegistry;
use krishiv_optimizer::TableStats;
use krishiv_plan::analyzer::{BoxFuture, TableColumn};
use krishiv_plan::{TableIdentity, TableStorage, TableVersion};
use krishiv_session::catalog_registry::{DeclaredTable, ScanInputs};
use krishiv_types::DataType;
use url::Url;

use super::scan_io::delta_identity;
use super::store_options::StoreOptions;
use super::table::on_io;
use super::vended::VendedRead;
use crate::unity::{UnityFormat, UnityTable};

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
    /// `option.write = true` (UC-6).
    pub(super) writes: bool,
    /// The vended locators of the providers opened, kept while the query holds the table: each owns the query's
    /// store registry, whose stores are unregistered when it drops.
    pub(super) held: Mutex<Vec<Arc<dyn PathLocator>>>,
    /// The Delta log the load read for the table's version and identity; a read scans this one.
    pub(super) loaded: OnceLock<Arc<DeltaTable>>,
}

impl UnityScan {
    fn refused(&self, operation: &str) -> KrishivError {
        UnsupportedFeatureTableOperation {
            table_name: self.relation.clone(),
            operation: operation.to_owned(),
        }
        .into()
    }

    /// The version and identity of a Delta table, from its log read with the query's inputs
    /// (design `0.4-scan-version.md` §4). `None` for another format, and for a log this load cannot
    /// read: `DESCRIBE` needs none of it, and a scan opens the table again and reports why.
    pub(super) async fn load_version(
        self: &Arc<Self>,
        inputs: ScanInputs,
    ) -> Result<Option<(TableVersion, Arc<TableIdentity>)>, KrishivError> {
        if self.table.format != UnityFormat::Delta {
            return Ok(None);
        }
        let scan = Arc::clone(self);
        // A task, not a blocking thread: the open waits for reads that run on the blocking pool.
        let opened = on_io(&inputs.clone(), "the Delta table", async move {
            let inputs = scan.placed(inputs, scan.vended.as_ref()).await?;
            scan.delta(inputs).await
        })
        .await;
        let Ok(table) = opened else {
            return Ok(None);
        };
        let Ok(version) = i64::try_from(table.version()) else {
            return Ok(None);
        };
        let storage = if self.vended.is_some() && !self.table.location.starts_with("file:") {
            TableStorage::Vended
        } else {
            TableStorage::Node
        };
        let identity = delta_identity(&table, storage);
        // Set once: a load makes its own scan.
        let _ = self.loaded.set(table);
        Ok(Some((TableVersion(version), identity)))
    }

    /// The Delta table at the location, at its latest version.
    async fn delta(&self, inputs: ScanInputs) -> Result<Arc<DeltaTable>, KrishivError> {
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
        let options = OpenOptions {
            name: Some(self.relation.clone()),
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
    /// `inputs` with `vended`'s paths in place of the query's own, when there is a credential.
    async fn placed(
        &self,
        mut inputs: ScanInputs,
        vended: Option<&VendedRead>,
    ) -> Result<ScanInputs, KrishivError> {
        // `storage = vended`: the first answer is asked for here, at the first open of the log (design §4.2): only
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
        Ok(inputs)
    }

    async fn opened(
        &self,
        inputs: ScanInputs,
        vended: Option<&VendedRead>,
    ) -> Result<Arc<dyn TableProvider>, KrishivError> {
        let inputs = self.placed(inputs, vended).await?;
        match self.table.format {
            UnityFormat::Delta => Ok(self.delta(inputs).await? as Arc<dyn TableProvider>),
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
            let provider = match self.loaded.get() {
                Some(table) => Arc::clone(table) as Arc<dyn TableProvider>,
                None => self.opened(inputs, self.vended.as_ref()).await?,
            };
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

    fn change_source(
        &self,
        scan: &ScanNode,
    ) -> krishiv_exec::Result<Option<Arc<dyn ChangeSource>>> {
        self.0.change_source(scan)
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

#[cfg(test)]
mod tests {
    use futures::future::BoxFuture as Read;
    use krishiv_exec::change_source::{ChangeReader, ChangeUnit};
    use krishiv_exec::physical::ScanId;
    use krishiv_plan::{ReadSource, Scan, TableVersion};

    use super::*;

    /// A table with changes of the schema it holds.
    #[derive(Debug)]
    struct Changing(SchemaRef);

    impl TableProvider for Changing {
        fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
            unreachable!("the test asks for changes only")
        }

        fn change_source(
            &self,
            _: &ScanNode,
        ) -> krishiv_exec::Result<Option<Arc<dyn ChangeSource>>> {
            Ok(Some(Arc::new(Self(Arc::clone(&self.0)))))
        }
    }

    impl ChangeSource for Changing {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.0)
        }

        fn filters_exactly(&self) -> bool {
            true
        }

        fn units(
            &self,
            _: Option<TableVersion>,
            _: TableVersion,
        ) -> Read<'_, krishiv_exec::Result<Vec<ChangeUnit>>> {
            unreachable!("the test reads no changes")
        }

        fn reader(&self, _: ChangeUnit) -> Read<'_, krishiv_exec::Result<Box<dyn ChangeReader>>> {
            unreachable!("the test reads no changes")
        }
    }

    /// Without it a materialized view over a Unity table would be recomputed at every refresh.
    #[test]
    fn a_table_opened_for_a_read_still_tells_its_changes() {
        let schema: SchemaRef = Arc::new(Schema::empty());
        let scan = ScanNode {
            id: ScanId(0),
            scan: Scan {
                source: ReadSource::Table {
                    name: vec!["t".to_owned()],
                    options: BTreeMap::new(),
                    time_travel: None,
                },
                output: Vec::new(),
                version: None,
                variant_requests: Vec::new(),
                identity: None,
            },
            projection: Vec::new(),
            filter: None,
            runtime_filters: Vec::new(),
            row_stage: krishiv_exec::RowStageSettings::default(),
            row_id: false,
            decided: None,
        };
        let table = ReadOnly(Arc::new(Changing(Arc::clone(&schema))));
        let changes = table.change_source(&scan).unwrap().unwrap();
        assert!(Arc::ptr_eq(&changes.schema(), &schema));
    }
}
