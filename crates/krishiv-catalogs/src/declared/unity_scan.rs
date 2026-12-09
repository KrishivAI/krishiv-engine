// SPDX-License-Identifier: Apache-2.0
//! What a scan of a declared Unity table opens (design `0.4-unity.md` §2, UC-1): a Delta table
//! through `krishiv-connectors-delta`, or unpartitioned Parquet files as a [`FileTable`].
//!
//! Locations are placed by the query's [`ScanInputs::paths`], so the session's confinement
//! applies to them; with `storage = vended`, by the table's vended paths (`vended.rs`) instead. A
//! catalog-managed Delta table is refused by the connector's feature gate.
//! CSV and partitioned Parquet tables are refused until goldens from Spark with Unity Catalog's
//! connector say how it reads their options and partitions.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_schema::{Schema, SchemaRef};
use krishiv_common::error::{
    KrishivError, KrishivUnsupportedFeature, UnsupportedFeatureTableOperation,
};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_delta::engine::pool::LogPool;
use krishiv_connectors_delta::engine::{DeltaEngine, DeltaLimits};
use krishiv_connectors_delta::table::{DeltaTable, OpenOptions};
use krishiv_exec::CancellationToken;
use krishiv_exec::files::{FileReads, KnownPartitions, PathLocator, native_path};
use krishiv_exec::planner::{FileTable, TableProvider};
use krishiv_io::FormatRegistry;
use krishiv_plan::analyzer::{BoxFuture, TableColumn};
use krishiv_session::catalog_registry::{DeclaredTable, ScanInputs};
use krishiv_types::DataType;
use url::Url;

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

impl DeclaredTable for UnityScan {
    fn open(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move {
            let mut inputs = inputs;
            // `storage = vended`: the first answer is asked for here, never at load or `DESCRIBE` (design §4.2); only
            // its credentials and only under its prefix, refused before any storage request otherwise. UC's `file:`
            // answer has no credential: the session's own (embedded) paths read it.
            if let Some(v) = &self.vended
                && let Some(paths) = v
                    .paths(&inputs, None, &self.table.location, &self.relation)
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
        })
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
