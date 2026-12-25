// SPDX-License-Identifier: Apache-2.0
//! The file scans a declared catalog's table opens when its catalog names a location and a format
//! (Unity Catalog, design `0.4-unity.md` §2; the Hive metastore and AWS Glue, design
//! `0.4-hms-glue.md` §2): a Delta table through `krishiv-connectors-delta`, or unpartitioned Parquet
//! files as a [`FileTable`].
//!
//! Locations are placed by the query's [`ScanInputs::paths`], so the session's confinement
//! applies to them (or a vended read's paths, which the caller put there). A catalog-managed Delta
//! table is refused by the connector's feature gate. `source` names the catalog kind in a refusal
//! ("Unity Catalog", "the Hive metastore", ...).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use krishiv_common::error::{
    KrishivError, KrishivUnsupportedFeature, UnsupportedFeatureTableOperation,
};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_delta::engine::pool::LogPool;
use krishiv_connectors_delta::engine::{DeltaEngine, DeltaLimits};
use krishiv_connectors_delta::table::{DeltaTable, OpenOptions};
use krishiv_exec::CancellationToken;
use krishiv_exec::files::{FileReads, KnownPartitions, native_path};
use krishiv_exec::planner::{FileTable, TableProvider};
use krishiv_io::FormatRegistry;
use krishiv_plan::analyzer::TableColumn;
use krishiv_plan::{TableFormatIdentity, TableIdentity, TableStorage};
use krishiv_session::catalog_registry::ScanInputs;
use krishiv_types::DataType;
use url::Url;

/// `UNSUPPORTED_FEATURE.TABLE_OPERATION` on `relation`.
pub(super) fn refused(relation: &str, operation: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: relation.to_owned(),
        operation: operation.to_owned(),
    }
    .into()
}

/// The Delta table at `location`, at its latest version. When the query was analyzed with
/// `columns` (the catalog's), a log with others is refused; `None` when its columns come from the
/// log itself.
pub(super) async fn open_delta(
    relation: &str,
    location: &str,
    columns: Option<&[TableColumn]>,
    source: &str,
    inputs: ScanInputs,
) -> Result<Arc<DeltaTable>, KrishivError> {
    let at = inputs.paths.locate(location)?;
    // The messages name the table only: a catalog's location stays out of the user's error.
    let bad_root = || refused(relation, "reading the Delta table at its storage location");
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
        name: Some(relation.to_owned()),
        ..OpenOptions::default()
    };
    let table = DeltaTable::open_with(engine, options, &inputs.config).await?;
    cancel.disarm();
    if columns.is_some_and(|c| !same_columns(c, &table.schema())) {
        return Err(refused(
            relation,
            &format!(
                "reading a Delta table whose columns in the log differ from the ones in {source}"
            ),
        ));
    }
    Ok(Arc::new(table))
}

/// The identity of an open Delta table.
pub(super) fn delta_identity(table: &DeltaTable, storage: TableStorage) -> Arc<TableIdentity> {
    Arc::new(TableIdentity::new(
        TableFormatIdentity::Delta {
            metadata_id: table.metadata_id().to_owned(),
            root: OptionValue::from_user("root", table.root()),
        },
        storage,
    ))
}

/// Whether `log` has exactly `columns`, by name and type (nullability aside: a catalog's columns
/// are nullable).
pub(super) fn same_columns(columns: &[TableColumn], log: &SchemaRef) -> bool {
    log.fields().len() == columns.len()
        && columns.iter().zip(log.fields()).all(|(c, f)| {
            c.name == *f.name() && DataType::from_arrow_field(f).is_ok_and(|t| t == c.data_type)
        })
}

/// The Parquet files under `location`, read with `columns`.
pub(super) async fn open_parquet(
    relation: &str,
    location: &str,
    columns: &[TableColumn],
    partition_columns: &[String],
    source: &str,
    inputs: ScanInputs,
) -> Result<Arc<dyn TableProvider>, KrishivError> {
    if !partition_columns.is_empty() {
        return Err(refused(
            relation,
            &format!("reading a partitioned Parquet table of {source}"),
        ));
    }
    // The catalog names one directory, never a pattern.
    if location.contains(['*', '?', '[', ']', '{', '}']) {
        return Err(refused(
            relation,
            "reading a storage location with glob characters",
        ));
    }
    let schema = arrow_schema_of(columns);
    let reads = FileReads::new(
        inputs.io.clone(),
        Arc::new(FormatRegistry::with_defaults()),
        Arc::clone(&inputs.paths),
        Arc::clone(&inputs.config),
    );
    let listing = reads
        .listing_known(
            "parquet",
            &[OptionValue::Plain(location.to_owned())],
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

fn arrow_schema_of(columns: &[TableColumn]) -> SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|c| c.data_type.to_arrow_field(c.name.clone(), c.nullable))
            .collect::<Vec<_>>(),
    ))
}

pub(super) fn unsupported(feature: &str) -> KrishivError {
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
