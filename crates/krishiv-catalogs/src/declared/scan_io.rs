// SPDX-License-Identifier: Apache-2.0
//! What a metastore scan and a Unity Catalog scan share: the thread a table is opened on and the
//! identity of an open Delta table.

use std::sync::Arc;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_delta::table::DeltaTable;
use krishiv_plan::{TableFormatIdentity, TableIdentity, TableStorage};
use krishiv_session::catalog_registry::ScanInputs;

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

/// Runs `work` on a blocking thread of the query's I/O runtime (the connectors' futures are not
/// provably `Send`, so they are driven there with `block_on` on the handle `work` is given), else
/// on the current runtime's, else here.
pub(super) async fn on_io<T: Send + 'static>(
    inputs: &ScanInputs,
    work: impl FnOnce(Option<tokio::runtime::Handle>) -> Result<T, KrishivError> + Send + 'static,
) -> Result<T, KrishivError> {
    let handle = inputs
        .io
        .scheduler()
        .runtime()
        .cloned()
        .or_else(|| tokio::runtime::Handle::try_current().ok());
    match handle {
        Some(h) => {
            let inner = h.clone();
            h.spawn_blocking(move || work(Some(inner)))
                .await
                .map_err(|_| unsupported("reading the table (the read did not finish)"))?
        }
        None => work(None),
    }
}

/// `open` driven to its end on `handle`, or on a runtime of its own.
pub(super) fn block_on<T>(
    handle: Option<tokio::runtime::Handle>,
    open: impl std::future::Future<Output = Result<T, KrishivError>>,
) -> Result<T, KrishivError> {
    match handle {
        Some(h) => h.block_on(open),
        None => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| unsupported(&format!("reading the table ({e})")))?
            .block_on(open),
    }
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}
