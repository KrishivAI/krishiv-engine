// SPDX-License-Identifier: Apache-2.0
//! What CREATE TABLE of an Iceberg table shares between the declared catalogs that keep a pointer to the current
//! metadata file (Hive, Glue, the SQL catalog), and the threads their connector calls run on.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{KrishivError, UnsupportedFeatureTableOperation};
use krishiv_connectors_iceberg::{CreateOutcome, NewTable, TableCreator, create_table};
use krishiv_plan::analyzer::TableColumn;
use krishiv_session::catalog_registry::ScanInputs;
use krishiv_types::{StructField, StructType};

use super::unsupported;

/// `UNSUPPORTED_FEATURE.TABLE_OPERATION` on `relation`.
pub(super) fn refused(relation: &str, operation: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: relation.to_owned(),
        operation: operation.to_owned(),
    }
    .into()
}

/// The table properties Iceberg keeps: Spark's reserved keys go, a file format in USING becomes the default
/// write format (`Spark3Util.rebuildCreateProperties`).
pub(super) fn table_properties(
    relation: &str,
    comment: Option<String>,
    given: BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, KrishivError> {
    const RESERVED: [&str; 6] = [
        "provider",
        "location",
        "owner",
        "external",
        "is_managed_location",
        "comment",
    ];
    let provider = given.get("provider").map(|p| p.to_lowercase());
    let given_comment = given.get("comment").cloned();
    let mut kept: BTreeMap<String, String> = given
        .into_iter()
        .filter(|(k, _)| !RESERVED.contains(&k.as_str()))
        .collect();
    match provider.as_deref() {
        None | Some("iceberg") => {}
        Some(format @ ("parquet" | "avro" | "orc")) => {
            kept.insert("write.format.default".to_owned(), format.to_owned());
        }
        Some(other) => {
            return Err(refused(
                relation,
                &format!("CREATE TABLE USING {other} (the catalog creates Iceberg tables)"),
            ));
        }
    }
    if let Some(c) = comment.or(given_comment) {
        kept.insert("comment".to_owned(), c);
    }
    Ok(kept)
}

/// A new table as the statement gives it.
pub(super) struct NewIceberg {
    pub(super) location: String,
    pub(super) columns: Vec<TableColumn>,
    pub(super) partition_columns: Vec<String>,
    pub(super) properties: BTreeMap<String, String>,
}

/// Writes the first metadata file of `new` through the statement's I/O and registers it with `creator`.
///
/// # Errors
/// As [`create_table`].
pub(super) async fn create_iceberg(
    inputs: &ScanInputs,
    creator: Arc<dyn TableCreator>,
    new: NewIceberg,
) -> Result<CreateOutcome, KrishivError> {
    let columns = StructType::new(
        new.columns
            .into_iter()
            .map(|c| StructField::new(c.name, c.data_type, c.nullable)),
    );
    let (io, paths) = (inputs.io.clone(), Arc::clone(&inputs.paths));
    on_io(inputs, move |handle| {
        let table = NewTable::new(&new.location, &columns)
            .partitioned_by(&new.partition_columns)
            .with_properties(new.properties);
        block_on(handle, create_table(creator.as_ref(), io, paths, table))
    })
    .await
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
                .map_err(|_| {
                    unsupported("the call to the catalog (it did not finish)".to_owned())
                })?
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
            .map_err(|e| unsupported(format!("starting the request ({e})")))?
            .block_on(open),
    }
}
