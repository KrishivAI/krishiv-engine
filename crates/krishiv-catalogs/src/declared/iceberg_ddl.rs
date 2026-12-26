// SPDX-License-Identifier: Apache-2.0
//! What CREATE TABLE of an Iceberg table shares between the declared catalogs that keep a pointer to the current
//! metadata file (Hive, Glue, the SQL catalog).

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{KrishivError, UnsupportedFeatureTableOperation};
use krishiv_connectors_iceberg::{CreateOutcome, NewTable, TableCreator, create_table};
use krishiv_plan::analyzer::TableColumn;
use krishiv_session::catalog_registry::ScanInputs;
use krishiv_types::{StructField, StructType};

use super::table::on_io;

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
    on_io(inputs, "the new Iceberg table", async move {
        let table = NewTable::new(&new.location, &columns)
            .partitioned_by(&new.partition_columns)
            .with_properties(new.properties);
        create_table(creator.as_ref(), io, paths, table).await
    })
    .await
}
