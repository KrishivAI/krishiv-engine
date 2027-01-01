// SPDX-License-Identifier: Apache-2.0
//! How a catalog table is read: its file source and its `_metadata` column.

use super::{FileMetadata, ReadSource};

/// The `_metadata` column of a table read through the file source
/// `provider` (Spark: file sources; row positions only from Parquet).
pub(crate) fn file_metadata(provider: &str) -> FileMetadata {
    match provider.to_ascii_lowercase().as_str() {
        "parquet" => FileMetadata::WithRowIndex,
        "orc" | "csv" | "json" | "text" | "avro" | "xml" | "binaryfile" => FileMetadata::Basic,
        "lance" => FileMetadata::Lance,
        _ => FileMetadata::None,
    }
}

/// The read of a table's files.
pub(crate) fn table_source(table: &crate::store::CatalogTable) -> ReadSource {
    ReadSource::files(
        table.provider.clone(),
        vec![krishiv_common::secret::OptionValue::from_user(
            "path",
            table.location.display().to_string(),
        )],
        table
            .options
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    krishiv_common::secret::OptionValue::from_user(k, v),
                )
            })
            .collect(),
    )
}
