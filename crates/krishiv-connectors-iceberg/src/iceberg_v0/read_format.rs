// SPDX-License-Identifier: Apache-2.0
//! The format a content file of the table is read with: what its manifest
//! entry names, never the file's suffix or the table's properties.

use std::sync::Arc;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::{FileFormat, FormatOptions, IcebergFiles, TableFileKind};

use crate::plan::{ContentFile, FileFormatKind};

/// The kind of the data or delete file `f`, a file of rows (`what` in the
/// error, like "position delete files").
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a Puffin file, which holds no rows.
pub(super) fn kind_of(f: &ContentFile, what: &str) -> Result<TableFileKind, KrishivError> {
    Ok(match f.format {
        FileFormatKind::Parquet => TableFileKind::Parquet,
        FileFormatKind::Avro => TableFileKind::Avro,
        FileFormatKind::Orc => TableFileKind::Orc,
        FileFormatKind::Puffin => {
            return Err(KrishivUnsupportedFeature {
                feature: format!("reading Iceberg {:?} {what} ({})", f.format, f.path),
            }
            .into());
        }
    })
}

/// The format that reads the one file `f` ([`kind_of`]).
///
/// # Errors
/// As [`kind_of`].
pub(super) fn format_of(f: &ContentFile, what: &str) -> Result<Arc<dyn FileFormat>, KrishivError> {
    Ok(IcebergFiles::all(
        kind_of(f, what)?,
        Arc::new(ParquetFormat),
    ))
}

/// The options of every read: no user option applies to a table's files.
pub(super) fn read_options() -> FormatOptions {
    FormatOptions::defaults(ParquetFormat.options())
}
