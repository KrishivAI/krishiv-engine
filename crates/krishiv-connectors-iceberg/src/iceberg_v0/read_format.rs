// SPDX-License-Identifier: Apache-2.0
//! The format a content file of the table is read with: what its manifest
//! entry names, never the file's suffix or the table's properties.

use std::sync::Arc;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::{
    FileDecryptors, FileFormat, FileRef, FormatOptions, IcebergFiles, IoContext, TableFileKind,
};

use super::encrypted_file::{EncryptedBlocks, EncryptedFile};
use crate::plan::{ContentFile, ContentKind, FileFormatKind};

/// The kind of the data or delete file `f`, a file of rows (`what` in the
/// error, like "position delete files").
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a Puffin file, which holds no rows, and for
/// an encrypted file that is not Avro: Parquet and ORC files are encrypted by
/// their own formats, not as an AGS1 stream.
pub(super) fn kind_of(f: &ContentFile, what: &str) -> Result<TableFileKind, KrishivError> {
    if f.key_metadata.is_some() && f.format != FileFormatKind::Avro {
        return Err(KrishivUnsupportedFeature {
            feature: format!(
                "reading encrypted Iceberg {:?} {what} ({})",
                f.format, f.path
            ),
        }
        .into());
    }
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

/// `located` as the content file `f` is read: with the size of its rows' bytes,
/// and its decryptor in `decryptors` when it is encrypted.
///
/// # Errors
/// `KRISHIV_ICEBERG_DECRYPTION_FAILED` for key metadata that opens no file.
pub(super) fn sized(
    f: &ContentFile,
    mut located: FileRef,
    decryptors: &mut FileDecryptors,
) -> Result<FileRef, KrishivError> {
    located.size = f.size;
    if let Some(key) = &f.key_metadata {
        let kind = match f.content {
            ContentKind::Data => "data file",
            ContentKind::PositionDeletes => "position delete file",
            ContentKind::EqualityDeletes => "equality delete file",
        };
        let file = EncryptedFile::new(kind, &f.path, key.expose())?;
        decryptors.insert(&mut located, Arc::new(EncryptedBlocks::new(file)?));
    }
    Ok(located)
}

/// [`sized`] for a file read on its own, and `io` as it reads that file.
///
/// # Errors
/// As [`sized`].
pub(super) fn sized_alone(
    f: &ContentFile,
    located: FileRef,
    io: &IoContext,
) -> Result<(FileRef, IoContext), KrishivError> {
    let mut decryptors = FileDecryptors::default();
    let file = sized(f, located, &mut decryptors)?;
    Ok((file, io.with_decryptors(decryptors)))
}

/// The options of every read: no user option applies to a table's files.
pub(super) fn read_options() -> FormatOptions {
    FormatOptions::defaults(ParquetFormat.options())
}
