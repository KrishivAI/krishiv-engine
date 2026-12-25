// SPDX-License-Identifier: Apache-2.0
//! The keys of a file to be written: fresh random data keys, wrapped by the
//! server's key service, and the metadata that names them.

use std::sync::Arc;

use krishiv_common::error::KrishivInvalidFormatOptionValue;
use parquet::encryption::encrypt::FileEncryptionProperties;

use super::keys::Access;
use super::options::{self, WriteOptions};
use super::service;
use crate::error::{FormatError, FormatResult};
use crate::io::IoContext;
use crate::options::FormatOptions;

/// The encryption of one file of the columns `leaves`.
pub(in crate::parquet) async fn properties(
    io: &IoContext,
    leaves: &[String],
    w: &WriteOptions,
    o: &FormatOptions,
) -> FormatResult<Arc<FileEncryptionProperties>> {
    let keys = io.parquet_keys().ok_or_else(|| {
        FormatError::Other(service::unavailable(
            &w.footer,
            "the server has no Parquet key service (krishiv.parquet.encryption.keyService)",
        ))
    })?;
    if let Some((column, _)) = w.columns.iter().find(|(c, _)| !leaves.contains(c)) {
        return Err(FormatError::Other(
            KrishivInvalidFormatOptionValue {
                value: format!("'{column}'"),
                option: format!("\"{}\"", options::COLUMN_KEYS),
                format: "\"parquet\"".to_owned(),
                reason: format!(
                    "the file has no such column; its columns are {}",
                    leaves.join(", ")
                ),
            }
            .into(),
        ));
    }
    let access = Access {
        principal: io.principal(),
        token: o
            .resolve_secret(options::ACCESS_TOKEN, io.principal(), io.secrets())
            .await
            .map_err(FormatError::Other)?,
        secrets: io.secrets(),
        lifetime: options::lifetime(o),
    };
    let (key, material) = keys
        .create(&w.footer, w.key_bytes, w.kek_bytes, &access)
        .await
        .map_err(FormatError::Other)?;
    let mut builder = FileEncryptionProperties::builder(key.to_vec())
        .with_footer_key_metadata(material.to_metadata(true))
        .with_plaintext_footer(w.plaintext_footer);
    for leaf in leaves {
        let own = w.columns.iter().find(|(c, _)| c == leaf).map(|(_, m)| m);
        let master = match own {
            Some(master) => master,
            None if w.complete => &w.footer,
            None => continue,
        };
        let (key, material) = keys
            .create(master, w.key_bytes, w.kek_bytes, &access)
            .await
            .map_err(FormatError::Other)?;
        builder =
            builder.with_column_key_and_metadata(leaf, key.to_vec(), material.to_metadata(false));
    }
    builder
        .build()
        .map_err(|e| FormatError::WriteFailed(e.to_string()))
}
