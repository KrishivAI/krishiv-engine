// SPDX-License-Identifier: Apache-2.0
//! The one place that reads a manifest's bytes. Scan planning, the metadata
//! tables and commit validation call [`read_listed_manifest`], and manifest
//! merging and the maintenance procedures that walk a table's files
//! ([`MetadataReader`]) [`read_table_manifest`], which decrypt; the delete file
//! procedures call [`read_manifest`], which does not.
//!
//! - **Encryption**: a manifest whose manifest-list entry carries key metadata
//!   is refused before any request, with the caller's words for what it was
//!   doing, unless the caller gives its key. No caller parses the stored bytes
//!   of an encrypted manifest.
//! - **Length**: the entry's `manifest_length` is the size to read, as
//!   [`read_capped`] checks it; an entry without a positive length is read at
//!   the size the store lists.

use std::sync::Arc;

use iceberg::io::FileIO;
use iceberg::spec::{DataFile, ManifestFile, Snapshot, TableMetadata};
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};

use super::encrypted_file::{decryption_failed, read_encrypted};
use super::scan::{check_all_encrypted, read_capped, read_snapshot_manifests};
use super::table_keys::{FileKeys, TableKeys, list_key};
use crate::plan::ManifestFileEntry;

/// What a manifest-list entry says about reading its manifest.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ManifestRef<'a> {
    path: &'a str,
    length: i64,
    encrypted: bool,
}

impl<'a> From<&'a ManifestFile> for ManifestRef<'a> {
    fn from(m: &'a ManifestFile) -> Self {
        Self {
            path: &m.manifest_path,
            length: m.manifest_length,
            encrypted: m.key_metadata.is_some(),
        }
    }
}

impl<'a> From<&'a ManifestFileEntry> for ManifestRef<'a> {
    fn from(m: &'a ManifestFileEntry) -> Self {
        Self {
            path: &m.path,
            length: m.length,
            encrypted: m.key_metadata.is_some(),
        }
    }
}

/// The bytes of `manifest`, at most `max_bytes` of them. `refused` names what
/// an encrypted manifest stops, for the error.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` with `refused` for an encrypted manifest;
/// else as [`read_capped`].
pub(crate) async fn read_manifest(
    io: &FileIO,
    manifest: impl Into<ManifestRef<'_>>,
    refused: &str,
    max_bytes: u64,
) -> Result<bytes::Bytes, KrishivError> {
    let manifest = manifest.into();
    if manifest.encrypted {
        return Err(KrishivUnsupportedFeature {
            feature: refused.to_owned(),
        }
        .into());
    }
    let declared = u64::try_from(manifest.length).ok().filter(|n| *n > 0);
    read_capped(io, "manifest", manifest.path, declared, max_bytes).await
}

/// The plain bytes of `manifest`, at most `max_bytes` of them, opened with `key`
/// when there is one. A caller gives the key only for a manifest of an encrypted
/// list: in a plain list it is open to everybody who can read the list, so such
/// a manifest is refused.
///
/// # Errors
/// As [`read_encrypted`] with a key, else as [`read_manifest`].
pub(crate) async fn read_listed_manifest(
    io: &FileIO,
    manifest: impl Into<ManifestRef<'_>>,
    key: Option<&[u8]>,
    max_bytes: u64,
) -> Result<bytes::Bytes, KrishivError> {
    let manifest = manifest.into();
    match key {
        Some(key) => read_encrypted(io, "manifest", manifest.path, key, max_bytes).await,
        None => read_manifest(io, manifest, "encrypted Iceberg manifests", max_bytes).await,
    }
}

/// The plain bytes of `m`, a manifest of the table `metadata` is of: one its
/// current list names (opened with [`list_key`](super::table_keys::list_key))
/// or one this write made. In an encrypted table both are encrypted.
///
/// # Errors
/// As [`read_listed_manifest`] and [`FileKeys::of`];
/// `KRISHIV_ICEBERG_DECRYPTION_FAILED` for a plain manifest in an encrypted
/// table; `KRISHIV_UNSUPPORTED_FEATURE` with `refused` for an encrypted one in
/// a plain table.
pub(crate) async fn read_table_manifest(
    io: &FileIO,
    metadata: &TableMetadata,
    m: &ManifestFile,
    refused: &str,
    max_bytes: u64,
) -> Result<bytes::Bytes, KrishivError> {
    if FileKeys::of(metadata)?.is_none() {
        return read_manifest(io, m, refused, max_bytes).await;
    }
    check_all_encrypted(std::slice::from_ref(m))?;
    read_listed_manifest(io, m, m.key_metadata.as_deref(), max_bytes).await
}

/// How a maintenance procedure reads the metadata files of its table.
#[derive(Clone, Copy, Debug)]
pub(crate) struct MetadataReader<'a> {
    /// The table's file access.
    pub(crate) io: &'a FileIO,
    /// What opens the manifest lists of an encrypted table.
    pub(crate) keys: Option<&'a Arc<TableKeys>>,
    /// `krishiv.catalog.maxMetadataBytes`.
    pub(crate) max_bytes: u64,
}

impl<'a> MetadataReader<'a> {
    /// The files of a table opened without a key service.
    pub(crate) fn plain(io: &'a FileIO, max_bytes: u64) -> Self {
        Self {
            io,
            keys: None,
            max_bytes,
        }
    }

    /// The manifests `snapshot` of `metadata` lists.
    ///
    /// # Errors
    /// As [`list_key`] and [`read_snapshot_manifests`].
    pub(crate) async fn manifests(
        self,
        metadata: &TableMetadata,
        snapshot: &Snapshot,
    ) -> Result<Vec<ManifestFile>, KrishivError> {
        let key = list_key(self.keys.map(Arc::as_ref), metadata, snapshot).await?;
        read_snapshot_manifests(
            self.io,
            snapshot.manifest_list(),
            key.as_ref(),
            metadata.format_version() as u8,
            self.max_bytes,
        )
        .await
    }

    /// Opens the key of every manifest list of `metadata`, and reads no file.
    ///
    /// # Errors
    /// As [`list_key`].
    pub(crate) async fn check_keys(self, metadata: &TableMetadata) -> Result<(), KrishivError> {
        for snapshot in metadata.snapshots() {
            list_key(self.keys.map(Arc::as_ref), metadata, snapshot).await?;
        }
        Ok(())
    }
}

/// Refuses a file without key metadata among `files`, entries of a manifest of
/// the table `metadata` is of, when that table is encrypted: somebody without
/// its keys put it there, and a copy of the entry would vouch for it.
///
/// # Errors
/// `KRISHIV_ICEBERG_DECRYPTION_FAILED` naming the first such file; as
/// [`FileKeys::of`].
pub(crate) fn check_entries_encrypted<'a>(
    metadata: &TableMetadata,
    files: impl IntoIterator<Item = &'a DataFile>,
) -> Result<(), KrishivError> {
    if FileKeys::of(metadata)?.is_none() {
        return Ok(());
    }
    match files.into_iter().find(|f| f.key_metadata().is_none()) {
        Some(f) => Err(decryption_failed(
            "content file",
            f.file_path(),
            "it is not encrypted, but the manifest naming it is",
        )),
        None => Ok(()),
    }
}

#[cfg(test)]
#[path = "manifest_read_tests.rs"]
pub(crate) mod tests;
