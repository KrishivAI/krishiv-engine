// SPDX-License-Identifier: Apache-2.0
//! The one place that reads a manifest's bytes: scan planning, commit
//! validation, manifest rewriting and merging, the metadata tables and the
//! maintenance procedures all call [`read_manifest`].
//!
//! - **Encryption**: a manifest whose manifest-list entry carries key metadata
//!   is refused before any request, with the caller's words for what it was
//!   doing. No caller parses the bytes of an encrypted manifest.
//! - **Length**: the entry's `manifest_length` is the size to read, as
//!   [`read_capped`] checks it; an entry without a positive length is read at
//!   the size the store lists.

use iceberg::io::FileIO;
use iceberg::spec::ManifestFile;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};

use super::scan::read_capped;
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
            encrypted: m.encrypted,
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

#[cfg(test)]
#[path = "manifest_read_tests.rs"]
pub(crate) mod tests;
