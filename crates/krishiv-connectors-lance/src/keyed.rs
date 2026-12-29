// SPDX-License-Identifier: Apache-2.0
//! Idempotency keys against the versions of a table.
//!
//! Lance compares the key of an append when it commits. A row-level statement has to do it itself:
//! it reads the versions that came after the one it was planned on, and commits only as the next
//! version after the last one it read.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use lance_core::Error;
use lance_io::object_store::ObjectStore;
use lance_table::format::{IndexMetadata, Manifest, Transaction};
use lance_table::io::commit::{
    CommitError, CommitHandler, ConditionalPutCommitHandler, ManifestLocation,
    ManifestNamingScheme, ManifestWriter,
};
use lance_table_runtime::Table;
use object_store::path::Path;

use crate::sink::IDEMPOTENCY_PROPERTY;

/// Whether the transaction with these properties is that of a write with `key`.
pub(crate) fn holds(properties: Option<&Arc<HashMap<String, String>>>, key: &str) -> bool {
    properties
        .and_then(|p| p.get(IDEMPOTENCY_PROPERTY))
        .is_some_and(|k| k == key)
}

/// The newest version of `table`, and whether a write with `key` made one of those after
/// `checked`.
pub(crate) async fn landed_after(
    table: &Table,
    checked: u64,
    key: &str,
) -> Result<(u64, bool), Error> {
    let newest = table.latest_version_id().await?;
    for version in checked + 1..=newest {
        let transaction = table.read_transaction_by_version(version).await?;
        if transaction.is_some_and(|t| holds(t.transaction_properties.as_ref(), key)) {
            return Ok((newest, true));
        }
    }
    Ok((newest, false))
}

/// Writes the manifest of one version only: a commit that another one got ahead of makes none.
#[derive(Debug)]
pub(crate) struct OnlyVersion {
    version: u64,
    refused: AtomicBool,
}

impl OnlyVersion {
    pub(crate) fn new(version: u64) -> Self {
        Self {
            version,
            refused: AtomicBool::new(false),
        }
    }

    /// Whether Lance asked for another version, which was not written.
    pub(crate) fn refused(&self) -> bool {
        self.refused.load(Ordering::Acquire)
    }
}

#[async_trait::async_trait]
impl CommitHandler for OnlyVersion {
    fn is_version_not_found_definitive(&self) -> bool {
        ConditionalPutCommitHandler.is_version_not_found_definitive()
    }

    fn propagate_commit_error_after_success(&self) -> bool {
        ConditionalPutCommitHandler.propagate_commit_error_after_success()
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &Path,
        object_store: &ObjectStore,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<Transaction>,
    ) -> Result<ManifestLocation, CommitError> {
        if manifest.version != self.version {
            self.refused.store(true, Ordering::Release);
            return Err(CommitError::CommitConflict);
        }
        ConditionalPutCommitHandler
            .commit(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await
    }
}
