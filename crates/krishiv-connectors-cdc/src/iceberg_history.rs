// SPDX-License-Identifier: Apache-2.0
//! The position history of an Iceberg target: the parent chain of the current snapshot of `main`.

use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::IcebergTable;

use crate::position::{Commit, History, Parent, SourceKey};

/// [`History`] over one loaded Iceberg table. A commit id is a snapshot id.
#[derive(Debug, Clone, Copy)]
pub struct IcebergHistory<'a>(pub &'a IcebergTable);

impl IcebergHistory<'_> {
    /// Puts the source's tag back on `commit`, the one a stream start found, so snapshot expiry
    /// keeps the stream's last position (design/platform-specs/ingest-and-cdc.md §8.5).
    ///
    /// # Errors
    ///
    /// The table's commit errors.
    pub async fn put_back_tag(&self, source: &SourceKey, commit: &str) -> Result<(), KrishivError> {
        // A found commit is a snapshot id; anything else has no snapshot to tag.
        let Ok(snapshot) = commit.parse() else {
            return Ok(());
        };
        self.0
            .put_position_tag(&source.iceberg_tag(), snapshot)
            .await
    }
}

impl History for IcebergHistory<'_> {
    async fn commit(&self, id: &str) -> Result<Option<Commit>, KrishivError> {
        // A snapshot that is gone, or an id that is not a snapshot id, is a gap.
        let found = id.parse().ok().and_then(|id| self.0.position_commit(id));
        Ok(found.map(|found| Commit {
            position: found.position,
            parent: found
                .parent
                .map_or(Parent::First, |parent| Parent::Commit(parent.to_string())),
        }))
    }
}

#[cfg(test)]
#[path = "iceberg_history_tests.rs"]
mod tests;
