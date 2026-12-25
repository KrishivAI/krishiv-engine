// SPDX-License-Identifier: Apache-2.0
//! The position history of an Iceberg target: the parent chain of the current snapshot of `main`.

use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::IcebergTable;

use crate::position::{Commit, History, Parent};

/// [`History`] over one loaded Iceberg table. A commit id is a snapshot id.
#[derive(Debug, Clone, Copy)]
pub struct IcebergHistory<'a>(pub &'a IcebergTable);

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
