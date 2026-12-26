// SPDX-License-Identifier: Apache-2.0
//! Which table a [`Scan`](super::Scan) reads or a write changes ([`TableIdentity`]), so that a process without the
//! table's catalog opens the same one (design 0.4-scan-version).

use krishiv_common::secret::OptionValue;

/// Which table a scan reads or a write changes. The version read is the scan's own
/// [`version`](super::Scan::version).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TableIdentity {
    /// The table, in the terms of its format.
    pub format: TableFormatIdentity,
    /// How its files are reached.
    pub storage: TableStorage,
}

impl TableIdentity {
    /// The identity of the table `format` names, reached through `storage`.
    #[must_use]
    pub fn new(format: TableFormatIdentity, storage: TableStorage) -> Self {
        Self { format, storage }
    }

    /// The id the format gives the table for life: the Iceberg table UUID (absent on an old v1
    /// table) or the Delta `metaData.id`.
    #[must_use]
    pub fn table_id(&self) -> Option<&str> {
        match &self.format {
            TableFormatIdentity::Iceberg { table_uuid, .. } => table_uuid.as_deref(),
            TableFormatIdentity::Delta { metadata_id, .. } => Some(metadata_id),
        }
    }
}

/// A table in the terms of its format.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TableFormatIdentity {
    /// An Apache Iceberg table.
    Iceberg {
        /// The table's UUID, never the nil one; `None` for a format v1 table whose metadata has none.
        table_uuid: Option<String>,
        /// The branch read, `main` for the current version; `None` when a snapshot was named, or a tag, which is one.
        ref_name: Option<String>,
        /// The metadata file the plan was made from.
        metadata_file: OptionValue,
    },
    /// A Delta Lake table.
    Delta {
        /// `metaData.id` at the version read.
        metadata_id: String,
        /// The table's root directory.
        root: OptionValue,
    },
}

/// How the files of a table are reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TableStorage {
    /// With the identity of the node.
    Node,
    /// Only with credentials the table's catalog hands out.
    Vended,
}
