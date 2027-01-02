// SPDX-License-Identifier: Apache-2.0
//! What a metastore scan and a Unity Catalog scan share: the identity of an open Delta table.

use std::sync::Arc;

use krishiv_common::secret::OptionValue;
use krishiv_connectors_delta::table::DeltaTable;
use krishiv_plan::{TableFormatIdentity, TableIdentity, TableStorage};

/// The identity of an open Delta table.
pub(super) fn delta_identity(table: &DeltaTable, storage: TableStorage) -> Arc<TableIdentity> {
    Arc::new(TableIdentity::new(
        TableFormatIdentity::Delta {
            metadata_id: table.metadata_id().to_owned(),
            root: OptionValue::from_user("root", table.root()),
        },
        storage,
    ))
}
