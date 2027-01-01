// SPDX-License-Identifier: Apache-2.0
//! [`LoadedDeclared`]: what a declared catalog answers a load with.

use super::DeclaredTable;
use krishiv_plan::analyzer::TableMeta;
use std::sync::Arc;

/// What [`CallerCatalog::load_declared`](super::CallerCatalog::load_declared) found: the analyzer's metadata and, when the catalog
/// can read the table, the [`DeclaredTable`] its scans open.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct LoadedDeclared {
    /// The table's metadata.
    pub meta: TableMeta,
    /// What a scan opens; `None` for a catalog that resolves names only.
    pub table: Option<Arc<dyn DeclaredTable>>,
    /// A registered format's table: the name and folder, set by [`LoadedDeclared::format`].
    pub format: Option<(String, String)>,
    /// A [`format`](Self::format) table opens without a write interface.
    pub read_only: bool,
}

impl LoadedDeclared {
    /// `meta`, read through `table`.
    #[must_use]
    pub fn new(meta: TableMeta, table: Option<Arc<dyn DeclaredTable>>) -> Self {
        Self {
            meta,
            table,
            format: None,
            read_only: false,
        }
    }

    /// A table of the registered format `name` in the folder `location`: the format reads its
    /// columns and rows, as for a read by path.
    #[must_use]
    pub fn format(meta: TableMeta, name: &str, location: String) -> Self {
        Self {
            meta,
            table: None,
            format: Some((name.to_owned(), location)),
            read_only: false,
        }
    }

    /// With `read_only`, a [`format`](Self::format) table refuses writes.
    #[must_use]
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }
}
