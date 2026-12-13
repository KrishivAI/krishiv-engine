// SPDX-License-Identifier: Apache-2.0
//! The directories a no-paths session may still ask about (WR-1): those of managed tables.
//!
//! A no-paths session refuses every question about a path ([`crate::ReadOnlyPolicy`]), but the
//! engine itself asks about a managed table's directory when a statement creates, writes, renames
//! or drops that table, and the table's grants cover those questions (a managed table's directory
//! is its table's, [`super::GrantsPolicy`]). So a path is let through to the principal's own policy
//! when it lies inside the directory of a managed table of the permanent catalog, or inside the
//! managed location of a table the running statement creates ([`ManagedDirs::expect`]). Any other
//! path (a read by path, a `LOCATION`, a directory write, an external table's location) is refused.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use krishiv_plan::analyzer::Securable;

use super::index::IndexCache;
use super::model::ObjectKey;
use super::physical_key;
use crate::store::InMemoryCatalogStore;

/// The managed directories of one no-paths session's catalog, and those its running statement is
/// about to create.
#[derive(Debug, Default)]
pub(crate) struct ManagedDirs {
    catalog: OnceLock<Arc<InMemoryCatalogStore>>,
    index: IndexCache,
    /// The managed locations of the tables the running statement creates (one runs at a time: the
    /// next statement replaces them).
    pending: Mutex<Vec<ObjectKey>>,
}

impl ManagedDirs {
    /// Binds the catalog whose tables' directories count (once; later calls change nothing).
    pub(crate) fn bind(&self, store: &Arc<InMemoryCatalogStore>) {
        let _ = self.catalog.set(Arc::clone(store));
    }

    /// The managed locations the statement about to run creates, in place of the last statement's.
    pub(crate) fn expect(&self, dirs: &[PathBuf]) {
        let keys = dirs
            .iter()
            .filter(|d| d.is_absolute())
            .filter_map(|d| {
                let text = krishiv_exec::files::file_display(d);
                let path =
                    Securable::Path(krishiv_common::secret::OptionValue::from_user("path", text));
                ObjectKey::of(&path).and_then(physical_key)
            })
            .collect();
        if let Ok(mut pending) = self.pending.lock() {
            *pending = keys;
        }
    }

    /// Whether `securable` is a path inside the directory of a managed table, or of one being
    /// created. Any other securable, and a path that cannot be placed, is not.
    pub(crate) fn covers(&self, securable: &Securable) -> bool {
        if !matches!(securable, Securable::Path(_)) {
            return false;
        }
        let Some(key) = ObjectKey::of(securable).and_then(physical_key) else {
            return false;
        };
        if let Ok(pending) = self.pending.lock()
            && pending.iter().any(|dir| key.covered_by(dir, true))
        {
            return true;
        }
        let Some(store) = self.catalog.get() else {
            return false;
        };
        self.index
            .get(store)
            .owner_of_dir(&key)
            .is_some_and(|(_, managed)| managed)
    }
}
