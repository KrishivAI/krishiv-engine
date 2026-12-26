// SPDX-License-Identifier: Apache-2.0
//! The AI indexes a query opened for its `vector_search` calls.

use std::sync::{Arc, Mutex, PoisonError};

use krishiv_exec::VectorIndex;
use krishiv_plan::{ReadSource, Scan, TableVersion};

use super::QueryCatalog;

/// An index opened for one column of one table version.
struct OpenedIndex {
    source: ReadSource,
    version: Option<TableVersion>,
    column: String,
    index: Arc<dyn VectorIndex>,
}

/// The indexes one query opened, by scan and column.
#[derive(Default)]
pub(super) struct VectorIndexes(Mutex<Vec<OpenedIndex>>);

impl VectorIndexes {
    /// The index opened for `column` of the table version `scan` reads.
    pub(super) fn get(&self, scan: &Scan, column: &str) -> Option<Arc<dyn VectorIndex>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|i| i.source == scan.source && i.version == scan.version && i.column == column)
            .map(|i| Arc::clone(&i.index))
    }
}

impl QueryCatalog {
    /// The permanent session-catalog table a scan of `name` reads, as `namespace.table` in lower
    /// case; `None` for a temporary entry.
    #[cfg(feature = "delta")]
    pub(crate) fn permanent_entry(&self, name: &[String]) -> Option<String> {
        self.entry_of(name)
            .map(|(key, _)| key)
            .filter(|key| super::entry_key(name).as_ref() == Some(key) && name.len() > 1)
    }

    /// Keeps the index a `vector_search` over `scan`'s `column` may use.
    pub(crate) fn add_vector_index(&self, scan: &Scan, column: &str, index: Arc<dyn VectorIndex>) {
        let mut opened = self
            .vector_indexes
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        opened.push(OpenedIndex {
            source: scan.source.clone(),
            version: scan.version,
            column: column.to_owned(),
            index,
        });
    }
}
