// SPDX-License-Identifier: Apache-2.0
//! The AI indexes a query opened for its `vector_search` and `ai_search` calls.

use std::sync::{Arc, Mutex, PoisonError, Weak};

use krishiv_exec::{KeywordIndex, VectorIndex};
use krishiv_plan::{ReadSource, Scan, TableVersion};

use super::QueryCatalog;

/// An index opened for one column of one table version.
struct OpenedIndex<I: ?Sized> {
    source: ReadSource,
    version: Option<TableVersion>,
    column: String,
    /// The planning and then the planned query own it: this catalog lives as long as the frame
    /// it analyzed, and must not keep an index's memory.
    index: Weak<I>,
}

/// The indexes one query opened, by scan and column.
pub(super) struct OpenedIndexes<I: ?Sized>(Mutex<Vec<OpenedIndex<I>>>);

/// The vectors of the AI indexes a query's `vector_search` calls may use.
pub(super) type VectorIndexes = OpenedIndexes<dyn VectorIndex>;

/// The words of the AI indexes a query's `ai_search` calls may use.
pub(super) type KeywordIndexes = OpenedIndexes<dyn KeywordIndex>;

impl<I: ?Sized> Default for OpenedIndexes<I> {
    fn default() -> Self {
        Self(Mutex::new(Vec::new()))
    }
}

impl<I: ?Sized> OpenedIndexes<I> {
    /// The index opened for `column` of the table version `scan` reads.
    pub(super) fn get(&self, scan: &Scan, column: &str) -> Option<Arc<I>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|i| i.source == scan.source && i.version == scan.version && i.column == column)
            .find_map(|i| i.index.upgrade())
    }

    fn add(&self, scan: &Scan, column: &str, index: &Arc<I>) {
        let mut opened = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        opened.retain(|i| i.index.strong_count() > 0);
        opened.push(OpenedIndex {
            source: scan.source.clone(),
            version: scan.version,
            column: column.to_owned(),
            index: Arc::downgrade(index),
        });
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

    /// Records the index a `vector_search` over `scan`'s `column` may use, for as long as the
    /// caller holds it.
    pub(crate) fn add_vector_index(&self, scan: &Scan, column: &str, index: &Arc<dyn VectorIndex>) {
        self.vector_indexes.add(scan, column, index);
    }

    /// Records the index an `ai_search` over `scan`'s `column` may use, for as long as the
    /// caller holds it.
    pub(crate) fn add_keyword_index(
        &self,
        scan: &Scan,
        column: &str,
        index: &Arc<dyn KeywordIndex>,
    ) {
        self.keyword_indexes.add(scan, column, index);
    }
}
