// SPDX-License-Identifier: Apache-2.0
//! The global temporary views of one principal (`global_temp.v`), shared by every session of that
//! principal on a runtime, as Spark shares its `GlobalTempViewManager` between a session and the
//! sessions `newSession()` / `cloneSession()` make from it (the Spark 4.2.0 run in
//! `tests/fixtures/spark-4.2.0/global-temp-views/`). A server keeps one set per principal
//! ([`crate::sessions::owner_key`]), so two principals never see each other's views.
//!
//! A DataFrame global view pins the temporary tables it reads under hidden names from this set's
//! own counter ([`GLOBAL_PIN_PREFIX`]), stored here beside the view, so a session that never saw
//! the creating session's temporary tables still reads them.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use super::{TempTable, is_global_key};

/// The start (in lower case) of the hidden names a global view's pins live under: a kind of
/// [`HIDDEN_PREFIX`](super::HIDDEN_PREFIX) name, apart from the session's own (digits) and script results (`r`).
pub(crate) const GLOBAL_PIN_PREFIX: &str = "__krishiv_snapshot_g";

/// Whether `name` is a global view's pin, in any letter case.
pub(crate) fn is_global_pin(name: &str) -> bool {
    name.get(..GLOBAL_PIN_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(GLOBAL_PIN_PREFIX))
}

/// Whether the entry `name` lives in the shared [`GlobalViews`], not in the session's own map.
pub(crate) fn is_shared_name(name: &str) -> bool {
    is_global_key(name) || is_global_pin(name)
}

/// A map of temporary entries by lower-case name: the name as registered and the entry.
pub(crate) type Entries = BTreeMap<String, (String, Arc<TempTable>)>;

/// One principal's global temporary views and their pins: the map, its epoch and its hidden-name
/// counter, as a session catalog has its own.
#[derive(Debug, Default)]
pub(crate) struct GlobalViews {
    pub(super) tables: RwLock<Entries>,
    pub(super) epoch: AtomicU64,
    hidden: AtomicU64,
}

impl GlobalViews {
    /// The next hidden name for a global view's pin.
    pub(super) fn next_pin_name(&self) -> String {
        format!(
            "{GLOBAL_PIN_PREFIX}{}",
            self.hidden.fetch_add(1, Ordering::AcqRel)
        )
    }
}

/// The global view sets of a runtime, one per principal ([`crate::sessions::owner_key`]); they
/// live as long as the runtime, as Spark's live as long as the application. A set is never
/// removed, and its views and the in-memory data they pin stay after every session of the
/// principal has closed, until dropped. Limit (docs/concepts/known-differences.md "Tags and
/// global views"): nothing bounds or expires a principal's set yet.
#[derive(Debug, Default)]
pub(crate) struct GlobalViewSets {
    sets: std::sync::Mutex<std::collections::HashMap<String, Arc<GlobalViews>>>,
}

impl GlobalViewSets {
    /// The set of the principal `owner` (made on first use).
    pub(crate) fn of(&self, owner: String) -> Arc<GlobalViews> {
        Arc::clone(
            self.sets
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entry(owner)
                .or_default(),
        )
    }
}
