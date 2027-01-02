// SPDX-License-Identifier: Apache-2.0
//! Materialized views (design `0.4-M3-lake-mvs`): where they are recorded, and their refreshes.

pub(crate) mod checks;
#[cfg(feature = "delta")]
pub(crate) mod choose;
#[cfg(feature = "delta")]
mod compact;
#[cfg(all(feature = "delta", feature = "streaming-state"))]
mod cost;
#[cfg(feature = "delta")]
pub(crate) mod create;
#[cfg(feature = "delta")]
pub(crate) mod data_time;
#[cfg(all(feature = "delta", feature = "streaming-state"))]
mod maintain;
#[cfg(feature = "delta")]
#[cfg_attr(
    not(any(test, feature = "streaming-state")),
    expect(dead_code, reason = "only a build with durable state saves any")
)]
mod pending;
#[cfg(feature = "delta")]
mod plan_reasons;
#[cfg(feature = "delta")]
mod refresh;
#[cfg(feature = "delta")]
mod refresher;
pub mod store;
#[cfg(feature = "delta")]
pub(crate) mod upkeep;

/// The folder in a view's directory that holds its saved state. Always known: the grants close it to readers of the view,
/// also in a build that writes none. Its name starts with `_`, so neither a reader nor `VACUUM` of the table takes the
/// files for the table's.
pub(crate) const STATE_DIR: &str = "_krishiv_state";

#[cfg(feature = "delta")]
use std::collections::HashMap;
#[cfg(feature = "delta")]
use std::sync::{Arc, Mutex, PoisonError};

#[cfg(feature = "delta")]
use store::{MemoryMvStore, MvName, MvStore};

/// The runtime's materialized views: their records, and one lock per view for its refreshes.
/// Views are refreshed over Delta tables only.
#[cfg(feature = "delta")]
pub(crate) struct Mvs {
    pub(crate) store: Arc<dyn MvStore>,
    locks: Mutex<HashMap<MvName, Arc<tokio::sync::Mutex<()>>>>,
    /// One per view, held while its table is compacted.
    compactions: Mutex<HashMap<MvName, Arc<tokio::sync::Mutex<()>>>>,
    /// Held while a view's table and its record come or go together.
    names: Mutex<()>,
}

#[cfg(feature = "delta")]
impl Mvs {
    pub(crate) fn new(store: Arc<dyn MvStore>) -> Self {
        Self {
            store,
            locks: Mutex::default(),
            compactions: Mutex::default(),
            names: Mutex::default(),
        }
    }
}

#[cfg(feature = "delta")]
impl Default for Mvs {
    fn default() -> Self {
        Self::new(Arc::new(MemoryMvStore::new()))
    }
}

#[cfg(feature = "delta")]
impl Mvs {
    /// The lock of the view `name`.
    fn lock_of(&self, name: &MvName) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(locks.entry(name.clone()).or_default())
    }

    /// The lock of the compaction of the view `name`.
    fn compaction_lock_of(&self, name: &MvName) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = (self.compactions.lock()).unwrap_or_else(PoisonError::into_inner);
        Arc::clone(locks.entry(name.clone()).or_default())
    }
}

impl crate::session::Session {
    /// Runs `change`, which adds or drops tables of the session catalog and the records of the views they hold, with
    /// no other such change in between.
    pub(crate) fn with_view_names<R>(&self, change: impl FnOnce() -> R) -> R {
        #[cfg(feature = "delta")]
        let runtime = self.runtime();
        #[cfg(feature = "delta")]
        let _names = (runtime.mvs.names.lock()).unwrap_or_else(PoisonError::into_inner);
        change()
    }

    /// The names of the materialized views whose rows `table`, an entry of the session catalog, holds.
    ///
    /// # Errors
    /// The store of the views cannot be read.
    pub(crate) fn views_of(
        &self,
        table: &crate::store::CatalogTable,
    ) -> Result<Vec<Vec<String>>, krishiv_common::error::KrishivError> {
        #[cfg(feature = "delta")]
        let views = create::views_in(&*self.runtime().mvs.store, table)?;
        #[cfg(not(feature = "delta"))]
        let views = {
            let _ = table;
            Vec::new()
        };
        Ok(views)
    }

    /// Removes the records of `views`, whose tables were dropped, so a later table of the name is not taken for one.
    /// [`Self::views_of`] finds them before the drop: a store that cannot be read then refuses the drop, and does not
    /// fail it halfway.
    ///
    /// # Errors
    /// The store of the views cannot be written. Every view was tried.
    pub(crate) fn forget_views(
        &self,
        views: &[Vec<String>],
    ) -> Result<(), krishiv_common::error::KrishivError> {
        let mut forgotten = Ok(());
        if let Some(store) = self.runtime().mv_store() {
            for name in views {
                forgotten = forgotten.and(store.remove(name).map(|_| ()));
            }
        }
        forgotten
    }
}

impl crate::runtime::EngineRuntime {
    /// The records of the materialized views; `None` in a build without `delta`, which has no views.
    pub(crate) fn mv_store(&self) -> Option<std::sync::Arc<dyn store::MvStore>> {
        #[cfg(feature = "delta")]
        let store = Some(std::sync::Arc::clone(&self.mvs.store));
        #[cfg(not(feature = "delta"))]
        let store = None;
        store
    }
}
