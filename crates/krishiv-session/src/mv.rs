// SPDX-License-Identifier: Apache-2.0
//! Materialized views (design `0.4-M3-lake-mvs`): where they are recorded, and their refreshes.

pub(crate) mod checks;
#[cfg(feature = "delta")]
mod choose;
#[cfg(all(feature = "delta", feature = "streaming-state"))]
mod cost;
#[cfg(feature = "delta")]
pub(crate) mod create;
#[cfg(feature = "delta")]
mod data_time;
#[cfg(feature = "delta")]
mod lease;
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
#[cfg(feature = "delta")]
mod schedule;
pub mod store;

#[cfg(feature = "delta")]
pub use schedule::{OwnerSessions, ViewSchedule};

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
    /// Whether a schedule refreshes the views that have an interval.
    scheduled: std::sync::atomic::AtomicBool,
}

#[cfg(feature = "delta")]
impl Mvs {
    pub(crate) fn new(store: Arc<dyn MvStore>) -> Self {
        Self {
            store,
            locks: Mutex::default(),
            scheduled: std::sync::atomic::AtomicBool::new(false),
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
