// SPDX-License-Identifier: Apache-2.0
//! The background sweep of durable state (design DS D3): once this generation has a manifest, and
//! every [`SWEEP_PERIOD`] after it, the state instances of older generations that no manifest on
//! file names are removed. The manifests are read back from the checkpoint store, not taken from
//! memory, so a manifest whose delete failed still protects its state. A sweep never fails a query:
//! whatever goes wrong is in its [`SweepOutcome`] and the next one tries again.

use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::KrishivError;
use krishiv_memory::{Clock, MemoryError};
use krishiv_state::{StateBackend, StateSnapshot, SweepReport};

use super::store::CheckpointStore;
use crate::log_entry::{EntryBody, EntryKind, decode_entry};

/// The time between two sweeps (design DS D3).
pub const SWEEP_PERIOD: Duration = Duration::from_secs(600);

/// The time between two looks for this generation's first manifest.
pub const FIRST_MANIFEST_POLL: Duration = Duration::from_secs(10);

const LOG: &str = "log/";

/// What one [`Sweeper::sweep`] came to.
#[derive(Debug)]
pub enum SweepOutcome {
    /// The backend swept; its report counts what it removed, kept and failed on.
    Swept(SweepReport),
    /// This generation has no manifest yet: an older one may still be restored from.
    NoManifestYet,
    /// A newer generation has a log entry: the sweep is that generation's.
    Superseded,
    /// The log entry at this path does not decode, so what it names is unknown and nothing was removed.
    UnreadableManifest(String),
    /// The checkpoint store or the backend failed.
    Failed(KrishivError),
}

/// Sweeps one query's durable state for one generation; see the module docs.
#[derive(Clone)]
pub struct Sweeper {
    store: Arc<dyn CheckpointStore>,
    backend: Arc<dyn StateBackend>,
    generation: u32,
}

impl std::fmt::Debug for Sweeper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sweeper")
            .field("backend", &self.backend)
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

/// The manifests on file.
enum Named {
    Snapshots(Vec<StateSnapshot>),
    Not(SweepOutcome),
}

impl Sweeper {
    /// The sweeper of `generation`, over the query's checkpoint `store` and state `backend`.
    #[must_use]
    pub fn new(
        store: Arc<dyn CheckpointStore>,
        backend: Arc<dyn StateBackend>,
        generation: u32,
    ) -> Self {
        Self {
            store,
            backend,
            generation,
        }
    }

    /// One sweep.
    pub async fn sweep(&self) -> SweepOutcome {
        let snapshots = match self.named().await {
            Ok(Named::Snapshots(snapshots)) => snapshots,
            Ok(Named::Not(outcome)) => return outcome,
            Err(e) => return SweepOutcome::Failed(e),
        };
        match self.backend.sweep(self.generation, &snapshots).await {
            Ok(report) => SweepOutcome::Swept(report),
            Err(e) => SweepOutcome::Failed(e),
        }
    }

    /// Sweeps until dropped: as soon as this generation has a manifest (looked for every
    /// [`FIRST_MANIFEST_POLL`]), then every [`SWEEP_PERIOD`]. `report` gets every outcome. Returns
    /// once a newer generation has taken over.
    ///
    /// # Errors
    /// [`MemoryError::TimerUnavailable`] when `clock` cannot time a sleep: no more sweeps run.
    pub async fn run(
        &self,
        clock: &dyn Clock,
        mut report: impl FnMut(&SweepOutcome) + Send,
    ) -> Result<(), MemoryError> {
        loop {
            let outcome = self.sweep().await;
            report(&outcome);
            let wait = match outcome {
                SweepOutcome::Superseded => return Ok(()),
                SweepOutcome::NoManifestYet => FIRST_MANIFEST_POLL,
                _ => SWEEP_PERIOD,
            };
            clock.sleep_until(clock.now() + wait)?.await;
        }
    }

    /// The snapshots every checkpoint in the log names.
    async fn named(&self) -> Result<Named, KrishivError> {
        let mut snapshots = Vec::new();
        let mut newest = None;
        for path in self.store.list(LOG).await? {
            // Gone since the listing: retention deleted it, and nothing restores from it any more.
            let Some(bytes) = self.store.read(&path).await? else {
                continue;
            };
            let Ok(entry) = decode_entry(&bytes) else {
                return Ok(Named::Not(SweepOutcome::UnreadableManifest(path)));
            };
            // Any entry of a newer generation, its start entry too, replaces this run.
            if entry.header.generation > Some(self.generation) {
                return Ok(Named::Not(SweepOutcome::Superseded));
            }
            if entry.kind != EntryKind::Checkpoint {
                continue;
            }
            let Ok(EntryBody::Checkpoint(manifest)) = entry.body else {
                return Ok(Named::Not(SweepOutcome::UnreadableManifest(path)));
            };
            newest = newest.max(Some(manifest.generation));
            snapshots.extend(manifest.state.into_values().flatten());
        }
        Ok(if newest == Some(self.generation) {
            Named::Snapshots(snapshots)
        } else {
            Named::Not(SweepOutcome::NoManifestYet)
        })
    }
}

#[cfg(test)]
mod tests;
