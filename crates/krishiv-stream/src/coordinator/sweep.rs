// SPDX-License-Identifier: Apache-2.0
//! The background sweep of durable state (design DS D3): once this generation has a manifest, and
//! every [`SWEEP_PERIOD`] after it, the state instances of older generations that no manifest a
//! start may restore from names are removed. A sweep never fails a query: whatever goes wrong is
//! in its [`SweepOutcome`] and the next one tries again.
//!
//! The checkpoints are read back from the store by their number and never from a listing, which
//! can miss a new entry and a removed one:
//!
//! 1. From this run's newest durable checkpoint ([`LogPosition`]) down to the oldest one a start may
//!    fall back to, and no further: an earlier run may have removed any entry below that. An entry
//!    between them that is gone, unless this run removed it, or not readable, ends the sweep with
//!    nothing removed.
//! 2. Then a check that no newer run had started by the end of step 1. Its start entry would stand
//!    right after this run's newest entry and is never removed, so there is none if a create that
//!    this run began after step 1 succeeded, or if that slot is empty while this run makes no
//!    entry. A create that began earlier says nothing, so the sweep waits for its answer: a newer
//!    run may have started after it and removed the entry again. A run that starts later restores
//!    from one of the checkpoints of step 1, or from a later one of this run, which names no older
//!    state than they do.
//! 3. Only then does the backend list the older generations' files and remove the ones not named.

use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::KrishivError;
use krishiv_memory::{Clock, MemoryError};
use krishiv_state::{StateBackend, StateSnapshot, SweepReport};

use super::log_position::LogPosition;
use super::store::CheckpointStore;
use crate::log_entry::{EntryBody, EntryKind, decode_entry, entry_path};

/// The time between two sweeps (design DS D3).
pub const SWEEP_PERIOD: Duration = Duration::from_secs(600);

/// The time between two looks for this generation's first manifest.
pub const FIRST_MANIFEST_POLL: Duration = Duration::from_secs(10);

/// What one [`Sweeper::sweep`] came to.
#[derive(Debug)]
pub enum SweepOutcome {
    /// The backend swept; its report counts what it removed, kept and failed on.
    Swept(SweepReport),
    /// This generation has no manifest yet: an older one may still be restored from.
    NoManifestYet,
    /// Another run has an entry above this run's: the sweep is that run's, or the next one's.
    Superseded,
    /// The log entry at this path is gone or does not decode, so what it names is unknown and
    /// nothing was removed.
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
    position: LogPosition,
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
    /// The sweeper of `generation`, over the query's checkpoint `store` and state `backend`;
    /// `position` is its loop's.
    #[must_use]
    pub fn new(
        store: Arc<dyn CheckpointStore>,
        backend: Arc<dyn StateBackend>,
        generation: u32,
        position: LogPosition,
    ) -> Self {
        Self {
            store,
            backend,
            generation,
            position,
        }
    }

    /// One sweep. It may wait for the entry the run is making, so drop it when the run ends.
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
    /// once another writer has an entry above this run's.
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

    /// Steps 1 and 2: the snapshots every checkpoint a start may restore from names.
    async fn named(&self) -> Result<Named, KrishivError> {
        let Some(held) = self.position.held() else {
            return Ok(Named::Not(SweepOutcome::NoManifestYet));
        };
        let mut snapshots = Vec::new();
        for slot in (held.oldest..=held.newest).rev() {
            let path = entry_path(slot);
            let Some(bytes) = self.store.read(&path).await? else {
                // Asked after the read: the run moves its position before it deletes.
                if self.position.held().is_some_and(|now| slot < now.oldest) {
                    break;
                }
                return Ok(Named::Not(SweepOutcome::UnreadableManifest(path)));
            };
            let Ok(entry) = decode_entry(&bytes) else {
                return Ok(Named::Not(SweepOutcome::UnreadableManifest(path)));
            };
            if entry.kind != EntryKind::Checkpoint {
                continue;
            }
            let Ok(EntryBody::Checkpoint(manifest)) = entry.body else {
                return Ok(Named::Not(SweepOutcome::UnreadableManifest(path)));
            };
            snapshots.extend(manifest.state.into_values().flatten());
        }
        let step_1 = self.position.begun();
        loop {
            let newest = self.position.settled(step_1).await;
            if newest > step_1 {
                return Ok(Named::Snapshots(snapshots));
            }
            let found = self
                .store
                .read(&entry_path(newest.saturating_add(1)))
                .await?;
            if self.position.begun() != newest {
                continue; // This run began an entry meanwhile, perhaps the one read.
            }
            return Ok(match found {
                None => Named::Snapshots(snapshots),
                Some(_) => Named::Not(SweepOutcome::Superseded),
            });
        }
    }
}

#[cfg(test)]
mod tests;
