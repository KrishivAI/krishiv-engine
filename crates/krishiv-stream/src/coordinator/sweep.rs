// SPDX-License-Identifier: Apache-2.0
//! The background sweep of durable state (design DS D3): once this generation has a manifest, and
//! every [`SWEEP_PERIOD`] after it, the state instances of older generations that no manifest on
//! file names are removed. The manifests are read back from the checkpoint store, not taken from
//! memory, so a manifest whose delete failed still protects its state. A sweep never fails a query:
//! whatever goes wrong is in its [`SweepOutcome`] and the next one tries again.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::future::{Either, select};
use krishiv_common::error::KrishivError;
use krishiv_memory::{Clock, MemoryError};
use krishiv_state::{StateBackend, StateSnapshot, SweepReport};

use super::store::CheckpointStore;
use crate::log_entry::{EntryBody, EntryKind, decode_entry};

/// The time between two sweeps (design DS D3).
pub const SWEEP_PERIOD: Duration = Duration::from_secs(600);

/// The time between two looks for this generation's first manifest.
pub const FIRST_MANIFEST_POLL: Duration = Duration::from_secs(10);

/// The longest a finished run waits for its last sweep (`RunSweep::last`).
pub const LAST_SWEEP_LIMIT: Duration = Duration::from_secs(30);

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

impl SweepOutcome {
    /// What the query's log says about it, for an outcome someone should look at.
    fn warning(&self) -> Option<String> {
        match self {
            Self::Swept(report) if report.failed > 0 => Some(format!(
                "old state was not removed from {} places and is tried again later: {}",
                report.failed,
                report.first_failure.as_deref().unwrap_or("unknown")
            )),
            Self::UnreadableManifest(path) => Some(format!(
                "no old state is removed while the checkpoint file {path} cannot be read"
            )),
            Self::Failed(e) => Some(format!("old state was not removed: {e}")),
            Self::Swept(_) | Self::NoManifestYet | Self::Superseded => None,
        }
    }
}

/// The sweeps of one run of a query: next to its epochs while they run, and once more after a run
/// that was too short for one.
pub(crate) struct RunSweep<'a> {
    sweeper: Option<Sweeper>,
    clock: &'a dyn Clock,
    warn: &'a (dyn Fn(&str) + Send + Sync),
    /// A sweep of this run reached the backend, or is no longer this run's to make.
    done: AtomicBool,
}

impl<'a> RunSweep<'a> {
    /// The sweeps by `sweeper`; none without one. What goes wrong is told to `warn`.
    pub(crate) fn new(
        sweeper: Option<Sweeper>,
        clock: &'a dyn Clock,
        warn: &'a (dyn Fn(&str) + Send + Sync),
    ) -> Self {
        Self {
            sweeper,
            clock,
            warn,
            done: AtomicBool::new(false),
        }
    }

    fn report(&self, outcome: &SweepOutcome) {
        if let Some(warning) = outcome.warning() {
            (self.warn)(&warning);
        }
        if matches!(outcome, SweepOutcome::Swept(_) | SweepOutcome::Superseded) {
            self.done.store(true, Ordering::Relaxed);
        }
    }

    /// Runs `epochs` to their end, sweeping next to them. A sweep still going then is dropped: the
    /// next one finishes it.
    pub(crate) async fn beside<T>(&self, epochs: impl Future<Output = T>) -> T {
        let Some(sweeper) = &self.sweeper else {
            return epochs.await;
        };
        let sweeps = pin!(sweeper.run(self.clock, |outcome| self.report(outcome)));
        match select(pin!(epochs), sweeps).await {
            Either::Left((result, _)) => result,
            Either::Right((ended, epochs)) => {
                if let Err(e) = ended {
                    (self.warn)(&format!("old state is no longer removed in this run: {e}"));
                }
                epochs.await
            }
        }
    }

    /// The sweep of a run that finished before one was made, for at most [`LAST_SWEEP_LIMIT`]. A
    /// query started again and again with a bounded trigger would never sweep without it.
    pub(crate) async fn last(&self) {
        let Some(sweeper) = &self.sweeper else {
            return;
        };
        if self.done.load(Ordering::Relaxed) {
            return;
        }
        let limit = match self.clock.sleep_until(self.clock.now() + LAST_SWEEP_LIMIT) {
            Ok(limit) => limit,
            Err(e) => return (self.warn)(&format!("old state was not removed: {e}")),
        };
        if let Either::Left((outcome, _)) = select(pin!(sweeper.sweep()), limit).await {
            self.report(&outcome);
        }
    }
}

#[cfg(test)]
mod tests;
