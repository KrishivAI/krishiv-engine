// SPDX-License-Identifier: Apache-2.0
//! The continuous side of a run (S4 §4): a real-time trigger over the same recovery, tasks and end
//! record as the other triggers, with [`ContinuousLoop`] in place of the epoch-batched loop.
//!
//! An epoch of a real-time trigger is a checkpoint. Every epoch reports its progress when it is
//! over (S4 §7); the run is never idle.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::stream::{EpochId, ProfileKind};

use super::{QueryRun, Stored, unsupported};
use crate::coordinator::cadence::{self, Cadence};
use crate::coordinator::continuous::{ContinuousLoop, EpochHooks};
use crate::coordinator::drive::{DriveEnd, DriverEnv, Progress};
use crate::coordinator::retention::Retention;
use crate::coordinator::run::{EpochOutcome, EpochRows, LoopConfig, Resume};
use crate::coordinator::watermark::WatermarkTracker;
use crate::local::LocalIo;
use crate::manifest::Manifest;
use crate::record::EpochCut;
use crate::recovery::Started;
use crate::trigger::{ContinuousParity, Profile};

/// Refuses what a continuous run does not do yet, before anything is written.
pub(super) fn check_run(run: &QueryRun, profile: Profile) -> Result<(), KrishivError> {
    let Profile::Continuous { spark, .. } = profile else {
        return Ok(());
    };
    if spark == ContinuousParity::LegacyContinuous {
        return Err(unsupported("a continuous trigger"));
    }
    if !run.lowered.delays_ms().is_empty() && run.lowered.source_watermark().is_none() {
        return Err(unsupported(
            "a real-time trigger with more than one event-time watermark or with one that is not \
             directly on a column of the source",
        ));
    }
    if !run.sink.delivery().allowed_in_continuous() {
        return Err(unsupported("a real-time trigger with foreachBatch"));
    }
    Ok(())
}

/// Refuses a restart that changes between a real-time trigger and another one: the epochs of one
/// have cut files where the epochs of the other have end offsets in their records.
pub(super) fn check_profile(stored: &Stored, profile: Profile) -> Result<(), KrishivError> {
    let now = profile.kind() == ProfileKind::Continuous;
    let changed = stored
        .records
        .iter()
        .any(|(record, _)| (record.profile == ProfileKind::Continuous) != now);
    match (changed, now) {
        (false, _) => Ok(()),
        (true, true) => Err(unsupported(
            "a real-time trigger on a checkpoint that another kind of trigger wrote",
        )),
        (true, false) => Err(unsupported(
            "a trigger that is not real-time on a checkpoint that a real-time trigger wrote",
        )),
    }
}

/// The cuts of the epochs that `started` replays.
pub(super) fn cuts(started: &Started) -> Vec<EpochCut> {
    let replayed = started.replay.chain.iter();
    replayed
        .filter_map(|epoch| started.replay_files.cuts.get(epoch))
        // The plan of the replay refused an unreadable cut.
        .filter_map(|cut| cut.as_ref().ok().cloned())
        .collect()
}

/// The cadence of a run whose trigger fixes its epochs and checkpoints; the rest is the settings'.
pub(super) fn cadence(
    settings: &BTreeMap<String, String>,
    epoch_interval: Duration,
    checkpoint_interval: Duration,
) -> Result<Cadence, KrishivError> {
    Ok(Cadence {
        epoch_interval,
        // The trigger's interval is the user's: it does not grow.
        epoch_ceiling: epoch_interval,
        // The checkpoint timer counts from the start of the run, so with equal intervals the first
        // epoch would have no checkpoint.
        checkpoint_interval: if checkpoint_interval <= epoch_interval {
            Duration::ZERO
        } else {
            checkpoint_interval
        },
        ..Cadence::from_conf(settings, cadence::Profile::Continuous)?
    })
}

/// What the loop is built from.
pub(super) struct Epochs<'a> {
    pub(super) config: LoopConfig,
    pub(super) cadence: Cadence,
    pub(super) retention: Retention,
    pub(super) resume: Resume,
    pub(super) restored: Option<&'a Manifest>,
    /// The continuous tracker, at the restored watermark.
    pub(super) watermarks: WatermarkTracker,
}

/// Closes the restored group, starts the tasks with the loop's plan and runs until the query is
/// stopped, cancelled or fails.
pub(super) async fn run_epochs(
    epochs: Epochs<'_>,
    io: &LocalIo,
    env: &dyn DriverEnv,
) -> Result<DriveEnd, KrishivError> {
    let Epochs {
        config,
        cadence,
        retention,
        resume,
        restored,
        watermarks,
    } = epochs;
    let hooks = Hooks {
        env,
        started: Mutex::default(),
    };
    let mut run = ContinuousLoop::new(io, io, config, &cadence, watermarks, EpochId::FIRST)
        .with_hooks(&hooks)
        .with_retention(retention)
        .resume(resume)?;
    // S0 §5.4 step 4: the manifest's open epochs are committed before any new epoch.
    if run.commit_restored().await?.is_none() {
        return Ok(DriveEnd::Cancelled);
    }
    let offsets = restored
        .map(|m| m.source_offsets.clone())
        .unwrap_or_default();
    let now_us = env.now_ms().saturating_mul(1_000);
    let Some(start) = run.start(&offsets, now_us).await? else {
        return Ok(DriveEnd::Cancelled);
    };
    io.launch(start)?;
    match run.run().await? {
        EpochOutcome::Cancelled => Ok(DriveEnd::Cancelled),
        EpochOutcome::Stopped => {
            io.end_tasks();
            if !run.wait_for_close().await {
                env.warn("a task of the finished query did not close in time and is being stopped");
            }
            Ok(DriveEnd::Stopped)
        }
        outcome @ (EpochOutcome::Ran(_) | EpochOutcome::NoData) => Err(InternalError {
            message: format!("a continuous run ended with {outcome:?}"),
        }
        .into()),
    }
}

/// The loop's epochs as the driver's environment hears of them.
struct Hooks<'a> {
    env: &'a dyn DriverEnv,
    /// When each epoch that is not over started.
    started: Mutex<BTreeMap<EpochId, i64>>,
}

impl Hooks<'_> {
    fn started(&self) -> MutexGuard<'_, BTreeMap<EpochId, i64>> {
        self.started.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl EpochHooks for Hooks<'_> {
    fn before_epoch(&self) -> BoxFuture<'_, Result<(), KrishivError>> {
        self.env.before_epoch()
    }

    fn begun(&self, epoch: EpochId) {
        self.env.tick();
        let now = self.env.now_ms();
        let _new = self.started().insert(epoch, now);
    }

    fn ended(&self, epoch: EpochId, rows: EpochRows) {
        let ended_ms = self.env.now_ms();
        let started_ms = self.started().remove(&epoch).unwrap_or(ended_ms);
        self.env.progress(Progress::Epoch {
            epoch,
            started_ms,
            ended_ms,
            rows,
        });
    }

    fn unfinished(&self, failure: &KrishivError) {
        self.env.warn(&format!(
            "The open commit group was not committed before the query ended: {failure}"
        ));
    }
}
