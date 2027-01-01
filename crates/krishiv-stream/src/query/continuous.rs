// SPDX-License-Identifier: Apache-2.0
//! The continuous side of a run (S4 §4): a real-time trigger over the same recovery, tasks and end
//! record as the other triggers, with [`ContinuousLoop`] in place of the epoch-batched loop.
//!
//! An epoch of a real-time trigger is a checkpoint. Every epoch reports its progress when it is
//! over (S4 §7); the run is never idle. An epoch without rows tells the environment that the run
//! has caught up ([`DriverEnv::caught_up`]).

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
use crate::recovery::ReplayFiles;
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
    if !run.lowered.stateful().is_empty() {
        return Err(unsupported("a real-time trigger with a stateful operator"));
    }
    if !run.lowered.delays_ms().is_empty() {
        return Err(unsupported(
            "a real-time trigger with an event-time watermark",
        ));
    }
    if !run.sink.delivery().allowed_in_continuous() {
        return Err(unsupported("a real-time trigger with foreachBatch"));
    }
    run.lowered.source().check_continuous()
}

/// Refuses a restart that changes between a real-time trigger and another one: the epochs of one
/// have cut files where the epochs of the other have end offsets in their records. `files` holds
/// every record above the restored checkpoint, also those the replay skips.
pub(super) fn check_profile(
    stored: &Stored,
    files: &ReplayFiles,
    profile: Profile,
) -> Result<(), KrishivError> {
    let now = profile.kind() == ProfileKind::Continuous;
    let above = files.records.values().filter_map(|r| r.as_ref().ok());
    let changed = (stored.records.iter().map(|(record, _)| record))
        .chain(above.map(|stored| &stored.record))
        .any(|record| (record.profile == ProfileKind::Continuous) != now);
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
    } = epochs;
    let hooks = Hooks {
        env,
        begun: Mutex::default(),
    };
    let mut run = ContinuousLoop::new(
        io,
        io,
        config,
        &cadence,
        WatermarkTracker::continuous([]),
        EpochId::FIRST,
    )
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
    begun: Mutex<Begun>,
}

/// The epochs the loop began.
#[derive(Default)]
struct Begun {
    /// When each epoch that is not over started.
    at_ms: BTreeMap<EpochId, i64>,
    /// The ticks so far: one per epoch.
    ticks: u64,
    /// The tick of each epoch that is not over, and of the newest one that ended without rows.
    tick: BTreeMap<EpochId, u64>,
}

impl Hooks<'_> {
    fn epochs(&self) -> MutexGuard<'_, Begun> {
        self.begun.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl EpochHooks for Hooks<'_> {
    fn before_epoch(&self) -> BoxFuture<'_, Result<(), KrishivError>> {
        self.env.before_epoch()
    }

    fn begun(&self, epoch: EpochId) {
        self.env.tick();
        let now = self.env.now_ms();
        let mut begun = self.epochs();
        begun.ticks += 1;
        let tick = begun.ticks;
        let _new = begun.at_ms.insert(epoch, now);
        let _new = begun.tick.insert(epoch, tick);
    }

    fn ended(&self, epoch: EpochId, rows: EpochRows) {
        let ended_ms = self.env.now_ms();
        let started_ms = {
            let mut begun = self.epochs();
            if rows.rows_in > 0 {
                let _old = begun.tick.remove(&epoch);
            } else {
                begun.tick.retain(|e, _| *e >= epoch);
            }
            begun.at_ms.remove(&epoch).unwrap_or(ended_ms)
        };
        self.env.progress(Progress::Epoch {
            epoch,
            started_ms,
            ended_ms,
            rows,
        });
    }

    fn caught_up(&self, epoch: EpochId) {
        let later = {
            let begun = self.epochs();
            (begun.tick.get(&epoch)).map(|tick| begun.ticks.saturating_sub(*tick))
        };
        if let Some(later) = later {
            self.env.caught_up(later);
        }
    }

    fn unfinished(&self, failure: &KrishivError) {
        self.env.warn(&format!(
            "The open commit group was not committed before the query ended: {failure}"
        ));
    }
}
