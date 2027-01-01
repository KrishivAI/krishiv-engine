// SPDX-License-Identifier: Apache-2.0
//! The continuous side of a run (S4 §4): a real-time trigger or `krishiv.mode=continuous` over the
//! same recovery, tasks and end record as the other triggers, with [`ContinuousLoop`] in place of
//! the epoch-batched loop.
//!
//! An epoch of a real-time trigger is a checkpoint; `krishiv.mode=continuous` also has epochs
//! without one. Every checkpoint epoch reports its progress when it is over, with the epochs since
//! the checkpoint before it counted in (S4 §7); the run is never idle. An epoch without rows tells
//! the environment that the run has caught up ([`DriverEnv::caught_up`]).

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::stream::EpochId;

use super::{QueryRun, unsupported};
use crate::coordinator::cadence::{self, Cadence};
use crate::coordinator::continuous::{ContinuousLoop, EpochHooks};
use crate::coordinator::drive::{DriveEnd, DriverEnv, Progress};
use crate::coordinator::retention::Retention;
use crate::coordinator::run::{EpochOutcome, EpochRows, LoopConfig, Resume};
use crate::coordinator::watermark::WatermarkTracker;
use crate::local::LocalIo;
use crate::manifest::Manifest;
use crate::trigger::{ContinuousParity, Profile};

/// Refuses what a continuous run does not do yet, before anything is written.
pub(super) fn check_run(run: &QueryRun, profile: Profile) -> Result<(), KrishivError> {
    let Profile::Continuous { spark, .. } = profile else {
        return Ok(());
    };
    if spark == ContinuousParity::LegacyContinuous {
        return Err(unsupported("a continuous trigger"));
    }
    let name = match spark {
        ContinuousParity::Krishiv => "`krishiv.mode=continuous`",
        ContinuousParity::RealTime | ContinuousParity::LegacyContinuous => "a real-time trigger",
    };
    if !run.lowered.delays_ms().is_empty() && run.lowered.source_watermark().is_none() {
        return Err(unsupported(&format!(
            "{name} with more than one event-time watermark or with one that is not directly on a \
             column of the source"
        )));
    }
    if !run.sink.delivery().allowed_in_continuous() {
        return Err(unsupported(&format!(
            "{name} with foreachBatch, which needs whole batches (`krishiv.mode=epoch-batched`)"
        )));
    }
    run.lowered.source().check_continuous()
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
        open: Mutex::default(),
        ticks: Mutex::default(),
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
    /// The epochs whose progress is not reported.
    open: Mutex<BTreeMap<EpochId, OpenEpoch>>,
    ticks: Mutex<Ticks>,
}

/// The driver's ticks, one per epoch the loop began.
#[derive(Default)]
struct Ticks {
    count: u64,
    /// The tick of each epoch that is not over, and of the newest one that ended without rows.
    of: BTreeMap<EpochId, u64>,
}

/// An epoch that is running, or that ended without a checkpoint and waits for the next one.
struct OpenEpoch {
    started_ms: i64,
    /// Its rows, once it ended without a checkpoint.
    rows: Option<EpochRows>,
}

impl Hooks<'_> {
    fn open(&self) -> MutexGuard<'_, BTreeMap<EpochId, OpenEpoch>> {
        self.open.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn ticks(&self) -> MutexGuard<'_, Ticks> {
        self.ticks.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl EpochHooks for Hooks<'_> {
    fn before_epoch(&self) -> BoxFuture<'_, Result<(), KrishivError>> {
        self.env.before_epoch()
    }

    fn begun(&self, epoch: EpochId) {
        self.env.tick();
        let now = self.env.now_ms();
        let _new = self.open().insert(
            epoch,
            OpenEpoch {
                started_ms: now,
                rows: None,
            },
        );
        let mut ticks = self.ticks();
        ticks.count += 1;
        let tick = ticks.count;
        let _new = ticks.of.insert(epoch, tick);
    }

    fn ended(&self, epoch: EpochId, mut rows: EpochRows, checkpoint: bool) {
        let ended_ms = self.env.now_ms();
        {
            let mut ticks = self.ticks();
            if rows.rows_in > 0 {
                let _old = ticks.of.remove(&epoch);
            } else {
                ticks.of.retain(|e, _| *e >= epoch);
            }
        }
        let mut started_ms = ended_ms;
        {
            let mut open = self.open();
            if !checkpoint {
                if let Some(ended) = open.get_mut(&epoch) {
                    ended.rows = Some(rows);
                }
                return;
            }
            if let Some(ended) = open.remove(&epoch) {
                started_ms = ended.started_ms;
            }
            // Only the epochs before it: a later one can end before this one's commit. An earlier
            // checkpoint whose commit is still out has no rows here and reports itself.
            open.retain(|id, before| {
                let Some(more) = before.rows.filter(|_| *id < epoch) else {
                    return true;
                };
                rows.rows_in += more.rows_in;
                rows.rows_out += more.rows_out;
                started_ms = started_ms.min(before.started_ms);
                false
            });
        }
        self.env.progress(Progress::Epoch {
            epoch,
            started_ms,
            ended_ms,
            rows,
        });
    }

    fn caught_up(&self, epoch: EpochId) {
        let later = {
            let ticks = self.ticks();
            (ticks.of.get(&epoch)).map(|tick| ticks.count.saturating_sub(*tick))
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
