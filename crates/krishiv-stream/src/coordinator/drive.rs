// SPDX-License-Identifier: Apache-2.0
//! The drivers of the epoch-batched and triggered profiles (S4 §2, §3): when the coordinator's
//! loop cuts the next epoch, and when the run ends.
//!
//! - Epoch-batched (`ProcessingTime(x)`, Spark's `ProcessingTimeExecutor`): the next epoch starts
//!   at the next multiple of `x` after the **start** of the current one ([`next_batch_time`]); an
//!   epoch longer than `x` starts the next at once, missed grid points are not replayed, and
//!   Spark's "falling behind" WARN is logged; a tick that cuts nothing sleeps
//!   `spark.sql.streaming.pollingDelay`; idle progress is throttled by
//!   `spark.sql.streaming.noDataProgressEventInterval` (S4 §7).
//! - `Once`: one epoch with everything available (read limits ignored, Spark's WARN per source
//!   whose limit is not `All`); a restart's stored record is run alone instead (S4 §3.1).
//! - `AvailableNow`: targets fixed at the run's start, epochs by the sources' read limits up to
//!   them, the end when a cut is empty and R8 asks for no epoch. A source without support makes
//!   the whole run `Once` unless `spark.sql.streaming.triggerAvailableNowWrapper.enabled`, which
//!   cuts that source to its targets in one step (S4 §3.2). As in Spark 4.2.0, an operator whose
//!   R8 view is `Always` (a processing-time timeout: `FlatMapGroupsWithStateExec.
//!   shouldRunAnotherBatch` is `true`) gets a no-data epoch at every cut, so such a run does not end
//!   by itself.
//!
//! The driver runs on a [`DriverEnv`] (clock, operators' R8 view, progress and logs), so the sim
//! and the tests drive it on a fake clock.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures::future::{BoxFuture, LocalBoxFuture};
use krishiv_common::error::KrishivError;
use krishiv_types::stream::{EpochId, SourceId};

use super::cut::OperatorNoData;
use super::io::Offsets;
use super::run::{CutBound, EpochBatchedLoop, EpochOutcome};
use crate::trigger::{Profile, TriggeredKind, spark_time};

/// Spark's `ProcessingTimeExecutor.nextBatchTime`: the next multiple of `interval_ms` after `now_ms`
/// (`now` itself when the interval is 0).
#[must_use]
pub fn next_batch_time(now_ms: i64, interval_ms: i64) -> i64 {
    if interval_ms <= 0 {
        return now_ms;
    }
    now_ms
        .div_euclid(interval_ms)
        .saturating_mul(interval_ms)
        .saturating_add(interval_ms)
}

/// Spark's WARN when an epoch outlasts its interval (`notifyBatchFallingBehind`).
#[must_use]
pub fn falling_behind(interval_ms: i64, elapsed_ms: i64) -> String {
    format!(
        "Current batch is falling behind. The trigger interval is {interval_ms} milliseconds, but \
         spent {elapsed_ms} milliseconds"
    )
}

/// What a driver tells the outside world each epoch (S4 §7: the facts S16 builds progress from).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Progress {
    /// An epoch ran.
    Epoch {
        /// The epoch (Spark's batch id).
        epoch: EpochId,
        /// When it started, milliseconds on the driver's clock.
        started_ms: i64,
        /// When it ended.
        ended_ms: i64,
    },
    /// A tick cut nothing; reported at most every `noDataProgressEventInterval`, with the batch
    /// id the next epoch will take (Spark's idle progress).
    Idle {
        /// The pending batch id: the last executed epoch + 1.
        pending: EpochId,
        /// When.
        at_ms: i64,
    },
}

/// What a driver runs on: the run's clock, the stateful operators' R8 view, and where progress
/// and Spark's log lines go.
pub trait DriverEnv: Send + Sync {
    /// Now, milliseconds since the epoch.
    fn now_ms(&self) -> i64;

    /// Resolves once `now_ms() >= at_ms`.
    fn sleep_until(&self, at_ms: i64) -> BoxFuture<'_, ()>;

    /// The stateful operators' view for R8's no-data rule, before each cut.
    fn operators(&self) -> Vec<OperatorNoData>;

    /// One progress fact (S4 §7).
    fn progress(&self, progress: Progress);

    /// One of Spark's WARN lines, with its text.
    fn warn(&self, message: &str);

    /// One of Spark's INFO lines, with its text.
    fn info(&self, message: &str);
}

/// A source as the triggered driver sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceFacts {
    /// The source.
    pub id: SourceId,
    /// Its name in Spark's messages (`toString` of the source).
    pub name: String,
    /// Spark's `SupportsTriggerAvailableNow`.
    pub supports_available_now: bool,
    /// Its default read limit when it is not "everything" (`maxFilesPerTrigger=2` and the like),
    /// as Spark prints it.
    pub read_limit: Option<String>,
}

/// The confs the driver reads (Spark keys, defaults as Spark's).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DriverConf {
    /// `spark.sql.streaming.pollingDelay` (10 ms).
    pub polling_delay: Duration,
    /// `spark.sql.streaming.noDataProgressEventInterval` (10 s).
    pub no_data_progress_interval: Duration,
    /// `spark.sql.streaming.triggerAvailableNowWrapper.enabled` (false).
    pub available_now_wrapper: bool,
}

impl Default for DriverConf {
    fn default() -> Self {
        Self {
            polling_delay: Duration::from_millis(10),
            no_data_progress_interval: Duration::from_secs(10),
            available_now_wrapper: false,
        }
    }
}

impl DriverConf {
    /// The confs from a run's settings, Spark's defaults for keys not set (times as
    /// [`spark_time`]).
    #[must_use]
    pub fn from_settings(settings: &BTreeMap<String, String>) -> Self {
        let mut conf = Self::default();
        let time = |key: &str| settings.get(key).and_then(|v| spark_time(v));
        if let Some(d) = time("spark.sql.streaming.pollingDelay") {
            conf.polling_delay = d;
        }
        if let Some(d) = time("spark.sql.streaming.noDataProgressEventInterval") {
            conf.no_data_progress_interval = d;
        }
        if let Some(v) = settings.get("spark.sql.streaming.triggerAvailableNowWrapper.enabled") {
            conf.available_now_wrapper = v.trim().eq_ignore_ascii_case("true");
        }
        conf
    }
}

/// How a driver's run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DriveEnd {
    /// A triggered run finished its data: the query is `TERMINATED` (S4 §3).
    Terminated,
    /// The query was cancelled.
    Cancelled,
}

/// The loop a driver drives; [`EpochBatchedLoop`] is the real one, tests use a fake. Its futures
/// are local: the loop's own are not `Send` (its write lane holds unsynchronized futures).
pub trait EpochRunner {
    /// [`EpochBatchedLoop::run_epoch`].
    fn run_epoch<'a>(
        &'a mut self,
        batch_timestamp_us: i64,
        operators: &'a [OperatorNoData],
    ) -> LocalBoxFuture<'a, Result<EpochOutcome, KrishivError>>;

    /// [`EpochBatchedLoop::has_replay`].
    fn has_replay(&self) -> bool;

    /// [`EpochBatchedLoop::set_bound`].
    fn set_bound(&mut self, bound: CutBound);

    /// [`EpochBatchedLoop::available_now_targets`].
    fn available_now_targets<'a>(
        &'a mut self,
        wrapped: &'a BTreeSet<SourceId>,
    ) -> LocalBoxFuture<'a, Result<Offsets, KrishivError>>;

    /// The epoch the next cut takes (an idle progress's pending batch id).
    fn next_epoch(&self) -> EpochId;
}

impl EpochRunner for EpochBatchedLoop<'_> {
    fn run_epoch<'a>(
        &'a mut self,
        batch_timestamp_us: i64,
        operators: &'a [OperatorNoData],
    ) -> LocalBoxFuture<'a, Result<EpochOutcome, KrishivError>> {
        Box::pin(EpochBatchedLoop::run_epoch(
            self,
            batch_timestamp_us,
            operators,
        ))
    }

    fn has_replay(&self) -> bool {
        EpochBatchedLoop::has_replay(self)
    }

    fn set_bound(&mut self, bound: CutBound) {
        EpochBatchedLoop::set_bound(self, bound);
    }

    fn available_now_targets<'a>(
        &'a mut self,
        wrapped: &'a BTreeSet<SourceId>,
    ) -> LocalBoxFuture<'a, Result<Offsets, KrishivError>> {
        Box::pin(EpochBatchedLoop::available_now_targets(self, wrapped))
    }

    fn next_epoch(&self) -> EpochId {
        EpochBatchedLoop::next_epoch(self)
    }
}

/// Spark's idle-progress throttle (S4 §7): an executed epoch resets it; an idle tick reports when
/// at least `interval` passed since the last report or epoch.
#[derive(Debug, Clone, Copy)]
struct IdleThrottle {
    interval_ms: i64,
    last_ms: Option<i64>,
}

impl IdleThrottle {
    fn executed(&mut self, at_ms: i64) {
        self.last_ms = Some(at_ms);
    }

    fn idle(&mut self, at_ms: i64) -> bool {
        let due = self
            .last_ms
            .is_none_or(|last| at_ms.saturating_sub(last) >= self.interval_ms);
        if due {
            self.last_ms = Some(at_ms);
        }
        due
    }
}

fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

/// Runs an epoch-batched or triggered profile on `runner` until the run ends; the continuous
/// profile has its own loop (S4 §4) and is refused here.
///
/// # Errors
/// The loop's error, or `INTERNAL_ERROR` for a continuous profile.
pub async fn drive(
    profile: Profile,
    conf: DriverConf,
    sources: &[SourceFacts],
    runner: &mut dyn EpochRunner,
    env: &dyn DriverEnv,
) -> Result<DriveEnd, KrishivError> {
    match profile {
        Profile::EpochBatched { interval } => epoch_batched(interval, conf, runner, env).await,
        Profile::Triggered(TriggeredKind::Once) => once(sources, runner, env).await,
        Profile::Triggered(TriggeredKind::AvailableNow) => {
            available_now(conf, sources, runner, env).await
        }
        Profile::Continuous { .. } => {
            Err(KrishivError::from(krishiv_common::error::InternalError {
                message: "the continuous profile has its own coordinator loop".to_owned(),
            }))
        }
    }
}

/// One epoch at `now`; the progress fact when it ran.
async fn one_epoch(
    runner: &mut dyn EpochRunner,
    env: &dyn DriverEnv,
) -> Result<(EpochOutcome, i64), KrishivError> {
    let started_ms = env.now_ms();
    let operators = env.operators();
    let outcome = runner
        .run_epoch(started_ms.saturating_mul(1000), &operators)
        .await?;
    if let EpochOutcome::Ran(epoch) = outcome {
        env.progress(Progress::Epoch {
            epoch,
            started_ms,
            ended_ms: env.now_ms(),
        });
    }
    Ok((outcome, started_ms))
}

async fn epoch_batched(
    interval: Duration,
    conf: DriverConf,
    runner: &mut dyn EpochRunner,
    env: &dyn DriverEnv,
) -> Result<DriveEnd, KrishivError> {
    let interval_ms = millis(interval);
    let mut idle = IdleThrottle {
        interval_ms: millis(conf.no_data_progress_interval),
        last_ms: None,
    };
    loop {
        let trigger_ms = env.now_ms();
        let next_ms = next_batch_time(trigger_ms, interval_ms);
        let (outcome, _) = one_epoch(runner, env).await?;
        match outcome {
            EpochOutcome::Cancelled => return Ok(DriveEnd::Cancelled),
            EpochOutcome::Ran(_) => idle.executed(env.now_ms()),
            EpochOutcome::NoData => {
                let now = env.now_ms();
                if idle.idle(now) {
                    env.progress(Progress::Idle {
                        pending: runner.next_epoch(),
                        at_ms: now,
                    });
                }
                // Spark sleeps `pollingDelay` after a tick that cut nothing.
                env.sleep_until(now.saturating_add(millis(conf.polling_delay)))
                    .await;
            }
        }
        if interval_ms > 0 {
            let elapsed = env.now_ms().saturating_sub(trigger_ms);
            if elapsed > interval_ms {
                env.warn(&falling_behind(interval_ms, elapsed));
            }
            env.sleep_until(next_ms).await;
        }
    }
}

async fn once(
    sources: &[SourceFacts],
    runner: &mut dyn EpochRunner,
    env: &dyn DriverEnv,
) -> Result<DriveEnd, KrishivError> {
    // A restart's stored record runs alone, as recorded; no new cut (S4 §3.1, run item 5).
    if !runner.has_replay() {
        for source in sources {
            if let Some(limit) = &source.read_limit {
                env.warn(&format!(
                    "The read limit {limit} for {} is ignored when Trigger.Once is used.",
                    source.name
                ));
            }
        }
        runner.set_bound(CutBound::All);
    }
    let (outcome, _) = one_epoch(runner, env).await?;
    Ok(match outcome {
        EpochOutcome::Cancelled => DriveEnd::Cancelled,
        EpochOutcome::Ran(_) | EpochOutcome::NoData => DriveEnd::Terminated,
    })
}

async fn available_now(
    conf: DriverConf,
    sources: &[SourceFacts],
    runner: &mut dyn EpochRunner,
    env: &dyn DriverEnv,
) -> Result<DriveEnd, KrishivError> {
    let unsupported: Vec<&SourceFacts> = sources
        .iter()
        .filter(|s| !s.supports_available_now)
        .collect();
    if !unsupported.is_empty() && !conf.available_now_wrapper {
        for source in &unsupported {
            env.warn(&format!(
                "source [{}] does not support Trigger.AvailableNow. Falling back to single batch \
                 execution. Note that this may not guarantee processing new data if there is an \
                 uncommitted batch.",
                source.name
            ));
        }
        return once(sources, runner, env).await;
    }
    let wrapped: BTreeSet<SourceId> = unsupported.iter().map(|s| s.id).collect();
    for source in &unsupported {
        if let Some(limit) = &source.read_limit {
            env.warn(&format!(
                "The read limit {limit} is ignored because source {} does not support running \
                 Trigger.AvailableNow queries.",
                source.name
            ));
        }
    }
    let targets = runner.available_now_targets(&wrapped).await?;
    runner.set_bound(CutBound::UpTo { targets, wrapped });
    loop {
        let (outcome, _) = one_epoch(runner, env).await?;
        match outcome {
            EpochOutcome::Cancelled => return Ok(DriveEnd::Cancelled),
            EpochOutcome::Ran(_) => {}
            EpochOutcome::NoData => {
                env.info(
                    "Finished processing all available data for the trigger, terminating this \
                     Trigger.AvailableNow query",
                );
                return Ok(DriveEnd::Terminated);
            }
        }
    }
}

#[cfg(test)]
mod tests;
