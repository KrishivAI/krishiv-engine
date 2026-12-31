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
//! A triggered run's end closes the open lake-commit group (S0 §2.5) before `Terminated`; sending
//! `End` to the tasks and the query's state are the caller's. Every wait of the driver (the
//! polling delay, the interval) runs through [`EpochRunner::idle`], so a `Cancel` or a task's
//! loss ends it at once.
//! The driver runs on a [`DriverEnv`] (clock, operators' R8 view, progress and logs), so the sim
//! and the tests drive it on a fake clock.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures::future::{BoxFuture, LocalBoxFuture};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_types::stream::{EpochId, SourceId};

pub use super::cut::OperatorNoData;
use super::io::Offsets;
use super::run::{CutBound, EpochBatchedLoop, EpochOutcome, EpochRows};
use super::state_size::StateSize;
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
        /// The rows it read and wrote.
        rows: EpochRows,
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

    /// The query's state takes about `bytes` of storage at the checkpoint of the epoch that just ran.
    /// Comes before that epoch's [`Self::progress`], and not at all when the size is not known.
    fn state_size(&self, _bytes: u64) {}

    /// An epoch-batched tick starts: what the sources hold from here on, this tick sees.
    fn tick(&self) {}

    /// The tick found no new data, called every time: [`Progress::Idle`] is throttled, and a
    /// caller that waits until all available data is processed must see the first one.
    /// `started_ms` is when the tick started. A throttled [`Progress::Idle`] of the same tick
    /// comes first.
    fn idle(&self, _started_ms: i64) {}

    /// Asked before each epoch; an error ends the query, once the epochs that already ran are
    /// committed. A cancel of the query does not wait for the answer.
    fn before_epoch(&self) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(std::future::ready(Ok(())))
    }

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
    /// [`spark_time`], the wrapper flag `true` or `false`, either case).
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` for a value that does not parse (the session's conf layer
    /// checks only empty values of these keys).
    pub fn from_settings(settings: &BTreeMap<String, String>) -> Result<Self, KrishivError> {
        let invalid = |key: &str, value: &str, reason: &str| -> KrishivError {
            KrishivInvalidConfigValue {
                value: format!("'{value}'"),
                key: format!("\"{key}\""),
                reason: reason.to_owned(),
            }
            .into()
        };
        let time = |key: &str| -> Result<Option<Duration>, KrishivError> {
            settings.get(key).map_or(Ok(None), |v| {
                spark_time(v)
                    .map(Some)
                    .ok_or_else(|| invalid(key, v, "it must be a time"))
            })
        };
        let mut conf = Self::default();
        if let Some(d) = time("spark.sql.streaming.pollingDelay")? {
            conf.polling_delay = d;
        }
        if let Some(d) = time("spark.sql.streaming.noDataProgressEventInterval")? {
            conf.no_data_progress_interval = d;
        }
        let key = "spark.sql.streaming.triggerAvailableNowWrapper.enabled";
        if let Some(v) = settings.get(key) {
            conf.available_now_wrapper = match v.trim().to_ascii_lowercase().as_str() {
                "true" => true,
                "false" => false,
                _ => return Err(invalid(key, v, "it must be a boolean")),
            };
        }
        Ok(conf)
    }
}

/// How a driver's run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DriveEnd {
    /// A triggered run finished its data: the query is `TERMINATED` (S4 §3).
    Terminated,
    /// The query was cancelled or stopped; the run has no commit group left to close.
    Cancelled,
    /// A `Stop` was read: the open lake-commit group is committed and no later epoch ran.
    Stopped,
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

    /// [`EpochBatchedLoop::is_recovering`].
    fn is_recovering(&self) -> bool {
        false
    }

    /// [`EpochBatchedLoop::set_bound`].
    fn set_bound(&mut self, bound: CutBound);

    /// [`EpochBatchedLoop::available_now_targets`].
    fn available_now_targets<'a>(
        &'a mut self,
        wrapped: &'a BTreeSet<SourceId>,
        at_us: i64,
    ) -> LocalBoxFuture<'a, Result<Option<Offsets>, KrishivError>>;

    /// The epoch the next cut takes (an idle progress's pending batch id).
    fn next_epoch(&self) -> EpochId;

    /// [`EpochBatchedLoop::last_rows`].
    fn last_rows(&self) -> EpochRows;

    /// [`EpochBatchedLoop::take_state_size`].
    fn take_state_size(&mut self) -> Option<StateSize> {
        None
    }

    /// [`EpochBatchedLoop::idle`].
    fn idle<'a>(
        &'a mut self,
        sleep: BoxFuture<'a, ()>,
    ) -> LocalBoxFuture<'a, Result<Option<()>, KrishivError>>;

    /// [`EpochBatchedLoop::close_group`].
    fn close_group(&mut self) -> LocalBoxFuture<'_, Result<Option<()>, KrishivError>>;

    /// [`EpochBatchedLoop::stop_requested`].
    fn stop_requested(&self) -> bool;

    /// [`EpochBatchedLoop::stop`].
    fn stop(&mut self) -> LocalBoxFuture<'_, Result<EpochOutcome, KrishivError>>;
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

    fn is_recovering(&self) -> bool {
        EpochBatchedLoop::is_recovering(self)
    }

    fn set_bound(&mut self, bound: CutBound) {
        EpochBatchedLoop::set_bound(self, bound);
    }

    fn available_now_targets<'a>(
        &'a mut self,
        wrapped: &'a BTreeSet<SourceId>,
        at_us: i64,
    ) -> LocalBoxFuture<'a, Result<Option<Offsets>, KrishivError>> {
        Box::pin(EpochBatchedLoop::available_now_targets(
            self, wrapped, at_us,
        ))
    }

    fn last_rows(&self) -> EpochRows {
        EpochBatchedLoop::last_rows(self)
    }

    fn take_state_size(&mut self) -> Option<StateSize> {
        EpochBatchedLoop::take_state_size(self)
    }

    fn next_epoch(&self) -> EpochId {
        EpochBatchedLoop::next_epoch(self)
    }

    fn idle<'a>(
        &'a mut self,
        sleep: BoxFuture<'a, ()>,
    ) -> LocalBoxFuture<'a, Result<Option<()>, KrishivError>> {
        Box::pin(EpochBatchedLoop::idle(self, sleep))
    }

    fn close_group(&mut self) -> LocalBoxFuture<'_, Result<Option<()>, KrishivError>> {
        Box::pin(EpochBatchedLoop::close_group(self))
    }

    fn stop_requested(&self) -> bool {
        EpochBatchedLoop::stop_requested(self)
    }

    fn stop(&mut self) -> LocalBoxFuture<'_, Result<EpochOutcome, KrishivError>> {
        Box::pin(EpochBatchedLoop::stop(self))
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
    let mut verdict = None;
    let asked = runner
        .idle(Box::pin(async {
            verdict = Some(env.before_epoch().await);
        }))
        .await?;
    if asked.is_none() {
        return Ok((EpochOutcome::Cancelled, env.now_ms()));
    }
    // A stop ends the wait before the check has answered: no epoch runs unchecked.
    let Some(verdict) = verdict else {
        return Ok((runner.stop().await?, env.now_ms()));
    };
    if let Err(refused) = verdict {
        // The epochs that ran were allowed, so their open commit group is closed first. A close
        // that fails or is cancelled leaves the group to the next start, as any other failure.
        return match runner.close_group().await {
            Ok(None) => Ok((EpochOutcome::Cancelled, env.now_ms())),
            Ok(Some(())) => Err(refused),
            Err(failed) => {
                env.warn(&format!(
                    "The open commit group was not committed before the query ended: {failed}"
                ));
                Err(refused)
            }
        };
    }
    let started_ms = env.now_ms();
    let operators = env.operators();
    let outcome = runner
        .run_epoch(started_ms.saturating_mul(1000), &operators)
        .await?;
    if let EpochOutcome::Ran(epoch) = outcome {
        if let Some(size) = runner.take_state_size() {
            if let Some(warning) = &size.warning {
                env.warn(warning);
            }
            env.state_size(size.bytes);
        }
        env.progress(Progress::Epoch {
            epoch,
            rows: runner.last_rows(),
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
        // Read during the last epoch or a wait, which it ended.
        if runner.stop_requested() {
            return stop(runner).await;
        }
        // One clock reading is both the epoch's start and its place on the grid: with two, a grid
        // point between them would give that point two epochs.
        env.tick();
        let (outcome, trigger_ms) = one_epoch(runner, env).await?;
        let next_ms = next_batch_time(trigger_ms, interval_ms);
        match outcome {
            EpochOutcome::Cancelled => return Ok(DriveEnd::Cancelled),
            EpochOutcome::Stopped => return Ok(DriveEnd::Stopped),
            EpochOutcome::Ran(_) => idle.executed(env.now_ms()),
            EpochOutcome::NoData => {
                let now = env.now_ms();
                if idle.idle(now) {
                    env.progress(Progress::Idle {
                        pending: runner.next_epoch(),
                        at_ms: trigger_ms,
                    });
                }
                env.idle(trigger_ms);
                // Spark sleeps `pollingDelay` after a tick that cut nothing; a `Cancel` or a
                // task's loss is seen during the sleep.
                let sleep = env.sleep_until(now.saturating_add(millis(conf.polling_delay)));
                if runner.idle(sleep).await?.is_none() {
                    return Ok(DriveEnd::Cancelled);
                }
            }
        }
        if interval_ms > 0 {
            let elapsed = env.now_ms().saturating_sub(trigger_ms);
            if elapsed > interval_ms {
                env.warn(&falling_behind(interval_ms, elapsed));
            }
            if runner.idle(env.sleep_until(next_ms)).await?.is_none() {
                return Ok(DriveEnd::Cancelled);
            }
        }
    }
}

async fn once(
    sources: &[SourceFacts],
    runner: &mut dyn EpochRunner,
    env: &dyn DriverEnv,
) -> Result<DriveEnd, KrishivError> {
    // Spark logs this at the executor's setup (MBE 357-369), replay or not.
    for source in sources {
        if let Some(limit) = &source.read_limit {
            env.warn(&format!(
                "The read limit {limit} for {} is ignored when Trigger.Once is used.",
                source.name
            ));
        }
    }
    // A restart's stored record runs alone, as recorded; no new cut (S4 §3.1, run item 5). After a
    // fall-back all of them run, then a new epoch if none of them could be a checkpoint.
    loop {
        if runner.stop_requested() {
            return stop(runner).await;
        }
        if !runner.has_replay() {
            runner.set_bound(CutBound::All);
        }
        let (outcome, _) = one_epoch(runner, env).await?;
        match outcome {
            EpochOutcome::Cancelled => return Ok(DriveEnd::Cancelled),
            EpochOutcome::Stopped => return Ok(DriveEnd::Stopped),
            EpochOutcome::Ran(_) if runner.has_replay() || runner.is_recovering() => {}
            EpochOutcome::Ran(_) | EpochOutcome::NoData => return terminate(runner).await,
        }
    }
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
        // The wrapper's constructor (`AvailableNowDataStreamWrapper.scala` 33-37).
        env.warn(&format!(
            "Activating the wrapper implementation of Trigger.AvailableNow for source [{}]. Note \
             that this might introduce possibility of deduplication, dataloss, correctness issue. \
             Enable the config with extreme care. We strongly recommend to contact the data \
             source developer to support Trigger.AvailableNow.",
            source.name
        ));
        if let Some(limit) = &source.read_limit {
            env.warn(&format!(
                "The read limit {limit} is ignored because source {} does not support running \
                 Trigger.AvailableNow queries.",
                source.name
            ));
        }
    }
    let at_us = env.now_ms().saturating_mul(1000);
    let Some(targets) = runner.available_now_targets(&wrapped, at_us).await? else {
        return Ok(DriveEnd::Cancelled);
    };
    runner.set_bound(CutBound::UpTo { targets, wrapped });
    loop {
        if runner.stop_requested() {
            return stop(runner).await;
        }
        let (outcome, _) = one_epoch(runner, env).await?;
        match outcome {
            EpochOutcome::Cancelled => return Ok(DriveEnd::Cancelled),
            EpochOutcome::Stopped => return Ok(DriveEnd::Stopped),
            EpochOutcome::Ran(_) => {}
            EpochOutcome::NoData => {
                env.info(
                    "Finished processing all available data for the trigger, terminating this \
                     Trigger.AvailableNow query",
                );
                return terminate(runner).await;
            }
        }
    }
}

/// A triggered run's end (S4 §3): its last checkpoint closes the lake-commit group (S0 §2.5),
/// so no sink transaction is left prepared; `End` to the tasks is the caller's.
async fn terminate(runner: &mut dyn EpochRunner) -> Result<DriveEnd, KrishivError> {
    Ok(match runner.close_group().await? {
        Some(()) => DriveEnd::Terminated,
        None => DriveEnd::Cancelled,
    })
}

/// A `Stop`'s end: the open lake-commit group is committed, and no later epoch runs.
async fn stop(runner: &mut dyn EpochRunner) -> Result<DriveEnd, KrishivError> {
    Ok(match runner.stop().await? {
        EpochOutcome::Cancelled => DriveEnd::Cancelled,
        _ => DriveEnd::Stopped,
    })
}

#[cfg(test)]
mod tests;
