// SPDX-License-Identifier: Apache-2.0
//! S4 §10 T1-T7: the epoch-batched and triggered drivers on a fake clock and a scripted loop.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use futures::future::{BoxFuture, FutureExt};

/// Runs `f` to its end on a current-thread runtime (the driver's futures are local).
fn block_on<F: std::future::Future>(f: F) -> F::Output {
    match tokio::runtime::Builder::new_current_thread().build() {
        Ok(rt) => rt.block_on(f),
        Err(e) => panic!("runtime: {e}"),
    }
}

use super::*;

/// A clock that jumps to whatever a sleep waits for.
#[derive(Default)]
struct Env {
    now: Arc<AtomicI64>,
    progress: Mutex<Vec<Progress>>,
    warns: Mutex<Vec<String>>,
    infos: Mutex<Vec<String>>,
    /// Every state size, with how many progress facts came before it.
    sizes: Mutex<Vec<(u64, usize)>>,
    /// The first epoch, counted from 1, that is refused.
    refuse_from: Option<u32>,
    asked: AtomicU32,
    /// Milliseconds the clock moves on after each reading.
    creep_ms: i64,
}

impl DriverEnv for Env {
    fn before_epoch(&self) -> BoxFuture<'_, Result<(), KrishivError>> {
        let asked = self.asked.fetch_add(1, Ordering::SeqCst) + 1;
        let refused = self.refuse_from.is_some_and(|first| asked >= first);
        std::future::ready(if refused {
            Err(krishiv_common::error::InternalError {
                message: "refused between epochs".to_owned(),
            }
            .into())
        } else {
            Ok(())
        })
        .boxed()
    }

    fn now_ms(&self) -> i64 {
        self.now.fetch_add(self.creep_ms, Ordering::SeqCst)
    }

    fn sleep_until(&self, at_ms: i64) -> BoxFuture<'_, ()> {
        self.now.fetch_max(at_ms, Ordering::SeqCst);
        std::future::ready(()).boxed()
    }

    fn operators(&self) -> Vec<OperatorNoData> {
        Vec::new()
    }

    fn progress(&self, progress: Progress) {
        if let Ok(mut p) = self.progress.lock() {
            p.push(progress);
        }
    }

    fn state_size(&self, bytes: u64) {
        let before = self.progress().len();
        if let Ok(mut s) = self.sizes.lock() {
            s.push((bytes, before));
        }
    }

    fn warn(&self, message: &str) {
        if let Ok(mut w) = self.warns.lock() {
            w.push(message.to_owned());
        }
    }

    fn info(&self, message: &str) {
        if let Ok(mut i) = self.infos.lock() {
            i.push(message.to_owned());
        }
    }
}

impl Env {
    fn at(now_ms: i64) -> Self {
        let env = Self::default();
        env.now.store(now_ms, Ordering::SeqCst);
        env
    }

    fn warns(&self) -> Vec<String> {
        self.warns.lock().map(|w| w.clone()).unwrap_or_default()
    }

    fn infos(&self) -> Vec<String> {
        self.infos.lock().map(|w| w.clone()).unwrap_or_default()
    }

    fn progress(&self) -> Vec<Progress> {
        self.progress.lock().map(|p| p.clone()).unwrap_or_default()
    }
}

/// One scripted step: the outcome and how long the epoch takes on the clock.
#[derive(Clone, Copy)]
enum Step {
    Ran(i64),
    NoData,
    Cancelled,
}

/// A loop that plays `script`, then `Cancelled`; it records each epoch's start and the bound set.
struct Script {
    clock: Arc<AtomicI64>,
    script: Vec<Step>,
    at: usize,
    next: u64,
    replay: bool,
    starts_ms: Vec<i64>,
    bounds: Vec<CutBound>,
    wrapped_asked: Vec<BTreeSet<SourceId>>,
    /// How many times the run closed its lake-commit group.
    closes: u32,
    /// A `Stop` is read during the step with this index.
    stop_at: Option<usize>,
    stops: u32,
    /// A `Stop` ends the wait with this index before what it waits for is done.
    cut_wait: Option<usize>,
    waits: usize,
    /// The run is recovering from a fall-back until this many steps have run.
    recovering_for: usize,
    /// The state sizes the loop hands out, one per epoch that ran.
    sizes: VecDeque<StateSize>,
}

impl Script {
    fn new(env: &Env, script: Vec<Step>) -> Self {
        Self {
            clock: Arc::clone(&env.now),
            script,
            at: 0,
            next: 0,
            replay: false,
            starts_ms: Vec::new(),
            bounds: Vec::new(),
            wrapped_asked: Vec::new(),
            closes: 0,
            stop_at: None,
            stops: 0,
            cut_wait: None,
            waits: 0,
            recovering_for: 0,
            sizes: VecDeque::new(),
        }
    }
}

impl EpochRunner for Script {
    fn run_epoch<'a>(
        &'a mut self,
        batch_timestamp_us: i64,
        _operators: &'a [OperatorNoData],
    ) -> LocalBoxFuture<'a, Result<EpochOutcome, KrishivError>> {
        let step = self.script.get(self.at).copied().unwrap_or(Step::Cancelled);
        self.at += 1;
        self.replay = false;
        let outcome = match step {
            Step::Ran(took_ms) => {
                self.starts_ms.push(batch_timestamp_us / 1000);
                self.clock.fetch_add(took_ms, Ordering::SeqCst);
                let epoch = EpochId(self.next);
                self.next += 1;
                EpochOutcome::Ran(epoch)
            }
            Step::NoData => EpochOutcome::NoData,
            Step::Cancelled => EpochOutcome::Cancelled,
        };
        std::future::ready(Ok(outcome)).boxed_local()
    }

    fn has_replay(&self) -> bool {
        self.replay
    }

    fn is_recovering(&self) -> bool {
        self.at < self.recovering_for
    }

    fn set_bound(&mut self, bound: CutBound) {
        self.bounds.push(bound);
    }

    fn available_now_targets<'a>(
        &'a mut self,
        wrapped: &'a BTreeSet<SourceId>,
        _at_us: i64,
    ) -> LocalBoxFuture<'a, Result<Option<Offsets>, KrishivError>> {
        self.wrapped_asked.push(wrapped.clone());
        std::future::ready(Ok(Some(Offsets::new()))).boxed_local()
    }

    fn last_rows(&self) -> EpochRows {
        EpochRows {
            rows_in: 2,
            rows_out: 1,
        }
    }

    fn take_state_size(&mut self) -> Option<StateSize> {
        self.sizes.pop_front()
    }

    fn next_epoch(&self) -> EpochId {
        EpochId(self.next)
    }

    fn idle<'a>(
        &'a mut self,
        sleep: BoxFuture<'a, ()>,
    ) -> LocalBoxFuture<'a, Result<Option<()>, KrishivError>> {
        let cut = self.cut_wait == Some(self.waits);
        self.waits += 1;
        Box::pin(async move {
            if !cut {
                sleep.await;
            }
            Ok(Some(()))
        })
    }

    fn close_group(&mut self) -> LocalBoxFuture<'_, Result<Option<()>, KrishivError>> {
        self.closes += 1;
        std::future::ready(Ok(Some(()))).boxed_local()
    }

    fn stop_requested(&self) -> bool {
        self.stop_at.is_some_and(|at| self.at > at)
    }

    fn stop(&mut self) -> LocalBoxFuture<'_, Result<EpochOutcome, KrishivError>> {
        self.stops += 1;
        std::future::ready(Ok(EpochOutcome::Stopped)).boxed_local()
    }
}

fn run(
    profile: Profile,
    conf: DriverConf,
    sources: &[SourceFacts],
    script: &mut Script,
    env: &Env,
) -> Option<DriveEnd> {
    block_on(drive(profile, conf, sources, script, env)).ok()
}

fn every(ms: u64) -> Profile {
    Profile::EpochBatched {
        interval: Duration::from_millis(ms),
    }
}

fn source(id: u32, supports: bool, limit: Option<&str>) -> SourceFacts {
    SourceFacts {
        id: SourceId(id),
        name: format!("source{id}"),
        supports_available_now: supports,
        read_limit: limit.map(str::to_owned),
    }
}

#[test]
fn next_batch_time_is_the_next_grid_point_after_the_start() {
    assert_eq!(next_batch_time(3_000, 10_000), 10_000);
    assert_eq!(next_batch_time(10_000, 10_000), 20_000);
    assert_eq!(next_batch_time(28_000, 10_000), 30_000);
    assert_eq!(next_batch_time(1_234, 0), 1_234);
}

/// T1: x = 10 s, the first epoch starts at 12:00:03 -> the next at 12:00:10, then 12:00:20 (a grid,
/// not start + x).
#[test]
fn t1_epochs_start_on_the_wall_clock_grid() {
    let env = Env::at(3_000);
    let mut script = Script::new(&env, vec![Step::Ran(1_000), Step::Ran(500), Step::Ran(0)]);
    let end = run(every(10_000), DriverConf::default(), &[], &mut script, &env);
    assert_eq!(end, Some(DriveEnd::Cancelled));
    assert_eq!(script.starts_ms, [3_000, 10_000, 20_000]);
    assert!(env.warns().is_empty());
}

/// The size of the state comes before the progress of its epoch; a tick without data asks for none.
#[test]
fn the_state_size_is_told_before_the_progress_of_its_epoch() {
    let env = Env::at(0);
    let mut script = Script::new(
        &env,
        vec![Step::Ran(0), Step::NoData, Step::Ran(0), Step::Ran(0)],
    );
    let size = |bytes, warning: Option<&str>| StateSize {
        bytes,
        warning: warning.map(str::to_owned),
    };
    script.sizes = VecDeque::from([size(10, None), size(90, Some("large state"))]);
    run(every(0), DriverConf::default(), &[], &mut script, &env);
    let sizes = env.sizes.lock().map(|s| s.clone()).unwrap_or_default();
    let ran = |n: usize| {
        let epochs = env.progress().into_iter().take(n);
        epochs
            .filter(|p| matches!(p, Progress::Epoch { .. }))
            .count()
    };
    let told: Vec<_> = sizes
        .iter()
        .map(|(bytes, before)| (*bytes, ran(*before)))
        .collect();
    assert_eq!(
        told,
        [(10, 0), (90, 1)],
        "the third epoch has no known size"
    );
    assert_eq!(env.warns(), ["large state"]);
}

/// A clock that crosses a grid point while the epoch starts gives no grid interval two epochs: the
/// epoch's start and its place on the grid are one reading.
#[test]
fn a_grid_point_crossed_as_an_epoch_starts_gets_one_epoch() {
    let mut env = Env::at(9_999);
    env.creep_ms = 1;
    let mut script = Script::new(&env, vec![Step::Ran(0); 3]);
    run(every(10_000), DriverConf::default(), &[], &mut script, &env);
    let slots: Vec<i64> = script.starts_ms.iter().map(|ms| ms / 10_000).collect();
    assert_eq!(slots, [0, 1, 2], "{:?}", script.starts_ms);
}

/// T2 (GOLD-S `11.warn`): a 25 s epoch with x = 10 s starts the next at once, warns once with
/// Spark's text, and replays no missed grid point.
#[test]
fn t2_an_overrun_starts_the_next_epoch_at_once_and_warns_once() {
    let env = Env::at(3_000);
    let mut script = Script::new(&env, vec![Step::Ran(25_000), Step::Ran(100), Step::Ran(0)]);
    run(every(10_000), DriverConf::default(), &[], &mut script, &env);
    assert_eq!(script.starts_ms, [3_000, 28_000, 30_000]);
    assert_eq!(
        env.warns(),
        [
            "Current batch is falling behind. The trigger interval is 10000 milliseconds, but spent \
          25000 milliseconds"
        ]
    );
}

/// T3: x = 0, ticks that cut nothing sleep `pollingDelay`; idle progress comes at most every
/// `noDataProgressEventInterval` after the last epoch, with the pending batch id (GOLD-S `7.idle_progress_processingTime`:
/// batch 0 with data, then an idle progress naming batch 1).
#[test]
fn t3_idle_ticks_sleep_the_polling_delay_and_report_progress_every_interval() {
    let env = Env::at(0);
    let mut steps = vec![Step::Ran(0)];
    // 2,050 idle ticks of 10 ms: 20.5 s.
    steps.extend(std::iter::repeat_n(Step::NoData, 2_050));
    let mut script = Script::new(&env, steps);
    run(every(0), DriverConf::default(), &[], &mut script, &env);
    assert_eq!(env.now_ms(), 20_500);
    let idle: Vec<(EpochId, i64)> = env
        .progress()
        .into_iter()
        .filter_map(|p| match p {
            Progress::Idle { pending, at_ms } => Some((pending, at_ms)),
            Progress::Epoch { .. } => None,
        })
        .collect();
    assert_eq!(idle, [(EpochId(1), 10_000), (EpochId(1), 20_000)]);
    let rows: Vec<EpochRows> = env
        .progress()
        .into_iter()
        .filter_map(|p| match p {
            Progress::Epoch { rows, .. } => Some(rows),
            Progress::Idle { .. } => None,
        })
        .collect();
    assert_eq!(
        rows,
        [EpochRows {
            rows_in: 2,
            rows_out: 1,
        }]
    );
}

/// T4 (S4 §3.1, GOLD-S `4.once_file_maxFiles1`: one batch of all 9 rows): `Once` sets the bound
/// to everything, warns for each source whose limit is not `All`, runs one epoch, ends.
#[test]
fn t4_once_ignores_read_limits_runs_one_epoch_and_terminates() {
    let env = Env::at(0);
    let mut script = Script::new(&env, vec![Step::Ran(5), Step::Ran(5)]);
    let sources = [source(0, true, Some("MaxFiles: 1")), source(1, true, None)];
    let end = run(
        Profile::Triggered(TriggeredKind::Once),
        DriverConf::default(),
        &sources,
        &mut script,
        &env,
    );
    assert_eq!(end, Some(DriveEnd::Terminated));
    assert_eq!(script.starts_ms.len(), 1);
    assert_eq!(script.bounds, [CutBound::All]);
    assert_eq!(
        env.warns(),
        ["The read limit MaxFiles: 1 for source0 is ignored when Trigger.Once is used."]
    );
}

/// T4 (GOLD-S `5.once_after_uncommitted_batch1`: the Once run re-ran batch 1 only): a restart's
/// stored record is run alone, as recorded, with no new bound; Spark still logs the read-limit
/// WARN (MBE 357-369, at the executor's setup), and the run's end closes the commit group.
#[test]
fn t4_once_after_an_undurable_record_runs_only_that_record() {
    let env = Env::at(0);
    let mut script = Script::new(&env, vec![Step::Ran(5), Step::Ran(5)]);
    script.replay = true;
    let end = run(
        Profile::Triggered(TriggeredKind::Once),
        DriverConf::default(),
        &[source(0, true, Some("MaxFiles: 1"))],
        &mut script,
        &env,
    );
    assert_eq!(end, Some(DriveEnd::Terminated));
    assert_eq!(script.starts_ms.len(), 1);
    assert!(script.bounds.is_empty());
    assert_eq!(
        env.warns(),
        vec![
            "The read limit MaxFiles: 1 for source0 is ignored when Trigger.Once is used."
                .to_owned()
        ]
    );
    assert_eq!(script.closes, 1);
}

/// After a fall-back a `Once` run does not end on a replayed record: it goes on until the epoch
/// that takes the first checkpoint past the skipped ones has run, with all data in its cut.
#[test]
fn t4_once_after_a_fall_back_runs_until_it_has_recovered() {
    let env = Env::at(0);
    let mut script = Script::new(&env, vec![Step::Ran(5), Step::Ran(5), Step::Ran(5)]);
    script.replay = true;
    script.recovering_for = 2;
    let end = run(
        Profile::Triggered(TriggeredKind::Once),
        DriverConf::default(),
        &[source(0, true, Some("MaxFiles: 1"))],
        &mut script,
        &env,
    );
    assert_eq!(end, Some(DriveEnd::Terminated));
    assert_eq!(script.starts_ms.len(), 2);
    assert_eq!(script.bounds, vec![CutBound::All]);
    assert_eq!(script.closes, 1);
}

/// T5 (GOLD-S `4.availableNow_file_maxFiles1`: batches 0-2, then the query ends): epochs until a
/// cut is empty, then Spark's line and `TERMINATED`.
#[test]
fn t5_available_now_runs_epochs_until_an_empty_cut() {
    let env = Env::at(0);
    let mut script = Script::new(
        &env,
        vec![
            Step::Ran(5),
            Step::Ran(5),
            Step::Ran(5),
            Step::NoData,
            Step::Ran(5),
        ],
    );
    let end = run(
        Profile::Triggered(TriggeredKind::AvailableNow),
        DriverConf::default(),
        &[source(0, true, Some("MaxFiles: 1"))],
        &mut script,
        &env,
    );
    assert_eq!(end, Some(DriveEnd::Terminated));
    assert_eq!(script.starts_ms.len(), 3);
    assert_eq!(script.wrapped_asked, [BTreeSet::new()]);
    assert_eq!(
        script.bounds,
        [CutBound::UpTo {
            targets: Offsets::new(),
            wrapped: BTreeSet::new()
        }]
    );
    assert!(env.warns().is_empty());
    assert_eq!(
        env.infos(),
        [
            "Finished processing all available data for the trigger, terminating this \
          Trigger.AvailableNow query"
        ]
    );
}

/// T7 (GOLD-S `4.availableNow_rate_wrapper_off`: one batch): a source without support makes the
/// run `Once`, with Spark's WARN per such source.
#[test]
fn t7_an_unsupported_source_degrades_available_now_to_once() {
    let env = Env::at(0);
    let mut script = Script::new(&env, vec![Step::Ran(5), Step::Ran(5)]);
    let sources = [source(0, true, None), source(1, false, None)];
    let end = run(
        Profile::Triggered(TriggeredKind::AvailableNow),
        DriverConf::default(),
        &sources,
        &mut script,
        &env,
    );
    assert_eq!(end, Some(DriveEnd::Terminated));
    assert_eq!(script.starts_ms.len(), 1);
    assert_eq!(script.bounds, [CutBound::All]);
    assert!(script.wrapped_asked.is_empty());
    assert_eq!(
        env.warns(),
        [
            "source [source1] does not support Trigger.AvailableNow. Falling back to single batch \
          execution. Note that this may not guarantee processing new data if there is an \
          uncommitted batch."
        ]
    );
}

/// T7 with `triggerAvailableNowWrapper.enabled`: the unsupported source is wrapped (cut to its
/// targets in one step, its limit ignored with Spark's WARN), the others still split.
#[test]
fn t7_with_the_wrapper_the_unsupported_source_is_wrapped() {
    let env = Env::at(0);
    let mut script = Script::new(&env, vec![Step::Ran(5), Step::Ran(5), Step::NoData]);
    let sources = [
        source(0, true, Some("MaxFiles: 1")),
        source(1, false, Some("MaxRows: 5")),
    ];
    let conf = DriverConf {
        available_now_wrapper: true,
        ..DriverConf::default()
    };
    let end = run(
        Profile::Triggered(TriggeredKind::AvailableNow),
        conf,
        &sources,
        &mut script,
        &env,
    );
    assert_eq!(end, Some(DriveEnd::Terminated));
    assert_eq!(script.starts_ms.len(), 2);
    let wrapped = BTreeSet::from([SourceId(1)]);
    assert_eq!(script.wrapped_asked, std::slice::from_ref(&wrapped));
    assert_eq!(
        script.bounds,
        [CutBound::UpTo {
            targets: Offsets::new(),
            wrapped
        }]
    );
    assert_eq!(
        env.warns(),
        [
            "Activating the wrapper implementation of Trigger.AvailableNow for source [source1]. \
             Note that this might introduce possibility of deduplication, dataloss, correctness \
             issue. Enable the config with extreme care. We strongly recommend to contact the data \
             source developer to support Trigger.AvailableNow.",
            "The read limit MaxRows: 5 is ignored because source source1 does not support running \
          Trigger.AvailableNow queries."
        ]
    );
    assert_eq!(script.closes, 1);
}

#[test]
fn a_cancel_ends_every_profile() {
    for profile in [
        every(1_000),
        Profile::Triggered(TriggeredKind::Once),
        Profile::Triggered(TriggeredKind::AvailableNow),
    ] {
        let env = Env::at(0);
        let mut script = Script::new(&env, vec![Step::Cancelled]);
        let end = run(profile, DriverConf::default(), &[], &mut script, &env);
        assert_eq!(end, Some(DriveEnd::Cancelled), "{profile:?}");
    }
}

/// A `Stop` read during an epoch or a tick with no data: no later epoch runs, and the loop is
/// stopped once.
#[test]
fn a_stop_ends_the_run_after_the_step_that_read_it() {
    let available_now = Profile::Triggered(TriggeredKind::AvailableNow);
    for (profile, step) in [
        (every(0), Step::Ran(0)),
        (every(10_000), Step::NoData),
        (available_now, Step::Ran(0)),
    ] {
        let env = Env::at(0);
        let mut script = Script::new(&env, vec![Step::Ran(0), step, Step::Ran(0)]);
        script.stop_at = Some(1);
        let end = run(profile, DriverConf::default(), &[], &mut script, &env);
        assert_eq!(end, Some(DriveEnd::Stopped));
        assert_eq!((script.at, script.stops, script.closes), (2, 1, 0));
    }
}

/// A `Stop` read while the check before an epoch is still waiting ends the run: the epoch does not
/// run unchecked, and it is no internal error.
#[test]
fn a_stop_during_the_check_before_an_epoch_runs_no_epoch() {
    let available_now = Profile::Triggered(TriggeredKind::AvailableNow);
    let once = Profile::Triggered(TriggeredKind::Once);
    for (profile, cut_wait) in [(every(0), 1), (available_now, 1), (once, 0)] {
        let env = Env::at(0);
        let mut script = Script::new(&env, vec![Step::Ran(0); 3]);
        script.cut_wait = Some(cut_wait);
        let end = run(profile, DriverConf::default(), &[], &mut script, &env);
        assert_eq!(end, Some(DriveEnd::Stopped), "{profile:?}");
        assert_eq!((script.at, script.stops), (cut_wait, 1), "{profile:?}");
    }
}

/// `Trigger.Once` replays every recorded epoch after a fall-back; a `Stop` read during one of them
/// starts no further one.
#[test]
fn a_stop_ends_a_once_run_between_its_replayed_epochs() {
    let env = Env::at(0);
    let mut script = Script::new(&env, vec![Step::Ran(0); 3]);
    script.recovering_for = 3;
    script.stop_at = Some(0);
    let once = Profile::Triggered(TriggeredKind::Once);
    let end = run(once, DriverConf::default(), &[], &mut script, &env);
    assert_eq!(end, Some(DriveEnd::Stopped));
    assert_eq!((script.at, script.stops, script.closes), (1, 1, 0));
}

#[test]
fn a_refusal_between_epochs_ends_the_query_after_the_open_group_is_committed() {
    let env = Env {
        refuse_from: Some(2),
        ..Env::at(0)
    };
    let mut script = Script::new(&env, vec![Step::Ran(10), Step::Ran(10)]);
    let e = block_on(drive(
        every(1_000),
        DriverConf::default(),
        &[],
        &mut script,
        &env,
    ))
    .unwrap_err();
    assert!(e.message().contains("refused between epochs"), "{e}");
    assert_eq!(script.starts_ms.len(), 1);
    assert_eq!(script.closes, 1);
}

#[test]
fn the_continuous_profile_is_not_driven_here() {
    let env = Env::at(0);
    let mut script = Script::new(&env, Vec::new());
    let profile = Profile::of_trigger(
        crate::trigger::StreamTrigger::RealTime {
            batch_duration_ms: 5_000,
        },
        Duration::from_millis(100),
    );
    let end = block_on(drive(
        profile,
        DriverConf::default(),
        &[],
        &mut script,
        &env,
    ));
    assert!(end.is_err());
}

#[test]
fn the_driver_reads_sparks_keys_with_sparks_defaults() {
    assert_eq!(
        DriverConf::from_settings(&BTreeMap::new()).expect("defaults"),
        DriverConf::default()
    );
    let settings: BTreeMap<String, String> = [
        ("spark.sql.streaming.pollingDelay", "25ms"),
        ("spark.sql.streaming.noDataProgressEventInterval", "3s"),
        (
            "spark.sql.streaming.triggerAvailableNowWrapper.enabled",
            "TRUE",
        ),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect();
    assert_eq!(
        DriverConf::from_settings(&settings).expect("valid"),
        DriverConf {
            polling_delay: Duration::from_millis(25),
            no_data_progress_interval: Duration::from_secs(3),
            available_now_wrapper: true,
        }
    );
}

#[test]
fn the_driver_refuses_values_that_do_not_parse() {
    for (key, value) in [
        ("spark.sql.streaming.pollingDelay", "soon"),
        ("spark.sql.streaming.noDataProgressEventInterval", "-"),
        (
            "spark.sql.streaming.triggerAvailableNowWrapper.enabled",
            "yes",
        ),
    ] {
        let settings = BTreeMap::from([(key.to_owned(), value.to_owned())]);
        let Err(e) = DriverConf::from_settings(&settings) else {
            panic!("{key}={value} is refused");
        };
        assert!(e.to_string().contains(key), "{e}");
    }
}
