// SPDX-License-Identifier: Apache-2.0
//! Restarts under another profile than the run before them (S4 §5, T12): what the last run left is
//! replayed as it was recorded, and the state and the watermark go on.

use krishiv_types::stream::{WatermarkId, WatermarkView};

use super::continuous::{
    Reports, Seen, continuous, die_after_a_cut, keep, real_time, run_until, with_plan,
};
use super::stateful::{Process, newest_manifest, with_sum};
use super::watermark::{SECOND_US, timed};
use super::*;
use crate::local::tests::until;
use crate::lower::tests::watermark;
use crate::record::{cut_path, encode_record, record_path};

/// The record of the failed batch says where it ended; the continuous loop ends it there too.
#[tokio::test]
async fn a_continuous_run_replays_a_failed_batch() {
    for mode in ["real time", "krishiv.mode"] {
        let query = Query::new();
        let calls = Arc::new(Calls::default());
        calls.fail.store(true, Ordering::SeqCst);
        query.source.add(rows(&[1, 2])).unwrap();
        query.available_now(calls.sink()).await.unwrap_err();
        assert_eq!(query.end(0).await.last_manifest, None);

        query.source.add(rows(&[3])).unwrap();
        let seen = Seen::default();
        let run = match mode {
            "real time" => real_time(&query, keep(&seen)),
            _ => continuous(&query, keep(&seen), "50ms"),
        };
        let env = Reports::default();
        let done = || env.rows_read() == 3;
        run_until(run, &env, "all rows", done, LocalCancel::stop)
            .await
            .unwrap();
        let mut seen = seen.lock().unwrap().clone();
        seen.sort_unstable();
        assert_eq!(seen[..2], [(0, 1), (0, 2)], "{mode}");
        assert_eq!(seen.len(), 3, "{mode}: {seen:?}");
        assert!(seen[2].0 > 0 && seen[2].1 == 3, "{mode}: {seen:?}");
    }
}

/// The cut says where the epoch ended. Its record asks for no checkpoint under `krishiv.mode`, but
/// a run that ends after it has to keep and commit its rows.
#[tokio::test]
async fn a_bounded_run_replays_a_continuous_epoch_to_its_cut_and_commits_it() {
    for (mode, trigger) in [
        ("real time", StreamTrigger::AvailableNow),
        ("krishiv.mode", StreamTrigger::AvailableNow),
        ("krishiv.mode", StreamTrigger::Once),
    ] {
        let query = Query::new();
        let seen = Seen::default();
        query.source.add(rows(&[1])).unwrap();
        let run = match mode {
            "real time" => real_time(&query, keep(&seen)),
            _ => continuous(&query, keep(&seen), "200ms"),
        };
        let open = die_after_a_cut(&query, run, &seen).await;

        let once = matches!(trigger, StreamTrigger::Once);
        let run = query.run(keep(&seen), trigger);
        let end = run_query(run, &Checks, &Env::default(), |_| {}).await;
        assert_eq!(end.unwrap(), DriveEnd::Terminated, "{mode}");
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen[0], (open.0, 2), "{mode}: {seen:?}");
        if once {
            // The replay is the one epoch of the run.
            assert_eq!(seen.len(), 1, "{seen:?}");
        } else {
            assert_eq!(seen.len(), 2, "{mode}: {seen:?}");
            assert!(seen[1].0 > open.0 && seen[1].1 == 3, "{mode}: {seen:?}");
        }
        let durable = EpochId(query.end(1).await.last_manifest.unwrap());
        assert!(durable >= open, "{mode}");
        let (committed, _) = newest_marker(&query.root, Some(durable)).await.unwrap();
        assert_eq!(committed, Some(durable), "{mode}");
    }
}

/// The manifest of a batch has no watermark per split: a split starts at the query's, so an old row
/// does not take the watermark back.
#[tokio::test]
async fn a_continuous_run_goes_on_from_the_watermark_of_a_batch() {
    let query = timed();
    let value = 90 * SECOND_US;
    query.add_seconds(&[100, 40]);
    query.run_watermark(10_000).await;
    let before = query.views().await.len();
    assert!(newest_manifest(&query).await.split_watermarks.is_empty());

    query.add_seconds(&[50]);
    let env = Reports::default();
    let run = with_plan(&query, watermark(0, leaf(), 10_000));
    let done = || env.rows_read() == 1;
    run_until(run, &env, "the old row", done, LocalCancel::stop)
        .await
        .unwrap();
    assert_eq!(query.views().await[before].for_eviction_us, value);
    let manifest = newest_manifest(&query).await;
    assert_eq!(manifest.watermarks[&WatermarkId(0)], value);
    let splits: Vec<i64> = (manifest.split_watermarks.values())
        .map(|(split, _)| *split)
        .collect();
    assert_eq!(splits, [value]);
}

/// Fails at the first row while `fail` is set, before the row counts as given.
struct Failing {
    seen: Arc<Mutex<Vec<i64>>>,
    fail: bool,
}

impl ForeachWriter for Failing {
    fn open(&mut self, _partition: u32, _epoch: u64) -> Result<bool, String> {
        Ok(true)
    }

    fn process(&mut self, batch: &RecordBatch, row: usize) -> Result<(), String> {
        if self.fail {
            return Err("the writer failed".to_owned());
        }
        let total = values(&[batch.slice(row, 1)])[0];
        let mut seen = self.seen.lock().map_err(|e| e.to_string())?;
        seen.push(total);
        Ok(())
    }

    fn close(&mut self, _error: Option<&str>) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
enum Leg {
    Spark(StreamTrigger),
    RealTime,
    Continuous,
}

/// A running sum over the query in one task, as `leg` runs it.
fn sum_run(query: &Query, process: &Process, leg: Leg, sink: Arc<dyn StreamSink>) -> QueryRun {
    let run = match leg {
        Leg::Spark(trigger) => query.run(sink, trigger),
        Leg::RealTime => real_time(query, sink),
        Leg::Continuous => continuous(query, sink, "50ms"),
    };
    let mut run = with_sum(run);
    run.parallelism = 1;
    run.key_group_ranges = 1;
    run.start.state_backends = process.state.names();
    run
}

/// Every run of the cycle takes over a run of another profile that failed in the middle of an
/// epoch. A row lost or read twice into the state would change the total.
#[tokio::test]
async fn one_checkpoint_goes_through_every_trigger_with_a_failure_in_each() {
    let query = Query::new();
    let process = Process::new();
    let failing = |seen: &Arc<Mutex<Vec<i64>>>, fail: bool| -> Arc<dyn StreamSink> {
        let seen = Arc::clone(seen);
        let writer = move || -> Box<dyn ForeachWriter> {
            Box::new(Failing {
                seen: Arc::clone(&seen),
                fail,
            })
        };
        Arc::new(ForeachSink::new(sink_id(), Arc::new(writer)))
    };
    let mut total = 1;
    query.source.add(rows(&[1])).unwrap();
    for (at, leg) in [
        Leg::Spark(StreamTrigger::ProcessingTime { interval_ms: 0 }),
        Leg::RealTime,
        Leg::Spark(StreamTrigger::AvailableNow),
        Leg::Continuous,
        Leg::Spark(StreamTrigger::Once),
        Leg::Spark(StreamTrigger::ProcessingTime { interval_ms: 0 }),
    ]
    .into_iter()
    .enumerate()
    {
        let seen = Arc::default();
        let run = sum_run(&query, &process, leg, failing(&seen, false));
        let (checks, env) = (process.checks(), Env::default());
        let canceller = Mutex::new(None);
        let started = |cancel| *canceller.lock().unwrap() = Some(cancel);
        let (ended, ()) = tokio::join!(run_query(run, &checks, &env, started), async {
            until("the total", || seen.lock().unwrap().last() == Some(&total)).await;
            canceller.lock().unwrap().as_ref().expect("started").stop();
        });
        ended.unwrap_or_else(|e| panic!("run {at} ({leg:?}): {e}"));

        let row = 10_i64.pow(u32::try_from(at).unwrap() + 1);
        query.source.add(rows(&[row])).unwrap();
        total += row;
        let run = sum_run(&query, &process, leg, failing(&seen, true));
        let failed = run_query(run, &process.checks(), &Env::default(), |_| {}).await;
        let error = failed.unwrap_err().to_string();
        assert!(error.contains("the writer failed"), "{leg:?}: {error}");
    }
}

/// A running count over the query's rows behind a watermark of 10 seconds, as `leg` runs it.
fn late_run(query: &Query, process: &Process, leg: Leg, sink: Arc<dyn StreamSink>) -> QueryRun {
    let mut run = match leg {
        Leg::Spark(trigger) => query.run(sink, trigger),
        Leg::RealTime => real_time(query, sink),
        // Shorter than an epoch: every epoch has a checkpoint, so a stop leaves none open.
        Leg::Continuous => continuous(query, sink, "1ms"),
    };
    let source: Arc<dyn StreamSource> = Arc::<MemorySource>::clone(&query.source);
    run.lowered = lowered(watermark(0, leaf(), 10_000), source, vec![0]).unwrap();
    let mut run = with_sum(run);
    run.parallelism = 1;
    run.key_group_ranges = 1;
    run.start.state_backends = process.state.names();
    run
}

/// Runs `leg` until it has read `rows` rows, and stops it.
async fn stop_after(query: &Query, process: &Process, leg: Leg, rows: u64) {
    let env = Reports::default();
    let run = late_run(query, process, leg, keep(&Seen::default()));
    let canceller = Mutex::new(None);
    let checks = process.checks();
    let started = |cancel| *canceller.lock().unwrap() = Some(cancel);
    let (ended, ()) = tokio::join!(run_query(run, &checks, &env, started), async {
        until("the rows", || env.rows_read() == rows).await;
        canceller.lock().unwrap().as_ref().expect("started").stop();
    });
    ended.unwrap_or_else(|e| panic!("{leg:?}: {e}"));
}

/// The two loops take other rows for late in the same epoch, so an epoch that one of them left open
/// is run again by that one. After a stop at a checkpoint nothing is open, and the trigger can change.
#[tokio::test]
async fn an_open_epoch_with_a_watermark_and_state_keeps_its_kind_of_trigger() {
    for leg in [Leg::RealTime, Leg::Continuous] {
        let query = timed();
        let process = Process::new();
        let calls = Arc::new(Calls::default());
        let batch = Leg::Spark(StreamTrigger::AvailableNow);
        query.add_seconds(&[100, 200, 50]);
        calls.fail.store(true, Ordering::SeqCst);
        let run = late_run(&query, &process, batch, calls.sink());
        let failed = run_query(run, &process.checks(), &Env::default(), |_| {}).await;
        failed.unwrap_err();

        let run = late_run(&query, &process, leg, keep(&Seen::default()));
        let refused = run_query(run, &process.checks(), &Env::default(), |_| {}).await;
        let error = refused.unwrap_err();
        assert_eq!(error.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
        assert!(error.to_string().contains("previous trigger"), "{error}");

        calls.fail.store(false, Ordering::SeqCst);
        let run = late_run(&query, &process, batch, calls.sink());
        let end = run_query(run, &process.checks(), &Env::default(), |_| {}).await;
        assert_eq!(end.unwrap(), DriveEnd::Terminated);

        query.add_seconds(&[300]);
        stop_after(&query, &process, leg, 1).await;
        let before = query.views().await.len();
        query.add_seconds(&[310]);
        let run = late_run(&query, &process, batch, calls.sink());
        let end = run_query(run, &process.checks(), &Env::default(), |_| {}).await;
        assert_eq!(end.unwrap(), DriveEnd::Terminated, "{leg:?}");
        // The continuous run dropped rows by this watermark, so the batch after it does too.
        let next = query.views().await[before];
        assert_eq!(next, WatermarkView::both(290 * SECOND_US), "{leg:?}");
    }
}

/// A stop makes no checkpoint, so `krishiv.mode=continuous` can leave epochs open. The error says how
/// to close them.
#[tokio::test]
async fn a_stop_between_two_checkpoints_keeps_the_kind_of_trigger_until_one_is_made() {
    let query = timed();
    let process = Process::new();
    query.add_seconds(&[100, 200, 50]);
    let mut run = late_run(&query, &process, Leg::Continuous, keep(&Seen::default()));
    let key = "krishiv.checkpointInterval";
    run.settings.insert(key.to_owned(), "60s".to_owned());
    let canceller = Mutex::new(None);
    let (checks, env) = (process.checks(), Env::default());
    let started = |cancel| *canceller.lock().unwrap() = Some(cancel);
    let (ended, ()) = tokio::join!(run_query(run, &checks, &env, started), async {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while query
            .root
            .read(&cut_path(EpochId(0)))
            .await
            .unwrap()
            .is_none()
        {
            assert!(std::time::Instant::now() < deadline, "never: the first cut");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        canceller.lock().unwrap().as_ref().expect("started").stop();
    });
    assert_eq!(ended.unwrap(), DriveEnd::Stopped);
    assert_eq!(query.end(0).await.last_manifest, None);

    let batch = Leg::Spark(StreamTrigger::AvailableNow);
    let calls = Arc::new(Calls::default());
    let run = late_run(&query, &process, batch, calls.sink());
    let refused = run_query(run, &process.checks(), &Env::default(), |_| {}).await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains(key), "{error}");

    stop_after(&query, &process, Leg::Continuous, 3).await;
    let run = late_run(&query, &process, batch, calls.sink());
    let end = run_query(run, &process.checks(), &Env::default(), |_| {}).await;
    assert_eq!(end.unwrap(), DriveEnd::Terminated);
}

/// A failed batch is replayed under the future-row limit in its record, by every loop; the epochs
/// after it have the session's. A record of an older build, without either conf, has no limit.
#[tokio::test]
async fn a_restart_replays_an_epoch_under_its_own_future_row_limit() {
    // What `Env::now_ms` says, in seconds.
    const NOW: i64 = 1_765_000_000;
    const HOUR: i64 = 3_600;
    let limited = |mut run: QueryRun, limit: bool| {
        if limit {
            let key = "krishiv.stream.futureRows.maxAhead";
            run.settings.insert(key.to_owned(), "1h".to_owned());
        }
        run
    };
    let first_runs = [(false, false), (false, true), (true, false)];
    for ((before, old), real_time) in first_runs
        .into_iter()
        .flat_map(|first| [(first, false), (first, true)])
    {
        let what = format!("limit before: {before}, old record: {old}, real time: {real_time}");
        let query = timed();
        let plan = || watermark(0, leaf(), 10_000);
        let batch = |sink: Arc<dyn StreamSink>| {
            let mut run = query.run(sink, StreamTrigger::AvailableNow);
            let source: Arc<dyn StreamSource> = Arc::<MemorySource>::clone(&query.source);
            run.lowered = lowered(plan(), source, vec![0]).unwrap();
            run
        };
        let sink = |fails: bool| -> Arc<dyn StreamSink> {
            let call = move |_: u64, _: &[RecordBatch]| match fails {
                true => Err("the function failed".to_owned()),
                false => Ok(()),
            };
            Arc::new(ForeachBatchSink::new(sink_id(), Arc::new(call)))
        };
        query.add_seconds(&[NOW, NOW + 2 * HOUR]);
        let run = limited(batch(sink(true)), before);
        let failed = run_query(run, &Checks, &Env::default(), |_| {}).await;
        failed.unwrap_err();
        if old {
            forget_future_rows(&query, EpochId(0)).await;
        }

        query.add_seconds(&[NOW + 3 * HOUR]);
        if real_time {
            let env = Reports::default();
            let run = limited(with_plan(&query, plan()), !before);
            let done = || env.rows_read() == 3;
            let ended = run_until(run, &env, "all rows", done, LocalCancel::stop).await;
            ended.unwrap_or_else(|e| panic!("{what}: {e}"));
        } else {
            let run = limited(batch(sink(false)), !before);
            let ended = run_query(run, &Checks, &Env::default(), |_| {}).await;
            ended.unwrap_or_else(|e| panic!("{what}: {e}"));
        }
        // Without a limit before, the replay takes the row two hours ahead and the next epoch leaves
        // out the one three hours ahead. With one before, it is the other way round.
        let hours = if before { 3 } else { 2 };
        let manifest = newest_manifest(&query).await;
        let value = (NOW + hours * HOUR - 10) * SECOND_US;
        assert_eq!(manifest.watermarks[&WatermarkId(0)], value, "{what}");
        let replayed = &manifest_record(&query, EpochId(0)).await.conf;
        let newest = &manifest_record(&query, manifest.epoch).await.conf;
        let key = "krishiv.stream.futureRows.maxAhead";
        assert_eq!(replayed.contains_key(key), before, "{what}");
        assert_eq!(newest.contains_key(key), !before, "{what}");
    }
}

/// Takes the future-row confs out of `epoch`'s record, as the builds before them wrote it.
async fn forget_future_rows(query: &Query, epoch: EpochId) {
    let log = CheckpointLog::new(query.root.clone(), WriterId::random());
    let mut stored = log.record(epoch).await.unwrap().unwrap().unwrap();
    let confs = stored.record.conf.len();
    stored
        .record
        .conf
        .retain(|key, _| !key.starts_with("krishiv.stream.futureRows."));
    assert_eq!(stored.record.conf.len(), confs - 1, "the action alone");
    let bytes = encode_record(&stored.record, &stored.header, WriterId::random()).unwrap();
    let path = record_path(epoch);
    query.root.delete(&path).await.unwrap();
    query.root.create(&path, bytes).await.unwrap();
}

async fn manifest_record(query: &Query, epoch: EpochId) -> EpochRecord {
    let log = CheckpointLog::new(query.root.clone(), WriterId::random());
    log.record(epoch).await.unwrap().unwrap().unwrap().record
}
