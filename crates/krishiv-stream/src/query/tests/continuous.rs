// SPDX-License-Identifier: Apache-2.0
//! Whole runs of a real-time trigger and of `krishiv.mode=continuous`: epochs and their progress, a
//! stop, a restart, the replay of a stored cut, the open group of a cancelled run, and what such a
//! run refuses.

use krishiv_exec::physical::PhysNode;
use krishiv_types::stream::{ProfileKind, SourceSplit, WatermarkId};

use super::stateful::{Process, newest_manifest, with_sum};
use super::watermark::{SECOND_US, timed};
use super::*;
use crate::local::tests::until;
use crate::lower::tests::watermark;
use crate::record::{EpochCut, cut_path, encode_record, record_path};
use crate::trigger::RunTrigger;

/// Keeps each epoch's id and rows read, and every warning.
#[derive(Default)]
pub(super) struct Reports {
    epochs: Mutex<Vec<(u64, u64)>>,
    warns: Mutex<Vec<String>>,
}

impl Reports {
    pub(super) fn epochs(&self) -> Vec<(u64, u64)> {
        self.epochs.lock().unwrap().clone()
    }

    pub(super) fn rows_read(&self) -> u64 {
        self.epochs().iter().map(|(_, rows)| rows).sum()
    }
}

impl DriverEnv for Reports {
    fn now_ms(&self) -> i64 {
        1_765_000_000_000
    }

    fn sleep_until(&self, _at_ms: i64) -> BoxFuture<'_, ()> {
        tokio::task::yield_now().boxed()
    }

    fn operators(&self) -> Vec<OperatorNoData> {
        Vec::new()
    }

    fn progress(&self, progress: Progress) {
        match progress {
            Progress::Epoch { epoch, rows, .. } => {
                self.epochs.lock().unwrap().push((epoch.0, rows.rows_in));
            }
            Progress::Idle { .. } => panic!("a real-time run is never idle"),
        }
    }

    fn warn(&self, message: &str) {
        self.warns.lock().unwrap().push(message.to_owned());
    }

    fn info(&self, _message: &str) {}
}

/// The epoch and the value of every row a `foreach` sink got.
pub(super) type Seen = Arc<Mutex<Vec<(u64, i64)>>>;

struct Keep {
    seen: Seen,
    epoch: u64,
}

impl ForeachWriter for Keep {
    fn open(&mut self, _partition: u32, epoch: u64) -> Result<bool, String> {
        self.epoch = epoch;
        Ok(true)
    }

    fn process(&mut self, batch: &RecordBatch, row: usize) -> Result<(), String> {
        let value = values(&[batch.slice(row, 1)])[0];
        let mut seen = self.seen.lock().map_err(|e| e.to_string())?;
        seen.push((self.epoch, value));
        Ok(())
    }

    fn close(&mut self, _error: Option<&str>) -> Result<(), String> {
        Ok(())
    }
}

pub(super) fn keep(seen: &Seen) -> Arc<dyn StreamSink> {
    let seen = Arc::clone(seen);
    Arc::new(ForeachSink::new(
        sink_id(),
        Arc::new(move || {
            Box::new(Keep {
                seen: Arc::clone(&seen),
                epoch: 0,
            })
        }),
    ))
}

/// A run with an epoch every 20 ms, which Spark's smallest interval does not allow.
pub(super) fn real_time(query: &Query, sink: Arc<dyn StreamSink>) -> QueryRun {
    let mut run = query.run(
        sink,
        StreamTrigger::RealTime {
            batch_duration_ms: 20,
        },
    );
    let key = "spark.sql.streaming.realTimeMode.minBatchDuration";
    run.settings.insert(key.to_owned(), "0".to_owned());
    run
}

/// A `krishiv.mode=continuous` run with an epoch every 10 ms and a checkpoint every `checkpoint`.
pub(super) fn continuous(query: &Query, sink: Arc<dyn StreamSink>, checkpoint: &str) -> QueryRun {
    let mut run = query.run(sink, RunTrigger::Continuous);
    for (key, value) in [
        ("krishiv.stream.epochInterval", "10ms"),
        ("krishiv.checkpointInterval", checkpoint),
    ] {
        run.settings.insert(key.to_owned(), value.to_owned());
    }
    run
}

/// Runs `run` until `done`, then ends it with `end`.
pub(super) async fn run_until(
    run: QueryRun,
    env: &Reports,
    what: &str,
    done: impl Fn() -> bool,
    end: impl Fn(&LocalCancel),
) -> Result<DriveEnd, KrishivError> {
    let canceller = Mutex::new(None);
    let started = |cancel| *canceller.lock().unwrap() = Some(cancel);
    let (ended, ()) = tokio::join!(run_query(run, &Checks, env, started), async {
        until(what, done).await;
        end(canceller.lock().unwrap().as_ref().expect("started"));
    });
    ended
}

/// Takes rows of any type and keeps none.
struct Drop;

impl ForeachWriter for Drop {
    fn open(&mut self, _partition: u32, _epoch: u64) -> Result<bool, String> {
        Ok(true)
    }

    fn process(&mut self, _batch: &RecordBatch, _row: usize) -> Result<(), String> {
        Ok(())
    }

    fn close(&mut self, _error: Option<&str>) -> Result<(), String> {
        Ok(())
    }
}

/// A real-time run of `plan` over the query's source, whose rows are dropped.
pub(super) fn with_plan(query: &Query, plan: PhysNode) -> QueryRun {
    let sink = ForeachSink::new(sink_id(), Arc::new(|| Box::new(Drop)));
    let mut run = real_time(query, Arc::new(sink));
    let source: Arc<dyn StreamSource> = Arc::<MemorySource>::clone(&query.source);
    run.lowered = lowered(plan, source, vec![0]).unwrap();
    run
}

/// The epoch of the manifest that `generation` ended with.
pub(super) async fn last_manifest(query: &Query, generation: u32) -> EpochId {
    EpochId(query.end(generation).await.last_manifest.unwrap())
}

async fn refusal(run: QueryRun) -> String {
    let refused = run_query(run, &Checks, &Env::default(), |_| {}).await;
    refused.unwrap_err().to_string()
}

#[tokio::test]
async fn a_real_time_run_reports_every_epoch_and_a_restart_goes_on() {
    let query = Query::new();
    let seen = Seen::default();
    let first = Reports::default();
    query.source.add(rows(&[1, 2, 3])).unwrap();
    let run = real_time(&query, keep(&seen));
    let done = || first.rows_read() == 3 && first.epochs().len() > 2;
    let end = run_until(run, &first, "three rows", done, LocalCancel::stop).await;
    assert_eq!(end.unwrap(), DriveEnd::Stopped);
    assert!(matches!(query.end(0).await.reason, EndReason::Graceful));
    assert!(first.warns.lock().unwrap().is_empty());

    // Epochs without rows are reported too, each once and in order.
    let ids: Vec<u64> = first.epochs().iter().map(|(epoch, _)| *epoch).collect();
    let all: Vec<u64> = (0..).take(ids.len()).collect();
    assert_eq!(ids, all);
    let durable = last_manifest(&query, 0).await;
    assert_eq!(Some(&durable.0), ids.last());
    // A stop commits every durable epoch.
    let (committed, _) = newest_marker(&query.root, Some(durable)).await.unwrap();
    assert_eq!(committed, Some(durable));

    query.source.add(rows(&[4])).unwrap();
    let second = Reports::default();
    let run = real_time(&query, keep(&seen));
    let done = || second.rows_read() == 1;
    let end = run_until(run, &second, "the fourth row", done, LocalCancel::stop).await;
    assert_eq!(end.unwrap(), DriveEnd::Stopped);
    // The epoch after the checkpoint had a record and no cut when the run stopped: it is not run
    // again, and its number is not used again.
    assert_eq!(second.epochs()[0].0, durable.0 + 2);
    let mut values: Vec<i64> = seen.lock().unwrap().iter().map(|(_, v)| *v).collect();
    values.sort_unstable();
    assert_eq!(values, [1, 2, 3, 4], "no row is lost or given twice");
}

/// Ends `run` after a checkpoint with its one row, then leaves what a run leaves that died between the cut
/// and the manifest of its open epoch: the cut holds the row 2, and the row 3 came after it.
/// Returns the open epoch and clears `seen`.
pub(super) async fn die_after_a_cut(query: &Query, run: QueryRun, seen: &Seen) -> EpochId {
    let env = Reports::default();
    // Rows reach `seen` before their epoch has a checkpoint; its progress comes after it.
    let done = || env.rows_read() == 1;
    run_until(run, &env, "the first row", done, LocalCancel::stop)
        .await
        .unwrap();
    // `krishiv.mode` can have run epochs without a checkpoint since: the open one has no cut.
    let mut open = last_manifest(query, 0).await.next().unwrap();
    while query.root.read(&cut_path(open)).await.unwrap().is_some() {
        open = open.next().unwrap();
    }

    let log = CheckpointLog::new(query.root.clone(), WriterId::random());
    let record = log.record(open).await.unwrap().unwrap().unwrap();
    let ends = newest_manifest(query).await.source_offsets;
    let ends = ends.into_iter().map(|(at, offset)| (at.split, offset));
    query.source.add(rows(&[2])).unwrap();
    let to = query
        .source
        .latest_offset(&ends.collect(), &ReadLimit::SourceDefault)
        .await
        .unwrap();
    let source = query.source.id();
    let cut = EpochCut {
        epoch: open,
        positions: to
            .into_iter()
            .map(|(split, offset)| (SourceSplit { source, split }, offset))
            .collect(),
        ended: BTreeSet::new(),
    };
    let bytes = cut
        .encode(record.header.start_slot, WriterId::random())
        .unwrap();
    query.root.create(&cut_path(open), bytes).await.unwrap();
    query.source.add(rows(&[3])).unwrap();
    seen.lock().unwrap().clear();
    open
}

/// The epoch after the last manifest has a record and a cut: it gets the rows up to the cut again,
/// and a row that came later goes to a later epoch.
#[tokio::test]
async fn a_restart_replays_an_epoch_to_its_cut() {
    let query = Query::new();
    let seen = Seen::default();
    query.source.add(rows(&[1])).unwrap();
    let open = die_after_a_cut(&query, real_time(&query, keep(&seen)), &seen).await;

    let env = Reports::default();
    let run = real_time(&query, keep(&seen));
    let done = || env.rows_read() == 2;
    run_until(run, &env, "the later rows", done, LocalCancel::stop)
        .await
        .unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(seen[0], (open.0, 2));
    assert_eq!(seen[1].1, 3);
    assert!(seen[1].0 > open.0, "{seen:?}");
}

/// A cancel leaves the open commit group; the next start commits it before it runs an epoch.
#[tokio::test]
async fn a_restart_commits_the_open_group_of_a_cancelled_run() {
    let query = Query::new();
    let grouped = || {
        let mut run = real_time(&query, keep(&Seen::default()));
        let key = "krishiv.stream.commitEveryCheckpoints";
        run.settings.insert(key.to_owned(), "1000".to_owned());
        run
    };
    let env = Reports::default();
    let done = || !env.epochs().is_empty();
    let end = run_until(grouped(), &env, "an epoch", done, LocalCancel::cancel).await;
    assert_eq!(end.unwrap(), DriveEnd::Cancelled);
    let durable = last_manifest(&query, 0).await;
    assert!(query.names("commits/").await.is_empty());

    let env = Reports::default();
    let done = || !env.epochs().is_empty();
    let end = run_until(grouped(), &env, "another epoch", done, LocalCancel::cancel).await;
    assert_eq!(end.unwrap(), DriveEnd::Cancelled);
    let newest = last_manifest(&query, 1).await;
    assert!(newest > durable);
    let (committed, _) = newest_marker(&query.root, Some(newest)).await.unwrap();
    assert_eq!(committed, Some(durable));
}

#[tokio::test]
async fn a_real_time_run_refuses_what_it_cannot_do_before_anything_is_written() {
    let query = Query::new();
    let error = refusal(real_time(&query, Arc::new(Calls::default()).sink())).await;
    assert!(error.contains("foreachBatch"), "{error}");
    assert!(query.names("").await.is_empty());

    let run = continuous(&query, Arc::new(Calls::default()).sink(), "200ms");
    let error = refusal(run).await;
    assert!(error.contains("`krishiv.mode=continuous`"), "{error}");
    assert!(error.contains("epoch-batched"), "{error}");
    assert!(query.names("").await.is_empty());

    let query = timed();
    let two = watermark(0, watermark(1, leaf(), 1_000), 1_000);
    let error = refusal(with_plan(&query, two)).await;
    assert!(
        error.contains("more than one event-time watermark"),
        "{error}"
    );
    assert!(query.names("").await.is_empty());
}

/// Most epochs of `krishiv.mode=continuous` have no checkpoint: the next checkpoint's progress
/// counts their rows.
#[tokio::test]
async fn the_progress_of_a_checkpoint_counts_the_epochs_before_it() {
    let query = Query::new();
    let seen = Seen::default();
    let env = Reports::default();
    query.source.add(rows(&[1, 2, 3])).unwrap();
    let run = continuous(&query, keep(&seen), "200ms");
    let skips = || env.epochs().windows(2).any(|two| two[1].0 > two[0].0 + 1);
    let done = || env.rows_read() == 3 && skips();
    let end = run_until(run, &env, "two checkpoints", done, LocalCancel::stop).await;
    assert_eq!(end.unwrap(), DriveEnd::Stopped);
    assert_eq!(env.rows_read(), 3);
    let epochs = env.epochs();
    assert!(
        epochs.windows(2).all(|two| two[0].0 < two[1].0),
        "{epochs:?}"
    );
    assert_eq!(seen.lock().unwrap().len(), 3);
}

/// The second run reads a row that is older than those before it. Its split goes on from the value
/// in the manifest, so neither the split's watermark nor the query's goes back.
#[tokio::test]
async fn a_restart_goes_on_from_the_watermark_of_each_split() {
    let query = timed();
    let value = 90 * SECOND_US;
    for (seconds, start) in [(&[100, 40][..], 0), (&[50], value)] {
        query.add_seconds(seconds);
        // The last record of the first run is of an epoch that did not end: it is not run again.
        let before = query.views().await.len();
        let env = Reports::default();
        let run = with_plan(&query, watermark(0, leaf(), 10_000));
        let done = || env.rows_read() == seconds.len() as u64;
        run_until(run, &env, "the rows", done, LocalCancel::stop)
            .await
            .unwrap();
        let manifest = newest_manifest(&query).await;
        assert_eq!(manifest.watermarks[&WatermarkId(0)], value, "{seconds:?}");
        let splits: Vec<i64> = (manifest.split_watermarks.values())
            .map(|(split, _)| *split)
            .collect();
        assert_eq!(splits, [value], "{seconds:?}");

        // The rows of the first run are read under the start value, those of the second are not.
        assert_eq!(query.views().await[before].for_eviction_us, start);
    }
}

#[tokio::test]
async fn a_restarted_real_time_run_goes_on_from_its_state() {
    let query = Query::new();
    let process = Process::new();
    // The second total is the sum over both runs; lost state would give 10.
    for (new, total) in [(&[1, 2, 3][..], 6), (&[10], 16)] {
        query.source.add(rows(new)).unwrap();
        let seen = Seen::default();
        let mut run = with_sum(real_time(&query, keep(&seen)));
        run.parallelism = 1;
        run.key_group_ranges = 1;
        run.start.state_backends = process.state.names();
        let env = Reports::default();
        let canceller = Mutex::new(None);
        let started = |cancel| *canceller.lock().unwrap() = Some(cancel);
        let checks = process.checks();
        let (ended, ()) = tokio::join!(run_query(run, &checks, &env, started), async {
            let last = || seen.lock().unwrap().last().map(|(_, total)| *total);
            until("the total", || last() == Some(total)).await;
            canceller.lock().unwrap().as_ref().unwrap().stop();
        });
        assert_eq!(ended.unwrap(), DriveEnd::Stopped);
        assert_eq!(newest_manifest(&query).await.state.len(), 1);
    }
}

/// A record of a real-time trigger above the checkpoint, without a cut: it is not run again, and its
/// number is not used again.
#[tokio::test]
async fn a_record_without_a_cut_above_the_checkpoint_does_not_hold_up_a_batched_run() {
    let query = Query::new();
    let seen = Seen::default();
    query.source.add(rows(&[1])).unwrap();
    query.available_now(keep(&seen)).await.unwrap();
    let durable = last_manifest(&query, 0).await;
    let log = CheckpointLog::new(query.root.clone(), WriterId::random());
    let record = log.record(durable).await.unwrap().unwrap().unwrap();
    let mut stray = record.record.clone();
    stray.context.epoch = EpochId(durable.0 + 2);
    stray.profile = ProfileKind::Continuous;
    let bytes = encode_record(&stray, &record.header, WriterId::random()).unwrap();
    let path = record_path(stray.context.epoch);
    query.root.create(&path, bytes).await.unwrap();
    query.source.add(rows(&[2])).unwrap();
    query.available_now(keep(&seen)).await.unwrap();
    assert!(last_manifest(&query, 1).await > stray.context.epoch);
    let values: Vec<i64> = seen.lock().unwrap().iter().map(|(_, v)| *v).collect();
    assert_eq!(values, [1, 2]);
}

/// A row that is on time at the end of an epoch is never a future row: the limit is at least the
/// longest epoch, which is the trigger's interval or what `krishiv.mode=continuous` grows to.
#[tokio::test]
async fn a_continuous_run_refuses_a_future_row_limit_below_its_longest_epoch() {
    let ahead = "krishiv.stream.futureRows.maxAhead";
    let query = timed();
    let plan = || watermark(0, leaf(), 1_000);

    let mut run = with_plan(&query, plan());
    run.settings.insert(ahead.to_owned(), "10ms".to_owned());
    let error = refusal(run).await;
    assert!(error.contains("epochs last up to 20ms"), "{error}");

    let mut run = with_plan(&query, plan());
    run.trigger = RunTrigger::Continuous;
    for (key, value) in [
        ("krishiv.stream.epochInterval", "10ms"),
        ("krishiv.stream.maxEpochInterval", "50ms"),
        ("krishiv.checkpointInterval", "200ms"),
        (ahead, "20ms"),
    ] {
        run.settings.insert(key.to_owned(), value.to_owned());
    }
    let error = refusal(run).await;
    assert!(error.contains("epochs last up to 50ms"), "{error}");
}

/// A source that a continuous run cannot read is refused before the checkpoint has a file.
#[tokio::test]
async fn a_source_can_refuse_a_continuous_run() {
    let query = Query::new();
    let seen = Seen::default();
    for mut run in [
        real_time(&query, keep(&seen)),
        continuous(&query, keep(&seen), "50ms"),
    ] {
        let source = Arc::new(Wrapped {
            refuses_continuous: true,
            ..Wrapped::new(&query.source)
        });
        run.lowered = lowered(leaf(), source, vec![0]).unwrap();
        let refused = refusal(run).await;
        assert!(refused.contains("over this source"), "{refused}");
        assert!(query.names("").await.is_empty());
    }
}
