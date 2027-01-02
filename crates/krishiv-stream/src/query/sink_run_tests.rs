// SPDX-License-Identifier: Apache-2.0
//! What a run asks of a sink that holds rows back, and when (S0 §6.3): the order of the calls, the
//! work between groups, the end of a run, the refusal of rows left behind, and staged files.

use std::fmt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{QueryId, SinkId};

use super::tests::{Checks, Env, Query};
use super::*;
use crate::context::StreamTaskContext;
use crate::local::tests::{rows, sink_id, values};
use crate::sink::{
    Delivery, LeftStaged, StreamCommit, StreamCommitOutcome, StreamSinkWriter, TxnPayload,
};
use crate::sink_run::TxnFile;

/// What the sink's work between groups does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Background {
    None,
    Waits,
    Fails,
    Panics,
}

/// What one way of `settle` does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    Done,
    /// These tables still wait.
    Waiting(&'static [&'static str]),
    Fails,
    /// Never ends.
    Hangs,
    /// Asks the run to stop, and never ends.
    Stops,
    /// Cancels the run, and never ends.
    Cancels,
}

type Log = Arc<Mutex<Vec<String>>>;

/// An exactly-once sink that writes down every call. Its transactions are inline, or files when
/// `files` is set.
struct Deferring {
    defers: bool,
    /// Holds rows back only the first times it is asked.
    defers_until: Option<usize>,
    asked: AtomicUsize,
    files: bool,
    /// Commits to refuse before one is let through.
    failing: AtomicUsize,
    /// Epochs the writers refuse to prepare before one is let through.
    unprepared: Arc<AtomicUsize>,
    closed_fails: bool,
    background: Background,
    finish: Answer,
    stop: Answer,
    calls: Log,
    /// Partition, epoch and batch time of each `start_epoch`.
    epochs: Arc<Mutex<Vec<(u32, u64, i64)>>>,
    /// A writer got rows, or prepared, before its epoch was started.
    early: Arc<AtomicUsize>,
    folder: Arc<Mutex<Option<SinkFolder>>>,
    cancel: Mutex<Option<LocalCancel>>,
}

impl fmt::Debug for Deferring {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Deferring").finish_non_exhaustive()
    }
}

impl Default for Deferring {
    fn default() -> Self {
        Self {
            defers: true,
            defers_until: None,
            asked: AtomicUsize::new(0),
            files: false,
            failing: AtomicUsize::new(0),
            unprepared: Arc::default(),
            closed_fails: false,
            background: Background::Waits,
            finish: Answer::Done,
            stop: Answer::Done,
            calls: Arc::default(),
            epochs: Arc::default(),
            early: Arc::default(),
            folder: Arc::default(),
            cancel: Mutex::default(),
        }
    }
}

impl Deferring {
    fn log(&self, call: impl Into<String>) {
        self.calls.lock().unwrap().push(call.into());
    }

    /// The calls since the last time.
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    fn folder(&self) -> SinkFolder {
        self.folder.lock().unwrap().clone().expect("opened")
    }

    /// Runs `query` with this sink, `settings` on top.
    async fn run(
        self: &Arc<Self>,
        query: &Query,
        trigger: StreamTrigger,
        settings: &[(&str, &str)],
        env: &Env,
    ) -> Result<DriveEnd, KrishivError> {
        let sink: Arc<dyn StreamSink> = Arc::<Self>::clone(self);
        let mut run = query.run(sink, trigger);
        for (key, value) in settings {
            run.settings.insert((*key).to_owned(), (*value).to_owned());
        }
        run_query(run, &Checks, env, |cancel| {
            *self.cancel.lock().unwrap() = Some(cancel);
        })
        .await
    }

    async fn available_now(self: &Arc<Self>, query: &Query) -> Result<DriveEnd, KrishivError> {
        self.run(query, StreamTrigger::AvailableNow, &[], &Env::default())
            .await
    }
}

/// Says when the background work is dropped.
struct Dropped(Log);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.lock().unwrap().push("background dropped".to_owned());
    }
}

impl StreamSink for Deferring {
    fn delivery(&self) -> Delivery {
        Delivery::ExactlyOnce
    }

    fn enforces_writer_token(&self) -> bool {
        true
    }

    fn defers_rows(&self) -> bool {
        let asked = self.asked.fetch_add(1, Ordering::SeqCst);
        self.defers && self.defers_until.is_none_or(|until| asked < until)
    }

    fn open(&self, run: SinkRun) -> BoxFuture<'_, Result<(), KrishivError>> {
        self.log(format!("open g{} known={}", run.generation, run.known));
        *self.folder.lock().unwrap() = Some(run.folder);
        async { Ok(()) }.boxed()
    }

    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>, KrishivError> {
        Ok(Box::new(Writer {
            partition: ctx.task.partition,
            generation: ctx.generation,
            files: self.files,
            folder: Arc::clone(&self.folder),
            epochs: Arc::clone(&self.epochs),
            early: Arc::clone(&self.early),
            unprepared: Arc::clone(&self.unprepared),
            epoch: None,
            rows: Vec::new(),
        }))
    }

    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome, KrishivError>> {
        async move {
            let recovered = if key.recovered { " recovered" } else { "" };
            self.log(format!("commit {}{recovered}", key.c.0));
            for txn in &txns {
                if let TxnPayload::Staged(path) = &txn.payload {
                    let bytes = self.folder().read_txn(path).await?;
                    assert!(bytes.is_some(), "{path} is gone before its commit");
                }
            }
            let fails = self
                .failing
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok();
            if fails {
                return Err(unsupported("this commit"));
            }
            Ok(StreamCommitOutcome::Committed)
        }
        .boxed()
    }

    fn recover<'a>(
        &'a self,
        _: QueryId,
        _: &'a SinkId,
        _: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged, KrishivError>> {
        self.log("recover");
        async { Ok(LeftStaged::default()) }.boxed()
    }

    fn abort<'a>(
        &'a self,
        _: QueryId,
        _: &'a SinkId,
        _: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        async { Ok(()) }.boxed()
    }

    fn closed<'a>(
        &'a self,
        key: &'a StreamCommit,
        _: EpochId,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        async move {
            let marker = self.folder().is_closed(key.c).await?;
            self.log(format!("closed {} marker={marker}", key.c.0));
            if self.closed_fails {
                return Err(unsupported("this cleaning"));
            }
            Ok(())
        }
        .boxed()
    }

    fn background(&self) -> Option<BoxFuture<'static, Result<(), KrishivError>>> {
        self.log("background");
        let what = self.background;
        if what == Background::None {
            return None;
        }
        let dropped = Dropped(Arc::clone(&self.calls));
        let work = async move {
            let _dropped = dropped;
            match what {
                Background::Fails => Err(unsupported("the background work")),
                Background::Panics => panic!("the background work broke"),
                Background::None | Background::Waits => std::future::pending().await,
            }
        };
        Some(work.boxed())
    }

    fn settle(&self, how: Settle) -> BoxFuture<'_, Result<Vec<String>, KrishivError>> {
        async move {
            self.log(format!("settle {how:?}"));
            let answer = match how {
                Settle::Finish => self.finish,
                Settle::Stop => self.stop,
            };
            let asked = |ask: fn(&LocalCancel)| {
                ask(self.cancel.lock().unwrap().as_ref().expect("started"));
            };
            match answer {
                Answer::Done => return Ok(Vec::new()),
                Answer::Waiting(tables) => {
                    return Ok(tables.iter().map(|t| (*t).to_owned()).collect());
                }
                Answer::Fails => return Err(unsupported("this settling")),
                Answer::Hangs => {}
                Answer::Stops => asked(LocalCancel::stop),
                Answer::Cancels => asked(LocalCancel::cancel),
            }
            std::future::pending().await
        }
        .boxed()
    }
}

struct Writer {
    partition: u32,
    generation: u32,
    files: bool,
    folder: Arc<Mutex<Option<SinkFolder>>>,
    epochs: Arc<Mutex<Vec<(u32, u64, i64)>>>,
    early: Arc<AtomicUsize>,
    unprepared: Arc<AtomicUsize>,
    epoch: Option<EpochId>,
    rows: Vec<u8>,
}

impl StreamSinkWriter for Writer {
    fn start_epoch(&mut self, epoch: EpochId, at_us: i64) -> Result<(), KrishivError> {
        let started = (self.partition, epoch.0, at_us);
        self.epochs.lock().unwrap().push(started);
        self.epoch = Some(epoch);
        Ok(())
    }

    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<(), KrishivError>> {
        if self.epoch.is_none() {
            self.early.fetch_add(1, Ordering::SeqCst);
        }
        for value in values(&[batch.data().clone()]) {
            self.rows.extend(value.to_le_bytes());
        }
        async { Ok(()) }.boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn, KrishivError>> {
        async move {
            if self.epoch.take() != Some(epoch) {
                self.early.fetch_add(1, Ordering::SeqCst);
            }
            let fails = self
                .unprepared
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok();
            if fails {
                return Err(unsupported("this epoch"));
            }
            let rows = std::mem::take(&mut self.rows);
            let has_file_actions = !rows.is_empty();
            let payload = if self.files && has_file_actions {
                let folder = self.folder.lock().unwrap().clone().expect("opened");
                let of = TxnFile {
                    generation: self.generation,
                    epoch,
                    partition: self.partition,
                    attempt: 0,
                };
                TxnPayload::Staged(folder.create_txn(&of, &rows).await?)
            } else {
                TxnPayload::Inline(rows.into())
            };
            Ok(PreparedTxn {
                sink_id: sink_id(),
                epoch,
                generation: self.generation,
                format_version: 1,
                has_file_actions,
                payload,
            })
        }
        .boxed()
    }
}

const ALWAYS: StreamTrigger = StreamTrigger::ProcessingTime { interval_ms: 0 };

/// The warnings of a run.
fn warned(env: &Env) -> Vec<String> {
    env.warns.lock().unwrap().clone()
}

/// The place of `call` in `calls`.
fn at(calls: &[String], call: &str) -> usize {
    let found = calls.iter().position(|c| c == call);
    found.unwrap_or_else(|| panic!("no `{call}` in {calls:?}"))
}

#[tokio::test]
async fn a_restart_calls_the_sink_in_the_order_of_the_contract() {
    let query = Query::new();
    let sink = Arc::new(Deferring {
        failing: AtomicUsize::new(1),
        ..Deferring::default()
    });
    query.source.add(rows(&[1])).unwrap();
    sink.available_now(&query).await.unwrap_err();
    let first = sink.take();
    assert_eq!(first[..2], ["open g0 known=false", "recover"]);
    assert!(at(&first, "background") < at(&first, "commit 0"));
    assert!(!first.iter().any(|c| c.starts_with("settle")), "{first:?}");

    query.source.add(rows(&[2])).unwrap();
    sink.available_now(&query).await.unwrap();
    assert_eq!(
        sink.take(),
        [
            "open g1 known=true",
            "recover",
            "commit 0 recovered",
            "closed 0 marker=true",
            "background",
            "commit 1",
            "closed 1 marker=true",
            "background dropped",
            "settle Finish",
        ]
    );
}

/// A sink that left the query and came back may have groups in the kept manifests.
#[tokio::test]
async fn a_sink_is_known_while_a_kept_manifest_names_it() {
    let query = Query::new();
    let sink = Arc::new(Deferring::default());
    query.source.add(rows(&[1])).unwrap();
    sink.available_now(&query).await.unwrap();
    assert_eq!(sink.take()[0], "open g0 known=false");

    let other = Arc::new(Deferring::default());
    query.source.add(rows(&[2])).unwrap();
    let as_sink: Arc<dyn StreamSink> = Arc::<Deferring>::clone(&other);
    let mut run = query.run(as_sink, StreamTrigger::AvailableNow);
    run.sink_id = SinkId::parse("other").unwrap();
    // Its writers name the default sink, so it only opens: the run may fail after that.
    let _end = run_query(run, &Checks, &Env::default(), |_| {}).await;
    assert_eq!(other.take()[0], "open g1 known=false");

    sink.available_now(&query).await.unwrap();
    assert_eq!(sink.take()[0], "open g2 known=true");
}

/// The cleaning is done again by the next group, so its error costs the query nothing.
#[tokio::test]
async fn an_error_after_the_marker_does_not_fail_the_query() {
    let query = Query::new();
    let sink = Arc::new(Deferring {
        closed_fails: true,
        ..Deferring::default()
    });
    query.source.add(rows(&[1])).unwrap();
    let end = sink.available_now(&query).await.unwrap();
    assert_eq!(end, DriveEnd::Terminated);
    at(&sink.take(), "closed 0 marker=true");
}

#[tokio::test]
async fn a_failure_between_groups_fails_an_idle_query() {
    for (background, message) in [
        (Background::Fails, "the background work"),
        (Background::Panics, "panicked: the background work broke"),
    ] {
        let query = Query::new();
        let sink = Arc::new(Deferring {
            background,
            ..Deferring::default()
        });
        let env = Env::default();
        let run = sink.run(&query, ALWAYS, &[], &env);
        let ended = tokio::time::timeout(Duration::from_secs(30), run).await;
        let error = ended.expect("the query goes on").unwrap_err().to_string();
        assert!(error.contains(message), "{error}");
        let calls = sink.take();
        assert!(!calls.iter().any(|c| c.starts_with("settle")), "{calls:?}");
    }
}

#[tokio::test]
async fn a_bounded_run_finishes_what_is_held_back_also_without_new_rows() {
    for trigger in [StreamTrigger::AvailableNow, StreamTrigger::Once] {
        let query = Query::new();
        let sink = Arc::new(Deferring {
            background: Background::None,
            finish: Answer::Waiting(&["a", "b"]),
            ..Deferring::default()
        });
        query.source.add(rows(&[1])).unwrap();
        for _ in 0..2 {
            let env = Env::default();
            sink.run(&query, trigger, &[], &env).await.unwrap();
            let calls = sink.take();
            assert_eq!(calls.last().unwrap(), "settle Finish", "{calls:?}");
            let warned = warned(&env);
            assert!(
                warned.iter().any(|w| w.contains("not written yet: a, b;")),
                "{warned:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_stop_gives_the_sink_one_try() {
    let query = Query::new();
    let sink = Arc::new(Deferring {
        stop: Answer::Waiting(&["late"]),
        ..Deferring::default()
    });
    let env = Env::default();
    let as_sink: Arc<dyn StreamSink> = Arc::<Deferring>::clone(&sink);
    let run = query.run(as_sink, ALWAYS);
    let end = run_query(run, &Checks, &env, |cancel| cancel.stop()).await;
    assert_eq!(end.unwrap(), DriveEnd::Stopped);
    let calls = sink.take();
    let settled: Vec<_> = calls.iter().filter(|c| c.starts_with("settle")).collect();
    assert_eq!(settled, ["settle Stop"]);
    let warned = warned(&env);
    assert!(
        warned.iter().any(|w| w.contains("not written yet: late;")),
        "{warned:?}"
    );
    assert!(matches!(query.end(0).await.reason, EndReason::Graceful));
}

#[tokio::test]
async fn a_stop_during_the_finish_has_a_time_limit() {
    let query = Query::new();
    let sink = Arc::new(Deferring {
        finish: Answer::Stops,
        stop: Answer::Hangs,
        ..Deferring::default()
    });
    query.source.add(rows(&[1])).unwrap();
    let env = Env::default();
    let limit = [("krishiv.stream.recovery.closeTimeout", "1s")];
    let run = sink.run(&query, StreamTrigger::AvailableNow, &limit, &env);
    let ended = tokio::time::timeout(Duration::from_secs(30), run).await;
    let end = ended.expect("the stop has no limit").unwrap();
    assert_eq!(end, DriveEnd::Stopped);
    let calls = sink.take();
    assert_eq!(calls[calls.len() - 2..], ["settle Finish", "settle Stop"]);
    let warned = warned(&env);
    assert!(
        warned.iter().any(|w| w.contains("did not finish the rows")),
        "{warned:?}"
    );
}

#[tokio::test]
async fn a_cancel_during_the_finish_ends_it_at_once() {
    let query = Query::new();
    let sink = Arc::new(Deferring {
        finish: Answer::Cancels,
        ..Deferring::default()
    });
    query.source.add(rows(&[1])).unwrap();
    let end = sink.available_now(&query).await.unwrap();
    assert_eq!(end, DriveEnd::Cancelled);
    assert_eq!(sink.take().last().unwrap(), "settle Finish");
}

#[tokio::test]
async fn an_error_of_the_settling_fails_the_run() {
    let query = Query::new();
    let sink = Arc::new(Deferring {
        finish: Answer::Fails,
        ..Deferring::default()
    });
    query.source.add(rows(&[1])).unwrap();
    let error = sink.available_now(&query).await.unwrap_err().to_string();
    assert!(error.contains("this settling"), "{error}");
    assert!(matches!(
        query.end(0).await.reason,
        EndReason::Failed { .. }
    ));
}

/// Rows that are in no table yet must not be left behind without a word, and the refused start
/// leaves the checkpoint as it was.
#[tokio::test]
async fn rows_that_wait_for_a_sink_the_query_lost_refuse_the_start() {
    for (id, defers) in [("gone".to_owned(), true), (sink_id().to_string(), false)] {
        let query = Query::new();
        let first = Arc::new(Deferring::default());
        query.source.add(rows(&[1])).unwrap();
        first.available_now(&query).await.unwrap();
        let waiting = format!("sinks/{id}/deferred/a");
        query.root.create(&waiting, b"rows".to_vec()).await.unwrap();
        let before = query.names("log/").await;

        let sink = Arc::new(Deferring {
            defers,
            ..Deferring::default()
        });
        let error = sink.available_now(&query).await.unwrap_err();
        let class = error.error_class().name();
        assert_eq!(class, "KRISHIV_STREAM_SINK_ROWS_DEFERRED", "{error}");
        assert!(error.to_string().contains(&id), "{error}");
        assert!(sink.take().is_empty());
        assert_eq!(query.names("log/").await, before);
    }
}

/// Rows that appear between the first look and the start's generation: the run ends with the same
/// error before its sink is opened, and is recorded as failed.
#[tokio::test]
async fn rows_that_came_before_the_generation_was_taken_refuse_the_run() {
    let query = Query::new();
    let first = Arc::new(Deferring::default());
    query.source.add(rows(&[1])).unwrap();
    first.available_now(&query).await.unwrap();
    let waiting = format!("sinks/{}/deferred/a", sink_id());
    query.root.create(&waiting, b"rows".to_vec()).await.unwrap();
    let before = query.names("log/").await.len();

    // Passes the first look only, as a file that is not there yet does.
    let sink = Arc::new(Deferring {
        defers: true,
        defers_until: Some(1),
        ..Deferring::default()
    });
    let error = sink.available_now(&query).await.unwrap_err();
    let class = error.error_class().name();
    assert_eq!(class, "KRISHIV_STREAM_SINK_ROWS_DEFERRED", "{error}");
    assert!(sink.take().is_empty());
    assert!(query.names("log/").await.len() > before, "no generation");
    // The next start needs no more than a sink that holds rows back.
    first.take();
    let next = Arc::new(Deferring {
        defers: true,
        ..Deferring::default()
    });
    next.available_now(&query).await.unwrap();
}

/// Both tasks are told, though one split feeds only one of them. The epoch that failed before its
/// manifest is replayed, and told again with the same time.
#[tokio::test]
async fn every_task_is_told_each_epoch_before_its_rows() {
    let query = Query::new();
    let sink = Arc::new(Deferring {
        unprepared: Arc::new(AtomicUsize::new(1)),
        ..Deferring::default()
    });
    query.source.add(rows(&[1])).unwrap();
    sink.available_now(&query).await.unwrap_err();
    sink.epochs.lock().unwrap().clear();

    sink.available_now(&query).await.unwrap();
    let told = std::mem::take(&mut *sink.epochs.lock().unwrap());
    for partition in [0, 1] {
        let replayed = (partition, 0, 1_765_000_000_000_000);
        assert!(told.contains(&replayed), "{told:?}");
    }
    assert_eq!(sink.early.load(Ordering::SeqCst), 0);
}

/// The names of the sink's staged files.
async fn staged(query: &Query) -> Vec<String> {
    query.names(&format!("sinks/{}/txns/", sink_id())).await
}

/// The failed group's file is named by the newest manifest: it is there for the commit of the
/// restart, next to a stray file of the older run that is not.
#[tokio::test]
async fn a_restart_keeps_the_files_a_manifest_names_and_deletes_the_others() {
    let query = Query::new();
    let sink = Arc::new(Deferring {
        files: true,
        failing: AtomicUsize::new(1),
        ..Deferring::default()
    });
    query.source.add(rows(&[1])).unwrap();
    sink.available_now(&query).await.unwrap_err();
    let named = staged(&query).await;
    assert_eq!(named.len(), 1, "{named:?}");
    let stray = format!("sinks/{}/txns/g0/e9/0-0", sink_id());
    query.root.create(&stray, b"x".to_vec()).await.unwrap();

    sink.available_now(&query).await.unwrap();
    at(&sink.take(), "commit 0 recovered");
    assert_eq!(staged(&query).await, named);
}

#[tokio::test]
async fn a_file_goes_with_the_last_manifest_that_names_it() {
    let query = Query::new();
    let sink = Arc::new(Deferring {
        files: true,
        ..Deferring::default()
    });
    let keep = [("krishiv.stream.minEpochsToRetain", "1")];
    for value in 0..4 {
        query.source.add(rows(&[value])).unwrap();
        let env = Env::default();
        sink.run(&query, StreamTrigger::AvailableNow, &keep, &env)
            .await
            .unwrap();
    }
    let left = staged(&query).await;
    assert!(left.len() < 4, "no file was deleted: {left:?}");
    assert!(left.iter().any(|f| f.contains("/e3/")), "{left:?}");
}
