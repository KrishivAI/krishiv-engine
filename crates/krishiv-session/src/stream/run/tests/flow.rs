// SPDX-License-Identifier: Apache-2.0
//! Queries that are flows of a pipeline run (writer-token run-path design, section 4): two servers with one checkpoint,
//! and what each server's run says of its flow.

use std::sync::mpsc;

use super::*;
use crate::pipelines::RunWriter;
use crate::pipelines::run_record::{EntryWrite, FlowRun};
use crate::pipelines::store::runs::tests::{finish_in, run_in, run_now};
use crate::pipelines::{RunStatus, flow_start::FlowStart};
use crate::stream::registry::{run_elsewhere, waiting_for};
use crate::stream::within;

/// Far more than any wait here needs: a test that would wait for ever fails instead.
const LIMIT: Duration = Duration::from_secs(60);

/// A server with a run of its own copy of the pipeline.
struct Server {
    _dir: tempfile::TempDir,
    session: Session,
}

impl Server {
    fn new(token: u64, request: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let session = session(&dir, &[]);
        let writer = RunWriter {
            token,
            scope: "p".to_owned(),
            request_id: request.to_owned(),
        };
        run_in(&session, Some(writer));
        Self { _dir: dir, session }
    }

    /// Starts `new` as the flow `f` of the run.
    fn start_here(&self, mut new: Starting) -> Result<StreamingQuery, KrishivError> {
        let run = run_now(&self.session);
        new.flow = Some(FlowStart::new(&self.session, &run, "f".to_owned())?);
        block_on(within(LIMIT, start(&self.session.state, new)))?.expect("the start did not return")
    }

    /// Starts `new` as [`Self::start_here`] does. The other servers of a test do not see the query: in one process a
    /// start with the same checkpoint would stop it, and never come to the log's checks.
    fn start(&self, new: Starting) -> Result<StreamingQuery, KrishivError> {
        let query = self.start_here(new)?;
        run_elsewhere(&query);
        Ok(query)
    }

    /// Runs `new` to its end.
    fn run(&self, new: Starting) -> Result<(), KrishivError> {
        ended(&self.start(new)?)
    }

    fn flow(&self) -> FlowRun {
        let run = run_now(&self.session);
        assert_eq!(run.flows.len(), 1);
        run.flows[0].clone()
    }
}

/// The end of `query`, which comes by itself.
fn ended(query: &StreamingQuery) -> Result<(), KrishivError> {
    let end = block_on(query.await_termination_timeout(LIMIT))?;
    assert!(end, "the query did not end");
    Ok(())
}

/// A source with one batch per value, so that two servers count the same offsets.
fn batches(values: &[i64]) -> Arc<MemorySource> {
    let all = source(&values[..1]);
    for value in &values[1..] {
        add(&all, *value);
    }
    all
}

fn add(source: &MemorySource, value: i64) {
    let column = Arc::new(Int64Array::from(vec![value]));
    let batch = RecordBatch::try_new(schema(), vec![column]).unwrap();
    source.add(batch).unwrap();
}

/// The numbers of the entries in the checkpoint's log.
fn entries(location: &tempfile::TempDir) -> usize {
    std::fs::read_dir(location.path().join("log"))
        .unwrap()
        .count()
}

/// Checks that `error` refused a start.
fn fenced(error: &KrishivError) {
    let text = format!("{error} {error:?}");
    assert!(text.contains("KRISHIV_STREAM_WRITER_FENCED"), "{text}");
}

/// Checks that `error` ended the query and quotes `cause`.
fn stopped_by(error: &KrishivError, cause: &str) {
    assert_eq!(error.error_class().name(), "STREAM_FAILED", "{error}");
    assert!(error.to_string().contains(cause), "{error}");
}

#[test]
fn a_flow_records_its_entry_and_what_its_sink_enforces() {
    let location = tempfile::tempdir().unwrap();
    let server = Server::new(1, "q1");
    let seen = Seen::default();
    let now = StreamTrigger::AvailableNow;
    let new = starting(batches(&[1]), now, at(&location), &seen, None);
    server.run(new).unwrap();
    assert_eq!(*seen.lock().unwrap(), [(0, vec![1])]);
    let flow = server.flow();
    assert_eq!(
        (flow.entry, flow.start_slot),
        (EntryWrite::Written, Some(0))
    );
    assert!(flow.checkpoint_enforced);
    // The whole location, so that the checkpoint can be opened from the record alone.
    let recorded = format!("file:{}", location.path().display());
    assert_eq!(flow.checkpoint_root, recorded);
    // A user's function cannot refuse an older writer, so neither does the run.
    assert_eq!(flow.sinks.values().copied().collect::<Vec<_>>(), [false]);
    assert!(!run_now(&server.session).is_enforced([]));
    finish_in(&server.session, RunStatus::Succeeded);
    assert!(run_now(&server.session).ended_by.is_some());
}

#[test]
fn a_newer_run_on_another_server_stops_the_older_ones_next_epoch() {
    let location = tempfile::tempdir().unwrap();
    let seen = Seen::default();
    let old = Server::new(1, "q1");
    // Each server reads through a source of its own, so the test says who sees a row first.
    let old_rows = batches(&[1]);
    let new = starting(
        Arc::clone(&old_rows),
        EVERY_10_MS,
        at(&location),
        &seen,
        None,
    );
    let query = old.start(new).unwrap();
    block_on(query.process_all_available()).unwrap();

    let newer = Server::new(2, "q2");
    let now = StreamTrigger::AvailableNow;
    let new = starting(batches(&[1, 2]), now, at(&location), &seen, None);
    newer.run(new).unwrap();
    assert_eq!(newer.flow().entry, EntryWrite::Written);

    add(&old_rows, 2);
    // The older run's first write of the epoch is its record, whose name the newer one took.
    let taken = "[CONCURRENT_STREAM_LOG_UPDATE] Concurrent update to the log. Multiple streaming jobs detected for \
                 epochs/1.json.";
    stopped_by(&ended(&query).unwrap_err(), taken);
    assert_eq!(*seen.lock().unwrap(), [(0, vec![1]), (1, vec![2])]);
    assert_eq!(old.flow().start_slot, Some(0));
}

/// The older run has given epoch 1 to its sink and not written the checkpoint when the newer run starts. The newer run
/// gives the same rows under the same id, and the older run's checkpoint is refused.
#[test]
fn a_run_replaced_between_its_commit_and_its_checkpoint_saves_nothing() {
    let location = tempfile::tempdir().unwrap();
    let seen = Seen::default();
    let old = Server::new(1, "q1");
    let mut new = starting(batches(&[1]), EVERY_10_MS, at(&location), &seen, None);
    let (committed, inside) = mpsc::channel();
    let (go, wait) = mpsc::channel::<()>();
    let wait = Mutex::new(wait);
    new.sink = Box::new(move |_, _| {
        Ok(Arc::new(ForeachBatchSink::new(
            SinkId::default_single(),
            Arc::new(move |batch, _: &[RecordBatch]| {
                committed.send(batch).unwrap();
                // Ends when the test lets go, also by a failed assertion.
                let _gone = wait.lock().unwrap().recv();
                Ok(())
            }),
        )))
    });
    let query = old.start(new).unwrap();
    assert_eq!(inside.recv_timeout(LIMIT).unwrap(), 0);

    let newer = Server::new(2, "q2");
    let now = StreamTrigger::AvailableNow;
    let new = starting(batches(&[1]), now, at(&location), &seen, None);
    newer.run(new).unwrap();
    let after = entries(&location);
    go.send(()).unwrap();
    // The text of `KRISHIV_STREAM_WRITER_FENCED.REPLACED`: a query's failure quotes a Krishiv class without its name.
    let replaced = "replaced this run, which has the token 1.";
    stopped_by(&ended(&query).unwrap_err(), replaced);
    assert_eq!(*seen.lock().unwrap(), [(0, vec![1])]);
    assert_eq!(entries(&location), after, "the older run added an entry");
}

#[test]
fn another_request_with_the_same_token_and_a_lower_token_write_nothing() {
    let location = tempfile::tempdir().unwrap();
    let seen = Seen::default();
    let flow_of = |values: &[i64]| {
        let now = StreamTrigger::AvailableNow;
        starting(batches(values), now, at(&location), &seen, None)
    };
    Server::new(2, "q1").run(flow_of(&[1])).unwrap();
    let before = entries(&location);
    for (token, request) in [(2, "q2"), (1, "q3")] {
        let server = Server::new(token, request);
        fenced(&server.run(flow_of(&[1, 2])).unwrap_err());
        let flow = server.flow();
        assert_eq!(
            (flow.entry, flow.start_slot),
            (EntryWrite::NotWritten, None)
        );
        assert!(!flow.checkpoint_enforced);
    }
    assert_eq!(entries(&location), before);
    assert_eq!(*seen.lock().unwrap(), [(0, vec![1])]);
}

/// A start stops the active query with its checkpoint in this process, but only if the log would take the start.
#[test]
fn a_refused_start_leaves_the_active_query_running() {
    let location = tempfile::tempdir().unwrap();
    let seen = Seen::default();
    let rows = batches(&[1]);
    let flow_of = |rows: &Arc<MemorySource>| {
        starting(Arc::clone(rows), EVERY_10_MS, at(&location), &seen, None)
    };
    // Kept to the end: a query ends with its session.
    let older = Server::new(2, "q1");
    let first = older.start_here(flow_of(&rows)).unwrap();
    block_on(first.process_all_available()).unwrap();
    assert!(first.is_active());
    for (token, request) in [(2, "q2"), (1, "q3")] {
        let server = Server::new(token, request);
        fenced(&server.start_here(flow_of(&batches(&[1]))).unwrap_err());
    }
    assert!(first.is_active());
    add(&rows, 2);
    block_on(first.process_all_available()).unwrap();
    assert_eq!(*seen.lock().unwrap(), [(0, vec![1]), (1, vec![2])]);

    let newer = Server::new(3, "q4");
    let second = newer.start_here(flow_of(&batches(&[1, 2]))).unwrap();
    assert!(!first.is_active() && second.is_active());
    block_on(second.stop()).unwrap();
}

/// The newer run is active and has not written its start entry when an older request starts here: the log cannot refuse
/// the older one yet.
#[test]
fn a_lower_token_leaves_a_query_that_is_still_starting() {
    let location = tempfile::tempdir().unwrap();
    let seen = Seen::default();
    let (newer, older) = (Server::new(2, "q2"), Server::new(1, "q1"));
    let mut new = starting(batches(&[1]), EVERY_10_MS, at(&location), &seen, None);
    let sink = std::mem::replace(&mut new.sink, Box::new(|_, _| unreachable!()));
    let (opening, inside) = mpsc::channel();
    let (go, wait) = mpsc::channel::<()>();
    new.sink = Box::new(move |launch, run| {
        opening.send(()).unwrap();
        let _gone = wait.recv();
        sink(launch, run)
    });
    let stale = starting(batches(&[1]), EVERY_10_MS, at(&location), &seen, None);
    std::thread::scope(|threads| {
        let first = threads.spawn(|| newer.start_here(new));
        inside.recv_timeout(LIMIT).unwrap();
        let second = threads.spawn(|| older.start_here(stale));
        // The first start waits for its query. Once the second one waits for it too, it either let the first go on, or
        // asked it to stop, which fails below.
        let late = std::time::Instant::now() + LIMIT;
        while waiting_for(&newer.session.state) < 2 {
            assert!(std::time::Instant::now() < late, "the second did not wait");
            std::thread::yield_now();
        }
        go.send(()).unwrap();
        let first = first.join().unwrap().unwrap();
        fenced(&second.join().unwrap().unwrap_err());
        assert!(first.is_active());
        block_on(first.stop()).unwrap();
    });
}

#[test]
fn a_flow_that_cannot_make_its_sink_leaves_no_doubt() {
    let location = tempfile::tempdir().unwrap();
    let server = Server::new(1, "q1");
    let mut new = starting(
        batches(&[1]),
        StreamTrigger::AvailableNow,
        at(&location),
        &Seen::default(),
        None,
    );
    new.sink = Box::new(|_, _| Err(internal("no sink".to_string())));
    server.run(new).unwrap_err();
    finish_in(&server.session, RunStatus::Failed);
    let run = run_now(&server.session);
    assert!(run.flows.is_empty(), "the flow never came to its start");
    assert!(run.ended_by.is_some());
}
