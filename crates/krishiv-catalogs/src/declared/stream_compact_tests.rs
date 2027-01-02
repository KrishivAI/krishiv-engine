// SPDX-License-Identifier: Apache-2.0
//! Automatic compaction of the table a streaming query appends to
//! (`krishiv.stream.sink.autoCompact.enabled`), over the loopback REST catalog of `write_tests`:
//! the query goes on whatever becomes of a run, and every row is there once.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::executor::block_on;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::Session;
use krishiv_session::stream::{SinkProgress, StreamingQuery};
use serde_json::Value;

use super::read_tests::{rows, run};
use super::stream_write_tests::{added, assert_evens, evens, session, start, ticks};
use super::write_tests::{At, Fault, Lake, catalog, catalog_of};
use crate::iceberg_rest::test_server::Server;

/// A writable session whose streaming queries compact at five small files.
fn compacting(server: &Server) -> Session {
    let s = session(server, true);
    for (key, value) in [
        ("krishiv.stream.sink.autoCompact.enabled", "true"),
        ("krishiv.iceberg.autoCompact.minFiles", "5"),
    ] {
        s.conf().set(key, value).unwrap();
    }
    s
}

/// The snapshots of the table, oldest first.
fn snapshots(lake: &Mutex<Lake>) -> Vec<Value> {
    let lake = lake.lock().unwrap();
    let mut all = lake.metadata["snapshots"].as_array().unwrap().clone();
    all.sort_by_key(|s| s["sequence-number"].as_i64().unwrap());
    all
}

/// How many automatic compactions are in the table. Each replaces files, never rows, and says
/// nothing of a streaming query's epoch.
fn compactions(lake: &Mutex<Lake>) -> usize {
    let all = snapshots(lake);
    let marked = all
        .iter()
        .map(|s| &s["summary"])
        .filter(|summary| summary["krishiv.auto-compact"] == "true");
    marked
        .inspect(|summary| {
            assert_eq!(summary["operation"], "replace");
            assert!(summary["krishiv.epoch"].is_null(), "{summary}");
        })
        .count()
}

/// Waits until `done`, while `query` runs without an error.
fn wait(query: &StreamingQuery, what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !done() {
        assert!(query.is_active(), "{what}: {:?}", query.exception());
        assert!(Instant::now() < deadline, "{what}: not in time");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Waits for a progress of `query` whose sink is as `done` wants it.
fn wait_for_sink(query: &StreamingQuery, what: &str, done: impl Fn(&SinkProgress) -> bool) {
    wait(query, what, || {
        query.last_progress().is_some_and(|p| done(&p.sink))
    });
}

#[test]
fn a_query_compacts_its_table_while_it_runs() {
    let (dir, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = compacting(&server);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
    wait_for_sink(&query, "two compactions", |sink| {
        sink.compactions >= 2 && sink.compacted_bytes > 0
    });
    // Each run is a query of its own that names its cause.
    let listed = rows(
        &s,
        "SELECT 0L, query_text FROM system.queries \
         WHERE query_text LIKE 'automatic compaction of%'",
    );
    let cause = format!("for streaming query {}", query.id());
    assert!(listed.len() >= 2, "{listed:?}");
    for (_, text) in &listed {
        assert!(text.ends_with(&cause) && text.contains("`t`"), "{text}");
    }
    block_on(query.stop()).unwrap();
    assert!(query.exception().is_none());
    assert!(compactions(&lake) >= 2);
    let first = added(&s, None, 1);
    assert_evens(&first);

    // The search for the newest epoch walks past the compactions: a restart repeats nothing.
    let before = compactions(&lake);
    let s = compacting(&server);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
    wait(&query, "a compaction after the restart", || {
        compactions(&lake) > before
    });
    added(&s, Some(&query), first.len() + 5);
    block_on(query.stop()).unwrap();
    assert_evens(&added(&s, None, first.len() + 5));
}

#[test]
fn a_query_of_the_spark_api_compacts_nothing_by_default() {
    let (dir, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = session(&server, true);
    for (key, value) in [
        // The switch of batch writes is not the streams'.
        ("krishiv.iceberg.autoCompact.enabled", "true"),
        ("krishiv.iceberg.autoCompact.minFiles", "5"),
    ] {
        s.conf().set(key, value).unwrap();
    }
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
    added(&s, Some(&query), 30);
    block_on(query.stop()).unwrap();
    assert_eq!(compactions(&lake), 0);
    let sink = query.last_progress().unwrap().sink;
    assert_eq!(
        (sink.compactions, sink.compactions_failed),
        (0, 0),
        "{sink:?}"
    );
}

/// The catalog refuses a run's commit, or applies it and loses the answer: the query goes on, a
/// later run succeeds, and a restart finds each row once.
#[test]
fn a_run_without_a_good_answer_ends_no_query() {
    for fault in [Fault::RefusedWithClass, Fault::LostAfterApply] {
        let (dir, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let table = write_table(dir.path()).unwrap();
        let (server, lake) = catalog(&table, &[]);
        lake.lock().unwrap().answer_compactions_with(&[fault]);
        let s = compacting(&server);
        let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
        wait(&query, "the fault", || {
            lake.lock().unwrap().compaction_answers_left() == 0
        });
        let refused = matches!(fault, Fault::RefusedWithClass);
        if refused {
            wait_for_sink(&query, "a failed run", |sink| sink.compactions_failed == 1);
        }
        wait_for_sink(&query, "a later run", |sink| sink.compactions >= 1);
        let rows_then = added(&s, Some(&query), 1).len();
        added(&s, Some(&query), rows_then + 5);
        block_on(query.stop()).unwrap();
        assert!(query.exception().is_none(), "{fault:?}");
        let first = added(&s, None, 1);
        assert_evens(&first);

        let s = compacting(&server);
        let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
        added(&s, Some(&query), first.len() + 5);
        block_on(query.stop()).unwrap();
        assert_evens(&added(&s, None, first.len() + 5));
    }
}

/// Another writer deletes rows while the query appends and compacts. Its statement may lose the
/// race and say so; once it succeeded, no compaction brings the rows back.
#[test]
fn a_deleted_row_stays_deleted() {
    let (dir, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = compacting(&server);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
    wait(&query, "a compaction", || compactions(&lake) > 0);
    // A process of its own: nothing of the query's runs is known to it.
    let other = session(&server, true);
    for id in [1, 2, 3] {
        let delete = format!("DELETE FROM lake.db.t WHERE id = {id}");
        wait(&query, &delete, || run(&other, &delete).is_ok());
    }
    let then = compactions(&lake);
    wait(&query, "a compaction after the deletes", || {
        compactions(&lake) > then
    });
    block_on(query.stop()).unwrap();
    assert!(query.exception().is_none());
    // `assert_evens` refuses the rows 1 to 3.
    assert_evens(&rows(
        &session(&server, false),
        "SELECT id, name FROM lake.db.t",
    ));
}

/// Many epochs: the table holds what a batch query gives, in files whose number stays bounded.
#[test]
fn the_files_of_a_long_query_stay_bounded() {
    const EPOCHS: u64 = 150;
    let (dir, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = compacting(&server);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
    let deadline = Instant::now() + Duration::from_secs(300);
    while query.last_progress().is_none_or(|p| p.batch_id < EPOCHS) {
        assert!(query.is_active(), "{:?}", query.exception());
        assert!(Instant::now() < deadline, "not in time");
        std::thread::sleep(Duration::from_millis(50));
    }
    block_on(query.stop()).unwrap();
    let all = added(&s, None, 300);
    assert_evens(&all);
    // The appends alone made more than one file an epoch.
    let files = |s: &Value| -> u64 {
        let total = s["summary"]["total-data-files"].as_str();
        total.unwrap().parse().unwrap()
    };
    let last = snapshots(&lake).last().map(files).unwrap();
    let sink = query.last_progress().unwrap().sink;
    assert!(compactions(&lake) > 0, "{sink:?}");
    assert!(last < EPOCHS / 2, "{last} files after {EPOCHS} epochs");
}

/// The catalog and the checkpoint location of [`child_query`].
const CHILD_CATALOG: &str = "KRISHIV_TEST_COMPACT_CATALOG";
const CHILD_CHECKPOINT: &str = "KRISHIV_TEST_COMPACT_CHECKPOINT";

/// Not a test of its own: the query in a process of its own, for the test that kills it.
#[test]
#[ignore = "the child process of another test"]
fn child_query() {
    let (Ok(base), Ok(checkpoint)) = (
        std::env::var(CHILD_CATALOG),
        std::env::var(CHILD_CHECKPOINT),
    ) else {
        return;
    };
    let server = Server {
        base,
        seen: Arc::default(),
    };
    let s = compacting(&server);
    let query = start(&evens(&s), Path::new(&checkpoint), "lake.db.t", &[]).unwrap();
    block_on(query.await_termination()).unwrap();
}

/// A process that runs [`child_query`], killed at the latest when the test ends.
struct Killed(Child);

impl Killed {
    fn spawn(server: &Server, checkpoint: &Path) -> Self {
        let (_, module) = module_path!().split_once("::").unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", &format!("{module}::child_query")])
            .env(CHILD_CATALOG, &server.base)
            .env(CHILD_CHECKPOINT, checkpoint)
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        Self(child)
    }

    /// Kills the process, which must be running still.
    fn kill(mut self) {
        assert!(self.0.try_wait().unwrap().is_none(), "the child ended");
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The process dies while its compaction is staged but not committed, just after the commit and
/// before the answer, and at other moments of a run: a restart finds the sink's mark, each row is
/// there once, and the table is compacted again.
#[test]
fn a_process_killed_during_a_run_loses_and_repeats_nothing() {
    let (dir, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let reader = || session(&server, false);
    let mut written = 0;
    for at in [At::Compaction, At::Compacted] {
        let (reached, go_on) = lake.lock().unwrap().hold(at);
        if at == At::Compaction {
            // The commit of the dead process never lands.
            let refused = [Fault::RefusedWithClass];
            lake.lock().unwrap().answer_compactions_with(&refused);
        }
        let before = compactions(&lake);
        let child = Killed::spawn(&server, checkpoint.path());
        reached.recv_timeout(Duration::from_secs(60)).unwrap();
        child.kill();
        let landed = compactions(&lake) - before;
        assert_eq!(landed, usize::from(at == At::Compacted), "{at:?}");
        go_on.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        while lake.lock().unwrap().compaction_answers_left() > 0 {
            assert!(
                Instant::now() < deadline,
                "the held commit was not answered"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        let rows = added(&reader(), None, written + 1);
        assert_evens(&rows);
        written = rows.len();
    }
    for round in 0..6_u64 {
        let before = compactions(&lake);
        let child = Killed::spawn(&server, checkpoint.path());
        let deadline = Instant::now() + Duration::from_secs(60);
        while compactions(&lake) == before {
            assert!(Instant::now() < deadline, "no compaction in time");
            std::thread::sleep(Duration::from_millis(2));
        }
        // Each kill comes at another moment of the next epochs and runs.
        std::thread::sleep(Duration::from_millis(round * 13));
        child.kill();
        let rows = added(&reader(), None, written + 1);
        assert_evens(&rows);
        written = rows.len();
    }

    let s = compacting(&server);
    let before = compactions(&lake);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
    wait(&query, "a compaction after the kills", || {
        compactions(&lake) > before
    });
    added(&s, Some(&query), written + 5);
    block_on(query.stop()).unwrap();
    assert!(query.exception().is_none());
    assert_evens(&added(&reader(), None, written + 5));
}

/// The sink of many tables: all become due in the same epochs, one run goes at a time, and every
/// table gets its turn. Each row is once in the table it names, also after a restart.
#[test]
fn a_query_compacts_every_table_its_rows_name() {
    const TABLES: [&str; 4] = ["t", "u", "v", "w"];
    let dirs = TABLES.map(|_| tempfile::tempdir().unwrap());
    let written = dirs.each_ref().map(|dir| write_table(dir.path()).unwrap());
    let tables: Vec<_> = TABLES.into_iter().zip(&written).collect();
    let (server, lakes) = catalog_of(&tables);
    let checkpoint = tempfile::tempdir().unwrap();
    let mut seen = [0; 4];
    for _ in 0..2 {
        let s = compacting(&server);
        let query = route(&s, checkpoint.path());
        let before: Vec<usize> = lakes.iter().map(|lake| compactions(lake)).collect();
        wait(&query, "two compactions of every table", || {
            lakes
                .iter()
                .zip(&before)
                .all(|(lake, before)| compactions(lake) >= before + 2)
        });
        block_on(query.stop()).unwrap();
        assert!(query.exception().is_none(), "{:?}", query.exception());
        assert_one_at_a_time(&s);
        for (i, table) in TABLES.into_iter().enumerate() {
            let mut found = rows(&s, &format!("SELECT id, name FROM lake.db.{table}"));
            // The rows from before the query have smaller ids.
            found.retain(|(id, _)| *id >= 100);
            found.sort();
            let expected: Vec<(i64, String)> = (i64::try_from(i).unwrap()..)
                .step_by(TABLES.len())
                .take(found.len())
                .map(|v| (v + 100, format!("n{v}")))
                .collect();
            assert_eq!(found, expected, "{table}");
            assert!(found.len() > seen[i], "{table}: nothing new");
            seen[i] = found.len();
        }
    }
}

/// Starts a query that spreads its rows over the tables `t`, `u`, `v` and `w`.
fn route(s: &Session, checkpoint: &Path) -> StreamingQuery {
    let df = ticks(s)
        .select_expr([
            "substring('tuvw', CAST(value % 4 AS INT) + 1, 1) AS target",
            "coalesce(value, 0L) + 100 AS id",
            "concat('n', value) AS name",
        ])
        .unwrap();
    let writer = df
        .write_stream()
        .format("iceberg")
        .option("checkpointLocation", checkpoint.to_str().unwrap())
        .option("dynamicTableColumn", "target")
        .option("dynamicNamespace", "lake.db")
        .option("dynamicCreateTables", "false")
        .option("dynamicEvolve", "none");
    block_on(writer.start()).unwrap()
}

/// No automatic compaction of the session's process began before the one before it had ended.
fn assert_one_at_a_time(s: &Session) {
    let runs = rows(
        s,
        "SELECT unix_micros(started_at), CAST(unix_micros(ended_at) AS STRING) FROM system.queries \
         WHERE query_text LIKE 'automatic compaction of%' AND ended_at IS NOT NULL \
         ORDER BY started_at",
    );
    assert!(runs.len() >= 8, "{runs:?}");
    for pair in runs.windows(2) {
        let ended: i64 = pair[0].1.parse().unwrap();
        assert!(pair[1].0 >= ended, "two runs at once: {pair:?}");
    }
}

/// Not a check but a measurement, for a quiet machine: how long the epochs of a query take with
/// automatic compaction and without, in turns.
#[test]
#[ignore = "a measurement: run it alone, in a release build, with --nocapture"]
fn epoch_time_with_and_without_compaction() {
    const EPOCHS: u64 = 400;
    let mut times = [Vec::new(), Vec::new()];
    for on in [false, true, true, false] {
        let (dir, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let table = write_table(dir.path()).unwrap();
        let (server, lake) = catalog(&table, &[]);
        let s = compacting(&server);
        for (key, value) in [
            (
                "krishiv.stream.sink.autoCompact.enabled",
                if on { "true" } else { "false" },
            ),
            ("krishiv.iceberg.autoCompact.minFiles", "50"),
            ("spark.sql.streaming.numRecentProgressUpdates", "1000"),
        ] {
            s.conf().set(key, value).unwrap();
        }
        let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(600);
        while query.last_progress().is_none_or(|p| p.batch_id < EPOCHS) {
            assert!(query.is_active(), "{:?}", query.exception());
            assert!(Instant::now() < deadline, "not in time");
            std::thread::sleep(Duration::from_millis(50));
        }
        block_on(query.stop()).unwrap();
        assert_eq!(compactions(&lake) > 0, on);
        let progress = query.recent_progress();
        // The first epochs also open the files and the table.
        let epochs = progress.iter().filter(|p| p.batch_id >= 10);
        times[usize::from(on)].extend(epochs.map(|p| p.batch_duration_ms));
    }
    for (name, mut times) in ["without", "with"].into_iter().zip(times) {
        times.sort_unstable();
        let at = |percent: usize| times[(times.len() - 1) * percent / 100];
        println!(
            "{name} compaction: {} epochs, p50 {} ms, p90 {} ms, p99 {} ms, longest {} ms",
            times.len(),
            at(50),
            at(90),
            at(99),
            at(100)
        );
    }
}
