// SPDX-License-Identifier: Apache-2.0
//! Automatic compaction of the table a streaming query appends to
//! (`krishiv.stream.sink.autoCompact.enabled`), over the loopback REST catalog of `write_tests`:
//! the query goes on whatever becomes of a run, and every row is there once.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::sync::Mutex;
use std::time::{Duration, Instant};

use futures::executor::block_on;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::Session;
use krishiv_session::stream::{SinkProgress, StreamingQuery};
use serde_json::Value;

use super::read_tests::{rows, run};
use super::stream_write_tests::{added, assert_evens, evens, session, start};
use super::write_tests::{Fault, Lake, catalog};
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
