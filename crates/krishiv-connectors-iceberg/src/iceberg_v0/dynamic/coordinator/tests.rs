// SPDX-License-Identifier: Apache-2.0
//! Tests of a run's calls over the committer's table in a catalog in memory.

use std::sync::atomic::Ordering;
use std::time::Duration;

use super::super::committer::tests::{Setup, key, sink_id, snapshot};
use super::super::intent::Floor;
use super::*;

fn coordinator(setup: &Setup) -> Coordinator {
    Coordinator::new(setup.world.env.rt.handle().clone())
}

fn opened(setup: &Setup, generation: u32) -> Coordinator {
    let sink = coordinator(setup);
    setup
        .run(sink.open(setup.parts(generation), generation > 1))
        .unwrap();
    sink
}

/// Commits group `epoch` with a file of its own, and closes it.
fn commit(setup: &Setup, sink: &Coordinator, epoch: u64) {
    let txns = vec![setup.txn(0, epoch, setup.world.files(epoch))];
    setup.run(sink.commit(key(epoch, false), txns)).unwrap();
    setup.closed.0.store(epoch + 1, Ordering::SeqCst);
}

fn down(setup: &Setup, down: bool) {
    setup.world.catalog.down.store(down, Ordering::SeqCst);
}

fn floor(setup: &Setup) -> Option<Floor> {
    setup.run(setup.records.intents()).unwrap().proven_floor()
}

#[test]
fn a_sink_is_opened_once_and_before_its_first_use() {
    let setup = Setup::new();
    let sink = coordinator(&setup);
    let early = setup.run(sink.commit(key(1, false), Vec::new()));
    assert!(early.unwrap_err().to_string().contains("before it is open"));
    assert!(sink.background().is_none());
    assert_eq!(sink.metrics()["deferredTables"], "0");
    assert_eq!(setup.run(sink.settle(Settle::Stop)).unwrap(), [""; 0]);

    setup.run(sink.open(setup.parts(1), false)).unwrap();
    let again = setup.run(sink.open(setup.parts(1), false));
    assert!(again.unwrap_err().to_string().contains("opened twice"));
}

#[test]
fn a_group_of_another_query_is_refused() {
    let setup = Setup::new();
    let sink = opened(&setup, 1);
    let mut other = key(1, false);
    other.query_id = QueryId(6);
    let refused = setup.run(sink.commit(other, Vec::new())).unwrap_err();
    assert!(refused.to_string().contains("open for another id"));
    let aborted = setup.run(sink.abort(QueryId(5), &sink_id(), Vec::new()));
    aborted.unwrap();
}

#[test]
fn only_a_sink_without_an_earlier_entry_says_that_nothing_was_tried() {
    let setup = Setup::new();
    let sink = coordinator(&setup);
    setup.run(sink.open(setup.parts(1), true)).unwrap();
    assert_eq!(floor(&setup), None);
    let sink = coordinator(&setup);
    setup.run(sink.open(setup.parts(2), false)).unwrap();
    assert_eq!(floor(&setup), Some(Floor::Start));
}

#[test]
fn a_closed_group_lets_older_intents_go() {
    let setup = Setup::new();
    let sink = opened(&setup, 1);
    commit(&setup, &sink, 1);
    commit(&setup, &sink, 2);
    let last = key(2, false);
    setup.run(sink.closed(&last, EpochId(3))).unwrap();
    let intents = setup.run(setup.records.intents()).unwrap();
    assert!(intents.records.is_empty());
}

#[test]
fn the_background_brings_a_table_of_an_earlier_run_up_to_date() {
    let setup = Setup::new();
    down(&setup, true);
    commit(&setup, &opened(&setup, 1), 1);
    down(&setup, false);

    let sink = opened(&setup, 2);
    assert_eq!(sink.metrics()["oldestDeferredTable"], "db.t");
    let background = sink.background().unwrap();
    assert!(sink.background().is_none());
    setup.run(async {
        let caught_up = Box::pin(async {
            while sink.metrics()["deferredTables"] != "0" {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        });
        // The background work goes on, so the other side ends first.
        let ended = select(background, caught_up);
        let ended = tokio::time::timeout(Duration::from_secs(60), ended).await;
        assert!(matches!(ended.unwrap(), futures::future::Either::Right(_)));
    });
    assert_eq!(setup.world.catalog.history(), [snapshot(1, "20")]);
}

#[test]
fn a_commit_wakes_the_background_and_a_table_past_its_limit_ends_it() {
    let setup = Setup::new();
    let sink = opened(&setup, 1);
    let background = sink.background().unwrap();
    let background = setup.world.env.rt.spawn(background);
    down(&setup, true);
    commit(&setup, &sink, 1);
    let ended = async { tokio::time::timeout(Duration::from_secs(60), background).await };
    let error = setup.run(ended).unwrap().unwrap().unwrap_err();
    assert!(error.to_string().contains("db.t"), "{error}");
}

#[test]
fn a_stop_names_the_tables_that_wait_and_a_finish_waits_for_them() {
    let setup = Setup::new();
    let sink = opened(&setup, 1);
    down(&setup, true);
    commit(&setup, &sink, 1);
    let left = setup.run(sink.settle(Settle::Stop)).unwrap();
    assert_eq!(left, ["db.t"]);

    down(&setup, false);
    let left = setup.run(sink.settle(Settle::Finish)).unwrap();
    assert_eq!(left, [""; 0]);
    assert_eq!(setup.world.catalog.history(), [snapshot(1, "20")]);
}

#[test]
fn work_that_is_dropped_ends() {
    let setup = Setup::new();
    let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
    let work = spawned(setup.world.env.rt.handle(), async move {
        let _held = sender;
        std::future::pending::<Result<()>>().await
    });
    setup.run(async {
        let short = tokio::time::timeout(Duration::from_millis(20), work).await;
        assert!(short.is_err());
        // The task's half of the channel is gone.
        let gone = tokio::time::timeout(Duration::from_secs(60), receiver).await;
        assert!(gone.unwrap().is_err());
    });
}
