// SPDX-License-Identifier: Apache-2.0
//! The lake-commit group's early close (S0 §2.5, §5.4 step 4) and the idle wait (S4 §2) on the
//! real loop.

use futures::FutureExt;

use super::*;

/// Runs `epochs` epochs with new data under `commit_every`; the group of the last is left open.
async fn with_open_group<'a>(
    io: &'a FakeIo,
    store: &'a MemoryCheckpointStore,
    commit_every: u32,
    epochs: u8,
) -> EpochBatchedLoop<'a> {
    let mut cfg = config(WriterId([7; 16]));
    cfg.commit_every = commit_every;
    let mut run = new_loop_with(io, store, cfg);
    for n in 0..epochs {
        io.end.store(5 + 4 * n, Ordering::SeqCst);
        let ran = run.run_epoch(i64::from(n), &[]).await;
        assert_eq!(ran.ok(), Some(EpochOutcome::Ran(EpochId(u64::from(n)))));
    }
    run
}

/// A triggered run's end commits the open group at its newest durable epoch, once.
#[tokio::test]
async fn closing_the_group_commits_its_prepared_transactions_and_writes_its_marker() {
    for (every, epochs) in [(2, 1), (3, 2)] {
        let io = FakeIo::new(5);
        let store = MemoryCheckpointStore::new();
        let mut run = with_open_group(&io, &store, every, epochs).await;
        let last = EpochId(u64::from(epochs) - 1);
        assert_eq!(io.writer.commits.load(Ordering::SeqCst), 0);
        assert!(store.get(&marker_path(last)).is_none());
        assert_eq!(
            run.close_group().await.ok(),
            Some(Some(())),
            "every {every}"
        );
        assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
        let marker = store.get(&marker_path(last));
        assert!(marker.is_some(), "every {every}: marker of {}", last.0);
        // Nothing is open now: a second close writes nothing.
        assert_eq!(run.close_group().await.ok(), Some(Some(())));
        assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
        // The loop goes on after a close.
        io.end.store(20, Ordering::SeqCst);
        let next = run.run_epoch(100, &[]).await;
        assert_eq!(
            next.ok(),
            Some(EpochOutcome::Ran(EpochId(u64::from(epochs))))
        );
    }
}

/// A group closed by its count leaves nothing for the end to commit.
#[tokio::test]
async fn a_full_group_is_committed_by_its_count_and_the_close_writes_nothing() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = with_open_group(&io, &store, 2, 2).await;
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
    assert_eq!(run.close_group().await.ok(), Some(Some(())));
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
}

/// S0 §5.4 step 4: a restart whose durable epochs after the last marker form an open group
/// closes it at the newest durable epoch, even when the restart cuts no new data.
#[tokio::test]
async fn a_restarts_open_group_is_closed_at_its_newest_durable_epoch() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    drop(with_open_group(&io, &store, 3, 2).await);
    assert!(store.get(&marker_path(EpochId(1))).is_none());
    let mut cfg = config(WriterId([8; 16]));
    cfg.commit_every = 3;
    let resumed = new_loop_with(&io, &store, cfg).resume(Resume {
        records: stored_records(&store, 10),
        durable: Some(EpochId(1)),
        manifests: BTreeMap::from([
            (EpochId(0), Offsets::from([(split(), off(5))])),
            (EpochId(1), Offsets::from([(split(), off(9))])),
        ]),
        ended_splits: BTreeSet::new(),
        cuts: Vec::new(),
        ..Resume::default()
    });
    let Ok(mut run) = resumed else {
        panic!("resume");
    };
    // No new data: the epoch cuts nothing, and the end still closes the group.
    assert_eq!(
        run.run_epoch(50, &[]).await.ok(),
        Some(EpochOutcome::NoData)
    );
    assert_eq!(run.close_group().await.ok(), Some(Some(())));
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
    let marker = store.get(&marker_path(EpochId(1)));
    assert!(marker.is_some());
    // The source is told the closed group's positions, from the restored manifests (S0 §6.1).
    assert_eq!(told(&io), [(1, Some(off(9)))]);
}

/// A `Stop` read during a restart's first wait ends the wait and commits the group the last run
/// left open, whose epochs this process did not run.
#[tokio::test]
async fn a_stop_during_a_restarts_wait_commits_the_open_group() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    drop(with_open_group(&io, &store, 3, 2).await);
    let mut cfg = config(WriterId([8; 16]));
    cfg.commit_every = 3;
    let resumed = new_loop_with(&io, &store, cfg).resume(Resume {
        records: stored_records(&store, 10),
        durable: Some(EpochId(1)),
        ended_splits: BTreeSet::new(),
        cuts: Vec::new(),
        ..Resume::default()
    });
    let Ok(mut run) = resumed else {
        panic!("resume");
    };
    assert!(io.tx.send(CoordinatorEvent::Stop).is_ok());
    let waited = run.idle(futures::future::pending().boxed()).await;
    assert_eq!(waited.ok(), Some(Some(())));
    assert!(run.stop_requested());
    // A later wait ends at once.
    let again = run.idle(futures::future::pending().boxed()).await;
    assert_eq!(again.ok(), Some(Some(())));
    assert_eq!(run.stop().await.ok(), Some(EpochOutcome::Stopped));
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
    assert!(store.get(&marker_path(EpochId(1))).is_some());
}

/// A restart after the last marker has nothing open.
#[tokio::test]
async fn a_restart_at_its_last_marker_has_no_group_to_close() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    drop(with_open_group(&io, &store, 1, 1).await);
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
    let resumed = new_loop_with(&io, &store, config(WriterId([8; 16]))).resume(Resume {
        records: stored_records(&store, 10),
        durable: Some(EpochId(0)),
        ended_splits: BTreeSet::new(),
        cuts: Vec::new(),
        committed: Some(EpochId(0)),
        ..Resume::default()
    });
    let Ok(mut run) = resumed else {
        panic!("resume");
    };
    assert_eq!(run.close_group().await.ok(), Some(Some(())));
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), 1);
}

/// S4 §2: a `Cancel` during the interval's sleep ends it at once; the loop then refuses calls.
#[tokio::test]
async fn a_cancel_during_the_interval_sleep_ends_the_wait() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = with_open_group(&io, &store, 1, 1).await;
    assert!(io.tx.send(CoordinatorEvent::Cancel).is_ok());
    let waited = run.idle(futures::future::pending().boxed()).await;
    assert_eq!(waited.ok(), Some(None));
    assert!(run.run_epoch(10, &[]).await.is_err());
}

/// S4 §2: on a query with no data the polling delay's wait sees a `Cancel` too, and a finished
/// sleep goes on.
#[tokio::test]
async fn a_cancel_on_a_query_with_no_data_ends_the_idle_wait() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    let first = run.run_epoch(10, &[]).await;
    assert_eq!(first.ok(), Some(EpochOutcome::Ran(EpochId(0))));
    assert_eq!(
        run.run_epoch(20, &[]).await.ok(),
        Some(EpochOutcome::NoData)
    );
    let slept = run.idle(futures::future::ready(()).boxed()).await;
    assert_eq!(slept.ok(), Some(Some(())));
    assert!(io.tx.send(CoordinatorEvent::Cancel).is_ok());
    let waited = run.idle(futures::future::pending().boxed()).await;
    assert_eq!(waited.ok(), Some(None));
}

/// A task of this generation lost during the wait fails it (R12: the loop refuses later calls).
#[tokio::test]
async fn a_task_lost_during_the_idle_wait_fails_it() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = with_open_group(&io, &store, 1, 1).await;
    assert!(io.tx.send(lost(task(0))).is_ok());
    let waited = run.idle(futures::future::pending().boxed()).await;
    assert!(waited.is_err(), "{waited:?}");
    assert!(run.run_epoch(10, &[]).await.is_err());
}
