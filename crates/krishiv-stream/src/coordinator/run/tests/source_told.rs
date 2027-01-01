// SPDX-License-Identifier: Apache-2.0
//! What a source is told after each commit marker, and the one repeat after a restart.

use super::*;

/// S0 §6.1: each committed epoch's own positions, after its marker.
#[tokio::test]
async fn a_source_is_told_each_committed_epochs_positions() {
    let io = FakeIo::new(1);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    for n in 0..3 {
        next_epoch(&mut run, &io, n).await;
    }
    assert_eq!(
        told(&io),
        [(0, Some(off(1))), (1, Some(off(2))), (2, Some(off(3)))]
    );
}

/// The call comes after the marker is durable, and its error fails the query.
#[tokio::test]
async fn the_marker_is_durable_when_a_source_is_told() {
    let io = FakeIo::new(1);
    io.told_fails.store(true, Ordering::SeqCst);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    let Err(e) = run.run_epoch(0, &[]).await else {
        panic!("the source's error fails the query");
    };
    assert!(message(&e).contains("cleanup failed"));
    assert_eq!(told(&io).len(), 1);
    assert!(store.get(&marker_path(EpochId(0))).is_some());
}

/// The epoch stays committed, and nothing the source still needs is released: with one manifest
/// kept, the call's return is what lets epoch 0 go. The restart repeats the call (below).
#[tokio::test]
async fn a_cancel_between_the_marker_and_the_source_call_keeps_the_marker_and_releases_nothing() {
    let io = FakeIo::new(1);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store).with_retention(Retention::new(1, [], Inherited::FRESH));
    next_epoch(&mut run, &io, 0).await;
    next_epoch(&mut run, &io, 1).await;
    io.told_cancels.store(true, Ordering::SeqCst);
    io.end.store(3, Ordering::SeqCst);
    assert_eq!(
        run.run_epoch(2, &[]).await.ok(),
        Some(EpochOutcome::Cancelled)
    );
    assert_eq!(told(&io).len(), 3);
    assert!(store.get(&marker_path(EpochId(2))).is_some());
    assert!(store.get(&manifest_path(0)).is_some());
    assert!(io.releases().is_empty());
}

/// S0 §5.4 step 3a (iv): a destructive source stays one manifest behind, only when a restart may
/// fall back.
#[tokio::test]
async fn a_destructive_source_is_told_the_manifest_before() {
    for (hold_back, expected) in [
        (true, vec![(0, Some(off(1))), (1, Some(off(2)))]),
        (
            false,
            vec![(0, Some(off(1))), (1, Some(off(2))), (2, Some(off(3)))],
        ),
    ] {
        let io = FakeIo::new(1);
        io.destructive.store(true, Ordering::SeqCst);
        let store = MemoryCheckpointStore::new();
        let cfg = LoopConfig {
            destructive_hold_back: hold_back,
            ..config(WriterId([7; 16]))
        };
        let mut run = new_loop_with(&io, &store, cfg);
        for n in 0..3 {
            next_epoch(&mut run, &io, n).await;
        }
        assert_eq!(told(&io), expected, "hold back: {hold_back}");
    }
}

/// With a commit every second epoch, only an epoch with a marker is told.
#[tokio::test]
async fn a_source_is_told_once_per_commit_group() {
    let io = FakeIo::new(1);
    let store = MemoryCheckpointStore::new();
    let cfg = LoopConfig {
        commit_every: 2,
        ..config(WriterId([7; 16]))
    };
    let mut run = new_loop_with(&io, &store, cfg);
    for n in 0..4 {
        next_epoch(&mut run, &io, n).await;
    }
    let told = told(&io);
    assert_eq!(told, [(1, Some(off(2))), (3, Some(off(4)))]);
    for (epoch, _) in told {
        assert!(store.get(&marker_path(EpochId(epoch))).is_some());
    }
}

/// The attempt before may have ended between the marker and the call: a restart repeats it once.
#[tokio::test]
async fn a_restart_tells_the_last_committed_epoch_again() {
    let io = FakeIo::new(1);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    for n in 0..2 {
        next_epoch(&mut run, &io, n).await;
    }
    drop(run);
    let again = FakeIo::new(1);
    let at = |n: u8| Offsets::from([(split(), off(n))]);
    let mut run = new_loop(&again, &store)
        .resume(Resume {
            records: stored_records(&store, 10),
            durable: Some(EpochId(1)),
            committed: Some(EpochId(1)),
            manifests: BTreeMap::from([(EpochId(0), at(1)), (EpochId(1), at(2))]),
            ..Resume::default()
        })
        .unwrap_or_else(|e| panic!("resume: {}", message(&e)));
    log_after(&mut run, Some(EpochId(1)));
    for n in 2..4 {
        next_epoch(&mut run, &again, n).await;
    }
    assert_eq!(
        told(&again),
        [(1, Some(off(2))), (2, Some(off(3))), (3, Some(off(4)))]
    );
}
