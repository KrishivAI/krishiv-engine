// SPDX-License-Identifier: Apache-2.0
//! The run after a fall-back to an older checkpoint (S0 §5.4 step 3a): the skipped epochs replay
//! without a manifest or a marker, and the first checkpoint past them closes one group.

use super::*;

/// Generation 2 after a fall-back to epoch 0, with checkpoints 1 and 2 skipped.
fn fallen_back<'a>(
    io: &'a FakeIo,
    store: &'a MemoryCheckpointStore,
    first_new: u64,
    commit_every: u32,
) -> EpochBatchedLoop<'a> {
    io.generation.store(2, Ordering::SeqCst);
    let cfg = LoopConfig {
        generation: 2,
        start_header: EntryHeader::start(None, None, 2),
        commit_every,
        ..config(WriterId([2; 16]))
    };
    let run = new_loop_with(io, store, cfg).resume(Resume {
        records: stored_records(store, 10),
        durable: Some(EpochId(0)),
        b_max: Some(EpochId(2)),
        first_new: Some(EpochId(first_new)),
        ..Resume::default()
    });
    match run {
        Ok(mut run) => {
            // The new generation's own entry would follow; the slots of epochs 0 to 2 are taken.
            log_after(&mut run, Some(EpochId(2)));
            run
        }
        Err(e) => panic!("resume: {}", message(&e)),
    }
}

/// Runs three epochs, falls back to the first, and checks the replay up to the first checkpoint.
async fn replays_the_skipped_epochs(first_new: u64, commit_every: u32) {
    let store = MemoryCheckpointStore::default();
    let io = FakeIo::new(1);
    {
        let cfg = LoopConfig {
            commit_every,
            ..config(WriterId([7; 16]))
        };
        let mut run = new_loop_with(&io, &store, cfg);
        for n in 0..3 {
            next_epoch(&mut run, &io, n).await;
        }
    }
    let before = ranges(&io);
    let entries: Vec<_> = (4..=6).map(|slot| store.get(&entry_path(slot))).collect();
    let commits = io.writer.commits.load(Ordering::SeqCst);

    let mut run = fallen_back(&io, &store, first_new, commit_every);
    for epoch in 1..=2 {
        assert!(run.is_recovering());
        assert_eq!(
            run.run_epoch(20, &[]).await.ok(),
            Some(EpochOutcome::Ran(EpochId(epoch)))
        );
    }
    assert_eq!(ranges(&io).get(3..), before.get(1..3));
    assert!(run.is_recovering());
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), commits);
    assert_eq!(store.get(&entry_path(7)), None);

    // No new data arrived; the epoch runs all the same, as the replayed output needs a checkpoint.
    assert_eq!(
        run.run_epoch(30, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(first_new)))
    );
    assert!(!run.is_recovering());
    let entry = store
        .get(&entry_path(7))
        .and_then(|bytes| decode_entry(&bytes).ok());
    match entry.and_then(|entry| entry.body.ok()) {
        Some(EntryBody::Checkpoint(manifest)) => assert_eq!(manifest.epoch, EpochId(first_new)),
        other => panic!("slot 7 holds {other:?}"),
    }
    assert_eq!(io.writer.commits.load(Ordering::SeqCst), commits + 1);
    assert!(store.get(&marker_path(EpochId(first_new))).is_some());
    assert_eq!(
        follows(&store, first_new),
        Some((START_SLOT, Some(EpochId(2))))
    );
    let after: Vec<_> = (4..=6).map(|slot| store.get(&entry_path(slot))).collect();
    assert_eq!(after, entries);
}

#[tokio::test]
async fn the_skipped_epochs_replay_and_the_first_checkpoint_past_them_commits() {
    replays_the_skipped_epochs(3, 1).await;
}

/// Names of another branch above the chain push the first new epoch up.
#[tokio::test]
async fn the_first_new_epoch_may_follow_a_gap() {
    replays_the_skipped_epochs(5, 1).await;
}

/// The group closes at the first checkpoint past the skipped ones, also before it is full.
#[tokio::test]
async fn the_group_of_a_fall_back_closes_early() {
    replays_the_skipped_epochs(3, 2).await;
}

/// The start a skipped record resolved is used; the source is not asked again.
#[tokio::test]
async fn a_new_epoch_takes_over_a_skipped_records_start() {
    let store = MemoryCheckpointStore::default();
    let io = FakeIo::new(6);
    let run = new_loop(&io, &store).resume(Resume {
        first_new: Some(EpochId(2)),
        starts: BTreeMap::from([(split(), off(4))]),
        ..Resume::default()
    });
    let mut run = match run {
        Ok(run) => run,
        Err(e) => panic!("resume: {}", message(&e)),
    };
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(2)))
    );
    assert_eq!(ranges(&io), vec![(4, 6)]);
    assert_eq!(io.initial_calls.load(Ordering::SeqCst), 0);
}

/// A resume that contradicts itself is an internal error before anything runs.
#[tokio::test]
async fn a_replay_that_was_not_planned_is_refused() {
    let store = MemoryCheckpointStore::default();
    let io = FakeIo::new(1);
    let refused = |resume: Resume| match new_loop(&io, &store).resume(resume) {
        Ok(_) => String::new(),
        Err(e) => message(&e),
    };
    let unplanned = refused(Resume {
        durable: Some(EpochId(0)),
        b_max: Some(EpochId(2)),
        ..Resume::default()
    });
    assert!(
        unplanned.contains("a fall-back resumes without a planned replay"),
        "{unplanned}"
    );
    let too_low = refused(Resume {
        durable: Some(EpochId(0)),
        b_max: Some(EpochId(2)),
        first_new: Some(EpochId(2)),
        ..Resume::default()
    });
    assert!(
        too_low.contains("the first new epoch 2 is not after epoch 2"),
        "{too_low}"
    );
}
