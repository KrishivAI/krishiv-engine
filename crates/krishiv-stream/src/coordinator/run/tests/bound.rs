// SPDX-License-Identifier: Apache-2.0
//! S4 §3: the loop's cut bound (`Once` reads everything, `AvailableNow` reads up to targets fixed
//! at the run's start) and the profile each record names.

use krishiv_types::stream::{NoDataEpoch, ProfileKind};

use super::*;
use crate::coordinator::run::CutBound;

fn limited(limit: ReadLimit) -> LoopConfig {
    LoopConfig {
        limit,
        ..config(WriterId([7; 16]))
    }
}

fn limits(io: &FakeIo) -> Vec<ReadLimit> {
    io.limits.lock().map(|l| l.clone()).unwrap_or_default()
}

/// S4 §3.1: `Once` ignores the read limit; the record names the triggered profile.
#[tokio::test]
async fn once_cuts_with_everything_available_and_records_its_profile() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, limited(ReadLimit::MaxRows(2)))
        .with_profile(ProfileKind::Triggered);
    run.set_bound(CutBound::All);
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert_eq!(limits(&io), [ReadLimit::All]);
    assert_eq!(ranges(&io), [(0, 5)]);
    let record = store
        .get(&record_path(EpochId(0)))
        .map(|b| decode_record(EpochId(0), &b));
    let Some(Ok(record)) = record else {
        panic!("record 0 missing or unreadable");
    };
    assert_eq!(record.body.profile, ProfileKind::Triggered);
}

/// The default bound is the read limit, and records name the epoch-batched profile.
#[tokio::test]
async fn by_default_the_cut_takes_the_read_limit() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, limited(ReadLimit::MaxRows(2)));
    assert!(run.run_epoch(10, &[]).await.is_ok());
    assert_eq!(limits(&io), [ReadLimit::MaxRows(2)]);
    let record = store
        .get(&record_path(EpochId(0)))
        .map(|b| decode_record(EpochId(0), &b));
    let Some(Ok(record)) = record else {
        panic!("record 0 missing or unreadable");
    };
    assert_eq!(record.body.profile, ProfileKind::EpochBatched);
}

/// T5 (S4 §3.2): `AvailableNow` splits by the read limit up to the targets fixed at the start;
/// rows arriving after the start are not read, and the run's end is an empty cut. The split's
/// start is asked once, for the targets, and kept for the first record (R2).
#[tokio::test]
async fn available_now_reads_by_the_limit_up_to_its_targets() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, limited(ReadLimit::MaxRows(2)));
    let targets = run.available_now_targets(&BTreeSet::new(), 0).await;
    let Ok(Some(targets)) = targets else {
        panic!("targets: {targets:?}");
    };
    assert_eq!(targets.get(&split()), Some(&off(5)));
    assert_eq!(io.prepared.load(Ordering::SeqCst), 1);
    run.set_bound(CutBound::UpTo {
        targets,
        wrapped: BTreeSet::new(),
    });
    // Rows that arrive after the run started.
    io.end.store(9, Ordering::SeqCst);
    let mut outcomes = Vec::new();
    for ts in 0..5 {
        let outcome = run.run_epoch(ts, &[]).await;
        let Ok(outcome) = outcome else {
            panic!("epoch: {outcome:?}");
        };
        outcomes.push(outcome);
        if outcome == EpochOutcome::NoData {
            break;
        }
    }
    assert_eq!(
        outcomes,
        [
            EpochOutcome::Ran(EpochId(0)),
            EpochOutcome::Ran(EpochId(1)),
            EpochOutcome::Ran(EpochId(2)),
            EpochOutcome::NoData,
        ]
    );
    assert_eq!(ranges(&io), [(0, 2), (2, 4), (4, 5)]);
    assert_eq!(io.initial_calls.load(Ordering::SeqCst), 1);
}

/// S4 §3.2: under `triggerAvailableNowWrapper.enabled`, a source without native support is cut
/// to its targets (its end with everything available, asked once) in one step, whatever its limit.
#[tokio::test]
async fn a_wrapped_source_is_cut_to_its_targets_in_one_step() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, limited(ReadLimit::MaxRows(2)));
    let wrapped = BTreeSet::from([SourceId(0)]);
    let targets = run.available_now_targets(&wrapped, 0).await;
    let Ok(Some(targets)) = targets else {
        panic!("targets: {targets:?}");
    };
    assert_eq!(io.prepared.load(Ordering::SeqCst), 0);
    assert_eq!(limits(&io), [ReadLimit::All]);
    run.set_bound(CutBound::UpTo { targets, wrapped });
    io.end.store(9, Ordering::SeqCst);
    assert_eq!(
        run.run_epoch(0, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert_eq!(run.run_epoch(1, &[]).await.ok(), Some(EpochOutcome::NoData));
    assert_eq!(ranges(&io), [(0, 5)]);
    // Only the targets asked the source; the cuts did not.
    assert_eq!(limits(&io), [ReadLimit::All]);
}

/// S4 §3.2: a split listed after the run's start is not read in this run (its start is not asked).
#[tokio::test]
async fn a_split_found_after_the_targets_is_not_read() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, limited(ReadLimit::All));
    run.set_bound(CutBound::UpTo {
        targets: Offsets::new(),
        wrapped: BTreeSet::new(),
    });
    // The first epoch runs, empty, as Spark's batch 0 does (GOLD-S
    // `4.availableNow_rate_wrapper_off`: `[[0, 0]]`); the next cut is empty.
    assert_eq!(
        run.run_epoch(0, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert_eq!(run.run_epoch(1, &[]).await.ok(), Some(EpochOutcome::NoData));
    assert_eq!(io.initial_calls.load(Ordering::SeqCst), 0);
    assert!(ranges(&io).is_empty());
}

/// T6 (S4 §3.2, GOLD-S `4.availableNow_file_maxFiles1_watermark_agg`: batches 0-2 with data, then
/// batch 3 with none): R8's no-data epoch still runs under the targets when an operator asks, and
/// the run ends at the cut after it.
#[tokio::test]
async fn available_now_runs_the_no_data_epoch_r8_asks_for() {
    let io = FakeIo::new(4);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, limited(ReadLimit::MaxRows(2)));
    let targets = run.available_now_targets(&BTreeSet::new(), 0).await;
    let Ok(Some(targets)) = targets else {
        panic!("targets: {targets:?}");
    };
    run.set_bound(CutBound::UpTo {
        targets,
        wrapped: BTreeSet::new(),
    });
    let wants = [OperatorNoData {
        policy: NoDataEpoch::Always,
        input_watermark_us: 0,
    }];
    let mut outcomes = Vec::new();
    for (ts, operators) in [(0, &[][..]), (1, &[][..]), (2, &wants[..]), (3, &[][..])] {
        outcomes.push(run.run_epoch(ts, operators).await.ok());
    }
    assert_eq!(
        outcomes,
        [
            Some(EpochOutcome::Ran(EpochId(0))),
            Some(EpochOutcome::Ran(EpochId(1))),
            Some(EpochOutcome::Ran(EpochId(2))),
            Some(EpochOutcome::NoData),
        ]
    );
    assert_eq!(ranges(&io), [(0, 2), (2, 4)]);
}

/// T8 + S4 §5: a restart mid-`AvailableNow` replays the stored record first, as recorded (its
/// profile too), then cuts by the limit up to targets taken from that record's end; the run's
/// first new record names the new profile.
#[tokio::test]
async fn a_restart_mid_available_now_replays_the_record_then_takes_new_targets() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    // An epoch-batched run: epoch 0 (5..5) commits, record 1 (5..8) is left undurable.
    fail_in_epoch_one(&io, &store).await;
    io.end.store(12, Ordering::SeqCst);
    let mut run =
        resumed(&io, &store, GEN + 1, Some(EpochId(0))).with_profile(ProfileKind::Triggered);
    assert!(run.has_replay());
    let targets = run.available_now_targets(&BTreeSet::new(), 0).await;
    let Ok(Some(targets)) = targets else {
        panic!("targets: {targets:?}");
    };
    assert_eq!(targets.get(&split()), Some(&off(12)));
    run.set_bound(CutBound::UpTo {
        targets,
        wrapped: BTreeSet::new(),
    });
    io.end.store(20, Ordering::SeqCst);
    let mut outcomes = Vec::new();
    for ts in 30..33 {
        outcomes.push(run.run_epoch(ts, &[]).await.ok());
    }
    assert_eq!(
        outcomes,
        [
            Some(EpochOutcome::Ran(EpochId(1))),
            Some(EpochOutcome::Ran(EpochId(2))),
            Some(EpochOutcome::NoData),
        ]
    );
    // The failed and the replayed epoch 1 read 5..8; epoch 2 reads up to the targets only.
    assert_eq!(ranges(&io), [(5, 8), (5, 8), (8, 12)]);
    let records = stored_records(&store, 3);
    let profile = |e: u64| {
        records
            .iter()
            .find(|r| r.context.epoch == EpochId(e))
            .map(|r| r.profile)
    };
    assert_eq!(profile(1), Some(ProfileKind::EpochBatched));
    assert_eq!(profile(2), Some(ProfileKind::Triggered));
}

/// R12: a `Cancel` is read while a source call of the targets or of a bounded cut runs.
#[tokio::test]
async fn a_cancel_during_the_targets_or_a_bounded_cut_ends_the_run() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    io.hang_latest.store(true, Ordering::SeqCst);
    let mut run = new_loop(&io, &store);
    assert!(io.tx.send(CoordinatorEvent::Cancel).is_ok());
    let wrapped = BTreeSet::from([SourceId(0)]);
    assert_eq!(
        run.available_now_targets(&wrapped, 0).await.ok(),
        Some(None)
    );
    assert!(run.run_epoch(10, &[]).await.is_err());

    let mut run = new_loop(&io, &store);
    run.set_bound(CutBound::All);
    assert!(io.tx.send(CoordinatorEvent::Cancel).is_ok());
    let cut = run.run_epoch(10, &[]).await;
    assert_eq!(cut.ok(), Some(EpochOutcome::Cancelled));
}
