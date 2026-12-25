// SPDX-License-Identifier: Apache-2.0
//! What each epoch says beside its offsets: the late rows so far and the data time, over
//! commits, commit groups and restarts.

use super::*;
use crate::coordinator::run::CutBound;

/// Every ack reports `n` rows late at operator 1; two tasks ack an epoch.
fn late(io: &FakeIo, n: u64) {
    if let Ok(mut late) = io.late.lock() {
        *late = if n == 0 { Vec::new() } else { vec![(1, n)] };
    }
}

fn newest(io: &FakeIo, end: u8, head: Option<u8>) {
    io.end.store(end, Ordering::SeqCst);
    if let Ok(mut newest) = io.newest.lock() {
        *newest = head;
    }
}

/// Every manifest's epoch and late rows at operator 1.
fn late_facts(io: &FakeIo) -> Vec<(u64, Option<u64>)> {
    io.facts
        .lock()
        .map(|f| {
            f.iter()
                .map(|(e, facts)| (*e, facts.late_rows.get(&1).copied()))
                .collect()
        })
        .unwrap_or_default()
}

fn time_facts(io: &FakeIo) -> Vec<Option<i64>> {
    io.facts
        .lock()
        .map(|f| f.iter().map(|(_, facts)| facts.data_time_us).collect())
        .unwrap_or_default()
}

fn times(io: &FakeIo) -> Vec<Option<i64>> {
    io.times.lock().map(|t| t.clone()).unwrap_or_default()
}

async fn ran(run: &mut EpochBatchedLoop<'_>, at_us: i64, epoch: u64) {
    match run.run_epoch(at_us, &[]).await {
        Ok(EpochOutcome::Ran(e)) => assert_eq!(e, EpochId(epoch)),
        Ok(other) => panic!("epoch {epoch}: {other:?}"),
        Err(e) => panic!("epoch {epoch}: {}", message(&e)),
    }
}

fn limited(n: u64) -> LoopConfig {
    LoopConfig {
        limit: ReadLimit::MaxRows(n),
        ..config(WriterId([7; 16]))
    }
}

#[tokio::test]
async fn late_rows_add_up_over_epochs_and_alert_only_when_an_epoch_has_some() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    late(&io, 3);
    ran(&mut run, 10, 0).await;
    late(&io, 0);
    io.end.store(6, Ordering::SeqCst);
    ran(&mut run, 20, 1).await;
    late(&io, 2);
    io.end.store(7, Ordering::SeqCst);
    ran(&mut run, 30, 2).await;
    assert_eq!(late_facts(&io), [(0, Some(6)), (1, Some(6)), (2, Some(10))]);
    let alerts: Vec<(u64, u64, Option<u64>)> = io
        .alerts
        .lock()
        .map(|a| {
            a.iter()
                .map(|(alert, totals)| (alert.epoch.0, alert.total, totals.get(&1).copied()))
                .collect()
        })
        .unwrap_or_default();
    assert_eq!(alerts, [(0, 6, Some(6)), (2, 4, Some(10))]);
}

/// Epoch 1's record exists but its tasks are lost before the acks. The next generation starts at
/// epoch 0's totals and replays epoch 1, so its rows count once.
#[tokio::test]
async fn a_restart_keeps_the_late_rows_and_counts_a_replayed_epoch_once() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    late(&io, 3);
    ran(&mut run, 10, 0).await;
    io.lose.store(true, Ordering::SeqCst);
    io.end.store(8, Ordering::SeqCst);
    assert!(run.run_epoch(20, &[]).await.is_err());
    drop(run);

    io.lose.store(false, Ordering::SeqCst);
    let restored = io
        .facts
        .lock()
        .ok()
        .and_then(|f| f.last().map(|(_, facts)| facts.clone()))
        .unwrap_or_default();
    io.generation.store(GEN + 1, Ordering::SeqCst);
    // What was sent to the lost tasks' queue is gone with them.
    while let Ok(mut rx) = io.rx.try_lock() {
        if rx.try_recv().is_err() {
            break;
        }
    }
    let cfg = LoopConfig {
        generation: GEN + 1,
        ..config(WriterId([8; 16]))
    };
    let resumed = new_loop_with(&io, &store, cfg).resume(Resume {
        records: stored_records(&store, 10),
        durable: Some(EpochId(0)),
        committed: Some(EpochId(0)),
        late_rows: restored.late_rows,
        data_time_us: restored.data_time_us,
        ..Resume::default()
    });
    let mut run = match resumed {
        Ok(run) => run,
        Err(e) => panic!("resume: {}", message(&e)),
    };
    ran(&mut run, 30, 1).await;
    assert_eq!(late_facts(&io), [(0, Some(6)), (1, Some(12))]);
}

/// FEB-2 test 7: a stream limited per epoch stays at the time of the older head until its
/// offsets reach it, and an idle one moves on.
#[tokio::test]
async fn a_limited_stream_moves_its_data_time_when_it_reaches_the_head() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, limited(5));
    newest(&io, 5, Some(9));
    ran(&mut run, 100, 0).await;
    assert!(times(&io).is_empty(), "epoch 0 is behind the head");
    newest(&io, 9, Some(12));
    ran(&mut run, 200, 1).await;
    assert_eq!(times(&io), [Some(100)]);
    newest(&io, 12, Some(12));
    ran(&mut run, 300, 2).await;
    assert_eq!(times(&io), [Some(100), Some(300)]);
    assert_eq!(
        run.run_epoch(400, &[]).await.ok(),
        Some(EpochOutcome::NoData)
    );
    assert_eq!(times(&io), [Some(100), Some(300), Some(400)]);
    assert_eq!(time_facts(&io), [None, Some(100), Some(300)]);
}

#[tokio::test]
async fn a_source_that_knows_no_head_leaves_the_data_time_empty() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, limited(5));
    ran(&mut run, 100, 0).await;
    assert!(times(&io).is_empty());
    assert_eq!(time_facts(&io), [None]);
}

/// The table shows a group's epochs only once the group is committed, so the time waits too.
#[tokio::test]
async fn a_commit_group_moves_the_data_time_at_its_commit() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let cfg = LoopConfig {
        commit_every: 2,
        ..config(WriterId([7; 16]))
    };
    let mut run = new_loop_with(&io, &store, cfg);
    ran(&mut run, 100, 0).await;
    assert!(times(&io).is_empty(), "epoch 0 is durable, not committed");
    io.end.store(8, Ordering::SeqCst);
    ran(&mut run, 200, 1).await;
    assert_eq!(times(&io), [Some(200)]);
}

/// `AvailableNow` reads up to targets fixed at the start: its data time is that start, however
/// long the epochs take.
#[tokio::test]
async fn available_now_reaches_the_time_its_targets_were_asked_at() {
    let io = FakeIo::new(4);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, limited(2));
    let targets = run.available_now_targets(&BTreeSet::new(), 50).await;
    let Ok(Some(targets)) = targets else {
        panic!("targets: {targets:?}");
    };
    newest(&io, 4, Some(4));
    run.set_bound(CutBound::UpTo {
        targets,
        wrapped: BTreeSet::new(),
    });
    ran(&mut run, 100, 0).await;
    assert!(times(&io).is_empty(), "half of the targets");
    ran(&mut run, 200, 1).await;
    assert_eq!(times(&io), [Some(50)]);
}
