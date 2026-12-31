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

/// Every ack reports `n` future rows for watermark 2; two tasks ack an epoch.
fn future(io: &FakeIo, n: u64) {
    if let Ok(mut future) = io.future.lock() {
        *future = if n == 0 {
            Vec::new()
        } else {
            vec![(WatermarkId(2), n)]
        };
    }
}

/// Every manifest's future rows for watermark 2.
fn future_facts(io: &FakeIo) -> Vec<Option<u64>> {
    io.facts
        .lock()
        .map(|f| {
            f.iter()
                .map(|(_, facts)| facts.future_rows.get(&WatermarkId(2)).copied())
                .collect()
        })
        .unwrap_or_default()
}

fn bad_facts(io: &FakeIo) -> Vec<u64> {
    io.facts
        .lock()
        .map(|f| f.iter().map(|(_, facts)| facts.bad_records).collect())
        .unwrap_or_default()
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
    future(&io, 2);
    io.bad.store(5, Ordering::SeqCst);
    gaps(&io.read_gaps, &[(0, None)]);
    ran(&mut run, 10, 0).await;
    gaps(&io.read_gaps, &[(5, Some(2))]);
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
        start_header: EntryHeader::start(None, None, GEN + 1),
        ..config(WriterId([8; 16]))
    };
    let resumed = new_loop_with(&io, &store, cfg).resume(Resume {
        records: stored_records(&store, 10),
        durable: Some(EpochId(0)),
        committed: Some(EpochId(0)),
        late_rows: restored.late_rows,
        future_rows: restored.future_rows,
        source_loss: restored.source_loss,
        bad_records: restored.bad_records,
        data_time_us: restored.data_time_us,
        ..Resume::default()
    });
    let mut run = match resumed {
        Ok(run) => run,
        Err(e) => panic!("resume: {}", message(&e)),
    };
    log_after(&mut run, Some(EpochId(0)));
    ran(&mut run, 30, 1).await;
    assert_eq!(late_facts(&io), [(0, Some(6)), (1, Some(12))]);
    assert_eq!(future_facts(&io), [Some(4), Some(8)]);
    assert_eq!(bad_facts(&io), [10, 20]);
    assert_eq!(loss_facts(&io), [Some((1, 0, 1)), Some((2, 2, 1))]);
}

/// Sets the gaps of split `s`, each by its start and size.
fn gaps(at: &Mutex<Vec<SourceGap>>, found: &[(u8, Option<u64>)]) {
    *at.lock().unwrap() = found
        .iter()
        .map(|&(from, missing)| SourceGap {
            split: SourceSplit {
                source: SourceId(0),
                split: SplitId::new("s"),
            },
            from: SourceOffset::new(1, &[from]),
            missing,
        })
        .collect();
}

/// Per epoch, what its manifest says was lost: gaps, known records and gaps of unknown size.
fn loss_facts(io: &FakeIo) -> Vec<Option<(u64, u64, u64)>> {
    let facts = io.facts.lock().unwrap();
    facts
        .iter()
        .map(|(_, f)| {
            let loss = f.source_loss.values().next()?;
            Some((loss.gaps, loss.missing, loss.unknown_gaps))
        })
        .collect()
}

/// The cut and a reader both find a gap, and the source finds it again at the next cut: it counts
/// once and is reported once.
#[tokio::test]
async fn a_gap_found_by_the_cut_and_the_reader_counts_once() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    gaps(&io.cut_gaps, &[(0, None)]);
    gaps(&io.read_gaps, &[(0, Some(3))]);
    ran(&mut run, 10, 0).await;
    io.end.store(6, Ordering::SeqCst);
    gaps(&io.read_gaps, &[]);
    ran(&mut run, 20, 1).await;
    io.end.store(7, Ordering::SeqCst);
    gaps(&io.cut_gaps, &[(6, None)]);
    ran(&mut run, 30, 2).await;
    assert_eq!(
        loss_facts(&io),
        [Some((1, 3, 0)), Some((1, 3, 0)), Some((2, 3, 1))]
    );
    let calls = io.gap_calls.lock().unwrap().clone();
    let brief: Vec<_> = calls
        .iter()
        .map(|(epoch, g)| (*epoch, g.len(), g.first().and_then(|g| g.missing)))
        .collect();
    assert_eq!(brief, [(0, 1, Some(3)), (2, 1, None)]);
}

/// Future rows add up like late ones, and only an epoch that has some says so.
#[tokio::test]
async fn future_rows_add_up_over_epochs() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    for (epoch, end, n) in [(0u64, 5u8, 3u64), (1, 6, 0), (2, 7, 1)] {
        future(&io, n);
        io.end.store(end, Ordering::SeqCst);
        ran(&mut run, 10 * (1 + i64::try_from(epoch).unwrap()), epoch).await;
    }
    assert_eq!(future_facts(&io), [Some(6), Some(6), Some(8)]);
    let of = |n| BTreeMap::from([(WatermarkId(2), n)]);
    let calls = io.future_calls.lock().map(|c| c.clone()).unwrap();
    assert_eq!(calls, [(0, of(6), of(6)), (2, of(2), of(8))]);
}

/// The bad records of an epoch's tasks add up, and only an epoch that has some says so.
#[tokio::test]
async fn bad_records_add_up_over_epochs() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    for (epoch, end, n) in [(0u64, 5u8, 3u64), (1, 6, 0), (2, 7, 1)] {
        io.bad.store(n, Ordering::SeqCst);
        io.end.store(end, Ordering::SeqCst);
        ran(&mut run, 10 * (1 + i64::try_from(epoch).unwrap()), epoch).await;
    }
    assert_eq!(bad_facts(&io), [6, 6, 8]);
    let calls = io.bad_calls.lock().map(|c| c.clone()).unwrap();
    assert_eq!(calls, [(0, 6, 6), (2, 2, 8)]);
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
    newest(&io, 5, Some(5));
    ran(&mut run, 100, 0).await;
    assert!(times(&io).is_empty(), "epoch 0 is durable, not committed");
    newest(&io, 8, Some(8));
    ran(&mut run, 200, 1).await;
    assert_eq!(times(&io), [Some(200)]);
}

/// A source's own options (`maxFilesPerTrigger`) can end a cut before its head although the
/// query sets no limit: such a cut is not up to date.
#[tokio::test]
async fn a_cut_without_a_limit_still_asks_the_source_for_its_head() {
    for bound in [CutBound::Limit, CutBound::All] {
        let io = FakeIo::new(3);
        let store = MemoryCheckpointStore::new();
        let mut run = new_loop(&io, &store);
        run.set_bound(bound);
        newest(&io, 3, None);
        ran(&mut run, 100, 0).await;
        newest(&io, 5, Some(7));
        ran(&mut run, 200, 1).await;
        assert!(
            times(&io).is_empty(),
            "the source has more: {:?}",
            times(&io)
        );
        newest(&io, 7, Some(7));
        ran(&mut run, 300, 2).await;
        assert_eq!(times(&io), [Some(300)]);
    }
}

/// A wrapped source's target counts as its head only when the source said so as it was asked.
#[tokio::test]
async fn a_wrapped_target_short_of_the_head_leaves_the_data_time_empty() {
    for (head, expected) in [(None, None), (Some(9), None), (Some(4), Some(50))] {
        let io = FakeIo::new(4);
        let store = MemoryCheckpointStore::new();
        let mut run = new_loop_with(&io, &store, limited(2));
        newest(&io, 4, head);
        let wrapped = BTreeSet::from([SourceId(0)]);
        let targets = run.available_now_targets(&wrapped, 50).await;
        let Ok(Some(targets)) = targets else {
            panic!("targets: {targets:?}");
        };
        // What arrives later does not change what the targets reached.
        newest(&io, 9, Some(9));
        run.set_bound(CutBound::UpTo { targets, wrapped });
        ran(&mut run, 100, 0).await;
        assert_eq!(times(&io).last().copied().flatten(), expected, "{head:?}");
    }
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

fn load(rows: u64) -> crate::key_load::KeyLoad {
    crate::key_load::KeyLoad {
        operator: 7,
        rows,
        hot: vec![krishiv_state::wide::HotKey {
            key: bytes::Bytes::from_static(b"k"),
            count: rows,
            error: 1,
        }],
        wide: vec![krishiv_state::wide::WideKey {
            prefix: bytes::Bytes::from_static(b"k"),
            rows,
            bytes: rows * 10,
        }],
    }
}

/// What two tasks that each report `load(rows)` add up to.
fn twice(rows: u64) -> crate::key_load::KeyLoad {
    let mut l = load(rows);
    l.rows *= 2;
    for h in &mut l.hot {
        h.count *= 2;
        h.error *= 2;
    }
    for w in &mut l.wide {
        w.rows *= 2;
        w.bytes *= 2;
    }
    l
}

#[tokio::test]
async fn hot_and_wide_keys_are_those_of_their_epoch() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    *io.key_load.lock().unwrap() = vec![load(100)];
    ran(&mut run, 10, 0).await;
    io.end.store(6, Ordering::SeqCst);
    *io.key_load.lock().unwrap() = vec![load(3)];
    ran(&mut run, 20, 1).await;
    io.end.store(7, Ordering::SeqCst);
    io.key_load.lock().unwrap().clear();
    ran(&mut run, 30, 2).await;

    let facts = io.facts.lock().unwrap();
    let got: Vec<_> = facts
        .iter()
        .map(|(e, f)| (*e, f.key_load.clone()))
        .collect();
    assert_eq!(
        got,
        vec![(0, vec![twice(100)]), (1, vec![twice(3)]), (2, vec![])]
    );
}

/// The state one task reports, `bytes` in storage.
fn state(epoch: u64, bytes: u64) -> krishiv_state::StateSnapshot {
    let namespace = krishiv_state::StateNamespace {
        query: krishiv_types::stream::QueryId(7),
        operator: krishiv_state::StateOperatorId(1),
    };
    krishiv_state::StateSnapshot::new(namespace, 0..16, EpochId(epoch), "test", 1, b"h")
        .with_stored_bytes(bytes)
}

#[tokio::test]
async fn the_state_size_is_the_sum_over_the_tasks_of_the_epoch() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store).with_state_size_warning(Some(200));
    ran(&mut run, 10, 0).await;
    assert_eq!(run.take_state_size(), None, "no state");
    io.end.store(6, Ordering::SeqCst);
    *io.state.lock().unwrap() = vec![state(1, 60)];
    ran(&mut run, 20, 1).await;
    let size = run.take_state_size().unwrap();
    assert_eq!((size.bytes, size.warning), (120, None), "two tasks");
    assert_eq!(run.take_state_size(), None, "once per checkpoint");
    io.end.store(7, Ordering::SeqCst);
    *io.state.lock().unwrap() = vec![state(2, 100)];
    ran(&mut run, 30, 2).await;
    let size = run.take_state_size().unwrap();
    assert_eq!(size.bytes, 200);
    assert!(size.warning.is_some(), "at the limit");
}
