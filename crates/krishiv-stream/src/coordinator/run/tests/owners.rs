// SPDX-License-Identifier: Apache-2.0
//! Which task reads a split when an epoch is replayed: a sink task that committed the epoch skips
//! its rows, so the rows must come from the same task again.

use super::*;

fn marked(generation: u32) -> LoopConfig {
    LoopConfig {
        generation,
        start_header: EntryHeader::start(None, None, generation),
        replay: Some(krishiv_types::stream::ReplayFacts {
            fingerprint: "f".into(),
            stages: vec![2],
            sinks: BTreeMap::new(),
        }),
        ..config(WriterId([u8::try_from(generation).unwrap_or(u8::MAX); 16]))
    }
}

/// The splits each task got units of in every `StartEpoch` of `epoch` sent so far.
fn read_by(io: &FakeIo, epoch: u64) -> Vec<(TaskId, Vec<SourceSplit>)> {
    let sent = io.sent.lock().unwrap();
    let units = sent.iter().filter_map(|(t, m)| match m {
        SourceControl::StartEpoch { context, units, .. } if context.epoch == EpochId(epoch) => {
            Some((*t, units.iter().map(|(s, _)| s.clone()).collect()))
        }
        _ => None,
    });
    units.collect()
}

/// Epoch 0 reads `s0` to `s2`; epoch 1 finds eight more, one of which (`s10`) sorts before `s2`,
/// and fails after its record was written. Spread anew in split order they would change tasks.
#[tokio::test]
async fn a_replay_gives_every_split_to_the_task_that_read_it() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    io.split_count.store(3, Ordering::SeqCst);
    let mut run = new_loop_with(&io, &store, marked(GEN));
    run.run_epoch(10, &[]).await.unwrap();
    io.split_count.store(11, Ordering::SeqCst);
    io.end.store(8, Ordering::SeqCst);
    io.lose.store(true, Ordering::SeqCst);
    run.run_epoch(20, &[]).await.unwrap_err();
    io.lose.store(false, Ordering::SeqCst);
    let first = read_by(&io, 1);
    let mut spread_anew = Assignment::new([task(0), task(1)]);
    for split in (0..11).map(numbered_split).collect::<BTreeSet<_>>() {
        spread_anew.assign(split).unwrap();
    }
    let anew: Vec<_> = [task(0), task(1)]
        .map(|t| (t, spread_anew.splits_of(t).cloned().collect::<Vec<_>>()))
        .into();
    assert_ne!(first, anew, "the case needs an order that matters");

    io.generation.store(GEN + 1, Ordering::SeqCst);
    let mut again = new_loop_with(&io, &store, marked(GEN + 1))
        .resume(Resume {
            records: stored_records(&store, 10),
            durable: Some(EpochId(0)),
            ..Resume::default()
        })
        .unwrap();
    log_after(&mut again, Some(EpochId(0)));
    assert_eq!(
        again.run_epoch(30, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(1)))
    );
    assert_eq!(read_by(&io, 1), [first.clone(), first].concat());
}

/// A record that names no task for a split is refused, not replayed by a guess.
#[tokio::test]
async fn a_replay_without_a_splits_task_is_refused() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    io.lose.store(true, Ordering::SeqCst);
    let mut run = new_loop_with(&io, &store, marked(GEN));
    run.run_epoch(10, &[]).await.unwrap_err();
    let mut records = stored_records(&store, 0);
    records[0].replay.as_mut().unwrap().owners.clear();
    let mut again = new_loop_with(&io, &store, marked(GEN + 1))
        .resume(Resume {
            records,
            ..Resume::default()
        })
        .unwrap();
    let error = again.run_epoch(30, &[]).await.unwrap_err();
    assert!(message(&error).contains("no task for split"), "{error}");
}
