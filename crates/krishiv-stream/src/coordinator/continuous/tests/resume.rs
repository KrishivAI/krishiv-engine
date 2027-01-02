// SPDX-License-Identifier: Apache-2.0
//! What a restart does with splits that are new, gone or already read to the end of a cut.

use super::*;

/// A first run of 6.5 s with a checkpoint every 3 s, in which `hidden` is not listed.
async fn first_run(log: &Log, store: &LogStore, hidden: &[u32]) -> (Resume, Offsets, EpochId) {
    let io = hiding(log, hidden);
    let cadence = cadence(Duration::from_secs(3), 1, 1);
    let mut lp = new_loop(&io, store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(6_500)).await;
    let (resume, restored) = read_back(store).await;
    let durable = resume.durable.unwrap_or_else(|| panic!("no checkpoint"));
    (resume, restored, durable)
}

fn hiding(log: &Log, hidden: &[u32]) -> FakeIo {
    let io = FakeIo::new(log);
    *io.hidden.lock().unwrap() = hidden.iter().map(|n| split(*n)).collect();
    io
}

fn resumed<'a>(io: &'a FakeIo, store: &'a LogStore, resume: Resume) -> ContinuousLoop<'a> {
    let cadence = cadence(Duration::from_secs(3), 1, 1);
    let mut lp = new_loop(io, store, &cadence)
        .resume(resume)
        .unwrap_or_else(|e| panic!("{e}"));
    lp.core.log_end.0 = log_end(store);
    lp
}

/// Leaves no epoch after `last` of the first run, as if it had died there.
async fn died_after(store: &LogStore, resume: &mut Resume, last: EpochId) {
    for path in store.list("epochs/").await.unwrap() {
        if epoch_of(&path) > last {
            store.delete(&path).await.unwrap();
        }
    }
    resume.records.retain(|r| r.context.epoch <= last);
    resume.cuts.retain(|c| c.epoch <= last);
}

async fn goes_on(lp: &mut ContinuousLoop<'_>, io: &FakeIo, restored: &Offsets, for_: Duration) {
    let start = lp.start(restored, 9_000).await;
    let start = start.unwrap_or_else(|e| panic!("{e}"));
    io.owns(&start.unwrap_or_else(|| panic!("cancelled")));
    run_for(lp, for_).await;
}

/// `startingOffsets` is for a new query only: a checkpoint that holds no position is not one.
#[tokio::test(start_paused = true)]
async fn a_split_found_after_a_checkpoint_without_positions_starts_at_its_beginning() {
    let log = Log::default();
    let store = LogStore::new(Arc::clone(&log));
    let (mut resume, restored, durable) = first_run(&log, &store, &[0, 1]).await;
    assert!(restored.is_empty());
    // The run died with its checkpoint: nothing is left after it.
    died_after(&store, &mut resume, durable).await;
    let io = hiding(&log, &[]);
    let mut lp = resumed(&io, &store, resume);
    assert!(matches!(lp.start(&restored, 9_000).await, Ok(Some(_))));
    let asked = io.at_start.lock().unwrap().clone();
    assert_eq!(asked, [(split(0), false), (split(1), false)].into());

    let fresh = hiding(&log, &[]);
    let empty = LogStore::new(Log::default());
    let mut lp = resumed(&fresh, &empty, Resume::default());
    assert!(matches!(
        lp.start(&Offsets::new(), 9_000).await,
        Ok(Some(_))
    ));
    let asked = fresh.at_start.lock().unwrap().clone();
    assert_eq!(asked, [(split(0), true), (split(1), true)].into());
}

/// The source decides about a split with a position that it no longer lists.
#[tokio::test(start_paused = true)]
async fn a_split_that_is_gone_at_a_restart_is_told_and_then_dropped() {
    let log = Log::default();
    let store = LogStore::new(Arc::clone(&log));
    let (resume, restored, _) = first_run(&log, &store, &[]).await;
    let newest = newest_cut(&resume);
    let at = (resume.cuts.iter().find(|c| c.epoch.0 == newest))
        .and_then(|c| c.positions.get(&split(1)).cloned())
        .unwrap();
    let io = hiding(&log, &[1]);
    let mut lp = resumed(&io, &store, resume);
    goes_on(&mut lp, &io, &restored, Duration::from_millis(4_500)).await;
    assert_eq!(*io.lost.lock().unwrap(), [(split(1), at)].into());
    let read: BTreeSet<SourceSplit> = (io.reads.lock().unwrap().iter())
        .map(|(split, ..)| split.clone())
        .collect();
    assert_eq!(read, [split(0)].into());
    let (after, _) = read_back(&store).await;
    let later: Vec<&EpochCut> = (after.cuts.iter()).filter(|c| c.epoch.0 > newest).collect();
    assert!(!later.is_empty());
    for cut in later {
        let named: Vec<&SourceSplit> = cut.positions.keys().collect();
        assert_eq!(named, [&split(0)], "{cut:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_source_that_does_not_lose_a_split_refuses_the_restart() {
    let log = Log::default();
    let store = LogStore::new(Arc::clone(&log));
    let (resume, restored, _) = first_run(&log, &store, &[]).await;
    let before = store.list("epochs/").await.unwrap();
    let io = hiding(&log, &[1]);
    io.loss_fails.store(true, Ordering::SeqCst);
    let mut lp = resumed(&io, &store, resume);
    let error = lp.start(&restored, 9_000).await.unwrap_err().to_string();
    assert!(error.contains("a split is gone"), "{error}");
    assert_eq!(store.list("epochs/").await.unwrap(), before);
}

/// A replayed epoch in which a split did not move gives the split no unit, so no task reports it:
/// its position, and a split that ended there, come from the cut.
#[tokio::test(start_paused = true)]
async fn a_replayed_epoch_keeps_what_its_cut_says_of_a_split_without_rows() {
    let log = Log::default();
    let store = LogStore::new(Arc::clone(&log));
    let (mut resume, restored, durable) = first_run(&log, &store, &[]).await;
    let replayed = durable.next().unwrap();
    // The epoch after it was open: a record and no cut.
    let open = replayed.next().unwrap();
    died_after(&store, &mut resume, open).await;
    store.delete(&cut_path(open)).await.unwrap();
    resume.cuts.retain(|c| c.epoch <= replayed);
    for record in &mut resume.records {
        record.checkpoint |= record.context.epoch == replayed;
    }
    let cut = resume.cuts.iter_mut().find(|c| c.epoch == replayed);
    let cut = cut.unwrap_or_else(|| panic!("no cut of {replayed}"));
    for (split, at) in &mut cut.positions {
        *at = restored[split].clone();
    }
    cut.ended = [split(0)].into();

    let io = hiding(&log, &[]);
    let mut lp = resumed(&io, &store, resume);
    goes_on(&mut lp, &io, &restored, Duration::from_millis(1_500)).await;
    let told = io.told.lock().unwrap().clone();
    let offsets = told.iter().find(|(epoch, _)| *epoch == replayed);
    let (_, offsets) = offsets.unwrap_or_else(|| panic!("{told:?}"));
    assert_eq!(offsets.get(&split(1)), restored.get(&split(1)));
    let ended = io.writer.ended.lock().unwrap().clone();
    assert_eq!(ended.get(&replayed.0), Some(&[split(0)].into()));
    let open_ended: Vec<SourceSplit> = (io.reads.lock().unwrap().iter())
        .filter(|(_, _, to)| to.is_none())
        .map(|(split, ..)| split.clone())
        .collect();
    assert_eq!(open_ended, [split(1)], "the ended split is read no more");
}

/// The start of a skipped record is a position too: a split that only it names and that is gone is
/// the source's to decide about, and is not read from there.
#[tokio::test(start_paused = true)]
async fn a_split_that_only_a_skipped_record_names_is_told_when_it_is_gone() {
    for refuses in [true, false] {
        let log = Log::default();
        let store = LogStore::new(Arc::clone(&log));
        let io = hiding(&log, &[1]);
        io.loss_fails.store(refuses, Ordering::SeqCst);
        let resume = Resume {
            starts: [(split(1), off(5))].into(),
            recorded: true,
            ..Resume::default()
        };
        let mut lp = resumed(&io, &store, resume);
        let start = lp.start(&Offsets::new(), 9_000).await;
        if refuses {
            let error = start.unwrap_err().to_string();
            assert!(error.contains("a split is gone"), "{error}");
        } else {
            assert!(matches!(start, Ok(Some(_))));
            assert_eq!(*io.lost.lock().unwrap(), [(split(1), off(5))].into());
            let reads = io.reads.lock().unwrap();
            assert!(reads.iter().all(|(s, ..)| *s == split(0)), "{reads:?}");
        }
    }
}

/// A query with a record is not at its start, also when the record names no split.
#[tokio::test(start_paused = true)]
async fn a_split_found_after_a_record_without_splits_starts_at_its_beginning() {
    let store = LogStore::new(Log::default());
    let io = hiding(&Log::default(), &[]);
    let resume = Resume {
        recorded: true,
        ..Resume::default()
    };
    let mut lp = resumed(&io, &store, resume);
    assert!(matches!(
        lp.start(&Offsets::new(), 9_000).await,
        Ok(Some(_))
    ));
    let asked = io.at_start.lock().unwrap().clone();
    assert_eq!(asked, [(split(0), false), (split(1), false)].into());
}

/// A replayed epoch without rows says nothing of what the source holds now.
#[tokio::test(start_paused = true)]
async fn a_replayed_epoch_without_rows_does_not_answer_a_waiting_call() {
    let log = Log::default();
    let store = LogStore::new(Arc::clone(&log));
    let (mut resume, restored, durable) = first_run(&log, &store, &[]).await;
    let replayed = durable.next().unwrap();
    // The epoch after it was open: a record and no cut.
    let open = replayed.next().unwrap();
    died_after(&store, &mut resume, open).await;
    store.delete(&cut_path(open)).await.unwrap();
    resume.cuts.retain(|c| c.epoch <= replayed);
    for cut in &mut resume.cuts {
        for (split, at) in &mut cut.positions {
            *at = restored[split].clone();
        }
    }
    let before = lines(&log).len();
    let io = hiding(&log, &[]);
    *io.latest.lock().unwrap() = [(split(0), off(9)), (split(1), off(9))].into();
    let hooks = hooks::Told::new(&log, usize::MAX);
    hooks.wanted.store(1, Ordering::SeqCst);
    let mut lp = resumed(&io, &store, resume).with_hooks(&hooks);
    goes_on(&mut lp, &io, &restored, Duration::from_secs(12)).await;
    let log = lines(&log).split_off(before);
    let processed = index_of(&log, "processed 1");
    let reaches = (log.iter().position(|l| l.starts_with("request 8 "))).unwrap();
    assert!(reaches < processed, "{log:?}");
}

/// No unit reads a split that did not move in a replayed epoch, but the task that owns it hears of
/// it, or its watermark would not wait for the split. One that ended in the epoch is not named.
#[tokio::test(start_paused = true)]
async fn a_replayed_epoch_names_the_splits_without_rows_to_their_tasks() {
    let log = Log::default();
    let store = LogStore::new(Arc::clone(&log));
    let (mut resume, restored, durable) = first_run(&log, &store, &[]).await;
    let first = durable.next().unwrap();
    let second = first.next().unwrap();
    // The epoch after them was open: a record and no cut.
    let open = second.next().unwrap();
    died_after(&store, &mut resume, open).await;
    store.delete(&cut_path(open)).await.unwrap();
    resume.cuts.retain(|c| c.epoch <= second);
    assert!(resume.cuts.iter().any(|c| c.epoch == second));
    for cut in resume.cuts.iter_mut().filter(|c| c.epoch >= first) {
        for (split, at) in &mut cut.positions {
            *at = restored[split].clone();
        }
        if cut.epoch == second {
            cut.ended = [split(0)].into();
        }
    }
    let io = hiding(&log, &[]);
    let mut lp = resumed(&io, &store, resume);
    let start = lp.start(&restored, 9_000).await.unwrap().unwrap();
    let named: BTreeSet<SourceSplit> = start.empty.values().flatten().cloned().collect();
    assert_eq!(named, [split(0), split(1)].into());
    assert!(start.units.values().all(Vec::is_empty), "{start:?}");
    io.owns(&start);
    run_for(&mut lp, Duration::from_millis(1_500)).await;
    let asked = io.empty.lock().unwrap().clone();
    let asked: Vec<_> = (asked.iter()).map(|(e, _, split)| (*e, split)).collect();
    assert_eq!(asked, [(first.0, &split(1))]);
}

/// The timestamp of an epoch is the time it opened at, also after a listing that took long.
#[tokio::test(start_paused = true)]
async fn the_time_the_first_listing_takes_counts_in_the_timestamps() {
    let log = Log::default();
    let store = LogStore::new(Arc::clone(&log));
    let io = hiding(&log, &[]);
    *io.listing_takes.lock().unwrap() = Duration::from_secs(5);
    let cadence = cadence(Duration::from_secs(3), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    // Only the first one is slow: the loop lists again while it runs.
    *io.listing_takes.lock().unwrap() = Duration::ZERO;
    run_for(&mut lp, Duration::from_millis(2_500)).await;
    let (resume, _) = read_back(&store).await;
    let stamps: Vec<i64> = (resume.records.iter())
        .map(|r| r.context.batch_timestamp_us)
        .collect();
    assert_eq!(stamps[..3], [5_001_000, 6_001_000, 7_001_000]);
}

/// The loop lists the splits before it opens an epoch, and a tick counts one interval however long
/// that took: the timestamps follow the clock all the same.
#[tokio::test(start_paused = true)]
async fn the_time_a_listing_takes_while_the_loop_runs_counts_in_the_timestamps() {
    let log = Log::default();
    let store = LogStore::new(Arc::clone(&log));
    let io = hiding(&log, &[]);
    let cadence = cadence(Duration::from_secs(60), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    *io.listing_takes.lock().unwrap() = Duration::from_secs(3);
    run_for(&mut lp, Duration::from_secs(14)).await;
    let (resume, _) = read_back(&store).await;
    let stamps: Vec<i64> = (resume.records.iter())
        .map(|r| r.context.batch_timestamp_us)
        .collect();
    assert!(stamps.len() >= 3, "{stamps:?}");
    let slow = stamps.windows(2).all(|w| w[1] - w[0] >= 3_000_000);
    assert!(slow, "{stamps:?}");
}
