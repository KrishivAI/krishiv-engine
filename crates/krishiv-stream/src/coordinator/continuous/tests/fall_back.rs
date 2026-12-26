// SPDX-License-Identifier: Apache-2.0
//! The continuous run after a fall-back to an older checkpoint (S0 §5.4 step 3a): the skipped
//! epochs replay without a manifest or a marker, and the first checkpoint past them commits.

use super::*;

/// Runs until two or more checkpoints are durable, falls back to the oldest, and checks what the
/// next run writes. The first new epoch is `gap` past the newest record's next.
async fn falls_back(commit_every: u32, gap: u64) {
    let log = Log::default();
    let store = LogStore::new(Arc::clone(&log));
    let cadence = cadence(Duration::from_secs(3), 1, commit_every);
    {
        let first = FakeIo::new(&log);
        let mut lp = new_loop(&first, &store, &cadence);
        let _start = started(&mut lp, &first).await;
        run_for(&mut lp, Duration::from_millis(10_500)).await;
    }
    let old = checkpoints(&store);
    let (a, b) = match (old.keys().next(), old.keys().next_back()) {
        (Some(a), Some(b)) if a < b => (*a, *b),
        _ => panic!("two checkpoints are needed: {old:?}"),
    };
    let (mut resume, _) = read_back(&store).await;
    let last = resume
        .records
        .iter()
        .map(|record| record.context.epoch)
        .max()
        .unwrap_or_else(|| panic!("no record"));
    let first_new = EpochId(last.0 + 1 + gap);
    let restored = resume
        .cuts
        .iter()
        .find(|cut| cut.epoch == a)
        .map(|cut| cut.positions.clone())
        .unwrap_or_else(|| panic!("no cut of epoch {a}"));
    resume.durable = Some(a);
    resume.b_max = Some(b);
    resume.first_new = Some(first_new);

    let before = lines(&log).len();
    let io = FakeIo::new(&log);
    if let Ok(mut initial) = io.initial.lock() {
        *initial = off(99);
    }
    let mut lp = new_loop(&io, &store, &cadence)
        .resume(resume)
        .unwrap_or_else(|e| panic!("{e}"));
    lp.core.log_end.0 = log_end(&store);
    let start = lp
        .start(&restored, 20_000)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| panic!("the resumed start failed"));
    assert_eq!(Some(start.context.epoch), a.next());
    io.owns(&start);
    run_for(&mut lp, Duration::from_millis(3_500)).await;

    let new: BTreeMap<_, _> = checkpoints(&store)
        .into_iter()
        .filter(|(epoch, slot)| old.get(epoch) != Some(slot))
        .collect();
    let f = *new
        .keys()
        .next()
        .unwrap_or_else(|| panic!("no checkpoint after the fall-back"));
    assert!(f > b, "epoch {f} is at or below the skipped epoch {b}");
    let record = store
        .inner
        .get(&record_path(f))
        .and_then(|bytes| decode_record(f, &bytes).ok())
        .unwrap_or_else(|| panic!("no record {f}"));
    assert!(record.body.checkpoint);

    let after = lines(&log).split_off(before);
    let committed: Vec<_> = after
        .iter()
        .filter_map(|line| line.strip_prefix("commit start "))
        .collect();
    assert_eq!(
        committed.first().copied(),
        Some(f.0.to_string().as_str()),
        "the group of the fall-back closes at its first checkpoint: {after:?}"
    );
    for epoch in 0..=b.0 {
        let marker = format!("put {}", marker_path(EpochId(epoch)));
        assert!(!after.contains(&marker), "{marker}");
    }

    let header = store
        .inner
        .get(&record_path(first_new))
        .and_then(|bytes| RecordHeader::decode(first_new, &bytes).ok())
        .unwrap_or_else(|| panic!("no record of the first new epoch {first_new}"));
    assert_eq!(header.prev_epoch, Some(last));
}

#[tokio::test(start_paused = true)]
async fn the_skipped_epochs_replay_and_the_first_checkpoint_past_them_commits() {
    falls_back(1, 0).await;
}

/// Names of another branch above the chain push the first new epoch up.
#[tokio::test(start_paused = true)]
async fn the_first_new_epoch_may_follow_a_gap() {
    falls_back(1, 2).await;
}

/// The group closes at the first checkpoint past the skipped ones, also before it is full.
#[tokio::test(start_paused = true)]
async fn the_group_of_a_fall_back_closes_early() {
    falls_back(3, 0).await;
}
