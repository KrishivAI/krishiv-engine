// SPDX-License-Identifier: Apache-2.0

//! A failed sink commit in the continuous loop: repeated until `sinkCommitRetryTimeout`, while
//! epochs go on.

use super::*;

/// A store that is away for `n` commits; the errors count up from `away 1`.
fn away(io: &FakeIo, n: usize) {
    if let Ok(mut failures) = io.writer.failures.lock() {
        *failures = (1..=n)
            .rev()
            .map(|i| {
                InternalError {
                    message: format!("away {i};"),
                }
                .into()
            })
            .collect();
    }
}

fn count(log: &Log, what: &str) -> usize {
    lines(log).iter().filter(|l| l.starts_with(what)).count()
}

/// Five failures (3.1 s of waits): the same group is committed again before a later one, and the
/// barriers of the epochs behind it go on.
#[tokio::test(start_paused = true)]
async fn a_failed_commit_is_repeated_while_epochs_go_on() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    away(&io, 5);
    let cadence = cadence(Duration::from_secs(1), 2, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_secs(20)).await;
    let log = lines(&log);
    let commits: Vec<&String> = log.iter().filter(|l| l.starts_with("commit ")).collect();
    let first = commits[0];
    assert!(first.starts_with("commit start "));
    for attempt in 0..6 {
        assert_eq!(commits[2 * attempt], first, "attempt {attempt}");
    }
    let end = first.replace("start", "end");
    assert_eq!(*commits[11], end);
    let between = &log[index_of(&log, first)..index_of(&log, &end)];
    assert!(
        between.iter().any(|l| l.starts_with("put epochs/")),
        "no epoch went on: {between:?}"
    );
    assert!(commits.len() > 20, "later groups commit");
}

#[tokio::test(start_paused = true)]
async fn the_first_failure_after_the_limit_ends_the_query() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    away(&io, 100);
    let cadence = cadence(Duration::from_secs(1), 1, 1);
    let config = LoopConfig {
        commit_retry: Duration::from_secs(1),
        ..config()
    };
    let mut lp = ContinuousLoop::new(
        &io,
        &store,
        config,
        &cadence,
        WatermarkTracker::continuous([]),
        EpochId::FIRST,
    );
    let _start = started(&mut lp, &io).await;
    let error = lp.run().await.unwrap_err().to_string();
    assert!(error.contains("away 5;"), "{error}");
    assert_eq!(count(&log, "commit start"), 5);
    assert_eq!(count(&log, "put commits/"), 0);
}

#[tokio::test(start_paused = true)]
async fn a_cancel_ends_the_wait_before_the_next_attempt() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    away(&io, 100);
    let cadence = cadence(Duration::from_secs(1), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    send_after(&io, Duration::from_secs(10), CoordinatorEvent::Cancel);
    let outcome = lp.run().await.map_err(|e| e.to_string());
    assert_eq!(outcome, Ok(EpochOutcome::Cancelled));
    let attempts = count(&log, "commit start");
    assert!(attempts > 1);
    assert_eq!(count(&log, "commit failed"), attempts);
    assert_eq!(count(&log, "put commits/"), 0);
}

#[tokio::test(start_paused = true)]
async fn a_stop_waits_for_the_repeats() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    away(&io, 5);
    let cadence = cadence(Duration::from_secs(1), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence);
    let _start = started(&mut lp, &io).await;
    // The first checkpoint is epoch 1's, at about 2 s; its fifth failure is at 3.5 s.
    let stop_at = Duration::from_secs(3);
    send_after(&io, stop_at, CoordinatorEvent::Stop);
    let seen = Arc::clone(&log);
    let at_stop = tokio::spawn(async move {
        tokio::time::sleep(stop_at).await;
        count(&seen, "commit failed")
    });
    let outcome = lp.run().await.map_err(|e| e.to_string());
    let failed_before = at_stop.await.unwrap();
    assert_eq!(failed_before, 4, "the stop comes during a wait");
    assert_eq!(outcome, Ok(EpochOutcome::Stopped));
    assert_eq!(count(&log, "commit failed"), 5);
    assert!(count(&log, "put commits/") >= 1);
}
