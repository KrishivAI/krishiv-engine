// SPDX-License-Identifier: Apache-2.0
//! What the first commits of a generation wait for: the previous generation's closes.

use super::*;

#[tokio::test(start_paused = true)]
async fn the_first_manifest_waits_for_the_previous_generations_close_and_is_tried() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, after_failure(vec![task(0), task(1)]));
    let _sent = io.tx.send(closed(task(1), GEN - 1));
    let _sent = io.tx.send(closed(task(0), GEN - 1));
    let started = tokio::time::Instant::now();

    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(
        run.close_outcome(),
        CloseOutcome {
            tried: true,
            all_closed: Some(true)
        }
    );
    // Older generations' closes are not this generation's.
    assert!(run.closed().is_empty());
    // Waited once per generation: the next epoch does not wait again.
    io.end.store(9, Ordering::SeqCst);
    assert_eq!(
        run.run_epoch(20, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(1)))
    );
}

#[tokio::test(start_paused = true)]
async fn a_task_that_never_closes_holds_the_manifest_until_the_timeout_then_it_goes_on() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, after_failure(vec![task(0), task(1)]));
    let _sent = io.tx.send(closed(task(0), GEN - 1));
    // This generation's close of task 1 is not the previous one's.
    let _sent = io.tx.send(closed(task(1), GEN));
    let started = tokio::time::Instant::now();

    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert_eq!(started.elapsed(), Duration::from_secs(10));
    assert_eq!(
        run.close_outcome(),
        CloseOutcome {
            tried: true,
            all_closed: Some(false)
        }
    );
    assert!(store.get(&manifest_path(0)).is_some());
    assert!(run.closed().contains(&task(1)));
}

#[tokio::test(start_paused = true)]
async fn a_close_of_a_later_generation_does_not_end_the_wait() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, after_failure(vec![task(0)]));
    let _sent = io.tx.send(closed(task(0), GEN + 5));
    let started = tokio::time::Instant::now();

    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert_eq!(started.elapsed(), Duration::from_secs(10));
    assert_eq!(
        run.close_outcome(),
        CloseOutcome {
            tried: true,
            all_closed: Some(false)
        }
    );
}

#[tokio::test(start_paused = true)]
async fn a_new_query_waits_for_no_close() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    assert!(!run.close_outcome().tried);
    let started = tokio::time::Instant::now();
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(
        run.close_outcome(),
        CloseOutcome {
            tried: true,
            all_closed: Some(true)
        }
    );
}

#[tokio::test(start_paused = true)]
async fn a_cancel_during_the_close_wait_sends_no_manifest_and_is_not_tried() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop_with(&io, &store, after_failure(vec![task(0)]));
    let started = tokio::time::Instant::now();

    let (outcome, ()) = tokio::join!(run.run_epoch(10, &[]), async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let _sent = io.tx.send(CoordinatorEvent::Cancel);
    });
    assert_eq!(outcome.ok(), Some(EpochOutcome::Cancelled));
    assert_eq!(started.elapsed(), Duration::from_secs(1));
    assert!(!run.close_outcome().tried);
    assert!(store.get(&manifest_path(0)).is_none());
}

#[tokio::test(start_paused = true)]
async fn after_a_failure_the_close_wait_skips_dead_workers() {
    let io = FakeIo::new(5);
    io.lose.store(true, Ordering::SeqCst);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    // Both tasks are lost on dead workers; the first loss fails the attempt.
    assert!(run.run_epoch(10, &[]).await.is_err());
    assert!(!run.close_outcome().tried);
    let started = tokio::time::Instant::now();
    // The second loss is read by the wait; neither task is waited for.
    assert!(run.wait_for_close().await);
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(
        run.close_outcome(),
        CloseOutcome {
            tried: false,
            all_closed: Some(true)
        }
    );
}

#[tokio::test(start_paused = true)]
async fn the_close_wait_reads_closes_and_times_out_on_an_unreachable_task() {
    let io = FakeIo::new(5);
    let store = MemoryCheckpointStore::new();
    let mut run = new_loop(&io, &store);
    // Task 1 is on a dead worker; task 0 reports only a previous generation's close, then is
    // unreachable (still waited for); a `Cancel` does not end a lenient wait.
    let _sent = io.tx.send(lost(task(1)));
    let _sent = io.tx.send(closed(task(0), GEN - 1));
    let _sent = io.tx.send(CoordinatorEvent::TaskLost {
        task: task(0),
        generation: GEN,
        worker_dead: false,
        error: InternalError {
            message: "unreachable".to_owned(),
        }
        .into(),
    });
    let _sent = io.tx.send(CoordinatorEvent::Cancel);
    let started = tokio::time::Instant::now();
    assert!(!run.wait_for_close().await);
    assert_eq!(started.elapsed(), Duration::from_secs(10));
    assert_eq!(run.close_outcome().all_closed, Some(false));

    // Its own close ends a later wait at once.
    let _sent = io.tx.send(closed(task(0), GEN));
    assert!(run.wait_for_close().await);
}
