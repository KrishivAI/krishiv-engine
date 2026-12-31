// SPDX-License-Identifier: Apache-2.0

//! A failed sink commit in the epoch-batched loop: repeated until `sinkCommitRetryTimeout`.

use super::*;
use crate::checkpoint_file::concurrent_update;
use krishiv_common::error::KrishivSinkWriterConflict;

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

/// What a sink returns when a later run of the query wrote its table.
fn sink_taken_over() -> KrishivError {
    KrishivSinkWriterConflict {
        table: "t".to_owned(),
        sink: "sink".to_owned(),
        stored: "run b".to_owned(),
        writer: "run a".to_owned(),
    }
    .into()
}

/// What a sink returns when the answer to a commit was lost and a later run then wrote its table.
fn taken_over_after_a_lost_answer() -> KrishivError {
    KrishivError::from(InternalError {
        message: "whether the group was committed is not known".to_owned(),
    })
    .with_cause(sink_taken_over())
}

fn limited(limit: Duration) -> LoopConfig {
    LoopConfig {
        commit_retry: limit,
        ..config(WriterId([7; 16]))
    }
}

fn commits(io: &FakeIo) -> usize {
    io.writer.commits.load(Ordering::SeqCst)
}

fn has_marker(store: &MemoryCheckpointStore) -> bool {
    store.get(&marker_path(EpochId(0))).is_some()
}

fn send_after(io: &FakeIo, after: Duration, event: CoordinatorEvent) {
    let tx = io.tx.clone();
    let _send = tokio::spawn(async move {
        tokio::time::sleep(after).await;
        let _sent = tx.send(event);
    });
}

#[tokio::test(start_paused = true)]
async fn a_failed_commit_is_repeated_and_the_query_goes_on() {
    let (io, store) = (FakeIo::new(5), MemoryCheckpointStore::new());
    away(&io, 3);
    let mut run = new_loop(&io, &store);
    let begin = tokio::time::Instant::now();
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Ran(EpochId(0)))
    );
    assert_eq!(commits(&io), 4);
    // 100, 200 and 400 ms.
    assert_eq!(begin.elapsed().as_millis() / 100, 7);
    assert!(has_marker(&store));
}

/// Attempts at 0, 0.1, 0.3 and 0.7 s; the next one would start at 1.5 s, past the limit, and is
/// not made, though it would succeed.
#[tokio::test(start_paused = true)]
async fn no_attempt_starts_after_the_limit() {
    let (io, store) = (FakeIo::new(5), MemoryCheckpointStore::new());
    away(&io, 4);
    let mut run = new_loop_with(&io, &store, limited(Duration::from_secs(1)));
    let begin = tokio::time::Instant::now();
    let error = run.run_epoch(10, &[]).await.unwrap_err();
    assert!(message(&error).contains("away 4;"), "{error}");
    assert_eq!(begin.elapsed().as_millis() / 100, 10, "at the limit");
    assert_eq!(commits(&io), 4);
    assert!(!has_marker(&store));
}

#[tokio::test(start_paused = true)]
async fn a_zero_limit_makes_one_attempt() {
    let (io, store) = (FakeIo::new(5), MemoryCheckpointStore::new());
    away(&io, 1);
    let mut run = new_loop_with(&io, &store, limited(Duration::ZERO));
    assert!(run.run_epoch(10, &[]).await.is_err());
    assert_eq!(commits(&io), 1);
}

#[tokio::test(start_paused = true)]
async fn a_commit_that_lost_the_query_to_another_writer_is_not_repeated() {
    for error in [
        concurrent_update("log/3.json"),
        crate::recovery::token::replaced(Some(4), 3, Some(5)),
        sink_taken_over(),
        taken_over_after_a_lost_answer(),
    ] {
        let (io, store) = (FakeIo::new(5), MemoryCheckpointStore::new());
        let class = error.error_class();
        if let Ok(mut failures) = io.writer.failures.lock() {
            failures.push(error);
        }
        let mut run = new_loop(&io, &store);
        let error = run.run_epoch(10, &[]).await.unwrap_err();
        assert_eq!(error.error_class(), class);
        assert_eq!(commits(&io), 1);
        assert!(!has_marker(&store));
    }
}

#[tokio::test(start_paused = true)]
async fn a_cancel_ends_the_wait_before_the_next_attempt() {
    let (io, store) = (FakeIo::new(5), MemoryCheckpointStore::new());
    away(&io, 100);
    send_after(&io, Duration::from_secs(1), CoordinatorEvent::Cancel);
    let mut run = new_loop(&io, &store);
    assert_eq!(
        run.run_epoch(10, &[]).await.ok(),
        Some(EpochOutcome::Cancelled)
    );
    assert_eq!(commits(&io), 4);
    assert!(!has_marker(&store));
}

#[tokio::test(start_paused = true)]
async fn a_stop_does_not_end_the_repeats() {
    let (io, store) = (FakeIo::new(5), MemoryCheckpointStore::new());
    away(&io, 5);
    send_after(&io, Duration::from_secs(1), CoordinatorEvent::Stop);
    let mut run = new_loop(&io, &store);
    assert!(run.run_epoch(10, &[]).await.is_ok());
    assert_eq!(commits(&io), 6);
    assert!(has_marker(&store));
}
