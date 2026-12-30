// SPDX-License-Identifier: Apache-2.0
//! Tests of the catalog limits. No test waits: each looks at whether a call may go now.

use futures::FutureExt;

use super::*;

const SECOND: Duration = Duration::from_secs(1);

#[tokio::test]
async fn calls_beyond_the_limit_wait_for_an_end() {
    let gate = CatalogGate::new(2);
    let first = gate.enter().now_or_never();
    let second = gate.enter().now_or_never();
    assert!(first.is_some() && second.is_some());
    assert!(gate.enter().now_or_never().is_none());
    drop(first);
    assert!(gate.enter().now_or_never().is_some());
}

#[tokio::test]
async fn a_limit_of_zero_still_lets_one_call_go() {
    let gate = CatalogGate::new(0);
    let call = gate.enter().now_or_never();
    assert!(call.is_some());
    assert!(gate.enter().now_or_never().is_none());
}

#[tokio::test]
async fn a_pause_holds_every_call() {
    let gate = CatalogGate::new(8);
    gate.pause(Instant::now(), 60 * SECOND);
    assert!(gate.enter().now_or_never().is_none());
}

#[test]
fn the_longest_pause_counts() {
    let gate = CatalogGate::new(8);
    let now = Instant::now();
    assert_eq!(gate.pause_at(now), None);
    gate.pause(now, 7 * SECOND);
    gate.pause(now, 2 * SECOND);
    assert_eq!(gate.pause_at(now), Some(now + 7 * SECOND));
    assert_eq!(gate.pause_at(now + 7 * SECOND), None);
    // Not even a senseless answer stops the sink for good.
    gate.pause(now, Duration::MAX);
    assert_eq!(gate.pause_at(now), Some(now + MAX_PAUSE));
}

#[test]
fn no_minute_has_more_creations_than_the_limit() {
    let creates = Creates::new(3, 10);
    let now = Instant::now();
    let at = |seconds: u32| now + seconds * SECOND;
    let starts: Vec<_> = [0, 10, 20, 20, 20, 20, 20]
        .map(|seconds| creates.start_at(at(seconds)))
        .to_vec();
    assert_eq!(starts, [0, 10, 20, 60, 70, 80, 120].map(at));
    // After a quiet time the full number may start at once.
    let later = [300; 4].map(|seconds| creates.start_at(at(seconds)));
    assert_eq!(later, [300, 300, 300, 360].map(at));
}

#[test]
fn an_older_clock_reading_does_not_start_before_the_newest() {
    let creates = Creates::new(2, 10);
    let now = Instant::now();
    assert_eq!(creates.start_at(now + SECOND), now + SECOND);
    assert_eq!(creates.start_at(now), now + SECOND);
    assert_eq!(creates.start_at(now), now + SECOND + MINUTE);
}

#[test]
fn only_created_tables_count_for_good() {
    let creates = Creates::new(300, 2);
    creates.table().unwrap().created();
    let pending = creates.table();
    assert!(pending.is_some());
    // A table on its way takes its room already.
    assert!(creates.table().is_none());
    drop(pending);
    creates.table().unwrap().created();
    assert!(creates.table().is_none());
}

#[test]
fn a_limit_of_no_tables_creates_none() {
    assert!(Creates::new(300, 0).table().is_none());
}
