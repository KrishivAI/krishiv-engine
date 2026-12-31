// SPDX-License-Identifier: Apache-2.0
//! The checks of [`check_store`] pass on the memory store, and each finds the
//! mistake that it is there for.

use std::ops::Range;

use crate::metadata::testing::{Defect, Driver, MemoryCluster, Violation, check_store};

const STEPS: u32 = 150;

async fn run(seed: u64, defect: Option<Defect>, driver: Driver) -> Result<(), Violation> {
    let mut cluster = MemoryCluster::new(seed.is_multiple_of(2), defect);
    check_store(&mut cluster, seed, STEPS, driver).await
}

async fn all_pass(seeds: Range<u64>) {
    for seed in seeds {
        let found = run(seed, None, Driver::Resends).await;
        assert_eq!(found, Ok(()), "seed {seed}");
    }
}

// A thousand seeds, in four tests that run side by side.

#[tokio::test]
async fn the_memory_store_keeps_every_rule_1() {
    all_pass(0..250).await;
}

#[tokio::test]
async fn the_memory_store_keeps_every_rule_2() {
    all_pass(250..500).await;
}

#[tokio::test]
async fn the_memory_store_keeps_every_rule_3() {
    all_pass(500..750).await;
}

#[tokio::test]
async fn the_memory_store_keeps_every_rule_4() {
    all_pass(750..1_000).await;
}

/// The violations that 40 seeds find.
async fn found(defect: Option<Defect>, driver: Driver) -> Vec<Violation> {
    let mut found = Vec::new();
    for seed in 0..40 {
        found.extend(run(seed, defect, driver).await.err());
    }
    found
}

#[tokio::test]
async fn an_append_of_an_old_term_is_found() {
    let found = found(Some(Defect::AcceptsOldTerm), Driver::Resends).await;
    assert!(
        found.iter().any(|v| matches!(v, Violation::OldTerm(_))),
        "{found:?}"
    );
}

#[tokio::test]
async fn a_lost_batch_is_found() {
    let found = found(Some(Defect::ForgetsBatches), Driver::Resends).await;
    assert!(
        found.iter().any(|v| matches!(v, Violation::Lost(_))),
        "{found:?}"
    );
}

#[tokio::test]
async fn a_batch_that_is_saved_twice_is_found() {
    let found = found(Some(Defect::SavesTwice), Driver::Resends).await;
    assert!(
        found.iter().any(|v| matches!(v, Violation::Twice(_))),
        "{found:?}"
    );
}

#[tokio::test]
async fn a_hidden_conflict_is_found() {
    // Two batches for one index need a leader that does not know the first:
    // the store lets an old one append as well.
    let found = found(Some(Defect::HidesConflicts), Driver::GivesUp).await;
    assert!(!found.is_empty());
}

#[tokio::test]
async fn a_snapshot_with_a_wrong_index_is_found() {
    let found = found(Some(Defect::SnapshotAhead), Driver::Resends).await;
    assert!(
        found.iter().any(|v| matches!(v, Violation::Lost(_))),
        "{found:?}"
    );
}

#[tokio::test]
async fn an_unknown_append_that_is_taken_as_failed_is_found() {
    let found = found(None, Driver::GivesUp).await;
    assert!(
        found
            .iter()
            .any(|v| matches!(v, Violation::FalseFailure(_))),
        "{found:?}"
    );
}
