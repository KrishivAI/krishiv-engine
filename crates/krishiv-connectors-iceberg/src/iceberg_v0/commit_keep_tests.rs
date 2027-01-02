// SPDX-License-Identifier: Apache-2.0
//! `NewManifests::keep_data_files` over the simulated catalog of `commit_tests`: a write whose data
//! files belong to its caller (a streaming epoch's, listed by its checkpoint) never deletes them,
//! whatever its outcome, while its manifests and manifest lists are cleaned up as ever.

use krishiv_common::error::ErrorClass;

use super::commit_tests::{Case, Fault, INIT, MINE, OUR_KEY, OURS, When, case, case_with, exists};

/// `c`'s write with its data files kept.
fn kept(mut c: Case) -> Case {
    c.new.keep_data_files = true;
    c
}

/// The data file is there; the write's manifest and first list are not.
fn only_data_left(c: &Case) {
    assert!(exists(&c.data()), "the data file was deleted");
    assert!(!exists(&c.manifest()) && !exists(&c.list(1)));
}

#[test]
fn a_refusal_before_any_request_keeps_the_data_files() {
    let mut c = kept(case_with(2, &[("commit.retry.num-retries", "many")]));
    let e = c.run().unwrap_err();
    assert!(e.to_string().contains("commit.retry.num-retries"), "{e}");
    assert_eq!(c.cat.requests(), 0);
    only_data_left(&c);
}

/// The catalog client's own failure text says "removed"; the error the caller sees does not.
#[test]
fn a_known_failure_keeps_the_data_files_and_says_so() {
    let mut c = kept(case());
    c.cat.script(&[Fault::Unauthorized401]);
    let e = c.run().unwrap_err();
    assert!(e.to_string().contains("401"), "{e}");
    assert!(!e.to_string().contains("were removed"), "{e}");
    only_data_left(&c);
}

#[test]
fn a_race_lost_every_time_keeps_the_data_files_and_says_so() {
    let mut c = kept(case());
    for n in 1..=5 {
        let id = 910 + i64::try_from(n).unwrap();
        let foreign = c.foreign(&format!("f{n}.parquet"), id, "main");
        c.cat.on(When::BeforeRequest(n), foreign);
    }
    let e = c.run().unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergCommitFailed);
    assert!(
        e.to_string().contains("were kept for the checkpoint"),
        "{e}"
    );
    only_data_left(&c);
}

/// The write is found under another snapshot id after a 409. For an epoch that is its own earlier
/// commit, whose snapshot names these data files.
#[test]
fn a_replay_found_after_a_conflict_keeps_the_data_files() {
    let mut c = kept(case());
    let landed = c.foreign_keyed("r.parquet", 953, "main", OUR_KEY);
    c.cat.on(When::BeforeRequest(1), landed);
    let m = c.run().unwrap();
    assert!(m.snapshot_by_id(953).is_some() && m.snapshot_by_id(OURS).is_none());
    only_data_left(&c);
}

/// The clean-up of a commit that landed is not changed by the flag.
#[test]
fn a_commit_that_landed_reads_back() {
    let mut c = kept(case());
    c.cat.script(&[Fault::LostResponse]);
    c.run().unwrap();
    assert!(exists(&c.data()) && exists(&c.manifest()) && exists(&c.list(1)));
    c.check(&[INIT, MINE]);
}
