// SPDX-License-Identifier: Apache-2.0
//! R17 tests.

use super::*;

fn retry(a: &mut Attempts, durable: Option<u64>) -> Retry {
    a.after_failure(FailureKind::Retryable, durable.map(EpochId))
}

#[test]
fn the_default_four_attempts_include_the_first_run() {
    let mut a = Attempts::new(4, None);
    assert_eq!(a.attempt(), 1);
    assert_eq!(retry(&mut a, None), Retry::Again { attempt: 2 });
    assert_eq!(retry(&mut a, None), Retry::Again { attempt: 3 });
    assert_eq!(retry(&mut a, None), Retry::Again { attempt: 4 });
    assert_eq!(
        retry(&mut a, None),
        Retry::Fail(FailReason::Exhausted { attempts: 4 })
    );
}

#[test]
fn a_new_durable_manifest_resets_the_count() {
    let mut a = Attempts::new(2, Some(EpochId(3)));
    assert_eq!(retry(&mut a, Some(3)), Retry::Again { attempt: 2 });
    // The retry wrote manifest 5, then failed: it is the first attempt since 5.
    assert_eq!(retry(&mut a, Some(5)), Retry::Again { attempt: 2 });
    assert_eq!(
        retry(&mut a, Some(5)),
        Retry::Fail(FailReason::Exhausted { attempts: 2 })
    );
}

#[test]
fn the_first_durable_manifest_resets_a_count_started_with_none() {
    let mut a = Attempts::new(2, None);
    assert_eq!(retry(&mut a, None), Retry::Again { attempt: 2 });
    assert_eq!(retry(&mut a, Some(0)), Retry::Again { attempt: 2 });
}

#[test]
fn an_older_listing_does_not_reset() {
    let mut a = Attempts::new(2, Some(EpochId(5)));
    assert_eq!(retry(&mut a, Some(5)), Retry::Again { attempt: 2 });
    assert_eq!(
        retry(&mut a, Some(4)),
        Retry::Fail(FailReason::Exhausted { attempts: 2 })
    );
}

#[test]
fn one_attempt_means_no_retry() {
    let mut a = Attempts::new(1, None);
    assert_eq!(
        retry(&mut a, None),
        Retry::Fail(FailReason::Exhausted { attempts: 1 })
    );
    // At least 1, even when asked for 0.
    assert_eq!(Attempts::new(0, None).attempt(), 1);
}

#[test]
fn deterministic_and_still_running_failures_are_never_retried() {
    let mut a = Attempts::new(4, None);
    assert_eq!(
        a.after_failure(FailureKind::Deterministic, None),
        Retry::Fail(FailReason::Deterministic)
    );
    assert_eq!(
        a.after_failure(FailureKind::CallStillRunning, None),
        Retry::Fail(FailReason::CallStillRunning)
    );
    assert_eq!(a.attempt(), 1);
}
