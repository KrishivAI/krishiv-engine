// SPDX-License-Identifier: Apache-2.0
//! How a commit call ends (design §4), without a table: the puts, their answers and the
//! searches are told to [`Puts`] as the commit loop will tell them.

use krishiv_common::error::{ErrorClass, KrishivError, OperationCanceled};

use crate::commit::own::outcome::Failed;
use crate::commit::own::{End, OnConflict, Path, Puts, Sent};

/// The version the statement read.
const READ: u64 = 5;

fn cancelled() -> KrishivError {
    OperationCanceled {}.into()
}

fn unresolved() -> Sent {
    Sent::Unresolved(cancelled())
}

fn fail(puts: &Puts, on_conflict: OnConflict) -> Failed {
    puts.fail(cancelled(), "db.t", "w-1", on_conflict)
}

/// The end of a call whose caller asked for `Delete`.
fn end(puts: &Puts) -> End {
    fail(puts, OnConflict::Delete).end
}

const KEPT: End = End::NotLanded { delete: false };
const DELETED: End = End::NotLanded { delete: true };

/// The first attempt loses at 6, and the log is read up to 7.
fn rebased() -> Puts {
    let mut puts = Puts::new(READ);
    puts.sending(6, None, Path::Own);
    puts.answered(6, Ok(&Sent::Lost));
    puts.searched(7);
    puts
}

#[test]
fn a_call_that_sent_nothing_keeps_the_files_and_its_error() {
    let failed = fail(&Puts::new(READ), OnConflict::Delete);
    assert_eq!(failed.end, KEPT);
    assert_eq!(failed.error.error_class(), ErrorClass::OperationCanceled);
}

#[test]
fn a_refused_send_is_no_put() {
    let mut puts = Puts::new(READ);
    puts.sending(6, None, Path::Own);
    puts.answered(6, Err(&cancelled()));
    puts.searched(6);
    assert_eq!(end(&puts), KEPT);
}

/// P9c: the first attempt goes to the statement's version plus one, whatever a listing says.
#[test]
fn a_put_right_after_the_statements_version_proves_nothing() {
    assert_eq!(end(&rebased()), KEPT);
    let mut puts = Puts::new(READ);
    puts.sending(6, Some(READ), Path::Own);
    puts.answered(6, Ok(&Sent::Lost));
    puts.searched(6);
    assert_eq!(end(&puts), KEPT);
}

#[test]
fn a_put_lost_above_a_listed_tip_lets_delete_act() {
    let mut puts = rebased();
    puts.sending(8, Some(7), Path::Own);
    puts.answered(8, Ok(&Sent::Lost));
    // Whose commit 8 is, is not known before it was read.
    assert_eq!(end(&puts), KEPT);
    puts.searched(7);
    assert_eq!(end(&puts), KEPT);
    puts.searched(8);
    assert_eq!(end(&puts), DELETED);
    assert_eq!(fail(&puts, OnConflict::Keep).end, KEPT);
}

#[test]
fn a_round_that_stopped_before_the_end_of_the_log_is_no_tip() {
    for tip in [None, Some(8), Some(6), Some(u64::MAX)] {
        let mut puts = rebased();
        puts.sending(8, tip, Path::Own);
        puts.answered(8, Ok(&Sent::Lost));
        puts.searched(8);
        assert_eq!(end(&puts), KEPT, "tip {tip:?}");
    }
}

/// Whatever ends the call, also a cancellation before the first answer.
#[test]
fn an_open_put_leaves_the_state_unknown() {
    let mut puts = rebased();
    puts.sending(8, Some(7), Path::Own);
    for answered in [false, true] {
        if answered {
            puts.answered(8, Ok(&unresolved()));
        }
        let failed = fail(&puts, OnConflict::Delete);
        assert_eq!(failed.end, End::Unknown);
        assert_eq!(
            failed.error.error_class(),
            ErrorClass::KrishivDeltaCommitStateUnknown
        );
        assert_eq!(failed.error.sql_state(), Some("40003"));
        let text = failed.error.to_string();
        for part in ["db.t", "w-1", "version 8", &cancelled().to_string()] {
            assert!(text.contains(part), "{part} in {text}");
        }
    }
}

/// An unknown state outweighs what an earlier put of the call proved.
#[test]
fn an_open_put_after_a_proven_one_is_still_unknown() {
    let mut puts = rebased();
    puts.sending(8, Some(7), Path::Own);
    puts.answered(8, Ok(&Sent::Lost));
    puts.searched(8);
    puts.sending(9, Some(8), Path::Own);
    puts.answered(9, Ok(&unresolved()));
    assert_eq!(end(&puts), End::Unknown);
}

#[test]
fn a_resend_that_is_answered_settles_the_put() {
    let mut puts = rebased();
    puts.sending(8, Some(7), Path::Own);
    puts.answered(8, Ok(&unresolved()));
    puts.sending(8, Some(7), Path::Own);
    puts.answered(8, Ok(&Sent::Lost));
    puts.searched(8);
    assert_eq!(end(&puts), DELETED);
}

/// The kernel serializes the body itself, so its put cannot be sent again.
#[test]
fn an_unclear_kernel_put_keeps_the_files_for_the_rest_of_the_call() {
    let mut puts = Puts::new(READ);
    puts.sending(6, None, Path::Kernel);
    puts.answered(6, Ok(&unresolved()));
    assert_eq!(end(&puts), End::Unknown);
    puts.answered(6, Ok(&Sent::Lost));
    puts.searched(7);
    puts.sending(8, Some(7), Path::Own);
    puts.answered(8, Ok(&Sent::Lost));
    puts.searched(8);
    assert_eq!(end(&puts), KEPT);
}

#[test]
fn a_clear_kernel_put_counts_like_an_own_one() {
    let mut puts = rebased();
    puts.sending(8, Some(7), Path::Kernel);
    puts.answered(8, Ok(&Sent::Lost));
    puts.searched(8);
    assert_eq!(end(&puts), DELETED);
}

/// A loop that moved on without settling a put does not lose it.
#[test]
fn another_versions_answer_does_not_settle_an_open_put() {
    let mut puts = rebased();
    puts.sending(8, Some(7), Path::Own);
    puts.sending(9, Some(8), Path::Own);
    puts.answered(9, Ok(&Sent::Lost));
    puts.searched(9);
    assert_eq!(end(&puts), End::Unknown);
}
