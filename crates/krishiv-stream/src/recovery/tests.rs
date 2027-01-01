// SPDX-License-Identifier: Apache-2.0
//! Tests of the failed-start count (S0 §5.5 r30; design D3 "Crash loops").

use krishiv_common::error::ErrorClass;

use crate::checkpoint_file::CheckpointFileError;
use crate::checkpoint_level::CHECKPOINT_LEVEL;
use crate::generation::{
    EndReason, GenerationEnd, GenerationFiles, GenerationStart, OnCorruptCheckpoint, VerifyDepth,
    VerifyOutcome,
};

use super::*;

fn start() -> GenerationStart {
    GenerationStart {
        started_at_ms: 1_765_000_000_000,
        on_corrupt_checkpoint: OnCorruptCheckpoint::Previous,
        destructive_hold_back: false,
        verify: VerifyDepth::Structure,
        state_format_version: 1,
        state_store: Some("slatedb".to_owned()),
        checkpoint_level: CHECKPOINT_LEVEL,
    }
}

fn ended(
    reason: EndReason,
    state_removed: bool,
) -> Option<Result<GenerationEnd, CheckpointFileError>> {
    Some(Ok(GenerationEnd {
        reason,
        verify: VerifyOutcome::NotNeeded,
        state_removed,
        last_manifest: None,
        closed_at: None,
    }))
}

fn g(generation: u32, end: Option<Result<GenerationEnd, CheckpointFileError>>) -> GenerationFiles {
    GenerationFiles {
        generation,
        start: Ok(start()),
        restored: true,
        end,
    }
}

fn failed(class: &str) -> EndReason {
    EndReason::Failed {
        error_class: class.to_owned(),
    }
}

#[test]
fn no_earlier_generation_counts_nothing() {
    let n = FailedStarts::count(&[], 1);
    assert_eq!(n.count, 0);
    assert_eq!(n.last_cause, None);
}

/// Kills (no `.end`) and failures that left state (`state_removed: false`) count; a refused or
/// cleaned-up start (`state_removed: true`) does not, so ten typing mistakes raise no warning.
#[test]
fn deaths_that_left_state_count_and_cleaned_ones_do_not() {
    let gens = [
        g(4, None),
        g(5, ended(failed("DIVIDE_BY_ZERO"), false)),
        g(6, ended(failed("UNRESOLVED_COLUMN"), true)),
        g(7, None),
    ];
    let n = FailedStarts::count(&gens, 8);
    assert_eq!(n.count, 3);
    assert_eq!(
        n.last_cause.as_deref(),
        Some("generation 7 ended without a record (killed or out of memory)")
    );
}

/// The starting generation has written its own record at step 2 and has no `.end` yet: it is not
/// one of its own failed starts.
#[test]
fn the_starting_generation_does_not_count_itself() {
    let gens = [g(4, None), g(5, None)];
    assert_eq!(FailedStarts::count(&gens, 5).count, 1);
}

/// An `.end` that does not decode is counted: the safe side, as a failed delete is.
#[test]
fn a_damaged_end_record_counts() {
    let gens = [g(
        4,
        Some(Err(CheckpointFileError::Header("cut short".to_owned()))),
    )];
    let n = FailedStarts::count(&gens, 5);
    assert_eq!(n.count, 1);
    assert!(
        n.last_cause
            .as_deref()
            .is_some_and(|c| c.contains("generations/4.end")),
        "{n:?}"
    );
}

/// The last cause is the newest counted generation's, and names its error class.
#[test]
fn the_last_cause_names_the_newest_counted_failure() {
    let gens = [
        g(4, None),
        g(5, ended(failed("DIVIDE_BY_ZERO"), false)),
        g(6, ended(EndReason::Graceful, true)),
    ];
    let n = FailedStarts::count(&gens, 7);
    assert_eq!(n.count, 2);
    assert_eq!(
        n.last_cause.as_deref(),
        Some("generation 5 failed with DIVIDE_BY_ZERO")
    );
}

/// Warned about from 10; refused at the limit, 0 being no limit.
#[test]
fn the_limit_refuses_at_the_count_and_zero_is_none() {
    let gens: Vec<_> = (1..=100).map(|n| g(n, None)).collect();
    let n = FailedStarts::count(&gens, 101);
    assert!(n.warn());
    assert!(n.refused_by(100));
    assert!(!n.refused_by(101));
    assert!(!n.refused_by(0));
    let few = FailedStarts::count(&gens[..9], 10);
    assert!(!few.warn());
}

/// The refusal names the count, the last cause and the key, and the way out passes.
#[test]
fn the_refusal_names_the_count_the_cause_and_the_key() {
    let gens: Vec<_> = (1..=3).map(|n| g(n, None)).collect();
    let n = FailedStarts::count(&gens, 4);
    let e = n.check(3).err();
    assert_eq!(
        e.as_ref().map(KrishivError::error_class),
        Some(ErrorClass::KrishivStreamFailedStartsLimit)
    );
    let text = e.map(|e| e.to_string()).unwrap_or_default();
    for part in [
        "3 starts",
        "generation 3 ended without a record",
        "krishiv.stream.recovery.maxFailedStarts",
    ] {
        assert!(text.contains(part), "{part}: {text}");
    }
    assert!(n.check(4).is_ok());
    assert!(n.check(0).is_ok());
}
