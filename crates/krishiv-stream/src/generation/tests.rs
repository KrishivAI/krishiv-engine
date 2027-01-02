// SPDX-License-Identifier: Apache-2.0
//! Tests of the generation files and the downgrade check (design D5, r4 and r5 tests).

use krishiv_common::error::ErrorClass;

use super::*;
use crate::checkpoint_level::CHECKPOINT_LEVEL;

const W: WriterId = WriterId([3; 16]);
const N: u16 = 1;

fn start(state_format_version: u16) -> GenerationStart {
    GenerationStart {
        started_at_ms: 1_765_000_000_000,
        on_corrupt_checkpoint: OnCorruptCheckpoint::Previous,
        destructive_hold_back: false,
        verify: VerifyDepth::Structure,
        state_format_version,
        state_store: Some("slatedb".to_owned()),
        checkpoint_level: CHECKPOINT_LEVEL,
    }
}

fn files(generation: u32, version: u16, restored: bool, ended: bool) -> GenerationFiles {
    GenerationFiles {
        generation,
        start: Ok(start(version)),
        restored,
        end: ended.then(|| Ok(end(true))),
    }
}

fn end(state_removed: bool) -> GenerationEnd {
    GenerationEnd {
        reason: EndReason::Failed {
            error_class: "DIVIDE_BY_ZERO".to_owned(),
        },
        verify: VerifyOutcome::NotNeeded,
        state_removed,
        last_manifest: None,
        closed_at: None,
    }
}

fn class(r: Result<(), KrishivError>) -> Option<ErrorClass> {
    r.err().map(|e| e.error_class())
}

#[test]
fn the_three_files_round_trip_at_their_paths() {
    let s = start(N);
    let bytes = s.encode(W).unwrap_or_default();
    assert_eq!(GenerationStart::decode(&bytes), Ok(s));
    assert_eq!(GenerationStart::path(4), "generations/4");
    assert_eq!(GenerationRestore::path(4), "generations/4.restore");
    assert_eq!(GenerationEnd::path(4), "generations/4.end");

    let r = GenerationRestore {
        restored_from: Some(7),
        fall_back: Some(FallBack {
            skipped: vec![SkippedManifest {
                slot: 12,
                epoch: Some(9),
                reason: "checksum".to_owned(),
            }],
            b_max: 9,
            cleanup_floor: 7,
        }),
        sources: vec![source(2, Some("b")), source(0, Some("a"))],
        next_source_id: 3,
    };
    let bytes = r.encode(W).unwrap_or_default();
    assert_eq!(GenerationRestore::decode(&bytes), Ok(r));

    for reason in [
        EndReason::Graceful,
        EndReason::Retried,
        EndReason::Failed {
            error_class: "INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION".to_owned(),
        },
        EndReason::StateReadError {
            file: "state/1/agg/0-4096/g3-x/compacted/1.sst".to_owned(),
            cause: "block checksum".to_owned(),
        },
    ] {
        let e = GenerationEnd {
            closed_at: (reason == EndReason::Graceful).then_some(7),
            reason,
            verify: VerifyOutcome::Pending,
            state_removed: true,
            last_manifest: None,
        };
        let bytes = e.encode(W).unwrap_or_default();
        assert_eq!(GenerationEnd::decode(&bytes), Ok(e));
    }

    // A file of one kind is not read as another.
    let bytes = start(N).encode(W).unwrap_or_default();
    assert!(matches!(
        GenerationEnd::decode(&bytes),
        Err(CheckpointFileError::Kind { .. })
    ));
}

/// Before format 3 no end record said what the instances held: the next start clones.
#[test]
fn an_end_without_the_closed_checkpoint_says_nothing_about_it() {
    let mut body = serde_json::to_value(end(false)).unwrap_or_default();
    if let Some(fields) = body.as_object_mut() {
        assert!(fields.remove("closed_at").is_some());
    }
    for version in [1, 2] {
        let bytes = checkpoint_file::encode(END, version, W, &body).unwrap_or_default();
        assert_eq!(GenerationEnd::decode(&bytes), Ok(end(false)), "{version}");
    }
}

/// Only a planned stop can vouch for the instances; anything else is a contradiction in the file.
#[test]
fn a_closed_checkpoint_after_a_failure_is_refused() {
    let failed = GenerationEnd {
        closed_at: Some(7),
        ..end(false)
    };
    let bytes = failed.encode(W).unwrap_or_default();
    assert!(matches!(
        GenerationEnd::decode(&bytes),
        Err(CheckpointFileError::Body { .. })
    ));
}

/// Format 1 did not name the checkpoint level: its runs wrote the first one.
#[test]
fn a_record_without_a_checkpoint_level_is_of_the_first_level() {
    let mut body = serde_json::to_value(start(N)).unwrap_or_default();
    if let Some(fields) = body.as_object_mut() {
        assert!(fields.remove("checkpoint_level").is_some());
    }
    let bytes = checkpoint_file::encode(START, 1, W, &body).unwrap_or_default();
    let read = GenerationStart::decode(&bytes).map(|s| s.checkpoint_level);
    assert_eq!(read, Ok(1));
}

/// r4: a newer build that started, cloned and died before a manifest (no `.end`) is refused with
/// the version error, under both `onCorruptCheckpoint` values (the check does not read it).
#[test]
fn a_newer_build_that_died_after_its_restore_is_the_version_error() {
    for (restored, ended) in [(true, false), (false, false), (true, true)] {
        let gens = [files(3, N, true, true), files(4, N + 1, restored, ended)];
        assert_eq!(
            class(check_downgrade(&gens, Some(3), N, &[])),
            Some(ErrorClass::InvalidLogVersionMaxSupportedVersion),
            "restored {restored}, ended {ended}"
        );
    }
}

/// r5 nit 2: the version error for a newer generation names it and says what clears it.
#[test]
fn the_version_error_names_the_generation_and_the_way_out() {
    let gens = [files(3, N, true, true), files(4, N + 1, true, false)];
    let e = check_downgrade(&gens, Some(3), N, &[]).err();
    let cause = e
        .as_ref()
        .and_then(KrishivError::cause)
        .map(ToString::to_string)
        .unwrap_or_default();
    assert!(cause.contains("generation 4"), "{cause}");
    assert!(
        cause.contains("start the query once with the newer build"),
        "{cause}"
    );
}

/// r5: N+1 refused (by D1, D2, D5 or a limit) before `.restore`, with its `.end`, touched nothing:
/// N starts. Generations at or below the readable manifest's are not read.
#[test]
fn a_rollback_after_a_refused_upgrade_starts() {
    let gens = [
        files(2, N + 1, true, true),
        files(3, N, true, true),
        files(4, N + 1, false, true),
        files(5, N + 1, false, true),
    ];
    assert_eq!(check_downgrade(&gens, Some(3), N, &[]).ok(), Some(()));
    // No readable manifest: every generation counts, and 2 restored.
    assert_eq!(
        class(check_downgrade(&gens, None, N, &[])),
        Some(ErrorClass::InvalidLogVersionMaxSupportedVersion)
    );
    // N+1 reads N's generations.
    assert_eq!(check_downgrade(&gens, None, N + 1, &[]).ok(), Some(()));
}

/// r5: a generation record with a bad checksum is a hard error that names the file and is not the
/// version error; one of a newer generation-file format is the version error.
#[test]
fn a_damaged_record_names_the_file() {
    let mut bytes = start(N).encode(W).unwrap_or_default();
    if let Some(b) = bytes.last_mut() {
        *b ^= 1;
    }
    let damaged = GenerationFiles {
        generation: 6,
        start: GenerationStart::decode(&bytes),
        restored: false,
        end: Some(Ok(end(true))),
    };
    let e = check_downgrade(&[damaged], Some(5), N, &[]).err();
    assert!(
        e.as_ref().is_some_and(|e| e.error_class()
            != ErrorClass::InvalidLogVersionMaxSupportedVersion
            && e.to_string().contains("generations/6")),
        "{e:?}"
    );

    let newer = checkpoint_file::encode(START, GENERATION_FORMAT_VERSION + 1, W, &start(N))
        .unwrap_or_default();
    let newer = GenerationFiles {
        generation: 6,
        start: GenerationStart::decode(&newer),
        restored: false,
        end: Some(Ok(end(true))),
    };
    let e = check_downgrade(&[newer], Some(5), N, &[]).err();
    assert_eq!(
        e.as_ref().map(KrishivError::error_class),
        Some(ErrorClass::InvalidLogVersionMaxSupportedVersion)
    );
    // b3d171482 nit 1: the cause names the generation and its file.
    let cause = e
        .as_ref()
        .and_then(KrishivError::cause)
        .map(ToString::to_string)
        .unwrap_or_default();
    assert!(
        cause.contains("generation 6") && cause.contains("generations/6"),
        "{cause}"
    );
}

fn source(id: u32, name: Option<&str>) -> SourceEntry {
    SourceEntry {
        id: krishiv_types::stream::SourceId(id),
        name: name.map(str::to_owned),
    }
}

/// Design D9: the sources read back with and without names, and a list that contradicts itself is
/// refused, but not as damage.
#[test]
fn the_restore_file_carries_the_sources() {
    let restore = |sources: Vec<SourceEntry>| GenerationRestore {
        restored_from: None,
        fall_back: None,
        sources,
        next_source_id: 2,
    };
    let r = restore(vec![source(1, None), source(0, None)]);
    let bytes = r.encode(W).unwrap();
    assert_eq!(GenerationRestore::decode(&bytes), Ok(r));
    assert!(!String::from_utf8_lossy(&bytes).contains("name"));

    for bad in [
        vec![source(0, None), source(0, None)],
        vec![source(0, Some("a")), source(1, Some("a"))],
        vec![source(0, Some("a")), source(1, None)],
        vec![source(2, None)],
    ] {
        let bytes = restore(bad).encode(W).unwrap();
        let e = GenerationRestore::decode(&bytes).unwrap_err();
        assert!(matches!(e, CheckpointFileError::Body { .. }), "{e}");
        assert!(!e.is_corrupt());
    }
}

/// A record of a build before the field is of a run on SlateDB, the only store there was.
#[test]
fn a_record_without_a_store_is_of_slatedb() {
    let start = files(3, N, true, true).start.unwrap();
    let mut body = serde_json::to_value(&start).unwrap();
    assert!(
        body.as_object_mut()
            .unwrap()
            .remove("state_store")
            .is_some()
    );
    let read: GenerationStart = serde_json::from_value(body).unwrap();
    assert_eq!(read.state_store.as_deref(), Some("slatedb"));

    let stores = |s: &str| vec![s.to_owned()];
    assert_eq!(read.state_format_in(&stores("slatedb")), Some(N));
    assert_eq!(read.state_format_in(&stores("native")), None);
    assert_eq!(read.state_format_in(&[]), Some(N));
}
