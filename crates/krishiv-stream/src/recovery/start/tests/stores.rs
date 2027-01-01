// SPDX-License-Identifier: Apache-2.0
//! The state store in a start: what the generation record says, that format versions of two stores
//! are never compared, and the formats inside the state files.

use super::token::refused_as;
use super::*;

/// The start entry and record of generation 1 on `store`, over `ran(&[1])`, that died after its
/// `.restore`.
async fn restored_on(log: &CheckpointLog, store: Option<&str>, version: u16) {
    started_again(log, &[1], 1).await;
    let record = GenerationStart {
        state_store: store.map(str::to_owned),
        ..gen_start(version)
    };
    log.create_start(1, &record).await.unwrap();
    log.create_restore(1, &fresh_restore()).await.unwrap();
}

#[tokio::test]
async fn the_generation_record_names_the_store_the_run_writes() {
    for (stores, named) in [(vec!["memory".to_owned()], Some("memory")), (vec![], None)] {
        let (_, log) = log();
        let config = StartConfig {
            state_backends: stores,
            ..config()
        };
        start(&log, &config, &Fake::default()).await.unwrap();
        let g = log.generations(None).await.unwrap();
        let record = g[0].start.as_ref().unwrap();
        assert_eq!(record.state_store.as_deref(), named);
    }
}

/// Each store counts its format versions for itself: version 7 of another one says nothing about
/// this build's version 1.
#[tokio::test]
async fn a_format_version_of_another_store_is_not_compared() {
    let (_, log) = ran(&[1]).await;
    restored_on(&log, Some("another"), 7).await;
    assert!(start(&log, &config(), &Fake::default()).await.is_ok());

    let (_, log) = ran(&[1]).await;
    restored_on(&log, Some("memory"), 7).await;
    let r = start(&log, &config(), &Fake::default()).await;
    assert_eq!(
        class(&r),
        Some(ErrorClass::InvalidLogVersionMaxSupportedVersion)
    );
}

/// A build that cannot read the state files must not stop the run that can.
#[tokio::test]
async fn state_files_of_a_newer_format_are_refused_before_anything_is_written() {
    let (_, log) = ran(&[1, 2]).await;
    let checks = Fake {
        newer_files_at: Some(2),
        ..Fake::default()
    };
    let r = start(&log, &config(), &checks).await;
    refused_as(r, "INVALID_LOG_VERSION");
    wrote_nothing(&log, &[0, 1, 2], 0).await;
    assert!(checks.fall_backs.lock().unwrap().is_empty());
}
