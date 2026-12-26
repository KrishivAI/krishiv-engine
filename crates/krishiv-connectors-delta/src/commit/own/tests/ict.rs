// SPDX-License-Identifier: Apache-2.0
//! Turning in-commit timestamps on for an existing table (design Q5, the part without Spark): the
//! enablement's version and time in the table's properties, and the tables that are refused.

use delta_kernel::actions::Metadata;

use super::*;
use crate::commit::actions::{ENABLE_ICT_FEATURE, MetadataChange};

const ENABLE: &str = "delta.enableInCommitTimestamps";
const VERSION: &str = "delta.inCommitTimestampEnablementVersion";
const TIMESTAMP: &str = "delta.inCommitTimestampEnablementTimestamp";

/// The newest metadata of `env`'s table with in-commit timestamps on.
fn enabled(env: &Env) -> Metadata {
    let snapshot = env.snapshot();
    let mut m = serde_json::to_value(snapshot.table_configuration().metadata()).unwrap();
    m["configuration"][ENABLE] = json!("true");
    serde_json::from_value(m).unwrap()
}

/// `SET TBLPROPERTIES` to the metadata `change`, with the table feature.
fn set(change: MetadataChange) -> StagedCommit {
    StagedCommit {
        operation: CommitOperation::AlterTable,
        operation_parameters: Vec::new(),
        actions: TableActions {
            metadata: Some(change),
            protocol: Some(ProtocolChange {
                add: vec!["inCommitTimestamp".to_owned()],
                drop: Vec::new(),
            }),
            ..TableActions::default()
        },
        ..staged()
    }
}

/// A stamp of a table without in-commit timestamps, whose last commit file is from `file_ms`.
fn at(now_ms: i64, file_ms: Option<i64>) -> Stamp {
    Stamp {
        previous_file_ms: file_ms,
        ..stamp(now_ms, None)
    }
}

/// A writer 7 table without the feature.
fn writer_seven() -> Env {
    Env::of("partitioned").with_properties(&[], &["domainMetadata"])
}

/// Asserts that `own` turns in-commit timestamps on at `version` and `ms`.
#[track_caller]
fn assert_enabled(own: &[Value], version: u64, ms: i64) {
    assert_eq!(own[0]["commitInfo"]["inCommitTimestamp"], json!(ms));
    let features = &own[1]["protocol"]["writerFeatures"];
    let features = features.as_array().unwrap();
    assert!(
        features.contains(&json!("inCommitTimestamp")),
        "{features:?}"
    );
    let configuration = &own[2]["metaData"]["configuration"];
    assert_eq!(configuration[ENABLE], json!("true"));
    // Strings, as delta-spark writes them (`own-commit/OWN-COMMIT-protocol.json`, `ict_w2`).
    assert_eq!(configuration[VERSION], json!(version.to_string()));
    assert_eq!(configuration[TIMESTAMP], json!(ms.to_string()));
}

#[test]
fn the_enablement_is_the_commits_version_and_time() {
    let env = writer_seven();
    let next = env.snapshot().version() + 1;
    let change = || set(MetadataChange::Evolve(enabled(&env)));

    let own = env.own(change(), at(1_000, Some(500)));
    assert_enabled(&own, next, 1_000);
    assert!(is_blind(&own));
    // The clock is behind the last commit's file, or equal to it.
    assert_enabled(&env.own(change(), at(1_000, Some(4_000))), next, 4_001);
    assert_enabled(&env.own(change(), at(1_000, Some(1_000))), next, 1_001);
    // Log cleanup took the last commit's file.
    assert_enabled(&env.own(change(), at(1_000, None)), next, 1_000);
}

#[test]
fn a_later_attempt_writes_its_own_version() {
    let env = writer_seven();
    let first = env.snapshot().version() + 1;
    let change = set(MetadataChange::Evolve(enabled(&env)));
    assert_enabled(&env.own(change.clone(), at(1_000, None)), first, 1_000);

    let env = env.with_properties(&[], &[]);
    assert_enabled(&env.own(change, at(2_000, None)), first + 1, 2_000);
}

#[test]
fn an_earlier_enablement_is_overwritten() {
    let env = Env::of("partitioned").with_properties(
        &[(ENABLE, "false"), (VERSION, "1"), (TIMESTAMP, "7")],
        &["domainMetadata"],
    );
    let next = env.snapshot().version() + 1;
    let own = env.own(
        set(MetadataChange::Evolve(enabled(&env))),
        at(1_000, Some(500)),
    );
    assert_enabled(&own, next, 1_000);
}

#[test]
fn other_property_changes_write_no_enablement() {
    let env = writer_seven();
    let snapshot = env.snapshot();
    let mut m = serde_json::to_value(snapshot.table_configuration().metadata()).unwrap();
    m["configuration"]["k"] = json!("v");
    let m = serde_json::from_value(m).unwrap();
    let mut change = set(MetadataChange::Evolve(m));
    change.actions.protocol = None;
    let own = env.own(change, at(1_000, Some(500)));
    assert_eq!(own[0]["commitInfo"].get("inCommitTimestamp"), None);
    let configuration = &own[1]["metaData"]["configuration"];
    assert_eq!(configuration["k"], json!("v"));
    assert_eq!(configuration.get(VERSION), None);
    assert_eq!(configuration.get(TIMESTAMP), None);
}

#[test]
fn files_a_replace_and_a_legacy_protocol_are_refused() {
    let env = writer_seven();
    let with_files = StagedCommit {
        adds: vec![partitioned_adds()],
        ..set(MetadataChange::Evolve(enabled(&env)))
    };
    let replace = set(MetadataChange::Replace(enabled(&env)));
    for staged in [with_files, replace] {
        let error = env.refused(staged);
        assert!(error.contains(ENABLE_ICT_FEATURE), "{error}");
    }

    let legacy = Env::of("partitioned");
    let protocol = legacy.snapshot().table_configuration().protocol().clone();
    assert!(protocol.min_writer_version() < 7);
    let error = legacy.refused(set(MetadataChange::Evolve(enabled(&legacy))));
    assert!(error.contains(ENABLE_ICT_FEATURE), "{error}");
}
