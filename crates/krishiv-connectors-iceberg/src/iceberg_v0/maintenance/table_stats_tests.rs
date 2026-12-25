// SPDX-License-Identifier: Apache-2.0
//! `compute_table_stats`'s column arguments (Java's checks and texts) and its commit loop: a
//! conflict, a duplicate's conflict, an unknown answer, the retry budget, a replaced table and a
//! snapshot expired meanwhile.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64};

use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use serde_json::json;

use super::super::super::commit_tests::TestClock;
use super::super::super::refs_tests::{Before, Memory, branch, table};
use super::*;

fn schema() -> Schema {
    serde_json::from_value(json!({"type": "struct", "schema-id": 0,
    "identifier-field-ids": [1], "fields": [
        {"id": 1, "name": "id", "required": true, "type": "long"},
        {"id": 2, "name": "name", "required": false, "type": "string"},
        {"id": 3, "name": "u", "required": false, "type": "uuid"},
        {"id": 4, "name": "s", "required": false, "type": {"type": "struct", "fields": [
            {"id": 5, "name": "a", "required": false, "type": "int"},
        ]}},
        {"id": 6, "name": "l", "required": false, "type": {
            "type": "list", "element-id": 7, "element-required": false, "element": "int",
        }},
    ]}))
    .unwrap()
}

/// The paths and field ids of a call's columns, or its error's message.
fn columns(names: Option<&[&str]>) -> Result<Vec<(String, i32)>, String> {
    let names: Option<Vec<String>> = names.map(|n| n.iter().map(|&n| n.to_owned()).collect());
    let (paths, sketched) =
        resolve("lake.db.t", &schema(), names.as_deref()).map_err(|e| e.to_string())?;
    assert!(sketched.iter().enumerate().all(|(i, c)| c.index == i));
    Ok(paths
        .iter()
        .map(|p| p.join("."))
        .zip(sketched.iter().map(|c| c.field_id))
        .collect())
}

fn named(columns: &[(&str, i32)]) -> Result<Vec<(String, i32)>, String> {
    Ok(columns.iter().map(|&(n, id)| (n.to_owned(), id)).collect())
}

#[test]
fn without_a_list_every_top_level_primitive_is_counted() {
    assert_eq!(columns(None), named(&[("id", 1), ("name", 2), ("u", 3)]));
}

#[test]
fn a_list_keeps_its_order_drops_repeats_and_may_name_a_nested_column() {
    assert_eq!(
        columns(Some(&["s.a", "id", "s.a"])),
        named(&[("s.a", 5), ("id", 1)])
    );
}

#[test]
fn a_uuid_is_sketched_as_its_text() {
    let (_, sketched) = resolve("lake.db.t", &schema(), Some(&["u".to_owned()])).unwrap();
    assert!(matches!(sketched[0].ty, IcebergType::String));
}

#[test]
fn columns_that_cannot_be_counted_are_refused_with_javas_texts() {
    let e = columns(Some(&["ID"])).unwrap_err();
    assert!(
        e.contains(
            "Can't find column ID in table {\n  1: id: required long (id)\n  2: name: optional string\n"
        ),
        "{e}"
    );
    let e = columns(Some(&["id", "s"])).unwrap_err();
    assert!(
        e.contains(
            "Can't compute stats on non-primitive type column: s (struct<5: a: optional int>)"
        ),
        "{e}"
    );
    let e = columns(Some(&["l.element"])).unwrap_err();
    assert!(e.contains("a column inside a list or a map"), "{e}");
    let nested: Schema = serde_json::from_value(json!({"type": "struct", "schema-id": 0,
    "fields": [{"id": 1, "name": "l", "required": false, "type": {
        "type": "list", "element-id": 2, "element-required": false, "element": "int",
    }}]}))
    .unwrap();
    let e = resolve("lake.db.t", &nested, None).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergProcedureArgument);
    assert!(e.to_string().contains("No columns found to compute stats"));
}

fn file(path: &str) -> StatisticsFile {
    StatisticsFile {
        snapshot_id: 1,
        statistics_path: path.to_owned(),
        file_size_in_bytes: 10,
        file_footer_size_in_bytes: 5,
        key_metadata: None,
        blob_metadata: Vec::new(),
    }
}

const PATH: &str = "file:/wh/db/t/metadata/1-new.stats";

fn two_snapshots() -> Memory {
    Memory::new(table(
        &[(1, None), (2, Some(1))],
        json!({"main": branch(2)}),
    ))
}

/// Commits [`PATH`] for snapshot 1 with `retries`; the outcome and the waits between requests.
fn commit(on: &Memory, retries: u32) -> (Result<(), Failure>, usize) {
    let clock = TestClock {
        now: AtomicI64::new(0),
        waits: Mutex::default(),
        max_jitter: AtomicBool::new(false),
    };
    let props = HashMap::from([("commit.retry.num-retries".to_owned(), retries.to_string())]);
    let base = on.metadata();
    let done = block_on(
        StatisticsCommit {
            table: on,
            clock: &clock,
            budget: &Budget::from_properties(&props).unwrap(),
            write_id: "w",
        }
        .run(&base, file(PATH)),
    );
    let waits = clock.waits.lock().unwrap().len();
    (done, waits)
}

fn committed(on: &Memory) -> Option<String> {
    on.metadata()
        .statistics_for_snapshot(1)
        .map(|s| s.statistics_path.clone())
}

fn not_applied(done: Result<(), Failure>) -> KrishivError {
    match done {
        Err(Failure::NotApplied(e)) => e,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_commit_replaces_the_snapshots_statistics_and_adds_no_snapshot() {
    let on = two_snapshots().then(Before::Other(vec![TableUpdate::SetStatistics {
        statistics: file("file:/wh/db/t/metadata/1-old.stats"),
    }]));
    let (done, waits) = commit(&on, 4);
    done.unwrap();
    assert_eq!((committed(&on).as_deref(), waits), (Some(PATH), 0));
    assert_eq!(on.metadata().snapshots().count(), 2);
    assert_eq!(on.metadata().current_snapshot_id(), Some(2));
}

#[test]
fn a_conflict_is_retried() {
    let on = two_snapshots().then(Before::Refused).then(Before::Refused);
    let (done, waits) = commit(&on, 4);
    done.unwrap();
    assert_eq!((on.requests(), waits), (3, 2));
    assert_eq!(committed(&on).as_deref(), Some(PATH));
}

/// The duplicate of a request that landed answers a conflict: the table shows the file.
#[test]
fn a_duplicates_conflict_is_a_success() {
    for retries in [0, 4] {
        let on = two_snapshots().then(Before::Duplicated);
        commit(&on, retries).0.unwrap();
        assert_eq!(on.requests(), 1);
    }
}

#[test]
fn an_unknown_answer_is_not_resent() {
    let on = two_snapshots().then(Before::Unknown);
    match commit(&on, 4).0 {
        Err(Failure::Unknown(e)) => assert_eq!(
            e.error_class(),
            ErrorClass::KrishivIcebergCommitStateUnknown
        ),
        other => panic!("{other:?}"),
    }
    assert_eq!(on.requests(), 1);
}

#[test]
fn the_retry_budget_ends_the_loop() {
    let on = two_snapshots().then(Before::Refused).then(Before::Refused);
    let (done, waits) = commit(&on, 1);
    assert_eq!(
        not_applied(done).error_class(),
        ErrorClass::KrishivIcebergCommitFailed
    );
    assert_eq!((on.requests(), waits), (2, 1));
    assert_eq!(committed(&on), None);
}

#[test]
fn a_replaced_table_gets_no_statistics() {
    let on = two_snapshots().then(Before::Replaced);
    let e = not_applied(commit(&on, 4).0);
    assert!(e.to_string().contains("replaced by another"), "{e}");
    assert_eq!((on.requests(), committed(&on)), (1, None));
}

#[test]
fn a_snapshot_expired_meanwhile_ends_the_retries() {
    let on = two_snapshots().then(Before::RefusedAfter(vec![TableUpdate::RemoveSnapshots {
        snapshot_ids: vec![1],
    }]));
    let e = not_applied(commit(&on, 4).0);
    assert!(e.to_string().contains("Snapshot not found: 1"), "{e}");
    assert_eq!(on.requests(), 1);
}
