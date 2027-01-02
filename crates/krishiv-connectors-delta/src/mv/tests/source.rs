// SPDX-License-Identifier: Apache-2.0
//! What a view must do about the commits a source table gained since it was last read.

use std::collections::BTreeSet;

use serde_json::{Value, json};

use super::{Env, TABLE_ID, add, base_fields, field, info, metadata, mv_config, with};
use crate::mv::source::{PartitionKey, Rebuild, SourceChange, log_builds};

fn changes(env: &Env, since: u64) -> (u64, SourceChange) {
    let read = env
        .rt
        .block_on(env.mv.source_changes(since, None, TABLE_ID, None))
        .unwrap();
    (read.head, read.change)
}

fn file(action: &str, path: &str, p: &str) -> Value {
    json!({ action: {
        "path": path, "partitionValues": {"p": p}, "size": 10,
        "modificationTime": 1, "deletionTimestamp": 1, "dataChange": true,
    }})
}

fn write(env: &mut Env, actions: &[Value]) -> u64 {
    let mut all = vec![info("WRITE", &json!({}))];
    all.extend_from_slice(actions);
    env.commit(&all)
}

/// A source at `since` partitioned by `p`, with `config`.
fn partitioned(config: &Value) -> (Env, u64) {
    let mut env = Env::bare();
    let mut fields = base_fields();
    fields.as_array_mut().unwrap().push(field("p", true));
    let since = env.commit(&[metadata(TABLE_ID, &fields, &["p"], config)]);
    (env, since)
}

fn parts(values: &[&str]) -> SourceChange {
    let keys: BTreeSet<PartitionKey> = values
        .iter()
        .map(|v| vec![("p".to_owned(), Some((*v).to_owned()))])
        .collect();
    SourceChange::NoUndo(Rebuild::Partitions(keys))
}

const WHOLE: SourceChange = SourceChange::NoUndo(Rebuild::Whole);

#[test]
fn no_new_commit_is_unchanged() {
    let env = Env::bare();
    assert_eq!(changes(&env, 0), (0, SourceChange::Unchanged));
}

#[test]
fn appends_are_appended_and_a_compaction_alone_is_unchanged() {
    let mut env = Env::bare();
    let compacted = write(&mut env, &[add("c.parquet", false)]);
    assert_eq!(changes(&env, 0), (compacted, SourceChange::Unchanged));
    let appended = write(&mut env, &[add("a.parquet", true)]);
    assert_eq!(changes(&env, 0), (appended, SourceChange::Appended));
}

#[test]
fn a_rewrite_committed_with_an_append_removes_nothing() {
    let mut env = Env::bare();
    let head = write(
        &mut env,
        &[
            super::remove("a.parquet", false),
            add("c.parquet", false),
            add("b.parquet", true),
        ],
    );
    assert_eq!(changes(&env, 0), (head, SourceChange::Appended));
}

#[test]
fn an_overwrite_without_the_change_feed_has_no_undo() {
    let mut env = Env::bare();
    let head = write(
        &mut env,
        &[super::remove("a.parquet", true), add("b.parquet", true)],
    );
    assert_eq!(changes(&env, 0), (head, WHOLE));
}

#[test]
fn only_the_partitions_the_overwrite_touched_are_rebuilt() {
    let (mut env, since) = partitioned(&mv_config());
    write(&mut env, &[file("add", "n.parquet", "9")]);
    let head = write(
        &mut env,
        &[
            file("remove", "a.parquet", "1"),
            file("add", "b.parquet", "2"),
        ],
    );
    assert_eq!(changes(&env, since), (head, parts(&["1", "2"])));
}

#[test]
fn deletes_with_the_change_feed_are_changes() {
    let feed = with(&mv_config(), "delta.enableChangeDataFeed", "true");
    let (mut env, since) = partitioned(&feed);
    let head = write(&mut env, &[file("remove", "a.parquet", "1")]);
    write(&mut env, &[file("add", "b.parquet", "2")]);
    assert_eq!(changes(&env, since), (head + 1, SourceChange::Changed));
}

#[test]
fn one_commit_without_the_feed_rebuilds_every_partition_the_range_removed_from() {
    let feed = with(&mv_config(), "delta.enableChangeDataFeed", "true");
    let (mut env, since) = partitioned(&feed);
    write(&mut env, &[file("remove", "a.parquet", "1")]);
    let mut fields = base_fields();
    fields.as_array_mut().unwrap().push(field("p", true));
    env.alter(&fields, &["p"], &mv_config());
    let head = write(&mut env, &[file("remove", "b.parquet", "2")]);
    assert_eq!(changes(&env, since), (head, parts(&["1", "2"])));
}

#[test]
fn a_remove_without_partition_values_rebuilds_the_whole_table() {
    let (mut env, since) = partitioned(&mv_config());
    write(&mut env, &[super::remove("a.parquet", true)]);
    assert_eq!(changes(&env, since).1, WHOLE);
}

#[test]
fn column_mapping_rebuilds_the_whole_table() {
    let mapped = with(&mv_config(), "delta.columnMapping.mode", "name");
    let (mut env, since) = partitioned(&mapped);
    write(&mut env, &[file("remove", "a.parquet", "1")]);
    assert_eq!(changes(&env, since).1, WHOLE);
}

#[test]
fn a_new_schema_or_another_table_is_not_read_as_changes() {
    let mut env = Env::bare();
    let mut fields = base_fields();
    fields.as_array_mut().unwrap().push(field("x", true));
    let head = env.alter(&fields, &[], &mv_config());
    assert_eq!(changes(&env, 0), (head, SourceChange::SchemaChanged));
    let read = env
        .rt
        .block_on(env.mv.source_changes(0, None, "another-id", None))
        .unwrap();
    assert_eq!(read.change, SourceChange::TableReplaced);
}

/// A refresh that pinned `to` does not read what came after it.
#[test]
fn commits_after_the_pinned_version_do_not_count() {
    let mut env = Env::bare();
    let to = write(&mut env, &[add("a.parquet", true)]);
    let mut fields = base_fields();
    fields.as_array_mut().unwrap().push(field("x", true));
    env.alter(&fields, &[], &mv_config());
    let up_to = |env: &Env, since, to| {
        let read = env.mv.source_changes(since, Some(to), TABLE_ID, None);
        let read = env.rt.block_on(read).unwrap();
        (read.head, read.change)
    };
    assert_eq!(changes(&env, 0).1, SourceChange::SchemaChanged);
    assert_eq!(up_to(&env, 0, to), (to, SourceChange::Appended));
    assert_eq!(up_to(&env, to, to), (to, SourceChange::Unchanged));
    // A table created again at the same path can have got to the same version.
    let read = env.mv.source_changes(to, Some(to), "another-id", None);
    let read = env.rt.block_on(read).unwrap();
    assert_eq!((read.head, read.change), (to, SourceChange::TableReplaced));
    // Another table is there by now; the log up to `to` is still that of this one.
    env.commit(&[metadata("another-id", &fields, &[], &mv_config())]);
    assert_eq!(changes(&env, 0).1, SourceChange::TableReplaced);
    assert_eq!(up_to(&env, 0, to), (to, SourceChange::Appended));
}

#[test]
fn a_cleaned_up_start_version_is_history_expired() {
    let mut env = Env::bare();
    let head = write(&mut env, &[add("a.parquet", true)]);
    std::fs::remove_file(env.log.join(format!("{:020}.json", 0))).unwrap();
    assert_eq!(changes(&env, 0), (head, SourceChange::HistoryExpired));
}

/// A cleanup removes the commits before a checkpoint by their age, so the one of the start version can be left.
#[test]
fn a_start_version_that_cannot_be_built_is_history_expired() {
    let mut env = Env::bare();
    let since = write(&mut env, &[add("a.parquet", true)]);
    let head = write(&mut env, &[add("b.parquet", true)]);
    assert_eq!(changes(&env, since), (head, SourceChange::Appended));
    std::fs::remove_file(env.log.join(format!("{:020}.json", 0))).unwrap();
    assert!(env.log.join(format!("{since:020}.json")).exists());
    assert_eq!(changes(&env, since), (head, SourceChange::HistoryExpired));
}

/// The kernel passes over an empty checkpoint file, so it builds no version.
#[test]
fn an_empty_checkpoint_does_not_build_the_start_version() {
    let files: [&[&str]; 2] = [
        &["checkpoint.parquet"],
        &[
            "checkpoint.0000000001.0000000002.parquet",
            "checkpoint.0000000002.0000000002.parquet",
        ],
    ];
    for checkpoint in files {
        let mut env = Env::bare();
        let since = write(&mut env, &[add("a.parquet", true)]);
        let head = write(&mut env, &[add("b.parquet", true)]);
        for file in checkpoint {
            std::fs::write(env.log.join(format!("{since:020}.{file}")), "").unwrap();
        }
        std::fs::remove_file(env.log.join(format!("{:020}.json", 0))).unwrap();
        assert_eq!(changes(&env, since), (head, SourceChange::HistoryExpired));
    }
}

#[test]
fn a_start_version_that_is_damaged_is_an_error() {
    let mut env = Env::bare();
    let since = write(&mut env, &[add("a.parquet", true)]);
    write(&mut env, &[add("b.parquet", true)]);
    std::fs::write(env.log.join(format!("{:020}.json", 0)), "{").unwrap();
    let read = env.mv.source_changes(since, None, TABLE_ID, None);
    assert!(env.rt.block_on(read).is_err());
}

#[test]
fn a_version_is_built_from_a_whole_checkpoint_or_the_first_commit() {
    let builds = |files: &[&str], version| {
        let names: Vec<String> = (files.iter())
            .map(|file| {
                let (at, rest) = file.split_once('.').unwrap();
                format!("{:020}.{rest}", at.parse::<u64>().unwrap())
            })
            .collect();
        log_builds(&names, version)
    };
    assert!(builds(&["0.json", "1.json"], 1));
    assert!(!builds(&["1.json", "2.json"], 2));
    assert!(!builds(&["0.json", "2.json"], 2));
    let uuid = "1.checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json";
    for checkpoint in ["1.checkpoint.parquet", uuid] {
        assert!(builds(&[checkpoint, "2.json"], 2));
        assert!(builds(&[checkpoint, "2.json"], 1));
        assert!(!builds(&[checkpoint, "3.json"], 3));
        // A checkpoint of a later version does not help.
        assert!(!builds(&[checkpoint, "1.json"], 0));
    }
    let parts = [
        "1.checkpoint.0000000001.0000000002.parquet",
        "1.checkpoint.0000000002.0000000002.parquet",
        "2.json",
    ];
    assert!(builds(&parts, 2));
    assert!(!builds(&parts[1..], 2));
    // Names that a reader of the log passes over.
    for stray in [
        &["1.checkpoint.tmp.parquet"][..],
        &["1.checkpoint.1.1.parquet"],
        &["1.checkpoint.0000000000.0000000001.parquet"],
        &["1.checkpoint.+000000001.0000000001.parquet"],
        &[
            "1.checkpoint.0000000001.0000000002.parquet",
            "1.checkpoint.0000000003.0000000002.parquet",
        ],
    ] {
        assert!(!builds(&[stray, &["2.json"]].concat(), 2), "{stray:?}");
    }
}

/// What a view that reads the columns `read` does about the commits after `since`.
fn reading(env: &Env, since: u64, read: &[&str]) -> SourceChange {
    let read: BTreeSet<String> = read.iter().map(|c| (*c).to_owned()).collect();
    env.rt
        .block_on(env.mv.source_changes(since, None, TABLE_ID, Some(&read)))
        .unwrap()
        .change
}

/// `field` with a column id.
fn with_id(name: &str, id: i64) -> Value {
    let mut f = field(name, true);
    f["metadata"] = json!({
        "delta.columnMapping.id": id,
        "delta.columnMapping.physicalName": format!("col-{id}"),
    });
    f
}

/// A table whose schemas were `schemas`, one commit each, and the version of the first.
fn altered(schemas: &[Value], config: &Value) -> (Env, u64) {
    let mut env = Env::bare();
    let mut versions = Vec::new();
    for fields in schemas {
        versions.push(env.commit(&[metadata(TABLE_ID, fields, &[], config)]));
    }
    (env, versions[0])
}

#[test]
fn a_column_the_view_does_not_read_may_be_added_and_dropped() {
    let mapped = with(&mv_config(), "delta.columnMapping.mode", "name");
    let (a, b, c) = (with_id("a", 1), with_id("b", 2), with_id("c", 3));
    let (mut env, since) = altered(&[json!([a, b]), json!([a, b, c]), json!([a, c])], &mapped);
    assert_eq!(reading(&env, since, &["a"]), SourceChange::Unchanged);
    write(&mut env, &[add("n.parquet", true)]);
    assert_eq!(reading(&env, since, &["A"]), SourceChange::Appended);
    assert_eq!(
        reading(&env, since, &["a", "b"]),
        SourceChange::SchemaChanged
    );
    assert_eq!(changes(&env, since).1, SourceChange::SchemaChanged);
}

#[test]
fn a_dropped_and_added_column_is_a_schema_change() {
    // Without column ids the first and the last schema are equal.
    let (a, b) = (field("a", true), field("b", true));
    let (env, since) = altered(&[json!([a, b]), json!([a]), json!([a, b])], &mv_config());
    assert_eq!(reading(&env, since, &["b"]), SourceChange::SchemaChanged);
    assert_eq!(reading(&env, since, &["a"]), SourceChange::Unchanged);
}

#[test]
fn columns_that_swapped_names_are_a_schema_change() {
    let mapped = with(&mv_config(), "delta.columnMapping.mode", "name");
    let before = json!([with_id("a", 1), with_id("b", 2)]);
    let after = json!([with_id("b", 1), with_id("a", 2)]);
    let (env, since) = altered(&[before, after], &mapped);
    assert_eq!(reading(&env, since, &["a"]), SourceChange::SchemaChanged);
}

#[test]
fn nullability_and_nested_fields_of_a_read_column_are_a_schema_change() {
    let nested = |names: &[&str]| {
        let fields: Vec<Value> = names.iter().map(|n| field(n, true)).collect();
        let mut s = field("s", true);
        s["type"] = json!({"type": "struct", "fields": fields});
        s
    };
    let (env, since) = altered(
        &[
            json!([field("a", false), field("b", true), nested(&["x"])]),
            json!([field("a", true), field("b", true), nested(&["x", "y"])]),
        ],
        &mv_config(),
    );
    assert_eq!(reading(&env, since, &["a"]), SourceChange::SchemaChanged);
    assert_eq!(reading(&env, since, &["s"]), SourceChange::SchemaChanged);
    assert_eq!(reading(&env, since, &["b"]), SourceChange::Unchanged);
}

#[test]
fn a_column_the_start_version_does_not_have_is_a_schema_change() {
    let (a, b) = (field("a", true), field("b", true));
    let (env, since) = altered(&[json!([a]), json!([a, b])], &mv_config());
    assert_eq!(reading(&env, since, &["b"]), SourceChange::SchemaChanged);
}
