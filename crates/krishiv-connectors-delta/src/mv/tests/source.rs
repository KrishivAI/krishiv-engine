// SPDX-License-Identifier: Apache-2.0
//! What a view must do about the commits a source table gained since it was last read.

use std::collections::BTreeSet;

use serde_json::{Value, json};

use super::{Env, TABLE_ID, add, base_fields, field, info, metadata, mv_config, with};
use crate::mv::source::{PartitionKey, Rebuild, SourceChange};

fn changes(env: &Env, since: u64) -> (u64, SourceChange) {
    let read = env
        .rt
        .block_on(env.mv.source_changes(since, TABLE_ID))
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
        .block_on(env.mv.source_changes(0, "another-id"))
        .unwrap();
    assert_eq!(read.change, SourceChange::TableReplaced);
}

#[test]
fn a_cleaned_up_start_version_is_history_expired() {
    let mut env = Env::bare();
    let head = write(&mut env, &[add("a.parquet", true)]);
    std::fs::remove_file(env.log.join(format!("{:020}.json", 0))).unwrap();
    assert_eq!(changes(&env, 0), (head, SourceChange::HistoryExpired));
}
