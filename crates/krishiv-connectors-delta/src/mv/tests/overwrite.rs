// SPDX-License-Identifier: Apache-2.0
//! The Delta MV sink's full refresh (`mv/sink.rs` `overwrite`) through krishiv-exec's
//! `commit_overwrite` (design §2.5): every live file removed whoever wrote it, Q's rows added,
//! the mark carried; empty Q still commits; the refused heads write nothing; nullability and
//! comments are not compared; a replay is a no-op.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_exec::mv_table::{ConstraintChange, SinkCommit, commit_overwrite};

use super::sink::{batch, committed, group};
use super::*;

fn q() -> SchemaRef {
    batch(&[]).schema()
}

impl Env {
    pub(super) fn overwrite_as(
        &self,
        epoch: u64,
        table_id: &str,
        q: SchemaRef,
        rows: Vec<RecordBatch>,
    ) -> SinkCommit {
        let sink = self.sink();
        self.rt
            .block_on(commit_overwrite(&sink, &group(epoch), table_id, q, rows))
            .unwrap()
    }

    fn overwrite(&self, epoch: u64, rows: Vec<RecordBatch>) -> SinkCommit {
        self.overwrite_as(epoch, TABLE_ID, q(), rows)
    }
}

fn refused(c: &SinkCommit) -> MetadataChange {
    match c {
        SinkCommit::NotClean(TableCheck::MetadataChanged { change, .. }) => change.clone(),
        other => panic!("expected NotClean(MetadataChanged), got {other:?}"),
    }
}

#[test]
fn an_overwrite_removes_every_live_file_and_carries_the_mark() {
    let mut env = Env::new();
    env.commit(&[info("WRITE", &json!({})), add("f.parquet", true)]);
    let version = committed(&env.overwrite(1, vec![batch(&[1, 2]), batch(&[3])]));
    let actions = env.actions(version);
    let mut removed: Vec<&str> = actions
        .iter()
        .filter_map(|a| a.get("remove")?.get("path")?.as_str())
        .collect();
    removed.sort_unstable();
    assert_eq!(removed, ["f.parquet", "own-0.parquet"], "{actions:?}");
    assert_eq!(actions.iter().filter(|a| a.get("add").is_some()).count(), 1);
    assert!(
        actions.iter().all(|a| a.get("metaData").is_none()),
        "the schema is kept"
    );
    assert!(
        actions
            .iter()
            .any(|a| a["txn"]["appId"] == own().delta_app_id() && a["txn"]["version"] == 1),
        "{actions:?}"
    );
    let info = actions.iter().find_map(|a| a.get("commitInfo")).unwrap();
    assert_eq!(info["operation"], "WRITE");
    assert_eq!(info["operationParameters"]["mode"], "Overwrite");
    assert_eq!(info["operationMetrics"]["numRemovedFiles"], "2");
    assert_eq!(info["operationMetrics"]["numOutputRows"], "3");
    assert_eq!(
        info["tags"]["krishiv.mv.sourceVersions"],
        r#"{"cat.db.src":"7"}"#
    );
    assert_eq!(env.data_files(), 1);
    // The next incremental check from the overwrite's version is clean.
    assert!(
        matches!(env.check(version), TableCheck::Clean { .. }),
        "the next check from the overwrite is clean"
    );
}

#[test]
fn an_empty_q_still_commits_and_over_an_empty_table_is_a_marker() {
    let env = Env::new();
    let first = committed(&env.overwrite(1, Vec::new()));
    let actions = env.actions(first);
    assert_eq!(
        actions.iter().filter(|a| a.get("remove").is_some()).count(),
        1
    );
    assert_eq!(actions.iter().filter(|a| a.get("add").is_some()).count(), 0);
    let second = committed(&env.overwrite(2, vec![batch(&[])]));
    assert_eq!(second, first + 1);
    let actions = env.actions(second);
    assert!(
        actions
            .iter()
            .all(|a| a.get("add").is_none() && a.get("remove").is_none()),
        "{actions:?}"
    );
    assert!(actions.iter().any(|a| a["txn"]["version"] == 2));
    assert_eq!(env.data_files(), 0);
}

#[test]
fn a_replayed_overwrite_is_a_no_op() {
    let mut env = Env::new();
    let version = committed(&env.overwrite(1, vec![batch(&[1])]));
    assert_eq!(
        env.overwrite(1, vec![batch(&[1])]),
        SinkCommit::NoOp {
            version: v(version)
        }
    );
    env.sync();
    assert_eq!(env.head(), version, "no commit was made");
    assert_eq!(env.data_files(), 1);
}

#[test]
fn a_replay_names_the_commit_that_carries_the_mark_not_a_later_foreign_one() {
    let mut env = Env::new();
    let version = committed(&env.overwrite(1, vec![batch(&[1])]));
    env.sync();
    let foreign = env.commit(&[info("WRITE", &json!({})), add("f.parquet", true)]);
    assert!(foreign > version);
    env.sync();
    assert_eq!(
        env.overwrite(1, vec![batch(&[1])]),
        SinkCommit::NoOp {
            version: v(version)
        }
    );
}

#[test]
fn the_sinks_own_group_landing_during_an_overwrite_is_removed_on_the_retry() {
    let mut env = Env::new();
    let head = env.head();
    // A replay of group 1 lands between the overwrite's read and its commit.
    let (log, app) = (env.log.clone(), own().delta_app_id());
    let root = url::Url::from_directory_path(env.log.parent().unwrap()).unwrap();
    let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let once = Arc::clone(&fired);
    crate::commit::revert::test_hooks::set_before_commit(
        &root,
        Arc::new(move || {
            if once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            let replay = [
                info("WRITE", &json!({})),
                json!({"txn": {"appId": app, "version": 1}}),
                add("replay.parquet", true),
            ];
            let text: String = replay.iter().map(|a| format!("{a}\n")).collect();
            std::fs::write(log.join(format!("{:020}.json", head + 1)), text).unwrap();
        }),
    );
    let version = committed(&env.overwrite(2, vec![batch(&[1, 2])]));
    assert!(fired.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(version, head + 2, "the replay took head + 1");
    let mut removed: Vec<String> = env
        .actions(version)
        .iter()
        .filter_map(|a| Some(a.get("remove")?.get("path")?.as_str()?.to_owned()))
        .collect();
    removed.sort();
    assert_eq!(removed, ["own-0.parquet", "replay.parquet"]);
    env.sync();
    assert_eq!(env.data_files(), 1, "Q's rows only");
}

#[test]
fn another_table_id_is_refused_before_anything_is_written() {
    let env = Env::new();
    let head = env.head();
    let c = env.overwrite_as(
        1,
        "8f0b4c1e-0000-4000-8000-0000000000ff",
        q(),
        vec![batch(&[1])],
    );
    assert_eq!(refused(&c), MetadataChange::TableReplaced);
    assert!(!env.has_commit(head + 1), "no commit was made");
    assert_eq!(env.data_files(), 0);
}

#[test]
fn a_replacement_table_holding_the_epoch_is_refused_not_replayed() {
    let mut env = Env::new();
    committed(&env.overwrite(1, vec![batch(&[1])]));
    env.sync();
    let next = env.head() + 1;
    // The sink itself, past `commit_overwrite`'s own mark check.
    let sink = env.sink();
    let c = env
        .rt
        .block_on(krishiv_exec::mv_table::MvSink::overwrite(
            &sink,
            &group(1),
            "8f0b4c1e-0000-4000-8000-0000000000ff",
            q(),
            vec![batch(&[1])],
        ))
        .unwrap();
    assert_eq!(refused(&c), MetadataChange::TableReplaced);
    assert!(!env.has_commit(next), "no commit was made");
}

#[test]
fn constraints_are_refused_a_check_before_a_not_null() {
    let mut env = Env::new();
    env.alter(
        &json!([field("k", false), field("v", true)]),
        &[],
        &with(&mv_config(), "delta.constraints.positive", "v > 0"),
    );
    let c = env.overwrite(1, vec![batch(&[1])]);
    assert_eq!(
        refused(&c),
        MetadataChange::Constraint(ConstraintChange::Check {
            name: "positive".to_owned()
        })
    );
    env.alter(
        &json!([field("k", false), field("v", true)]),
        &[],
        &mv_config(),
    );
    let c = env.overwrite(1, vec![batch(&[1])]);
    assert_eq!(
        refused(&c),
        MetadataChange::Constraint(ConstraintChange::NotNull {
            column: "k".to_owned()
        })
    );
    assert_eq!(env.data_files(), 0);
}

#[test]
fn a_nested_non_nullable_field_is_refused() {
    let mut env = Env::new();
    let nested = json!({"type": "struct", "fields": [field("x", false)]});
    env.alter(
        &json!([field("k", true), field("v", true), {"name": "s", "type": nested, "nullable": true, "metadata": {}}]),
        &[],
        &mv_config(),
    );
    let c = env.overwrite(1, vec![batch(&[1])]);
    assert_eq!(
        refused(&c),
        MetadataChange::Constraint(ConstraintChange::NotNull {
            column: "s.x".to_owned()
        })
    );
}

#[test]
fn nullability_and_comments_are_not_compared() {
    let mut env = Env::new();
    let commented =
        json!({"name": "k", "type": "long", "nullable": true, "metadata": {"comment": "the key"}});
    env.alter(&json!([commented, field("v", true)]), &[], &mv_config());
    let strict: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
    ]));
    let rows =
        vec![RecordBatch::try_new(Arc::clone(&strict), batch(&[1]).columns().to_vec()).unwrap()];
    let version = committed(&env.overwrite_as(1, TABLE_ID, strict, rows));
    let actions = env.actions(version);
    assert!(
        actions.iter().all(|a| a.get("metaData").is_none()),
        "{actions:?}"
    );
}

pub(super) fn wider() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
        Field::new("w", DataType::Int64, true),
    ]))
}

pub(super) fn wider_rows(keys: &[i64]) -> Vec<RecordBatch> {
    let b = batch(keys);
    let mut columns = b.columns().to_vec();
    columns.push(Arc::clone(&columns[1]));
    vec![RecordBatch::try_new(wider(), columns).unwrap()]
}

/// The `metaData` action of the commit at `version`, its schema parsed.
pub(super) fn new_metadata(env: &Env, version: u64) -> (Value, Value) {
    let actions = env.actions(version);
    let meta = actions
        .iter()
        .find_map(|a| a.get("metaData"))
        .unwrap_or_else(|| panic!("no metaData in {actions:?}"))
        .clone();
    let schema = serde_json::from_str(meta["schemaString"].as_str().unwrap()).unwrap();
    (meta, schema)
}

#[test]
fn a_changed_schema_is_put_back_in_the_overwrites_own_commit() {
    let mut env = Env::new();
    env.commit(&[info("WRITE", &json!({})), add("f.parquet", true)]);
    let head = env.head();
    let version = committed(&env.overwrite_as(1, TABLE_ID, wider(), wider_rows(&[1, 2])));
    assert_eq!(version, head + 1);
    let actions = env.actions(version);
    assert!(actions[0].get("commitInfo").is_some(), "{actions:?}");
    assert!(actions[1].get("metaData").is_some(), "{actions:?}");
    assert!(actions.iter().all(|a| a.get("protocol").is_none()));
    let info = &actions[0]["commitInfo"];
    assert_eq!(info["operation"], "WRITE");
    assert_eq!(info["operationParameters"]["mode"], "Overwrite");
    assert_eq!(info["readVersion"], head);
    let (meta, schema) = new_metadata(&env, version);
    assert_eq!(meta["id"], TABLE_ID);
    assert_eq!(meta["createdTime"], 1_700_000_000_000_i64);
    assert_eq!(meta["configuration"], mv_config());
    let names: Vec<_> = schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            (
                f["name"].as_str().unwrap(),
                f["nullable"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(names, [("k", true), ("v", true), ("w", true)]);
    let mut removed: Vec<&str> = actions
        .iter()
        .filter_map(|a| a.get("remove")?.get("path")?.as_str())
        .collect();
    removed.sort_unstable();
    assert_eq!(removed, ["f.parquet", "own-0.parquet"]);
    assert_eq!(actions.iter().filter(|a| a.get("add").is_some()).count(), 1);
    assert!(
        actions
            .iter()
            .any(|a| a["txn"]["appId"] == own().delta_app_id() && a["txn"]["version"] == 1),
        "{actions:?}"
    );
    assert_eq!(env.data_files(), 1);
    env.sync();
    assert!(matches!(env.check(version), TableCheck::Clean { .. }));
    // The kernel reads the new head: the same Q again writes no metaData.
    let next = committed(&env.overwrite_as(2, TABLE_ID, wider(), wider_rows(&[3])));
    assert!(
        env.actions(next)
            .iter()
            .all(|a| a.get("metaData").is_none()),
        "the reverted schema is the head's"
    );
}

#[test]
fn lost_mv_properties_are_put_back_with_the_schema_kept() {
    let mut env = Env::new();
    let commented =
        json!({"name": "k", "type": "long", "nullable": true, "metadata": {"comment": "the key"}});
    let mut config = mv_config();
    config["delta.enableDeletionVectors"] = json!("false");
    config["user.tag"] = json!("x");
    env.alter(&json!([commented, field("v", true)]), &[], &config);
    let version = committed(&env.overwrite(1, vec![batch(&[1])]));
    let (meta, schema) = new_metadata(&env, version);
    assert_eq!(meta["configuration"]["delta.enableDeletionVectors"], "true");
    assert_eq!(meta["configuration"]["user.tag"], "x");
    assert_eq!(schema["fields"][0]["metadata"]["comment"], "the key");
}

#[test]
fn a_revert_over_a_head_whose_in_commit_timestamp_is_ahead_stays_above_it() {
    let mut env = Env::new();
    // Year 2100: ahead of any clock the commit could read.
    let ahead = 4_102_444_800_000_i64;
    let mut config = mv_config();
    // A lost §2.4 property, so the overwrite reverts through the virtual head.
    config["delta.enableDeletionVectors"] = json!("false");
    config["delta.enableInCommitTimestamps"] = json!("true");
    let enabled_at = env.head() + 1;
    config["delta.inCommitTimestampEnablementVersion"] = json!(enabled_at.to_string());
    config["delta.inCommitTimestampEnablementTimestamp"] = json!(ahead.to_string());
    let at = env.commit(&[
        json!({"commitInfo": {"timestamp": 1_700_000_000_000_i64, "inCommitTimestamp": ahead,
            "operation": "SET TBLPROPERTIES"}}),
        protocol(&["deletionVectors", "inCommitTimestamp"]),
        metadata(TABLE_ID, &base_fields(), &[], &config),
    ]);
    assert_eq!(at, enabled_at);
    let version = committed(&env.overwrite(1, vec![batch(&[1])]));
    let ict = env
        .actions(version)
        .iter()
        .find_map(|a| a.get("commitInfo")?.get("inCommitTimestamp")?.as_i64())
        .unwrap();
    assert!(ict > ahead, "{ict} <= the head's {ahead}");
    assert_eq!(
        new_metadata(&env, version).0["configuration"]["delta.enableDeletionVectors"],
        "true"
    );
}

/// A foreign commit that turns on column mapping by name over `k` and `v` (ids 1 and 2).
pub(super) fn map_columns(env: &mut Env) {
    let mapped = |name: &str, id: i64| {
        json!({"name": name, "type": "long", "nullable": true, "metadata": {
            "delta.columnMapping.id": id,
            "delta.columnMapping.physicalName": format!("col-{name}"),
        }})
    };
    let mut config = mv_config();
    config["delta.columnMapping.mode"] = json!("name");
    config["delta.columnMapping.maxColumnId"] = json!("2");
    env.commit(&[
        info("SET TBLPROPERTIES", &json!({})),
        json!({"protocol": {
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["columnMapping", "deletionVectors"],
            "writerFeatures": ["columnMapping", "deletionVectors"],
        }}),
        metadata(
            TABLE_ID,
            &json!([mapped("k", 1), mapped("v", 2)]),
            &[],
            &config,
        ),
    ]);
}

#[test]
fn a_column_mapped_revert_keeps_ids_by_path_and_writes_physical_names() {
    let mut env = Env::new();
    map_columns(&mut env);
    let version = committed(&env.overwrite_as(1, TABLE_ID, wider(), wider_rows(&[1])));
    let (meta, schema) = new_metadata(&env, version);
    let ids: Vec<_> = schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["metadata"]["delta.columnMapping.id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, [1, 2, 3]);
    assert_eq!(
        schema["fields"][0]["metadata"]["delta.columnMapping.physicalName"],
        "col-k"
    );
    let w = schema["fields"][2]["metadata"]["delta.columnMapping.physicalName"]
        .as_str()
        .unwrap();
    assert!(w.starts_with("col-") && w != "col-w", "{w}");
    assert_eq!(
        meta["configuration"]["delta.columnMapping.maxColumnId"],
        "3"
    );
    // The file is written under the new column mapping: its columns carry the physical names.
    let actions = env.actions(version);
    let adds: Vec<&str> = actions
        .iter()
        .filter_map(|a| a.get("add")?.get("path")?.as_str())
        .collect();
    assert_eq!(adds.len(), 1, "{actions:?}");
    let bytes = std::fs::read(env.log.parent().unwrap().join(adds[0])).unwrap();
    // The footer lists the schema in column order, so the first occurrence of each physical name
    // sits at increasing offsets: a file with two names swapped would fail this.
    let at = |name: &str| {
        bytes
            .windows(name.len())
            .position(|b| b == name.as_bytes())
            .unwrap_or_else(|| panic!("{name} missing from the footer"))
    };
    assert!(
        at("col-k") < at("col-v") && at("col-v") < at(w),
        "physical names in column order in the footer"
    );
}

#[test]
fn a_legacy_protocol_head_gets_the_deletion_vectors_feature_with_its_implied_features() {
    let mut env = Env::new();
    env.commit(&[
        info("WRITE", &json!({})),
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
    ]);
    let version = committed(&env.overwrite_as(1, TABLE_ID, wider(), wider_rows(&[1])));
    let actions = env.actions(version);
    let protocol = actions
        .iter()
        .find_map(|a| a.get("protocol"))
        .unwrap_or_else(|| panic!("no protocol in {actions:?}"));
    assert_eq!(protocol["minReaderVersion"], 3);
    assert_eq!(protocol["minWriterVersion"], 7);
    assert_eq!(protocol["readerFeatures"], json!(["deletionVectors"]));
    assert_eq!(
        protocol["writerFeatures"],
        json!(["appendOnly", "deletionVectors", "invariants"]),
        "writer version 2's features stay listed"
    );
    assert!(actions[1].get("protocol").is_some(), "{actions:?}");
    assert!(actions[2].get("metaData").is_some(), "{actions:?}");
}

/// Writes `mv-reverted-mapped` under `$KRISHIV_DELTA_READBACK_OUT` for Spark's read-back
/// (`write/tests/readback.rs`): a column-mapped MV table whose full refresh puts back
/// Q = (`id`, `k`, `v`), so `k` and `v` keep ids 1 and 2 and `id` takes 3.
#[test]
#[ignore = "generates fixtures: KRISHIV_DELTA_READBACK_OUT=<dir>"]
fn write_mv_readback_table() {
    let out = std::path::PathBuf::from(std::env::var("KRISHIV_DELTA_READBACK_OUT").unwrap())
        .join("mv-reverted-mapped");
    let mut env = Env::new();
    map_columns(&mut env);
    let q: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let b = batch(&[1, 2, 3]);
    let rows = RecordBatch::try_new(
        Arc::clone(&q),
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![10_i64, 20, 30])),
            Arc::clone(b.column(0)),
            Arc::clone(b.column(1)),
        ],
    )
    .unwrap();
    let version = committed(&env.overwrite_as(1, TABLE_ID, q, vec![rows]));
    let (_, schema) = new_metadata(&env, version);
    let ids: Vec<_> = schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["metadata"]["delta.columnMapping.id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, [3, 1, 2]);
    drop(std::fs::remove_dir_all(&out));
    copy_dir(env.log.parent().unwrap(), &out);
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}
