// SPDX-License-Identifier: Apache-2.0
//! The Delta MV sink's full refresh (`mv/sink.rs` `overwrite`) through krishiv-exec's
//! `commit_overwrite` (design §2.5): every live file removed whoever wrote it, Q's rows added,
//! the mark carried; empty Q still commits; the refused heads write nothing; nullability and
//! comments are not compared; a replay is a no-op.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_common::error::ErrorClass;
use krishiv_exec::mv_table::{ConstraintChange, SinkCommit, commit_overwrite};

use super::sink::{batch, committed, group};
use super::*;

fn q() -> SchemaRef {
    batch(&[]).schema()
}

impl Env {
    fn overwrite_as(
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
    assert_eq!((env.head(), env.data_files()), (head, 0));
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

#[test]
fn a_schema_to_replace_is_not_built_yet_and_writes_nothing() {
    let env = Env::new();
    let wider: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("w", DataType::Int64, true),
    ]));
    let sink = env.sink();
    let head = env.head();
    let err = env
        .rt
        .block_on(commit_overwrite(
            &sink,
            &group(1),
            TABLE_ID,
            wider,
            Vec::new(),
        ))
        .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError);
    assert_eq!((env.head(), env.data_files()), (head, 0));
}
