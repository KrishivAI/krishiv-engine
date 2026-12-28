// SPDX-License-Identifier: Apache-2.0
//! Delta's write options the commit carries (P3-T021 PR-37e): `userMetadata` as
//! `commitInfo.userMetadata` on a create and on writes to an existing table, `mergeSchema` as
//! `operationParameters.canMergeSchema` (delta-spark 4.4.1 `WriteIntoDelta.scala:114-124`,
//! `DeltaOperations.scala:129-151`; probe `OPTIONS.json` `user_metadata`,
//! `merge_schema_true_same`).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType as ArrowType, Field, Schema};
use krishiv_exec::planner::{TableProvider, WriteMode};
use serde_json::Value;

use super::super::NewDeltaTable;
use super::{Env, commit_info, modes_schema, rows};

#[test]
fn user_metadata_and_merge_schema_reach_the_commit() {
    let env = Env::new();
    let table = NewDeltaTable::new(
        env.engine.clone(),
        &modes_schema(),
        vec!["p".to_owned()],
        BTreeMap::new(),
        None,
    )
    .unwrap();
    env.write(
        &table,
        WriteMode::Append,
        rows(&[(1, "a", Some("x"))]),
        &[("userMetadata", "created")],
    )
    .unwrap();
    let info = commit_info(&env.log(0));
    assert_eq!(info["userMetadata"], Value::from("created"), "{info}");

    env.write(
        &env.open().unwrap(),
        WriteMode::Append,
        rows(&[(2, "b", Some("x"))]),
        // Option names are case insensitive, as `DeltaOptions` reads them.
        &[("USERMETADATA", "hello"), ("mergeSchema", "true")],
    )
    .unwrap();
    let info = commit_info(&env.log(1));
    assert_eq!(info["userMetadata"], Value::from("hello"), "{info}");
    assert_eq!(
        info["operationParameters"]["canMergeSchema"],
        Value::from("true"),
        "{info}"
    );

    // Without the options neither field is written, as delta-spark leaves them out.
    env.write(
        &env.open().unwrap(),
        WriteMode::Truncate,
        rows(&[(3, "c", Some("y"))]),
        &[("mergeSchema", "false")],
    )
    .unwrap();
    let info = commit_info(&env.log(2));
    assert!(info.get("userMetadata").is_none(), "{info}");
    assert!(
        info["operationParameters"].get("canMergeSchema").is_none(),
        "{info}"
    );
}

#[test]
fn an_empty_create_carries_its_user_metadata() {
    for (user_metadata, want) in [(Some("m"), Value::from("m")), (None, Value::Null)] {
        let env = Env::new();
        let table = NewDeltaTable::new(
            env.engine.clone(),
            &modes_schema(),
            vec!["p".to_owned()],
            BTreeMap::new(),
            None,
        )
        .unwrap();
        env.rt
            .block_on(table.create_empty("w", user_metadata))
            .unwrap();
        let info = commit_info(&env.log(0));
        assert_eq!(
            info.get("userMetadata").cloned().unwrap_or(Value::Null),
            want,
            "{info}"
        );
    }
}

/// delta-spark 4.4.1: an empty append that adds a column still writes a version (`metaData`,
/// no `add`); one that adds none writes nothing.
#[test]
fn an_empty_append_commits_only_when_it_adds_a_column() {
    let env = Env::new();
    let table = NewDeltaTable::new(
        env.engine.clone(),
        &modes_schema(),
        vec!["p".to_owned()],
        BTreeMap::new(),
        None,
    )
    .unwrap();
    env.write(&table, WriteMode::Append, rows(&[(1, "a", Some("x"))]), &[])
        .unwrap();
    let merge = &[("mergeSchema", "true")];
    env.write(&env.open().unwrap(), WriteMode::Append, rows(&[]), merge)
        .unwrap();
    assert!(env.open().unwrap().schema().field_with_name("n").is_err());
    assert_eq!(env.latest(), 0);

    let mut fields = modes_schema().fields().to_vec();
    fields.push(Arc::new(Field::new("n", ArrowType::Int64, true)));
    let wider = RecordBatch::new_empty(Arc::new(Schema::new(fields)));
    env.write(&env.open().unwrap(), WriteMode::Append, vec![wider], merge)
        .unwrap();
    let actions = env.log(1);
    assert!(
        actions.iter().any(|a| a.get("metaData").is_some()),
        "{actions:?}"
    );
    assert!(
        actions.iter().all(|a| a.get("add").is_none()),
        "{actions:?}"
    );
    assert!(env.open().unwrap().schema().field_with_name("n").is_ok());
}
