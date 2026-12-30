// SPDX-License-Identifier: Apache-2.0
//! The replace of a Delta table (`write/replace.rs`): the commit's shape against delta-spark
//! 4.4.1's (Spark 4.2.0 run, 2026-12-03), the protocol, a lost race, a retried task and the
//! in-commit-timestamp refusal.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use krishiv_common::error::ErrorClass;
use krishiv_exec::planner::WriteMode;
use serde_json::{Value, json};

use super::super::NewDeltaTable;
use super::lifecycle::dropped_while_parked;
use super::streaming::{data_files, new_table};
use super::{Env, adds, commit_info, ids, modes_schema, removes, rows};

/// `(c bigint, d string)`, the replacing statement's columns.
fn cd_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("c", ArrowType::Int64, true),
        Field::new("d", ArrowType::Utf8, true),
    ]))
}

fn cd_rows(c: &[i64]) -> Vec<RecordBatch> {
    let cs: ArrayRef = Arc::new(Int64Array::from(c.to_vec()));
    let ds: ArrayRef = Arc::new(StringArray::from_iter_values(
        c.iter().map(|c| format!("d{c}")),
    ));
    vec![RecordBatch::try_new(cd_schema(), vec![cs, ds]).unwrap()]
}

/// A table partitioned by `p` with two commits (versions 0 and 1) holding three files.
fn two_versions(env: &Env) {
    let table = new_table(env, &modes_schema(), &["p"]);
    env.write(
        &table,
        WriteMode::Append,
        rows(&[(1, "a", Some("x")), (2, "b", Some("y"))]),
        &[],
    )
    .unwrap();
    env.write(
        &env.open().unwrap(),
        WriteMode::Append,
        rows(&[(3, "c", Some("x"))]),
        &[],
    )
    .unwrap();
    assert_eq!(env.latest(), 1);
}

/// The replacing table `(c, d)` with `properties`, unpartitioned.
fn replacing(env: &Env, properties: &[(&str, &str)], or_create: bool) -> NewDeltaTable {
    NewDeltaTable::new(
        env.engine.clone(),
        &cd_schema(),
        Vec::new(),
        properties
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect::<BTreeMap<_, _>>(),
        None,
    )
    .unwrap()
    .replacing(env.open().unwrap(), or_create, true)
}

fn action<'a>(actions: &'a [Value], name: &str) -> Option<&'a Value> {
    actions.iter().find_map(|a| a.get(name))
}

/// `CREATE OR REPLACE TABLE .. AS SELECT` over a partitioned table: one commit at
/// `readVersion + 1` with delta-spark's commitInfo, a new metaData (new id, the statement's
/// schema, partitioning and properties only), every old file removed and the new files added,
/// no protocol; the old version still reads its rows.
#[test]
fn a_replace_commits_new_metadata_removes_and_adds_as_delta_spark() {
    let env = Env::new();
    two_versions(&env);
    let old_id = action(&env.log(0), "metaData").unwrap()["id"].clone();
    let table = replacing(&env, &[("p2", "v2")], true);
    env.write(&table, WriteMode::Append, cd_rows(&[10, 20]), &[])
        .unwrap();
    assert_eq!(env.latest(), 2);
    let log = env.log(2);
    let info = commit_info(&log);
    assert_eq!(
        info["operation"], "CREATE OR REPLACE TABLE AS SELECT",
        "{info}"
    );
    assert_eq!(info["readVersion"], 1, "{info}");
    assert_eq!(
        info["operationParameters"],
        json!({
            "partitionBy": "[]",
            "clusterBy": "[]",
            "description": null,
            "isManaged": "true",
            "properties": "{\"p2\":\"v2\"}",
        }),
        "{info}"
    );
    let metrics = &info["operationMetrics"];
    assert_eq!(metrics["numRemovedFiles"], "3", "{info}");
    assert_eq!(metrics["numOutputRows"], "2", "{info}");
    for m in ["numFiles", "numRemovedBytes", "numOutputBytes"] {
        assert!(metrics[m].as_str().is_some(), "{m}: {info}");
    }
    assert!(info["tags"]["krishiv.writeId"].is_string(), "{info}");
    let meta = action(&log, "metaData").unwrap();
    assert_ne!(meta["id"], old_id, "a new table id");
    assert_eq!(meta["partitionColumns"], json!([]));
    assert_eq!(meta["configuration"], json!({"p2": "v2"}));
    assert!(meta["schemaString"].as_str().unwrap().contains("\"c\""));
    assert!(action(&log, "protocol").is_none(), "no protocol: {log:?}");
    assert_eq!(removes(&log), 3);
    for r in log.iter().filter_map(|a| a.get("remove")) {
        assert_eq!(r["dataChange"], true, "{r}");
    }
    assert_eq!(adds(&log).len(), 1);
    // The first action is the commitInfo, as delta-spark writes it.
    assert!(log[0].get("commitInfo").is_some(), "{log:?}");
    assert_eq!(ids(&env.read(&env.open().unwrap())), vec![10, 20]);
    assert_eq!(ids(&env.read(&env.open_at(Some(1)))), vec![1, 2, 3]);
    // The old files stay (time travel reads them).
    assert_eq!(data_files(&env.dir), 4);
}

/// A comment set before or after `replacing` is the replacement's `description`.
#[test]
fn a_replacement_takes_its_comment_whichever_call_comes_first() {
    for (case, after) in [("after", true), ("before", false)] {
        let env = Env::new();
        two_versions(&env);
        let table = if after {
            replacing(&env, &[], true).with_description(Some("a comment".to_owned()))
        } else {
            NewDeltaTable::new(
                env.engine.clone(),
                &cd_schema(),
                Vec::new(),
                BTreeMap::new(),
                None,
            )
            .unwrap()
            .with_description(Some("a comment".to_owned()))
            .replacing(env.open().unwrap(), true, true)
        };
        env.write(&table, WriteMode::Append, cd_rows(&[10]), &[])
            .unwrap();
        let meta = action(&env.log(2), "metaData").unwrap().clone();
        assert_eq!(meta["description"], "a comment", "{case}");
    }
}

/// `REPLACE TABLE` without a query: the operation's name, no metrics, an empty table.
#[test]
fn a_replace_without_a_query_leaves_an_empty_table() {
    let env = Env::new();
    two_versions(&env);
    let table = replacing(&env, &[], false);
    env.rt.block_on(table.create_empty("w-1", None)).unwrap();
    let log = env.log(2);
    let info = commit_info(&log);
    assert_eq!(info["operation"], "REPLACE TABLE", "{info}");
    assert!(
        info.get("operationMetrics")
            .is_none_or(|m| m.as_object().is_some_and(serde_json::Map::is_empty)),
        "{info}"
    );
    assert_eq!(removes(&log), 3);
    assert!(adds(&log).is_empty());
    assert!(
        env.read(&env.open().unwrap())
            .iter()
            .all(|b| b.num_rows() == 0)
    );
}

/// A new table needing more than the read protocol writes the union: deletion vectors over a
/// table without them; every feature of the read protocol stays (never a downgrade).
#[test]
fn a_replace_needing_more_features_writes_the_union_protocol() {
    let env = Env::new();
    two_versions(&env);
    let old = action(&env.log(0), "protocol").unwrap().clone();
    // Krishiv's create writes the table-features protocol: its features are listed.
    assert_eq!(old["minWriterVersion"], 7, "{old}");
    assert!(old["writerFeatures"].is_array(), "{old}");
    let table = replacing(&env, &[("delta.enableDeletionVectors", "true")], true);
    env.write(&table, WriteMode::Append, cd_rows(&[1]), &[])
        .unwrap();
    let log = env.log(2);
    let protocol = action(&log, "protocol").unwrap_or_else(|| panic!("{log:?}"));
    assert_eq!(protocol["minReaderVersion"], 3, "{protocol}");
    assert_eq!(protocol["minWriterVersion"], 7, "{protocol}");
    let writer = protocol["writerFeatures"].as_array().unwrap();
    assert!(writer.contains(&json!("deletionVectors")), "{protocol}");
    for f in old["writerFeatures"].as_array().into_iter().flatten() {
        assert!(writer.contains(f), "{f}: {old} -> {protocol}");
    }
    assert_eq!(ids(&env.read(&env.open().unwrap())), vec![1]);
}

/// A new table the read protocol covers writes no protocol, even with the old table's
/// features unused by the new one.
#[test]
fn a_replace_covered_by_the_read_protocol_writes_none() {
    let env = Env::new();
    let first = NewDeltaTable::new(
        env.engine.clone(),
        &modes_schema(),
        Vec::new(),
        BTreeMap::from([("delta.enableDeletionVectors".to_owned(), "true".to_owned())]),
        None,
    )
    .unwrap();
    env.write(&first, WriteMode::Append, rows(&[(1, "a", None)]), &[])
        .unwrap();
    let table = replacing(&env, &[], true);
    env.write(&table, WriteMode::Append, cd_rows(&[1]), &[])
        .unwrap();
    let log = env.log(1);
    assert!(action(&log, "protocol").is_none(), "{log:?}");
    assert_eq!(removes(&log), 1);
}

/// A commit after the snapshot the replace read: the replace fails with delta-spark's
/// conflict, writes no version and deletes its files.
#[test]
fn a_replace_losing_a_race_fails_and_leaves_no_files() {
    let env = Env::new();
    two_versions(&env);
    let table = replacing(&env, &[], true);
    env.write(
        &env.open().unwrap(),
        WriteMode::Append,
        rows(&[(4, "d", Some("y"))]),
        &[],
    )
    .unwrap();
    let before = data_files(&env.dir);
    let e = env
        .write(&table, WriteMode::Append, cd_rows(&[1]), &[])
        .unwrap_err();
    assert!(
        e.error_class()
            .name()
            .starts_with("DELTA_CONCURRENT_APPEND"),
        "{e}"
    );
    assert_eq!(env.latest(), 2);
    assert_eq!(data_files(&env.dir), before);
}

/// A retried task of a replace that already landed finds its write id at `readVersion + 1`:
/// nothing is written again.
#[test]
fn a_retried_replace_finds_its_commit() {
    let env = Env::new();
    two_versions(&env);
    let table = replacing(&env, &[], true);
    env.write_as(&table, WriteMode::Append, cd_rows(&[1]), &[], "w-r")
        .unwrap();
    let files = data_files(&env.dir);
    env.write_as(&table, WriteMode::Append, cd_rows(&[1]), &[], "w-r")
        .unwrap();
    assert_eq!(env.latest(), 2);
    assert_eq!(data_files(&env.dir), files);
}

/// In-commit timestamps, on the read table or the new one, are refused by name before any
/// file.
#[test]
fn a_replace_with_in_commit_timestamps_is_refused() {
    let env = Env::new();
    two_versions(&env);
    let table = replacing(&env, &[("delta.enableInCommitTimestamps", "true")], true);
    let e = env
        .write(&table, WriteMode::Append, cd_rows(&[1]), &[])
        .unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        "{e}"
    );
    assert!(e.to_string().contains("in-commit timestamps"), "{e}");
    assert_eq!(env.latest(), 1);
    assert_eq!(data_files(&env.dir), 3);
}

fn one(v: i64) -> Vec<RecordBatch> {
    vec![
        RecordBatch::try_new(
            defaulted_schema(),
            vec![Arc::new(Int64Array::from(vec![v])) as ArrayRef],
        )
        .unwrap(),
    ]
}

fn defaulted_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("c", ArrowType::Int64, true).with_metadata(HashMap::from([(
            "CURRENT_DEFAULT".to_owned(),
            "1".to_owned(),
        )])),
    ]))
}

fn defaulted(env: &Env, supported: bool) -> NewDeltaTable {
    let properties = if supported {
        BTreeMap::from([(
            "delta.feature.allowColumnDefaults".to_owned(),
            "supported".to_owned(),
        )])
    } else {
        BTreeMap::new()
    };
    NewDeltaTable::new(
        env.engine.clone(),
        &defaulted_schema(),
        Vec::new(),
        properties,
        None,
    )
    .unwrap()
}

/// A new table declaring a column default needs `allowColumnDefaults` (D5, DF-7); the property
/// gives it the writer feature (and is no table property), also when it replaces a table.
#[test]
fn a_new_table_with_column_defaults_needs_the_feature() {
    let env = Env::new();
    let e = env
        .write(&defaulted(&env, false), WriteMode::Append, one(1), &[])
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::WrongColumnDefaultsForDeltaFeatureNotEnabled
    );
    env.write(&defaulted(&env, true), WriteMode::Append, one(1), &[])
        .unwrap();
    let log = env.log(0);
    let protocol = action(&log, "protocol").unwrap();
    assert!(
        protocol["writerFeatures"]
            .as_array()
            .unwrap()
            .contains(&json!("allowColumnDefaults")),
        "{protocol}"
    );
    let meta = action(&log, "metaData").unwrap();
    assert!(
        !meta["configuration"]
            .to_string()
            .contains("allowColumnDefaults"),
        "{meta}"
    );
    // A replace of that table with defaults keeps the feature.
    let replace = defaulted(&env, true).replacing(env.open().unwrap(), true, true);
    env.write(&replace, WriteMode::Append, one(2), &[]).unwrap();
    // A replaced table that already supports the feature covers a replacement without the property.
    let bare = defaulted(&env, false).replacing(env.open().unwrap(), true, true);
    env.write(&bare, WriteMode::Append, one(3), &[]).unwrap();
}

/// The same for `CREATE OR REPLACE TABLE` with no rows, whose replace commits in its own closure.
#[test]
fn a_dropped_replace_by_an_empty_table_stays_registered_until_its_commit_returns() {
    let env = Env::new();
    two_versions(&env);
    let table = replacing(&env, &[], true);
    dropped_while_parked(&env, &table, "parked-replace-empty");
    assert_eq!(env.latest(), 2);
}

/// The `delta.autoOptimize*` properties, which the kernel refuses, are stored by a create and by
/// a replace beside the other properties, in delta-spark's spelling, and need no table feature.
#[test]
fn auto_optimize_properties_are_stored_by_a_create_and_a_replace() {
    let env = Env::new();
    let properties = [("delta.autooptimize.AUTOCOMPACT", "true"), ("p", "v")];
    let create = NewDeltaTable::new(
        env.engine.clone(),
        &cd_schema(),
        Vec::new(),
        properties
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect::<BTreeMap<_, _>>(),
        None,
    )
    .unwrap();
    let stored = json!({"delta.autoOptimize.autoCompact": "true", "p": "v"});
    env.write(&create, WriteMode::Append, cd_rows(&[1]), &[])
        .unwrap();
    let log = env.log(0);
    assert_eq!(action(&log, "metaData").unwrap()["configuration"], stored);
    let protocol = action(&log, "protocol").unwrap();
    // A featureless table gets the table-features protocol here (the module's known differences);
    // the property adds no feature to it.
    let featureless = json!({"minReaderVersion": 3, "minWriterVersion": 7,
        "readerFeatures": [], "writerFeatures": []});
    assert_eq!(protocol, &featureless);

    env.write(
        &replacing(&env, &properties, true),
        WriteMode::Append,
        cd_rows(&[2]),
        &[],
    )
    .unwrap();
    assert_eq!(
        action(&env.log(1), "metaData").unwrap()["configuration"],
        stored
    );
}
