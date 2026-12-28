// SPDX-License-Identifier: Apache-2.0
//! `OPTIMIZE` as the crate's caller drives it (`optimize::run`): the races of
//! `tests/fixtures/delta-4.4.1/OPTIMIZE.json`, each with delta-spark's winner committed between the
//! copy and the commit, and what an unfinished or given up batch leaves.
//!
//! Not replayed: `dv_delete_during_reorg`, which conflicts in the same code as `dv_delete_on_input`.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_exec::ScanPushdowns;
use krishiv_exec::planner::WriteMode;
use krishiv_plan::{Expr, Literal};
use serde_json::{Map, Value, json};

use super::streaming::{data_files, new_table};
use super::{Env, Leaf, Writing, adds, commit_info, expected};
use crate::optimize::{BinWrite, Optimize, OptimizeSpec};

/// The rows `from..to` of partition `p`.
fn ids(from: i64, to: i64, p: &str) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", ArrowType::Int64, true),
        Field::new("p", ArrowType::Utf8, true),
    ]));
    let id: ArrayRef = Arc::new(Int64Array::from_iter_values(from..to));
    let p: ArrayRef = Arc::new(StringArray::from_iter_values((from..to).map(|_| p)));
    RecordBatch::try_new(schema, vec![id, p]).unwrap()
}

/// Writes `actions` as the commit `version`.
fn write_log(env: &Env, version: u64, actions: &[Value]) {
    let path = env.dir.join(format!("_delta_log/{version:020}.json"));
    assert!(!path.exists(), "version {version} is taken");
    let lines: Vec<String> = actions.iter().map(Value::to_string).collect();
    std::fs::write(path, lines.join("\n")).unwrap();
}

/// The races' table at version 3: two files with `p = 'a'`, one with `p = 'b'`.
fn race_table(partitions: &[&str]) -> Env {
    race_table_of(partitions, &[])
}

/// [`race_table`] clustered by `cluster_by`.
fn race_table_of(partitions: &[&str], cluster_by: &[&str]) -> Env {
    let env = Env::new();
    let first = ids(0, 40, "a");
    let mut table = new_table(&env, &first.schema(), partitions);
    if !cluster_by.is_empty() {
        let columns: Vec<_> = cluster_by.iter().map(|c| vec![(*c).to_owned()]).collect();
        table = table.with_clustering(&columns).unwrap();
    }
    env.write(&table, WriteMode::Append, vec![first], &[])
        .unwrap();
    // Krishiv creates the table with its first rows, the oracle in a commit of its own.
    write_log(
        &env,
        1,
        &[json!({"commitInfo": {"operation": "SET TBLPROPERTIES", "timestamp": 1}})],
    );
    for batch in [ids(40, 80, "a"), ids(80, 120, "b")] {
        let table = env.open().unwrap();
        env.write(&table, WriteMode::Append, vec![batch], &[])
            .unwrap();
    }
    assert_eq!(env.latest(), 3);
    env
}

/// Copies one bin with one writer.
fn copy(env: &Env, bin: &BinWrite) {
    let scan = bin.scan.build(ScanPushdowns::default()).unwrap();
    let rows = env.run(Arc::new(Leaf(scan))).unwrap();
    let rows = arrow_select::concat::concat_batches(&rows[0].schema(), &rows).unwrap();
    let input = krishiv_exec::planner::MemoryTable::new(
        rows.schema(),
        vec![krishiv_types::batch::Batch::new(rows)],
    );
    let input = krishiv_exec::planner::TableProvider::scan(&input)
        .unwrap()
        .build(ScanPushdowns::default())
        .unwrap();
    env.run(Arc::new(Writing {
        input: Arc::new(Leaf(input)),
        sink: Arc::clone(&bin.sink),
    }))
    .unwrap();
}

fn plan(env: &Env, spec: OptimizeSpec) -> Optimize {
    plan_with(env, spec, &Config::new())
}

fn plan_with(env: &Env, spec: OptimizeSpec, config: &Config) -> Optimize {
    let table = env.open().unwrap();
    env.rt
        .block_on(Optimize::plan(table, spec, config))
        .unwrap()
}

/// Reads the bin once for the ranges of its `ZORDER BY`, as the session does before the copy.
fn sample(env: &Env, bin: &BinWrite) {
    let mut sampler = bin.sampler().expect("the bin becomes several files");
    let scan = bin.scan.build(ScanPushdowns::default()).unwrap();
    for rows in env.run(Arc::new(Leaf(scan))).unwrap() {
        let schema = rows.schema();
        let columns: Vec<usize> = sampler
            .columns()
            .map(|c| schema.index_of(c).unwrap())
            .collect();
        sampler.add(&rows.project(&columns).unwrap()).unwrap();
    }
    sampler.finish().unwrap();
}

/// Runs `spec` to its end, `winner` called after the first copy and before its commit.
fn optimize(env: &Env, spec: OptimizeSpec, winner: impl FnOnce()) -> Result<(), KrishivError> {
    let mut run = plan(env, spec);
    let mut winner = Some(winner);
    while let Some(batch) = run.next_batch()? {
        for bin in &batch.bins {
            copy(env, bin);
        }
        if let Some(winner) = winner.take() {
            winner();
        }
        env.rt.block_on(run.commit(batch))?;
    }
    assert!(winner.is_none(), "nothing was planned");
    run.finish(1).map(drop)
}

/// The oracle's winning commit on Krishiv's table: its removed files are the table's files of the
/// same partition, in log order, and its metadata is the table's own but for what it changes.
fn translated(env: &Env, winner: &[Value]) -> Vec<Value> {
    let initial = env.log(0);
    let own = initial.iter().find_map(|a| a.get("metaData")).unwrap();
    let mut files: HashMap<String, Vec<Value>> = HashMap::new();
    for version in [3, 2, 0] {
        for add in adds(&env.log(version)) {
            let partition = add["partitionValues"].to_string();
            files.entry(partition).or_default().push(add);
        }
    }
    let mut ours: HashMap<&str, Value> = HashMap::new();
    for remove in winner.iter().filter_map(|a| a.get("remove")) {
        let partition = remove["partitionValues"].to_string();
        let file = files.get_mut(&partition).and_then(Vec::pop).unwrap();
        ours.insert(remove["path"].as_str().unwrap(), file);
    }
    winner
        .iter()
        .map(|action| {
            let mut action = action.clone();
            for kind in ["add", "remove"] {
                let Some(file) = action.get_mut(kind) else {
                    continue;
                };
                let known = ours.get(file["path"].as_str().unwrap());
                file["size"] = known.map_or(json!(691), |f| f["size"].clone());
                if let Some(known) = known {
                    file["path"] = known["path"].clone();
                }
                if kind == "add" {
                    file["modificationTime"] = json!(1);
                }
            }
            if let Some(theirs) = action.get_mut("metaData") {
                let mut metadata = own.clone();
                let mut configuration = theirs["configuration"].as_object().unwrap().clone();
                // The oracle's table has the property from its start, Krishiv's does not.
                configuration.remove("delta.enableDeletionVectors");
                metadata["configuration"] = configuration.into();
                let parsed = |m: &Value| -> Value {
                    serde_json::from_str(m["schemaString"].as_str().unwrap()).unwrap()
                };
                if parsed(theirs) != parsed(own) {
                    metadata["schemaString"] = theirs["schemaString"].clone();
                }
                *theirs = metadata;
            }
            action
        })
        .collect()
}

/// An error's condition, SQLSTATE and parameters but the table's name.
fn failure(error: &KrishivError) -> Value {
    let parameters: Map<String, Value> = error
        .message_parameters()
        .iter()
        .filter(|(k, _)| *k != "tableName")
        .map(|(k, v)| ((*k).to_owned(), v.clone().into()))
        .collect();
    json!({
        "condition": error.error_class().name(),
        "sqlstate": error.sql_state(),
        "parameters": parameters,
    })
}

/// What of a commit does not depend on the files' names and sizes.
fn summary(actions: &[Value]) -> Value {
    let info = commit_info(actions);
    let files = |kind: &str| -> Vec<Value> {
        let mut files: Vec<Value> = actions
            .iter()
            .filter_map(|a| a.get(kind))
            .map(|f| json!([f["partitionValues"], f["dataChange"]]))
            .collect();
        files.sort_by_key(Value::to_string);
        files
    };
    json!({
        "operation": info["operation"],
        "readVersion": info["readVersion"],
        "isolationLevel": info["isolationLevel"],
        "isBlindAppend": info["isBlindAppend"],
        "predicate": info["operationParameters"]["predicate"],
        "added": files("add"),
        "removed": files("remove"),
    })
}

/// Each race ends as delta-spark's: the same conflict, or the same commit after the winner's.
#[test]
fn a_race_ends_as_delta_sparks() {
    const NOT_REPLAYED: &str = "dv_delete_during_reorg";
    let golden = expected("OPTIMIZE.json");
    let mut replayed = 0;
    let mut wrong = Vec::new();
    for race in golden["races"].as_array().unwrap() {
        let name = race["case"].as_str().unwrap();
        if name == NOT_REPLAYED {
            continue;
        }
        replayed += 1;
        assert_eq!(race["base_version"], 3, "{name}");
        let env = if name.ends_with("_clustering") {
            race_table_of(&[], &["id"])
        } else if name.ends_with("_unpartitioned") {
            race_table(&[])
        } else {
            race_table(&["p"])
        };
        let commits = race["commits"].as_array().unwrap();
        let winner = translated(&env, commits[0]["actions"].as_array().unwrap());
        let mut spec = OptimizeSpec::default();
        if race["optimize"]
            .as_str()
            .unwrap()
            .ends_with(" ZORDER BY (id)")
        {
            spec.z_order = vec![vec!["id".to_owned()]];
        }
        if race["optimize"].as_str().unwrap().contains(" WHERE ") {
            let a = Expr::literal(Literal::String("a".to_owned()));
            spec.predicate = Some(Expr::function("=", vec![Expr::column(["p"]), a]));
            let info = commit_info(commits[1]["actions"].as_array().unwrap());
            let shown = info["operationParameters"]["predicate"].as_str().unwrap();
            let shown: Vec<String> = serde_json::from_str(shown).unwrap();
            spec.predicate_text = shown.into_iter().next();
        }
        let ended = optimize(&env, spec, || write_log(&env, 4, &winner));
        let ours = match &ended {
            Ok(()) => json!({"commit": summary(&env.log(5))}),
            Err(e) => json!({"error": failure(e)}),
        };
        let theirs = match commits.get(1) {
            Some(commit) => json!({"commit": summary(commit["actions"].as_array().unwrap())}),
            None => {
                let mut error = race["error"].clone();
                let parameters = error["parameters"].as_object_mut().unwrap();
                parameters.remove("tableName");
                json!({"error": {
                    "condition": error["condition"],
                    "sqlstate": error["sqlstate"],
                    "parameters": error["parameters"],
                }})
            }
        };
        if ours != theirs {
            wrong.push(format!("{name}\n  ours   {ours}\n  theirs {theirs}"));
        }
        if env.latest() != 3 + commits.len() as u64 {
            wrong.push(format!("{name}: the last version is {}", env.latest()));
        }
    }
    assert_eq!(replayed, 20);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The rows stay, and a second run finds nothing to do.
#[test]
fn a_compaction_keeps_the_rows_and_converges() {
    let env = race_table(&["p"]);
    let read = || -> BTreeSet<String> {
        env.read(&env.open().unwrap())
            .iter()
            .flat_map(|b| {
                let id = Arc::clone(b.column(0));
                let p = Arc::clone(b.column(1));
                (0..b.num_rows()).map(move |i| {
                    let show =
                        |a: &ArrayRef| arrow_cast::display::array_value_to_string(a, i).unwrap();
                    format!("{} {}", show(&id), show(&p))
                })
            })
            .collect()
    };
    let before = read();
    assert_eq!(before.len(), 120);
    optimize(&env, OptimizeSpec::default(), || ()).unwrap();
    assert_eq!(env.latest(), 4);
    assert_eq!(env.open().unwrap().units().len(), 2);
    assert_eq!(read(), before);
    assert!(
        plan(&env, OptimizeSpec::default())
            .next_batch()
            .unwrap()
            .is_none()
    );
    env.assert_memory_returned("OPTIMIZE");
}

/// A batch given up, or committed before its copies ended, leaves no file and no commit.
#[test]
fn an_unfinished_batch_leaves_nothing() {
    let env = race_table(&[]);
    let mut run = plan(&env, OptimizeSpec::default());
    let batch = run.next_batch().unwrap().unwrap();
    for bin in &batch.bins {
        copy(&env, bin);
    }
    assert_eq!(data_files(&env.dir), 4);
    env.rt.block_on(run.abort(batch));
    assert_eq!(data_files(&env.dir), 3);

    let mut run = plan(&env, OptimizeSpec::default());
    let batch = run.next_batch().unwrap().unwrap();
    let refused = env.rt.block_on(run.commit(batch)).unwrap_err();
    assert_eq!(refused.error_class().name(), "INTERNAL_ERROR");
    assert_eq!(data_files(&env.dir), 3);
    assert_eq!(env.latest(), 3);
}

/// `ZORDER BY` cuts a bin into files of separate key ranges, and keeps every row.
#[test]
fn a_z_order_writes_separate_ranges() {
    let env = Env::new();
    let rows = ids(0, 120, "a");
    let table = new_table(&env, &rows.schema(), &[]);
    // Every file holds every id, so nothing is separate before.
    env.write(&table, WriteMode::Append, vec![rows.clone()], &[])
        .unwrap();
    for _ in 0..2 {
        let table = env.open().unwrap();
        env.write(&table, WriteMode::Append, vec![rows.clone()], &[])
            .unwrap();
    }
    let version = env.latest();
    let spec = OptimizeSpec {
        z_order: vec![vec!["id".to_owned()]],
        ..OptimizeSpec::default()
    };
    assert_eq!(env.open().unwrap().units().len(), 3);
    let mut config = Config::new();
    config
        .set("spark.databricks.delta.optimize.maxFileSize", "500")
        .unwrap();
    config
        .set("spark.databricks.io.skipping.mdc.addNoise", "false")
        .unwrap();
    let mut run = plan_with(&env, spec, &config);
    let batch = run.next_batch().unwrap().unwrap();
    assert_eq!(batch.bins.len(), 1);
    sample(&env, &batch.bins[0]);
    copy(&env, &batch.bins[0]);
    env.rt.block_on(run.commit(batch)).unwrap();
    assert!(run.next_batch().unwrap().is_none());
    assert_eq!(env.latest(), version + 1);

    let mut ranges: Vec<(i64, i64, i64)> = adds(&env.log(version + 1))
        .iter()
        .map(|add| {
            let stats: Value = serde_json::from_str(add["stats"].as_str().unwrap()).unwrap();
            let of = |bound: &str| stats[bound]["id"].as_i64().unwrap();
            let count = stats["numRecords"].as_i64().unwrap();
            (of("minValues"), of("maxValues"), count)
        })
        .collect();
    ranges.sort_unstable();
    assert!(ranges.len() > 1, "{ranges:?}");
    assert!(ranges.windows(2).all(|w| w[0].1 < w[1].0), "{ranges:?}");
    assert_eq!(ranges.iter().map(|r| r.2).sum::<i64>(), 360);

    let mut read: Vec<i64> = env
        .read(&env.open().unwrap())
        .iter()
        .flat_map(|b| {
            let id = b.column(0).as_any().downcast_ref::<Int64Array>();
            id.unwrap().values().to_vec()
        })
        .collect();
    read.sort_unstable();
    let expected: Vec<i64> = (0..120).flat_map(|id| [id; 3]).collect();
    assert_eq!(read, expected);
    env.assert_memory_returned("OPTIMIZE");
}

/// Every file of an ordered bin is open until its copy ends, so their number has a limit whatever
/// `maxFileSize` asks for.
#[test]
fn a_z_order_splits_a_bin_over_a_bounded_number_of_files() {
    let env = Env::new();
    let rows = ids(0, 1000, "a");
    let table = new_table(&env, &rows.schema(), &[]);
    env.write(&table, WriteMode::Append, vec![rows], &[])
        .unwrap();
    let version = env.latest();
    let spec = OptimizeSpec {
        z_order: vec![vec!["id".to_owned()]],
        ..OptimizeSpec::default()
    };
    let mut config = Config::new();
    config
        .set("spark.databricks.delta.optimize.maxFileSize", "0")
        .unwrap();
    let mut run = plan_with(&env, spec, &config);
    let batch = run.next_batch().unwrap().unwrap();
    sample(&env, &batch.bins[0]);
    copy(&env, &batch.bins[0]);
    env.rt.block_on(run.commit(batch)).unwrap();
    let files = adds(&env.log(version + 1)).len();
    assert!((2..=256).contains(&files), "{files} files");
    env.assert_memory_returned("OPTIMIZE");
}
