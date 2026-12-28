// SPDX-License-Identifier: Apache-2.0
//! `OPTIMIZE [ZORDER BY]`, `REORG TABLE … APPLY (PURGE)` and liquid clustering (`CLUSTER BY`,
//! `OPTIMIZE [FULL]`) on Delta tables (feature `delta`, ice-d3) against
//! Spark 4.2.0 + delta-spark 4.4.1 (`tests/fixtures/delta-4.4.1/OPTIMIZE.json`, written by
//! `tests/scripts/gen_delta_optimize_goldens.py`). Each case is replayed on a table Krishiv
//! creates: every statement must fail with the oracle's condition, SQLSTATE and parameters, or
//! return the oracle's metrics, write the oracle's commits (operation, parameters, metrics, added
//! and removed files with their statistics) and leave the oracle's rows. What differs between the
//! engines by nature is masked: file names, times, the ids of ZCubes and the bytes of a Parquet
//! file ([`sizes_masked`]). A `CLUSTER BY` statement must write the oracle's clustering columns,
//! table features and operation ([`clustering`]).
#![cfg(test)]

use std::collections::BTreeMap;
use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_exec::{ExecutorConfig, TokioExecutor};
use krishiv_session::Session;
use serde_json::{Map, Value, json};

/// The cases that are not replayed, and why.
const EXCLUDED: &[(&str, &str)] = &[
    (
        "row_tracking",
        "Krishiv refuses to write tables with row tracking",
    ),
    (
        "column_mapping",
        "ALTER TABLE .. RENAME COLUMN and DROP COLUMN on Delta tables are not supported yet",
    ),
    (
        "cluster_column_mapping",
        "ALTER TABLE .. RENAME COLUMN and DROP COLUMN on Delta tables are not supported yet",
    ),
];

fn oracle() -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/delta-4.4.1/OPTIMIZE.json");
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

/// Bytes as the oracle writes them.
fn binary(bytes: &[u8]) -> Value {
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    serde_json::json!({ "binary": hex })
}

fn cell(column: &dyn Array, row: usize) -> Value {
    if column.is_null(row) {
        return Value::Null;
    }
    match column.data_type() {
        ArrowType::Boolean => Value::from(column.as_boolean().value(row)),
        ArrowType::Int64 => Value::from(column.as_primitive::<Int64Type>().value(row)),
        ArrowType::Int32 => Value::from(column.as_primitive::<Int32Type>().value(row)),
        ArrowType::Float64 => Value::from(column.as_primitive::<Float64Type>().value(row)),
        ArrowType::Utf8 => Value::from(column.as_string::<i32>().value(row)),
        ArrowType::Utf8View => Value::from(column.as_string_view().value(row)),
        ArrowType::Binary => binary(column.as_binary::<i32>().value(row)),
        ArrowType::BinaryView => binary(column.as_binary_view().value(row)),
        ArrowType::Struct(fields) => {
            let columns = column.as_struct().columns();
            Value::Object(
                fields
                    .iter()
                    .zip(columns)
                    .map(|(f, c)| (f.name().clone(), cell(c.as_ref(), row)))
                    .collect(),
            )
        }
        ArrowType::List(_) => {
            let items = column.as_list::<i32>().value(row);
            Value::Array((0..items.len()).map(|i| cell(items.as_ref(), i)).collect())
        }
        ArrowType::Map(_, _) => {
            let entries = column.as_map().value(row);
            let (k, v) = (entries.column(0), entries.column(1));
            let pairs = (0..entries.len())
                .map(|i| Value::Array(vec![cell(k.as_ref(), i), cell(v.as_ref(), i)]))
                .collect();
            serde_json::json!({ "map": Value::Array(pairs) })
        }
        other => panic!("no oracle form for {other}"),
    }
}

/// The rows as arrays of values, or as objects by column name.
fn rows(batches: &[RecordBatch], named: bool) -> Vec<Value> {
    let mut out = Vec::new();
    for b in batches {
        for r in 0..b.num_rows() {
            let values = b.columns().iter().map(|c| cell(c.as_ref(), r));
            out.push(if named {
                let schema = b.schema();
                let names = schema.fields().iter().map(|f| f.name().clone());
                Value::Object(names.zip(values).collect())
            } else {
                Value::Array(values.collect())
            });
        }
    }
    out
}

fn run(s: &Session, sql: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

/// The oracle's typed value (`{"struct": …}`, `{"float": "1.0"}`) as a plain one.
fn plain(v: &Value) -> Value {
    match v {
        Value::Object(o) => match (o.get("struct"), o.get("float")) {
            (Some(s), _) => plain(s),
            (_, Some(f)) => Value::from(f.as_str().unwrap().parse::<f64>().unwrap()),
            _ => Value::Object(o.iter().map(|(k, v)| (k.clone(), plain(v))).collect()),
        },
        Value::Array(a) => Value::Array(a.iter().map(plain).collect()),
        other => other.clone(),
    }
}

/// `v` without what differs between the engines by nature: a file's bytes (a size of zero or
/// null stays), times, and the number of bins copied at once (the oracle ran `local[1]`).
fn sizes_masked(v: &Value) -> Value {
    const SIZES: &[&str] = &[
        "avg",
        "max",
        "min",
        "totalSize",
        "size",
        "maxFileSize",
        "minFileSize",
        "p25FileSize",
        "p50FileSize",
        "p75FileSize",
        "numAddedBytes",
        "numRemovedBytes",
    ];
    const RUN: &[&str] = &[
        "startTimeMs",
        "endTimeMs",
        "deletionTimestamp",
        "totalClusterParallelism",
    ];
    match v {
        Value::Object(o) => Value::Object(
            o.iter()
                .map(|(k, v)| {
                    let zero = v.is_null() || v.as_f64() == Some(0.0) || v.as_str() == Some("0");
                    let v = if RUN.contains(&k.as_str()) {
                        json!("<run>")
                    } else if k == "ZCUBE_ID" {
                        json!("<cube>")
                    } else if SIZES.contains(&k.as_str()) && !zero {
                        json!("<size>")
                    } else {
                        sizes_masked(v)
                    };
                    (k.clone(), v)
                })
                .collect(),
        ),
        Value::Array(a) => Value::Array(a.iter().map(sizes_masked).collect()),
        other => other.clone(),
    }
}

/// The versions in the table's log and the actions of each.
fn log(dir: &Path) -> BTreeMap<u64, Vec<Value>> {
    let Ok(entries) = std::fs::read_dir(dir.join("_delta_log")) else {
        return BTreeMap::new();
    };
    entries
        .map(|e| e.unwrap().path())
        .filter_map(|p| {
            let name = p.file_name()?.to_str()?.strip_suffix(".json")?;
            let version = name.parse().ok()?;
            let actions = std::fs::read_to_string(&p)
                .unwrap()
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            Some((version, actions))
        })
        .collect()
}

/// The parts of a rewrite's commit the engines agree on: the commit's description, the added
/// files and the removed files, each in an order that does not depend on file names.
fn commit(version: u64, actions: &[Value]) -> Value {
    let mut info = Map::new();
    let mut files = Vec::new();
    for action in actions {
        let (kind, body) = action.as_object().unwrap().iter().next().unwrap();
        match kind.as_str() {
            "commitInfo" => {
                for key in [
                    "operation",
                    "operationParameters",
                    "operationMetrics",
                    "readVersion",
                    "isBlindAppend",
                    "isolationLevel",
                ] {
                    info.insert(key.to_owned(), body[key].clone());
                }
            }
            "add" | "remove" => {
                let mut file = Map::new();
                for key in [
                    "dataChange",
                    "partitionValues",
                    "extendedFileMetadata",
                    "tags",
                    "clusteringProvider",
                ] {
                    if let Some(v) = body.get(key).filter(|v| !v.is_null()) {
                        let mut v = v.clone();
                        // delta-spark's `RemoveFile` serialiser drops a null partition value
                        // that the kernel writes; both read as null.
                        if kind == "remove" && key == "partitionValues" {
                            v.as_object_mut()
                                .unwrap()
                                .retain(|_, value| !value.is_null());
                        }
                        file.insert(key.to_owned(), v);
                    }
                }
                if let Some(stats) = body["stats"].as_str() {
                    file.insert("stats".to_owned(), serde_json::from_str(stats).unwrap());
                }
                if let Some(n) = body["deletionVector"].get("cardinality") {
                    file.insert("deleted".to_owned(), n.clone());
                }
                files.push(json!({ kind.as_str(): file }));
            }
            other => files.push(json!({ other: "<action>" })),
        }
    }
    files.sort_by_key(ToString::to_string);
    sizes_masked(&json!({ "version": version, "info": info, "files": files }))
}

/// What a `CLUSTER BY` statement writes: its operation, the clustering columns, the features the
/// table gets and whether its metadata changed. `CREATE` and `REPLACE` commits differ in the
/// parameters they record whether or not the table is clustered, so only `ALTER`'s are compared.
fn clustering(version: u64, actions: &[Value]) -> Value {
    let mut out = json!({ "version": version });
    for action in actions {
        let (kind, body) = action.as_object().unwrap().iter().next().unwrap();
        match kind.as_str() {
            "commitInfo" if body["operation"] == "CLUSTER BY" => {
                out["operation"] = body["operation"].clone();
                out["operationParameters"] = body["operationParameters"].clone();
            }
            "protocol" => {
                let mut protocol = body.clone();
                for features in ["readerFeatures", "writerFeatures"] {
                    if let Some(names) = protocol.get_mut(features).and_then(Value::as_array_mut) {
                        names.sort_by_key(ToString::to_string);
                    }
                }
                out["protocol"] = protocol;
            }
            "domainMetadata" => {
                let mut domain = body.clone();
                let configuration = domain["configuration"].as_str().unwrap();
                domain["configuration"] = serde_json::from_str(configuration).unwrap();
                out["domain"] = domain;
            }
            "metaData" => out["metadata"] = json!(true),
            _ => {}
        }
    }
    out
}

fn sorted(rows: &[Value]) -> Vec<String> {
    let mut rows: Vec<_> = rows.iter().map(ToString::to_string).collect();
    rows.sort();
    rows
}

/// Krishiv's plain `CREATE TABLE` writes the kernel's `(3, 7)` protocol, where delta-spark's
/// writes `(1, 2)`; `ALTER TABLE ... CLUSTER BY` keeps what it finds. Takes the oracle's protocol
/// only when ours is exactly it without the two legacy writer features.
fn as_on_a_plain_table(ours: &mut Value, oracle: &Value) {
    let mut expected = oracle["protocol"].clone();
    if expected["minReaderVersion"] != 1 {
        return;
    }
    expected["minReaderVersion"] = json!(3);
    expected["readerFeatures"] = json!([]);
    if let Some(features) = expected["writerFeatures"].as_array_mut() {
        features.retain(|f| f != "appendOnly" && f != "invariants");
    }
    if ours["protocol"] == expected {
        ours["protocol"] = oracle["protocol"].clone();
    }
}

/// Three files of one size, of which a bin takes two: which two follows the order the snapshot
/// lists them in, which neither engine defines.
const EQUAL_SIZES: &str = "max_file_size_splits_bins";

/// `ZORDER BY` over several output files: Krishiv takes one sample for both the range ids and the
/// file bounds, Spark samples once for each, so rows land in other files. The read-back rows and
/// the rows each commit adds and removes are still compared.
const SAMPLED_BOUNDS: &str = "zorder_split";

fn without_value_ranges(commit: &mut Value) {
    for file in commit["files"].as_array_mut().into_iter().flatten() {
        for body in file.as_object_mut().into_iter().flat_map(Map::values_mut) {
            if let Some(stats) = body.get_mut("stats").and_then(Value::as_object_mut) {
                stats.remove("minValues");
                stats.remove("maxValues");
            }
        }
    }
}

fn as_row_totals(commit: &mut Value) {
    let total = |kind: &str| -> u64 {
        commit["files"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|file| file[kind]["stats"]["numRecords"].as_u64())
            .sum()
    };
    *commit = json!({
        "version": commit["version"],
        "added": total("add"),
        "removed": total("remove"),
    });
}

/// The condition, SQLSTATE and parameters of a failure, as the oracle records them.
fn failure(e: &KrishivError) -> Value {
    let parameters: Map<_, _> = e
        .message_parameters()
        .iter()
        .map(|(k, v)| ((*k).to_string(), Value::from(v.clone())))
        .collect();
    json!({
        "condition": e.error_class().name(),
        "sqlstate": e.sql_state(),
        "parameters": parameters,
    })
}

struct Report(Vec<String>);

impl Report {
    fn same(&mut self, at: &str, what: &str, ours: &Value, oracle: &Value) {
        if ours != oracle {
            self.0
                .push(format!("{at}: {what}\n  ours   {ours}\n  oracle {oracle}"));
        }
    }
}

/// The statement that sets a size limit between one and three of the oracle's 698-byte files,
/// with the limit scaled to this table's files: Krishiv's Parquet footers have another size, and
/// the subject is how many files share a bin. Every other statement stays as it is.
fn scaled(text: &str, dir: &Path) -> String {
    const ORACLE_FILE: u64 = 698;
    const LIMIT: u64 = 1500;
    let Some(setting) = text
        .strip_suffix(&LIMIT.to_string())
        .filter(|t| t.starts_with("SET spark.databricks.delta.optimize.maxFileSize"))
    else {
        return text.to_owned();
    };
    let largest = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap())
        .filter(|e| e.path().extension().is_some_and(|x| x == "parquet"))
        .map(|e| e.metadata().unwrap().len())
        .max()
        .unwrap();
    format!("{setting}{}", largest * LIMIT / ORACLE_FILE)
}

/// Replays one step and compares it. A step that only prepares the table must succeed or fail
/// with the oracle's condition.
fn step(s: &Session, dir: &Path, table: &str, at: &str, step: &Value, report: &mut Report) {
    let path = dir.display().to_string();
    let text = step["sql"].as_str().unwrap();
    let rewrite = text.starts_with("OPTIMIZE") || text.starts_with("REORG");
    let clusters = text.contains("CLUSTER BY");
    let before = log(dir);
    let outcome = run(s, &scaled(text, dir).replace("<path>", &path));
    let error = &step["error"];
    match (&outcome, error.is_null()) {
        (Ok(_), false) => {
            report.0.push(format!("{at}: succeeded, oracle {error}"));
            return;
        }
        (Err(e), true) => {
            report.0.push(format!("{at}: failed with {e}"));
            return;
        }
        (Err(e), false) if rewrite || clusters => {
            // A failure inside a Spark job arrives wrapped in a `SparkException` without a
            // condition ("Exception thrown in awaitResult"); the statement's error is its cause.
            let error = match error["causes"].get(0) {
                Some(cause) if error["condition"].is_null() => cause,
                _ => error,
            };
            let oracle = json!({
                "condition": error["condition"],
                "sqlstate": error["sqlstate"],
                "parameters": error["parameters"],
            });
            report.same(at, "error", &failure(e), &oracle);
        }
        (Err(e), false) => {
            let condition = json!(e.error_class().name());
            report.same(at, "condition", &condition, &error["condition"]);
        }
        (Ok(batches), true) if rewrite => {
            let oracle = plain(&step["result"]).to_string().replace("<path>", &path);
            let oracle: Value = serde_json::from_str(&oracle).unwrap();
            let ours = Value::Array(rows(batches, true));
            // The file count of a `ZORDER BY` follows its sampled bounds (`SAMPLED_BOUNDS`).
            if !(at.starts_with(SAMPLED_BOUNDS) && text.contains("ZORDER")) {
                report.same(at, "result", &sizes_masked(&ours), &sizes_masked(&oracle));
            }
        }
        (Ok(_), true) => {}
    }
    let after = log(dir);
    let new = after.iter().filter(|(v, _)| !before.contains_key(*v));
    let oracle = step["commits"].as_array().cloned().unwrap_or_default();
    let version = |c: &Value| c["version"].as_u64().unwrap();
    if rewrite || clusters {
        let compared = if rewrite { commit } else { clustering };
        let mut ours: Vec<Value> = new.map(|(v, actions)| compared(*v, actions)).collect();
        let mut oracle: Vec<Value> = oracle
            .iter()
            .map(|c| compared(version(c), c["actions"].as_array().unwrap()))
            .collect();
        for (ours, oracle) in ours.iter_mut().zip(&oracle) {
            as_on_a_plain_table(ours, oracle);
        }
        if at.starts_with(EQUAL_SIZES) {
            ours.iter_mut().for_each(without_value_ranges);
            oracle.iter_mut().for_each(without_value_ranges);
        }
        if at.starts_with(SAMPLED_BOUNDS) && text.contains("ZORDER") {
            ours.iter_mut().for_each(as_row_totals);
            oracle.iter_mut().for_each(as_row_totals);
        }
        report.same(at, "commits", &Value::Array(ours), &Value::Array(oracle));
    } else {
        let ours: Vec<_> = new.map(|(v, _)| *v).collect();
        let oracle: Vec<_> = oracle.iter().map(version).collect();
        report.same(at, "versions", &json!(ours), &json!(oracle));
    }
    if let Some(oracle) = step["rows"].as_array() {
        match run(s, &format!("SELECT * FROM {table}")) {
            Ok(batches) => {
                let ours = sorted(&rows(&batches, false));
                let oracle: Vec<_> = oracle.iter().map(plain).collect();
                report.same(at, "rows", &json!(ours), &json!(sorted(&oracle)));
            }
            Err(e) => report.0.push(format!("{at}: reading back failed with {e}")),
        }
    }
}

#[test]
fn delta_optimize_matches_spark() {
    let oracle = oracle();
    let mut report = Report(Vec::new());
    let mut replayed = 0;
    let mut used = BTreeMap::new();
    for case in oracle["cases"].as_array().unwrap() {
        let name = case["case"].as_str().unwrap();
        if let Some((prefix, _)) = EXCLUDED.iter().find(|(p, _)| name.starts_with(p)) {
            *used.entry(*prefix).or_insert(0) += 1;
            continue;
        }
        let tmp = tempfile::tempdir().unwrap();
        // One thread, as the oracle's `local[1]`: an INSERT then writes one file.
        let executor = TokioExecutor::new(&ExecutorConfig {
            compute_threads: 1,
            ..ExecutorConfig::default()
        })
        .unwrap();
        let session = Session::builder()
            .executor(executor)
            .config("krishiv.session.memoryLimit", "1g")
            .config(
                "spark.sql.warehouse.dir",
                tmp.path().join("warehouse").display().to_string(),
            )
            .build()
            .unwrap();
        let table = case["table"].as_str().unwrap();
        for (i, s) in case["steps"].as_array().unwrap().iter().enumerate() {
            let text = s["sql"].as_str().unwrap();
            // The table's details are the subject of `delta_tables.rs`.
            if text.starts_with("DESCRIBE") {
                continue;
            }
            let at = format!("{name}[{i}] {text}");
            step(&session, &tmp.path().join("t"), table, &at, s, &mut report);
            if session.memory_reserved() != 0 {
                report.0.push(format!("{at}: memory held"));
            }
        }
        replayed += 1;
    }
    assert_eq!(used.len(), EXCLUDED.len(), "an exclusion matches no case");
    assert_eq!(replayed, 43, "the cases replayed");
    assert!(
        report.0.is_empty(),
        "{} differences from the oracle:\n{}",
        report.0.len(),
        report.0.join("\n")
    );
}

/// A rewrite removes every file it was planned over, so it must not skip one it cannot read,
/// whatever `ignoreCorruptFiles` says.
#[test]
fn a_rewrite_does_not_skip_a_corrupt_file() {
    let tmp = tempfile::tempdir().unwrap();
    let table = tmp.path().join("t");
    let session = Session::builder()
        .config("krishiv.session.memoryLimit", "1g")
        .build()
        .unwrap();
    let at = format!("delta.`{}`", table.display());
    run(
        &session,
        &format!("CREATE TABLE {at} (id BIGINT) USING delta"),
    )
    .unwrap();
    run(&session, &format!("INSERT INTO {at} VALUES (1)")).unwrap();
    let parquet = || -> Vec<_> {
        std::fs::read_dir(&table)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
            .collect()
    };
    let broken = parquet().remove(0);
    run(&session, &format!("INSERT INTO {at} VALUES (2)")).unwrap();
    std::fs::write(&broken, vec![0_u8; std::fs::read(&broken).unwrap().len()]).unwrap();
    run(&session, "SET spark.sql.files.ignoreCorruptFiles = true").unwrap();

    // A read skips it, so the statements below would too without the override.
    let read = run(&session, &format!("SELECT id FROM {at}")).unwrap();
    assert_eq!(read.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let before = log(&table);
    for statement in [
        format!("OPTIMIZE {at}"),
        format!("OPTIMIZE {at} ZORDER BY (id)"),
        format!("UPDATE {at} SET id = id + 10"),
    ] {
        run(&session, &statement).unwrap_err();
        assert_eq!(log(&table), before, "{statement} committed");
    }
    assert_eq!(session.memory_reserved(), 0);
}
