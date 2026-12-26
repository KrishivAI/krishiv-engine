// SPDX-License-Identifier: Apache-2.0
//! `VACUUM .. USING INVENTORY` against delta-spark 4.4.1's recorded runs
//! (`tests/fixtures/delta-4.4.1/VACUUM-INVENTORY.json`,
//! `tests/scripts/gen_delta_vacuum_inventory_goldens.py`): the same tree and the same inventory
//! rows, compared by what is gone, the commits' metrics, `_last_vacuum_info`, the rows and the
//! error class.

use std::collections::BTreeSet;
use std::path::Path as FsPath;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{Field, Schema};
use futures::{FutureExt, StreamExt};
use serde_json::{Value, json};

use super::retention::RetentionConf;
use super::run_tests::{commit_infos, request, run};
use super::tests::{META, add, fixtures, remove};
use super::{Inventory, VacuumOutcome, VacuumRequest};
use crate::engine::tests::Fixture;
use crate::table::hadoop_path;

const LIVE: &str = "part=5/live.parquet";
const DELETED: &str = "part=6/deleted.parquet";
const DELETED_IN_GOLDEN: &str = "part=6/<deleted>";

const STRAYS: [&str; 13] = [
    "stray.parquet",
    "a b.parquet",
    "p%20q.parquet",
    "sub/f.parquet",
    "sub/_hidden/f.parquet",
    "sub/.dot",
    "_top/f.parquet",
    ".top",
    "_delta_index/f",
    "_change_data/f",
    "metadata/f",
    "part=1/f",
    "_part=1/f",
];

/// `path`, `length`, `isDir`, `modificationTime`.
#[derive(Clone)]
struct Row(Option<String>, Option<i64>, Option<bool>, Option<i64>);

/// The generator's table: a live file, a deleted one, and the strays; `outside.txt` beside it.
fn tree() -> Fixture {
    let f = Fixture::new();
    let meta = META
        .replace(r#"\"p\""#, r#"\"part\""#)
        .replace(r#"["p"]"#, r#"["part"]"#);
    f.write("_delta_log/00000000000000000000.json", &meta);
    f.write(
        "_delta_log/00000000000000000001.json",
        &[add(LIVE, None), add(DELETED, None)].concat(),
    );
    f.write(
        "_delta_log/00000000000000000002.json",
        &remove(DELETED, Some(1)),
    );
    for path in STRAYS.into_iter().chain([LIVE, DELETED]) {
        f.write(path, "strays!");
    }
    std::fs::write(f.dir.parent().unwrap().join("outside.txt"), "outside").unwrap();
    f
}

/// Every file, and every directory with a trailing `/`, outside the log.
fn listing(root: &FsPath) -> BTreeSet<String> {
    fn walk(dir: &FsPath, rel: &str, out: &mut BTreeSet<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let name = format!("{rel}{}", entry.file_name().to_str().unwrap());
            if name.starts_with("_delta_log") {
                continue;
            }
            if entry.file_type().unwrap().is_dir() {
                out.insert(format!("{name}/"));
                walk(&entry.path(), &format!("{name}/"), out);
            } else {
                out.insert(name);
            }
        }
    }
    let mut out = BTreeSet::new();
    walk(root, "", &mut out);
    out
}

fn full(path: String) -> Row {
    Row(Some(path), Some(7), Some(false), Some(0))
}

/// The inventory's rows in the case `name`.
fn rows(name: &str, base: &str, files: &BTreeSet<String>) -> Vec<Row> {
    let at = |rel: &str| full(format!("{base}/{rel}"));
    let dir = |rel: &str| Row(Some(format!("{base}/{rel}")), Some(0), Some(true), Some(0));
    let stray = || at("stray.parquet");
    let with_length = |rel: &str, n: i64| Row(at(rel).0, Some(n), Some(false), Some(0));
    let with_time = |t: i64| Row(stray().0, Some(7), Some(false), Some(t));
    let local = base.strip_prefix("file:").unwrap();
    match name {
        "all" | "all_dry_run" | "lite_conf" | "logging" => files
            .iter()
            .map(|p| p.strip_suffix('/').map_or_else(|| at(p), dir))
            .collect(),
        "all_iceberg_like_names" => vec![at("metadata"), at("metadata/f")],
        "empty" => vec![],
        "null_path" => vec![stray(), Row(None, Some(7), Some(false), Some(0))],
        "null_length" => vec![Row(stray().0, None, Some(false), Some(0))],
        "null_is_dir" => vec![Row(stray().0, Some(7), None, Some(0))],
        "null_time" => vec![Row(stray().0, Some(7), Some(false), None)],
        "null_outside_root" => vec![Row(Some("s3://x/y".to_owned()), None, None, None)],
        "null_hidden" => vec![Row(at("_top/f.parquet").0, None, Some(false), Some(0))],
        "live_file" => vec![at(LIVE), at(DELETED)],
        "live_double_slash" => vec![at(&format!("/{LIVE}")), at(&format!("/{DELETED}"))],
        "negative_length" => vec![with_length("stray.parquet", -5)],
        "negative_and_positive_length" => {
            vec![with_length("stray.parquet", -5), at("a b.parquet")]
        }
        "length_overflow" => vec![with_length("stray.parquet", i64::MAX), at("a b.parquet")],
        "negative_time" => vec![with_time(-1)],
        "future_time" => vec![with_time(i64::MAX)],
        "duplicate_newest_wins" => vec![stray(), with_time(i64::MAX)],
        "duplicate_same_time" => vec![stray(), stray()],
        "no_scheme" => vec![full(format!("{local}/stray.parquet"))],
        "triple_slash_scheme" => vec![full(format!("file://{local}/stray.parquet"))],
        "relative" => vec![full("stray.parquet".to_owned())],
        "root_itself" => vec![full(base.to_owned()), full(format!("{base}/")), stray()],
        "double_slash" => vec![at("/stray.parquet")],
        "inner_double_slash" => vec![at("sub//f.parquet")],
        "dot_segment" => vec![at("./stray.parquet"), at("sub/./f.parquet")],
        "parent_segment" => vec![at("sub/../stray.parquet")],
        "outside_by_parent" => vec![at("sub/../../outside.txt")],
        "encoded_space" => vec![at("a%20b.parquet")],
        "plain_space" => vec![at("a b.parquet")],
        "percent_name" => vec![at("p%20q.parquet")],
        "percent_name_encoded" => vec![at("p%2520q.parquet")],
        "missing_file" => vec![at("nothing.parquet")],
        "directory_flag" => vec![dir("sub"), at("sub/f.parquet")],
        "directory_not_empty" => vec![dir("sub")],
        "directory_trailing_slash" => vec![dir("sub/")],
        "directory_as_file" => vec![at("sub")],
        "file_as_directory" => vec![dir("stray.parquet")],
        "one"
        | "extra_column"
        | "column_order"
        | "column_case"
        | "column_missing"
        | "column_twice"
        | "length_int"
        | "time_timestamp"
        | "not_null"
        | "one_not_null"
        | "bad_schema_short_retention" => vec![stray()],
        other => panic!("no inventory for the case {other}"),
    }
}

/// The rows as an inventory, with the case's own columns.
fn inventory(name: &str, rows: &[Row]) -> Inventory {
    let ints = |c: fn(&Row) -> Option<i64>| -> ArrayRef {
        Arc::new(rows.iter().map(c).collect::<Int64Array>())
    };
    let ones = || -> ArrayRef { Arc::new(Int32Array::from(vec![1; rows.len()])) };
    let mut columns: Vec<(&str, bool, ArrayRef)> = vec![
        (
            "path",
            true,
            Arc::new(rows.iter().map(|r| r.0.as_deref()).collect::<StringArray>()),
        ),
        ("length", true, ints(|r| r.1)),
        (
            "isDir",
            true,
            Arc::new(rows.iter().map(|r| r.2).collect::<BooleanArray>()),
        ),
        ("modificationTime", true, ints(|r| r.3)),
    ];
    match name {
        "extra_column" => {
            columns.insert(0, ("x", true, ones()));
            columns.push(("y", true, ones()));
        }
        "column_order" => columns.swap(0, 1),
        "column_case" => columns[0].0 = "PATH",
        "column_missing" => {
            columns.pop();
        }
        "column_twice" => {
            let path = columns[0].clone();
            columns.push(path);
        }
        "length_int" => columns[1].2 = ones(),
        "time_timestamp" => {
            let times = TimestampMicrosecondArray::from(vec![0; rows.len()]).with_timezone("UTC");
            columns[3].2 = Arc::new(times);
        }
        "not_null" => columns.iter_mut().for_each(|c| c.1 = false),
        "one_not_null" => columns[2].1 = false,
        "bad_schema_short_retention" => columns = vec![("x", false, ones())],
        _ => {}
    }
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, nullable, a)| Field::new(*name, a.data_type().clone(), *nullable))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let arrays = columns.into_iter().map(|c| c.2).collect();
    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays).unwrap();
    Inventory::new(schema, move || {
        let batches = futures::stream::iter([Ok(batch.clone())]).boxed();
        async move { Ok(batches) }.boxed()
    })
}

/// What Krishiv does on purpose where delta-spark deletes a file outside the table, aborts the
/// job with an internal assertion, or sums sizes that no listing gives: (removed, files to
/// delete, their bytes).
fn divergence(name: &str) -> Option<(Value, &'static str, &'static str)> {
    Some(match name {
        // delta-spark deletes the file beside the table.
        "outside_by_parent" => (json!([]), "0", "0"),
        // `AssertionError: Shouldn't have any absolute paths for deletion here.` for the first, and
        // `IllegalArgumentException: Can not create a Path from an empty string` for the second.
        "double_slash" | "root_itself" => (json!(["stray.parquet"]), "1", "7"),
        // The assertion of `double_slash`.
        "live_double_slash" => (json!([DELETED_IN_GOLDEN]), "1", "7"),
        // `ARITHMETIC_OVERFLOW`: the sum does not fit a signed 64-bit integer; it is unsigned here.
        "length_overflow" => (
            json!(["a b.parquet", "stray.parquet"]),
            "2",
            "9223372036854775814",
        ),
        // -5 + 7 is 2 there; a negative length counts as 0 here.
        "negative_and_positive_length" => (json!(["a b.parquet", "stray.parquet"]), "2", "7"),
        _ => return None,
    })
}

/// `parameters` with every value as text: the kernel writes a map of strings (`"false"`) where
/// delta-spark writes the JSON value (`false`).
fn as_text(parameters: &Value) -> Value {
    let text = |v: &Value| v.as_str().map_or_else(|| v.to_string(), str::to_owned);
    parameters.as_object().map_or(Value::Null, |p| {
        p.iter().map(|(k, v)| (k.clone(), json!(text(v)))).collect()
    })
}

/// The metrics and parameters a case's two commits are compared by.
fn commits(infos: &[Value]) -> Vec<Value> {
    infos
        .iter()
        .map(|i| {
            json!({
                "operation": i["operation"],
                "operationParameters": as_text(&i["operationParameters"]),
                "operationMetrics": i["operationMetrics"],
            })
        })
        .collect()
}

/// `_last_vacuum_info` as the golden would record it: the generator's table took one commit more
/// ([`tree`] adds both files in one). Null when the run wrote none.
fn last_info(f: &Fixture) -> Value {
    let Ok(text) = std::fs::read_to_string(f.dir.join("_delta_log/_last_vacuum_info")) else {
        return Value::Null;
    };
    let mut info: Value = serde_json::from_str(&text).unwrap();
    if let Some(version) = info.get_mut("latestCommitVersionOutsideOfRetentionWindow") {
        *version = json!(version.as_u64().unwrap() + 1);
    }
    info
}

/// Runs one case and returns what differs from the golden.
fn check(name: &str, golden: &Value) -> Vec<String> {
    let f = tree();
    let base = hadoop_path(&f.root);
    let base = base.trim_end_matches('/');
    let before = listing(&f.dir);
    let short = name == "bad_schema_short_retention";
    let request = VacuumRequest {
        retain_hours: Some(0.0),
        lite: name == "lite_conf",
        logging: (name == "logging").then_some(true),
        retention: RetentionConf {
            check: short,
            ..RetentionConf::default()
        },
        inventory: Some(inventory(name, &rows(name, base, &before))),
        ..request(name == "all_dry_run")
    };
    let got = run(&f, &request);

    let mut bad = Vec::new();
    let mut same = |what: &str, got: Value, want: Value| {
        if got != want {
            bad.push(format!("{name}: {what}: got {got}, want {want}"));
        }
    };
    let after = listing(&f.dir);
    let gone: Vec<String> = before
        .difference(&after)
        .map(|p| p.replace(DELETED, DELETED_IN_GOLDEN))
        .collect();
    let infos = commits(&commit_infos(&f));
    let outside = f.dir.parent().unwrap().join("outside.txt").exists();
    same("outside.txt left", json!(outside), json!(true));

    if let Some((removed, files, bytes)) = divergence(name) {
        same(
            "error",
            json!(got.err().map(|e| e.to_string())),
            Value::Null,
        );
        same("removed", json!(gone), removed);
        let start = &infos[0]["operationMetrics"];
        same("files", start["numFilesToDelete"].clone(), json!(files));
        same("bytes", start["sizeOfDataToDelete"].clone(), json!(bytes));
        return bad;
    }
    same("removed", json!(gone), golden["removed"].clone());
    let want = commits(golden["commits"].as_array().unwrap());
    same("commits", json!(infos), json!(want));
    same(
        "_last_vacuum_info",
        last_info(&f),
        golden["last_vacuum_info"].clone(),
    );
    match got {
        Err(e) => same(
            "error",
            json!([e.error_class().name(), e.sql_state()]),
            json!([golden["error"]["condition"], golden["error"]["sqlstate"]]),
        ),
        Ok(outcome) => {
            let rows = match outcome {
                VacuumOutcome::Done { path, .. } => vec![path],
                VacuumOutcome::DryRun(paths) => paths,
            };
            let mut rows: Vec<String> = rows
                .iter()
                .map(|p| {
                    p.replace(base, "file:{path}")
                        .replace(DELETED, DELETED_IN_GOLDEN)
                })
                .collect();
            rows.sort();
            same("rows", json!(rows), golden["rows"].clone());
        }
    }
    bad
}

#[test]
fn inventory_matches_delta_spark() {
    let text = std::fs::read_to_string(fixtures().join("VACUUM-INVENTORY.json")).unwrap();
    let golden: Value = serde_json::from_str(&text).unwrap();
    let cases = golden["cases"].as_object().unwrap();
    assert_eq!(cases.len(), 52);
    let bad: Vec<String> = cases
        .iter()
        // `USING INVENTORY .. LITE` is a parse error, so it never reaches this crate.
        .filter(|(name, _)| *name != "lite_keyword")
        .flat_map(|(name, golden)| check(name, golden))
        .collect();
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}
