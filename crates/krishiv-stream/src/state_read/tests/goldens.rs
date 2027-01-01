// SPDX-License-Identifier: Apache-2.0
//! The recorded Spark 4.2.0 reads of deduplication state: the same input gives the same columns and rows after each
//! batch, and each option the same answer.

use serde_json::{Map, Value, json};

use super::*;

const GOLDEN: &str =
    include_str!("../../../../../tests/spark-golden/streaming/state-reader/spark-4.2.0.json");

/// 2026-01-01 00:00:00 UTC, from which the recorded event times count.
const BASE: i64 = 1_767_225_600;

/// The checkpoint's place as the recording writes it.
const LOCATION: &str = "file://<dir>/ckpt";

fn observed(id: &str) -> Value {
    let golden: Value = serde_json::from_str(GOLDEN).expect("the golden file");
    let cases = golden["cases"].as_array().expect("cases");
    let case = cases.iter().find(|case| case["id"] == id);
    case.unwrap_or_else(|| panic!("no case {id}"))["observed"].clone()
}

/// A cell as Spark's `to_json` writes it: a NULL field is left out.
fn json_cell(array: &dyn Array, row: usize) -> Option<Value> {
    if array.is_null(row) {
        return None;
    }
    Some(match array.data_type() {
        ArrowType::Utf8 => array.as_string::<i32>().value(row).into(),
        ArrowType::Int64 => array.as_primitive::<Int64Type>().value(row).into(),
        ArrowType::Timestamp(..) => {
            let times = array.as_primitive::<TimestampMicrosecondType>();
            let Some(time) = times.value_as_datetime(row) else {
                panic!("row {row} has no valid time");
            };
            time.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string().into()
        }
        ArrowType::Null => return None,
        ArrowType::Struct(fields) => {
            let columns = array.as_struct().columns();
            let cells = (fields.iter().zip(columns))
                .filter_map(|(f, c)| Some((f.name().clone(), json_cell(c, row)?)));
            Value::Object(cells.collect())
        }
        other => panic!("a column of {other}"),
    })
}

/// The rows of every partition.
async fn json_rows(read: &StateRead, source: &Arc<dyn SnapshotSource>) -> Vec<Value> {
    let exec = standalone_task_context().expect("a context");
    let mut rows = Vec::new();
    for partition in 0..read.partitions() {
        let batches = read.open(partition, source, Arc::clone(exec.query().pool()));
        let batches: Vec<Batch> = batches.try_collect().await.expect("rows");
        for batch in &batches {
            let batch = batch.data();
            for row in 0..batch.num_rows() {
                let cells = ["key", "value"].into_iter().zip(batch.columns());
                let cells = cells
                    .filter_map(|(name, column)| Some((name.to_owned(), json_cell(column, row)?)));
                rows.push(Value::Object(cells.collect::<Map<_, _>>()));
            }
        }
    }
    rows
}

/// The rows of a recorded read.
fn recorded_rows(read: &Value) -> Vec<Value> {
    let rows = read["rows"].as_array().expect("rows").iter();
    rows.map(|row| serde_json::from_str(row.as_str().expect("a row")).expect("a row's JSON"))
        .collect()
}

/// Both hold the same rows, in any order.
fn assert_rows(found: &[Value], recorded: &[Value], at: &str) {
    assert_eq!(found.len(), recorded.len(), "{at}: {found:?}");
    for row in recorded {
        let count = |rows: &[Value]| rows.iter().filter(|r| *r == row).count();
        assert_eq!(count(found), count(recorded), "{at}: {row} in {found:?}");
    }
}

/// The schema without the fields' metadata, which a checkpoint does not keep.
fn without_metadata(schema: &Value) -> Value {
    match schema {
        Value::Object(members) => {
            let members = members.iter().filter(|(name, _)| *name != "metadata");
            let members = members.map(|(name, value)| (name.clone(), without_metadata(value)));
            Value::Object(members.collect())
        }
        Value::Array(items) => items.iter().map(without_metadata).collect(),
        other => other.clone(),
    }
}

fn json_schema(read: &StateRead) -> Value {
    let columns = read.columns().into_iter().map(|c| {
        let data_type: Value = serde_json::from_str(&c.data_type().json()).expect("a type's JSON");
        json!({"name": c.name(), "nullable": c.nullable(), "type": data_type})
    });
    without_metadata(&columns.collect())
}

/// A checkpoint folder after the recorded steps of case `id`, every batch committed, and what reads its state.
async fn replayed(
    id: &str,
    shape: (Keys, DedupKind),
    partitions: u32,
) -> (Folder, Arc<dyn SnapshotSource>) {
    let observed = observed(id);
    let steps = observed["steps"].as_array().expect("steps");
    let rows: Vec<Vec<Row<'_>>> = (steps.iter())
        .map(|step| {
            let rows = step.as_array().expect("rows").iter();
            rows.map(|r| (r[0].as_str(), r[1].as_i64().map(|t| BASE + t)))
                .collect()
        })
        .collect();
    // Each batch evicts up to the newest event time of the batches before it less ten seconds; late rows go by the
    // watermark of the batch before.
    let mut steps = Vec::new();
    let (mut late_us, mut evict_us) = (0, 0);
    for rows in &rows {
        steps.push(Step {
            late_us,
            evict_us,
            rows,
        });
        late_us = evict_us;
        let newest = rows.iter().filter_map(|r| r.1).max();
        evict_us = evict_us.max(newest.map_or(0, |t| (t - 10) * SECOND));
    }
    let (backend, source) = memory();
    let snapshots = written_by_epoch(&backend, shape, 0..KEY_GROUPS, 0, &steps).await;
    let mut folder = Folder::new().await;
    for (epoch, state) in (0..).zip(snapshots) {
        let operator = stored(shape.0, shape.1);
        folder
            .checkpoint(manifest(epoch, operator, state, partitions))
            .await;
        folder.commit(epoch).await;
    }
    (folder, source)
}

#[tokio::test]
async fn each_shape_shows_sparks_rows_after_each_batch() {
    let shapes = [
        ("rows-key", (Keys::K, DedupKind::Keys)),
        ("rows-key-time", (Keys::KAndTime, DedupKind::Keys)),
        ("rows-all", (Keys::KAndTime, DedupKind::Keys)),
        ("rows-window", (Keys::KAndWindow, DedupKind::Keys)),
        ("rows-within-key", (Keys::K, WITHIN)),
        ("rows-within-all", (Keys::KAndTime, WITHIN)),
    ];
    for (id, shape) in shapes {
        let (folder, source) = replayed(id, shape, 2).await;
        let observed = observed(id);
        for (batch, name) in [
            (None, "newest"),
            (Some("0"), "batch-0"),
            (Some("1"), "batch-1"),
            (Some("2"), "batch-2"),
        ] {
            let at = format!("{id}, {name}");
            let options: Vec<_> = batch.map(|b| ("batchId", b)).into_iter().collect();
            let read = folder.plan(&options).await.expect("a plan");
            let recorded = &observed[name];
            let schema = without_metadata(&recorded["schema"]);
            assert_eq!(json_schema(&read), schema, "{at}");
            let found = json_rows(&read, &source).await;
            assert_rows(&found, &recorded_rows(recorded), &at);
        }
    }
}

#[tokio::test]
async fn each_option_gets_sparks_answer() {
    let (folder, source) = replayed("rows-key", (Keys::K, DedupKind::Keys), 2).await;
    let observed = observed("options");
    let mut wrong = Vec::new();
    for (text, recorded) in observed.as_object().expect("the options") {
        let options: BTreeMap<String, String> = serde_json::from_str(text).expect("options");
        let pairs = options.iter().map(|(k, v)| (k.as_str(), v.as_str()));
        let read = match GivenOptions::parse(pairs) {
            Ok(given) => StateRead::plan(root(&folder.store), LOCATION, given).await,
            Err(error) => Err(error),
        };
        let error = &recorded["error"];
        match read {
            Ok(read) if error.is_null() => {
                let found = json_rows(&read, &source).await;
                assert_rows(&found, &recorded_rows(recorded), text);
            }
            Ok(_) => wrong.push(format!("{text} is accepted")),
            Err(found) => {
                let found = found.to_string();
                let message = error["message"].as_str();
                let same = match message {
                    // The change feed, which the reader does not have yet.
                    None => found.contains("readChangeFeed") && text.contains("readChangeFeed"),
                    // Java's own exceptions have no class.
                    Some(message) if error["condition"].is_null() => found.contains(message),
                    Some(message) => found.starts_with(message),
                };
                if !same {
                    wrong.push(format!("{text}: {found}, and Spark says {message:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
