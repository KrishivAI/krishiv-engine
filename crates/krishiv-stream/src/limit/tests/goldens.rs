// SPDX-License-Identifier: Apache-2.0
//! Replays the recorded Spark 4.2.0 runs batch by batch: the rows that passed and the stored count.

use arrow_array::{ArrayRef, StringArray};
use serde_json::Value;

use super::*;

const GOLDEN: &str =
    include_str!("../../../../../tests/spark-golden/streaming/limit/spark-4.2.0.json");

/// The shapes that are one limit over the source's rows, with the rows each lets pass.
const SINGLE: [(&str, u64); 6] = [
    ("limit3", 3),
    ("limit0", 0),
    ("limit1", 1),
    ("limit3_wm", 3),
    // Spark's optimizer makes one limit of two in a row.
    ("limit3_limit2", 2),
    ("limit2_limit3", 2),
];

/// The shapes with another operator or a filter beside the limit, or without a limit's state; they need the whole
/// query.
const WHOLE_QUERY: [&str; 12] = [
    "filter_limit3",
    "limit3_filter",
    "limit3_filter_limit1",
    "dedup_limit3",
    "limit3_dedup",
    "window_limit2",
    "limit3_count",
    "count_limit100",
    "count_sort",
    "count_sort_limit2",
    "count_sort_limit0",
    "window_sort_limit1",
];

fn text_schema() -> SchemaRef {
    let field = |name| Field::new(name, arrow_schema::DataType::Utf8, true);
    Arc::new(Schema::new(vec![field("k"), field("t"), field("v")]))
}

/// The rows of a step's files, in order.
fn input(files: &Value) -> RecordBatch {
    let rows: Vec<&Value> = files
        .as_array()
        .expect("files")
        .iter()
        .flat_map(|file| file.as_array().expect("rows"))
        .collect();
    let column = |name: &str| -> ArrayRef {
        Arc::new(
            rows.iter()
                .map(|row| row[name].as_str())
                .collect::<StringArray>(),
        )
    };
    let columns = vec![column("k"), column("t"), column("v")];
    RecordBatch::try_new(text_schema(), columns).expect("a batch")
}

fn emitted(batch: Option<&RecordBatch>) -> Vec<Vec<Option<String>>> {
    let Some(batch) = batch else {
        return Vec::new();
    };
    let mut rows: Vec<Vec<Option<String>>> = (0..batch.num_rows())
        .map(|row| {
            let cell = |column: &ArrayRef| {
                let column = column.as_string::<i32>();
                (!arrow_array::Array::is_null(column, row)).then(|| column.value(row).to_owned())
            };
            batch.columns().iter().map(cell).collect()
        })
        .collect();
    rows.sort();
    rows
}

fn recorded(rows: &Value) -> Vec<Vec<Option<String>>> {
    let mut rows: Vec<Vec<Option<String>>> = rows
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| {
            let cells = row.as_array().expect("cells").iter();
            cells.map(|cell| cell.as_str().map(String::from)).collect()
        })
        .collect();
    rows.sort();
    rows
}

/// The batches of a run with the input of each; a batch without new rows has none.
fn batches(run: &Value) -> Vec<(Option<&Value>, &Value)> {
    let observed = &run["observed"];
    if observed["kind"] == "one_run" {
        let steps = run["steps"].as_array().expect("steps");
        let batches = observed["batches"].as_array().expect("batches");
        return batches
            .iter()
            .enumerate()
            .map(|(nth, batch)| (steps.get(nth), batch))
            .collect();
    }
    let mut all = Vec::new();
    for step in observed["steps"].as_array().expect("steps") {
        let batches = step["batches"].as_array().expect("batches");
        for (nth, batch) in batches.iter().enumerate() {
            all.push(((nth == 0).then_some(&step["input"]), batch));
        }
    }
    all
}

async fn replay(run: &Value, limit: u64, checkpoint_every: u64) {
    let id = run["id"].as_str().expect("an id");
    let backend = Arc::default();
    let mut task = Run::new(StreamLimitSpec {
        schema: text_schema(),
        ..spec(&backend, limit)
    })
    .await;
    let mut rows = 0;
    for (files, batch) in batches(run) {
        let at = format!(
            "{id}, batch {}, a checkpoint every {checkpoint_every}",
            batch["batchId"]
        );
        task.begin().await;
        let before = task.task().passed;
        let out = files.and_then(|files| task.push_batch(input(files)));
        assert_eq!(
            emitted(out.as_ref()),
            recorded(&batch["emitted"]),
            "rows of {at}"
        );
        rows += recorded(&batch["emitted"]).len();
        if task.epoch.is_multiple_of(checkpoint_every) {
            // Every checkpoint is also a restart, as every step of a recorded run is.
            let restore = task.checkpoint().await;
            let epoch = task.epoch;
            let passed = task.task().passed;
            task = Run::new(StreamLimitSpec {
                schema: text_schema(),
                restore: RestoreFrom::for_tests(&restore),
                ..spec(&backend, limit)
            })
            .await;
            task.epoch = epoch;
            assert_eq!(task.task().passed, passed, "the restored count of {at}");
        } else {
            task.barrier(BarrierKind::EpochOnly).await;
        }
        let passed = task.task().passed;
        // Spark leaves out a limit of 0 and its state with it.
        if let Some(metrics) = batch["stateOperators"].get(0) {
            assert_eq!(metrics["operatorName"], "globalLimit", "{at}");
            assert_eq!(
                metrics["numRowsTotal"],
                u64::from(passed > 0),
                "stored after {at}"
            );
            assert_eq!(
                metrics["numRowsUpdated"],
                u64::from(passed > before),
                "stored by {at}"
            );
            assert_eq!(metrics["numRowsRemoved"], 0, "removed by {at}");
        } else {
            assert_eq!(limit, 0, "{at}");
        }
    }
    assert!(limit == 0 || rows > 0, "{id} passes rows");
}

async fn replay_all(checkpoint_every: u64) {
    let golden: Value = serde_json::from_str(GOLDEN).expect("the golden file");
    let mut replayed = 0;
    for run in golden["runs"].as_array().expect("runs") {
        let shape = run["shape"].as_str().expect("a shape");
        if let Some((_, limit)) = SINGLE.iter().find(|(name, _)| *name == shape) {
            replay(run, *limit, checkpoint_every).await;
            replayed += 1;
        } else {
            assert!(WHOLE_QUERY.contains(&shape), "an unknown shape {shape}");
        }
    }
    assert_eq!(replayed, 13);
}

#[tokio::test]
async fn every_run_replays_with_a_restart_per_batch() {
    replay_all(1).await;
}

#[tokio::test]
async fn every_run_replays_with_a_restart_every_second_batch() {
    replay_all(2).await;
}

#[tokio::test]
async fn every_run_replays_with_a_restart_every_third_batch() {
    replay_all(3).await;
}

#[tokio::test]
async fn every_run_replays_without_a_checkpoint() {
    replay_all(1_000).await;
}
