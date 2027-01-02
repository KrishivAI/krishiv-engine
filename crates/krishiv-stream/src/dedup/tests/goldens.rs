// SPDX-License-Identifier: Apache-2.0
//! Replays the recorded Spark 4.2.0 runs batch by batch: rows, late, duplicate, stored and removed rows.

use arrow_array::{Float64Array, StructArray};
use arrow_schema::Fields;
use serde_json::Value;

use super::*;

const GOLDEN: &str =
    include_str!("../../../../../tests/spark-golden/streaming/dedup/spark-4.2.0.json");

/// Runs with two stateful operators; they need the whole query.
const CHAINS: [&str; 4] = [
    "dd_then_count",
    "ww_then_count",
    "count_then_dd",
    "dd_then_dd",
];

fn micros(text: &str) -> i64 {
    arrow_cast::parse::string_to_timestamp_nanos(text).expect("a time") / 1_000
}

fn times(values: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(
        values
            .collect::<TimestampMicrosecondArray>()
            .with_timezone("UTC"),
    )
}

/// The run's operator: its input is `k, t, v`, or `k, v, window` for a window shape.
fn spec(shape: &str, float: bool) -> StreamDedupSpec {
    let window = shape.contains("window");
    let key_type = if float {
        DataType::Double
    } else {
        DataType::String
    };
    let mut fields = vec![
        Field::new(
            "k",
            if float {
                arrow_schema::DataType::Float64
            } else {
                arrow_schema::DataType::Utf8
            },
            true,
        ),
        Field::new("t", time_type(), true),
        Field::new("v", arrow_schema::DataType::Utf8, true),
    ];
    let mut time = 1;
    if window {
        fields.remove(1);
        fields.push(Field::new(
            "w",
            arrow_schema::DataType::Struct(window_fields()),
            true,
        ));
        time = 2;
    }
    let k = part(0, key_type);
    let t = part(1, DataType::Timestamp);
    let v = part(2, DataType::String);
    let ends = |field| DedupKeyPart {
        ordinal: 2,
        field: Some(field),
        data_type: DataType::Timestamp,
    };
    let keys = match shape {
        "dd_window_wm" => vec![k, ends(0), ends(1)],
        "dd_key_time_wm" | "ww_key_time_wm" => vec![k, t],
        "dd_time_wm" => vec![t],
        "dd_all" | "dd_all_wm" | "distinct_wm" | "ww_all_wm" => vec![k, t, v],
        _ => vec![k],
    };
    let watermark = shape.ends_with("_wm") || shape == "ww_zero_delay";
    let kind = match shape {
        "ww_zero_delay" => DedupKind::WithinWatermark { delay_us: 0 },
        _ if shape.starts_with("ww_") => DedupKind::WithinWatermark {
            delay_us: 10 * SECOND,
        },
        _ => DedupKind::Keys,
    };
    StreamDedupSpec {
        schema: Arc::new(Schema::new(fields)),
        layout: layout_of(&keys, kind),
        keys,
        time: watermark.then_some(DedupTime {
            ordinal: time,
            window,
        }),
        kind,
        ..keys_spec(&Arc::new(MemoryBackend::new()), false)
    }
}

fn window_fields() -> Fields {
    vec![
        Field::new("start", time_type(), true),
        Field::new("end", time_type(), true),
    ]
    .into()
}

fn input(spec: &StreamDedupSpec, rows: &[Value]) -> RecordBatch {
    let text = |name: &str| -> ArrayRef {
        Arc::new(
            rows.iter()
                .map(|r| r[name].as_str())
                .collect::<StringArray>(),
        )
    };
    let keys: ArrayRef = if spec.keys[0].data_type == DataType::Double {
        let value = |v: &Value| {
            v.as_f64()
                .or_else(|| v.as_str().map(|s| s.parse().expect("a float")))
        };
        Arc::new(
            rows.iter()
                .map(|r| value(&r["k"]))
                .collect::<Float64Array>(),
        )
    } else {
        text("k")
    };
    let event: Vec<Option<i64>> = rows.iter().map(|r| r["t"].as_str().map(micros)).collect();
    let columns = if spec.time.is_some_and(|time| time.window) {
        let width = 10 * SECOND;
        let start = |t: &Option<i64>| t.map(|t| t - t.rem_euclid(width));
        let starts = times(event.iter().map(start));
        let ends = times(event.iter().map(|t| start(t).map(|t| t + width)));
        let nulls = event.iter().map(Option::is_some).collect::<Vec<_>>().into();
        let windows = StructArray::new(window_fields(), vec![starts, ends], Some(nulls));
        vec![keys, text("v"), Arc::new(windows) as ArrayRef]
    } else {
        vec![keys, times(event.into_iter()), text("v")]
    };
    RecordBatch::try_new(Arc::clone(&spec.schema), columns).expect("a batch")
}

fn time_text(times: &dyn Array, row: usize) -> String {
    let times = times.as_primitive::<TimestampMicrosecondType>();
    if times.is_null(row) {
        return "null".into();
    }
    let time = times.value_as_datetime(row).expect("a time");
    let whole = times.value(row).rem_euclid(SECOND) == 0;
    let format = if whole {
        "%Y-%m-%d %H:%M:%S"
    } else {
        "%Y-%m-%d %H:%M:%S%.6f"
    };
    time.format(format).to_string()
}

/// A cell as the golden file writes it; a NULL is apart from the string "null".
fn cell(column: &dyn Array, row: usize) -> Option<String> {
    use arrow_schema::DataType as Arrow;
    if column.is_null(row) {
        return None;
    }
    Some(match column.data_type() {
        Arrow::Utf8 => column.as_string::<i32>().value(row).into(),
        Arrow::Float64 => {
            let value = column
                .as_primitive::<arrow_array::types::Float64Type>()
                .value(row);
            format!("{value:?}").to_lowercase()
        }
        Arrow::Struct(_) => {
            let window = column.as_struct();
            format!(
                "{}/{}",
                time_text(window.column(0), row),
                time_text(window.column(1), row)
            )
        }
        _ => time_text(column, row),
    })
}

fn emitted(batch: Option<&RecordBatch>) -> Vec<Vec<Option<String>>> {
    let mut rows: Vec<Vec<Option<String>>> = batch.map_or_else(Vec::new, |batch| {
        (0..batch.num_rows())
            .map(|row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| cell(column, row))
                    .collect()
            })
            .collect()
    });
    rows.sort();
    rows
}

fn recorded(rows: &Value) -> Vec<Vec<Option<String>>> {
    let text =
        |v: &Value| (!v.is_null()).then(|| v.as_str().map_or_else(|| v.to_string(), String::from));
    let mut rows: Vec<Vec<Option<String>>> = rows
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| row.as_array().expect("a row").iter().map(text).collect())
        .collect();
    rows.sort();
    rows
}

async fn replay(run: &Value, checkpoint_every: u64) {
    let id = run["id"].as_str().expect("an id");
    let spec = spec(
        run["shape"].as_str().expect("a shape"),
        run.get("schema").is_some(),
    );
    let mut task = Run::new(spec.clone()).await;
    let mut before = if spec.time.is_some() { 0 } else { i64::MIN };
    let mut total = 0;
    for step in run["observed"]["steps"].as_array().expect("steps") {
        for (nth, batch) in step["batches"]
            .as_array()
            .expect("batches")
            .iter()
            .enumerate()
        {
            let at = format!(
                "{id}, batch {}, a checkpoint every {checkpoint_every}",
                batch["batchId"]
            );
            let watermark = batch["eventTime"]["watermark"]
                .as_str()
                .map_or(i64::MIN, micros);
            task.begin_us(before, watermark).await;
            before = watermark;
            let counted = task.task().counters;
            let mut out = None;
            if nth == 0 {
                let windowed = spec.time.is_some_and(|time| time.window);
                let rows: Vec<Value> = step["input"]
                    .as_array()
                    .expect("input")
                    .iter()
                    .flat_map(|rows| rows.as_array().expect("rows").clone())
                    // `window` drops a row without a time below the operator.
                    .filter(|row| !windowed || !row["t"].is_null())
                    .collect();
                out = task.push_batch(input(&spec, &rows)).await;
            }
            let kind = if task.epoch.is_multiple_of(checkpoint_every) {
                BarrierKind::Checkpoint
            } else {
                BarrierKind::EpochOnly
            };
            task.barrier(kind).await;
            assert_eq!(
                emitted(out.as_ref()),
                recorded(&batch["emitted"]),
                "rows of {at}"
            );
            let metrics = &batch["stateOperators"][0];
            let metric = |name: &str| metrics[name].as_u64().expect("a metric");
            let now = task.task().counters;
            let late = now.late_rows - counted.late_rows;
            assert_eq!(
                late,
                metric("numRowsDroppedByWatermark"),
                "late rows of {at}"
            );
            let duplicates = now.duplicate_rows - counted.duplicate_rows;
            assert_eq!(
                duplicates,
                metric("numDroppedDuplicateRows"),
                "duplicates of {at}"
            );
            let stored = now.stored_rows - counted.stored_rows;
            assert_eq!(stored, metric("numRowsUpdated"), "stored rows of {at}");
            let left = task.entries().await as u64;
            assert_eq!(left, metric("numRowsTotal"), "entries after {at}");
            assert_eq!(
                total + stored - left,
                metric("numRowsRemoved"),
                "removed by {at}"
            );
            total = left;
        }
    }
}

/// Replays every run with a checkpoint every `checkpoint_every` batches and epoch-only barriers between them.
async fn replay_all(checkpoint_every: u64) {
    let golden: Value = serde_json::from_str(GOLDEN).expect("the golden file");
    let mut replayed = 0;
    for run in golden["runs"].as_array().expect("runs") {
        let shape = run["shape"].as_str().expect("a shape");
        if CHAINS.contains(&shape) || run["observed"]["kind"] == "error" {
            continue;
        }
        replay(run, checkpoint_every).await;
        replayed += 1;
    }
    assert_eq!(replayed, 34);
}

#[tokio::test]
async fn every_run_replays_with_a_checkpoint_per_batch() {
    replay_all(1).await;
}

#[tokio::test]
async fn every_run_replays_with_a_checkpoint_every_second_batch() {
    replay_all(2).await;
}

#[tokio::test]
async fn every_run_replays_with_a_checkpoint_every_third_batch() {
    replay_all(3).await;
}

#[tokio::test]
async fn every_run_replays_without_a_checkpoint() {
    replay_all(1_000).await;
}
