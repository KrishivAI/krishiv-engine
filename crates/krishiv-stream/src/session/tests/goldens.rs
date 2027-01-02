// SPDX-License-Identifier: Apache-2.0
//! Replays the session window runs of Spark 4.2.0, batch by batch.

use super::*;

const GOLDEN: &str =
    include_str!("../../../../../tests/fixtures/spark-4.2.0/stream-aggregation/aggregation.json");

/// The runs that are replayed.
const RUNS: [&str; 12] = [
    "null_time_session_complete",
    "session_append",
    "session_append_dynamic_gap_expr",
    "session_append_gap_column",
    "session_append_noDataBatches_disabled",
    "session_complete",
    "session_complete_before_1970",
    "session_complete_before_1970_watermark",
    "session_complete_gap_column",
    "session_complete_late",
    "session_complete_negative_gap_literal",
    "session_complete_zero_gap_literal",
];

/// What the planner or the checkpoint's plan check decides before the operator runs, and the batch expansion.
const NOT_HERE: [&str; 7] = [
    "expansion_session_batch_gap_5s",
    "expansion_session_batch_gap_column",
    "restart_session_add_sum",
    "restart_session_to_tumbling",
    "restart_tumbling_to_session",
    "session_update",
    "session_without_key_refused",
];

/// The restarts that this file replays on their own.
const RESTART: &str = "restart_session_gap_5s_to_10s";
const TO_COMPLETE: &str = "restart_session_append_to_complete";

fn goldens() -> Map<String, Value> {
    match serde_json::from_str(GOLDEN).expect("the goldens") {
        Value::Object(cases) => cases,
        _ => panic!("the goldens are an object"),
    }
}

fn list<'a>(value: &'a Value, name: &str) -> &'a Vec<Value> {
    value[name].as_array().unwrap_or_else(|| panic!("{name}"))
}

/// The number in a gap such as `10 seconds`.
fn gap_seconds(text: &str) -> i64 {
    let seconds = text.strip_suffix(" seconds").expect("seconds");
    seconds.parse().expect("a number")
}

/// The gap of an input row of the run `name`, in seconds.
fn gap(name: &str, row: &Value) -> Option<i64> {
    if name.ends_with("_gap_column") {
        let text = row["g"].as_str()?;
        return Some(gap_seconds(text));
    }
    Some(match name {
        "session_append_dynamic_gap_expr" if row["k"] != "a" => 10,
        "session_complete_zero_gap_literal" => 0,
        "session_complete_negative_gap_literal" => -5,
        _ => 5,
    })
}

fn input<'a>(name: &str, step: &'a Value) -> Vec<Row<'a>> {
    (list(step, "input").iter())
        .map(|row| {
            let v = row["v"].as_i64().map(|v| i32::try_from(v).expect("an int"));
            (row["k"].as_str(), row["t"].as_i64(), gap(name, row), v)
        })
        .collect()
}

/// The watermark of a batch in seconds; the fixture's are all in the first minute of 1970. Without one it is 0, which is
/// what the engine gives the operator then.
fn watermark(progress: &Value) -> i64 {
    let Some(text) = progress["watermark"].as_str() else {
        return 0;
    };
    let seconds = text
        .strip_prefix("1970-01-01T00:00:")
        .and_then(|text| text.strip_suffix(".000Z"));
    seconds.expect("a time").parse().expect("a number")
}

/// What Spark's metric counts: the rows its partial aggregate made of the late rows of a batch.
fn late_groups(late: &[LateRows]) -> usize {
    let mut groups = BTreeSet::new();
    for late in late {
        let batch = late.batch.as_ref().expect("the rows").data();
        let windows = read_bounds(batch.column(1)).expect("windows");
        for (row, window) in windows.into_iter().enumerate() {
            let window = window.expect("a window");
            let key = cell(batch.column(0), row).to_string();
            groups.insert((key, window.start, window.end));
        }
    }
    groups.len()
}

async fn replay(name: &str, case: &Value, checkpoint_every: u64) {
    let output = match case["mode"].as_str() {
        Some("append") => Append,
        Some("complete") => Complete,
        other => panic!("mode {other:?}"),
    };
    // Some runs have no sum.
    let with_columns = |mut rows: Vec<Value>| {
        let columns = list(case, "schema");
        for row in &mut rows {
            if let Value::Object(cells) = row {
                cells.retain(|cell, _| columns.iter().any(|column| column[0] == cell.as_str()));
            }
        }
        normal(rows)
    };
    let mut spec = spec(&backend(), output);
    spec.watermark = (list(case, "steps").iter())
        .filter_map(|step| step["batches"].as_array())
        .flatten()
        .any(|batch| batch["progress"]["watermark"].is_string());
    let mut run = Run::new(spec).await;
    // A watermark starts at 0, and the first batch has late rows too.
    let mut late_at = 0;
    let mut replayed = 0;
    for step in list(case, "steps") {
        if step["input"].is_null() {
            assert!(list(step, "batches").is_empty(), "{name}");
            continue;
        }
        for (place, batch) in list(step, "batches").iter().enumerate() {
            let at = format!("{name}, batch {}", batch["batchId"]);
            let progress = &batch["progress"];
            let evict_at = watermark(progress);
            run.begin(late_at, evict_at).await;
            // The batches after the first of a step are the ones without data.
            if place == 0 {
                run.push(&input(name, step)).await;
            }
            let late = run.late();
            let checkpoint = run.epoch.is_multiple_of(checkpoint_every);
            let out = run
                .barrier(if checkpoint {
                    BarrierKind::Checkpoint
                } else {
                    BarrierKind::EpochOnly
                })
                .await;
            let found = json_rows(&out.batches);
            let state = &progress["stateOperators"][0];
            let removed = if output == Append { found.len() } else { 0 };
            assert_eq!(state["numRowsRemoved"], removed, "{at}");
            assert_eq!(
                state["numRowsDroppedByWatermark"],
                late_groups(&late),
                "{at}"
            );
            assert_eq!(state["numRowsTotal"], run.sessions().await.len(), "{at}");
            assert_eq!(
                with_columns(found),
                normal(list(batch, "rows").clone()),
                "{at}"
            );
            if let Some(snapshots) = out.snapshots {
                run = run.restart(snapshots, output).await;
            }
            late_at = evict_at;
            replayed += 1;
        }
    }
    assert!(replayed > 0, "{name}");
}

async fn replay_all(checkpoint_every: u64) {
    let cases = goldens();
    for name in RUNS {
        replay(name, &cases[name], checkpoint_every).await;
    }
}

#[tokio::test]
async fn sparks_session_runs_with_a_restart_after_every_batch() {
    replay_all(1).await;
}

#[tokio::test]
async fn sparks_session_runs_with_a_restart_after_every_second_batch() {
    replay_all(2).await;
}

#[tokio::test]
async fn sparks_session_runs_with_a_restart_after_every_third_batch() {
    replay_all(3).await;
}

#[tokio::test]
async fn sparks_session_runs_without_a_restart() {
    replay_all(1_000).await;
}

#[test]
fn every_session_golden_is_replayed_or_skipped_by_name() {
    let cases = goldens();
    let mut found: Vec<&str> = (cases.keys().map(String::as_str))
        .filter(|name| name.contains("session"))
        .collect();
    let mut expected: Vec<&str> = RUNS
        .into_iter()
        .chain(NOT_HERE)
        .chain([RESTART, TO_COMPLETE])
        .collect();
    found.sort_unstable();
    expected.sort_unstable();
    assert_eq!(found, expected);
}

/// The gap is not part of the state: a query may restart with another one, and a stored session keeps its end.
#[tokio::test]
async fn a_query_restarts_with_another_gap() {
    let cases = goldens();
    // `RESTART_ROWS` of the generator, before and after the restart.
    let rows = |gap| [("a", 1), ("b", 3), ("a", 12)].map(|(k, t)| row(k, t, gap, 1));
    let mut run = Run::new(spec(&backend(), Complete)).await;
    run.begin(NEVER, NEVER).await;
    run.push(&rows(5)).await;
    let (_, mut run) = run.checkpoint_and_restart(Complete).await;
    let found = run
        .epoch((NEVER, NEVER), &rows(10), BarrierKind::Checkpoint)
        .await;
    assert_eq!(found, after_the_restart(&cases[RESTART]));
}

/// Spark's complete mode does not show again what append mode emitted and evicted before the restart. The second run
/// reads the same rows again: two of them are late for the watermark of the first, and are dropped in complete mode too.
#[tokio::test]
async fn a_query_restarts_from_append_in_complete_mode() {
    let cases = goldens();
    let rows = [("a", 1), ("b", 3), ("a", 12)].map(|(k, t)| row(k, t, 5, 1));
    let mut run = Run::new(spec(&backend(), Append)).await;
    run.epoch((NEVER, NEVER), &rows, BarrierKind::EpochOnly)
        .await;
    // The batch without data that the watermark, 12 - 1, asks for.
    run.begin(NEVER, 11).await;
    let (closed, mut run) = run.checkpoint_and_restart(Complete).await;
    assert_eq!(closed, [session("a", 1, 6, 1, 1), session("b", 3, 8, 1, 1)]);
    run.begin(11, 11).await;
    run.push(&rows).await;
    assert_eq!(late_groups(&run.late()), 2);
    let found = json_rows(&run.barrier(BarrierKind::Checkpoint).await.batches);
    assert_eq!(found, after_the_restart(&cases[TO_COMPLETE]));
}

/// The rows of the batch after the restart of `case`; each input row has the value 1 here, so the sum is the count.
fn after_the_restart(case: &Value) -> Vec<Value> {
    let time = |value: &Value| {
        let text = value
            .as_str()
            .and_then(|t| t.strip_prefix("1970-01-01 00:00:"));
        text.expect("a time").parse::<i64>().expect("a number")
    };
    let expected = (list(&case["restart_batches"][0], "rows").iter())
        .map(|row| {
            let window = &row["session_window"];
            let (start, end) = (time(&window["start"]), time(&window["end"]));
            let c = row["c"].as_i64().expect("a count");
            session(row["k"].as_str().expect("a key"), start, end, c, c)
        })
        .collect();
    normal(expected)
}
