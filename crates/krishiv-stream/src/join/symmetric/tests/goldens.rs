// SPDX-License-Identifier: Apache-2.0
//! The inner join against what Spark 4.2.0 emitted, stored, evicted and dropped, batch by batch. One Spark batch is
//! one epoch here: its rows are late by the watermark of the batch before it, and state goes by its own.

use arrow_array::StringArray;
use arrow_cast::parse::string_to_timestamp_nanos;
use serde_json::Value;

use super::*;

const GOLDEN: &str =
    include_str!("../../../../../../tests/spark-golden/streaming/join/spark-4.2.0.json");

/// Conditions whose state is laid out key first: they bound at most one end of a side, or not both sides.
const KEY_FIRST: [&str; 4] = ["equi_only", "lower_only", "non_time_residual", "upper_only"];

/// Key, event time in microseconds (the end, for a window), value.
type Text = (Option<String>, Option<i64>, Option<String>);

/// How a run is replayed; none of it may change what the join emits.
#[derive(Debug, Clone, Copy)]
struct Replay {
    bucket_us: Option<i64>,
    right_first: bool,
    budget: usize,
    /// A checkpoint ends every this many epochs.
    checkpoint_every: u64,
}

fn list(value: &Value) -> &[Value] {
    value.as_array().expect("a list")
}

fn text(value: &Value) -> Option<String> {
    value.as_str().map(str::to_owned)
}

fn number(value: &Value) -> u64 {
    value.as_u64().expect("a count")
}

fn micros(text: &str) -> i64 {
    string_to_timestamp_nanos(text).expect("a time") / 1_000
}

/// The end of the ten-second window that holds `time_us`.
fn window_end(time_us: i64) -> i64 {
    (time_us.div_euclid(10 * S) + 1) * 10 * S
}

fn input(step: &Value, side: JoinSide, window: bool) -> Vec<Text> {
    let (at, [k, t, v]) = match side {
        Left => (0, ["lk", "lt", "lv"]),
        Right => (1, ["rk", "rt", "rv"]),
    };
    let time = |row: &Value| {
        let time = micros(row[t].as_str()?);
        Some(if window { window_end(time) } else { time })
    };
    let rows = list(&step["input"][at]).iter();
    rows.map(|row| (text(&row[k]), time(row), text(&row[v])))
        .collect()
}

/// The rows Spark emitted. A window is written `start/end` and follows the value.
fn emitted(batch: &Value, window: bool) -> Vec<(Text, Text)> {
    let side = |row: &[Value]| {
        let (t, v) = if window { (2, 1) } else { (1, 2) };
        let time = row[t].as_str().map(|time| {
            let end = time.split('/').next_back().expect("an end");
            micros(end)
        });
        (text(&row[0]), time, text(&row[v]))
    };
    let rows = list(&batch["emitted"]).iter().map(|row| {
        let (left, right) = list(row).split_at(3);
        let right = if right.is_empty() {
            Text::default()
        } else {
            side(right)
        };
        (side(left), right)
    });
    sorted(rows.collect())
}

fn sorted(mut rows: Vec<(Text, Text)>) -> Vec<(Text, Text)> {
    rows.sort();
    rows
}

fn schema(window: bool) -> SchemaRef {
    let time = if window { window_type() } else { time_type() };
    Arc::new(Schema::new(vec![
        Field::new("k", ArrowType::Utf8, true),
        Field::new("t", time, true),
        Field::new("v", ArrowType::Utf8, true),
    ]))
}

fn to_batch(rows: &[Text], window: bool) -> Batch {
    let times: TimestampMicrosecondArray = rows.iter().map(|r| r.1).collect();
    let times = times.with_timezone("UTC");
    let times: ArrayRef = if window {
        let ArrowType::Struct(fields) = window_type() else {
            panic!("a window is a struct");
        };
        let starts: TimestampMicrosecondArray =
            rows.iter().map(|r| r.1.map(|t| t - 10 * S)).collect();
        let nulls = times.nulls().cloned();
        let ends: Vec<ArrayRef> = vec![Arc::new(starts.with_timezone("UTC")), Arc::new(times)];
        Arc::new(StructArray::new(fields, ends, nulls))
    } else {
        Arc::new(times)
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(rows.iter().map(|r| r.0.as_deref()).collect::<StringArray>()),
        times,
        Arc::new(rows.iter().map(|r| r.2.as_deref()).collect::<StringArray>()),
    ];
    Batch::new(RecordBatch::try_new(schema(window), columns).expect("a batch"))
}

fn from_batch(batch: &Batch, window: bool) -> Vec<(Text, Text)> {
    let side = |at: usize, row: usize| {
        let string = |column: usize| {
            let column = batch.data().column(column).as_string::<i32>();
            column.is_valid(row).then(|| column.value(row).to_owned())
        };
        let time = batch.data().column(at + 1);
        let ends = if window {
            time.as_struct().column(1)
        } else {
            time
        };
        let ends = ends.as_primitive::<arrow_array::types::TimestampMicrosecondType>();
        let end = (time.is_valid(row) && ends.is_valid(row)).then(|| ends.value(row));
        (string(at), end, string(at + 2))
    };
    // A left semi join returns the left row alone.
    let paired = batch.data().num_columns() > 3;
    let right = |row| {
        if paired {
            side(3, row)
        } else {
            Text::default()
        }
    };
    (0..batch.data().num_rows())
        .map(|row| (side(0, row), right(row)))
        .collect()
}

/// The join of one of the golden file's conditions and join types; `declared` is the only side with a watermark, if one has none.
fn spec(golden: &Value, bucket_us: Option<i64>) -> SymmetricJoinSpec {
    let condition = golden["cond"].as_str().expect("a condition");
    let declared = golden["wm"].as_str();
    let backend = Arc::new(MemoryBackend::new());
    let window = condition == "window_key";
    let mut spec = if window || condition == "equal_time" {
        time_key(&backend, window)
    } else {
        interval(&backend)
    };
    spec.bucket_us = bucket_us;
    spec.join_type = join_type(golden);
    let kept = preserved(spec.join_type);
    for (side, name) in [(&mut spec.left, "left"), (&mut spec.right, "right")] {
        // The planner keeps the NULL times of a preserved side, except a window key's.
        // A join without a time condition keeps them all: they match by key.
        let timeless = matches!(condition, "equi_only" | "non_time_residual");
        if kept[usize::from(name == "right")] && !window || timeless {
            side.time.as_mut().expect("a time").null = NullTime::Keep;
        }
        side.schema = schema(window);
        side.keys[0].data_type = DataType::String;
        side.keys[0].null_safe = condition == "null_safe_key";
        side.time.as_mut().expect("a time").late =
            declared.is_none_or(|d| d == name || d == "both");
    }
    if condition == "one_sided_pred" {
        spec.left.predicate = Some(Arc::new(FnPredicate(|b: &RecordBatch| {
            let values = b.column(2).as_string::<i32>().iter();
            Ok(values.map(|v| v.map(|v| v == "keep")).collect())
        })));
    }
    // The left time from the right one, in seconds, and whether the ends are left out.
    let (lower, upper, strict) = match condition {
        "window_key" | "equal_time" => return spec,
        "interval_between" | "null_safe_key" | "one_sided_pred" => (-5, 15, false),
        "interval_gt_lt" => (-5, 15, true),
        "interval_ge_le" => (0, 60, false),
        "interval_arith_both" => (-5, 10, true),
        "equi_only" => return bounded(spec, SideBound::None, SideBound::None),
        "non_time_residual" => {
            spec.residual = Some(Arc::new(FnPredicate(|b: &RecordBatch| {
                let left = b.column(2).as_string::<i32>().iter();
                let pairs = left.zip(b.column(5).as_string::<i32>().iter());
                Ok(pairs.map(|(l, r)| Some(l? != r?)).collect())
            })));
            return bounded(spec, SideBound::None, SideBound::None);
        }
        // The planner's bounds: a second wider than the condition, which is checked per pair. Spark finds a bound for
        // the left side alone in this one.
        "interval_cast_long" => {
            spec.residual = Some(Arc::new(FnPredicate(|b: &RecordBatch| {
                let time = |at: usize| {
                    let column = b.column(at);
                    column.as_primitive::<arrow_array::types::TimestampMicrosecondType>()
                };
                let pairs = time(1).iter().zip(time(4));
                let near = |(l, r): (Option<i64>, Option<i64>)| {
                    Some((-5..=15).contains(&(l?.div_euclid(S) - r?.div_euclid(S))))
                };
                Ok(pairs.map(near).collect())
            })));
            (-6, 16, true)
        }
        "lower_only" => {
            let left = SideBound::LowerOnly {
                lower: TimeEnd::strict(-8 * S),
            };
            let right = SideBound::UpperOnly {
                upper: TimeEnd::strict(8 * S),
            };
            return bounded(spec, left, right);
        }
        "upper_only" => {
            let left = SideBound::UpperOnly {
                upper: TimeEnd::strict(8 * S),
            };
            let right = SideBound::LowerOnly {
                lower: TimeEnd::strict(-8 * S),
            };
            return bounded(spec, left, right);
        }
        other => panic!("no bounds are written down for {other}"),
    };
    let end = |seconds: i64| match strict {
        true => TimeEnd::strict(seconds * S),
        false => TimeEnd::inclusive(seconds * S),
    };
    let bound = |lower, upper| SideBound::Interval {
        lower: end(lower),
        upper: end(upper),
    };
    spec.bounds = JoinStateBounds {
        left: bound(lower, upper),
        right: bound(-upper, -lower),
    };
    spec
}

fn bounded(mut spec: SymmetricJoinSpec, left: SideBound, right: SideBound) -> SymmetricJoinSpec {
    spec.bounds = JoinStateBounds { left, right };
    spec
}

fn join_type(golden: &Value) -> StreamJoinType {
    match golden["how"].as_str() {
        Some("inner") => StreamJoinType::Inner,
        Some("left_outer") => StreamJoinType::LeftOuter,
        Some("right_outer") => StreamJoinType::RightOuter,
        Some("full_outer") => StreamJoinType::FullOuter,
        Some("left_semi") => StreamJoinType::LeftSemi,
        other => panic!("no join type for {other:?}"),
    }
}

/// Whether the left and the right side's unmatched rows are returned.
fn preserved(join_type: StreamJoinType) -> [bool; 2] {
    match join_type {
        StreamJoinType::LeftOuter => [true, false],
        StreamJoinType::RightOuter => [false, true],
        StreamJoinType::FullOuter => [true, true],
        _ => [false, false],
    }
}

async fn push(run: &mut Run, side: JoinSide, batch: &Batch, window: bool) -> Vec<(Text, Text)> {
    run.note(side, batch);
    let mut rows = Vec::new();
    loop {
        let step = run
            .op
            .prefetch(side.input(), batch, run.budget, &mut run.local)
            .await
            .expect("prefetch");
        match run.op.process(side.input(), batch, &mut run.local) {
            Ok(OperatorOutput::NeedMoreInput(out)) => {
                rows.extend(out.iter().flat_map(|b| from_batch(b, window)));
            }
            other => panic!("process ended as {:?}", other.map(|_| ())),
        }
        if step == PrefetchStep::Ready {
            return rows;
        }
    }
}

/// The late rows of both sides and the stored rows of each since the join started.
fn counts(run: &mut Run) -> (u64, [u64; 2]) {
    let [left, right] = [Left, Right].map(|side| run.counted(side));
    (left.0 + right.0, [left.1, right.1])
}

/// How many right rows of a step matched a left row of the same step and are evicted at its end, where the join key is
/// the event time.
fn evicted_pairs(step: &Value, condition: &str, rows: &[(Text, Text)], watermark: i64) -> u64 {
    if condition != "equal_time" {
        return 0;
    }
    let left = input(step, Left, false);
    let right = input(step, Right, false).into_iter();
    let evicted = right.filter(|right| {
        right.1.is_some_and(|time| time <= watermark)
            && rows
                .iter()
                .any(|row| row.1 == *right && left.contains(&row.0))
    });
    evicted.count() as u64
}

/// How many right rows of `interval_cast_long` are stored and then expire, by the rule written out by hand: a left row
/// still to come is later than the watermark and matches right rows less than 16 seconds older than itself, so a right
/// row 16 seconds older than the watermark has no more matches. A late row (`late`, the watermark of the batch before)
/// is never stored.
fn expired_right_rows(times: &[(i64, i64)], watermark: i64) -> u64 {
    let stored = times.iter().filter(|(time, late)| time > late);
    let expired = stored.filter(|(time, _)| *time <= watermark - 16 * S);
    expired.count() as u64
}

async fn replay(golden: &Value, how: Replay) {
    let id = golden["id"].as_str().expect("an id");
    let condition = golden["cond"].as_str().expect("a condition");
    let window = condition == "window_key";
    let mut run = Run::new(spec(golden, how.bucket_us)).await;
    run.budget = how.budget;
    let preserved = preserved(run.op.spec.join_type);
    let semi = run.op.spec.join_type == StreamJoinType::LeftSemi;
    // Known difference (README item 8): Spark keeps every right row of this join, and here they expire too.
    let right_expires = condition == "interval_cast_long";
    assert!(
        !right_expires || !preserved[1],
        "{id}: no rule is written for it"
    );
    // The time of each right row read, with the watermark it was late by.
    let (mut right_times, mut expired_right) = (Vec::new(), 0);
    let (mut before, mut held) = (0, [0, 0]);
    for step in list(&golden["observed"]["steps"]) {
        for (nth, batch) in list(&step["batches"]).iter().enumerate() {
            let at = format!("{id}, batch {}, {how:?}", batch["batchId"]);
            let watermark = batch["eventTime"]["watermark"].as_str();
            let watermark = micros(watermark.expect("a watermark"));
            run.epoch += 1;
            let context = EpochContext {
                epoch: EpochId(run.epoch),
                batch_timestamp_us: 0,
                watermark: WatermarkView {
                    for_late_events_us: before,
                    for_eviction_us: watermark,
                },
            };
            if right_expires {
                if nth == 0 {
                    let rows = input(step, Right, false).into_iter();
                    let times = rows.filter_map(|(key, time, _)| key.and(time));
                    right_times.extend(times.map(|time| (time, before)));
                }
                expired_right = expired_right_rows(&right_times, watermark);
            }
            before = watermark;
            let started = run.emit(EmitTrigger::EpochStart(Arc::new(context))).await;
            assert!(matches!(started, Ok(EmitStep::Done(None))), "{at}");

            let earlier = counts(&mut run);
            let mut rows = Vec::new();
            // The step's rows are in its first batch; the ones after it only move the watermark.
            if nth == 0 {
                let mut sides = [Left, Right];
                if how.right_first {
                    sides.reverse();
                }
                for side in sides {
                    let input = to_batch(&input(step, side, window), window);
                    rows.extend(push(&mut run, side, &input, window).await);
                }
            }
            if run.epoch.is_multiple_of(how.checkpoint_every) {
                run.checkpoint().await;
            } else {
                run.barrier(BarrierKind::EpochOnly).await;
            }

            for returned in std::mem::take(&mut run.returned) {
                rows.extend(from_batch(&returned, window));
            }

            let [spark] = list(&batch["stateOperators"]) else {
                panic!("{at}: one stateful operator");
            };
            let expected = emitted(batch, window);
            // Spark reads the left side first, so it knows which of the right rows this batch evicts have matched and
            // does not store them. Read first, a preserved right side must hold them until the left rows arrive.
            let held_for_match = if nth == 0 && how.right_first && preserved[1] {
                evicted_pairs(step, condition, &expected, watermark)
            } else {
                0
            };
            assert_eq!(sorted(rows), sorted(expected), "{at}: rows");
            let now = counts(&mut run);
            let late = now.0 - earlier.0;
            let stored = [0, 1].map(|side| now.1[side] - earlier.1[side]);
            let dropped = number(&spark["numRowsDroppedByWatermark"]);
            assert_eq!(late, dropped, "{at}: late");
            // Spark reads a left semi join's right side first, and a left row that finds its match at once is not stored.
            if !semi || how.right_first {
                let updated = number(&spark["numRowsUpdated"]);
                let stored = stored[0] + stored[1];
                assert_eq!(stored, updated + held_for_match, "{at}: stored");
            }
            let total = [run.stored(Left).await, run.stored(Right).await].map(|n| n as u64);
            let expected = number(&spark["numRowsTotal"]);
            if how.bucket_us == Some(S) || KEY_FIRST.contains(&condition) {
                // Every time is a whole second, so no bucket holds rows on both sides of a bound. Rows stored by key
                // go one by one.
                let removed = [0, 1].map(|side| held[side] + stored[side] - total[side]);
                assert_eq!(total[0] + total[1] + expired_right, expected, "{at}: state");
                // Spark leaves the rows of a preserved side out of its count.
                let removed: u64 = [0, 1]
                    .into_iter()
                    .filter(|&side| !preserved[side] && !(right_expires && side == 1))
                    .map(|side| removed[side])
                    .sum();
                if !semi || how.right_first {
                    let spark = number(&spark["numRowsRemoved"]);
                    assert_eq!(removed, spark, "{at}: evicted");
                }
            } else {
                assert!(
                    total[0] + total[1] + expired_right >= expected,
                    "{at}: {total:?} rows of {expected} held"
                );
            }
            held = total;
        }
    }
    assert!(
        !right_expires || expired_right > 0,
        "{id}: no right row expired"
    );
}

/// Replays every run that Spark ran, the inner ones or the others, and checks how many there are and how many of them
/// store their rows key first.
async fn replay_all(inner: bool, how: Replay, runs: [usize; 2]) {
    let golden: Value = serde_json::from_str(GOLDEN).expect("the golden file");
    let mut replayed = [0, 0];
    for run in list(&golden["runs"]) {
        let (Some(join), Some(condition)) = (run["how"].as_str(), run["cond"].as_str()) else {
            continue;
        };
        if (join == "inner") != inner || run["observed"]["kind"] != "steps" {
            continue;
        }
        replay(run, how).await;
        replayed[usize::from(KEY_FIRST.contains(&condition))] += 1;
    }
    assert_eq!(replayed, runs);
}

async fn replay_inner(how: Replay) {
    replay_all(true, how, [24, 8]).await;
}

async fn replay_unmatched(how: Replay) {
    replay_all(false, how, [45, 4]).await;
}

const EXACT: Replay = Replay {
    bucket_us: Some(S),
    right_first: false,
    budget: usize::MAX,
    checkpoint_every: 1,
};

#[tokio::test]
async fn the_inner_join_matches_spark_batch_by_batch() {
    replay_inner(EXACT).await;
}

#[tokio::test]
async fn the_inner_join_matches_spark_right_first_in_slices() {
    replay_inner(Replay {
        right_first: true,
        budget: 1,
        checkpoint_every: 3,
        ..EXACT
    })
    .await;
}

#[tokio::test]
async fn the_inner_join_matches_spark_with_default_buckets() {
    replay_inner(Replay {
        bucket_us: None,
        checkpoint_every: 2,
        ..EXACT
    })
    .await;
}

/// A bucket of a minute holds rows on both sides of nearly every bound.
#[tokio::test]
async fn the_inner_join_matches_spark_with_wide_buckets() {
    for checkpoint_every in [1, 3] {
        replay_inner(Replay {
            bucket_us: Some(60 * S),
            checkpoint_every,
            ..EXACT
        })
        .await;
    }
}

#[tokio::test]
async fn outer_and_semi_joins_match_spark_batch_by_batch() {
    replay_unmatched(EXACT).await;
}

#[tokio::test]
async fn outer_and_semi_joins_match_spark_right_first_in_slices() {
    replay_unmatched(Replay {
        right_first: true,
        budget: 1,
        checkpoint_every: 3,
        ..EXACT
    })
    .await;
}

#[tokio::test]
async fn outer_and_semi_joins_match_spark_with_default_buckets() {
    replay_unmatched(Replay {
        bucket_us: None,
        checkpoint_every: 2,
        ..EXACT
    })
    .await;
}

#[tokio::test]
async fn outer_and_semi_joins_match_spark_with_wide_buckets() {
    for checkpoint_every in [1, 3] {
        replay_unmatched(Replay {
            bucket_us: Some(60 * S),
            checkpoint_every,
            ..EXACT
        })
        .await;
    }
}

/// A stored key holds one byte more for each zero byte of the join key, so a key of them passes the limit at half the
/// length of another.
#[tokio::test]
async fn a_join_key_of_zero_bytes_is_measured_as_it_is_stored() {
    let golden: Value = serde_json::from_str(GOLDEN).expect("the golden file");
    let golden = (list(&golden["runs"]).iter())
        .find(|r| r["cond"] == "equi_only" && r["how"] == "inner")
        .expect("a run");
    for (byte, fits) in [("x", true), ("\0", false)] {
        let mut run = Run::new(spec(golden, None)).await;
        run.begin(0).await;
        let row = (Some(byte.repeat(40_000)), Some(S), None);
        let batch = to_batch(&[row], false);
        let input = Left.input();
        let read = run.op.prefetch(input, &batch, usize::MAX, &mut run.local);
        assert_eq!(read.await.expect("prefetch"), PrefetchStep::Ready);
        let answer = run.op.process(input, &batch, &mut run.local);
        assert_eq!(answer.is_ok(), fits, "{byte:?}");
        if let Err(error) = answer {
            let class = error.error_class();
            assert_eq!(class.name(), "KRISHIV_IVM_STATE_KEY_TOO_LARGE");
        }
    }
}
