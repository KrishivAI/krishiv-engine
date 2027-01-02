// SPDX-License-Identifier: Apache-2.0
//! The join of two streams is one stateful operator: its keys, the event time that bounds its state, the range between
//! the event times, and what is left to check per pair. The rules are Spark's (`tests/spark-golden/streaming/join`).

use krishiv_exec::physical::{
    OperatorId, PhysNode, StreamJoinBound, StreamJoinEnd, StreamJoinRange, StreamJoinType,
    StreamSymmetricJoinPlan,
};
use krishiv_plan::analyzer::{OutputMode, StreamingRules, check_streaming};

use super::env;
use super::stream_aggregate::{as_stream, planned_stream};
use super::stream_watermark::marked;

const LEFT: &str = "(SELECT a AS lk, b AS lv, timestamp_seconds(b) AS ts FROM t) AS l";
const RIGHT: &str = "(SELECT a AS rk, b AS rv, timestamp_seconds(b) AS ts FROM t) AS r";

/// The plan of `l <how> JOIN r ON <on>`, whose sides are 10 seconds late at most.
fn planned(how: &str, on: &str) -> Result<PhysNode, String> {
    planned_sql(&format!("SELECT * FROM {LEFT} {how} JOIN {RIGHT} ON {on}"))
}

fn planned_sql(sql: &str) -> Result<PhysNode, String> {
    let env = env();
    planned_stream(&env, &marked(&env, sql, 10_000)).map_err(|e| e.to_string())
}

/// The stateful operators of a plan, the top one first, and its joins.
fn found(root: &PhysNode) -> (Vec<OperatorId>, Vec<StreamSymmetricJoinPlan>) {
    let (mut ids, mut joins, mut pending) = (Vec::new(), Vec::new(), vec![root]);
    while let Some(node) = pending.pop() {
        match node {
            PhysNode::StreamSymmetricJoin(join) => {
                assert_eq!(join.fault(), None);
                ids.push(join.operator_id);
                joins.push(join.as_ref().clone());
            }
            PhysNode::StreamDedup(dedup) => ids.push(dedup.operator_id),
            _ => {}
        }
        pending.extend(node.children().into_iter().rev());
    }
    (ids, joins)
}

fn join(how: &str, on: &str) -> StreamSymmetricJoinPlan {
    let plan = planned(how, on).unwrap();
    let (_, mut joins) = found(&plan);
    assert_eq!(joins.len(), 1, "{plan:?}");
    joins.remove(0)
}

fn end(seconds: i64, strict: bool) -> Option<StreamJoinEnd> {
    Some(StreamJoinEnd {
        offset_us: seconds * 1_000_000,
        strict,
    })
}

/// The left range of a join on `lk = rk AND <condition>`, and how many conjuncts its pairs are checked against.
fn range(condition: &str) -> (StreamJoinRange, usize) {
    let join = join("INNER", &format!("lk = rk AND {condition}"));
    let residual = join.residual.as_ref().map_or(0, |r| r.conjuncts.len());
    let StreamJoinBound::Time { left, right } = join.bound else {
        panic!("a range: {:?}", join.bound)
    };
    let mirrored = |end: Option<StreamJoinEnd>| {
        end.map(|e| StreamJoinEnd {
            offset_us: -e.offset_us,
            strict: e.strict,
        })
    };
    assert_eq!(
        right,
        StreamJoinRange {
            lower: mirrored(left.upper),
            upper: mirrored(left.lower),
        }
    );
    (left, residual)
}

#[test]
fn two_comparisons_of_the_event_times_are_the_range() {
    let both = StreamJoinRange {
        lower: end(-5, false),
        upper: end(3, false),
    };
    for condition in [
        "l.ts BETWEEN r.ts - INTERVAL 5 SECONDS AND r.ts + INTERVAL 3 SECONDS",
        "l.ts >= r.ts - INTERVAL 5 SECONDS AND l.ts <= r.ts + INTERVAL 3 SECONDS",
        "r.ts <= l.ts + INTERVAL 5 SECONDS AND r.ts + INTERVAL 3 SECONDS >= l.ts",
        "l.ts + INTERVAL 2 SECONDS >= r.ts - INTERVAL 3 SECONDS AND l.ts <= r.ts + INTERVAL 3 SECONDS",
    ] {
        assert_eq!(range(condition), (both, 0), "{condition}");
    }
}

#[test]
fn a_comparison_without_equality_is_a_strict_end() {
    let (left, residual) = range("l.ts > r.ts AND l.ts < r.ts + INTERVAL 1 MINUTE");
    assert_eq!((left.lower, left.upper), (end(0, true), end(60, true)));
    assert_eq!(residual, 0);
}

/// Whole seconds are up to a second off, so the range is wider by that and the seconds are checked per pair.
#[test]
fn event_times_compared_as_seconds_are_a_wider_range_and_still_checked() {
    for (condition, lower, upper) in [
        (
            "CAST(l.ts AS LONG) >= CAST(r.ts AS LONG) - 5",
            end(-6, true),
            None,
        ),
        (
            "CAST(l.ts AS LONG) > CAST(r.ts AS LONG) - 5",
            end(-5, true),
            None,
        ),
        (
            "CAST(l.ts AS LONG) <= 15 + CAST(r.ts AS LONG)",
            None,
            end(16, true),
        ),
        (
            "CAST(l.ts AS LONG) < CAST(r.ts AS LONG) + 15L",
            None,
            end(15, true),
        ),
        (
            "CAST(r.ts AS LONG) - 15 <= CAST(l.ts AS LONG)",
            end(-16, true),
            None,
        ),
        (
            "CAST(r.ts AS LONG) + 3 > CAST(l.ts AS LONG) + 1",
            None,
            end(2, true),
        ),
    ] {
        assert_eq!(
            range(condition),
            (StreamJoinRange { lower, upper }, 1),
            "{condition}"
        );
    }
}

/// Spark bounds the state of the value's side only; here such a `BETWEEN` is its two comparisons.
#[test]
fn a_between_over_an_expression_bounds_the_state_of_both_sides() {
    for (condition, lower, upper, residual) in [
        (
            "CAST(l.ts AS LONG) BETWEEN CAST(r.ts AS LONG) - 5 AND CAST(r.ts AS LONG) + 15",
            end(-6, true),
            end(16, true),
            2,
        ),
        (
            "CAST(r.ts AS LONG) BETWEEN CAST(l.ts AS LONG) - 15 AND CAST(l.ts AS LONG) + 5",
            end(-6, true),
            end(16, true),
            2,
        ),
        (
            "l.ts + INTERVAL 2 SECONDS BETWEEN r.ts AND r.ts + INTERVAL 9 SECONDS",
            end(-2, false),
            end(7, false),
            0,
        ),
    ] {
        assert_eq!(
            range(condition),
            (StreamJoinRange { lower, upper }, residual),
            "{condition}"
        );
    }
}

/// Spark's state watermark is the least of what its conjuncts give, so the state is kept for the loosest one.
#[test]
fn of_two_ends_the_loosest_is_the_range_and_the_other_is_still_checked() {
    let (left, residual) = range(
        "l.ts >= r.ts - INTERVAL 5 SECONDS AND l.ts > r.ts - INTERVAL 2 SECONDS AND l.ts <= r.ts",
    );
    assert_eq!((left.lower, left.upper), (end(-5, false), end(0, false)));
    assert_eq!(residual, 1);
}

#[test]
fn what_is_no_range_is_checked_per_pair() {
    let none = StreamJoinRange {
        lower: None,
        upper: None,
    };
    for condition in [
        "lv < rv",
        "l.ts <> r.ts",
        "CAST(l.ts AS DOUBLE) > CAST(r.ts AS DOUBLE) - 5",
        "CAST(l.ts AS LONG) > rv - 5",
        "l.ts > r.ts - INTERVAL 1 MONTH",
    ] {
        assert_eq!(range(condition), (none, 1), "{condition}");
    }
    let (left, residual) = range("l.ts >= r.ts AND lv < rv");
    assert_eq!((left.lower, left.upper), (end(0, false), None));
    assert_eq!(residual, 1);
}

#[test]
fn an_event_time_in_the_keys_bounds_the_state_and_the_rest_is_residual() {
    let join = join("INNER", "lk = rk AND l.ts = r.ts AND l.ts <= r.ts");
    assert_eq!(join.bound, StreamJoinBound::Key(1));
    assert_eq!(join.keys.len(), 2);
    let time = |side: &krishiv_exec::physical::StreamJoinSide| side.time.unwrap();
    assert_eq!(time(&join.left).column, join.keys[1].left.column);
    assert_eq!(time(&join.right).column, join.keys[1].right.column);
    assert!(time(&join.left).late && time(&join.right).late);
}

/// A window is keyed by its two ends, and its end is the event time.
#[test]
fn a_window_in_the_keys_is_two_keys() {
    let sql = "SELECT * FROM \
               (SELECT lk, window(ts, '10 seconds') AS lw FROM \
                 (SELECT a AS lk, timestamp_seconds(b) AS ts FROM t) AS l) \
               LEFT JOIN \
               (SELECT rk, window(ts, '10 seconds') AS rw FROM \
                 (SELECT a AS rk, timestamp_seconds(b) AS ts FROM t) AS r) \
               ON lk = rk AND lw = rw";
    let (_, joins) = found(&planned_sql(sql).unwrap());
    let [join] = &joins[..] else {
        panic!("one join: {joins:?}")
    };
    let parts: Vec<_> = join
        .keys
        .iter()
        .map(|k| (k.left.field, k.right.field))
        .collect();
    assert_eq!(
        parts,
        [(None, None), (Some(0), Some(0)), (Some(1), Some(1))]
    );
    assert_eq!(join.bound, StreamJoinBound::Key(2));
    for side in [&join.left, &join.right] {
        let time = side.time.as_ref().unwrap();
        assert!(time.window && time.late && !time.keep_null, "{time:?}");
    }
}

/// Windows compare by their start first, so a comparison of them says nothing of how far their ends are apart.
#[test]
fn a_comparison_of_windows_is_no_range() {
    let side = |k: &str, w: &str, length: &str| {
        format!(
            "(SELECT {k}, window(ts, '{length}') AS {w} FROM \
               (SELECT a AS {k}, timestamp_seconds(b) AS ts FROM t) AS s)"
        )
    };
    let (left, right) = (
        side("lk", "lw", "10 seconds"),
        side("rk", "rw", "5 seconds"),
    );
    let sql = format!("SELECT * FROM {left} JOIN {right} ON lk = rk AND lw >= rw AND lw <= rw");
    let (_, joins) = found(&planned_sql(&sql).unwrap());
    let none = StreamJoinRange {
        lower: None,
        upper: None,
    };
    let bound = StreamJoinBound::Time {
        left: none,
        right: none,
    };
    assert_eq!(joins[0].bound, bound);
    assert_eq!(joins[0].residual.as_ref().unwrap().conjuncts.len(), 2);
}

/// A join on `lk = rk AND lw = rw`, whose windows are structs with a NULL start and the event time as `end`, in the
/// order of their fields that `start_first` says for the left and the right one.
fn on_structs(start_first: [bool; 2]) -> Result<PhysNode, String> {
    let side = |k: &str, w: &str, start_first: bool| {
        let (start, end) = (
            "'start', CAST(NULL AS TIMESTAMP)",
            "'end', timestamp_seconds(b)",
        );
        let (a, b) = if start_first {
            (start, end)
        } else {
            (end, start)
        };
        format!(
            "(SELECT {k}, ts AS {w} FROM \
               (SELECT a AS {k}, named_struct({a}, {b}) AS ts FROM t) AS s)"
        )
    };
    let (left, right) = (
        side("lk", "lw", start_first[0]),
        side("rk", "rw", start_first[1]),
    );
    planned_sql(&format!(
        "SELECT * FROM {left} JOIN {right} ON lk = rk AND lw = rw"
    ))
}

/// Two structs with a NULL start and one end are equal, so their starts are a NULL-safe key; a NULL end is no event
/// time. The end is the field of that name, wherever it is.
#[test]
fn the_start_of_an_event_time_struct_is_a_null_safe_key() {
    for (start_first, null_safe, end) in [
        (true, [false, true, false], 2),
        (false, [false, false, true], 1),
    ] {
        let (_, joins) = found(&on_structs([start_first; 2]).unwrap());
        let found: Vec<_> = joins[0].keys.iter().map(|k| k.null_safe).collect();
        assert_eq!(found, null_safe);
        assert_eq!(joins[0].bound, StreamJoinBound::Key(end));
    }
}

/// The fields are equal by position, so one side's end would be the other one's start.
#[test]
fn event_time_structs_with_their_ends_at_different_positions_are_refused() {
    for start_first in [[true, false], [false, true]] {
        let error = on_structs(start_first).unwrap_err();
        assert!(error.contains("at different positions"), "{error}");
    }
}

/// A row without an event time matches nothing in a range; only an outer join still returns it.
#[test]
fn rows_without_an_event_time_are_kept_by_the_preserved_sides() {
    let on = "lk = rk AND l.ts >= r.ts AND l.ts <= r.ts + INTERVAL 1 MINUTE";
    let kept = |how: &str, on: &str| {
        let join = join(how, on);
        let of = |time: Option<krishiv_exec::physical::StreamJoinTime>| time.unwrap().keep_null;
        (join.join_type, of(join.left.time), of(join.right.time))
    };
    for (how, join_type, left, right) in [
        ("INNER", StreamJoinType::Inner, false, false),
        ("LEFT", StreamJoinType::LeftOuter, true, false),
        ("RIGHT", StreamJoinType::RightOuter, false, true),
        ("FULL", StreamJoinType::FullOuter, true, true),
        ("LEFT SEMI", StreamJoinType::LeftSemi, false, false),
    ] {
        assert_eq!(kept(how, on), (join_type, left, right), "{how}");
    }
    assert_eq!(
        kept("INNER", "lk = rk AND l.ts <=> r.ts"),
        (StreamJoinType::Inner, true, true)
    );
    // The times are read, so that they are in the join's input, but by no condition of the join.
    assert_eq!(
        kept("INNER", "lk = rk"),
        (StreamJoinType::Inner, true, true)
    );
}

/// Spark keeps the rows of a `<=>` on the event times for ever.
#[test]
fn a_null_safe_event_time_bounds_an_inner_join_only() {
    let on = "lk = rk AND l.ts <=> r.ts";
    assert_eq!(join("INNER", on).bound, StreamJoinBound::Key(1));
    assert!(matches!(
        join("LEFT", on).bound,
        StreamJoinBound::Time { .. }
    ));
}

#[test]
fn a_condition_over_one_side_is_that_sides_predicate() {
    let on = "lk = rk AND lv > 3 AND rv < 7 AND l.ts >= r.ts AND l.ts <= r.ts + INTERVAL 1 MINUTE";
    let join = join("FULL", on);
    let count =
        |p: &Option<krishiv_exec::physical::Residual>| p.as_ref().map_or(0, |p| p.conjuncts.len());
    assert_eq!(
        [
            count(&join.left.predicate),
            count(&join.right.predicate),
            count(&join.residual)
        ],
        [1, 1, 0]
    );
}

/// The operators of the two sides have ids of their own: the state is stored by them.
#[test]
fn operators_of_the_two_sides_are_numbered_apart() {
    let third = "(SELECT a AS xk, timestamp_seconds(b) AS ts FROM t) AS x";
    let sql = format!(
        "SELECT * FROM {LEFT} JOIN {RIGHT} ON lk = rk AND l.ts = r.ts \
         JOIN {third} ON lk = xk"
    );
    // One event time per side: the inner join's output has two, so it is planned without the outer one.
    let e = planned_sql(&sql).unwrap_err();
    assert!(e.contains("more than one event time column"), "{e}");

    let sql = format!(
        "SELECT lk, lv, xk FROM (SELECT lk, lv FROM {LEFT} JOIN {RIGHT} ON lk = rk AND l.ts = r.ts) \
         JOIN (SELECT xk FROM {third}) ON lk = xk"
    );
    let (ids, joins) = found(&planned_sql(&sql).unwrap());
    assert_eq!(joins.len(), 2);
    assert_eq!(ids, [OperatorId(2), OperatorId(1)]);
}

#[test]
fn joins_the_operator_does_not_do_are_refused() {
    for (how, on, said) in [
        ("LEFT ANTI", "lk = rk", "this type of join"),
        ("INNER", "l.ts <= r.ts", "without an equality"),
        (
            "INNER",
            "lk = rk AND l.ts = timestamp_seconds(rv)",
            "not the other stream's",
        ),
        (
            "INNER",
            "named_struct('x', lk, 'y', lv) = named_struct('x', rk, 'y', rv)",
            "struct with nullable fields",
        ),
    ] {
        let e = planned(how, on).unwrap_err();
        assert!(e.contains(said), "{how} {on}: {e}");
    }
}

/// A side of the matrix' joins; only one with an alias gets a watermark ([`marked`]).
fn side(prefix: &str, watermark: bool, window: bool) -> String {
    let alias = if watermark {
        format!(" AS {prefix}")
    } else {
        String::new()
    };
    let time = if window {
        format!("window(ts, '10 seconds') AS {prefix}w")
    } else {
        format!("ts AS {prefix}t")
    };
    format!(
        "(SELECT {prefix}k, {prefix}v, {time} FROM \
           (SELECT a AS {prefix}k, b AS {prefix}v, timestamp_seconds(b) AS ts FROM t){alias})"
    )
}

/// Every join of two streams in Spark's support matrix starts here exactly when it does there, and is refused with
/// Spark's text.
#[test]
fn joins_of_two_streams_start_as_in_spark() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/spark-golden/streaming/join/spark-4.2.0.json"
    );
    let golden: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let env = env();
    let mut checked = 0;
    for cell in golden["support_matrix"].as_array().unwrap() {
        if cell["streams"] != "both" {
            continue;
        }
        let text = |key: &str| cell[key].as_str().unwrap();
        let how = match text("how") {
            "inner" => "INNER",
            "left_outer" => "LEFT",
            "right_outer" => "RIGHT",
            "full_outer" => "FULL",
            "left_semi" => "LEFT SEMI",
            "left_anti" => "LEFT ANTI",
            other => panic!("{other}"),
        };
        let (watermark, window) = (text("watermark"), text("cond") == "window_key");
        let sql = format!(
            "SELECT * FROM {} {how} JOIN {} ON {}",
            side("l", matches!(watermark, "both" | "left"), window),
            side("r", matches!(watermark, "both" | "right"), window),
            golden["conditions"][text("cond")].as_str().unwrap()
        );
        let plan = as_stream(&marked(&env, &sql, 10_000));
        let mode = OutputMode::parse(text("mode")).unwrap();
        let ours = check_streaming(&plan, mode, StreamingRules::default());
        let spark = &cell["observed"];
        match ours {
            Ok(()) => assert_eq!(spark["kind"], "started", "{cell}"),
            Err(e) => {
                assert_eq!(spark["kind"], "error", "{cell}: {}", e.error);
                let message = spark["message"].as_str().unwrap();
                assert!(message.contains(e.error.message()), "{cell}: {}", e.error);
            }
        }
        checked += 1;
    }
    assert_eq!(checked, 288);
}
