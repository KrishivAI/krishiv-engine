// SPDX-License-Identifier: Apache-2.0
//! Spark 4.3's `ASOF JOIN ... MATCH_CONDITION (...)` end to end: the match directions, strict and
//! exact comparisons, left joins, NULL values and keys, a residual condition, no equality key, `USING`,
//! a spilled group, and the flag. The Spark goldens are the upstream `join-asof-*.sql` files (the
//! 4.3.0 golden profile); these cases pin the executor's paths.
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int32Type, Int64Type};
use arrow_schema::DataType;
use futures::executor::block_on;
use krishiv_session::Session;

fn session() -> Session {
    let s = Session::new().unwrap();
    for sql in [
        "SET spark.sql.join.asofJoin.enabled=true",
        "CREATE TEMPORARY VIEW t AS SELECT * FROM VALUES \
         (1, 'a', 10), (2, 'a', 20), (3, 'a', 30), (4, 'b', 15), (5, 'c', 5), (6, 'a', NULL), \
         (7, NULL, 20) AS t(id, k, ts)",
        "CREATE TEMPORARY VIEW q AS SELECT * FROM VALUES \
         (100, 'a', 10), (101, 'a', 18), (102, 'a', 19), (103, 'a', 25), (104, 'b', 20), \
         (105, 'a', NULL), (106, NULL, 21) AS q(qid, k, ts)",
    ] {
        block_on(async { s.sql(sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    s
}

fn cell(c: &dyn Array, row: usize) -> String {
    if c.is_null(row) {
        return "NULL".into();
    }
    match c.data_type() {
        DataType::Int32 => c.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => c.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Float32 => format!("{:?}", c.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => format!("{:?}", c.as_primitive::<Float64Type>().value(row)),
        DataType::Utf8 => c.as_string::<i32>().value(row).to_owned(),
        DataType::Utf8View => c.as_string_view().value(row).to_owned(),
        other => format!("<{other}>"),
    }
}

/// The rows (`a|b`) of `sql`, sorted.
fn rows(s: &Session, sql: &str) -> Vec<String> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|r| {
                b.columns()
                    .iter()
                    .map(|c| cell(c.as_ref(), r))
                    .collect::<Vec<_>>()
                    .join("|")
            })
        })
        .collect();
    out.sort();
    out
}

/// A golden's tables as Spark's generator read them: each written to Parquet and read back as a
/// temporary view, so their columns are nullable as Spark's are.
fn parquet_views<'a>(
    s: &Session,
    dir: &std::path::Path,
    tables: impl Iterator<Item = (&'a String, &'a str)>,
) {
    for (name, sql) in tables {
        let path = dir.join(name);
        let path = path.to_str().unwrap();
        block_on(async { s.sql(sql).await?.write().parquet(path).await })
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        block_on(async {
            s.sql(&format!(
                "CREATE TEMPORARY VIEW {name} USING parquet OPTIONS (path '{path}')"
            ))
            .await?
            .collect()
            .await
        })
        .unwrap_or_else(|e| panic!("{name}: {e}"));
    }
}

/// A result's columns as the goldens record them: name, `simpleString` type, nullability.
fn columns(s: &Session, sql: &str) -> serde_json::Value {
    let schema = block_on(async { s.sql(sql).await?.schema().await })
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    schema
        .fields()
        .iter()
        .map(|f| {
            serde_json::json!({
                "name": f.name(),
                "type": krishiv_types::DataType::from_arrow(f.data_type())
                    .map(|t| t.simple_string())
                    .unwrap_or_default(),
                "nullable": f.is_nullable(),
            })
        })
        .collect()
}

/// Whether an error is the golden case's: class, SQLSTATE and message parameters.
fn same_error(case: &serde_json::Value, e: &krishiv_common::error::KrishivError) -> bool {
    let params: serde_json::Map<String, serde_json::Value> = e
        .message_parameters()
        .iter()
        .map(|(k, v)| ((*k).to_owned(), serde_json::Value::from(v.as_str())))
        .collect();
    case["error"] == e.error_class().name()
        && case["sql_state"] == e.sql_state().unwrap_or_default()
        && case["parameters"] == serde_json::Value::Object(params)
}

fn error(s: &Session, sql: &str) -> String {
    match block_on(async { s.sql(sql).await?.collect().await }) {
        Ok(_) => panic!("{sql} ran"),
        Err(e) => e.error_class().name().to_owned(),
    }
}

fn join(s: &Session, kind: &str, cond: &str) -> Vec<String> {
    rows(
        s,
        &format!(
            "SELECT t.id, q.qid FROM t {kind} ASOF JOIN q MATCH_CONDITION ({cond}) ON t.k = q.k"
        ),
    )
}

#[test]
fn directions_and_exact_matches() {
    let s = session();
    // Backward: the greatest q.ts at most t.ts (no ties here: Spark leaves a tie's pick open).
    assert_eq!(join(&s, "", "t.ts >= q.ts"), ["1|100", "2|102", "3|103"]);
    // Strictly before.
    assert_eq!(join(&s, "", "t.ts > q.ts"), ["2|102", "3|103"]);
    // Forward: the least q.ts at least t.ts, the first of ties.
    assert_eq!(join(&s, "", "t.ts <= q.ts"), ["1|100", "2|103", "4|104"]);
    assert_eq!(join(&s, "", "t.ts < q.ts"), ["1|101", "2|103", "4|104"]);
    // The operands either way round: `q.ts <= t.ts` is `t.ts >= q.ts`.
    assert_eq!(join(&s, "", "q.ts <= t.ts"), join(&s, "", "t.ts >= q.ts"));
}

#[test]
fn left_joins_keep_unmatched_and_null_rows() {
    let s = session();
    assert_eq!(
        join(&s, "LEFT", "t.ts >= q.ts"),
        [
            "1|100", "2|102", "3|103", "4|NULL", "5|NULL", "6|NULL", "7|NULL"
        ]
    );
    assert_eq!(
        join(&s, "LEFT OUTER", "t.ts < q.ts"),
        [
            "1|101", "2|103", "3|NULL", "4|104", "5|NULL", "6|NULL", "7|NULL"
        ]
    );
}

#[test]
fn residual_filters_before_the_nearest_row() {
    let s = session();
    // q 102 and 103 fail the residual: t 2 and t 3 take 101.
    let sql = "SELECT t.id, q.qid FROM t ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts) \
               ON t.k = q.k AND q.qid NOT IN (102, 103)";
    assert_eq!(rows(&s, sql), ["1|100", "2|101", "3|101"]);
    let sql = "SELECT t.id, q.qid FROM t LEFT ASOF JOIN q MATCH_CONDITION (t.ts <= q.ts) \
               ON t.k = q.k AND q.qid > t.id + 100";
    assert_eq!(
        rows(&s, sql),
        [
            "1|102", "2|103", "3|NULL", "4|NULL", "5|NULL", "6|NULL", "7|NULL"
        ]
    );
}

/// A residual that raises on the right row that ends Spark's forward scan (the first passing pair
/// whose distance does not improve: `r.t = 3`, right after the match `r.t = 2`) raises in both
/// engines, forward and backward: a Spark 4.3.0 run (`local[1]`, 2026-12-03) gives
/// `DIVIDE_BY_ZERO` for both queries.
#[test]
fn a_residual_raising_on_sparks_stopping_row_raises() {
    let s = session();
    for cmp in ["<=", ">="] {
        let sql = format!(
            "SELECT l.id, r.v FROM VALUES (1, 1), (2, 2), (5, 5) AS l(id, t) \
             ASOF JOIN VALUES (2, 1), (3, 0), (4, 5) AS r(t, v) \
             MATCH_CONDITION (l.t {cmp} r.t) ON 10 / (r.v * l.id) > 0"
        );
        assert_eq!(error(&s, &sql), "DIVIDE_BY_ZERO", "{sql}");
    }
}

/// Forward, a residual that raises only on a right row past the one that ends Spark's scan:
/// Spark 4.3.0 (`local[1]`, 2026-12-03 and 2026-12-05) never evaluates it there and returns `1|2`
/// (`l.id`, the match's `r.t`) for all three; the merge evaluates no pair past that row either.
#[test]
fn a_residual_raising_past_sparks_stopping_row_does_not_raise() {
    let s = session();
    for (cmp, right) in [
        ("<=", "(2, 1), (3, 1), (4, 0)"),
        ("<=", "(2, 1), (3, 1), (4, 1), (5, 0)"),
        ("<", "(2, 1), (3, 1), (4, 0)"),
    ] {
        let sql = format!(
            "SELECT l.id, r.t FROM VALUES (1, 1) AS l(id, t) \
             ASOF JOIN VALUES {right} AS r(t, v) \
             MATCH_CONDITION (l.t {cmp} r.t) ON 10 / (r.v * l.id) > 0"
        );
        assert_eq!(rows(&s, &sql), ["1|2"], "{sql}");
    }
}

/// The match is the last pair of a batch of residual pairs (1,024: right rows 2 to 1025), so
/// Spark's stopping row (1026) is in the next batch: a `v = 0` there raises, one row later it
/// does not. Spark 4.3.0 (`local[1]`, 2026-12-05): `DIVIDE_BY_ZERO` for 1026 (`<=` and `<`),
/// `1|1025` for 1027 and 2500.
#[test]
fn sparks_stopping_row_in_the_next_pair_batch() {
    let s = session();
    let sql = |zero: u32, cmp: &str| {
        format!(
            "SELECT l.id, r.t FROM VALUES (1, 1) AS l(id, t) ASOF JOIN \
             (SELECT CAST(id AS INT) AS t, CASE WHEN id = {zero} THEN 0 ELSE 1 END AS v \
             FROM range(2, 3000)) r \
             MATCH_CONDITION (l.t {cmp} r.t) ON r.t + l.id >= 1026 AND 10 / (r.v * l.id) > 0"
        )
    };
    for cmp in ["<=", "<"] {
        assert_eq!(error(&s, &sql(1026, cmp)), "DIVIDE_BY_ZERO", "{cmp}");
    }
    for zero in [1027, 2500] {
        assert_eq!(rows(&s, &sql(zero, "<=")), ["1|1025"], "{zero}");
    }
}

/// Several left rows through the rounds that follow a raising batch: each row stops at its own
/// stopping row, a row done early takes no more pairs, and an error is raised only when a row
/// still open reaches it. `v = 0` at `t = 5` is past every stop in A, A3 and C, so the first
/// batch's error is not Spark's. C and D have an equi key, so the slice of key 1 starts at left
/// row 1, not 0. Spark 4.3.0 (`local[1]`, 2026-12-06): A `1|2, 2|3`; A3 adds `3|2`; B and D
/// `DIVIDE_BY_ZERO`; C `0|1|2, 1|1|2, 1|2|3`.
#[test]
fn rounds_after_a_raising_batch_follow_each_left_row() {
    let s = session();
    let one = |left: &str| {
        format!(
            "SELECT l.id, r.t FROM VALUES {left} AS l(id, t) ASOF JOIN \
             VALUES (2, 1), (3, 1), (4, 1), (5, 0) AS r(t, v) \
             MATCH_CONDITION (l.t <= r.t) ON 10 / (r.v * l.id) > 0"
        )
    };
    assert_eq!(rows(&s, &one("(1, 1), (2, 3)")), ["1|2", "2|3"]);
    assert_eq!(
        rows(&s, &one("(1, 1), (2, 3), (3, 2)")),
        ["1|2", "2|3", "3|2"]
    );
    assert_eq!(error(&s, &one("(1, 1), (2, 4)")), "DIVIDE_BY_ZERO");
    let keyed = |left: &str| {
        format!(
            "SELECT l.g, l.id, r.t FROM VALUES {left} AS l(g, id, t) ASOF JOIN \
             VALUES (0, 2, 1), (1, 2, 1), (1, 3, 1), (1, 4, 1), (1, 5, 0) AS r(g, t, v) \
             MATCH_CONDITION (l.t <= r.t) ON l.g = r.g AND 10 / (r.v * l.id) > 0"
        )
    };
    assert_eq!(
        rows(&s, &keyed("(0, 1, 1), (1, 1, 1), (1, 2, 3)")),
        ["0|1|2", "1|1|2", "1|2|3"]
    );
    assert_eq!(
        error(&s, &keyed("(0, 1, 1), (1, 1, 1), (1, 2, 4)")),
        "DIVIDE_BY_ZERO"
    );
}

/// Two interval types of one family meet at the wider range (`INTERVAL HOUR` against
/// `INTERVAL DAY TO SECOND`): the cast keeps the order, so a forward join runs. Spark 4.3.0 run
/// (2026-12-03): forward 11, backward 10, day-time and year-month alike.
#[test]
fn interval_widenings_keep_the_order() {
    let s = session();
    let dt = "SELECT l.id, r.id FROM VALUES (1, INTERVAL '5' HOUR) AS l(id, i) ASOF JOIN VALUES \
              (10, INTERVAL '0 04:00:00' DAY TO SECOND), (11, INTERVAL '0 06:30:00' DAY TO SECOND), \
              (12, INTERVAL '0 09:00:00' DAY TO SECOND) AS r(id, i)";
    let ym = "SELECT l.id, r.id FROM VALUES (1, INTERVAL '5' MONTH) AS l(id, i) ASOF JOIN VALUES \
              (10, INTERVAL '0-4' YEAR TO MONTH), (11, INTERVAL '0-7' YEAR TO MONTH), \
              (12, INTERVAL '1-0' YEAR TO MONTH) AS r(id, i)";
    for head in [dt, ym] {
        for (op, want) in [("<=", "1|11"), (">=", "1|10")] {
            let sql = format!("{head} MATCH_CONDITION (l.i {op} r.i)");
            assert_eq!(rows(&s, &sql), [want], "{sql}");
        }
    }
}

#[test]
fn no_key_and_using() {
    let s = session();
    // Every right row is a candidate.
    let sql =
        "SELECT t.id, q.qid FROM t ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts) WHERE t.id <= 4";
    assert_eq!(rows(&s, sql), ["1|100", "2|104", "3|103", "4|100"]);
    // `USING (k)`: one `k` column, then the rest.
    let sql = "SELECT * FROM t ASOF JOIN q USING (k) MATCH_CONDITION (t.ts >= q.ts)";
    assert_eq!(error(&s, sql), "PARSE_SYNTAX_ERROR");
    let sql = "SELECT * FROM t ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts) USING (k)";
    assert_eq!(
        rows(&s, sql),
        ["a|1|10|100|10", "a|2|20|102|19", "a|3|30|103|25"]
    );
}

#[test]
fn a_spilled_group_gives_the_same_rows() {
    let s = session();
    let sql = "SELECT count(*), sum(q.id) FROM range(0, 20000, 1, 4) t \
               ASOF JOIN (SELECT id, id * 2 AS v FROM range(0, 20000, 1, 4)) q \
               MATCH_CONDITION (t.id * 2 >= q.v + 1) ON t.id % 3 = q.id % 3";
    // Each `t.id` from 3 takes the greatest `q.id < t.id` of its residue class: `t.id - 3`.
    let expected = ["19997|199930006"];
    assert_eq!(rows(&s, sql), expected);
    block_on(async {
        s.sql("SET krishiv.exec.join.smj.bufferBytes=1024")
            .await?
            .collect()
            .await
    })
    .unwrap();
    let df = block_on(s.sql(sql)).unwrap();
    let (batches, profile) = block_on(df.collect_with_profile()).unwrap();
    let text = profile.to_text(krishiv_session::TextOptions::default());
    let spilled = text
        .lines()
        .filter_map(|l| l.split("groups_spilled=").nth(1))
        .filter_map(|v| {
            v.split(|c: char| !c.is_ascii_digit())
                .next()?
                .parse::<u64>()
                .ok()
        })
        .sum::<u64>();
    assert!(spilled > 0, "a group spilled:\n{text}");
    let got: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(move |r| {
                (0..b.num_columns())
                    .map(|c| cell(b.column(c).as_ref(), r))
                    .collect::<Vec<_>>()
                    .join("|")
            })
        })
        .collect();
    assert_eq!(got, expected);
}

#[test]
fn the_flag_gates_the_syntax() {
    let s = Session::new().unwrap();
    let sql = "SELECT * FROM range(3) t ASOF JOIN range(3) q MATCH_CONDITION (t.id >= q.id)";
    assert_eq!(error(&s, sql), "UNSUPPORTED_FEATURE.ASOF_JOIN");
}

/// Spark 4.3.0 (real run): a forward match evaluates its distance `R - L` on the matched row and
/// on the next passing row, so an ANSI overflow there raises; a later row's does not, and
/// backward evaluates none.
#[test]
fn the_forward_distance_raises_where_spark_raises() {
    let s = session();
    let sql = |left: &str, rights: &str, op: &str| {
        format!(
            "SELECT * FROM VALUES ({left}) AS t(i) ASOF JOIN VALUES {rights} AS r(i) \
             MATCH_CONDITION (t.i {op} r.i)"
        )
    };
    assert_eq!(
        error(&s, &sql("-2", "(2147483647)", "<=")),
        "ARITHMETIC_OVERFLOW"
    );
    // The next passing row after the match (0) overflows.
    assert_eq!(
        error(&s, &sql("-2", "(0), (2147483647)", "<=")),
        "ARITHMETIC_OVERFLOW"
    );
    // The next passing row is 1; 2147483647 is never evaluated.
    assert_eq!(
        rows(&s, &sql("-2", "(0), (1), (2147483647)", "<=")),
        ["-2|0"]
    );
    assert_eq!(
        rows(&s, &sql("2147483647", "(-2)", ">=")),
        ["2147483647|-2"]
    );
}

/// Without ANSI an integral distance wraps, and Spark's forward scan compares the distances of the
/// match and the next passing row (left `-1`, right `0` and `9223372036854775807`: the second
/// distance wraps to the smallest `BIGINT`), so the forward join refuses there; backward Spark
/// evaluates no distance, and a timestamp distance raises with ANSI off too, so those run.
#[test]
fn a_forward_distance_that_can_wrap_without_ansi_is_refused() {
    let s = session();
    block_on(async {
        s.sql("SET spark.sql.ansi.enabled=false")
            .await?
            .collect()
            .await
    })
    .unwrap();
    let sql = |left: &str, rights: &str, op: &str| {
        format!(
            "SELECT * FROM VALUES ({left}) AS t(i) ASOF JOIN VALUES {rights} AS r(i) \
             MATCH_CONDITION (t.i {op} r.i)"
        )
    };
    assert_eq!(
        error(&s, &sql("-1L", "(0L), (9223372036854775807L)", "<=")),
        "KRISHIV_UNSUPPORTED_FEATURE"
    );
    assert_eq!(rows(&s, &sql("5L", "(1L), (3L), (9L)", ">=")), ["5|3"]);
    let ts = |sec: u32| format!("TIMESTAMP'2024-01-01 00:00:0{sec}'");
    let got = rows(
        &s,
        &format!(
            "SELECT count(*) FROM VALUES ({}) AS t(i) ASOF JOIN VALUES ({}), ({}) AS r(i) \
             MATCH_CONDITION (t.i <= r.i)",
            ts(2),
            ts(4),
            ts(9)
        ),
    );
    assert_eq!(got, ["1"]);
}

/// The optimizer moves an as-of join's one-sided conjuncts into its inputs (right-only `ON`
/// conjuncts, left-only ones for an inner join, left-only filters above): the rows are those of
/// the same filters written below by hand.
#[test]
fn one_sided_conditions_filter_the_inputs_with_the_same_rows() {
    let s = session();
    for kind in ["", "LEFT"] {
        let pushed = format!(
            "SELECT t.id, q.qid FROM t {kind} ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts) \
             ON t.k = q.k AND q.qid <> 102"
        );
        let by_hand = format!(
            "SELECT t.id, q.qid FROM t {kind} ASOF JOIN (SELECT * FROM q WHERE qid <> 102) q \
             MATCH_CONDITION (t.ts >= q.ts) ON t.k = q.k"
        );
        assert_eq!(rows(&s, &pushed), rows(&s, &by_hand), "{kind}");
        let above = format!(
            "SELECT t.id, q.qid FROM t {kind} ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts) \
             ON t.k = q.k WHERE t.id <> 2"
        );
        let by_hand = format!(
            "SELECT t.id, q.qid FROM (SELECT * FROM t WHERE id <> 2) t {kind} ASOF JOIN q \
             MATCH_CONDITION (t.ts >= q.ts) ON t.k = q.k"
        );
        assert_eq!(rows(&s, &above), rows(&s, &by_hand), "{kind}");
    }
    // A left-only `ON` conjunct: an inner join drops the rows it rejects, a left join keeps them
    // unmatched.
    let on_left = |kind: &str| {
        format!(
            "SELECT t.id, q.qid FROM t {kind} ASOF JOIN q MATCH_CONDITION (t.ts >= q.ts) \
             ON t.k = q.k AND t.id <> 2"
        )
    };
    assert_eq!(
        rows(&s, &on_left("")),
        rows(
            &s,
            "SELECT t.id, q.qid FROM (SELECT * FROM t WHERE id <> 2) t ASOF JOIN q \
             MATCH_CONDITION (t.ts >= q.ts) ON t.k = q.k"
        )
    );
    assert_eq!(
        rows(&s, &on_left("LEFT")),
        [
            "1|100", "2|NULL", "3|103", "4|NULL", "5|NULL", "6|NULL", "7|NULL"
        ]
    );
}

/// The class and message parameters of the failure of `sql`.
fn failure(s: &Session, sql: &str) -> (String, Vec<(String, String)>) {
    match block_on(async { s.sql(sql).await?.collect().await }) {
        Ok(_) => panic!("{sql} ran"),
        Err(e) => (
            e.error_class().name().to_owned(),
            e.message_parameters()
                .iter()
                .map(|(k, v)| ((*k).to_owned(), v.clone()))
                .collect(),
        ),
    }
}

/// The analysis errors of a match condition, with Spark's parameters: the cases and answers of
/// Spark 4.3.0's `sql-tests/results/join-asof-errors.sql.out` (the 4.3.0 golden profile), over
/// its `trades` and `quotes` views.
#[test]
fn match_condition_errors_are_sparks() {
    let s = session();
    for sql in [
        "CREATE OR REPLACE TEMP VIEW trades(trade_time, symbol, quantity) AS VALUES \
         (TIMESTAMP '2026-06-29 10:00:05', 'AAPL', 100), \
         (TIMESTAMP '2026-06-29 10:00:11', 'AAPL', 200), \
         (TIMESTAMP '2026-06-29 10:00:12', 'MSFT', 50), \
         (TIMESTAMP '2026-06-29 09:59:59', 'GOOG', 30)",
        "CREATE OR REPLACE TEMP VIEW quotes(quote_time, symbol, bid_price) AS VALUES \
         (TIMESTAMP '2026-06-29 10:00:00', 'AAPL', 180.10), \
         (TIMESTAMP '2026-06-29 10:00:07', 'AAPL', 180.15), \
         (TIMESTAMP '2026-06-29 10:00:10', 'AAPL', 180.20), \
         (TIMESTAMP '2026-06-29 10:00:08', 'MSFT', 420.50)",
    ] {
        block_on(async { s.sql(sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let p = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    let cases = [
        (
            "SELECT * FROM trades t ASOF JOIN quotes q \
             MATCH_CONDITION (t.trade_time >= t.trade_time - INTERVAL 1 HOUR) \
             ON t.symbol = q.symbol",
            "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE",
            p(&[
                ("refs1", "\"trade_time\""),
                ("refs2", "\"trade_time - INTERVAL '01' HOUR\""),
            ]),
        ),
        (
            "SELECT * FROM trades t ASOF JOIN quotes q \
             MATCH_CONDITION (t.trade_time >= max(q.quote_time)) ON t.symbol = q.symbol",
            "ASOF_JOIN_MATCH_CONDITION_INVALID_EXPRESSION",
            p(&[("expr", "\"max(quote_time)\"")]),
        ),
        (
            "SELECT * FROM VALUES (MAP('a', 1)) AS t(m) ASOF JOIN VALUES (MAP('a', 1)) AS r(m) \
             MATCH_CONDITION (t.m >= r.m)",
            "ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE",
            p(&[
                ("type1", "\"MAP<STRING, INT>\""),
                ("type2", "\"MAP<STRING, INT>\""),
            ]),
        ),
    ];
    for (sql, class, params) in cases {
        assert_eq!(failure(&s, sql), (class.to_owned(), params), "{sql}");
    }
    // An operand reading both inputs, named as Spark's check sees it: before the time zone of a
    // datetime node the arithmetic rewrite made, so an operator over one is still `(l op r)`
    // (Spark 4.3.0 runs; one-level `trade_time - INTERVAL '01' HOUR` is in the table above).
    let both = [
        (
            "t.trade_time + (q.quote_time - t.trade_time)",
            "(trade_time + (quote_time - trade_time))",
        ),
        (
            "(t.trade_time + INTERVAL '1' HOUR) + (q.quote_time - t.trade_time)",
            "(trade_time + INTERVAL '01' HOUR + (quote_time - trade_time))",
        ),
        (
            "(t.trade_time + INTERVAL '1' MONTH) + (q.quote_time - t.trade_time)",
            "(trade_time + INTERVAL '1' MONTH + (quote_time - trade_time))",
        ),
        (
            "(t.trade_time - INTERVAL '1' HOUR) + (q.quote_time - t.trade_time)",
            "(trade_time - INTERVAL '01' HOUR + (quote_time - trade_time))",
        ),
        (
            "t.trade_time - (q.quote_time - t.trade_time)",
            "(trade_time - (quote_time - trade_time))",
        ),
        (
            "t.trade_time + (q.quote_time - t.trade_time) + INTERVAL '1' HOUR",
            "((trade_time + (quote_time - trade_time)) + INTERVAL '01' HOUR)",
        ),
        // Explicit casts have their zone, so the date arithmetic is rewritten.
        (
            "CAST(t.trade_time AS DATE) + (CAST(q.quote_time AS DATE) - CAST(t.trade_time AS DATE))",
            "date_add(CAST(trade_time AS DATE), extractansiintervaldays((CAST(quote_time AS DATE) - CAST(trade_time AS DATE))))",
        ),
    ];
    for (operand, named) in both {
        let sql = format!(
            "SELECT * FROM trades t ASOF JOIN quotes q \
             MATCH_CONDITION ({operand} >= q.quote_time) ON t.symbol = q.symbol"
        );
        let (class, params) = failure(&s, &sql);
        assert_eq!(class, "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE", "{sql}");
        assert_eq!(
            params,
            vec![
                ("refs1".to_owned(), format!("\"{named}\"")),
                ("refs2".to_owned(), "\"quote_time\"".to_owned()),
            ],
            "{sql}"
        );
    }
    // Spark's check waits for the `ON` condition to resolve (`condition.forall(_.resolved)`), so a
    // condition that needs a later pass (a zoned datetime node or implicit cast) lets the operand's
    // next level be rewritten first (Spark 4.3.0 runs, `rev-f2-asof-ref`, `opus1-f5`).
    for sql in [
        "CREATE OR REPLACE TEMP VIEW trades_on AS SELECT * FROM VALUES \
         (1, TIMESTAMP'2024-01-01 10:00:00', '2024-01-01 10:00:00') AS t(k, trade_time, s)",
        "CREATE OR REPLACE TEMP VIEW quotes_on AS SELECT * FROM VALUES \
         (1, TIMESTAMP'2024-01-01 09:00:00', '2024-01-01 09:00:00') AS q(k, quote_time, s)",
    ] {
        block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    }
    let one = "t.trade_time + (q.quote_time - t.trade_time)";
    let two = "t.trade_time + (q.quote_time - t.trade_time) + INTERVAL '1' HOUR";
    let date = "CAST(t.trade_time AS DATE) - INTERVAL '1' MONTH + (q.quote_time - t.trade_time)";
    let delayed = [
        // Pass 1.
        (one, "USING (k)", "(trade_time + (quote_time - trade_time))"),
        (one, "", "(trade_time + (quote_time - trade_time))"),
        (
            one,
            "ON t.k = q.k AND CAST(t.s AS TIMESTAMP) > q.quote_time",
            "(trade_time + (quote_time - trade_time))",
        ),
        (
            two,
            "ON t.k = q.k",
            "((trade_time + (quote_time - trade_time)) + INTERVAL '01' HOUR)",
        ),
        (
            date,
            "ON t.k = q.k",
            "(CAST(trade_time AS DATE) - INTERVAL '1' MONTH + (quote_time - trade_time))",
        ),
        // Pass 2.
        (
            one,
            "ON t.k = q.k AND t.trade_time + INTERVAL '1' HOUR > q.quote_time",
            "trade_time + (quote_time - trade_time)",
        ),
        (
            one,
            "ON t.trade_time = q.s",
            "trade_time + (quote_time - trade_time)",
        ),
        (
            one,
            "ON t.k = q.k AND t.trade_time - q.quote_time > INTERVAL '1' HOUR",
            "trade_time + (quote_time - trade_time)",
        ),
        (
            two,
            "ON t.k = q.k AND t.trade_time + INTERVAL '1' HOUR > q.quote_time",
            "(trade_time + (quote_time - trade_time) + INTERVAL '01' HOUR)",
        ),
        (
            two,
            "ON t.trade_time = q.s",
            "(trade_time + (quote_time - trade_time) + INTERVAL '01' HOUR)",
        ),
        (
            date,
            "ON t.trade_time = q.s",
            "CAST(trade_time AS DATE) - INTERVAL '1' MONTH + (quote_time - trade_time)",
        ),
        // Pass 3.
        (
            two,
            "ON t.k = q.k AND (t.trade_time + INTERVAL '1' HOUR) + INTERVAL '1' HOUR > q.quote_time",
            "trade_time + (quote_time - trade_time) + INTERVAL '01' HOUR",
        ),
    ];
    for (operand, on, named) in delayed {
        let sql = format!(
            "SELECT * FROM trades_on t ASOF JOIN quotes_on q \
             MATCH_CONDITION ({operand} >= q.quote_time) {on}"
        );
        let (class, params) = failure(&s, &sql);
        assert_eq!(class, "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE", "{sql}");
        assert_eq!(
            params,
            vec![
                ("refs1".to_owned(), format!("\"{named}\"")),
                ("refs2".to_owned(), "\"quote_time\"".to_owned()),
            ],
            "{sql}"
        );
    }
    // `date - <year-month interval>` is Spark's `DateAddYMInterval`, which has no zone: it
    // resolves at once, so an operator over it is rewritten too (no outer parentheses); the
    // timestamp form is zoned and stays `(l op r)` (Spark 4.3.0 runs, review of dad55024c F3).
    for sql in [
        "CREATE OR REPLACE TEMP VIEW trades_ym AS SELECT * FROM VALUES \
         ('A', TIMESTAMP'2024-01-01 10:00:00', INTERVAL '1' MONTH) AS t(symbol, trade_time, ym)",
        "CREATE OR REPLACE TEMP VIEW quotes_ym AS SELECT * FROM VALUES \
         ('A', TIMESTAMP'2024-01-01 09:00:00', INTERVAL '2' MONTH) AS q(symbol, quote_time, ym)",
    ] {
        block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    }
    let year_month = [
        (
            "(CAST(t.trade_time AS DATE) - INTERVAL '1' MONTH) + q.ym >= CAST(q.quote_time AS DATE)",
            "CAST(trade_time AS DATE) - INTERVAL '1' MONTH + ym",
            "CAST(quote_time AS DATE)",
        ),
        (
            "(t.trade_time - INTERVAL '1' MONTH) + q.ym >= q.quote_time",
            "(trade_time - INTERVAL '1' MONTH + ym)",
            "quote_time",
        ),
        (
            "(CAST(t.trade_time AS DATE) + INTERVAL '1' MONTH) + q.ym >= CAST(q.quote_time AS DATE)",
            "CAST(trade_time AS DATE) + INTERVAL '1' MONTH + ym",
            "CAST(quote_time AS DATE)",
        ),
    ];
    for (condition, refs1, refs2) in year_month {
        let sql = format!(
            "SELECT * FROM trades_ym t ASOF JOIN quotes_ym q \
             MATCH_CONDITION ({condition}) ON t.symbol = q.symbol"
        );
        let (class, params) = failure(&s, &sql);
        assert_eq!(class, "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE", "{sql}");
        assert_eq!(
            params,
            vec![
                ("refs1".to_owned(), format!("\"{refs1}\"")),
                ("refs2".to_owned(), format!("\"{refs2}\"")),
            ],
            "{sql}"
        );
    }
    on_condition_passes_and_errors(&s);
}

/// Any implicit cast that needs a time zone delays the `ON` condition one pass, whatever node adds
/// it (`IN`, `BETWEEN`, `coalesce`, `CASE`, a function's argument), and an `ON` condition that does
/// not resolve is reported before any as-of check (Spark 4.3.0 runs, `rev-f1-spark/delta8c9`
/// p11-p22, `opus1-r3` r3 and r4; review of 8c9ab3fba findings 3 and 4).
fn on_condition_passes_and_errors(s: &Session) {
    for sql in [
        "CREATE OR REPLACE TEMP VIEW trades_d AS SELECT * FROM VALUES (1, \
         TIMESTAMP'2024-01-01 10:00:00', '2024-01-01 10:00:00', DATE'2024-01-01', \
         TIMESTAMP_NTZ'2024-01-01 10:00:00') AS t(k, trade_time, s, d, n)",
        "CREATE OR REPLACE TEMP VIEW quotes_d AS SELECT * FROM VALUES (1, \
         TIMESTAMP'2024-01-01 09:00:00', '2024-01-01 09:00:00', DATE'2024-01-01', \
         TIMESTAMP_NTZ'2024-01-01 09:00:00') AS q(k, quote_time, s, d, n)",
    ] {
        block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    }
    let rewritten = "trade_time + (quote_time - trade_time)";
    let written = "(trade_time + (quote_time - trade_time))";
    for (on, named) in [
        ("t.k = q.k AND hour(q.s) > 3", rewritten),
        ("t.k = q.k AND t.trade_time IN (q.s)", rewritten),
        (
            "t.k = q.k AND coalesce(t.trade_time, q.s) > q.quote_time",
            rewritten,
        ),
        (
            "t.k = q.k AND coalesce(t.trade_time, q.s) IS NOT NULL",
            rewritten,
        ),
        ("t.k = q.k AND t.trade_time BETWEEN q.s AND q.s", rewritten),
        (
            "t.k = q.k AND datediff(t.trade_time, q.quote_time) = 0",
            rewritten,
        ),
        ("t.k = q.k AND date_add(t.trade_time, 1) > q.d", rewritten),
        ("t.k = q.k AND hour(t.s) = 1", rewritten),
        ("t.k = q.k AND date_format(t.d, 'yyyy') = q.s", rewritten),
        (
            "t.k = q.k AND CASE WHEN t.k = 1 THEN t.trade_time ELSE q.d END IS NOT NULL",
            rewritten,
        ),
        // An NTZ argument Spark casts to TIMESTAMP (`MonthsBetween`, `UTCTimestamp`,
        // `TimestampDiff`) and Krishiv's kernel reads as written (Spark 4.3.0 runs).
        (
            "t.k = q.k AND months_between(t.n, q.quote_time) > 0",
            rewritten,
        ),
        (
            "t.k = q.k AND from_utc_timestamp(t.n, 'UTC') > q.quote_time",
            rewritten,
        ),
        (
            "t.k = q.k AND to_utc_timestamp(q.n, 'UTC') > t.trade_time",
            rewritten,
        ),
        (
            "t.k = q.k AND timestampdiff(HOUR, t.n, q.quote_time) > 0",
            rewritten,
        ),
        ("t.k = q.k AND timestampdiff(HOUR, t.n, q.n) > 0", rewritten),
        (
            "t.k = q.k AND convert_timezone('UTC', 'UTC', t.trade_time) > q.n",
            rewritten,
        ),
        // Controls: no implicit zoned cast, so the check runs in pass 1.
        ("t.k = q.k AND hour(q.quote_time) > 3", written),
        (
            "t.k = q.k AND months_between(t.trade_time, q.quote_time) > 0",
            written,
        ),
        // `timestampadd` takes any timestamp: the NTZ stays one in Spark too.
        ("t.k = q.k AND timestampadd(HOUR, 1, t.n) > q.n", written),
        ("t.k = q.k AND convert_timezone('UTC', t.n) > q.n", written),
        // Two-argument `convert_timezone` casts a TIMESTAMP source to TIMESTAMP_NTZ, a zoned cast
        // `wall_clock_input` reads as written (`rev-f2-asof-ref4/n.sql`).
        (
            "t.k = q.k AND convert_timezone('UTC', t.trade_time) > q.n",
            rewritten,
        ),
        // `to_char` of a DATE or TIMESTAMP_NTZ is shown as `date_format` and delays the pass; of a
        // TIMESTAMP it does not (Spark 4.3.0 run, review of 0069c89e6 nit 2).
        ("t.k = q.k AND to_char(t.d, 'yyyy') = q.s", rewritten),
        ("t.k = q.k AND to_char(t.n, 'yyyy') = q.s", rewritten),
        ("t.k = q.k AND to_char(t.trade_time, 'yyyy') = q.s", written),
        // A condition that resolves and is not a boolean fails a later check, after the as-of one.
        ("t.k + q.k", written),
    ] {
        let sql = format!(
            "SELECT * FROM trades_d t ASOF JOIN quotes_d q \
             MATCH_CONDITION (t.trade_time + (q.quote_time - t.trade_time) >= q.quote_time) ON {on}"
        );
        let (class, params) = failure(s, &sql);
        assert_eq!(class, "ASOF_JOIN_MATCH_CONDITION_TABLE_REFERENCE", "{sql}");
        assert_eq!(
            params,
            vec![
                ("refs1".to_owned(), format!("\"{named}\"")),
                ("refs2".to_owned(), "\"quote_time\"".to_owned()),
            ],
            "{sql}"
        );
    }
    // An `ON` condition that does not resolve is the error, before the as-of checks.
    for (condition, on, class, sql_expr) in [
        (
            "t.trade_time >= q.s",
            "t.k = q.nope",
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            None,
        ),
        (
            "t.trade_time + (q.quote_time - t.trade_time) >= q.quote_time",
            "t.k = q.k AND t.k + t.trade_time > 1",
            "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
            Some("(k + trade_time)"),
        ),
        (
            "t.trade_time >= q.quote_time",
            "t.k = array(q.k)",
            "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
            Some("(k = array(k))"),
        ),
        (
            "t.trade_time >= q.quote_time",
            "t.k = q.k AND t.d - q.d > 0",
            "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
            Some("((d - d) > 0)"),
        ),
        // The match condition alone would be `ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE`.
        (
            "t.trade_time >= q.s",
            "t.k = q.k AND t.k + t.trade_time > 1",
            "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
            Some("(k + trade_time)"),
        ),
        (
            "t.k >= q.d",
            "t.k = q.nope",
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            None,
        ),
        // The `ON` error comes before an operand's type or window error; a generator and an
        // unknown function are raised by their rules first (`rev-f2-asof-ref3/e.sql`).
        (
            "t.k + t.trade_time >= q.k",
            "t.k = q.nope",
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            None,
        ),
        (
            "row_number() OVER (ORDER BY t.k) >= q.k",
            "t.k = q.nope",
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            None,
        ),
        (
            "explode(array(t.k)) >= q.k",
            "t.k = q.nope",
            "UNSUPPORTED_GENERATOR.OUTSIDE_SELECT",
            None,
        ),
        (
            "nofunc(t.k) >= q.k",
            "t.k = q.nope",
            "UNRESOLVED_ROUTINE",
            None,
        ),
        // A window or a scalar subquery of two columns in `ON` fails after the as-of checks; a
        // generator there is raised by its rule first.
        (
            "t.trade_time >= q.s",
            "t.k = q.k AND t.k = (SELECT k, k FROM quotes_d)",
            "ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE",
            None,
        ),
        (
            "t.trade_time >= q.s",
            "t.k = q.k AND row_number() OVER (ORDER BY t.k) = 1",
            "ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE",
            None,
        ),
        (
            "t.trade_time >= q.s",
            "t.k = q.k AND explode(array(t.k)) = 1",
            "UNSUPPORTED_GENERATOR.OUTSIDE_SELECT",
            None,
        ),
    ] {
        let sql = format!(
            "SELECT * FROM trades_d t ASOF JOIN quotes_d q MATCH_CONDITION ({condition}) ON {on}"
        );
        let (got, params) = failure(s, &sql);
        assert_eq!(got, class, "{sql}");
        if let Some(e) = sql_expr {
            let shown = params
                .iter()
                .find(|(k, _)| k == "sqlExpr")
                .map(|(_, v)| v.as_str());
            assert_eq!(shown, Some(format!("\"{e}\"").as_str()), "{sql}");
        }
    }
}

/// A floating-point distance ranks unlike the values at the infinities: Spark's forward scan over
/// left `-Infinity` and right `-Infinity`, `0`, `5` sees the distances NaN then +Infinity, and
/// +Infinity is smaller than NaN in Spark's order, so Spark returns `-Infinity|0.0` where the merge
/// takes the first right value at or above the left one. The SQL forward join on `DOUBLE` values
/// is refused, ANSI or not; backward Spark evaluates no distance, so that runs.
#[test]
fn a_forward_as_of_join_on_floating_point_values_is_refused() {
    let s = session();
    let sql = |left: &str, rights: &str, op: &str| {
        format!(
            "SELECT * FROM VALUES ({left}) AS t(v) ASOF JOIN VALUES {rights} AS r(v) \
             MATCH_CONDITION (t.v {op} r.v)"
        )
    };
    for ansi in ["true", "false"] {
        block_on(async {
            s.sql(&format!("SET spark.sql.ansi.enabled={ansi}"))
                .await?
                .collect()
                .await
        })
        .unwrap();
        assert_eq!(
            error(
                &s,
                &sql(
                    "CAST('-Infinity' AS DOUBLE)",
                    "(CAST('-Infinity' AS DOUBLE)), (0D), (5D)",
                    "<="
                )
            ),
            "KRISHIV_UNSUPPORTED_FEATURE"
        );
        let backward = sql("5D", "(1D), (3D), (9D)", ">=").replacen(
            "SELECT *",
            "SELECT CAST(t.v AS STRING), CAST(r.v AS STRING)",
            1,
        );
        assert_eq!(rows(&s, &backward), ["5.0|3.0"]);
    }
}

/// Spark's forward scan ranks tuple, array and struct values by a composite distance, not by the
/// values' order (Spark 4.3.0: `(NULL, 0) <= ((1, 9), (2, 1))` takes `(2, 1)`, the array and the
/// struct column alike, and a leaf distance that overflows raises): until Krishiv builds that
/// distance a forward join on them is refused. Backward evaluates no distance, and runs (Spark
/// 4.3.0: `(0, 2147483647) >= ((0, -2147483647), (-1, 0))` takes `(0, -2147483647)`).
#[test]
fn a_forward_as_of_join_on_composite_values_is_refused() {
    let s = session();
    for sql in [
        "SELECT * FROM (SELECT CAST(NULL AS INT) a, 0 b) t ASOF JOIN \
         (SELECT * FROM VALUES (1, 9), (2, 1) r(a, b)) q MATCH_CONDITION ((t.a, t.b) <= (q.a, q.b))",
        "SELECT * FROM (SELECT array(CAST(NULL AS INT), 0) v) t ASOF JOIN \
         (SELECT * FROM VALUES (array(1, 9)), (array(2, 1)) r(w)) q MATCH_CONDITION (t.v <= q.w)",
        "SELECT * FROM (SELECT named_struct('x', CAST(NULL AS INT), 'y', 0) v) t ASOF JOIN \
         (SELECT * FROM VALUES (named_struct('x', 1, 'y', 9)), (named_struct('x', 2, 'y', 1)) r(w)) q \
         MATCH_CONDITION (t.v <= q.w)",
        "SELECT * FROM (SELECT 0 a, -2147483647 b) t ASOF JOIN \
         (SELECT * FROM VALUES (0, 2147483647), (1, 0) r(a, b)) q MATCH_CONDITION ((t.a, t.b) < (q.a, q.b))",
    ] {
        assert_eq!(error(&s, sql), "KRISHIV_UNSUPPORTED_FEATURE", "{sql}");
    }
    let backward = "SELECT t.a, t.b, q.a, q.b FROM (SELECT 0 a, 2147483647 b) t ASOF JOIN \
         (SELECT * FROM VALUES (0, -2147483647), (-1, 0) r(a, b)) q \
         MATCH_CONDITION ((t.a, t.b) >= (q.a, q.b))";
    assert_eq!(rows(&s, backward), ["0|2147483647|0|-2147483647"]);
}

/// A key an earlier `USING` join merged away stays reachable by qualified name, and it is the left
/// input's column (Spark's `AddMetadataColumns` puts it in the left side's output before the match
/// operands are checked): `b.k` is a left value, not a reference to both sides.
#[test]
fn a_hidden_using_key_is_a_left_as_of_value() {
    let s = session();
    let got = rows(
        &s,
        "SELECT k, v FROM VALUES (1), (5) AS a(k) JOIN VALUES (1), (5) AS b(k) USING (k) \
         ASOF JOIN VALUES (0), (3), (9) AS c(v) MATCH_CONDITION (b.k >= c.v) ORDER BY k",
    );
    assert_eq!(got, ["1|0", "5|3"]);
}

/// A file table's `_metadata` is reachable from an as-of operand: Spark's `AddMetadataColumns` adds
/// it to the side's output for the match condition too, so the join input is widened with it.
#[test]
fn an_as_of_operand_may_read_the_metadata_column() {
    let s = session();
    for q in [
        "CREATE TABLE pm(x INT) USING PARQUET",
        "INSERT INTO pm VALUES (1)",
    ] {
        block_on(async { s.sql(q).await?.collect().await }).unwrap();
    }
    let got = rows(
        &s,
        "SELECT x, v FROM pm ASOF JOIN VALUES (0), (3) AS c(v) \
         MATCH_CONDITION (pm._metadata.file_size >= c.v)",
    );
    assert_eq!(got, ["1|3"]);
}

/// Spark subtracts `TIMESTAMP`s as local date-times in the session zone, so across New York's
/// 2026-11-01 fallback the later right row (01:15 EST, 06:15Z) is 45 minutes from the left
/// (00:30 EDT) and the earlier one (01:45 EDT, 05:45Z) 75: Spark 4.3.0's forward scan moves on to
/// the later, and so does the merge's descent; backward evaluates no distance, and a fixed-offset
/// zone or `TIMESTAMP_NTZ` values keep the order.
#[test]
fn a_forward_timestamp_as_of_join_across_daylight_saving_takes_the_nearer_local_time() {
    let s = session();
    let set = |sql: &str| {
        block_on(async { s.sql(sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    };
    let sql = |ty: &str, op: &str| {
        format!(
            "SELECT r.id FROM VALUES (CAST('2026-11-01 04:30:00Z' AS {ty})) AS t(v) ASOF JOIN \
             VALUES (1, CAST('2026-11-01 05:45:00Z' AS {ty})), \
             (2, CAST('2026-11-01 06:15:00Z' AS {ty})) AS r(id, v) MATCH_CONDITION (t.v {op} r.v)"
        )
    };
    set("SET spark.sql.session.timeZone=America/New_York");
    assert_eq!(rows(&s, &sql("TIMESTAMP", "<=")), ["2"]);
    assert_eq!(
        rows(&s, &sql("TIMESTAMP", ">=").replace("04:30", "07:00")),
        ["2"]
    );
    assert_eq!(
        rows(&s, &sql("TIMESTAMP_NTZ", "<=").replace("Z'", "'")),
        ["1"]
    );
    set("SET spark.sql.session.timeZone=UTC");
    assert_eq!(rows(&s, &sql("TIMESTAMP", "<=")), ["1"]);
}

/// Spark builds the distance in every form, so `CheckAnalysis` checks its subtraction even where
/// it is never evaluated (SQL backward); for the operand pairs below, a sample of those the
/// comparison accepts, the subtraction resolves too (a pair whose subtraction fails to resolve
/// needs the Connect form, unit 2). Spark 4.3.0 runs (`opus1-asof-c`): each query below analyzes, and
/// the backward ones find their row (`a.dec >= b.s` none); a forward match finds none in this data.
/// A distance that does not resolve would now fail the query, where it was dropped before.
#[test]
fn the_distance_resolves_for_every_comparable_pair() {
    let s = session();
    for sql in [
        "CREATE TEMPORARY VIEW a AS SELECT * FROM VALUES (1, 5, DATE'2024-01-02', \
         TIMESTAMP'2024-01-01 10:00:00', TIMESTAMP_NTZ'2024-01-01 10:00:00', 1.5D, 2.5BD, '7') \
         AS a(k, i, d, ts, ntz, db, dec, s)",
        "CREATE TEMPORARY VIEW b AS SELECT * FROM VALUES (1, 4, DATE'2024-01-01', \
         TIMESTAMP'2024-01-01 09:00:00', TIMESTAMP_NTZ'2024-01-01 09:00:00', 0.5D, 1.5BD, '3') \
         AS b(k, i, d, ts, ntz, db, dec, s)",
    ] {
        rows(&s, sql);
    }
    for (cond, n) in [
        ("a.d <= b.ts", 0),
        ("a.d <= b.ntz", 0),
        ("a.ts <= b.ntz", 0),
        ("a.ntz <= b.ts", 0),
        ("a.ts <= b.d", 0),
        ("a.d >= b.ts", 1),
        ("a.i >= b.s", 1),
        ("a.s >= b.i", 1),
        ("a.dec >= b.s", 0),
        // An untyped `NULL` meets any type (Spark's `NullType`); nothing compares to it.
        ("a.i >= NULL", 0),
        ("a.i <= NULL", 0),
        ("NULL <= b.i", 0),
        ("a.d <= NULL", 0),
        ("a.ts >= NULL", 0),
        ("a.ts <= NULL", 0),
    ] {
        let sql = format!("SELECT a.k FROM a ASOF JOIN b MATCH_CONDITION ({cond}) ON a.k = b.k");
        let want: &[&str] = if n == 1 { &["1"] } else { &[] };
        assert_eq!(rows(&s, &sql), want, "{cond}");
    }
    // Forward, a STRING against a number compares as neither side sorts, so the scan needs the
    // distance of every pair (design unit 2); until then it is refused rather than picking
    // another row (Spark 4.3.0 runs both: no row here).
    for cond in ["a.i <= b.s", "a.s <= b.i"] {
        let sql = format!("SELECT a.k FROM a ASOF JOIN b MATCH_CONDITION ({cond}) ON a.k = b.k");
        assert_eq!(error(&s, &sql), "KRISHIV_UNSUPPORTED_FEATURE", "{cond}");
    }
    // A left as-of join keeps the row, with no match, scalar or composite (Spark 4.3.0,
    // `rev-f2-asof-ref`, `rev-f2-asof-ref2` k.out).
    for cond in [
        "a.i >= NULL",
        "array(a.i) >= NULL",
        "array(a.i) <= NULL",
        "(a.i, a.k) >= NULL",
    ] {
        let sql = format!(
            "SELECT a.k, b.k FROM a LEFT ASOF JOIN b MATCH_CONDITION ({cond}) ON a.k = b.k"
        );
        assert_eq!(rows(&s, &sql), ["1|NULL"], "{cond}");
    }
    // An interval meets a STRING at STRING, so the as-of rule accepts the pair and the comparison
    // as written refuses it (Spark 4.3.0, `rev-f2-asof-ref` `outc.txt`).
    rows(
        &s,
        "CREATE TEMPORARY VIEW c AS SELECT * FROM VALUES \
         (1, INTERVAL '3' HOUR, INTERVAL '1' MONTH, '7', '0-2') AS c(k, dti, ymi, s, sy)",
    );
    // Nothing compares to an untyped `NULL` (Spark 4.3.0, `rev-f2-asof-ref2` k.out).
    for cond in ["NULL >= NULL", "c.dti >= NULL", "NULL >= e.dti"] {
        let sql =
            format!("SELECT c.k FROM c ASOF JOIN c AS e MATCH_CONDITION ({cond}) ON c.k = e.k");
        assert!(rows(&s, &sql).is_empty(), "{cond}");
    }
    // The comparison is the normalized one: the left input's operand first, the operator flipped
    // with it (Spark 4.3.0, `rev-f1-spark/delta8c9` p1, p2).
    for (cond, shown, types) in [
        ("c.dti <= e.s", "(dti <= s)", ("INTERVAL HOUR", "STRING")),
        ("c.dti >= e.s", "(dti >= s)", ("INTERVAL HOUR", "STRING")),
        ("c.s >= e.dti", "(s >= dti)", ("STRING", "INTERVAL HOUR")),
        ("c.ymi <= e.sy", "(ymi <= sy)", ("INTERVAL MONTH", "STRING")),
        ("c.ymi >= e.sy", "(ymi >= sy)", ("INTERVAL MONTH", "STRING")),
        ("e.s >= c.dti", "(dti <= s)", ("INTERVAL HOUR", "STRING")),
        ("e.s < c.dti", "(dti > s)", ("INTERVAL HOUR", "STRING")),
        // Structs are compared rebuilt from their fields, named as `CreateStruct` names them
        // (Spark 4.3.0, `rev-f2-asof-ref2` k.out, `opus1-r3` r4.out).
        (
            "named_struct('x', c.dti) >= named_struct('x', e.s)",
            "(named_struct(dti, dti) >= named_struct(s, s))",
            (
                "STRUCT<dti: INTERVAL HOUR NOT NULL>",
                "STRUCT<s: STRING NOT NULL>",
            ),
        ),
        (
            "named_struct('x', e.s) <= named_struct('y', c.dti)",
            "(named_struct(dti, dti) >= named_struct(s, s))",
            (
                "STRUCT<dti: INTERVAL HOUR NOT NULL>",
                "STRUCT<s: STRING NOT NULL>",
            ),
        ),
        (
            "(c.dti, c.k) >= (e.s, e.k)",
            "(named_struct(dti, dti, k, k) >= named_struct(s, s, k, k))",
            (
                "STRUCT<dti: INTERVAL HOUR NOT NULL, k: INT NOT NULL>",
                "STRUCT<s: STRING NOT NULL, k: INT NOT NULL>",
            ),
        ),
        // An alias names its field and is not shown; an untyped `NULL` field meets any type
        // in the as-of check and fails the comparison (`rev-f2-asof-ref3/e.sql`).
        (
            "struct(c.dti AS z, c.k) >= struct(e.s, e.k)",
            "(named_struct(z, dti, k, k) >= named_struct(s, s, k, k))",
            (
                "STRUCT<z: INTERVAL HOUR NOT NULL, k: INT NOT NULL>",
                "STRUCT<s: STRING NOT NULL, k: INT NOT NULL>",
            ),
        ),
        (
            "(c.dti, NULL) >= (e.s, e.k)",
            "(named_struct(dti, dti, col2, NULL) >= named_struct(s, s, k, k))",
            (
                "STRUCT<dti: INTERVAL HOUR NOT NULL, col2: VOID>",
                "STRUCT<s: STRING NOT NULL, k: INT NOT NULL>",
            ),
        ),
        (
            "(c.k, NULL) >= (e.k, e.k)",
            "(named_struct(k, k, col2, NULL) >= named_struct(k, k, k, k))",
            (
                "STRUCT<k: INT NOT NULL, col2: VOID>",
                "STRUCT<k: INT NOT NULL, k: INT NOT NULL>",
            ),
        ),
        (
            "(c.dti, c.k + 1) >= (e.s, e.k)",
            "(named_struct(dti, dti, col2, (k + 1)) >= named_struct(s, s, k, k))",
            (
                "STRUCT<dti: INTERVAL HOUR NOT NULL, col2: INT NOT NULL>",
                "STRUCT<s: STRING NOT NULL, k: INT NOT NULL>",
            ),
        ),
        (
            "named_struct('x', c.k, 'y', named_struct('z', c.dti)) >= \
             named_struct('x', e.k, 'y', named_struct('w', e.s))",
            "(named_struct(k, k, col2, named_struct(dti, dti)) >= \
             named_struct(k, k, col2, named_struct(s, s)))",
            (
                "STRUCT<k: INT NOT NULL, col2: STRUCT<dti: INTERVAL HOUR NOT NULL> NOT NULL>",
                "STRUCT<k: INT NOT NULL, col2: STRUCT<s: STRING NOT NULL> NOT NULL>",
            ),
        ),
    ] {
        let sql =
            format!("SELECT c.k FROM c ASOF JOIN c AS e MATCH_CONDITION ({cond}) ON c.k = e.k");
        let (class, params) = failure(&s, &sql);
        assert_eq!(class, "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES", "{cond}");
        let get = |k: &str| params.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
        assert_eq!(get("sqlExpr"), Some(format!("\"{shown}\"")), "{cond}");
        assert_eq!(get("left"), Some(format!("\"{}\"", types.0)), "{cond}");
        assert_eq!(get("right"), Some(format!("\"{}\"", types.1)), "{cond}");
    }
    // A forward double distance resolves too; Krishiv refuses to run it (its order differs from
    // the values' at the infinities), which Spark does not.
    for cond in ["a.i <= b.db", "a.dec <= b.db"] {
        let sql = format!("SELECT a.k FROM a ASOF JOIN b MATCH_CONDITION ({cond}) ON a.k = b.k");
        assert_eq!(error(&s, &sql), "KRISHIV_UNSUPPORTED_FEATURE", "{cond}");
    }
}

/// A nested struct field's wider type matches names as the session does: `A` meets `a` unless
/// `spark.sql.caseSensitive` is on (Spark 4.3.0, `rev-f1-spark/delta8c9` p3 and p5; review of
/// 8c9ab3fba finding 2).
#[test]
fn nested_struct_fields_match_names_as_the_session_does() {
    let s = session();
    for sql in [
        "CREATE TEMPORARY VIEW ca AS SELECT 1 AS k, \
         array(named_struct('f', named_struct('A', '2024-01-02'))) AS x",
        "CREATE TEMPORARY VIEW cb AS SELECT 1 AS k, \
         array(named_struct('f', named_struct('a', DATE'2024-01-01'))) AS y",
    ] {
        rows(&s, sql);
    }
    let sql = "SELECT ca.k FROM ca ASOF JOIN cb MATCH_CONDITION (ca.x >= cb.y) ON ca.k = cb.k";
    let types = (
        "\"ARRAY<STRUCT<f: STRUCT<A: STRING NOT NULL> NOT NULL>>\"",
        "\"ARRAY<STRUCT<f: STRUCT<a: DATE NOT NULL> NOT NULL>>\"",
    );
    let (class, params) = failure(&s, sql);
    assert_eq!(class, "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES");
    let get = |k: &str| params.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
    assert_eq!(get("sqlExpr").as_deref(), Some("\"(x >= y)\""));
    assert_eq!(get("left").as_deref(), Some(types.0));
    assert_eq!(get("right").as_deref(), Some(types.1));
    rows(&s, "SET spark.sql.caseSensitive=true");
    let (class, params) = failure(&s, sql);
    assert_eq!(class, "ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE");
    assert_eq!(
        params,
        vec![
            ("type1".to_owned(), types.0.to_owned()),
            ("type2".to_owned(), types.1.to_owned()),
        ]
    );
}

/// Each side is sorted by its operand as written, not by the comparison's coerced value (Spark's
/// `matchSortExpressions`; design unit 0). A STRING meeting an INT sorts as text, so the scan per
/// left row stops at the first pair that fails (or is NULL) once a best row exists; a pair that
/// fails the residual is skipped. Results of a Spark 4.3.0 run (`opus1-unit0/u0.sql`, `u0n.sql`,
/// `opus1-u0g/g.sql`, `rev-f2-asof-ref/d1.sql`, `d3.sql`).
#[test]
fn each_side_sorts_by_its_operand_as_written() {
    let s = session();
    let r = |sql: &str| rows(&s, sql);
    // U1 (M1): '10' < '2' < '9' as text; 11 passes all three, the last is '9'.
    assert_eq!(
        r("SELECT t.v, q.w FROM (SELECT 11 v) t ASOF JOIN \
           (SELECT * FROM VALUES ('10'), ('2'), ('9') r(w)) q MATCH_CONDITION (t.v >= q.w)"),
        ["11|9"]
    );
    // U2: per key; 25 stops at '100' after '10'.
    assert_eq!(
        r(
            "SELECT t.k, t.v, q.w FROM (SELECT * FROM VALUES (1, 11), (1, 3), (1, 25), (1, 1), \
           (2, 95) t(k, v)) t LEFT ASOF JOIN (SELECT * FROM VALUES (1, '10'), (1, '2'), (1, '9'), \
           (1, '30'), (1, '100'), (2, '9'), (2, '90'), (2, '100') r(k, w)) q \
           MATCH_CONDITION (t.v >= q.w) ON t.k = q.k"
        ),
        // `rows` sorts bytewise: "1|11|10" before "1|1|NULL" ('1' < '|').
        ["1|11|10", "1|1|NULL", "1|25|10", "1|3|2", "2|95|90"]
    );
    // U3: a pair failing the residual neither sets the best row nor ends the scan.
    assert_eq!(
        r(
            "SELECT t.v, q.w FROM (SELECT * FROM VALUES (11), (25) t(v)) t LEFT ASOF JOIN \
           (SELECT * FROM VALUES ('10', true), ('2', true), ('20', false), ('21', true), \
           ('3', true), ('9', false) r(w, ok)) q MATCH_CONDITION (t.v >= q.w) ON q.ok"
        ),
        ["11|2", "25|3"]
    );
    // RESC (rule c) and RESC2 (the stop at '20' after '2').
    assert_eq!(
        r(
            "SELECT t.v, q.w FROM (SELECT * FROM VALUES (11) a(v)) t LEFT ASOF JOIN \
           (SELECT * FROM VALUES ('10', true), ('2', true), ('3', false), ('9', true) r(w, ok)) q \
           MATCH_CONDITION (t.v >= q.w) ON q.ok"
        ),
        ["11|9"]
    );
    assert_eq!(
        r(
            "SELECT t.v, q.w FROM (SELECT * FROM VALUES (11) a(v)) t LEFT ASOF JOIN \
           (SELECT * FROM VALUES ('10', true), ('2', true), ('20', true), ('9', false) r(w, ok)) q \
           MATCH_CONDITION (t.v >= q.w) ON q.ok"
        ),
        ["11|2"]
    );
    // U4: strict. 21 equals a right value: Spark 4.3.0 gives `21|2` with `>`, `21|9` with `>=`.
    let u4 = "SELECT t.v, q.w FROM (SELECT * FROM VALUES (11), (21), (25) t(v)) t LEFT ASOF JOIN \
              (SELECT * FROM VALUES ('10'), ('2'), ('21'), ('3'), ('9') r(w)) q MATCH_CONDITION";
    assert_eq!(r(&format!("{u4} (t.v > q.w)")), ["11|2", "21|2", "25|9"]);
    assert_eq!(r(&format!("{u4} (t.v >= q.w)")), ["11|2", "21|9", "25|9"]);
    // U5, U6: widening casts keep the order (the two-pointer walk), both directions.
    let dec = "SELECT t.v, CAST(q.w AS STRING) FROM (SELECT * FROM VALUES (10), (2), (11) t(v)) t \
               LEFT ASOF JOIN (SELECT * FROM VALUES (2.5BD), (10.0BD), (10.5BD) r(w)) q \
               MATCH_CONDITION";
    assert_eq!(
        r(&format!("{dec} (t.v >= q.w)")),
        ["10|10.0", "11|10.5", "2|NULL"]
    );
    assert_eq!(
        r(&format!("{dec} (t.v <= q.w)")),
        ["10|10.0", "11|NULL", "2|2.5"]
    );
    let date = "SELECT CAST(t.d AS STRING), CAST(q.ts AS STRING) FROM (SELECT * FROM VALUES \
                (DATE'2024-01-02'), (DATE'2024-01-05') t(d)) t LEFT ASOF JOIN (SELECT * FROM VALUES \
                (TIMESTAMP_NTZ'2024-01-01 12:00:00'), (TIMESTAMP_NTZ'2024-01-02 00:00:00'), \
                (TIMESTAMP_NTZ'2024-01-03 01:00:00') r(ts)) q MATCH_CONDITION";
    assert_eq!(
        r(&format!("{date} (t.d >= q.ts)")),
        [
            "2024-01-02|2024-01-02 00:00:00",
            "2024-01-05|2024-01-03 01:00:00"
        ]
    );
    assert_eq!(
        r(&format!("{date} (t.d <= q.ts)")),
        ["2024-01-02|2024-01-02 00:00:00", "2024-01-05|NULL"]
    );
    // STOP (design finding 7): the comparison casts per pair, so only the pairs the scan reaches
    // raise. Spark's scan ends at '7' and never casts 'abc' (sorted as text after '7'), and key 2
    // has no left row; a bad value the scan reaches raises; a left value that does not cast
    // raises at its first right row, and not in an empty group (Spark 4.3.0,
    // `opus1-sparkf/q.sql`, `q2.sql`).
    assert_eq!(
        r(
            "SELECT t.v, q.w FROM (SELECT * FROM VALUES (1, 5) a(k, v)) t ASOF JOIN \
           (SELECT * FROM VALUES (1,'1'), (1,'7'), (1,'abc'), (2,'zzz') r(k, w)) q \
           MATCH_CONDITION (t.v >= q.w) ON t.k = q.k"
        ),
        ["5|1"]
    );
    assert_eq!(
        r(
            "SELECT t.v, q.w FROM (SELECT * FROM VALUES (1, 5), (3, 1) a(k, v)) t LEFT ASOF JOIN \
           (SELECT * FROM VALUES (1,'1'), (2, 'x') r(k, w)) q MATCH_CONDITION (t.v >= q.w) \
           ON t.k = q.k"
        ),
        ["1|NULL", "5|1"]
    );
    assert_eq!(
        error(
            &s,
            "SELECT t.v, q.w FROM (SELECT * FROM VALUES (1, 5) a(k, v)) t ASOF JOIN \
             (SELECT * FROM VALUES (1,'1'), (1,'2x'), (1,'7') r(k, w)) q \
             MATCH_CONDITION (t.v >= q.w) ON t.k = q.k"
        ),
        "CAST_INVALID_INPUT"
    );
    assert_eq!(
        r(
            "SELECT t.v, q.w FROM (SELECT * FROM VALUES (3, 'y') a(k, v)) t LEFT ASOF JOIN \
           (SELECT * FROM VALUES (1, 1) r(k, w)) q MATCH_CONDITION (t.v >= q.w) ON t.k = q.k"
        ),
        ["y|NULL"]
    );
    // U7: a left value that does not cast raises, as in Spark.
    assert_eq!(
        error(
            &s,
            "SELECT t.v, q.w FROM (SELECT * FROM VALUES ('5'), ('x'), ('30') t(v)) t LEFT ASOF \
             JOIN (SELECT * FROM VALUES (3), (4), (20) r(w)) q MATCH_CONDITION (t.v >= q.w)"
        ),
        "CAST_INVALID_INPUT"
    );
    // Forward and not monotone is refused until its distance rule lands (design unit 2): Spark
    // gives '10' for M2 and F2, '9' for M3.
    for (v, ws) in [
        (1, "('10'), ('2'), ('9')"),
        (3, "('10'), ('2'), ('9')"),
        (1, "('10'), ('100'), ('2')"),
    ] {
        let sql = format!(
            "SELECT * FROM (SELECT {v} v) t ASOF JOIN (SELECT * FROM VALUES {ws} r(w)) q \
             MATCH_CONDITION (t.v <= q.w)"
        );
        assert_eq!(error(&s, &sql), "KRISHIV_UNSUPPORTED_FEATURE", "{sql}");
    }
}

/// Without ANSI a STRING that does not cast is a NULL comparison, which ends the scan once a best
/// row exists (Spark 4.3.0: `u0n.sql` N1-N3, `d3.sql` NULLSTOP); the rows are Spark's.
#[test]
fn a_null_comparison_ends_the_scan_without_ansi() {
    let s = session();
    rows(&s, "SET spark.sql.ansi.enabled=false");
    for (sql, spark) in [
        (
            "SELECT t.v, q.w FROM (SELECT * FROM VALUES (11), (25) t(v)) t LEFT ASOF JOIN \
             (SELECT * FROM VALUES ('10'), ('2'), ('3'), ('x'), ('9') r(w)) q \
             MATCH_CONDITION (t.v >= q.w)",
            &["11|9", "25|9"][..],
        ),
        (
            "SELECT t.v, q.w FROM (SELECT * FROM VALUES ('5'), ('x'), ('30'), (NULL) t(v)) t \
             LEFT ASOF JOIN (SELECT * FROM VALUES (3), (4), (20) r(w)) q \
             MATCH_CONDITION (t.v >= q.w)",
            &["30|20", "5|4", "NULL|NULL", "x|NULL"][..],
        ),
        (
            "SELECT t.v, q.w FROM (SELECT * FROM VALUES (11) t(v)) t ASOF JOIN \
             (SELECT * FROM VALUES ('x'), ('10'), ('2') r(w)) q MATCH_CONDITION (t.v >= q.w)",
            &["11|2"][..],
        ),
        (
            "SELECT t.v, q.w FROM (SELECT * FROM VALUES (1, 5) a(k, v)) t LEFT ASOF JOIN \
             (SELECT * FROM VALUES (1, '1'), (1, '3x'), (1, '4') r(k, w)) q \
             MATCH_CONDITION (t.v >= q.w) ON t.k = q.k",
            &["5|1"][..],
        ),
    ] {
        assert_eq!(rows(&s, sql), spark, "{sql}");
    }
}

/// Without ANSI an INT meets a FLOAT at FLOAT, an order-keeping cast (review of 7027ca4af,
/// finding 1): backward runs by the two-pointer walk. Forward stays refused, as on main: a
/// floating-point distance ranks unlike the values at the infinities (Spark 4.3.0 gives
/// `1|2.5`, `3|4.0`, `5|NULL`). Spark 4.3.0 rows (`opus1-sparkf/q.sql`).
#[test]
fn an_integer_against_a_float_keeps_the_order_without_ansi() {
    let s = session();
    rows(&s, "SET spark.sql.ansi.enabled=false");
    let q = |op: &str| {
        format!(
            "SELECT t.v, q.f FROM (SELECT * FROM VALUES (1), (3), (5) a(v)) t LEFT ASOF JOIN \
             (SELECT * FROM VALUES (CAST(0.5 AS FLOAT)), (CAST(2.5 AS FLOAT)), \
             (CAST(4.0 AS FLOAT)) r(f)) q MATCH_CONDITION (t.v {op} q.f)"
        )
    };
    assert_eq!(rows(&s, &q(">=")), ["1|0.5", "3|2.5", "5|4.0"]);
    assert_eq!(rows(&s, &q(">")), ["1|0.5", "3|2.5", "5|4.0"]);
    assert_eq!(error(&s, &q("<=")), "KRISHIV_UNSUPPORTED_FEATURE");
}

/// TIMESTAMP_NTZ against TIMESTAMP in a zone with daylight saving is not monotone: a local time in
/// the spring-forward gap moves forward by the gap, so the uncoerced order is not the compared one
/// (Spark 4.3.0: `rev-f1-spark/ref/gap.sql`, `rev-f2-asof-ref/d1.sql` BACK, BACK2).
#[test]
fn a_local_time_in_a_daylight_saving_gap_takes_the_scan() {
    let s = session();
    rows(&s, "SET spark.sql.session.timeZone=America/Los_Angeles");
    let r = |sql: &str| rows(&s, sql);
    assert_eq!(
        r(
            "SELECT t.k, CAST(t.v AS STRING), CAST(q.w AS STRING) FROM (SELECT * FROM VALUES \
           (1, TIMESTAMP_NTZ'2024-03-10 02:30:00'), (2, TIMESTAMP_NTZ'2024-03-10 03:00:00') a(k, v)) t \
           ASOF JOIN (SELECT TIMESTAMP'2024-03-10 03:15:00' w) q MATCH_CONDITION (t.v >= q.w)"
        ),
        ["1|2024-03-10 02:30:00|2024-03-10 03:15:00"]
    );
    let t = "(SELECT * FROM VALUES (1, TIMESTAMP'2021-03-14 03:15:00') AS t(k, ts)) t";
    for (q, want) in [
        (
            "(TIMESTAMP_NTZ'2021-03-14 02:30:00'), (TIMESTAMP_NTZ'2021-03-14 03:00:00')",
            "2021-03-14 03:00:00",
        ),
        (
            "(TIMESTAMP_NTZ'2021-03-14 01:00:00'), (TIMESTAMP_NTZ'2021-03-14 02:50:00'), \
             (TIMESTAMP_NTZ'2021-03-14 03:10:00')",
            "2021-03-14 01:00:00",
        ),
    ] {
        let sql = format!(
            "SELECT CAST(q.ntz AS STRING) FROM {t} LEFT ASOF JOIN \
             (SELECT 1 AS k, * FROM VALUES {q} AS r(ntz)) q MATCH_CONDITION (t.ts >= q.ntz) \
             ON t.k = q.k"
        );
        assert_eq!(r(&sql), [want], "{sql}");
    }
}

/// Review 5 finding 2: a typed literal on either side of the comparison is a value, not a NULL
/// (Spark 4.3.0 rows: `rev-f2-asof-ref3/l.out`, each statement returns `(1, 1)`).
#[test]
fn a_typed_literal_operand_keeps_its_type() {
    let s = session();
    for sql in [
        "CREATE TEMPORARY VIEW lt AS SELECT * FROM VALUES (1, TIMESTAMP'2024-01-01 10:00:00', \
         DATE'2024-01-01') AS lt(k, trade_time, d)",
        "CREATE TEMPORARY VIEW lq AS SELECT * FROM VALUES (1, TIMESTAMP'2024-01-01 09:00:00', \
         DATE'2024-01-01') AS lq(k, quote_time, d)",
        "CREATE TEMPORARY VIEW la AS SELECT * FROM VALUES (1, INTERVAL '3' HOUR, \
         INTERVAL '1' MONTH, X'01') AS la(k, dti, ymi, bin)",
        "CREATE TEMPORARY VIEW lb AS SELECT * FROM VALUES (1, INTERVAL '2' HOUR, \
         INTERVAL '1' YEAR, X'02') AS lb(k, dti, ymi, bin)",
    ] {
        block_on(async { s.sql(sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let tq = "SELECT t.k, q.k FROM lt t ASOF JOIN lq q MATCH_CONDITION";
    let ab = "SELECT a.k, b.k FROM la a ASOF JOIN lb b MATCH_CONDITION";
    for (head, cond) in [
        (tq, "t.trade_time >= TIMESTAMP'2024-01-01 09:30:00'"),
        (tq, "TIMESTAMP'2024-01-01 09:30:00' >= q.quote_time"),
        (tq, "t.d >= DATE'2023-12-31'"),
        (tq, "DATE'2024-01-05' >= q.d"),
        (ab, "a.dti >= INTERVAL '1' HOUR"),
        (ab, "INTERVAL '5' HOUR >= b.dti"),
        (ab, "INTERVAL '5' YEAR >= b.ymi"),
        (ab, "a.bin >= X'00'"),
        (ab, "X'05' >= b.bin"),
    ] {
        let side = if head == tq { "t.k = q.k" } else { "a.k = b.k" };
        let sql = format!("{head} ({cond}) ON {side}");
        assert_eq!(rows(&s, &sql), ["1|1"], "{sql}");
    }
}

/// Spark 4.3.0 (a real run, `spark-sql` with `spark.sql.session.timeZone=Europe/Berlin`): the
/// guide's forward example (E1), and across the 2026-10-25 fallback the forward scan keeps a row
/// while the next passing row's local time is strictly smaller (`findBestForwardNearest`): right
/// rows at local 02:30 (CEST), 02:10, 02:15, 02:25 (CET) and 03:00 give 11 (02:10) to both left
/// rows (D1 `<=`, D2 `<`), and with `r.rid <> 11` in `ON` (D3) both take 14 (02:15).
#[test]
fn a_forward_as_of_join_in_a_daylight_saving_zone_matches_spark_4_3_0() {
    let s = session();
    for sql in [
        "SET spark.sql.session.timeZone=Europe/Berlin",
        "CREATE OR REPLACE TEMP VIEW alerts(alert_time, host) AS VALUES \
         (TIMESTAMP '2026-06-29 10:00:00', 'db-01')",
        "CREATE OR REPLACE TEMP VIEW maintenance(window_start, host) AS VALUES \
         (TIMESTAMP '2026-06-29 08:00:00', 'db-01'), (TIMESTAMP '2026-06-29 12:00:00', 'db-01')",
        "CREATE OR REPLACE TEMP VIEW l(id, t) AS VALUES \
         (1, CAST(TIMESTAMP_SECONDS(1792886400) AS TIMESTAMP)), \
         (2, CAST(TIMESTAMP_SECONDS(1792890000) AS TIMESTAMP))",
        "CREATE OR REPLACE TEMP VIEW r(rid, t) AS VALUES (10, TIMESTAMP_SECONDS(1792888200)), \
         (11, TIMESTAMP_SECONDS(1792890600)), (12, TIMESTAMP_SECONDS(1792891500)), \
         (13, TIMESTAMP_SECONDS(1792893600)), (14, TIMESTAMP_SECONDS(1792890900))",
    ] {
        rows(&s, sql);
    }
    assert_eq!(
        rows(
            &s,
            "SELECT CAST(a.alert_time AS STRING), a.host, CAST(m.window_start AS STRING) \
             FROM alerts a ASOF JOIN maintenance m \
             MATCH_CONDITION (a.alert_time <= m.window_start) ON a.host = m.host"
        ),
        ["2026-06-29 10:00:00|db-01|2026-06-29 12:00:00"]
    );
    assert_eq!(
        rows(
            &s,
            "SELECT l.id, r.rid, CAST(r.t AS STRING) FROM l ASOF JOIN r \
             MATCH_CONDITION (l.t <= r.t)"
        ),
        ["1|11|2026-10-25 02:10:00", "2|11|2026-10-25 02:10:00"]
    );
    assert_eq!(
        rows(
            &s,
            "SELECT l.id, r.rid FROM l ASOF JOIN r MATCH_CONDITION (l.t < r.t)"
        ),
        ["1|11", "2|11"]
    );
    // Left row 3 sits at 11's instant: `<=` takes 11 itself, `<` descends from 14 (02:15), whose
    // next passing row (12, 02:25) is not earlier (Spark 4.3.0 run, 2026-12-03).
    let with3 = "(SELECT * FROM l UNION ALL \
                 SELECT 3, CAST(TIMESTAMP_SECONDS(1792890600) AS TIMESTAMP)) l";
    for (op, want) in [
        ("<=", ["1|11", "2|11", "3|11"]),
        ("<", ["1|11", "2|11", "3|14"]),
    ] {
        let sql =
            format!("SELECT l.id, r.rid FROM {with3} ASOF JOIN r MATCH_CONDITION (l.t {op} r.t)");
        assert_eq!(rows(&s, &sql), want, "{op}");
    }
    assert_eq!(
        rows(
            &s,
            "SELECT l.id, r.rid FROM l LEFT ASOF JOIN r MATCH_CONDITION (l.t <= r.t) \
             ON r.rid <> 11"
        ),
        ["1|14", "2|14"]
    );
}

/// Collated as-of values compare by their collation, as Spark 4.3.0 does (a real run, both sides
/// collated alike): under `UTF8_LCASE` `a` meets `A` and `Ä` (lower case `ä`) sorts after `c`;
/// bytes would give `a` the row `C`. An array or struct of collated strings is refused, as every
/// comparison of one is in Krishiv (Spark 4.3.0 orders it by the collation; known differences).
#[test]
fn collated_values_compare_by_their_collation() {
    let s = session();
    for sql in [
        "CREATE TEMPORARY VIEW ct AS SELECT * FROM VALUES (1, 'a'), (1, 'B'), (1, 'c'), (1, 'Ä'), \
         (1, NULL) AS v(k, s)",
        "CREATE TEMPORARY VIEW cq AS SELECT * FROM VALUES (1, 'A', 'qA'), (1, 'b', 'qb'), \
         (1, 'C', 'qC'), (1, NULL, 'qN') AS v(k, s, tag)",
        "CREATE TEMPORARY VIEW cqt AS SELECT * FROM VALUES (1, 'A', 'qA'), (1, 'b', 'qb'), \
         (1, 'B', 'qB'), (1, 'C', 'qC') AS v(k, s, tag)",
    ] {
        block_on(async { s.sql(sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let run = |kind: &str, cond: &str, on: &str| {
        rows(
            &s,
            &format!(
                "SELECT t.s, q.tag FROM ct t {kind} ASOF JOIN cq q MATCH_CONDITION ({cond}) {on}"
            ),
        )
    };
    let l = |op: &str| format!("t.s COLLATE UTF8_LCASE {op} q.s COLLATE UTF8_LCASE");
    let on = "ON t.k = q.k";
    assert_eq!(run("", &l(">="), on), ["B|qb", "a|qA", "c|qC", "Ä|qC"]);
    assert_eq!(run("", &l("<="), on), ["B|qb", "a|qA", "c|qC"]);
    assert_eq!(run("", &l(">"), on), ["B|qA", "c|qb", "Ä|qC"]);
    assert_eq!(run("", &l("<"), on), ["B|qC", "a|qb"]);
    assert_eq!(
        run("LEFT", &l(">"), on),
        ["B|qA", "NULL|NULL", "a|NULL", "c|qb", "Ä|qC"]
    );
    assert_eq!(run("", &l(">="), ""), ["B|qb", "a|qA", "c|qC", "Ä|qC"]);
    // Bytes, for contrast: the uncollated values.
    assert_eq!(run("", "t.s >= q.s", on), ["B|qA", "a|qC", "c|qb", "Ä|qb"]);
    for (left, right) in [
        (
            "array(t.s COLLATE UTF8_LCASE)",
            "array(q.s COLLATE UTF8_LCASE)",
        ),
        (
            "named_struct('x', t.s COLLATE UTF8_LCASE)",
            "named_struct('x', q.s COLLATE UTF8_LCASE)",
        ),
    ] {
        let asof =
            format!("SELECT t.s FROM ct t ASOF JOIN cq q MATCH_CONDITION ({left} >= {right}) {on}");
        let filter = format!("SELECT t.s FROM ct t JOIN cq q {on} WHERE {left} >= {right}");
        for sql in [asof, filter] {
            assert_eq!(error(&s, &sql), "KRISHIV_UNSUPPORTED_FEATURE", "{sql}");
        }
    }
    // Values equal under the collation: either row of the tie, never another value.
    let tie = |op: &str| {
        rows(
            &s,
            &format!(
                "SELECT t.s, lower(q.tag) FROM ct t ASOF JOIN cqt q MATCH_CONDITION ({}) ON t.k = q.k",
                l(op)
            ),
        )
    };
    assert_eq!(tie(">="), ["B|qb", "a|qa", "c|qc", "Ä|qc"]);
    assert_eq!(tie("<="), ["B|qb", "a|qa", "c|qc"]);
}

/// `UNICODE_CI` (ICU): `Ä` sorts between `a` and `b`, case aside (Spark 4.3.0, a real run).
#[cfg(feature = "collations-icu")]
#[test]
fn icu_collated_values_compare_by_their_collation() {
    let s = session();
    let sql = |op: &str| {
        format!(
            "SELECT t.s, q.tag FROM VALUES (1, 'a'), (1, 'B'), (1, 'c'), (1, 'Ä') AS t(k, s) \
             ASOF JOIN VALUES (1, 'A', 'qA'), (1, 'b', 'qb'), (1, 'C', 'qC') AS q(k, s, tag) \
             MATCH_CONDITION (t.s COLLATE UNICODE_CI {op} q.s COLLATE UNICODE_CI) ON t.k = q.k"
        )
    };
    assert_eq!(rows(&s, &sql(">=")), ["B|qb", "a|qA", "c|qC", "Ä|qA"]);
    assert_eq!(rows(&s, &sql("<=")), ["B|qb", "a|qA", "c|qC", "Ä|qb"]);
    assert_eq!(rows(&s, &sql("<")), ["B|qC", "a|qb", "Ä|qb"]);
}

/// Values of two collations (or a collated against a plain STRING) have no as-of order: Spark
/// 4.3.0 raises `ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE` for each (a real run).
#[test]
fn values_of_two_collations_are_refused() {
    let s = session();
    for cond in [
        "t.k >= q.k COLLATE UTF8_LCASE",
        "t.k COLLATE UTF8_LCASE >= q.k",
        "t.k COLLATE UTF8_LCASE_RTRIM >= q.k COLLATE UTF8_LCASE",
        "t.k COLLATE UTF8_LCASE >= q.k COLLATE UNICODE_CI",
    ] {
        let sql =
            format!("SELECT t.id FROM t ASOF JOIN q MATCH_CONDITION ({cond}) ON t.id = q.qid");
        assert_eq!(
            error(&s, &sql),
            "ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE",
            "{cond}"
        );
    }
}

/// As-of values of different types in the SQL form against Spark 4.3.0
/// (`tests/fixtures/spark-4.3.0/asof-types.json`, `tests/scripts/gen_asof_type_goldens.py`):
/// INT vs STRUCT or ARRAY and DATE vs STRING are `ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE` in
/// either ANSI mode; INT vs STRING runs, and under ANSI only the pairs the scan reaches are cast
/// (backward stops before `'abc'`; forward evaluates the stop pair's distance and raises).
#[test]
fn as_of_values_of_different_types_are_sparks() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/spark-4.3.0/asof-types.json"
    );
    let doc: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert_eq!(doc["spark"], "4.3.0");
    let s = Session::new().unwrap();
    let run = |sql: &str| {
        block_on(async { s.sql(sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    };
    run("SET spark.sql.join.asofJoin.enabled=true");
    run("SET spark.sql.session.timeZone=UTC");
    let dir = tempfile::tempdir().unwrap();
    parquet_views(
        &s,
        dir.path(),
        doc["tables"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, t)| (name, t["sql"].as_str().unwrap())),
    );
    let mut failures = Vec::new();
    let mut checked = 0;
    for case in doc["cases"].as_array().unwrap() {
        if case["form"] != "sql" {
            continue;
        }
        let ansi = case["ansi"].as_bool().unwrap();
        let op = match case["direction"].as_str().unwrap() {
            "backward" => ">=",
            "forward" => "<=",
            other => panic!("{other}"),
        };
        let (left, right) = (
            case["left"].as_str().unwrap(),
            case["right"].as_str().unwrap(),
        );
        run(&format!("SET spark.sql.ansi.enabled={ansi}"));
        let sql = format!(
            "SELECT CAST(t.v AS STRING), CAST(q.w AS STRING) FROM {left} t LEFT ASOF JOIN {right} q \
             MATCH_CONDITION (t.v {op} q.w)"
        );
        checked += 1;
        let got = block_on(async { s.sql(&sql).await?.collect().await });
        let outcome = match &got {
            Ok(_) => format!("rows {:?}", rows(&s, &sql)),
            Err(e) => format!("error {}: {e}", e.error_class().name()),
        };
        let ok = match (case["error"].as_str(), &got) {
            // Refused for now, never answered differently: a forward join whose comparison casts
            // out of the values' order (design unit 2), and an implicit string cast without ANSI
            // (refused by every Krishiv operator, not only this join).
            (_, Err(e))
                if e.error_class().name() == "KRISHIV_UNSUPPORTED_FEATURE"
                    && right == "r_str_int"
                    && (op == "<=" || !ansi) =>
            {
                true
            }
            (Some(_), Err(e)) => same_error(case, e),
            (None, Ok(_)) => {
                let want: Vec<String> = case["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| r.as_str().unwrap().to_owned())
                    .collect();
                let all = format!(
                    "SELECT * FROM {left} t LEFT ASOF JOIN {right} q MATCH_CONDITION (t.v {op} q.w)"
                );
                rows(&s, &sql) == want && columns(&s, &all) == case["schema"]
            }
            _ => false,
        };
        if !ok {
            failures.push(format!(
                "ansi {ansi} {op} {left} {right}: Spark {} {} {} {} {}, Krishiv {outcome}",
                case["error"], case["sql_state"], case["parameters"], case["schema"], case["rows"]
            ));
        }
    }
    assert!(checked >= 24, "the fixture's SQL cases");
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// SQL as-of joins on tuples, arrays and structs against Spark 4.3.0
/// (`tests/fixtures/spark-4.3.0/asof-composite.json`, `tests/scripts/gen_asof_composite_goldens.py`):
/// forward picks by Spark's composite distance (NULL leaves, ties, overflow before and past the
/// stop, NaN and infinite leaves), backward evaluates none.
#[test]
fn composite_as_of_values_are_sparks() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/spark-4.3.0/asof-composite.json"
    );
    let doc: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert_eq!(doc["spark"], "4.3.0");
    let s = Session::new().unwrap();
    let run = |sql: &str| {
        block_on(async { s.sql(sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    };
    run("SET spark.sql.join.asofJoin.enabled=true");
    run("SET spark.sql.session.timeZone=UTC");
    let dir = tempfile::tempdir().unwrap();
    parquet_views(
        &s,
        dir.path(),
        doc["tables"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, sql)| (name, sql.as_str().unwrap())),
    );
    let mut failures = Vec::new();
    let mut refused = 0;
    let cases = doc["cases"].as_array().unwrap();
    assert!(cases.len() >= 20, "the fixture's cases");
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let ansi = case["ansi"].as_bool().unwrap();
        run(&format!("SET spark.sql.ansi.enabled={ansi}"));
        let sql = case["query"].as_str().unwrap();
        let got = block_on(async { s.sql(sql).await?.collect().await });
        let outcome = match &got {
            Ok(_) => format!("rows {:?}", rows(&s, sql)),
            Err(e) => format!("error {}: {e}", e.error_class().name()),
        };
        // Until Spark's ranked forward distance lands (4.3-C unit 2) a forward join on composite
        // values (a tuple, an array or a struct) is refused; every backward case and every
        // scalar case must already match Spark. A composite case is told by its SQL text: a tuple
        // condition, or a `t_` table built with `array(` or `named_struct(`; a new composite case
        // built any other way falls to the strict scalar path (and fails there).
        let condition = sql.split("MATCH_CONDITION").nth(1).unwrap_or_default();
        let left = doc["tables"][format!("t_{}", name.to_lowercase())]
            .as_str()
            .unwrap_or_default();
        let composite =
            condition.contains("((t.") || left.contains("array(") || left.contains("named_struct(");
        let forward = condition.contains(" <= ") || condition.contains(" < ");
        let ok = match (case["error"].as_str(), &got) {
            (_, Err(e))
                if forward
                    && composite
                    && e.error_class().name() == "KRISHIV_UNSUPPORTED_FEATURE" =>
            {
                refused += 1;
                true
            }
            (Some(_), Err(e)) => same_error(case, e),
            (None, Ok(_)) => {
                let want: Vec<String> = case["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| r.as_str().unwrap().to_owned())
                    .collect();
                rows(&s, sql) == want && columns(&s, sql) == case["schema"]
            }
            _ => false,
        };
        if !ok {
            failures.push(format!(
                "{name} ({}): Spark {} {} {} {} {}, Krishiv {outcome}",
                case["note"],
                case["error"],
                case["sql_state"],
                case["parameters"],
                case["schema"],
                case["rows"]
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert!(refused < cases.len(), "the backward cases run");
}

/// Backward with a residual, 2,000 left rows pick one 64 KiB right row (a list, which a gather
/// copies; a string view would share its buffer): the compaction of their
/// best rows copies that row once and reserves the copy before it makes it, so a 16 MB limit
/// holds (one copy per left row was 125 MiB, allocated before the pool was asked).
#[test]
fn open_rows_sharing_one_best_row_copy_it_once() {
    let s = Session::builder()
        .config("krishiv.memory.limit", "16MB")
        .build()
        .unwrap();
    let sql = "SELECT count(*), sum(size(r.p)) FROM \
               (SELECT id, 100 AS t FROM range(0, 2000)) l \
               ASOF JOIN (SELECT CAST(id AS INT) AS k, 1 AS t, array_repeat(1L, 8192) AS p \
               FROM range(0, 1)) r \
               MATCH_CONDITION (l.t >= r.t) ON r.k + l.id >= 0";
    block_on(async {
        s.sql("SET spark.sql.join.asofJoin.enabled=true")
            .await?
            .collect()
            .await
    })
    .unwrap();
    assert_eq!(rows(&s, sql), ["2000|16384000"]);
}
