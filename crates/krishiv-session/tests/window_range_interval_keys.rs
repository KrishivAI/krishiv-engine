// SPDX-License-Identifier: Apache-2.0
//! `RANGE` value frames over interval ordering keys (QA3-33). Expected rows, names and errors are from a Spark 4.2.0
//! run.
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_session::Session;

/// `k` is `INTERVAL DAY`, `m` `INTERVAL MONTH`, `dh` `INTERVAL DAY TO HOUR`, `ym` `INTERVAL YEAR TO MONTH`; the
/// last row is NULL in each. `d` has whole-valued keys 1, 2, 3, 27, 50, 100 in the unit of each column.
fn session() -> Session {
    let s = Session::new().unwrap();
    block_on(async {
        for sql in [
            "CREATE TEMPORARY VIEW t AS SELECT * FROM VALUES \
             (1, INTERVAL '1' DAY, INTERVAL '1' MONTH, INTERVAL '1 02' DAY TO HOUR, INTERVAL '1-1' YEAR TO MONTH), \
             (2, INTERVAL '2' DAY, INTERVAL '2' MONTH, INTERVAL '2 00' DAY TO HOUR, INTERVAL '1-2' YEAR TO MONTH), \
             (4, INTERVAL '4' DAY, INTERVAL '4' MONTH, INTERVAL '4 00' DAY TO HOUR, INTERVAL '2-0' YEAR TO MONTH), \
             (8, CAST(NULL AS INTERVAL DAY), CAST(NULL AS INTERVAL MONTH), CAST(NULL AS INTERVAL DAY TO HOUR), \
              CAST(NULL AS INTERVAL YEAR TO MONTH)) AS t(i, k, m, dh, ym)",
            "CREATE TEMPORARY VIEW d AS SELECT i, CAST(make_dt_interval(x) AS INTERVAL DAY) dd, make_dt_interval(x) ds, \
             CAST(make_dt_interval(0, x) AS INTERVAL HOUR) h, CAST(make_ym_interval(x) AS INTERVAL YEAR) y, \
             CAST(make_ym_interval(0, x) AS INTERVAL MONTH) mo \
             FROM VALUES (1, 1), (2, 2), (4, 3), (8, 27), (16, 50), (32, 100) AS v(i, x)",
        ] {
            s.sql(sql).await.unwrap().collect().await.unwrap();
        }
    });
    s
}

/// `sum(i)` over `view` ordered by `key` with the `RANGE` frame `frame`, in `i` order (`N`: NULL).
fn sums(s: &Session, view: &str, key: &str, frame: &str) -> String {
    let sql = format!(
        "SELECT coalesce(CAST(s AS STRING), 'N') FROM (SELECT i, sum(i) OVER (ORDER BY {key} RANGE BETWEEN {frame}) s \
         FROM {view}) ORDER BY i"
    );
    let batches = block_on(async { s.sql(&sql).await?.collect().await })
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let rows: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let c = b.column(0).as_string_view();
            (0..c.len())
                .map(|i| c.value(i).to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    rows.join(" ")
}

#[test]
fn interval_bounds_over_interval_keys() {
    let s = session();
    for (key, frame, expected) in [
        ("k", "INTERVAL '1' DAY PRECEDING AND CURRENT ROW", "1 3 4 8"),
        ("k", "CURRENT ROW AND INTERVAL '2' DAY FOLLOWING", "3 6 4 8"),
        (
            "k",
            "INTERVAL '24' HOUR PRECEDING AND CURRENT ROW",
            "1 3 4 8",
        ),
        (
            "k",
            "INTERVAL '1' DAY FOLLOWING AND INTERVAL '2' DAY FOLLOWING",
            "2 4 N 8",
        ),
        (
            "k",
            "UNBOUNDED PRECEDING AND INTERVAL '1' DAY FOLLOWING",
            "11 11 15 8",
        ),
        ("k", "1 PRECEDING AND CURRENT ROW", "1 3 4 8"),
        (
            "k DESC",
            "INTERVAL '1' DAY PRECEDING AND CURRENT ROW",
            "3 2 4 8",
        ),
        (
            "m",
            "INTERVAL '1' YEAR PRECEDING AND CURRENT ROW",
            "1 3 7 8",
        ),
        (
            "m",
            "INTERVAL '1' MONTH PRECEDING AND INTERVAL '1' YEAR FOLLOWING",
            "7 7 4 8",
        ),
        (
            "ym",
            "INTERVAL '1' MONTH PRECEDING AND CURRENT ROW",
            "1 3 4 8",
        ),
        (
            "ym",
            "INTERVAL '1-1' YEAR TO MONTH PRECEDING AND CURRENT ROW",
            "1 3 7 8",
        ),
        ("ym", "1 PRECEDING AND CURRENT ROW", "1 3 4 8"),
        (
            "dh",
            "INTERVAL '1' HOUR PRECEDING AND CURRENT ROW",
            "1 2 4 8",
        ),
    ] {
        assert_eq!(sums(&s, "t", key, frame), expected, "{key} {frame}");
    }
}

/// A bound is cast to the key's type: an interval of finer fields truncates, an integer counts the last field, a
/// decimal is exact to the microsecond or month, a string after `FOLLOWING` is parsed.
#[test]
fn bounds_are_cast_to_the_key_type() {
    let s = session();
    for (key, frame, expected) in [
        (
            "dd",
            "INTERVAL '25' HOUR PRECEDING AND CURRENT ROW",
            "1 3 6 8 16 32",
        ),
        (
            "dd",
            "INTERVAL '23' HOUR PRECEDING AND CURRENT ROW",
            "1 2 4 8 16 32",
        ),
        (
            "dd",
            "INTERVAL '23' HOUR FOLLOWING AND INTERVAL '1' HOUR FOLLOWING",
            "1 2 4 8 16 32",
        ),
        ("dd", "1.5 PRECEDING AND CURRENT ROW", "1 3 6 8 16 32"),
        (
            "dd",
            "1.9999999999999 PRECEDING AND CURRENT ROW",
            "1 3 7 8 16 32",
        ),
        ("dd", "'1' FOLLOWING AND '2' FOLLOWING", "6 4 N N N N"),
        (
            "dd",
            "CURRENT ROW AND INTERVAL '-1' DAY FOLLOWING",
            "N N N N N N",
        ),
        ("ds", "2 PRECEDING AND CURRENT ROW", "1 2 4 8 16 32"),
        (
            "h",
            "INTERVAL '90' MINUTE PRECEDING AND CURRENT ROW",
            "1 3 6 8 16 32",
        ),
        (
            "h",
            "INTERVAL '1' DAY PRECEDING AND CURRENT ROW",
            "1 3 7 12 24 32",
        ),
        (
            "y",
            "INTERVAL '11' MONTH PRECEDING AND CURRENT ROW",
            "1 2 4 8 16 32",
        ),
        (
            "y",
            "INTERVAL '13' MONTH PRECEDING AND CURRENT ROW",
            "1 3 6 8 16 32",
        ),
        ("y", "1.96 PRECEDING AND CURRENT ROW", "1 3 7 8 16 32"),
        ("mo", "1.5 PRECEDING AND CURRENT ROW", "1 3 7 8 16 32"),
        (
            "mo",
            "2147483647 PRECEDING AND CURRENT ROW",
            "1 3 7 15 31 63",
        ),
    ] {
        assert_eq!(sums(&s, "d", key, frame), expected, "{key} {frame}");
    }
}

#[test]
fn a_bound_of_the_key_type_keeps_preceding_in_the_column_name() {
    let s = session();
    for (bound, shown) in [
        ("INTERVAL '1' DAY PRECEDING", "INTERVAL '1' DAY PRECEDING"),
        (
            "INTERVAL '24' HOUR PRECEDING",
            "(- INTERVAL '24' HOUR) FOLLOWING",
        ),
        ("1 PRECEDING", "(- 1) FOLLOWING"),
    ] {
        let sql =
            format!("SELECT sum(i) OVER (ORDER BY k RANGE BETWEEN {bound} AND CURRENT ROW) FROM t");
        let batches = block_on(async { s.sql(&sql).await?.collect().await }).unwrap();
        assert_eq!(
            batches[0].schema().field(0).name(),
            &format!(
                "sum(i) OVER (ORDER BY k ASC NULLS FIRST RANGE BETWEEN {shown} AND CURRENT ROW)"
            ),
        );
    }
}

/// A bound computed from literals is its value: an integer expression or an interval cast, over interval, integer
/// and date keys.
#[test]
fn bounds_computed_from_literals() {
    let s = session();
    block_on(async {
        s.sql(
            "CREATE TEMPORARY VIEW c AS SELECT * FROM VALUES (1, 1, DATE '2024-01-31', INTERVAL '1' DAY), \
             (2, 2, DATE '2024-02-29', INTERVAL '2' DAY), (4, 4, DATE '2024-03-31', INTERVAL '4' DAY), \
             (8, CAST(NULL AS INT), CAST(NULL AS DATE), CAST(NULL AS INTERVAL DAY)) AS t(i, n, d, k)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
    });
    for (key, frame, expected) in [
        ("n", "1 + 0 PRECEDING AND CURRENT ROW", "1 3 4 8"),
        ("n", "CAST(1 AS INT) PRECEDING AND CURRENT ROW", "1 3 4 8"),
        ("n", "2 * 1 PRECEDING AND 1 - 1 FOLLOWING", "1 3 6 8"),
        ("d", "1 + 1 PRECEDING AND CURRENT ROW", "1 2 4 8"),
        (
            "d",
            "CAST(1 AS INTERVAL MONTH) PRECEDING AND CURRENT ROW",
            "1 3 6 8",
        ),
        ("k", "1 + 0 PRECEDING AND CURRENT ROW", "1 3 4 8"),
        (
            "k",
            "CAST(1 AS INTERVAL DAY) PRECEDING AND CURRENT ROW",
            "1 3 4 8",
        ),
    ] {
        assert_eq!(sums(&s, "c", key, frame), expected, "{key} {frame}");
    }
    for (key, shown) in [("n", "(1 + 0) PRECEDING"), ("k", "(- (1 + 0)) FOLLOWING")] {
        let sql = format!(
            "SELECT sum(i) OVER (ORDER BY {key} RANGE BETWEEN 1 + 0 PRECEDING AND CURRENT ROW) FROM c"
        );
        let batches = block_on(async { s.sql(&sql).await?.collect().await }).unwrap();
        assert_eq!(
            batches[0].schema().field(0).name(),
            &format!(
                "sum(i) OVER (ORDER BY {key} ASC NULLS FIRST RANGE BETWEEN {shown} AND CURRENT ROW)"
            ),
        );
    }
}

fn class(s: &Session, sql: &str) -> String {
    match block_on(async { s.sql(sql).await?.collect().await }) {
        Ok(_) => panic!("{sql}: no error"),
        Err(e) => e.error_class().name().to_owned(),
    }
}

#[test]
fn bounds_spark_refuses() {
    let s = session();
    let invalid = "DATATYPE_MISMATCH.RANGE_FRAME_INVALID_TYPE";
    let unaccepted = "DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE";
    let differ = "DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_DIFF_TYPES";
    let above = "DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON";
    for (key, frame, expected) in [
        (
            "dd",
            "INTERVAL '1' MONTH PRECEDING AND CURRENT ROW",
            invalid,
        ),
        ("mo", "INTERVAL '1' DAY PRECEDING AND CURRENT ROW", invalid),
        (
            "dd",
            "INTERVAL '1' MONTH PRECEDING AND INTERVAL '1' MONTH FOLLOWING",
            invalid,
        ),
        ("dd", "1.5D PRECEDING AND CURRENT ROW", invalid),
        ("dd", "'1' PRECEDING AND CURRENT ROW", invalid),
        ("dd", "CURRENT ROW AND true FOLLOWING", unaccepted),
        (
            "dd",
            "CURRENT ROW AND DATE '2024-01-01' FOLLOWING",
            unaccepted,
        ),
        (
            "dd",
            "INTERVAL '1' DAY PRECEDING AND INTERVAL '1' MONTH FOLLOWING",
            differ,
        ),
        (
            "dd",
            "INTERVAL '1' MONTH PRECEDING AND INTERVAL '1' YEAR FOLLOWING",
            differ,
        ),
        (
            "dd",
            "1.5D PRECEDING AND INTERVAL '1' DAY FOLLOWING",
            differ,
        ),
        ("dd", "2 FOLLOWING AND 1 FOLLOWING", above),
        ("dd", "1.5 FOLLOWING AND 1.2 FOLLOWING", above),
        ("y", "1.5 FOLLOWING AND 1.2 FOLLOWING", above),
        (
            "dd",
            "2147483647 PRECEDING AND CURRENT ROW",
            "CAST_OVERFLOW",
        ),
        ("y", "2147483647 PRECEDING AND CURRENT ROW", "CAST_OVERFLOW"),
        (
            "dd",
            "CURRENT ROW AND 12345678901234567890 FOLLOWING",
            "CAST_OVERFLOW",
        ),
        (
            "dd",
            "CURRENT ROW AND 'a' FOLLOWING",
            "INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING_WITH_NOTICE",
        ),
    ] {
        let sql = format!("SELECT sum(i) OVER (ORDER BY {key} RANGE BETWEEN {frame}) FROM d");
        assert_eq!(class(&s, &sql), expected, "{sql}");
    }
}

/// `PRECEDING` negates its bound: the minimum of an interval or integer type has no negation (Spark 4.2.0).
#[test]
fn a_minimum_preceding_bound_over_an_interval_key() {
    let s = session();
    let interval = "INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION";
    let ym = "INTERVAL '-178956970-8' YEAR TO MONTH";
    let dt = "INTERVAL '-106751991 04:00:54.775808' DAY TO SECOND";
    for ansi in [true, false] {
        block_on(async {
            s.sql(&format!("SET spark.sql.ansi.enabled={ansi}"))
                .await?
                .collect()
                .await
        })
        .unwrap();
        for (key, bound, with_ansi, without) in [
            ("ym", ym, interval, interval),
            ("k", dt, interval, interval),
            (
                "k",
                "-9223372036854775808L",
                "ARITHMETIC_OVERFLOW",
                "CAST_OVERFLOW",
            ),
            (
                "ym",
                "-9223372036854775808L",
                "ARITHMETIC_OVERFLOW",
                "CAST_OVERFLOW",
            ),
        ] {
            for order in ["", " DESC"] {
                let sql = format!(
                    "SELECT sum(i) OVER (ORDER BY {key}{order} RANGE BETWEEN {bound} PRECEDING AND CURRENT ROW) FROM t"
                );
                assert_eq!(
                    class(&s, &sql),
                    if ansi { with_ansi } else { without },
                    "{ansi} {sql}"
                );
            }
        }
        for (key, bound) in [("k", "-128Y"), ("k", "-32768S"), ("ym", "-2147483648")] {
            let frame = format!("{bound} PRECEDING AND CURRENT ROW");
            if ansi {
                let sql =
                    format!("SELECT sum(i) OVER (ORDER BY {key} RANGE BETWEEN {frame}) FROM t");
                assert_eq!(class(&s, &sql), "ARITHMETIC_OVERFLOW", "{sql}");
            } else {
                // The bound stays negative, so the frame starts before the current row.
                let one = "(SELECT * FROM t WHERE i = 1)";
                assert_eq!(sums(&s, one, key, &frame), "1", "{frame}");
                // DESC negates the bound again, which the year-month minimum does not survive.
                if key == "ym" {
                    let sql = format!(
                        "SELECT sum(i) OVER (ORDER BY {key} DESC RANGE BETWEEN {frame}) FROM {one}"
                    );
                    assert_eq!(
                        class(&s, &sql),
                        "INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION",
                        "{sql}"
                    );
                } else {
                    let desc = format!("{key} DESC");
                    assert_eq!(sums(&s, one, &desc, &frame), "1", "{frame} DESC");
                }
            }
        }
    }
}

/// A key moved past its type raises whatever the ANSI mode, and only where the moved key is compared with a row.
#[test]
fn a_moved_key_past_the_interval_range_raises() {
    let s = session();
    for ansi in ["true", "false"] {
        block_on(async {
            s.sql(&format!("SET spark.sql.ansi.enabled={ansi}"))
                .await?
                .collect()
                .await
        })
        .unwrap();
        let days = "(SELECT i, CAST(make_dt_interval(x) AS INTERVAL DAY) x FROM VALUES (1, 106751991), (2, 106751990) AS v(i, x))";
        let sql = format!(
            "SELECT sum(i) OVER (ORDER BY x RANGE BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) \
             FROM {days}"
        );
        assert_eq!(
            class(&s, &sql),
            "INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION",
            "{ansi}"
        );
        assert_eq!(
            sums(&s, days, "x", "CURRENT ROW AND 1 FOLLOWING"),
            "1 3",
            "{ansi}"
        );
        let months = "FROM VALUES (1, 2147483647), (2, 2147483646) AS v(i, x)";
        let sql = format!(
            "SELECT sum(i) OVER (ORDER BY make_ym_interval(0, x) RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING) {months}"
        );
        assert_eq!(
            class(&s, &sql),
            "INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION",
            "{ansi}"
        );
    }
}
