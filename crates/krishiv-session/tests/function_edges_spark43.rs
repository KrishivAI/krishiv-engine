// SPDX-License-Identifier: Apache-2.0
//! Edge cases of functions where Krishiv differed from Spark (acceptance
//! R1-D-4, R1-D-17). Every expected value is what a Spark 4.3.0 server
//! returns, and 4.2.1 agrees.
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_session::Session;

/// The rows of `sql`, every column cast to a string by the query, NULL as `null`.
fn rows(s: &Session, sql: &str) -> Result<Vec<String>, String> {
    let batches =
        block_on(async { s.sql(sql).await?.collect().await }).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for b in &batches {
        for r in 0..b.num_rows() {
            let cells: Vec<String> = b
                .columns()
                .iter()
                .map(|c| {
                    let text = c.as_string_view();
                    if text.is_null(r) {
                        "null".to_owned()
                    } else {
                        text.value(r).to_owned()
                    }
                })
                .collect();
            out.push(cells.join("|"));
        }
    }
    Ok(out)
}

/// One row of `expressions`, each cast to a string.
fn row(s: &Session, expressions: &[&str], from: &str) -> String {
    let list: Vec<String> = expressions
        .iter()
        .map(|e| format!("CAST(({e}) AS STRING)"))
        .collect();
    rows(s, &format!("SELECT {} {from}", list.join(", ")))
        .unwrap()
        .remove(0)
}

#[test]
fn concat_of_nothing_is_the_empty_string() {
    let s = Session::new().unwrap();
    assert_eq!(
        row(&s, &["concat()", "concat(1, 2)", "concat('a', 1)"], ""),
        "|12|a1"
    );
    assert_eq!(
        rows(&s, "SELECT concat() FROM VALUES (1), (2) t(a)").unwrap(),
        ["", ""]
    );
}

#[test]
fn greatest_and_least_of_untyped_nulls_are_void() {
    let s = Session::new().unwrap();
    assert_eq!(
        row(
            &s,
            &[
                "least(NULL, NULL)",
                "greatest(NULL, NULL, NULL)",
                "typeof(least(NULL, NULL))"
            ],
            ""
        ),
        "null|null|void"
    );
}

#[test]
fn max_by_with_a_count_is_null_where_no_row_has_an_ordering_value() {
    let s = Session::new().unwrap();
    assert_eq!(
        row(
            &s,
            &[
                "max_by(a, b, 2)",
                "min_by(a, b, 2)",
                "max_by(map(a, 1), b, 2)"
            ],
            "FROM VALUES (1, 2) t(a, b) WHERE a > 9"
        ),
        "null|null|null"
    );
    assert_eq!(
        rows(
            &s,
            "SELECT CAST(g AS STRING), CAST(max_by(a, b, 2) AS STRING) \
             FROM VALUES (1, 1, NULL), (2, 3, 4) t(g, a, b) GROUP BY g ORDER BY g"
        )
        .unwrap(),
        ["1|null", "2|[3]"]
    );
    // A string count under a collated view default is still a string: it
    // casts to the INT `k` as a plain one does.
    rows(
        &s,
        "CREATE VIEW by_k_lcase DEFAULT COLLATION UTF8_LCASE AS \
         SELECT max_by(10, 20, '1')[0] AS m",
    )
    .unwrap();
    assert_eq!(
        rows(&s, "SELECT CAST(m AS STRING) FROM by_k_lcase").unwrap(),
        ["10"]
    );
}

#[test]
fn regr_averages_of_a_decimal_are_decimals() {
    let s = Session::new().unwrap();
    let from = "FROM VALUES (1, 2), (2, 3), (9, NULL) t(a, b)";
    assert_eq!(
        row(
            &s,
            &[
                "typeof(regr_avgy(CAST(a AS DECIMAL(15,2)), b))",
                "regr_avgy(CAST(a AS DECIMAL(15,2)), b)",
                "typeof(regr_avgx(a, CAST(b AS DECIMAL(15,2))))",
                "regr_avgx(a, CAST(b AS DECIMAL(15,2)))",
                "typeof(regr_avgy(a, b))",
            ],
            from
        ),
        "decimal(19,6)|1.500000|decimal(19,6)|2.500000|double"
    );
    // As a window function, over the same pairs.
    assert_eq!(
        rows(
            &s,
            &format!(
                "SELECT CAST(regr_avgy(CAST(a AS DECIMAL(15,2)), b) OVER () AS STRING) {from} LIMIT 1"
            )
        )
        .unwrap(),
        ["1.500000"]
    );
    // The other operand is still checked: a map is no numeric input.
    for sql in [
        "SELECT regr_avgx(map(1, 1), CAST(2 AS DECIMAL(15,2)))",
        "SELECT regr_avgy(CAST(2 AS DECIMAL(15,2)), map(1, 1))",
    ] {
        let err = rows(&s, sql).unwrap_err();
        assert!(err.contains("DATATYPE_MISMATCH"), "{sql}: {err}");
    }
    // An outer reference in the FILTER beside the query's own columns: every
    // Spark release refuses an aggregate that mixes the two.
    let err = rows(
        &s,
        "SELECT o, (SELECT regr_avgx(a, CAST(b AS DECIMAL(15,2))) FILTER (WHERE a = o) \
         FROM VALUES (1, 2), (2, 3) t(a, b)) FROM VALUES (1), (2) u(o)",
    )
    .unwrap_err();
    assert!(
        err.contains("AGGREGATE_FUNCTION_MIXED_OUTER_LOCAL_REFERENCES"),
        "{err}"
    );
}

/// A string beside the averaged decimal is cast to DOUBLE, in both ANSI modes, and the decimal
/// still averages as a decimal (Spark 4.2.0 and 4.3.0 runs: `regr_avgx('1', 2.5BD)` is
/// `decimal(14,6)`). A malformed string drops its pair with ANSI off and fails with it on.
#[test]
fn regr_averages_of_a_decimal_beside_a_string_stay_decimals() {
    let s = Session::new().unwrap();
    let pairs = "FROM VALUES ('abc', CAST(1.5 AS DECIMAL(10,2))), ('2', CAST(3.5 AS DECIMAL(10,2))) t(y, x)";
    for ansi in ["false", "true"] {
        rows(&s, &format!("SET spark.sql.ansi.enabled = {ansi}")).unwrap();
        assert_eq!(
            row(
                &s,
                &[
                    "typeof(regr_avgx('1', CAST(2.5 AS DECIMAL(10,2))))",
                    "regr_avgx('1', CAST(2.5 AS DECIMAL(10,2)))",
                    "typeof(regr_avgy(CAST(2.5 AS DECIMAL(10,2)), '1'))",
                    "typeof(regr_avgy('1', CAST(2.5 AS DECIMAL(10,2))))",
                ],
                ""
            ),
            "decimal(14,6)|2.500000|decimal(14,6)|double",
            "ansi {ansi}"
        );
    }
    rows(&s, "SET spark.sql.ansi.enabled = false").unwrap();
    assert_eq!(
        rows(
            &s,
            &format!("SELECT CAST(regr_avgx(y, x) AS STRING) {pairs}")
        )
        .unwrap(),
        ["3.500000"]
    );
    rows(&s, "SET spark.sql.ansi.enabled = true").unwrap();
    let err = rows(&s, &format!("SELECT regr_avgx(y, x) {pairs}")).unwrap_err();
    assert!(err.contains("CAST_INVALID_INPUT"), "{err}");
}

#[test]
fn and_or_in_and_when_are_callable_by_name() {
    let s = Session::new().unwrap();
    assert_eq!(
        row(
            &s,
            &[
                "and(true, false)",
                "or(true, false)",
                "in(1, 1, 2)",
                "in(1)",
                "when(true, 1)",
                "when(false, 1, true, 2)",
                "when(false, 1, false, 2, 3)",
            ],
            ""
        ),
        "false|true|true|false|1|2|3"
    );
    let df = block_on(s.sql("SELECT and(true, false), when(true, 1)")).unwrap();
    let schema = block_on(df.schema()).unwrap();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["(true AND false)", "CASE WHEN true THEN 1 END"]);
    for call in [
        "and(true)",
        "and(true, false, true)",
        "or(true)",
        "between(1)",
    ] {
        let e = rows(&s, &format!("SELECT CAST({call} AS STRING)")).unwrap_err();
        assert!(e.contains("WRONG_NUM_ARGS"), "{call}: {e}");
    }
    // Any other reserved word before `(` names a function too.
    for word in ["from", "where", "join", "end"] {
        let e = rows(&s, &format!("SELECT {word}(1)")).unwrap_err();
        assert!(e.contains("UNRESOLVED_ROUTINE"), "{word}: {e}");
    }
}

#[test]
fn zone_conversions_are_null_before_they_look_at_the_zone() {
    let s = Session::new().unwrap();
    assert_eq!(
        row(
            &s,
            &[
                "from_utc_timestamp(NULL, '0')",
                "to_utc_timestamp(NULL, '0')",
                "from_utc_timestamp(ts, '0')",
                "convert_timezone('0', 'UTC', ntz)",
                "convert_timezone('UTC', '0', ntz)",
                "convert_timezone(NULL, '0', TIMESTAMP_NTZ'2024-01-01 00:00:00')",
                "convert_timezone('0', NULL, TIMESTAMP_NTZ'2024-01-01 00:00:00')",
            ],
            "FROM VALUES (CAST(NULL AS TIMESTAMP), CAST(NULL AS TIMESTAMP_NTZ)) t(ts, ntz)"
        ),
        "null|null|null|null|null|null|null"
    );
    for call in [
        "from_utc_timestamp(TIMESTAMP'2024-01-01 00:00:00', '0')",
        "convert_timezone('0', TIMESTAMP_NTZ'2024-01-01 00:00:00')",
        "convert_timezone('0', 'UTC', TIMESTAMP_NTZ'2024-01-01 00:00:00')",
    ] {
        let e = rows(&s, &format!("SELECT CAST({call} AS STRING)")).unwrap_err();
        assert!(e.contains("INVALID_TIMEZONE"), "{call}: {e}");
    }
}

#[test]
fn format_number_and_double_names_break_a_tie_to_the_even_digit() {
    let s = Session::new().unwrap();
    assert_eq!(
        row(
            &s,
            &[
                "format_number(1489430400000000.2D, 2)",
                "1489430400000000.2D"
            ],
            ""
        ),
        "1,489,430,400,000,000.20|1.4894304000000002E15"
    );
    let df = block_on(s.sql("SELECT 1489430400000000.2D")).unwrap();
    let schema = block_on(df.schema()).unwrap();
    assert_eq!(schema.fields()[0].name(), "1.4894304000000002E15");
}

#[test]
fn regexp_instr_ignores_its_index_and_counts_code_points() {
    let s = Session::new().unwrap();
    assert_eq!(
        row(
            &s,
            &[
                "regexp_instr('abc', '(b)', 3)",
                "regexp_instr('abc', '(b)', -1)",
                "regexp_instr('\u{1f600}\u{1f600}b', 'b')",
                "regexp_instr('abc', 'b', CAST(NULL AS INT))",
            ],
            ""
        ),
        "2|2|3|null"
    );
}

#[test]
fn a_string_never_compares_as_a_calendar_interval() {
    let s = Session::new().unwrap();
    rows(&s, "SET spark.sql.ansi.enabled = false").unwrap();
    rows(&s, "SET spark.sql.legacy.interval.enabled = true").unwrap();
    // Either operand order is the same refusal: a calendar interval is not
    // orderable, so no comparison type is found for the pair.
    let left = rows(&s, "SELECT '1 month' = INTERVAL '1' MONTH").unwrap_err();
    let right = rows(&s, "SELECT INTERVAL '1' MONTH = '1 month'").unwrap_err();
    assert!(left.contains("DATATYPE_MISMATCH"), "{left}");
    assert!(right.contains("DATATYPE_MISMATCH"), "{right}");
}
