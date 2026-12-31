// SPDX-License-Identifier: Apache-2.0
//! What an aggregate with several `DISTINCT` argument sets, or a filtered `DISTINCT`, returns:
//! aliased grouping columns keep their name and value, and the other aggregates have their value
//! over no rows. The expected rows are those of Spark 4.2.0 (the values over no rows also of
//! 3.5.9 and 4.3.0).
#![cfg(test)]

use arrow_cast::display::{ArrayFormatter, FormatOptions};
use futures::executor::block_on;
use krishiv_session::Session;

const T: &str = "FROM (VALUES (1, 10, 100), (1, 20, 100), (2, 30, 200)) t(a, b, d)";
const EMPTY: &str = "FROM (VALUES (1, 2, 3)) t(a, b, c) WHERE a > 5";

/// The rows of `sql`, one string per row, values separated by `|`.
fn rows(sql: &str) -> Vec<String> {
    let s = Session::new().unwrap();
    let frame = block_on(s.sql(sql)).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let batches = block_on(frame.collect()).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let options = FormatOptions::default().with_null("NULL");
    let mut out = Vec::new();
    for b in &batches {
        let columns: Vec<_> = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for r in 0..b.num_rows() {
            let row: Vec<String> = columns.iter().map(|c| c.value(r).to_string()).collect();
            out.push(row.join("|"));
        }
    }
    out
}

fn check(sql: &str, expected: &[&str]) {
    assert_eq!(rows(sql), expected, "{sql}");
}

/// Asserts that `sql` fails as a feature Krishiv does not have yet.
fn refused(sql: &str) {
    let s = Session::new().unwrap();
    let e = match block_on(s.sql(sql)) {
        Ok(frame) => block_on(frame.collect()).expect_err(sql),
        Err(e) => e,
    };
    let text = e.to_string();
    assert!(
        text.contains("KRISHIV_UNSUPPORTED_FEATURE"),
        "{sql}: {text}"
    );
}

#[test]
fn swapped_aliases_of_grouping_columns_keep_their_columns() {
    let inner = format!(
        "SELECT b AS a, a AS b, count(DISTINCT a) y, count(DISTINCT d) z {T} GROUP BY a, b"
    );
    check(
        &format!("SELECT * FROM ({inner}) ORDER BY a"),
        &["10|1|1|1", "20|1|1|1", "30|2|1|1"],
    );
    check(
        &format!("SELECT b FROM ({inner}) ORDER BY b"),
        &["1", "1", "2"],
    );
    // One filtered `DISTINCT` takes the same path.
    check(
        &format!(
            "SELECT a, b, y FROM (SELECT b AS a, a AS b, count(DISTINCT a) FILTER (WHERE d > 100) y \
             {T} GROUP BY a, b) ORDER BY a"
        ),
        &["10|1|0", "20|1|0", "30|2|1"],
    );
}

#[test]
fn an_aliased_grouping_column_is_read_by_its_alias() {
    check(
        &format!(
            "SELECT x FROM (SELECT a AS x, count(DISTINCT b), count(DISTINCT d) {T} GROUP BY a) ORDER BY x"
        ),
        &["1", "2"],
    );
    // The column twice, bare, and inside an expression.
    check(
        &format!(
            "SELECT a AS x, a AS y, a, a + 1 AS z, count(DISTINCT b), count(DISTINCT d) {T} \
             GROUP BY a ORDER BY a"
        ),
        &["1|1|1|2|2|1", "2|2|2|3|1|1"],
    );
    // A computed key.
    check(
        &format!(
            "SELECT x, n FROM (SELECT a + 1 AS x, count(DISTINCT b) n, count(DISTINCT d) {T} \
             GROUP BY a + 1) ORDER BY x"
        ),
        &["2|2", "3|1"],
    );
}

#[test]
fn having_and_order_by_read_the_alias() {
    check(
        &format!("SELECT a AS x, count(DISTINCT b), count(DISTINCT d) {T} GROUP BY a HAVING x > 1"),
        &["2|1|1"],
    );
    check(
        &format!(
            "SELECT a AS x, b AS y, count(DISTINCT b), count(DISTINCT d) {T} GROUP BY a, b ORDER BY y DESC"
        ),
        &["2|30|1|1", "1|20|1|1", "1|10|1|1"],
    );
    // The key is the alias itself, by name and by position.
    for key in ["x", "1"] {
        check(
            &format!(
                "SELECT x, n FROM (SELECT a AS x, count(DISTINCT b) n, count(DISTINCT d) {T} \
                 GROUP BY {key} HAVING x > 0) ORDER BY x DESC"
            ),
            &["2|1", "1|2"],
        );
    }
}

#[test]
fn grouping_sets_keep_swapped_aliases() {
    let sets = "FROM (VALUES (1, 10, 5, 7), (1, 20, 5, 8), (2, 30, 6, 7)) t(a, b, c, d) \
                GROUP BY GROUPING SETS ((a, b), (a), ()) ORDER BY 1 NULLS FIRST, 2 NULLS FIRST";
    check(
        &format!("SELECT b AS a, a AS b, count(DISTINCT c) {sets}"),
        &[
            "NULL|NULL|2",
            "NULL|1|1",
            "NULL|2|1",
            "10|1|1",
            "20|1|1",
            "30|2|1",
        ],
    );
    // Several `DISTINCT` sets over grouping sets are refused, never answered wrongly.
    refused(&format!(
        "SELECT b AS a, a AS b, count(DISTINCT c), count(DISTINCT d) {sets}"
    ));
}

#[test]
fn other_aggregates_over_no_rows_have_their_default() {
    for distinct in [
        "count(DISTINCT a), count(DISTINCT b)",
        "count(DISTINCT a), count(DISTINCT a) FILTER (WHERE b > 1)",
    ] {
        for (call, expected) in [
            ("collect_list(c)", "[]"),
            ("collect_list(c) FILTER (WHERE c > 1)", "[]"),
            ("collect_list(struct(c, a))", "[]"),
            ("collect_set(c)", "[]"),
            ("array_agg(c)", "[]"),
            ("count(*)", "0"),
            ("count_if(c > 1)", "0"),
            ("regr_count(c, a)", "0"),
            ("approx_count_distinct(c)", "0"),
            ("length(bitmap_construct_agg(c))", "4096"),
            ("bitmap_count(bitmap_construct_agg(c))", "0"),
            ("bitmap_count(bitmap_or_agg(x'01'))", "0"),
            ("bitmap_count(bitmap_and_agg(x'01'))", "32768"),
            (
                "hex(count_min_sketch(c, 0.5d, 0.5d, 1))",
                "0000000100000000000000000000000100000004000000005D8D6AB9\
                 0000000000000000000000000000000000000000000000000000000000000000",
            ),
            (
                "array_join(collect_list(CAST(c AS STRING)), ',') = ''",
                "true",
            ),
            ("size(collect_set(c))", "0"),
            ("sum(c)", "NULL"),
            ("max(c)", "NULL"),
            ("first(c)", "NULL"),
            ("mode(c)", "NULL"),
            ("listagg(CAST(c AS STRING))", "NULL"),
            // Spark's rewrite has no default for these, although alone they are not NULL.
            ("hll_sketch_agg(c)", "NULL"),
            ("theta_sketch_agg(c)", "NULL"),
            ("kll_sketch_agg_bigint(c)", "NULL"),
            ("tuple_sketch_agg_integer(c, a)", "NULL"),
            ("approx_top_k(c)", "NULL"),
        ] {
            check(
                &format!("SELECT {distinct}, {call} {EMPTY}"),
                &[&format!("0|0|{expected}")],
            );
        }
    }
}

#[test]
fn an_empty_count_min_sketch_is_made_within_the_memory_of_the_query() {
    let sketch = |seed: u32| format!("length(count_min_sketch(c, 0.0000005d, 0.5d, {seed}))");
    let sql = |from: &str| {
        format!(
            "SELECT count(DISTINCT a), count(DISTINCT b), {}, {} {from}",
            sketch(1),
            sketch(2)
        )
    };
    check(&sql(EMPTY), &["0|0|32000028|32000028"]);
    check(
        &sql("FROM (VALUES (1, 2, 3)) t(a, b, c)"),
        &["1|1|32000028|32000028"],
    );
    // The analysis makes no sketch; the run refuses what does not fit.
    let s = Session::builder()
        .config("krishiv.memory.limit", "16m")
        .build()
        .unwrap();
    let frame = block_on(s.sql(&sql(EMPTY))).unwrap();
    let text = block_on(frame.collect()).unwrap_err().to_string();
    assert!(text.to_lowercase().contains("memory"), "{text}");
}

#[test]
fn having_over_no_rows_reads_the_default() {
    check(
        &format!(
            "SELECT count(DISTINCT a), count(DISTINCT b), collect_list(c) AS l {EMPTY} \
             HAVING size(l) = 0 AND count(DISTINCT b) = 0"
        ),
        &["0|0|[]"],
    );
}

#[test]
fn constant_arguments_of_the_other_aggregates_stay_constant() {
    let t = "FROM (VALUES (1, 2, 3), (1, 2, 5), (2, 4, 7)) t(a, b, c) GROUP BY a ORDER BY a";
    for (call, one, two) in [
        ("approx_count_distinct(c)", "2", "1"),
        ("approx_count_distinct(c, 0.1)", "2", "1"),
        ("percentile(c, 0.5)", "4.0", "7.0"),
        ("percentile(c, array(0.0, 1.0))", "[3.0, 5.0]", "[7.0, 7.0]"),
        ("percentile_approx(c, 0.5, 100)", "3", "7"),
        (
            "percentile_cont(0.5) WITHIN GROUP (ORDER BY c)",
            "4.0",
            "7.0",
        ),
        ("median(c)", "4.0", "7.0"),
        ("first(c, true)", "3", "7"),
        ("max_by(c, 1)", "5", "7"),
        ("count(1)", "2", "1"),
        ("listagg(CAST(c AS STRING), '-')", "3-5", "7"),
    ] {
        check(
            &format!("SELECT a, count(DISTINCT b), count(DISTINCT c), {call} {t}"),
            &[&format!("1|1|2|{one}"), &format!("2|1|1|{two}")],
        );
    }
}

#[test]
fn ordered_set_aggregates_keep_their_order() {
    let t = "FROM VALUES (1, 1, 10), (1, 2, 20), (2, 2, 40), (2, 3, 80) t(a, b, c)";
    for (call, order, expected) in [
        ("percentile_cont(0.25)", "c", "17.5"),
        ("percentile_cont(0.25)", "c DESC", "50.0"),
        ("percentile_disc(0.25)", "c", "10.0"),
        ("percentile_disc(0.25)", "c DESC", "80.0"),
        (
            "percentile_cont(array(0.25, 0.5))",
            "c DESC",
            "[50.0, 30.0]",
        ),
        ("mode()", "c", "10"),
        ("mode()", "c DESC", "80"),
    ] {
        check(
            &format!(
                "SELECT count(DISTINCT a), count(DISTINCT b), \
                 {call} WITHIN GROUP (ORDER BY {order}) {t}"
            ),
            &[&format!("2|3|{expected}")],
        );
    }
    check(
        &format!("SELECT count(DISTINCT a), count(DISTINCT b), mode(c, true) {t}"),
        &["2|3|10"],
    );
}

#[test]
fn a_group_whose_rows_a_filter_drops_has_an_empty_list() {
    check(
        "SELECT a, count(DISTINCT b), count(DISTINCT c), collect_list(c) FILTER (WHERE c > 9) \
         FROM (VALUES (1, 2, 3)) t(a, b, c) GROUP BY a",
        &["1|1|1|[]"],
    );
}
