// SPDX-License-Identifier: Apache-2.0
//! Operators over collated values run on collation keys and carry the originals (collations unit
//! 3b, ADR 0043). Every expected value here is the answer of a real Spark 4.2.0 run.
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;

/// The rows of `sql`, each column as text, joined by `|`.
fn rows_in(s: &Session, sql: &str) -> Result<Vec<String>, KrishivError> {
    let batches = block_on(block_on(s.sql(sql))?.collect())?;
    let mut out = Vec::new();
    for b in &batches {
        for i in 0..b.num_rows() {
            let cells: Vec<String> = b
                .columns()
                .iter()
                .map(|c| {
                    if c.is_null(i) {
                        "NULL".to_owned()
                    } else if let Some(v) = c.as_string_view_opt() {
                        v.value(i).to_owned()
                    } else if let Some(v) = c.as_string_opt::<i32>() {
                        v.value(i).to_owned()
                    } else if let Some(v) = c.as_primitive_opt::<arrow_array::types::Int64Type>() {
                        v.value(i).to_string()
                    } else if let Some(v) = c.as_primitive_opt::<arrow_array::types::Int32Type>() {
                        v.value(i).to_string()
                    } else if let Some(v) = c.as_boolean_opt() {
                        v.value(i).to_string()
                    } else {
                        format!("{c:?}")
                    }
                })
                .collect();
            out.push(cells.join("|"));
        }
    }
    Ok(out)
}

fn rows(sql: &str) -> Vec<String> {
    let s = Session::new().unwrap();
    rows_in(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn sorted(sql: &str) -> Vec<String> {
    let mut r = rows(sql);
    r.sort();
    r
}

const T: &str =
    "(SELECT c COLLATE utf8_lcase AS c, x FROM VALUES ('b',1),('A',2),('a',3),('B',4) t(c,x))";

#[test]
fn grouping_outputs_the_first_value_of_each_key() {
    assert_eq!(
        rows(&format!(
            "SELECT c, count(*) FROM {T} GROUP BY c ORDER BY c"
        )),
        ["A|2", "b|2"]
    );
    assert_eq!(
        rows(&format!(
            "SELECT upper(c), count(*) FROM {T} GROUP BY c ORDER BY 2, 1"
        )),
        ["A|2", "B|2"]
    );
    assert_eq!(
        rows(
            "SELECT DISTINCT c COLLATE utf8_lcase FROM VALUES ('b'),('A'),('a'),('B') t(c) ORDER BY 1"
        ),
        ["A", "b"]
    );
    assert_eq!(
        sorted(
            "SELECT DISTINCT c FROM (SELECT c COLLATE utf8_binary_rtrim c FROM VALUES ('a '),('a'),('b') t(c))"
        ),
        ["a ", "b"]
    );
}

/// `DISTINCT` and `UNION` over a collated column that is not a plain projection (a union's
/// output) dedupe on the collation key too (collations #531 follow-up).
#[test]
fn distinct_over_a_union_dedupes_on_the_key() {
    let u = "SELECT c COLLATE utf8_lcase AS c FROM VALUES ('a'),('B') t(c) \
             UNION ALL SELECT c COLLATE utf8_lcase FROM VALUES ('A'),('b'),('c') t(c)";
    assert_eq!(
        sorted(&format!("SELECT DISTINCT lower(c) FROM ({u})")),
        ["a", "b", "c"]
    );
    assert_eq!(
        rows(&format!(
            "SELECT count(*) FROM (SELECT DISTINCT c FROM ({u}))"
        )),
        ["3"]
    );
}

#[test]
fn grouping_sets_group_by_key() {
    for g in ["ROLLUP(c)", "CUBE(c)", "GROUPING SETS ((c), ())"] {
        assert_eq!(
            sorted(&format!("SELECT c, count(*) FROM {T} GROUP BY {g}")),
            ["A|2", "NULL|4", "b|2"],
            "{g}"
        );
    }
}

#[test]
fn min_and_max_keep_the_first_of_equal_keys_and_max_by_the_last() {
    let q = |v: &str, f: &str| {
        rows(&format!(
            "SELECT {f}(c COLLATE utf8_lcase) FROM VALUES {v} t(c)"
        ))
    };
    for f in ["max", "min"] {
        assert_eq!(q("('a'),('A')", f), ["a"], "{f}");
        assert_eq!(q("('A'),('a')", f), ["A"], "{f}");
    }
    assert_eq!(q("('b'),('A'),('B'),('a')", "max"), ["b"]);
    assert_eq!(q("('b'),('A'),('B'),('a')", "min"), ["A"]);
    assert_eq!(
        rows(
            "SELECT max(c COLLATE utf8_binary_rtrim), min(c COLLATE utf8_binary_rtrim) FROM VALUES ('a '),('a') t(c)"
        ),
        ["a |a "]
    );
    assert_eq!(
        rows(&format!("SELECT min_by(x, c), max_by(x, c) FROM {T}")),
        ["3|4"]
    );
    assert_eq!(
        rows(&format!("SELECT max(c) FILTER (WHERE x > 1) FROM {T}")),
        ["B"]
    );
}

#[test]
fn distinct_aggregates_count_keys() {
    assert_eq!(
        rows(
            "SELECT count(DISTINCT c COLLATE utf8_lcase) FROM VALUES ('a'),('A'),('b'),(NULL) t(c)"
        ),
        ["2"]
    );
    assert_eq!(
        rows(&format!("SELECT count(DISTINCT c, x) FROM {T}")),
        ["4"]
    );
    assert_eq!(
        rows(&format!(
            "SELECT sum(DISTINCT x), count(DISTINCT c) FROM {T}"
        )),
        ["10|2"]
    );
    assert_eq!(
        rows(&format!("SELECT approx_count_distinct(c) FROM {T}")),
        ["2"]
    );
    assert_eq!(
        rows(&format!("SELECT count(DISTINCT array(c)) FROM {T}")),
        ["2"]
    );
}

/// `DISTINCT` over a collated value dedupes the whole argument tuple, so `max_by`/`min_by` keep
/// their ordering argument and the row each tuple's representative comes from (Spark 4.2.0,
/// krishiv-internal `research/spark/collated-distinct-tuple/`).
#[test]
fn distinct_max_by_over_a_collated_value_keeps_its_ordering() {
    for (q, want) in [
        // (key a, 1) and (key a, 5) are different tuples: the max keeps the row with 5.
        (
            "SELECT max_by(DISTINCT c COLLATE utf8_lcase, x) FROM VALUES ('a',1),('A',5) t(c,x)",
            ["A"].as_slice(),
        ),
        (
            "SELECT max_by(DISTINCT c COLLATE utf8_lcase, x) FROM VALUES ('A',5),('a',1) t(c,x)",
            &["A"],
        ),
        // The plain column orders by bytes and is part of the tuple: 'a' > 'A' either way.
        (
            "SELECT max_by(DISTINCT c COLLATE utf8_lcase, c) FROM VALUES ('A'),('a') t(c)",
            &["a"],
        ),
        (
            "SELECT max_by(DISTINCT c COLLATE utf8_lcase, c) FROM VALUES ('a'),('A') t(c)",
            &["a"],
        ),
        (
            "SELECT min_by(DISTINCT c COLLATE utf8_lcase, x) FROM VALUES ('a',1),('b',2),('B',2) t(c,x)",
            &["a"],
        ),
        // An argument over a grouping key.
        (
            "SELECT k, max_by(DISTINCT c COLLATE utf8_lcase, x + k) FROM VALUES (1,'a',1),(1,'b',2) \
             t(k,c,x) GROUP BY k",
            &["1|b"],
        ),
        (
            "SELECT max_by(DISTINCT c COLLATE utf8_lcase, x) FROM VALUES ('a',NULL),('A',NULL),('b',1) t(c,x)",
            &["b"],
        ),
        (
            "SELECT max_by(DISTINCT c COLLATE utf8_lcase, d COLLATE utf8_lcase) FROM \
             VALUES ('a','x'),('A','X'),('b','Y') t(c,d)",
            &["b"],
        ),
        // The grouping column keeps its attribute through the rewrite, so an ORDER BY over it resolves.
        (
            "SELECT k, max_by(DISTINCT c COLLATE utf8_lcase, x) FROM VALUES (1,'a',1),(1,'b',2),(2,'c',5) \
             t(k,c,x) GROUP BY k ORDER BY k",
            &["1|b", "2|c"],
        ),
        (
            "SELECT k, lower(listagg(DISTINCT c COLLATE utf8_lcase)) FROM VALUES (1,'a'),(1,'A'),(2,'c') \
             t(k,c) GROUP BY k ORDER BY k",
            &["1|a", "2|c"],
        ),
    ] {
        assert_eq!(rows(q), want, "{q}");
    }
}

#[test]
fn listagg_orders_and_deduplicates_by_key() {
    assert_eq!(
        rows("SELECT lower(listagg(DISTINCT c COLLATE utf8_lcase)) FROM VALUES ('b'),('a'),('A'),('B') t(c)")
            .iter()
            .map(|s| {
                let mut v: Vec<char> = s.chars().collect();
                v.sort_unstable();
                v.into_iter().collect::<String>()
            })
            .collect::<Vec<_>>(),
        ["ab"]
    );
    assert_eq!(
        rows(
            "SELECT lower(listagg(c)  WITHIN GROUP (ORDER BY c COLLATE utf8_lcase)) FROM VALUES ('b'),('a'),('A'),('B') t(c)"
        ),
        ["aabb"]
    );
    // The DISTINCT form orders by key too (Spark 4.2.0: `aB`, bytes would give `Ba`).
    assert_eq!(
        rows(
            "SELECT listagg(DISTINCT c) WITHIN GROUP (ORDER BY c) FROM (SELECT c COLLATE utf8_lcase c FROM VALUES ('a'),('B') t(c))"
        ),
        ["aB"]
    );
}

#[test]
fn collect_set_refuses_a_collated_string_as_spark() {
    let s = Session::new().unwrap();
    let e = rows_in(&s, &format!("SELECT collect_set(c) FROM {T}")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::DatatypeMismatchUnsupportedInputType
    );
}

#[test]
fn sorts_and_windows_use_the_key() {
    assert_eq!(
        rows(&format!(
            "SELECT x, rank() OVER (ORDER BY c) FROM {T} ORDER BY x"
        )),
        ["1|3", "2|1", "3|1", "4|3"]
    );
    assert_eq!(
        rows(&format!(
            "SELECT x, row_number() OVER (PARTITION BY c ORDER BY x) FROM {T} ORDER BY x"
        )),
        ["1|1", "2|1", "3|2", "4|2"]
    );
    assert_eq!(
        rows(&format!(
            "SELECT x, max(c) OVER (ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM {T} ORDER BY x"
        )),
        ["1|b", "2|b", "3|b", "4|b"]
    );
    assert_eq!(
        rows("SELECT c, row_number() OVER (ORDER BY c) r FROM (SELECT c COLLATE utf8_lcase_rtrim c FROM VALUES ('A '),('a'),('b') t(c)) ORDER BY r")
            .last()
            .cloned(),
        Some("b|3".to_owned())
    );
}

#[test]
fn joins_and_set_operations_compare_keys() {
    let l = "(SELECT c COLLATE utf8_lcase c, 'l' s FROM VALUES ('a'),('B') t(c))";
    let r = "(SELECT c COLLATE utf8_lcase c, 'r' t FROM VALUES ('A'),('b'),('a') t(c))";
    assert_eq!(
        sorted(&format!("SELECT * FROM {l} a JOIN {r} b USING (c)")),
        ["B|l|r", "a|l|r", "a|l|r"]
    );
    assert_eq!(
        sorted(&format!("SELECT * FROM {l} a NATURAL JOIN {r} b")),
        ["B|l|r", "a|l|r", "a|l|r"]
    );
    let v = |list: &str| format!("SELECT c COLLATE utf8_lcase FROM VALUES {list} t(c)");
    let count = |sql: String| rows(&format!("SELECT count(*) FROM ({sql})"));
    assert_eq!(
        count(format!("{} UNION {}", v("('a'),('A')"), v("('A'),('b')"))),
        ["2"]
    );
    assert_eq!(
        count(format!("{} INTERSECT {}", v("('a'),('b')"), v("('A')"))),
        ["1"]
    );
    assert_eq!(
        count(format!("{} EXCEPT {}", v("('a'),('b')"), v("('A')"))),
        ["1"]
    );
    assert_eq!(
        count(format!(
            "{} INTERSECT ALL {}",
            v("('a'),('A'),('b')"),
            v("('A'),('a')")
        )),
        ["2"]
    );
    assert_eq!(
        count(format!(
            "{} EXCEPT ALL {}",
            v("('a'),('A'),('b')"),
            v("('A')")
        )),
        ["2"]
    );
}

/// Operands of one collated type (columns, no literal to coerce) pick by their keys in the
/// analyzer's own rewrite: the earlier operand on a tie, NULLs skipped, two to four operands, and
/// `nullif` compares keys. Expected values from a Spark 4.2.0 run.
#[test]
fn columns_of_one_collated_type_pick_by_key() {
    let v = "(SELECT x, a COLLATE utf8_lcase a, b COLLATE utf8_lcase b, c COLLATE utf8_lcase c, \
             d COLLATE utf8_lcase d, r1 COLLATE utf8_binary_rtrim r1, r2 COLLATE utf8_binary_rtrim r2 \
             FROM VALUES (1, 'a', 'A', 'B', NULL, 'a ', 'a'), (2, 'Z', NULL, 'y', 'm', 'b', 'a  '), \
             (3, NULL, 'q', 'Q', 'q', NULL, 'c'), (4, 'b', 'B', 'a', 'A', 'x', 'x ') \
             AS t(x, a, b, c, d, r1, r2))";
    assert_eq!(
        rows(&format!(
            "SELECT greatest(a, b), least(a, b), greatest(a, b, c), least(a, b, c, d), \
             greatest(a, b, c, d), nullif(a, b), nullif(r1, r2), greatest(r1, r2), least(r1, r2), \
             typeof(least(a, b, c)) FROM {v} ORDER BY x"
        )),
        [
            "a|a|B|a|B|NULL|NULL|a |a |string collate UTF8_LCASE",
            "Z|Z|Z|m|Z|Z|b|b|a  |string collate UTF8_LCASE",
            "q|q|q|q|q|NULL|NULL|c|c|string collate UTF8_LCASE",
            "b|b|b|a|b|NULL|NULL|x|x|string collate UTF8_LCASE",
        ]
    );
}

#[test]
fn scalars_pick_by_key_and_keep_the_first_of_equals() {
    assert_eq!(
        rows(
            "SELECT greatest('a' COLLATE utf8_lcase, 'A'), greatest('A' COLLATE utf8_lcase, 'a'), least('a' COLLATE utf8_lcase, 'A'), least('A' COLLATE utf8_lcase, 'a')"
        ),
        ["a|A|a|A"]
    );
    assert_eq!(
        rows(&format!("SELECT greatest(c, 'B', 'a') FROM {T} ORDER BY x")),
        ["b", "B", "B", "B"]
    );
    assert_eq!(
        rows(
            "SELECT typeof(greatest('a' COLLATE utf8_lcase, 'A')), typeof(nullif('a' COLLATE utf8_lcase, 'A'))"
        ),
        ["string collate UTF8_LCASE|string collate UTF8_LCASE"]
    );
    assert_eq!(
        rows(
            "SELECT nullif('a' COLLATE utf8_lcase, 'A'), nullif('a' COLLATE utf8_lcase, 'b'), nullif('a ' COLLATE utf8_binary_rtrim, 'a')"
        ),
        ["NULL|a|NULL"]
    );
    assert_eq!(
        rows(
            "SELECT equal_null('a' COLLATE utf8_lcase, 'A'), equal_null(NULL COLLATE utf8_lcase, 'A'), equal_null(NULL COLLATE utf8_lcase, NULL)"
        ),
        ["true|false|true"]
    );
}

#[test]
fn between_coerces_each_half_on_its_own() {
    assert_eq!(
        rows("SELECT 'b' BETWEEN 'A' COLLATE utf8_binary AND 'C' COLLATE utf8_lcase"),
        ["true"]
    );
    assert_eq!(
        rows(
            "SELECT c BETWEEN 'A' COLLATE utf8_binary AND 'c' FROM (SELECT 'B' COLLATE utf8_lcase c)"
        ),
        ["true"]
    );
    assert_eq!(
        rows(
            "SELECT c BETWEEN 'a' AND 'C' COLLATE utf8_binary FROM (SELECT 'B' COLLATE utf8_lcase c)"
        ),
        ["true"]
    );
    let s = Session::new().unwrap();
    let e = rows_in(
        &s,
        "SELECT 'b' COLLATE utf8_lcase BETWEEN 'A' COLLATE utf8_binary AND 'c'",
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::CollationMismatchExplicit);
}

#[test]
fn nested_values_group_and_compare_by_key() {
    assert_eq!(
        rows("SELECT count(*) FROM VALUES ('a'),('A') t(c) GROUP BY array(c COLLATE utf8_lcase)"),
        ["2"]
    );
    assert_eq!(
        rows(
            "SELECT array(c COLLATE utf8_lcase) = array('A'), struct(c COLLATE utf8_lcase) = struct('A') FROM VALUES ('a') t(c)"
        ),
        ["true|true"]
    );
}

#[test]
fn map_lookups_compare_keys() {
    assert_eq!(
        rows(
            "SELECT map('a' COLLATE utf8_lcase, 1)['A' COLLATE utf8_lcase], element_at(map('a' COLLATE utf8_lcase, 1), 'A' COLLATE utf8_lcase), map_contains_key(map('a' COLLATE utf8_lcase, 1), 'A' COLLATE utf8_lcase)"
        ),
        ["1|1|true"]
    );
    assert_eq!(
        rows(
            "SELECT map(c COLLATE utf8_binary_rtrim, x)['A  ' COLLATE utf8_binary_rtrim] FROM VALUES ('A',1) t(c,x)"
        ),
        ["1"]
    );
}

#[test]
fn user_visible_hashes_stay_on_the_raw_bytes() {
    assert_eq!(
        rows(
            "SELECT hash(c COLLATE utf8_lcase), xxhash64(c COLLATE utf8_lcase) FROM VALUES ('a') t(c)"
        ),
        ["1485273170|-8582455328737087284"]
    );
}

/// Spark's bucketing refuses a collated column (`INVALID_BUCKET_COLUMN_DATA_TYPE`), so no
/// bucketed write ever hashes one.
#[test]
fn distribute_by_a_collated_key_runs() {
    assert_eq!(
        sorted(&format!("SELECT x FROM {T} DISTRIBUTE BY c")),
        ["1", "2", "3", "4"]
    );
}

/// A comparison on a collated column never prunes a row group by the bytes of its statistics.
#[test]
fn a_parquet_row_group_holding_a_match_is_kept() {
    let s = Session::new().unwrap();
    for sql in [
        "create table p1(c string collate utf8_lcase, n int) using parquet",
        "insert into p1 values('a', 1), ('b', 2)",
    ] {
        rows_in(&s, sql).unwrap();
    }
    // The file's minimum is 'a': a byte comparison against 'A' (below it) would skip the group.
    assert_eq!(
        rows_in(&s, "select n from p1 where c = 'A'").unwrap(),
        ["1"]
    );
    assert_eq!(
        rows_in(&s, "select n from p1 where c < 'B' order by n").unwrap(),
        ["1"]
    );
    assert_eq!(
        rows_in(&s, "select n from p1 where c in ('A')").unwrap(),
        ["1"]
    );
}

/// Without `collations-icu` (with it, the keys exist: `collation_analysis.rs`).
#[cfg(not(feature = "collations-icu"))]
#[test]
fn icu_collations_stay_refused_in_every_key_position() {
    let c = "(SELECT 'a' COLLATE unicode_ci AS c, 1 AS x)";
    let s = Session::new().unwrap();
    for sql in [
        format!("SELECT c FROM {c} GROUP BY c"),
        format!("SELECT DISTINCT c FROM {c}"),
        format!("SELECT c FROM {c} ORDER BY c"),
        format!("SELECT count(DISTINCT c) FROM {c}"),
        format!("SELECT max(c) FROM {c}"),
        format!("SELECT mode(c) FROM {c}"),
        format!("SELECT listagg(c) FROM {c}"),
        format!("SELECT approx_count_distinct(c) FROM {c}"),
        format!("SELECT row_number() OVER (PARTITION BY c ORDER BY c) FROM {c}"),
        format!("SELECT c FROM {c} UNION SELECT c FROM {c}"),
        format!("SELECT c FROM {c} INTERSECT SELECT c FROM {c}"),
        format!("SELECT c FROM {c} EXCEPT SELECT c FROM {c}"),
    ] {
        assert_eq!(
            rows_in(&s, &sql).unwrap_err().error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{sql}"
        );
    }
}

/// The refusal names the missing feature (R1-D-8: the Python wheel has no `collations-icu`).
#[cfg(not(feature = "collations-icu"))]
#[test]
fn icu_refusals_name_the_missing_feature() {
    const NO_ICU: &str = "this build has no ICU collations";
    let s = Session::new().unwrap();
    for sql in [
        "SELECT c FROM (SELECT 'a' COLLATE unicode_ci AS c) ORDER BY c",
        "SELECT upper('a' COLLATE de)",
    ] {
        let msg = rows_in(&s, sql).unwrap_err().to_string();
        assert!(msg.contains(NO_ICU), "{sql}: {msg}");
    }
    // A non-ICU refusal does not mention it.
    let msg = rows_in(
        &s,
        "SELECT mode(c) FROM (SELECT 'a' COLLATE utf8_lcase AS c)",
    );
    if let Err(e) = msg {
        assert!(!e.to_string().contains(NO_ICU));
    }
}

/// `hll_sketch_agg` hashes the collation's sort key in Spark (`HllSketchAgg.update`), so a non-binary collation is
/// refused rather than run on the raw bytes (the `hll.sql` goldens 11 and 12 count 7, not 10). The refusal is
/// `KRISHIV_UNSUPPORTED_FEATURE` (`DEPENDS`), not a type mismatch: Spark accepts the type. Hashing the collation key
/// would lift it.
#[test]
fn hll_sketch_agg_of_a_non_binary_collation_is_refused() {
    let s = Session::new().unwrap();
    for c in ["utf8_lcase", "unicode"] {
        let sql = format!(
            "SELECT hll_sketch_estimate(hll_sketch_agg(c COLLATE {c})) FROM VALUES ('a'),('A'),('b') t(c)"
        );
        assert_eq!(
            rows_in(&s, &sql).unwrap_err().error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{sql}"
        );
    }
}

/// Nested ordering stays refused, and `mode` waits for its by-key form.
#[test]
fn what_has_no_ordering_key_yet_is_refused() {
    let s = Session::new().unwrap();
    for sql in [
        // A running frame's by-key extremum over bytes has no snapshot yet.
        "SELECT max(c) OVER (ORDER BY x) FROM (SELECT 'a' COLLATE utf8_lcase c, 1 x)",
        "SELECT array('a' COLLATE utf8_lcase) x ORDER BY x",
        "SELECT max(array('a' COLLATE utf8_lcase))",
        "SELECT mode(c) FROM (SELECT 'a' COLLATE utf8_lcase c)",
        // Two collated map keys: the duplicate check still compares bytes, where Spark 4.2.0
        // raises `DUPLICATED_MAP_KEY` (and keeps `{'a': 2}` under `LAST_WIN`).
        "SELECT map('a' COLLATE utf8_lcase, 1, 'A' COLLATE utf8_lcase, 2)",
    ] {
        assert_eq!(
            rows_in(&s, sql).unwrap_err().error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{sql}"
        );
    }
}

/// A `DISTINCT` aggregate that keeps its collated values beside another aggregate, or with a
/// filter, has no plan yet: the analyzer refuses it, so the schema fails as the run does (the
/// distinct rewrite would otherwise dedupe the value cast to a plain string, `AaB` for `AB`).
#[test]
fn a_distinct_listagg_beside_another_aggregate_is_refused_at_analysis() {
    let s = Session::new().unwrap();
    for sql in [
        format!("SELECT listagg(DISTINCT c), count(*) FROM {T}"),
        format!("SELECT collect_list(DISTINCT c), max(x) FROM {T}"),
        format!("SELECT listagg(DISTINCT c) FILTER (WHERE x > 1) FROM {T}"),
        format!("SELECT listagg(DISTINCT c), count(DISTINCT x) FROM {T}"),
    ] {
        let schema = block_on(async { s.sql(&sql).await?.schema().await });
        assert_eq!(
            schema.unwrap_err().error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{sql}"
        );
    }
    // Alone it runs.
    assert_eq!(
        rows(&format!("SELECT listagg(DISTINCT c, ',') FROM {T}")).len(),
        1
    );
}

/// A nested collated field whose name needs quoting keys too: the key's type literal is
/// `DataType.sql`, which quotes it, so it parses back.
#[test]
fn a_nested_key_with_a_quoted_field_name_parses() {
    assert_eq!(
        rows(
            "SELECT named_struct('my col', c) = named_struct('my col', 'A') FROM (SELECT 'a' COLLATE utf8_lcase c)"
        ),
        ["true"]
    );
}

/// Spark merges nested collations leaf by leaf, by strength, which is not built: an operand that
/// could win a leaf is refused, never keyed with the other operand's collation.
#[test]
fn nested_operands_that_could_win_a_leaf_are_refused() {
    let s = Session::new().unwrap();
    for sql in [
        // Spark: `COLLATION_MISMATCH.EXPLICIT`.
        "SELECT array('a ' COLLATE utf8_lcase) = array('A' COLLATE utf8_binary_rtrim)",
        // Spark: the explicit `UTF8_BINARY` wins, `false`.
        "SELECT array(c) = array('A' COLLATE utf8_binary) FROM (SELECT 'a' COLLATE utf8_lcase c)",
        // Spark: two implicit collations, `COLLATION_MISMATCH.IMPLICIT`.
        "SELECT array(c) = array(d) FROM (SELECT 'a' COLLATE utf8_lcase c, 'A' d)",
        // Spark gives a scalar subquery implicit strength too: `COLLATION_MISMATCH.IMPLICIT`.
        "SELECT array((SELECT 'A')) = array(c) FROM (SELECT 'a' COLLATE utf8_lcase c)",
    ] {
        assert_eq!(
            rows_in(&s, sql).map_err(|e| e.error_class()),
            Err(ErrorClass::KrishivUnsupportedFeature),
            "{sql}"
        );
    }
}

/// An explicit `UTF8_BINARY` operand makes `greatest`/`least` compare bytes: `a` (0x61) is
/// greater than `B` (0x42).
#[test]
fn greatest_and_least_under_an_explicit_binary_collation_compare_bytes() {
    let q = |f: &str| {
        format!(
            "SELECT {f}(c, 'a' COLLATE UTF8_BINARY) FROM (SELECT 'B' COLLATE UTF8_LCASE AS c) t"
        )
    };
    assert_eq!(rows(&q("greatest")), ["a"]);
    assert_eq!(rows(&q("least")), ["B"]);
}

/// The collation rewrites keep Spark's nullability: `instr`, `locate`, `=` and the `StringPredicate`s
/// (`contains`, `startswith`, `endswith`) are `BinaryExpression`s in Spark, NOT NULL over NOT NULL
/// operands, whatever the collation (Spark 4.2.0/4.3.0 `instr_collated` schemas in
/// `time-precision-goldens.json`; `stringExpressions.scala` `StringPredicate`).
#[test]
fn collated_string_searches_keep_their_operands_nullability() {
    let s = Session::new().unwrap();
    let nullable = |e: &str, from: &str| {
        let sql = format!("SELECT {e} FROM {from}");
        let a = block_on(s.analyze(&sql)).unwrap_or_else(|err| panic!("{sql}: {err}"));
        a.output_schema[0].nullable
    };
    let not_null = "VALUES ('apple') t(name)";
    let maybe_null = "VALUES ('apple'), (NULL) t(name)";
    for e in [
        "instr(name COLLATE UTF8_LCASE, 'PL')",
        "instr(name, 'pl' COLLATE UTF8_LCASE)",
        "locate('PL', name COLLATE UTF8_LCASE)",
        "name COLLATE UTF8_LCASE = 'APPLE'",
        "contains(name COLLATE UTF8_LCASE, 'PL')",
        "startswith(name COLLATE UTF8_LCASE, 'AP')",
        "endswith(name COLLATE UTF8_LCASE, 'LE')",
        "contains(name COLLATE UTF8_LCASE, name)",
    ] {
        assert!(!nullable(e, not_null), "{e} over a NOT NULL column");
        assert!(nullable(e, maybe_null), "{e} over a nullable column");
    }
}

/// A map holding a collated string is no comparison operand: the type check refuses it with the
/// declared types, as Spark 4.2.0 does (never the collation keys' types, never unsupported). Each
/// message is Spark 4.2.0's, without its `; line 1 pos N` suffix.
#[test]
fn comparisons_of_collated_maps_fail_the_type_check_as_spark() {
    let s = Session::new().unwrap();
    let diff = |sql: &str, l: &str, r: &str| {
        format!(
            "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"{sql}\" due to data type mismatch: the left and right operands of the binary operator have incompatible types (\"{l}\" and \"{r}\"). SQLSTATE: 42K09"
        )
    };
    let (lk, k) = ("MAP<STRING COLLATE UTF8_LCASE, INT>", "MAP<STRING, INT>");
    for (sql, want) in [
        (
            "SELECT map('a' COLLATE utf8_lcase, 1) < map('A', 1)",
            diff("(map(collate(a, utf8_lcase), 1) < map(A, 1))", lk, k),
        ),
        (
            "SELECT map('a' COLLATE utf8_lcase, 1) = map('A', 1)",
            diff("(map(collate(a, utf8_lcase), 1) = map(A, 1))", lk, k),
        ),
        (
            "SELECT map('a' COLLATE utf8_lcase, 1) <=> map('A', 1)",
            diff("(map(collate(a, utf8_lcase), 1) <=> map(A, 1))", lk, k),
        ),
        (
            "SELECT map(1, 'a' COLLATE utf8_lcase) = map(1, 'A')",
            diff(
                "(map(1, collate(a, utf8_lcase)) = map(1, A))",
                "MAP<INT, STRING COLLATE UTF8_LCASE>",
                "MAP<INT, STRING>",
            ),
        ),
        (
            "SELECT map('a' COLLATE utf8_lcase, 1) IN (map('A', 1))",
            format!(
                "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"(map(collate(a, utf8_lcase), 1) IN (map(A, 1)))\" due to data type mismatch: Input to `in` should all be the same type, but it's [\"{lk}\", \"{k}\"]. SQLSTATE: 42K09"
            ),
        ),
        (
            "SELECT map('a' COLLATE utf8_lcase, 1) < map('A' COLLATE utf8_lcase, 1)",
            format!(
                "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"(map(collate(a, utf8_lcase), 1) < map(collate(A, utf8_lcase), 1))\" due to data type mismatch: The `<` does not support ordering on type \"{lk}\". SQLSTATE: 42K09"
            ),
        ),
        (
            "SELECT map('a' COLLATE utf8_lcase, 1) IN (map('A' COLLATE utf8_lcase, 1))",
            format!(
                "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"(map(collate(a, utf8_lcase), 1) IN (map(collate(A, utf8_lcase), 1)))\" due to data type mismatch: The `in` does not support ordering on type \"{lk}\". SQLSTATE: 42K09"
            ),
        ),
        // An untyped NULL first takes the map's type, and Spark refuses the ordering all the same.
        (
            "SELECT NULL < map('a' COLLATE utf8_lcase, 1)",
            format!(
                "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"(NULL < map(collate(a, utf8_lcase), 1))\" due to data type mismatch: The `<` does not support ordering on type \"{lk}\". SQLSTATE: 42K09"
            ),
        ),
        (
            "SELECT map('a' COLLATE utf8_lcase, 1) < NULL",
            format!(
                "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"(map(collate(a, utf8_lcase), 1) < NULL)\" due to data type mismatch: The `<` does not support ordering on type \"{lk}\". SQLSTATE: 42K09"
            ),
        ),
        (
            "SELECT NULL IN (map('a' COLLATE utf8_lcase, 1))",
            format!(
                "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"(NULL IN (map(collate(a, utf8_lcase), 1)))\" due to data type mismatch: The `in` does not support ordering on type \"{lk}\". SQLSTATE: 42K09"
            ),
        ),
        (
            "SELECT NULL IN (map('a', 1), map('b', 2))",
            "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"(NULL IN (map(a, 1), map(b, 2)))\" due to data type mismatch: The `in` does not support ordering on type \"MAP<STRING, INT>\". SQLSTATE: 42K09".to_owned(),
        ),
    ] {
        assert_eq!(rows_in(&s, sql).unwrap_err().to_string(), want, "{sql}");
    }
    // The class only: for `=` the message names `==` where Spark's names `=`, and `nullif` shows its call
    // where Spark's shows `(commonexpressionref() = map(A, 1))`, as for maps without collations.
    for (sql, class) in [
        (
            "SELECT map('a' COLLATE utf8_lcase, 1) = map('A' COLLATE utf8_lcase, 1)",
            ErrorClass::DatatypeMismatchInvalidOrderingType,
        ),
        (
            "SELECT map('a' COLLATE utf8_lcase, 1) <=> map('A' COLLATE utf8_lcase, 1)",
            ErrorClass::DatatypeMismatchInvalidOrderingType,
        ),
        (
            "SELECT NULL <=> map('a', 1)",
            ErrorClass::DatatypeMismatchInvalidOrderingType,
        ),
        (
            "SELECT NULL = map('a' COLLATE utf8_lcase, 1)",
            ErrorClass::DatatypeMismatchInvalidOrderingType,
        ),
        (
            "SELECT nullif(map('a' COLLATE utf8_lcase, 1), map('A', 1))",
            ErrorClass::DatatypeMismatchBinaryOpDiffTypes,
        ),
    ] {
        assert_eq!(rows_in(&s, sql).unwrap_err().error_class(), class, "{sql}");
    }
}
