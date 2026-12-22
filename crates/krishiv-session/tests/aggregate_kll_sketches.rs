// SPDX-License-Identifier: Apache-2.0
//! `kll_sketch_agg_*` and `kll_merge_agg_*` with the `kll_sketch_*` scalars through SQL (P3 goldens, sketches unit
//! 2): counts and quantiles do not depend on the partition count, and a bad `k` is Spark's analysis error.
#![forbid(unsafe_code)]

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use futures::executor::block_on;
use krishiv_session::Session;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn cell(b: &RecordBatch, c: usize, row: usize) -> String {
    let a = b.column(c);
    if a.is_null(row) {
        return "NULL".into();
    }
    if let Some(s) = a.as_primitive_opt::<Int64Type>() {
        return s.value(row).to_string();
    }
    if let Some(s) = a.as_primitive_opt::<Float64Type>() {
        return s.value(row).to_string();
    }
    if let Some(s) = a.as_string_opt::<i32>() {
        return s.value(row).to_owned();
    }
    if let Some(s) = a.as_string_view_opt() {
        return s.value(row).to_owned();
    }
    format!("<{}>", a.data_type())
}

fn rows(s: &Session, sql: &str) -> R<Vec<String>> {
    block_on(async {
        let batches = s.sql(sql).await?.collect().await?;
        let mut out = Vec::new();
        for b in &batches {
            for r in 0..b.num_rows() {
                out.push(
                    (0..b.num_columns())
                        .map(|c| cell(b, c, r))
                        .collect::<Vec<_>>()
                        .join("|"),
                );
            }
        }
        out.sort();
        Ok(out)
    })
}

/// Where a statement fails: the analysis error (`sql`) or, past it, the execution error (`collect`).
enum Failure {
    Analysis(String),
    Execution(String),
}

fn failure(s: &Session, sql: &str) -> R<Failure> {
    block_on(async {
        match s.sql(sql).await {
            Err(e) => Ok(Failure::Analysis(e.to_string())),
            Ok(df) => match df.collect().await {
                Err(e) => Ok(Failure::Execution(e.to_string())),
                Ok(_) => Err(format!("{sql} did not fail").into()),
            },
        }
    })
}

/// The class as a whole token: `CLASS` followed by no identifier character (`CLASS_FAMILY` does not match `CLASS`).
fn has_class(message: &str, class: &str) -> bool {
    message.match_indices(class).any(|(at, _)| {
        !message[at + class.len()..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
    })
}

#[test]
fn counts_and_quantiles_do_not_depend_on_partitions() -> R {
    let s = Session::new()?;
    for n in [1_u32, 8] {
        let from = format!("(SELECT /*+ REPARTITION({n}) */ id FROM range(0, 100))");
        let got = rows(
            &s,
            &format!(
                "SELECT kll_sketch_get_n_bigint(kll_sketch_agg_bigint(id)), \
                 kll_sketch_get_quantile_bigint(kll_sketch_agg_bigint(id), CAST(0.0 AS DOUBLE)), \
                 kll_sketch_get_quantile_bigint(kll_sketch_agg_bigint(id), CAST(1.0 AS DOUBLE)) FROM {from}"
            ),
        )?;
        assert_eq!(got, ["100|0|99"]);
        let merged = rows(
            &s,
            &format!(
                "SELECT kll_sketch_get_n_double(kll_merge_agg_double(sk)) FROM \
                 (SELECT kll_sketch_agg_double(CAST(id AS DOUBLE)) AS sk FROM {from} GROUP BY id % 4)"
            ),
        )?;
        assert_eq!(merged, ["100"]);
    }
    Ok(())
}

#[test]
fn nulls_are_skipped_and_an_empty_group_is_the_empty_sketch() -> R {
    let s = Session::new()?;
    let got = rows(
        &s,
        "SELECT kll_sketch_get_n_bigint(kll_sketch_agg_bigint(CAST(NULL AS BIGINT))), \
         kll_sketch_get_n_float(kll_sketch_agg_float(CAST(x AS FLOAT))) \
         FROM VALUES (1), (NULL), (3) AS t(x)",
    )?;
    assert_eq!(got, ["0|2"]);
    let none = rows(
        &s,
        "SELECT kll_sketch_get_n_bigint(kll_merge_agg_bigint(sk)) FROM \
         (SELECT kll_sketch_agg_bigint(id) AS sk FROM range(0, 5)) WHERE false",
    )?;
    assert_eq!(none, ["0"]);
    Ok(())
}

#[test]
fn a_k_out_of_range_is_an_analysis_error() -> R {
    let s = Session::new()?;
    for k in [7, 65_536] {
        match failure(
            &s,
            &format!("SELECT kll_sketch_agg_bigint(id, {k}) FROM range(0, 3)"),
        )? {
            Failure::Analysis(e) => assert!(has_class(&e, "KLL_SKETCH_K_OUT_OF_RANGE"), "{e}"),
            Failure::Execution(e) => panic!("k={k} failed at execution, not analysis: {e}"),
        }
    }
    Ok(())
}

#[test]
fn a_bad_buffer_and_a_rank_outside_zero_one_are_runtime_errors() -> R {
    let s = Session::new()?;
    for (call, class) in [
        (
            "kll_sketch_get_n_bigint(X'616263')",
            "KLL_INVALID_INPUT_SKETCH_BUFFER",
        ),
        (
            "kll_sketch_get_quantile_bigint(kll_sketch_agg_bigint(id), CAST(1.5 AS DOUBLE))",
            "KLL_SKETCH_INVALID_QUANTILE_RANGE",
        ),
    ] {
        match failure(&s, &format!("SELECT {call} FROM range(0, 3)"))? {
            Failure::Execution(e) => assert!(has_class(&e, class), "{call}: {e}"),
            Failure::Analysis(e) => panic!("{call} failed at analysis, not execution: {e}"),
        }
    }
    Ok(())
}

/// The `K` line of a sketch's text and its item count, for the aggregate in `agg` over `range(0, 100)`.
fn k_and_n(s: &Session, agg: &str) -> R<Vec<String>> {
    rows(
        s,
        &format!(
            "SELECT regexp_extract(kll_sketch_to_string_bigint(sk), 'K +: (\\\\d+)', 1), \
             kll_sketch_get_n_bigint(sk) FROM (SELECT {agg} AS sk FROM range(0, 100))"
        ),
    )
}

#[test]
fn a_folded_constant_k_lowers_like_its_literal() -> R {
    let s = Session::new()?;
    // `50 + 50` folds to 100, not the default 200: both the size and the count are asserted.
    assert_eq!(
        k_and_n(&s, "kll_sketch_agg_bigint(id, 50 + 50)")?,
        ["100|100"]
    );
    Ok(())
}

/// Spark 4.3.0: the empty sketch's text prints `NaN` for both extremes, for every element type.
#[test]
fn an_empty_sketch_prints_nan_extremes() -> R {
    let s = Session::new()?;
    for (sql, title, updatable) in [
        (
            "SELECT kll_sketch_to_string_bigint(kll_sketch_agg_bigint(id)) FROM range(5) WHERE id > 10",
            "KllKllLongsSketch",
            1644,
        ),
        (
            "SELECT kll_sketch_to_string_double(kll_sketch_agg_double(CAST(id AS DOUBLE))) FROM range(5) WHERE id > 10",
            "KllKllDoublesSketch",
            1644,
        ),
        (
            "SELECT kll_sketch_to_string_float(kll_sketch_agg_float(CAST(id AS FLOAT))) FROM range(5) WHERE id > 10",
            "KllKllFloatsSketch",
            836,
        ),
    ] {
        let text = block_on(async {
            let batches = s.sql(sql).await?.collect().await?;
            Ok::<_, krishiv_common::error::KrishivError>(cell(&batches[0], 0, 0))
        })?;
        assert!(text.contains(&format!("### {title} Summary:")), "{text}");
        assert!(text.contains("   Min Item               : NaN\n"), "{text}");
        assert!(text.contains("   Max Item               : NaN\n"), "{text}");
        assert!(
            text.contains(&format!("   Updatable Storage Bytes: {updatable}\n")),
            "{text}"
        );
        assert!(text.contains("   Compact Storage Bytes  : 8\n"), "{text}");
    }
    Ok(())
}

/// A foldable `k` of `kll_merge_agg_*` (an expression, not a literal) reaches the executor as its literal.
#[test]
fn a_folded_k_of_a_merge_aggregate_runs() -> R {
    let s = Session::new()?;
    let got = rows(
        &s,
        "SELECT regexp_extract(kll_sketch_to_string_bigint(m), 'K +: (\\\\d+)', 1), kll_sketch_get_n_bigint(m) FROM \
         (SELECT kll_merge_agg_bigint(sk, length('12345678')) AS m FROM \
          (SELECT kll_sketch_agg_bigint(id) AS sk FROM range(0, 5)))",
    )?;
    // The folded 8, not the input's 200.
    assert_eq!(got, ["8|5"]);
    Ok(())
}

/// A merge with no explicit `k` over only empty sketches keeps the input's `k`, as `update` does.
#[test]
fn an_empty_input_sketch_keeps_its_k_through_a_merge() -> R {
    let s = Session::new()?;
    let got = rows(
        &s,
        "SELECT CAST(kll_sketch_to_string_bigint(kll_merge_agg_bigint(sk)) LIKE '%K                      : 100%' AS STRING) FROM \
         (SELECT kll_sketch_agg_bigint(id, 100) AS sk FROM range(5) WHERE id > 10)",
    )?;
    assert_eq!(got, ["true"]);
    Ok(())
}
