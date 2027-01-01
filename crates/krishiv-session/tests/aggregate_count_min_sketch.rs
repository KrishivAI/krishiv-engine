// SPDX-License-Identifier: Apache-2.0
//! `count_min_sketch` through SQL against what Spark 4.3.0 answered
//! (`tests/spark-golden/functions/count_min_sketch/`): the serialized sketch byte for byte over every input type,
//! the constants' checks with their error classes, and partial states merged across partitions.
#![forbid(unsafe_code)]

use std::fmt::Write as _;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use futures::executor::block_on;
use krishiv_session::Session;
use serde_json::Value;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

const FIXTURE: &str =
    include_str!("../../../tests/spark-golden/functions/count_min_sketch/fixture.json");

fn cell(a: &dyn Array, row: usize) -> String {
    if a.is_null(row) {
        return "None".into();
    }
    if let Some(s) = a.as_string_opt::<i32>() {
        return s.value(row).to_owned();
    }
    if let Some(s) = a.as_string_view_opt() {
        return s.value(row).to_owned();
    }
    if let Some(s) = a.as_primitive_opt::<Int32Type>() {
        return s.value(row).to_string();
    }
    if let Some(s) = a.as_primitive_opt::<Int64Type>() {
        return s.value(row).to_string();
    }
    format!("<{}>", a.data_type())
}

/// The column names and rows, or the error's text.
fn run(s: &Session, sql: &str) -> Result<(Vec<String>, Vec<String>), String> {
    block_on(async {
        let frame = s.sql(sql).await.map_err(|e| e.to_string())?;
        let batches = frame.collect().await.map_err(|e| e.to_string())?;
        let names = batches.first().map_or_else(Vec::new, |b| {
            b.schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect()
        });
        let mut rows = Vec::new();
        for b in &batches {
            for r in 0..b.num_rows() {
                rows.push(
                    b.columns()
                        .iter()
                        .map(|c| cell(c.as_ref(), r))
                        .collect::<Vec<_>>()
                        .join("|"),
                );
            }
        }
        Ok((names, rows))
    })
}

fn strings(v: &Value) -> Vec<String> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|s| s.as_str().map(str::to_owned))
        .collect()
}

#[test]
fn every_statement_answers_as_spark() -> R {
    let s = Session::new()?;
    let fixture: Value = serde_json::from_str(FIXTURE)?;
    let cases = fixture["cases"].as_array().ok_or("no cases")?;
    let mut wrong = String::new();
    for case in cases {
        let sql = case["sql"].as_str().ok_or("no sql")?;
        let got = run(&s, sql);
        if let Some(class) = case["error"].as_str() {
            let state = case["sqlstate"].as_str().ok_or("no sqlstate")?;
            match got {
                Err(e)
                    if e.contains(&format!("[{class}]"))
                        && e.contains(&format!("SQLSTATE: {state}")) => {}
                other => writeln!(wrong, "{sql}\n  want {class} {state}\n  got {other:?}")?,
            }
        } else {
            let want = (strings(&case["columns"]), strings(&case["rows"]));
            if got.as_ref() != Ok(&want) {
                writeln!(wrong, "{sql}\n  want {want:?}\n  got {got:?}")?;
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong}");
    Ok(())
}

/// Spark's serialization: version (4 bytes), total count (8), depth (4), width (4), then the counters, so the
/// header says what the sketch of `n` values at `eps = 0.1`, `confidence = 0.9` must hold:
/// depth `ceil(-ln(1 - 0.9) / ln 2) = 4`, width `ceil(2 / 0.1) = 20`.
fn header(hex: &str) -> (u64, u32, u32) {
    let at = |from: usize, len: usize| {
        u64::from_str_radix(&hex[from..from + len], 16).unwrap_or(u64::MAX)
    };
    (
        at(8, 16),
        u32::try_from(at(24, 8)).unwrap_or(u32::MAX),
        u32::try_from(at(32, 8)).unwrap_or(u32::MAX),
    )
}

#[test]
fn the_sketch_does_not_depend_on_partitions_or_batches() -> R {
    let s = Session::new()?;
    let q = |partitions: u32| {
        format!(
            "SELECT id % 7 AS g, hex(count_min_sketch(id % 100, 0.1d, 0.9d, 1)) AS h \
             FROM range(0, 20000, 1, {partitions}) GROUP BY id % 7 ORDER BY g"
        )
    };
    let one = run(&s, &q(1))?.1;
    assert_eq!(one.len(), 7);
    // Each group holds the rows of its residue: 0..20000 has 2858 of residue 0 and 2857 of the others.
    for (g, row) in one.iter().enumerate() {
        let (group, hex) = row.split_once('|').ok_or("no hex")?;
        assert_eq!(group, g.to_string());
        let want = if g == 0 { 2858 } else { 2857 };
        assert_eq!(header(hex), (want, 4, 20), "group {g}");
    }
    assert_eq!(run(&s, &q(8))?.1, one);
    Ok(())
}

#[test]
fn a_collated_value_is_spark_s_type_mismatch() -> R {
    let s = Session::new()?;
    let got = run(
        &s,
        "SELECT count_min_sketch('a' COLLATE UTF8_LCASE, 0.5d, 0.5d, 1)",
    );
    assert!(
        matches!(&got, Err(e) if e.contains("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")),
        "{got:?}"
    );
    Ok(())
}

#[test]
fn a_sketch_past_what_a_binary_holds_or_with_empty_rows_is_refused() -> R {
    let s = Session::new()?;
    for (sql, why) in [
        (
            "SELECT count_min_sketch(id, 1e-12d, 0.5d, 1) FROM range(3)",
            "more than 2 GiB",
        ),
        (
            "SELECT count_min_sketch(id, double('Infinity'), 0.5d, 1) FROM range(3)",
            "infinite or NaN eps",
        ),
        (
            "SELECT count_min_sketch(id, double('NaN'), 0.5d, 1) FROM range(3)",
            "infinite or NaN eps",
        ),
        (
            "SELECT count_min_sketch(id, 0.5d, 0.5d, 1) OVER (ORDER BY id) FROM range(3)",
            "the window aggregate count_min_sketch",
        ),
    ] {
        let got = run(&s, sql);
        assert!(
            matches!(&got, Err(e) if e.contains("KRISHIV_UNSUPPORTED_FEATURE") && e.contains(why)),
            "{sql}: {got:?}"
        );
    }
    Ok(())
}

/// A global aggregate whose one group no value reaches (no rows, or only NULLs) still builds its whole sketch for
/// the output, so the sketch is reserved: past the memory limit the query fails instead of allocating it.
#[test]
fn an_untouched_sketch_past_the_memory_limit_is_refused() -> R {
    let s = Session::builder()
        .config("krishiv.memory.limit", "64m")
        .build()?;
    // `eps = 1e-8` is a 1.6 GB sketch, which fits no 64 MiB pool; so does the same on eight drivers that get no row, where
    // the merge of their states reserves what it builds before building it.
    for rows in [
        "SELECT id FROM range(0)",
        "SELECT CAST(NULL AS BIGINT) AS id FROM range(10)",
        "SELECT id FROM range(0, 80, 1, 8) WHERE id < 0",
    ] {
        let error = run(
            &s,
            &format!("SELECT count_min_sketch(id, 1e-8d, 0.5d, 1) FROM ({rows})"),
        )
        .expect_err("past the limit");
        assert!(
            error.contains("UNABLE_TO_ACQUIRE_MEMORY"),
            "{rows}: {error}"
        );
    }
    // A small one over the same inputs is the empty sketch: eps 0.5 is width 4 and confidence 0.5 depth 1, so its
    // version 1 form is 20 header bytes, 1 coefficient and 4 counters of 8 bytes each.
    let (_, got) = run(
        &s,
        "SELECT length(count_min_sketch(id, 0.5d, 0.5d, 1)) FROM range(0)",
    )?;
    assert_eq!(got, vec!["60".to_owned()]);
    Ok(())
}

/// Sketches of 1.6 MB each, one a driver (eps 1e-5), merge under a tight limit as they do under none: the merge reserves what it
/// builds, and a retry after the pool granted more counts that grant.
#[test]
fn a_merge_of_many_drivers_under_a_tight_limit_gives_the_one_driver_sketch() -> R {
    let query = |parts: u32| {
        format!(
            "SELECT sha2(count_min_sketch(id, 1e-5d, 0.5d, 1), 256) FROM range(0, 4000, 1, {parts})"
        )
    };
    let (_, whole) = run(&Session::builder().build()?, &query(1))?;
    // Spark 4.2.0 gives this digest for one and for eight partitions alike.
    assert_eq!(
        whole,
        vec!["71bd72ee2b317590720bbb51070c782e54fe30b5b1e4349ac2dad9e143a06048".to_owned()]
    );
    let tight = Session::builder()
        .config("krishiv.memory.limit", "24m")
        .build()?;
    let (_, merged) = run(&tight, &query(8))?;
    assert_eq!(merged, whole);
    Ok(())
}

/// The result of a sketch that counted a value is written beside its counters, so a limit that holds one of the two but
/// not both refuses it; the sketch of no value has no counters and passes (eps 1e-6 is a 16 MB sketch).
#[test]
fn a_counted_sketch_needs_memory_for_its_output_too() -> R {
    let query = |rows: &str| {
        format!("SELECT length(count_min_sketch(id, 1e-6d, 0.5d, 1)) FROM range(0, {rows}, 1, 1)")
    };
    let limited = |limit: &str| {
        Session::builder()
            .config("krishiv.memory.limit", limit)
            .build()
    };
    // 20 header bytes, 1 coefficient and 2,000,000 counters of 8 bytes each.
    let whole = vec!["16000028".to_owned()];
    assert_eq!(run(&limited("24m")?, &query("0"))?.1, whole);
    let error = run(&limited("24m")?, &query("1")).expect_err("two matrices past the limit");
    assert!(error.contains("UNABLE_TO_ACQUIRE_MEMORY"), "{error}");
    assert_eq!(run(&limited("64m")?, &query("1"))?.1, whole);
    Ok(())
}

/// A grouped aggregate reserves the same second copy where it writes a sketch (eps 1e-6 is a 16 MB one, 2e-7 an 80 MB
/// one): a limit that holds the group's counters but not their copy refuses it.
#[test]
fn a_large_sketch_of_one_group_needs_memory_for_its_output_too() -> R {
    let query = |eps: &str| {
        format!(
            "SELECT g, length(count_min_sketch(id, {eps}, 0.5d, 1)) \
             FROM (SELECT id, id DIV 1000 AS g FROM range(0, 1, 1, 1)) GROUP BY g"
        )
    };
    let limited = |limit: &str| {
        Session::builder()
            .config("krishiv.memory.limit", limit)
            .build()
    };
    for (eps, tight, enough, whole) in [
        ("1e-6d", "24m", "128m", "0|16000028"),
        ("2e-7d", "128m", "600m", "0|80000028"),
    ] {
        let error =
            run(&limited(tight)?, &query(eps)).expect_err("the counters fit, their copy does not");
        assert!(error.contains("UNABLE_TO_ACQUIRE_MEMORY"), "{error}");
        assert_eq!(run(&limited(enough)?, &query(eps))?.1, [whole]);
    }
    Ok(())
}
