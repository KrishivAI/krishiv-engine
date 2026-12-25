// SPDX-License-Identifier: Apache-2.0
//! `tuple_sketch_agg_*`, `tuple_union_agg_*` and `tuple_intersection_agg_*` through SQL (P3 goldens, sketches unit 3):
//! estimates and summaries do not depend on the partition count, empty groups give the empty sketch, and bad constants
//! are Spark's analysis errors.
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

/// The class as a whole token: `CLASS_FAMILY` does not contain `CLASS`.
fn has_class(message: &str, class: &str) -> bool {
    message.match_indices(class).any(|(at, _)| {
        !message[at + class.len()..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
    })
}

#[test]
fn estimates_and_summaries_do_not_depend_on_partitions() -> R {
    let s = Session::new()?;
    for n in [1_u32, 8] {
        let from = format!("(SELECT /*+ REPARTITION({n}) */ id FROM range(0, 100))");
        let got = rows(
            &s,
            &format!(
                "SELECT tuple_sketch_estimate_double(tuple_sketch_agg_double(id % 10, CAST(1 AS DOUBLE))), \
                 tuple_sketch_summary_double(tuple_sketch_agg_double(id % 10, CAST(1 AS DOUBLE)), 'sum'), \
                 tuple_sketch_summary_integer(tuple_sketch_agg_integer(id % 10, 2, 12, 'max'), 'max') FROM {from}"
            ),
        )?;
        assert_eq!(got, ["10|100|2"]);
        let merged = rows(
            &s,
            &format!(
                "SELECT tuple_sketch_estimate_double(tuple_union_agg_double(sk)), \
                 tuple_sketch_summary_double(tuple_union_agg_double(sk), 'sum') FROM \
                 (SELECT tuple_sketch_agg_double(id, CAST(1 AS DOUBLE)) AS sk FROM {from} GROUP BY id % 4)"
            ),
        )?;
        assert_eq!(merged, ["100|100"]);
    }
    Ok(())
}

#[test]
fn intersection_keeps_the_shared_keys_and_an_empty_group_is_the_empty_sketch() -> R {
    let s = Session::new()?;
    let got = rows(
        &s,
        "SELECT tuple_sketch_estimate_double(tuple_intersection_agg_double(sk)) FROM \
         (SELECT tuple_sketch_agg_double(id, CAST(1 AS DOUBLE)) AS sk FROM range(0, 10) \
          UNION ALL SELECT tuple_sketch_agg_double(id, CAST(1 AS DOUBLE)) FROM range(0, 4))",
    )?;
    assert_eq!(got, ["4"]);
    let none = rows(
        &s,
        "SELECT tuple_sketch_estimate_double(tuple_intersection_agg_integer(sk)), \
         tuple_sketch_estimate_double(tuple_union_agg_integer(sk)) FROM \
         (SELECT tuple_sketch_agg_integer(id, 1) AS sk FROM range(0, 5)) WHERE false",
    )?;
    assert_eq!(none, ["0|0"]);
    let skipped = rows(
        &s,
        "SELECT tuple_sketch_estimate_double(tuple_sketch_agg_double(k, v)) \
         FROM VALUES (1, 1.0D), (NULL, 2.0D), (3, CAST(NULL AS DOUBLE)) AS t(k, v)",
    )?;
    assert_eq!(skipped, ["1"]);
    Ok(())
}

#[test]
fn bad_constants_are_analysis_errors() -> R {
    let s = Session::new()?;
    for (call, class) in [
        (
            "tuple_sketch_agg_double(id, 1.0D, 3)",
            "SKETCH_INVALID_LG_NOM_ENTRIES",
        ),
        (
            "tuple_sketch_agg_double(id, 1.0D, 12, 'median')",
            "TUPLE_INVALID_SKETCH_MODE",
        ),
        (
            "tuple_sketch_agg_double(id, 1.0D, CAST(NULL AS INT))",
            "UNEXPECTED_NULL",
        ),
    ] {
        match failure(&s, &format!("SELECT {call} FROM range(0, 3)"))? {
            Failure::Analysis(e) => assert!(has_class(&e, class), "{call}: {e}"),
            Failure::Execution(e) => panic!("{call} failed at execution, not analysis: {e}"),
        }
    }
    Ok(())
}

#[test]
fn a_bad_buffer_and_a_theta_buffer_are_runtime_errors() -> R {
    let s = Session::new()?;
    for (call, class) in [
        (
            "tuple_sketch_estimate_double(X'616263')",
            "TUPLE_INVALID_INPUT_SKETCH_BUFFER",
        ),
        (
            "tuple_sketch_estimate_double(theta_sketch_agg(id))",
            "TUPLE_INVALID_INPUT_SKETCH_BUFFER_FAMILY",
        ),
    ] {
        match failure(&s, &format!("SELECT {call} FROM range(0, 3)"))? {
            Failure::Execution(e) => assert!(has_class(&e, class), "{call}: {e}"),
            Failure::Analysis(e) => panic!("{call} failed at analysis, not execution: {e}"),
        }
    }
    Ok(())
}

#[test]
fn folded_constant_size_and_mode_lower_like_their_literals() -> R {
    let s = Session::new()?;
    let folded = rows(
        &s,
        "SELECT tuple_sketch_summary_integer(tuple_sketch_agg_integer(id % 10, 2, 6 + 6, concat('m', 'ax')), 'max') \
         FROM range(0, 100)",
    )?;
    let literal = rows(
        &s,
        "SELECT tuple_sketch_summary_integer(tuple_sketch_agg_integer(id % 10, 2, 12, 'max'), 'max') \
         FROM range(0, 100)",
    )?;
    assert_eq!(folded, literal);
    // Each key carries the summary 2 and `max` keeps it: an oracle independent of both paths.
    assert_eq!(folded, ["2"]);
    assert_eq!(literal, ["2"]);
    // A string size is cast to `INT` as the rule's check does.
    let text = rows(
        &s,
        "SELECT tuple_sketch_summary_integer(tuple_sketch_agg_integer(id % 10, 2, concat('1', '2'), 'max'), 'max') \
         FROM range(0, 100)",
    )?;
    assert_eq!(text, ["2"]);
    Ok(())
}

/// Spark 4.3.0: the MIN and MAX summaries of an empty sketch are zero, not an infinity.
#[test]
fn the_min_and_max_summaries_of_an_empty_sketch_are_zero() -> R {
    let s = Session::new()?;
    let got = rows(
        &s,
        "SELECT tuple_sketch_summary_double(tuple_sketch_agg_double(id, 1.0D, 12), 'max'), \
         tuple_sketch_summary_integer(tuple_sketch_agg_integer(id, 1, 12), 'min') \
         FROM range(5) WHERE id > 10",
    )?;
    assert_eq!(got, ["0|0"]);
    Ok(())
}

/// Spark 4.3.0 `local[2]` (and `REPARTITION(4)`), and Spark 4.2.0 over one partition too: the final phase merges, which
/// cuts the sketch to 2^lgNomEntries entries.
#[test]
fn a_merged_sketch_is_cut_to_the_requested_size() -> R {
    let s = Session::new()?;
    for range in [
        "range(0, 100)",
        "range(0, 100, 1, 1)",
        "range(0, 100, 1, 4)",
    ] {
        let got = rows(
            &s,
            &format!(
                "SELECT CAST(length(s) AS STRING), tuple_sketch_estimate_double(s), tuple_sketch_theta_double(s) \
                 FROM (SELECT tuple_sketch_agg_double(id, 1.0D, 5) s FROM {range})"
            ),
        )?;
        assert_eq!(
            got,
            ["568|130.20954598259996|0.2457577112224644"],
            "{range}"
        );
    }
    Ok(())
}

/// Spark 4.2.0 and 4.3.0: a window merges nothing, so its sketch keeps every entry.
#[test]
fn a_window_sketch_is_not_cut() -> R {
    let s = Session::new()?;
    let got = rows(
        &s,
        "SELECT DISTINCT CAST(length(s) AS STRING), tuple_sketch_estimate_double(s), tuple_sketch_theta_double(s) \
         FROM (SELECT tuple_sketch_agg_double(id, 1.0D, 5) OVER () s FROM range(0, 100, 1, 1))",
    )?;
    assert_eq!(got, ["891|143.0592520628264|0.3564956426418521"]);
    Ok(())
}

/// A fractional size (`24.0D / 2.0D`) is cast to `INT` by the check and must reach the planner as that literal.
/// 12 (lgNom 12) keeps up to 4096 keys; a size of 5 keeps 32: 2,000 distinct keys tell the two apart.
#[test]
fn a_fractional_size_lowers_like_its_integer() -> R {
    let s = Session::new()?;
    let q = |lg: &str| {
        format!(
            "SELECT tuple_sketch_estimate_integer(tuple_sketch_agg_integer(id, 2, {lg})) FROM range(0, 2000)"
        )
    };
    let exact = rows(&s, &q("12"))?;
    assert_eq!(exact, ["2000"], "a size of 12 holds all 2,000 keys exactly");
    assert_eq!(rows(&s, &q("24.0D / 2.0D"))?, exact);
    let small = rows(&s, &q("5"))?;
    assert_ne!(small, exact, "a size of 5 estimates");
    assert_eq!(rows(&s, &q("10.0D / 2.0D"))?, small);
    Ok(())
}

/// The Tuple sketch hashes its key bytes, so a collated key is refused rather than counted per spelling.
#[test]
fn a_collated_key_is_refused() -> R {
    let s = Session::new()?;
    let control = rows(
        &s,
        "SELECT tuple_sketch_estimate_integer(tuple_sketch_agg_integer(k, 1)) FROM VALUES ('A'), ('a') AS t(k)",
    )?;
    assert_eq!(control, ["2"], "uncollated keys count per spelling");
    match failure(
        &s,
        "SELECT tuple_sketch_agg_integer(k COLLATE UTF8_LCASE, 1) FROM VALUES ('A'), ('a') AS t(k)",
    )? {
        Failure::Analysis(e) => {
            assert!(has_class(&e, "UNSUPPORTED_FEATURE"), "{e}");
            assert!(
                e.contains("tuple_sketch_agg_integer over a collated string"),
                "{e}"
            );
        }
        Failure::Execution(e) => panic!("refused at execution, not analysis: {e}"),
    }
    Ok(())
}

fn interop_json(file: &str) -> R<serde_json::Value> {
    let path = format!(
        "{}/../../tests/spark-golden/functions/tuple_interop/{file}",
        env!("CARGO_MANIFEST_DIR")
    );
    Ok(serde_json::from_str(&std::fs::read_to_string(path)?)?)
}

fn text(v: &serde_json::Value, key: &str) -> R<String> {
    Ok(v[key].as_str().ok_or("a string field")?.to_owned())
}

/// `gen.py`'s `answers`: the estimate and the total summary of a sketch, printed as strings.
fn answers(s: &Session, ty: &str, sketch: &str) -> R<String> {
    Ok(rows(
        s,
        &format!(
            "SELECT CAST(tuple_sketch_estimate_{ty}({sketch}) AS STRING), \
             CAST(tuple_sketch_summary_{ty}({sketch}, 'sum') AS STRING)"
        ),
    )?
    .remove(0))
}

fn recorded(v: &serde_json::Value) -> R<String> {
    Ok(format!("{}|{}", text(v, "estimate")?, text(v, "summary")?))
}

/// The header (preamble, count and theta) and the sorted entries of an estimation-mode sketch in hex: the engines write
/// the same entries in another order.
fn content(hex: &str) -> R<(&str, Vec<&str>)> {
    const HEADER: usize = 2 * 24;
    let (head, body) = hex.split_at_checked(HEADER).ok_or("a header")?;
    let count = u32::from_str_radix(head.get(16..24).ok_or("a count")?, 16)?.swap_bytes() as usize;
    let width = body.len().checked_div(count).ok_or("no entries")?;
    let mut entries = (0..count)
        .map(|i| body.get(i * width..(i + 1) * width).ok_or("an entry"))
        .collect::<Result<Vec<_>, _>>()?;
    entries.sort_unstable();
    Ok((head, entries))
}

/// Estimation-mode sketches of the same rows hold the same entries in Spark 4.2.0 and Krishiv, and Spark's bytes,
/// Krishiv's and those an earlier Krishiv stored give Spark's estimate and summary, alone and in a union, an
/// intersection and a difference (`tests/spark-golden/functions/tuple_interop/`).
#[test]
fn sketches_cross_between_spark_and_krishiv() -> R {
    let s = Session::new()?;
    let fx = interop_json("fixture.json")?;
    let lg = &fx["lg_nom"];
    let sketches = fx["sketches"].as_object().ok_or("sketches")?;
    let mut own = serde_json::Map::new();
    for (name, f) in sketches {
        let (ty, key, summary) = (text(f, "type")?, text(f, "key")?, text(f, "summary_expr")?);
        let hex = rows(
            &s,
            &format!(
                "SELECT hex(tuple_sketch_agg_{ty}({key}, {summary}, {lg}, 'sum')) FROM range({}, {}, 1, 1)",
                f["from"], f["to"]
            ),
        )?
        .remove(0);
        own.insert(name.clone(), serde_json::Value::String(hex));
    }
    let own = serde_json::Value::Object(own);
    // For `gen.py`'s second argument (Spark reads Krishiv's bytes); see the README. The checks still run.
    if let Ok(path) = std::env::var("KRISHIV_TUPLE_INTEROP_DUMP") {
        std::fs::write(path, serde_json::to_string_pretty(&own)?)?;
    }
    let kept = interop_json("krishiv-compact.json")?;
    let reverse = interop_json("reverse.json")?;
    for (name, f) in sketches {
        let ty = text(f, "type")?;
        let spark = format!("unhex('{}')", text(f, "hex")?);
        let mine = format!("unhex('{}')", text(&own, name)?);
        let stored = format!("unhex('{}')", text(&kept, name)?);
        let back = &reverse["krishiv_read_by_spark"][name];
        assert_eq!(
            answers(&s, &ty, &spark)?,
            recorded(f)?,
            "{name}: Spark's bytes"
        );
        assert_eq!(
            content(&text(&own, name)?)?,
            content(&text(f, "hex")?)?,
            "{name}: Krishiv's entries and Spark's"
        );
        assert_eq!(
            answers(&s, &ty, &mine)?,
            recorded(f)?,
            "{name}: Krishiv's bytes"
        );
        assert_eq!(
            answers(&s, &ty, &stored)?,
            recorded(back)?,
            "{name}: an earlier Krishiv's bytes"
        );
        if !name.ends_with("_a") {
            continue;
        }
        let other = format!("unhex('{}')", text(&sketches[&format!("{ty}_b")], "hex")?);
        for (op, args) in [
            ("union", format!(", {lg}, 'sum'")),
            ("intersection", ", 'sum'".to_owned()),
            ("difference", String::new()),
        ] {
            for (whose, a, in_spark) in [
                ("Spark's", &spark, &f["with_b"][op]),
                ("Krishiv's", &mine, &f["with_b"][op]),
                ("an earlier Krishiv's", &stored, &back["with_spark_b"][op]),
            ] {
                assert_eq!(
                    answers(&s, &ty, &format!("tuple_{op}_{ty}({a}, {other}{args})"))?,
                    recorded(in_spark)?,
                    "{name}: {op} of {whose} sketch and Spark's"
                );
            }
        }
    }
    Ok(())
}

/// The bytes of an empty sketch and of a difference that leaves nothing are Spark's.
#[test]
fn empty_sketches_and_empty_differences_have_sparks_bytes() -> R {
    let s = Session::new()?;
    let fx = interop_json("fixture.json")?;
    let lg = &fx["lg_nom"];
    for family in ["tuple_integer", "tuple_double", "theta"] {
        let agg = |n: i64| -> R<String> {
            if family == "theta" {
                return Ok(format!(
                    "(SELECT theta_sketch_agg(id, {lg}) FROM range(0, {n}, 1, 1))"
                ));
            }
            let (_, ty) = family.split_once('_').ok_or("a type")?;
            let f = &fx["sketches"][format!("{ty}_a")];
            Ok(format!(
                "(SELECT tuple_sketch_agg_{ty}({}, {}, {lg}, 'sum') FROM range(0, {n}, 1, 1))",
                text(f, "key")?,
                text(f, "summary_expr")?
            ))
        };
        let minus = |a: &str, b: &str| match family.split_once('_') {
            Some((_, ty)) => format!("tuple_difference_{ty}({a}, {b})"),
            None => format!("theta_difference({a}, {b})"),
        };
        // The bytes hold theta, so a Tuple sketch in estimation mode has to be the one Spark subtracted.
        let many = match family.split_once('_') {
            Some((_, ty)) => {
                format!(
                    "unhex('{}')",
                    text(&fx["sketches"][format!("{ty}_a")], "hex")?
                )
            }
            None => agg(20_000)?,
        };
        let (none, few) = (agg(0)?, agg(10)?);
        for (case, sql) in [
            ("no_rows", none.clone()),
            ("exact_minus_itself", minus(&few, &few)),
            ("empty_minus_exact", minus(&none, &few)),
            ("estimation_minus_itself", minus(&many, &many)),
        ] {
            assert_eq!(
                rows(&s, &format!("SELECT hex({sql})"))?.remove(0),
                text(&fx["empty"][family], case)?,
                "{family}: {case}"
            );
        }
    }
    Ok(())
}
