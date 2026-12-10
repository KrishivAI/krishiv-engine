// SPDX-License-Identifier: Apache-2.0
//! Spark 3.5 builds `percentile_cont` / `percentile_disc` only from its grammar
//! (`percentile_cont(p) WITHIN GROUP (ORDER BY x)`, `SqlBaseParser.g4` rule `percentile`); its
//! function registry has neither, so a plain call is `UNRESOLVED_ROUTINE`. Spark 4.0 registers
//! both. Expected values from a Spark 3.5.9 run (`apache/spark:3.5.9-python3`, `spark-sql`,
//! 2026-12-05): `4.5 5.0`, the two refusals, the parse errors' tokens, and `1.0` per row over a
//! window.
#![forbid(unsafe_code)]

use futures::executor::block_on;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Every cell of `sql`'s result, rendered, row by row.
fn cells(s: &Session, sql: &str) -> R<Vec<Vec<String>>> {
    block_on(async {
        let batches = s.sql(sql).await?.collect().await?;
        let mut rows = Vec::new();
        for batch in &batches {
            for row in 0..batch.num_rows() {
                let mut cells = Vec::new();
                for column in batch.columns() {
                    cells.push(arrow_cast::display::array_value_to_string(column, row)?);
                }
                rows.push(cells);
            }
        }
        Ok(rows)
    })
}

/// The error class and message `sql` fails with.
fn error(s: &Session, sql: &str) -> R<(String, String)> {
    block_on(async {
        let e = match s.sql(sql).await {
            Err(e) => e,
            Ok(df) => match df.collect().await {
                Err(e) => e,
                Ok(_) => return Err(format!("{sql} succeeded").into()),
            },
        };
        Ok((e.error_class().name().to_owned(), e.to_string()))
    })
}

#[test]
fn the_within_group_form_resolves_on_3_5() -> R {
    let s = Session::builder().profile(SparkProfile::V3_5).build()?;
    assert_eq!(
        cells(
            &s,
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY id), \
             percentile_disc(0.5) WITHIN GROUP (ORDER BY id DESC) FROM range(10)"
        )?,
        [["4.5", "5.0"]]
    );
    assert_eq!(
        cells(
            &s,
            "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY id) OVER () FROM range(3)"
        )?,
        [["1.0"], ["1.0"], ["1.0"]]
    );
    Ok(())
}

#[test]
fn a_plain_call_is_an_unresolved_routine_on_3_5_only() -> R {
    let old = Session::builder().profile(SparkProfile::V3_5).build()?;
    for (sql, name) in [
        (
            "SELECT percentile_cont(id, 0.5) FROM range(10)",
            "percentile_cont",
        ),
        (
            "SELECT percentile_disc(0.5) FROM range(10)",
            "percentile_disc",
        ),
    ] {
        let (class, text) = error(&old, sql)?;
        assert_eq!(class, "UNRESOLVED_ROUTINE", "{sql}: {text}");
        assert!(text.contains(name), "{sql}: {text}");
    }
    // From 4.0 the registry has both: the call resolves and its arguments are checked (Spark
    // 4.1.4 run: `WRONG_NUM_ARGS.WITHOUT_SUGGESTION`).
    let new = Session::builder().profile(SparkProfile::V4_1).build()?;
    let (class, text) = error(&new, "SELECT percentile_cont(id, 0.5) FROM range(10)")?;
    assert_eq!(class, "WRONG_NUM_ARGS.WITHOUT_SUGGESTION", "{text}");
    Ok(())
}

#[test]
fn filter_applies_to_the_within_group_form_on_3_5() -> R {
    let s = Session::builder().profile(SparkProfile::V3_5).build()?;
    assert_eq!(
        cells(
            &s,
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY id) FILTER (WHERE id > 4) \
             FROM range(10)"
        )?,
        [["7.0"]]
    );
    Ok(())
}

/// Spark 3.5's rule `percentile` takes a bare name, one argument without `DISTINCT` and one sort
/// item; the other forms fail to parse (Spark 3.5.9 run, 2026-12-05).
#[test]
fn the_forms_outside_the_3_5_rule_fail_to_parse() -> R {
    let s = Session::builder().profile(SparkProfile::V3_5).build()?;
    for (sql, at) in [
        (
            "SELECT builtin.percentile_cont(0.5) WITHIN GROUP (ORDER BY id) FROM range(10)",
            "'('",
        ),
        (
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY id, id) FROM range(10)",
            "','",
        ),
        (
            "SELECT percentile_cont(DISTINCT 0.5) WITHIN GROUP (ORDER BY id) FROM range(10)",
            "'('",
        ),
        // The rule needs the keyword, one positional argument and no null treatment.
        (
            "SELECT `percentile_cont`(0.5) WITHIN GROUP (ORDER BY id) FROM range(5)",
            "'('",
        ),
        (
            "SELECT percentile_cont(p => 0.5) WITHIN GROUP (ORDER BY id) FROM range(5)",
            "'('",
        ),
        (
            "SELECT percentile_cont(0.5) IGNORE NULLS WITHIN GROUP (ORDER BY id) FROM range(5)",
            "'('",
        ),
        // A `valueExpression` argument: a predicate or boolean form is no argument.
        (
            "SELECT percentile_cont(id IS NULL) WITHIN GROUP (ORDER BY id) FROM range(5)",
            "'('",
        ),
        (
            "SELECT percentile_cont(id > 1 AND id < 3) WITHIN GROUP (ORDER BY id) FROM range(5)",
            "'('",
        ),
        (
            "SELECT percentile_cont(NOT id) WITHIN GROUP (ORDER BY id) FROM range(5)",
            "'('",
        ),
        // After the clause `IGNORE` is an alias.
        (
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY id) IGNORE NULLS FROM range(5)",
            "'NULLS'",
        ),
    ] {
        let (class, text) = error(&s, sql)?;
        assert_eq!(class, "PARSE_SYNTAX_ERROR", "{sql}: {text}");
        assert!(text.contains(&format!("at or near {at}")), "{sql}: {text}");
    }
    let (_, text) = error(
        &s,
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY id, id) FROM range(10)",
    )?;
    assert!(text.contains(": missing ')'"), "{text}");
    Ok(())
}

/// Spark 3.5 has no `builtin` / `session` namespaces: such a qualifier is a name like any other
/// (Spark 3.5.9 run). They resolve the built-in only from 4.2 (Spark 4.0.0 and 4.1.0 runs refuse
/// both forms as 3.5 does; 4.2.0 returns the row).
#[test]
fn builtin_and_session_qualifiers_are_names_on_3_5_only() -> R {
    let old = Session::builder().profile(SparkProfile::V3_5).build()?;
    for (sql, name) in [
        ("SELECT builtin.abs(-1)", "`builtin`.`abs`"),
        ("SELECT session.abs(-1)", "`session`.`abs`"),
    ] {
        let (class, text) = error(&old, sql)?;
        assert_eq!(class, "UNRESOLVED_ROUTINE", "{sql}: {text}");
        assert!(text.contains(name), "{sql}: {text}");
    }
    for sql in [
        "SELECT system.builtin.abs(-1)",
        "SELECT system.session.abs(-1)",
    ] {
        let (class, text) = error(&old, sql)?;
        assert_eq!(class, "REQUIRES_SINGLE_PART_NAMESPACE", "{sql}: {text}");
        // Spark 3.5.9: "spark_catalog requires a single-part namespace, but got
        // `system`.`builtin`." Krishiv renders the 4.x template, which adds the word `identifier`.
        assert!(
            text.starts_with("[REQUIRES_SINGLE_PART_NAMESPACE] spark_catalog requires"),
            "{sql}: {text}"
        );
        assert!(text.contains(" `system`.`"), "{sql}: {text}");
        assert!(!text.contains("abs"), "{sql}: {text}");
    }
    let new = Session::builder().profile(SparkProfile::V4_2).build()?;
    for sql in ["SELECT builtin.abs(-1)", "SELECT system.builtin.abs(-1)"] {
        assert_eq!(cells(&new, sql)?, [["1"]], "{sql}");
    }
    Ok(())
}
