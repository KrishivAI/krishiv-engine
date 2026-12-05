// SPDX-License-Identifier: Apache-2.0
//! Spark 3.5 builds `percentile_cont` / `percentile_disc` only from its grammar
//! (`percentile_cont(p) WITHIN GROUP (ORDER BY x)`, `SqlBaseParser.g4` rule `percentile`); its
//! function registry has neither, so a plain call is `UNRESOLVED_ROUTINE`. Spark 4.0 registers
//! both. Expected values from a Spark 3.5.9 run (`apache/spark:3.5.9-python3`, `spark-sql`,
//! 2026-12-05): `4.5 5.0`, the two refusals, and `1.0` per row over a window.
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
