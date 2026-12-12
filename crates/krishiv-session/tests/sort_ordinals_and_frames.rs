// SPDX-License-Identifier: Apache-2.0
//! `ORDER BY` ordinals under `spark.sql.prioritizeOrdinalResolutionInSort.enabled`,
//! the Spark 4.3 class of a window frame bound that is not a literal and the
//! value types `UNPIVOT` accepts. Checked
//! against real runs of Spark 3.5.9, 4.0.5, 4.1.1, 4.2.1 and 4.3.0.
#![forbid(unsafe_code)]

use arrow_array::Int32Array;
use futures::executor::block_on;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// A session with the view `u(a, b, c, e)`.
fn session(profile: SparkProfile) -> R<Session> {
    let s = Session::builder().profile(profile).build()?;
    block_on(s.sql(
        "CREATE TEMP VIEW u AS SELECT * FROM VALUES (1, 3, 2, 1), (2, 1, 3, 2), (3, 2, 1, 3), \
         (4, 4, 4, 0) AS d(a, b, c, e)",
    ))?;
    Ok(s)
}

/// The first column of `sql`'s rows, or its error class and message.
fn first_column(s: &Session, sql: &str) -> Result<Vec<i32>, (String, String)> {
    let batches = block_on(async { s.sql(sql).await?.collect().await });
    match batches {
        Ok(batches) => Ok(batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .into_iter()
                    .flat_map(|c| c.values().iter().copied())
            })
            .collect()),
        Err(e) => Err((e.error_class().name().to_owned(), e.to_string())),
    }
}

const PRIORITIZE: &str = "spark.sql.prioritizeOrdinalResolutionInSort.enabled";

#[test]
fn an_ordinal_reads_the_select_list_by_default() -> R {
    let s = session(SparkProfile::V4_3)?;
    for sql in [
        "SELECT a FROM u ORDER BY 2, b",
        "SELECT a FROM u ORDER BY b, 2",
    ] {
        let (class, message) = first_column(&s, sql).expect_err(sql);
        assert_eq!(class, "ORDER_BY_POS_OUT_OF_RANGE", "{sql}");
        assert!(message.contains("[1, 1]"), "{sql}: {message}");
    }
    Ok(())
}

#[test]
fn an_ordinal_counts_added_sort_columns_when_not_prioritized() -> R {
    let s = session(SparkProfile::V4_3)?;
    block_on(s.sql(&format!("SET {PRIORITIZE} = false")))?;
    // Spark 4.3 appends the added columns in the input's order.
    for (sql, rows) in [
        ("SELECT a FROM u ORDER BY 2, c, b, e", [2, 3, 1, 4]),
        ("SELECT a FROM u ORDER BY 3, e, c, b", [3, 1, 2, 4]),
        ("SELECT a FROM u ORDER BY 4, e, c, b", [4, 1, 2, 3]),
        ("SELECT a FROM u ORDER BY 2, e, c", [3, 1, 2, 4]),
        // A key over the aggregate below a `HAVING` still resolves when the
        // ordinals fit the select list (Spark 4.2.0 local run).
        (
            "SELECT a FROM u GROUP BY a HAVING a > 0 ORDER BY sum(b), 1",
            [2, 3, 1, 4],
        ),
    ] {
        assert_eq!(first_column(&s, sql), Ok(rows.to_vec()), "{sql}");
    }
    for (sql, size) in [
        ("SELECT a FROM u ORDER BY b, 3", "[1, 2]"),
        ("SELECT a FROM u ORDER BY b, 0", "[1, 2]"),
        ("SELECT a FROM u ORDER BY a, 2", "[1, 1]"),
        ("SELECT a FROM u ORDER BY 'b', 2", "[1, 1]"),
        ("SELECT max(a) FROM u GROUP BY b ORDER BY b, 2", "[1, 1]"),
        (
            "SELECT a FROM u GROUP BY a HAVING a > 0 ORDER BY sum(b), 2",
            "[1, 1]",
        ),
    ] {
        let (class, message) = first_column(&s, sql).expect_err(sql);
        assert_eq!(class, "ORDER_BY_POS_OUT_OF_RANGE", "{sql}");
        assert!(message.contains(size), "{sql}: {message}");
    }
    let (class, _) = first_column(&s, "SELECT a FROM u ORDER BY b, zz, 2").expect_err("zz");
    assert_eq!(class, "UNRESOLVED_COLUMN.WITH_SUGGESTION");
    Ok(())
}

#[test]
fn before_spark_4_1_the_setting_does_not_exist() -> R {
    let s = session(SparkProfile::V4_0)?;
    block_on(s.sql(&format!("SET {PRIORITIZE} = true")))?;
    // Spark 4.0 appends the added columns in the order the keys name them.
    for (sql, rows) in [
        ("SELECT a FROM u ORDER BY 2, c, b, e", [3, 1, 2, 4]),
        ("SELECT a FROM u ORDER BY 2, e, c, b", [4, 1, 2, 3]),
        ("SELECT a FROM u ORDER BY 3, e + c, b", [3, 1, 2, 4]),
    ] {
        assert_eq!(first_column(&s, sql), Ok(rows.to_vec()), "{sql}");
    }
    Ok(())
}

#[test]
fn a_frame_bound_that_is_no_literal_has_its_own_class_from_spark_4_3() -> R {
    let sql = "SELECT count(a) OVER (ORDER BY b RANGE BETWEEN CURRENT ROW AND current_date \
               PRECEDING) FROM u";
    for (profile, class) in [
        (
            SparkProfile::V4_3,
            "INVALID_SQL_SYNTAX.INVALID_WINDOW_FRAME_BOUND",
        ),
        (SparkProfile::V4_2, "_LEGACY_ERROR_TEMP_0064"),
    ] {
        let s = session(profile)?;
        let (got, _) = first_column(&s, sql).expect_err(sql);
        assert_eq!(got, class);
    }
    Ok(())
}

#[test]
fn unpivot_value_columns_of_different_types_need_spark_4_3() -> R {
    let query = "SELECT id FROM VALUES (1, DATE'2026-01-01', 5), \
                 (2, CAST(NULL AS DATE), CAST(NULL AS INT)), \
                 (3, CAST(NULL AS DATE), 7) AS m(id, d, i) \
                 UNPIVOT ((x, y) FOR k IN ((d, i) AS one)) ORDER BY id";
    // 4.3 drops only the row whose values are all NULL.
    let s = session(SparkProfile::V4_3)?;
    assert_eq!(first_column(&s, query), Ok(vec![1, 3]));
    for profile in [SparkProfile::V4_0, SparkProfile::V4_2] {
        let s = session(profile)?;
        let (class, message) = first_column(&s, query).expect_err("different types");
        assert_eq!(class, "DATATYPE_MISMATCH.DATA_DIFF_TYPES", "{message}");
        assert!(message.contains("coalesce(x, y)"), "{message}");
    }
    Ok(())
}
