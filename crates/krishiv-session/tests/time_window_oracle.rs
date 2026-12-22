// SPDX-License-Identifier: Apache-2.0
//! `window()`, `session_window()` and `window_time()` through SQL. The expected values come from a
//! Spark 4.3.0 run (`spark-sql --master local[1]`, UTC) of the same statements.
#![forbid(unsafe_code)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_session::Session;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The rows of `sql`, cells joined by tabs (every column selected as a string).
fn rows(s: &Session, sql: &str) -> R<Vec<String>> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    let mut out = Vec::new();
    for b in &batches {
        for r in 0..b.num_rows() {
            let cells: Vec<String> = b
                .columns()
                .iter()
                .map(|c| {
                    if c.is_null(r) {
                        "NULL".to_owned()
                    } else {
                        match c.as_string_opt::<i32>() {
                            Some(a) => a.value(r).to_owned(),
                            None => c.as_string_view().value(r).to_owned(),
                        }
                    }
                })
                .collect();
            out.push(cells.join("\t"));
        }
    }
    Ok(out)
}

fn utc() -> R<Session> {
    let s = Session::new()?;
    block_on(async {
        s.sql("SET spark.sql.session.timeZone=UTC")
            .await?
            .collect()
            .await
    })?;
    Ok(s)
}

#[test]
fn a_session_window_over_a_string_column_has_timestamp_fields() -> R {
    // Spark: timestamp, timestamp, 2024-01-01 00:00:00, 2024-01-01 00:05:00 and the same at 00:02.
    let s = utc()?;
    let got = rows(
        &s,
        "SELECT typeof(w.start), typeof(w.end), CAST(w.start AS STRING), CAST(w.end AS STRING) \
         FROM (SELECT session_window(s, '5 minutes') AS w \
               FROM VALUES ('2024-01-01 00:00:00'), ('2024-01-01 00:02:00') AS t(s))",
    )?;
    assert_eq!(
        got,
        [
            "timestamp\ttimestamp\t2024-01-01 00:00:00\t2024-01-01 00:05:00",
            "timestamp\ttimestamp\t2024-01-01 00:02:00\t2024-01-01 00:07:00",
        ]
    );
    Ok(())
}

#[test]
fn a_grouped_session_window_casts_its_time_column_to_a_timestamp() -> R {
    // Spark 4.3.0: a string and a date are cast to TIMESTAMP, TIMESTAMP_NTZ stays; with ANSI off a
    // malformed string is NULL and its row is dropped.
    let s = utc()?;
    let grouped = |values: &str| {
        format!(
            "SELECT typeof(session_window.start), CAST(session_window.start AS STRING), \
                    CAST(session_window.end AS STRING), CAST(count(*) AS STRING) \
             FROM VALUES {values} AS t(b) GROUP BY session_window(b, '5 minutes')"
        )
    };
    assert_eq!(
        rows(
            &s,
            &grouped("('2024-01-01 00:00:00'), ('2024-01-01 00:02:00')")
        )?,
        ["timestamp\t2024-01-01 00:00:00\t2024-01-01 00:07:00\t2"]
    );
    assert_eq!(
        rows(&s, &grouped("(DATE'2024-01-01')"))?,
        ["timestamp\t2024-01-01 00:00:00\t2024-01-01 00:05:00\t1"]
    );
    assert_eq!(
        rows(&s, &grouped("(TIMESTAMP_NTZ'2024-01-01 00:00:00')"))?,
        ["timestamp_ntz\t2024-01-01 00:00:00\t2024-01-01 00:05:00\t1"]
    );
    let bad = grouped("('2024-01-01 00:00:00'), ('nope')");
    let Err(error) = rows(&s, &bad) else {
        return Err("a malformed time string must fail under ANSI".into());
    };
    assert!(error.to_string().contains("CAST_INVALID_INPUT"), "{error}");
    block_on(async {
        s.sql("SET spark.sql.ansi.enabled=false")
            .await?
            .collect()
            .await
    })?;
    assert_eq!(
        rows(&s, &bad)?,
        ["timestamp\t2024-01-01 00:00:00\t2024-01-01 00:05:00\t1"]
    );
    Ok(())
}

#[test]
fn rows_with_one_timestamp_are_one_session() -> R {
    // Spark: [(00:00, 00:05, 3), (00:10, 00:15, 1)].
    let s = utc()?;
    for _ in 0..20 {
        let got = rows(
            &s,
            "SELECT CAST(session_window.start AS STRING), CAST(session_window.end AS STRING), \
                    CAST(count(*) AS STRING) \
             FROM VALUES (timestamp'2024-01-01 00:00:00'), (timestamp'2024-01-01 00:00:00'), \
                         (timestamp'2024-01-01 00:00:00'), (timestamp'2024-01-01 00:10:00') AS t(ts) \
             GROUP BY session_window(ts, '5 minutes') ORDER BY 1",
        )?;
        assert_eq!(
            got,
            [
                "2024-01-01 00:00:00\t2024-01-01 00:05:00\t3",
                "2024-01-01 00:10:00\t2024-01-01 00:15:00\t1",
            ]
        );
    }
    Ok(())
}

#[test]
fn a_user_column_named_like_the_sessions_helpers_is_not_ambiguous() -> R {
    // CR-2. Spark: one session [00:00, 00:07) with max 7 and min 2.
    let s = utc()?;
    let got = rows(
        &s,
        "SELECT CAST(session_window.start AS STRING), CAST(session_window.end AS STRING), \
                CAST(max(__sw_start) AS STRING), CAST(min(__sw_end) AS STRING) \
         FROM VALUES (timestamp'2024-01-01 00:00:00', 2, 5), (timestamp'2024-01-01 00:02:00', 7, 9) \
              AS t(ts, __sw_start, __sw_end) \
         GROUP BY session_window(ts, '5 minutes')",
    )?;
    assert_eq!(got, ["2024-01-01 00:00:00\t2024-01-01 00:07:00\t7\t5"]);
    Ok(())
}

#[test]
fn helper_names_are_free_when_the_aggregate_does_not_read_the_clashing_column() -> R {
    // CR-2, review of 069071f4a. Spark: one session [00:00, 00:07), count 2, for each.
    let s = utc()?;
    for (cols, agg) in [
        ("ts, __sw_start, __sw_end", "count(*)"),
        ("ts, __sw_id, __sw_prev", "count(*)"),
        ("ts, __sw_start, __sw_start_", "max(__sw_start)"),
    ] {
        let got = rows(
            &s,
            &format!(
                "SELECT CAST(session_window.start AS STRING), CAST(session_window.end AS STRING), \
                        CAST({agg} AS STRING) \
                 FROM VALUES (timestamp'2024-01-01 00:00:00', 2, 5), \
                             (timestamp'2024-01-01 00:02:00', 7, 9) AS t({cols}) \
                 GROUP BY session_window(ts, '5 minutes')"
            ),
        )?;
        let count = if agg == "count(*)" { "2" } else { "7" };
        assert_eq!(
            got,
            [format!("2024-01-01 00:00:00\t2024-01-01 00:07:00\t{count}")],
            "{cols}"
        );
    }
    Ok(())
}

#[test]
fn a_catalog_column_named_like_a_helper_is_ambiguous_known_difference() -> R {
    // CR-2 gap, docs/concepts/known-differences.md: the helper names are chosen before
    // binding, so a catalog table's own `__sw_start` (not named by the query) clashes.
    // Spark returns the sessions; when the names are chosen after binding, this flips.
    let s = utc()?;
    block_on(async {
        s.sql("CREATE TABLE sw_clash (ts TIMESTAMP, __sw_start INT) USING parquet")
            .await?
            .collect()
            .await
    })?;
    let err = block_on(async {
        s.sql("SELECT count(*) FROM sw_clash GROUP BY session_window(ts, '5 minutes')")
            .await?
            .collect()
            .await
    })
    .expect_err("known difference: Spark answers");
    assert!(err.to_string().contains("AMBIGUOUS_REFERENCE"), "{err}");
    Ok(())
}

#[test]
fn window_time_inside_an_aggregate_of_a_grouped_window() -> R {
    // Spark: 2024-01-01 00:04:59.999999.
    let s = utc()?;
    let got = rows(
        &s,
        "SELECT CAST(max(window_time(window)) AS STRING) \
         FROM VALUES (timestamp'2024-01-01 00:01:00'), (timestamp'2024-01-01 00:02:00') AS t(ts) \
         GROUP BY window(ts, '5 minutes')",
    )?;
    assert_eq!(got, ["2024-01-01 00:04:59.999999"]);
    Ok(())
}

/// A scalar UDF named like the internal registry function behind `window_time`: it returns its integer argument.
#[derive(Debug)]
struct NamedLikeWindowTime;

impl krishiv_udf_sdk::ScalarUdf for NamedLikeWindowTime {
    fn name(&self) -> &str {
        "__window_time"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &krishiv_udf_sdk::Signature {
        static SIG: std::sync::OnceLock<krishiv_udf_sdk::Signature> = std::sync::OnceLock::new();
        SIG.get_or_init(|| {
            krishiv_udf_sdk::Signature::Exact(vec![krishiv_udf_sdk::UdfInputType::Exact(
                krishiv_types::DataType::Integer,
            )])
        })
    }

    fn return_field(
        &self,
        _: &[krishiv_udf_sdk::ArgField],
    ) -> Result<krishiv_udf_sdk::ReturnField, krishiv_udf_sdk::UdfError> {
        Ok(krishiv_udf_sdk::ReturnField {
            data_type: krishiv_types::DataType::Integer,
            nullable: true,
        })
    }

    fn invoke(
        &self,
        args: &[krishiv_udf_sdk::UdfArg<'_>],
        _rows: usize,
        _: &krishiv_udf_sdk::InvokeContext,
    ) -> Result<arrow_array::ArrayRef, krishiv_udf_sdk::UdfError> {
        Ok(args[0].array())
    }
}

#[test]
fn window_time_of_a_positionally_renamed_window_column() -> R {
    // The generated `window` column is renamed by the column list `q(w)`; `window_time` still reads a window.
    let s = utc()?;
    let got = rows(
        &s,
        "SELECT CAST(window_time(w) AS STRING) FROM (SELECT window(ts, '5 minutes') \
         FROM VALUES (timestamp'2024-01-01 00:01:00') AS t(ts)) q(w)",
    )?;
    assert_eq!(got, ["2024-01-01 00:04:59.999999"]);
    Ok(())
}

#[test]
fn a_user_udf_named_like_the_window_time_function_is_an_ordinary_udf() -> R {
    let s = utc()?;
    s.register_udf(NamedLikeWindowTime)?;
    // Grouped by its argument: a key-only call is fine, as for any scalar UDF.
    let got = rows(
        &s,
        "SELECT CAST(session.__window_time(k) AS STRING) FROM VALUES (1), (1), (2) AS t(k) \
         GROUP BY k ORDER BY 1",
    )?;
    assert_eq!(got, ["1", "2"]);
    // Its output name is the one it was called by, not Spark's `window_time`.
    let batches = block_on(async {
        s.sql("SELECT session.__window_time(k) FROM VALUES (1) AS t(k)")
            .await?
            .collect()
            .await
    })?;
    assert_eq!(batches[0].schema().field(0).name(), "__window_time(k)");
    Ok(())
}

#[test]
fn an_enormous_overlap_is_an_error_not_an_abort() -> R {
    // One day of window over a one microsecond slide is 86.4 billion windows for one row.
    let s = utc()?;
    let r = block_on(async {
        s.sql(
            "SELECT window(ts, '1 day', '1 microsecond') FROM VALUES (timestamp'2024-01-01 00:00:00') AS t(ts)",
        )
        .await?
        .collect()
        .await
    });
    assert!(r.is_err(), "expected an error for 86.4 billion windows");
    Ok(())
}

#[test]
fn a_window_inside_an_aggregate_of_a_nested_grouped_window_is_the_inner_window() -> R {
    // Spark 4.3.0 (UTC): `min(window)` = {00:01:00, 00:02:00}, `max(window.start)` = 00:03:00, and
    // `window.start` outside an aggregate is MISSING_AGGREGATION, as the bare `window` is.
    let s = utc()?;
    let from = "FROM VALUES (timestamp'2026-01-01 00:01:30'), (timestamp'2026-01-01 00:03:30') AS t(ts) \
                GROUP BY window(window(ts, '1 minute'), '5 minutes')";
    let got = rows(
        &s,
        &format!(
            "SELECT CAST(min(window) AS STRING), CAST(max(window.start) AS STRING), \
                    CAST(max(window.end) AS STRING), CAST(count(*) AS STRING) {from}"
        ),
    )?;
    assert_eq!(
        got,
        ["{2026-01-01 00:01:00, 2026-01-01 00:02:00}\t2026-01-01 00:03:00\t2026-01-01 00:04:00\t2"]
    );
    let err = block_on(async {
        s.sql(&format!("SELECT window.start, count(*) {from}"))
            .await?
            .collect()
            .await
    });
    let text = format!("{:?}", err.err().ok_or("expected MISSING_AGGREGATION")?);
    assert!(text.contains("MissingAggregation"), "{text}");
    // Spark 4.3.0: inside an aggregate of HAVING or ORDER BY the inner window does not resolve.
    for tail in [
        "HAVING max(window.start) = timestamp'2026-01-01 00:03:00'",
        "ORDER BY max(window.start)",
    ] {
        let err = block_on(async {
            s.sql(&format!("SELECT count(*) {from} {tail}"))
                .await?
                .collect()
                .await
        });
        let text = format!("{:?}", err.err().ok_or("expected UNRESOLVED_COLUMN")?);
        assert!(
            text.contains("UnresolvedColumnWithSuggestion"),
            "{tail}: {text}"
        );
        assert!(
            text.contains("(\"proposal\", \"`count(1)`\")"),
            "{tail}: {text}"
        );
    }
    // The proposal lists the aggregate's output names (Spark 4.3.0), and a select list that reads the window
    // outside an aggregate is MISSING_AGGREGATION first.
    let having = "HAVING max(window.start) = timestamp'2026-01-01 00:03:00'";
    for (select, tail, want) in [
        ("count(*) AS c", having, "(\"proposal\", \"`c`\")"),
        (
            "max(window.start) AS m, count(*)",
            having,
            "(\"proposal\", \"`count(1)`, `m`\")",
        ),
        ("window, count(*)", having, "MissingAggregation"),
        (
            "window, count(*)",
            "ORDER BY max(window.start)",
            "MissingAggregation",
        ),
    ] {
        let err = block_on(async {
            s.sql(&format!("SELECT {select} {from} {tail}"))
                .await?
                .collect()
                .await
        });
        let text = format!("{:?}", err.err().ok_or("expected an error")?);
        assert!(text.contains(want), "{select} {tail}: {text}");
    }
    Ok(())
}

#[test]
fn a_window_over_a_derived_window_column_follows_the_column_it_names() -> R {
    // Spark 4.2.0 and 4.3.0 (UTC) run every shape here; the outer window is [00:00, 00:05).
    let s = utc()?;
    let v = "VALUES (TIMESTAMP '2026-01-01 00:01:30') AS t(ts)";
    let want = ["{2026-01-01 00:00:00, 2026-01-01 00:05:00}"];
    for sql in [
        // Two output columns share a name inside; the renamed list tells them apart by position.
        format!(
            "SELECT CAST(window(q.a, '5 minutes') AS STRING) \
             FROM (SELECT window(ts, '1 minute') AS x, ts AS x FROM {v}) AS q(a, b)"
        ),
        format!(
            "SELECT CAST(window(q.b, '5 minutes') AS STRING) \
             FROM (SELECT window(ts, '1 minute') AS x, ts AS x FROM {v}) AS q(a, b)"
        ),
        // A struct field with the window column's name is not that column.
        format!(
            "SELECT CAST(window(q.w, '5 minutes') AS STRING) \
             FROM (SELECT a.payload.iw AS w \
                   FROM (SELECT window(ts, '1 minute') AS iw, named_struct('iw', ts) AS payload \
                         FROM {v}) a) q"
        ),
        // The window column next to a `*`, and through one.
        format!(
            "SELECT CAST(window(q.w, '5 minutes') AS STRING) \
             FROM (SELECT *, a.iw AS w FROM (SELECT window(ts, '1 minute') AS iw FROM {v}) a) q"
        ),
        format!(
            "SELECT CAST(window(q.iw, '5 minutes') AS STRING) \
             FROM (SELECT * FROM (SELECT window(ts, '1 minute') AS iw FROM {v}) a) q"
        ),
        // The outer query's own `WHERE`, with and without the qualifier.
        format!(
            "SELECT CAST(window(q.iw, '5 minutes') AS STRING) \
             FROM (SELECT window(ts, '1 minute') AS iw FROM {v}) q WHERE true"
        ),
        format!(
            "SELECT CAST(window(iw, '5 minutes') AS STRING) \
             FROM (SELECT window(ts, '1 minute') AS iw FROM {v}) q WHERE true"
        ),
        // A `WHERE`, a `LIMIT`, a repartition or a `DISTINCT` between them keeps the column.
        format!(
            "SELECT CAST(window(q.iw, '5 minutes') AS STRING) \
             FROM (SELECT * FROM (SELECT window(ts, '1 minute') AS iw FROM {v}) a WHERE true) q"
        ),
        format!(
            "SELECT CAST(window(q.w, '5 minutes') AS STRING) \
             FROM (SELECT a.iw AS w FROM (SELECT window(ts, '1 minute') AS iw FROM {v}) a WHERE true) q"
        ),
        format!(
            "SELECT CAST(window(q.w, '5 minutes') AS STRING) \
             FROM (SELECT a.iw AS w FROM (SELECT window(ts, '1 minute') AS iw FROM {v}) a \
                   WHERE true LIMIT 5) q"
        ),
        format!(
            "SELECT CAST(window(q.w, '5 minutes') AS STRING) \
             FROM (SELECT a.iw AS w FROM (SELECT window(ts, '1 minute') AS iw FROM {v}) a \
                   DISTRIBUTE BY a.iw) q"
        ),
        format!(
            "SELECT CAST(window(q.w, '5 minutes') AS STRING) \
             FROM (SELECT DISTINCT a.iw AS w FROM (SELECT window(ts, '1 minute') AS iw FROM {v}) a) q"
        ),
    ] {
        assert_eq!(rows(&s, &sql)?, want, "{sql}");
    }
    // A bare `*` shows the derived table's columns and no column of the rewrite.
    for inner in ["w", "window"] {
        let sql = format!(
            "SELECT *, window(q.{inner}, '5 minutes') AS outer_w \
             FROM (SELECT window(ts, '1 minute') AS {inner} FROM {v}) q"
        );
        let batches = block_on(async { s.sql(&sql).await?.collect().await })
            .map_err(|e| format!("{sql}: {e}"))?;
        let names: Vec<String> = batches[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, [inner, "outer_w"], "{sql}");
    }
    // An unaliased window over a column called `window` is called `window`, and a window over it follows it.
    let over = format!(
        "SELECT window(window, '5 minutes') FROM (SELECT window(ts, '1 minute') AS window FROM {v})"
    );
    for sql in [
        over.clone(),
        format!("SELECT window(window, '5 minutes') FROM ({over})"),
        format!(
            "SELECT window(window, '5 minutes'), count(*) \
             FROM (SELECT window(ts, '1 minute') AS window FROM {v}) \
             GROUP BY window(window, '5 minutes')"
        ),
    ] {
        let batches = block_on(async { s.sql(&sql).await?.collect().await })
            .map_err(|e| format!("{sql}: {e}"))?;
        assert_eq!(batches[0].schema().field(0).name(), "window", "{sql}");
    }
    Ok(())
}

#[test]
fn a_lambda_variable_called_window_is_not_the_inner_window() -> R {
    // Spark 4.2.0 and 4.3.0: `window` in the lambda's body is its variable, inside an aggregate too.
    let s = utc()?;
    let from = "FROM VALUES (TIMESTAMP '2026-01-01 00:01:30') AS t(ts) \
                GROUP BY window(window(ts, '1 minute'), '5 minutes')";
    let call = "transform(array(1), window -> window + 1)";
    for select in [
        format!("CAST({call} AS STRING)"),
        format!("CAST({call} AS STRING), CAST(count(*) AS STRING)"),
        format!("CAST(max({call}) AS STRING)"),
    ] {
        let sql = format!("SELECT {select} {from}");
        let got = rows(&s, &sql)?;
        assert!(got[0].starts_with("[2]"), "{sql}: {got:?}");
    }
    Ok(())
}

/// Rows of key `a` at 10:00, 10:02 and 10:20 and one of key `b` at 10:03.
const SESSION_ROWS: &str = "FROM VALUES ('a', TIMESTAMP '2020-01-01 10:00:00'), \
    ('a', TIMESTAMP '2020-01-01 10:02:00'), ('b', TIMESTAMP '2020-01-01 10:03:00'), \
    ('a', TIMESTAMP '2020-01-01 10:20:00') AS x(c, ts)";
const CALL: &str = "session_window(ts, '5 minutes')";
/// One group per row of `SESSION_ROWS`, by the start of the row's own range (Spark 4.2.0).
const PER_ROW_STARTS: [&str; 4] = [
    "2020-01-01 10:00:00\t1",
    "2020-01-01 10:02:00\t1",
    "2020-01-01 10:03:00\t1",
    "2020-01-01 10:20:00\t1",
];

/// The error is the refusal to group by a per-row session range, not another analysis failure that
/// happens to name `session_window`.
fn assert_refused(err: &impl std::fmt::Debug, what: &str) {
    let text = format!("{err:?}");
    assert!(
        text.contains("class: KrishivUnsupportedFeature"),
        "{what}: {text}"
    );
    assert!(
        text.contains("write the session_window call in GROUP BY"),
        "{what}: {text}"
    );
}

#[test]
fn a_session_window_grouped_by_position_all_or_alias_merges_sessions() -> R {
    // Spark 4.2.0 (UTC).
    let s = utc()?;
    let merged = [
        "{2020-01-01 10:00:00, 2020-01-01 10:08:00}\t3",
        "{2020-01-01 10:20:00, 2020-01-01 10:25:00}\t1",
    ];
    let by_key = [
        "a\t{2020-01-01 10:00:00, 2020-01-01 10:07:00}\t2",
        "a\t{2020-01-01 10:20:00, 2020-01-01 10:25:00}\t1",
        "b\t{2020-01-01 10:03:00, 2020-01-01 10:08:00}\t1",
    ];
    for (item, tail) in [
        (CALL.to_owned(), "GROUP BY 1"),
        (CALL.to_owned(), "GROUP BY ALL"),
        (format!("{CALL} AS w"), "GROUP BY w"),
        (format!("{CALL} AS w"), "GROUP BY W"),
    ] {
        let sql = format!(
            "SELECT CAST(w AS STRING), CAST(n AS STRING) \
             FROM (SELECT {item}, count(*) AS n {SESSION_ROWS} {tail}) AS q(w, n) ORDER BY 1"
        );
        assert_eq!(rows(&s, &sql)?, merged, "{item} {tail}");
    }
    for (select, tail) in [
        (format!("c, {CALL} AS w, count(*) AS n"), "GROUP BY c, 2"),
        (format!("c, {CALL} AS w, count(*) AS n"), "GROUP BY ALL"),
        (format!("c, {CALL} AS w, count(*) AS n"), "GROUP BY 1, 2"),
        (format!("c, {CALL} AS w, count(*) AS n"), "GROUP BY c, w"),
        (
            format!("c, {CALL} AS w, count(*) AS n"),
            "GROUP BY 1, session_window(ts, '5 minutes')",
        ),
    ] {
        let sql = format!(
            "SELECT c, CAST(w AS STRING), CAST(n AS STRING) \
             FROM (SELECT {select} {SESSION_ROWS} {tail}) ORDER BY 1, 2"
        );
        assert_eq!(rows(&s, &sql)?, by_key, "{select} {tail}");
    }
    let having = format!(
        "SELECT CAST(w AS STRING), CAST(n AS STRING) FROM \
         (SELECT {CALL} AS w, count(*) AS n {SESSION_ROWS} GROUP BY 1 HAVING count(*) > 1)"
    );
    assert_eq!(rows(&s, &having)?, merged[..1]);
    Ok(())
}

#[test]
fn a_session_window_alias_over_a_cte_or_files_merges_sessions() -> R {
    // Spark 4.3.0 (UTC): the alias is the key whatever the input is.
    let s = utc()?;
    let by_key = [
        "a\t{2020-01-01 10:00:00, 2020-01-01 10:07:00}\t2",
        "a\t{2020-01-01 10:20:00, 2020-01-01 10:25:00}\t1",
        "b\t{2020-01-01 10:03:00, 2020-01-01 10:08:00}\t1",
    ];
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("t").to_string_lossy().replace('\\', "/");
    block_on(async {
        s.sql(&format!(
            "CREATE TABLE p USING parquet LOCATION '{path}' AS SELECT * {SESSION_ROWS}"
        ))
        .await?
        .collect()
        .await
    })?;
    let cte = format!("WITH s AS (SELECT * {SESSION_ROWS})");
    for (with, from) in [
        (cte.clone(), "s".to_owned()),
        (
            format!("WITH a AS (SELECT * {SESSION_ROWS}), s(c, ts) AS (SELECT * FROM a)"),
            "s".to_owned(),
        ),
        // The definition's name hides the table of that name, which has no column `w` either.
        (
            format!("WITH p AS (SELECT * {SESSION_ROWS})"),
            "p".to_owned(),
        ),
        (String::new(), format!("parquet.`{path}`")),
    ] {
        for tail in ["GROUP BY c, w", "GROUP BY ALL"] {
            let sql = format!(
                "{with} SELECT c, CAST(w AS STRING), CAST(n AS STRING) FROM \
                 (SELECT c, {CALL} AS w, count(*) AS n FROM {from} {tail}) ORDER BY 1, 2"
            );
            assert_eq!(rows(&s, &sql)?, by_key, "{sql}");
        }
    }
    // Definitions of one name inside each other are not followed without end: the key is then left as
    // written, and refused.
    let mut nested = format!("SELECT c, {CALL} AS w, count(*) FROM s GROUP BY c, w");
    for _ in 0..12 {
        nested = format!("WITH s AS (SELECT * FROM s) SELECT * FROM ({nested})");
    }
    let sql = format!("{cte} SELECT * FROM ({nested})");
    let err = block_on(async { s.sql(&sql).await?.collect().await });
    assert_refused(&err.err().ok_or("no error")?, &sql);
    // Nor are definitions followed deeper in all than one plan may be.
    let wrap = |from: &str| {
        (0..200).fold(format!("SELECT * FROM {from}"), |q, _| {
            format!("SELECT * FROM ({q})")
        })
    };
    let chain = (1..8).fold(format!("{cte}, d0 AS ({})", wrap("s")), |text, at| {
        format!("{text}, d{at} AS ({})", wrap(&format!("d{}", at - 1)))
    });
    let sql = format!("{chain} SELECT c, {CALL} AS w, count(*) FROM d7 GROUP BY c, w");
    let err = block_on(async { s.sql(&sql).await?.collect().await });
    assert_refused(&err.err().ok_or("no error")?, &sql);
    // A column of the definition comes before the alias.
    let sql = format!(
        "WITH s AS (SELECT c, ts, 1 AS w {SESSION_ROWS}) \
         SELECT c, {CALL} AS w, count(*) FROM s GROUP BY c, w, ts"
    );
    let err = block_on(async { s.sql(&sql).await?.collect().await });
    let text = format!("{:?}", err.err().ok_or("no error")?);
    assert!(text.contains("MissingAggregation"), "{text}");
    Ok(())
}

#[test]
fn a_session_window_alias_beside_another_select_alias_merges_sessions() -> R {
    // Spark 4.2.0 (UTC).
    let s = utc()?;
    let from = "FROM VALUES ('a', TIMESTAMP '2020-01-01 10:00:00'), \
        ('a', TIMESTAMP '2020-01-01 10:02:00'), ('b', TIMESTAMP '2020-01-01 10:03:00'), \
        ('A', TIMESTAMP '2020-01-01 10:04:00'), ('a', TIMESTAMP '2020-01-01 10:20:00') AS x(c, ts)";
    let by_upper = [
        "A\t{2020-01-01 10:00:00, 2020-01-01 10:09:00}\t3",
        "A\t{2020-01-01 10:20:00, 2020-01-01 10:25:00}\t1",
        "B\t{2020-01-01 10:03:00, 2020-01-01 10:08:00}\t1",
    ];
    // An input column of the name comes before the alias.
    let by_column = [
        "A\t{2020-01-01 10:00:00, 2020-01-01 10:07:00}\t2",
        "A\t{2020-01-01 10:04:00, 2020-01-01 10:09:00}\t1",
        "A\t{2020-01-01 10:20:00, 2020-01-01 10:25:00}\t1",
        "B\t{2020-01-01 10:03:00, 2020-01-01 10:08:00}\t1",
    ];
    for (key, tail, want) in [
        ("k", "GROUP BY k, w".to_owned(), &by_upper[..]),
        ("k", "GROUP BY w, K".to_owned(), &by_upper[..]),
        ("k", format!("GROUP BY k, {CALL}"), &by_upper[..]),
        ("k", "GROUP BY k, 2".to_owned(), &by_upper[..]),
        ("k", "GROUP BY 1, w".to_owned(), &by_upper[..]),
        ("k", "GROUP BY ALL".to_owned(), &by_upper[..]),
        ("c", "GROUP BY c, w".to_owned(), &by_column[..]),
    ] {
        let sql = format!(
            "SELECT k, CAST(w AS STRING), CAST(n AS STRING) \
             FROM (SELECT upper(c) AS {key}, {CALL} AS w, count(*) AS n {from} {tail}) \
             AS q(k, w, n) ORDER BY 1, 2"
        );
        assert_eq!(rows(&s, &sql)?, want, "{key}: {tail}");
    }
    Ok(())
}

#[test]
fn a_session_window_field_or_cast_as_the_grouping_key_does_not_merge() -> R {
    // Spark 4.2.0: one group per row's own range.
    let s = utc()?;
    for tail in ["GROUP BY 1", "GROUP BY ALL", "GROUP BY s"] {
        let sql = format!(
            "SELECT CAST(s AS STRING), CAST(n AS STRING) FROM \
             (SELECT {CALL}.start AS s, count(*) AS n {SESSION_ROWS} {tail}) ORDER BY 1"
        );
        assert_eq!(rows(&s, &sql)?, PER_ROW_STARTS, "{tail}");
    }
    let cast = format!(
        "SELECT CAST({CALL} AS STRING) AS s, CAST(count(*) AS STRING) {SESSION_ROWS} GROUP BY 1 \
         ORDER BY 1"
    );
    assert_eq!(
        rows(&s, &cast)?,
        [
            "{2020-01-01 10:00:00, 2020-01-01 10:05:00}\t1",
            "{2020-01-01 10:02:00, 2020-01-01 10:07:00}\t1",
            "{2020-01-01 10:03:00, 2020-01-01 10:08:00}\t1",
            "{2020-01-01 10:20:00, 2020-01-01 10:25:00}\t1",
        ]
    );
    Ok(())
}

#[test]
fn grouping_a_session_window_column_of_a_subquery_is_refused_not_split() -> R {
    // Spark 4.2.0 merges each of these; Krishiv does not yet, and says so.
    let s = utc()?;
    let sub = format!("(SELECT c, {CALL} AS w {SESSION_ROWS})");
    for sql in [
        format!("SELECT w, count(*) FROM {sub} GROUP BY w"),
        format!("SELECT w, count(*) FROM {sub} GROUP BY 1"),
        format!("SELECT w, count(*) FROM {sub} GROUP BY ALL"),
        format!("SELECT q.w, count(*) FROM {sub} AS q GROUP BY q.w"),
        format!("SELECT z, count(*) FROM {sub} AS q(c, z) GROUP BY z"),
        format!("SELECT w AS z, count(*) FROM {sub} GROUP BY z"),
        format!("SELECT c, w, count(*) FROM (SELECT * FROM {sub} WHERE c = 'a') GROUP BY c, w"),
        format!("WITH s AS {sub} SELECT c, w, count(*) FROM s GROUP BY c, w"),
        format!(
            "SELECT w, count(*) FROM (SELECT * FROM {sub} UNION ALL SELECT * FROM {sub}) GROUP BY w"
        ),
        format!("SELECT DISTINCT w FROM {sub}"),
        format!("SELECT DISTINCT {CALL} {SESSION_ROWS}"),
        format!("SELECT w, count(*) FROM {sub} GROUP BY ROLLUP(w)"),
    ] {
        let err = block_on(async { s.sql(&sql).await?.collect().await });
        assert_refused(&err.err().ok_or_else(|| format!("no error: {sql}"))?, &sql);
    }
    // The subquery's column read, filtered or grouped by a field stays usable.
    let field = format!(
        "SELECT CAST(w.start AS STRING), CAST(count(*) AS STRING) FROM {sub} GROUP BY w.start \
         ORDER BY 1"
    );
    assert_eq!(rows(&s, &field)?, PER_ROW_STARTS);
    let count = format!("SELECT CAST(count(DISTINCT w) AS STRING) FROM {sub}");
    assert_eq!(rows(&s, &count)?, ["4"]);
    Ok(())
}

#[test]
fn a_grouping_set_naming_the_keys_again_is_the_same_grouping() -> R {
    // The keys written twice differ only in where they were written.
    let s = utc()?;
    let q = |tail: &str| {
        format!(
            "SELECT c, CAST(w AS STRING), CAST(n AS STRING) FROM (SELECT c, {CALL} AS w, \
             count(*) AS n {SESSION_ROWS} GROUP BY {tail}) ORDER BY 1, 2"
        )
    };
    let plain = rows(&s, &q("c, w"))?;
    assert_eq!(rows(&s, &q("c, w GROUPING SETS ((c, w))"))?, plain);
    Ok(())
}

#[test]
fn a_session_window_in_one_grouping_set_with_every_key_merges_sessions() -> R {
    // Spark 4.2.0 (UTC).
    let s = utc()?;
    let merged = [
        "{2020-01-01 10:00:00, 2020-01-01 10:08:00}\t3",
        "{2020-01-01 10:20:00, 2020-01-01 10:25:00}\t1",
    ];
    let by_column = [
        "a\t{2020-01-01 10:00:00, 2020-01-01 10:07:00}\t2",
        "a\t{2020-01-01 10:20:00, 2020-01-01 10:25:00}\t1",
        "b\t{2020-01-01 10:03:00, 2020-01-01 10:08:00}\t1",
    ];
    for set in ["(1)", "(w)", CALL] {
        let sql = format!(
            "SELECT CAST(w AS STRING), CAST(n AS STRING) FROM (SELECT {CALL} AS w, count(*) AS n \
             {SESSION_ROWS} GROUP BY GROUPING SETS (({set}))) ORDER BY 1"
        );
        assert_eq!(rows(&s, &sql)?, merged, "{set}");
    }
    let sql = format!(
        "SELECT c, CAST(w AS STRING), CAST(n AS STRING) FROM (SELECT c, {CALL} AS w, count(*) AS n \
         {SESSION_ROWS} GROUP BY GROUPING SETS ((c, 2))) ORDER BY 1, 2"
    );
    assert_eq!(rows(&s, &sql)?, by_column);
    // Spark answers these two as well (the groups once per set); Krishiv does not yet, and says so.
    for (sets, want) in [
        ("(c, 2), (c, 2)", "several grouping sets"),
        ("(c, 2), (2)", "several grouping sets"),
    ] {
        let sql = format!(
            "SELECT c, {CALL} AS w, count(*) {SESSION_ROWS} GROUP BY GROUPING SETS ({sets})"
        );
        let err = block_on(async { s.sql(&sql).await?.collect().await });
        let text = format!("{:?}", err.err().ok_or_else(|| format!("no error: {sql}"))?);
        assert!(text.contains("class: KrishivUnsupportedFeature"), "{text}");
        assert!(text.contains(want), "{text}");
    }
    // A key only the set holds is refused, not grouped on after the sessions merged without it.
    let sql =
        format!("SELECT {CALL} AS w, count(*) {SESSION_ROWS} GROUP BY 1 GROUPING SETS ((1, c))");
    let err = block_on(async { s.sql(&sql).await?.collect().await });
    let text = format!("{:?}", err.err().ok_or_else(|| format!("no error: {sql}"))?);
    assert!(text.contains("class: KrishivUnsupportedFeature"), "{text}");
    assert!(text.contains("differs from the grouping keys"), "{text}");
    // The session key written twice reaches the stages once at most: refused, not run twice.
    let sql =
        format!("SELECT {CALL} AS w, count(*) {SESSION_ROWS} GROUP BY 1, 1 GROUPING SETS ((1, 1))");
    let err = block_on(async { s.sql(&sql).await?.collect().await });
    let text = format!("{:?}", err.err().ok_or_else(|| format!("no error: {sql}"))?);
    assert!(text.contains("class: KrishivUnsupportedFeature"), "{text}");
    // A set without the window fails in Spark too.
    let sql =
        format!("SELECT {CALL} AS w, count(*) {SESSION_ROWS} GROUP BY GROUPING SETS ((1), ())");
    let err = block_on(async { s.sql(&sql).await?.collect().await });
    let text = format!("{:?}", err.err().ok_or("no error")?);
    assert!(
        text.contains("Grouping Session should not be null"),
        "{text}"
    );
    Ok(())
}

#[test]
fn a_session_window_in_a_rollup_by_position_or_beside_a_column_alias_errors_as_spark_does() -> R {
    let s = utc()?;
    for (tail, want) in [
        ("GROUP BY ROLLUP(1)", "Grouping Session should not be null"),
        ("GROUP BY CUBE(1)", "Grouping Session should not be null"),
    ] {
        let sql = format!("SELECT {CALL} AS w, count(*) {SESSION_ROWS} {tail}");
        let err = block_on(async { s.sql(&sql).await?.collect().await });
        let text = format!("{:?}", err.err().ok_or_else(|| format!("no error: {sql}"))?);
        assert!(text.contains(want), "{sql}: {text}");
    }
    // The name is the input column `ts` first.
    let sql = format!("SELECT {CALL} AS ts, count(*) {SESSION_ROWS} GROUP BY ts");
    let err = block_on(async { s.sql(&sql).await?.collect().await });
    let text = format!("{:?}", err.err().ok_or("no error")?);
    assert!(text.contains("MissingAggregation"), "{text}");
    Ok(())
}

/// A grouping alias holding a nondeterministic call (`rand`, `uniform`, ..) is not expanded: each stage would
/// bind its own values. Spark answers such a query; Krishiv refuses it by name.
#[test]
fn a_nondeterministic_alias_is_not_a_session_grouping_key() -> R {
    let s = utc()?;
    for key in ["floor(rand() * 2)", "floor(uniform(0, 2))"] {
        let sql = format!("SELECT {key} AS k, {CALL} AS w, count(*) {SESSION_ROWS} GROUP BY k, w");
        let err = block_on(async { s.sql(&sql).await?.collect().await });
        let text = format!("{:?}", err.err().ok_or_else(|| format!("no error: {sql}"))?);
        assert!(
            text.contains("KrishivUnsupportedFeature")
                && text.contains("a session window grouped beside an alias that calls a nondeterministic function"),
            "{sql}: {text}"
        );
    }
    Ok(())
}

/// An input column called like the alias (or `all`) comes first even where the input's names are not listed
/// in the plan (a view, `SELECT *`): Spark raises, the call is not rewritten to a merge.
#[test]
fn an_input_column_named_like_the_alias_or_all_wins_over_a_view_or_a_star() -> R {
    let s = utc()?;
    block_on(async {
        s.sql(&format!(
            "CREATE TEMPORARY VIEW v AS SELECT * {SESSION_ROWS}"
        ))
        .await?
        .collect()
        .await
    })?;
    block_on(async {
        s.sql(
            "CREATE TEMPORARY VIEW va AS SELECT c AS `all`, ts FROM VALUES \
             ('a', TIMESTAMP '2020-01-01 10:00:00') AS x(c, ts)",
        )
        .await?
        .collect()
        .await
    })?;
    for sql in [
        format!("SELECT {CALL} AS c, count(*) FROM v GROUP BY c"),
        format!("SELECT {CALL} AS c, count(*) FROM (SELECT * {SESSION_ROWS}) GROUP BY c"),
        format!("SELECT {CALL}, count(*) FROM va GROUP BY ALL"),
    ] {
        let err = block_on(async { s.sql(&sql).await?.collect().await });
        let text = format!("{:?}", err.err().ok_or_else(|| format!("no error: {sql}"))?);
        assert!(text.contains("MissingAggregation"), "{sql}: {text}");
    }
    Ok(())
}

#[test]
fn a_dataframe_session_window_key_merges_and_a_selected_one_is_refused() -> R {
    use krishiv_session::functions::{call_function, col, lit};
    let s = utc()?;
    let df = block_on(s.sql(&format!("SELECT c, ts {SESSION_ROWS}")))?;
    let window = || call_function("session_window", [col("ts"), lit("5 minutes")]).alias("w");
    let count = || [call_function("count", [lit(1)]).alias("n")];
    // Spark 4.2.0: 10:00, 10:02 and 10:03 are one session, 10:20 another.
    block_on(
        df.group_by([window()])
            .agg(count())
            .create_or_replace_temp_view("merged"),
    )?;
    assert_eq!(
        rows(
            &s,
            "SELECT CAST(w AS STRING), CAST(n AS STRING) FROM merged ORDER BY 1"
        )?,
        [
            "{2020-01-01 10:00:00, 2020-01-01 10:08:00}\t3",
            "{2020-01-01 10:20:00, 2020-01-01 10:25:00}\t1",
        ]
    );
    let selected = df.select([window()]).group_by([col("w")]).agg(count());
    let err = block_on(selected.collect())
        .err()
        .ok_or("expected a refusal")?;
    assert_refused(&err, "a selected session_window column");
    // A temporary view stores the analyzed plan: the range column stays refused when it is read back,
    // also through a rename and a view over that view.
    block_on(
        df.select([col("c"), window()])
            .create_or_replace_temp_view("sel"),
    )?;
    let run = |sql: &str| block_on(async { s.sql(sql).await?.collect().await });
    block_on(df.select([window()]).create_or_replace_temp_view("only"))?;
    block_on(async {
        s.table("sel")
            .select([col("c"), col("w").alias("z")])
            .create_or_replace_temp_view("renamed")
            .await
    })?;
    for sql in [
        "SELECT w, count(*) FROM sel GROUP BY w",
        "SELECT c, w, count(*) FROM sel GROUP BY ALL",
        "SELECT DISTINCT w FROM only",
        "SELECT z, count(*) FROM renamed GROUP BY z",
    ] {
        let err = run(sql).err().ok_or_else(|| format!("no error: {sql}"))?;
        assert_refused(&err, sql);
    }
    assert_eq!(
        rows(&s, "SELECT CAST(count(DISTINCT w) AS STRING) FROM sel")?,
        ["4"]
    );
    Ok(())
}

/// Over a table, a join and `SELECT *` (inputs whose columns the plan does not list) the alias and `ALL`
/// merge sessions, and an input column called like the alias or `all` wins over them (`MISSING_AGGREGATION`).
#[test]
fn the_alias_and_all_merge_over_a_table_a_join_and_a_star_unless_a_column_shadows_them() -> R {
    let s = utc()?;
    let run = |sql: String| block_on(async { s.sql(&sql).await?.collect().await });
    run(format!(
        "CREATE TEMPORARY VIEW v AS SELECT * {SESSION_ROWS}"
    ))?;
    run("CREATE TABLE t USING parquet AS SELECT * FROM v".to_owned())?;
    run("CREATE TEMPORARY VIEW wv AS SELECT c, ts, 1 AS w FROM v".to_owned())?;
    run("CREATE TEMPORARY VIEW av AS SELECT c, ts, 1 AS `all` FROM v".to_owned())?;
    let merged = [
        "{2020-01-01 10:00:00, 2020-01-01 10:08:00}\t3",
        "{2020-01-01 10:20:00, 2020-01-01 10:25:00}\t1",
    ];
    let inputs = [
        "t",
        "v JOIN (SELECT DISTINCT c AS k FROM v) j ON v.c = j.k",
        "(SELECT * FROM v)",
    ];
    for from in inputs {
        for tail in ["GROUP BY ALL", "GROUP BY w", "GROUP BY 1"] {
            let sql = format!(
                "SELECT CAST(w AS STRING), CAST(n AS STRING) \
                 FROM (SELECT {CALL} AS w, count(*) AS n FROM {from} {tail}) ORDER BY 1"
            );
            assert_eq!(rows(&s, &sql)?, merged, "{from} {tail}");
        }
    }
    for (from, tail) in [
        ("wv", "GROUP BY w"),
        ("(SELECT * FROM wv)", "GROUP BY w"),
        ("wv JOIN (SELECT 'a' AS k) j ON wv.c = j.k", "GROUP BY w"),
        ("av", "GROUP BY ALL"),
        ("(SELECT * FROM av)", "GROUP BY ALL"),
        // An input whose columns cannot be listed is not guessed at.
        (
            "(WITH c AS (SELECT * FROM wv) SELECT * FROM c)",
            "GROUP BY w",
        ),
    ] {
        let err = run(format!(
            "SELECT {CALL} AS w, count(*) AS n FROM {from} {tail}"
        ));
        let text = format!(
            "{:?}",
            err.err().ok_or_else(|| format!("no error: {from}"))?
        );
        assert!(text.contains("MissingAggregation"), "{from} {tail}: {text}");
    }
    Ok(())
}

#[test]
fn an_over_clause_does_not_cover_the_inner_window_of_a_nested_group() -> R {
    // Spark 4.3.0: the function of an `OVER` clause is not a group aggregate, so its `window` is
    // read per group row and is missing from the grouping; an aggregate inside it covers it.
    let s = utc()?;
    let query = |item: &str| {
        format!(
            "SELECT CAST({item} AS STRING) FROM VALUES (TIMESTAMP '2020-01-01 00:00:00') AS t(ts) \
             GROUP BY window(window(ts, '1 minute'), '5 minutes')"
        )
    };
    for item in [
        "count(window) OVER ()",
        "any_value(window) OVER ()",
        "max(window.start) OVER ()",
        "count(*) OVER (PARTITION BY window)",
    ] {
        let Err(error) = rows(&s, &query(item)) else {
            return Err(format!("{item} must be refused").into());
        };
        let error = error.to_string();
        assert!(
            error.contains("[MISSING_AGGREGATION] The non-aggregating expression \"window\""),
            "{item}: {error}"
        );
    }
    for item in [
        "count(window)",
        "sum(count(window)) OVER ()",
        "row_number() OVER (ORDER BY count(window))",
    ] {
        assert_eq!(rows(&s, &query(item))?, ["1"], "{item}");
    }
    Ok(())
}
