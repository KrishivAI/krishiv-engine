// SPDX-License-Identifier: Apache-2.0
//! `EXPLAIN` and `DataFrame::explain`: Spark 4.2's section layout and mode
//! semantics (probed on 4.2.0), and snapshots of TPC-H Q1, Q3, Q9 and Q18.
#![cfg(test)]

use crate::common;

use arrow_array::cast::AsArray;
use arrow_schema::DataType as T;
use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_session::{ExplainMode, Session};

/// A session over empty TPC-H tables (plans do not depend on data).
fn tpch() -> Session {
    let s = Session::new().unwrap();
    common::register(&s, 0);
    s
}

use common::query;

/// The single `plan` value `EXPLAIN` returns.
fn explain_sql(s: &Session, sql: &str) -> String {
    let df = block_on(s.sql(sql)).unwrap();
    let schema = block_on(df.schema()).unwrap();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(schema.field(0).name(), "plan");
    assert_eq!(schema.field(0).data_type(), &T::Utf8View);
    let batches = block_on(df.collect()).unwrap();
    let rows: Vec<&str> = batches
        .iter()
        .flat_map(|b| b.column(0).as_string_view().iter().flatten())
        .collect();
    // A planning failure is one row per line, as in Spark; a plan is one row.
    if !rows[0].starts_with("Error occurred during query planning: ") {
        assert_eq!(rows.len(), 1);
    } else {
        assert_eq!(rows[0], "Error occurred during query planning: ");
        assert!(rows.len() > 1, "{rows:?}");
        assert!(rows.iter().all(|r| !r.contains('\n')), "{rows:?}");
    }
    rows.join("\n")
}

fn headers(text: &str) -> Vec<&str> {
    text.lines().filter(|l| l.starts_with("== ")).collect()
}

const ALL: [&str; 4] = [
    "== Parsed Logical Plan ==",
    "== Analyzed Logical Plan ==",
    "== Optimized Logical Plan ==",
    "== Physical Plan ==",
];

#[test]
fn modes_print_spark_sections() {
    let s = tpch();
    let q = "SELECT n_name FROM nation WHERE n_regionkey > 1 ORDER BY n_name LIMIT 2";
    let simple = explain_sql(&s, &format!("EXPLAIN {q}"));
    assert_eq!(headers(&simple), ["== Physical Plan =="]);
    assert!(simple.ends_with("\n\n"), "{simple:?}");
    let extended = explain_sql(&s, &format!("EXPLAIN EXTENDED {q}"));
    assert_eq!(headers(&extended), ALL);
    assert!(
        extended.contains("== Analyzed Logical Plan ==\nn_name: string\n"),
        "{extended}"
    );
    assert!(
        extended.ends_with("\n") && !extended.ends_with("\n\n"),
        "{extended:?}"
    );
    let cost = explain_sql(&s, &format!("EXPLAIN COST {q}"));
    assert_eq!(headers(&cost), [ALL[2], ALL[3]]);
    assert!(
        cost.lines()
            .nth(1)
            .unwrap()
            .contains(", Statistics(sizeInBytes="),
        "{cost}"
    );
    assert!(cost.ends_with("\n\n"), "{cost:?}");
    let formatted = explain_sql(&s, &format!("EXPLAIN FORMATTED {q}"));
    assert_eq!(headers(&formatted), ["== Physical Plan =="]);
    assert!(formatted.contains("\n(1) "), "{formatted}");
    assert!(formatted.ends_with("\n\n"), "{formatted:?}");
    let codegen = explain_sql(&s, &format!("EXPLAIN CODEGEN {q}"));
    assert_eq!(codegen, "Found 0 WholeStageCodegen subtrees.\n");
}

/// The optimized plan's node lines of an `EXPLAIN COST` text.
fn optimized_nodes(text: &str) -> Vec<&str> {
    text.lines()
        .skip_while(|l| *l != "== Optimized Logical Plan ==")
        .skip(1)
        .take_while(|l| !l.is_empty())
        .collect()
}

#[test]
fn cost_prints_statistics_after_every_node_in_sparks_layout() {
    let s = tpch();
    let q = "SELECT n_name, count(*) AS c FROM nation WHERE n_regionkey > 1 GROUP BY n_name";
    let cost = explain_sql(&s, &format!("EXPLAIN COST {q}"));
    let nodes = optimized_nodes(&cost);
    assert!(nodes.len() >= 4, "{cost}");
    // `<node>, Statistics(sizeInBytes=<size>, rowCount=<n>)` on every line,
    // the byte size as Spark's `bytesToString` prints it.
    let layout = |l: &str| {
        let (_, stats) = l.rsplit_once(", Statistics(sizeInBytes=")?;
        let (size, rows) = stats.strip_suffix(')')?.split_once(", rowCount=")?;
        let (number, unit) = size.split_once(' ')?;
        (number.parse::<f64>().is_ok()
            && ["B", "KiB", "MiB", "GiB"].contains(&unit)
            && rows
                .chars()
                .all(|c| c.is_ascii_digit() || ".E+".contains(c)))
        .then_some(())
    };
    for line in &nodes {
        assert!(layout(line).is_some(), "{line}\n{cost}");
    }
    // The empty tables the session registers: one row is the estimate's
    // floor for a scan without a row count, so a node's rows do not
    // exceed its input's.
    assert!(nodes[0].starts_with("Aggregate"), "{cost}");
    let row_count = |l: &str| -> f64 {
        let n = l.rsplit_once("rowCount=").unwrap().1.trim_end_matches(')');
        n.parse().unwrap()
    };
    // Parents print before children: the rows never grow toward a child's
    // parent, so each node's count is at most its input's (nodes after the
    // first are inputs, in order down a chain).
    for pair in nodes.windows(2) {
        assert!(row_count(pair[0]) <= row_count(pair[1]), "{cost}");
    }
    // The plain optimized plan prints none.
    let extended = explain_sql(&s, &format!("EXPLAIN EXTENDED {q}"));
    assert!(!extended.contains("Statistics("), "{extended}");
}

#[test]
fn cost_of_tpch_q3_at_a_tiny_scale() {
    let s = Session::new().unwrap();
    common::register_with(&s, 8, true);
    insta::assert_snapshot!(
        "cost_q03",
        explain_sql(&s, &format!("EXPLAIN COST {}", query(3)))
    );
}

#[test]
fn formatted_numbers_children_first() {
    let s = tpch();
    let text = explain_sql(
        &s,
        "EXPLAIN FORMATTED SELECT n_name FROM nation WHERE n_regionkey > 1",
    );
    let outline: Vec<&str> = text.lines().skip(1).take_while(|l| !l.is_empty()).collect();
    let ids: Vec<usize> = outline
        .iter()
        .map(|l| {
            l.rsplit_once('(')
                .unwrap()
                .1
                .trim_end_matches(')')
                .parse()
                .unwrap()
        })
        .collect();
    // A chain: the root has the largest id, the leaf id 1.
    assert_eq!(ids, (1..=ids.len()).rev().collect::<Vec<_>>(), "{text}");
    for id in 1..=ids.len() {
        assert!(text.contains(&format!("\n({id}) ")), "{text}");
    }
}

#[test]
fn a_query_that_does_not_analyze_is_text_not_an_error() {
    let s = tpch();
    // Simple and formatted: Spark's line, then the reason (Spark 4.2.0 run).
    for mode in ["", "FORMATTED"] {
        for (query, class, name) in [
            ("SELECT nope FROM nation", "UNRESOLVED_COLUMN", "nope"),
            (
                "SELECT * FROM missing",
                "TABLE_OR_VIEW_NOT_FOUND",
                "missing",
            ),
            (
                "SELECT * FROM parquet.`/nonexistent/trips`",
                "PATH_NOT_FOUND",
                "nonexistent/trips",
            ),
        ] {
            let t = explain_sql(&s, &format!("EXPLAIN {mode} {query}"));
            let mut lines = t.lines();
            assert_eq!(
                lines.next(),
                Some("Error occurred during query planning: "),
                "{t}"
            );
            assert!(lines.next().is_some_and(|l| l.contains(class)), "{t}");
            assert!(t.contains(name), "{t}");
        }
    }
    let t = explain_sql(&s, "EXPLAIN EXTENDED SELECT nope FROM nation");
    assert_eq!(headers(&t), [ALL[0], ALL[1]]);
    assert!(t.contains("UNRESOLVED_COLUMN"), "{t}");
    let t = explain_sql(&s, "EXPLAIN COST SELECT * FROM missing");
    assert!(t.contains("TABLE_OR_VIEW_NOT_FOUND"), "{t}");
    assert_eq!(headers(&t), [ALL[2], ALL[3]]);
    let t = explain_sql(&s, "EXPLAIN CODEGEN SELECT * FROM missing");
    assert!(t.contains("TABLE_OR_VIEW_NOT_FOUND"), "{t}");
}

#[test]
fn spark_3_5_tells_the_reason_under_the_plan_header() {
    let s = Session::builder()
        .profile(krishiv_plan::analyzer::SparkProfile::V3_5)
        .build()
        .unwrap();
    let t = explain_sql(&s, "EXPLAIN SELECT * FROM missing");
    assert!(
        t.starts_with("== Physical Plan ==\norg.apache.spark.sql.AnalysisException: "),
        "{t}"
    );
    assert!(t.contains("TABLE_OR_VIEW_NOT_FOUND"), "{t}");
    assert!(t.contains("missing"), "{t}");
}

#[test]
fn syntax_errors_and_unsupported_statements_are_errors() {
    let s = tpch();
    let e = block_on(s.sql("EXPLAIN SELECT 1 +")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::ParseSyntaxError);
    let e = block_on(s.sql("EXPLAIN LOGICAL SELECT 1")).unwrap_err();
    assert_eq!(e.error_class().name(), "INVALID_STATEMENT_OR_CLAUSE");
    let e = block_on(s.sql("EXPLAIN EXPLAIN SELECT 1")).unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
}

#[test]
fn dataframe_explain_raises_analysis_errors() {
    let s = tpch();
    let e = block_on(s.table("missing").explain(ExplainMode::Extended)).unwrap_err();
    assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND");
    let df = s.table("nation");
    for (mode, first) in [
        (ExplainMode::Simple, "== Physical Plan =="),
        (ExplainMode::Formatted, "== Physical Plan =="),
        (ExplainMode::Cost, "== Optimized Logical Plan =="),
        (ExplainMode::Extended, "== Parsed Logical Plan =="),
    ] {
        let t = block_on(df.explain(mode)).unwrap();
        assert_eq!(t.lines().next(), Some(first));
    }
    let t = block_on(df.explain(ExplainMode::Codegen)).unwrap();
    assert_eq!(t, "Found 0 WholeStageCodegen subtrees.\n");
}

#[test]
fn explain_leaves_no_trace_in_the_catalog() {
    let s = tpch();
    let before = s.temp_table_names();
    explain_sql(&s, "EXPLAIN EXTENDED SELECT 1");
    assert_eq!(s.temp_table_names(), before);
}

fn logical_and_physical(s: &Session, q: usize) -> String {
    // The unresolved plan's expression ids and the physical operators move
    // with the planner; the snapshot is the whole EXTENDED text.
    explain_sql(s, &format!("EXPLAIN EXTENDED {}", query(q)))
}

#[test]
fn tpch_q1_q3_q9_q18_snapshots() {
    let s = tpch();
    insta::assert_snapshot!("q01", logical_and_physical(&s, 1));
    insta::assert_snapshot!("q03", logical_and_physical(&s, 3));
    insta::assert_snapshot!("q09", logical_and_physical(&s, 9));
    insta::assert_snapshot!("q18", logical_and_physical(&s, 18));
}

#[test]
fn cost_of_a_query_that_fails_after_analysis_repeats_the_error() {
    let s = tpch();
    // Analyzes, but the planner has no window form of `hll_sketch_agg` yet.
    let q = "SELECT hll_sketch_agg(n_nationkey) OVER (PARTITION BY n_regionkey) FROM nation";
    // The query analyzes; only planning fails.
    block_on(block_on(s.sql(q)).unwrap().schema()).unwrap();
    let t = explain_sql(&s, &format!("EXPLAIN COST {q}"));
    // Spark's layout for a failed COST (oracle 4.2.0): the error, then it
    // again under the optimized and physical headers.
    let err = t.split("\n\n").next().unwrap();
    assert!(err.contains("window aggregate"), "{t}");
    assert_eq!(
        t,
        format!("{err}\n\n== Optimized Logical Plan ==\n{err}\n\n== Physical Plan ==\n{err}\n\n")
    );
}

/// The batches `EXPLAIN` returns carry the frame's schema: `plan` is nullable
/// (Spark's `ExplainCommand` output), also in what executes, so a consumer
/// writing them under `df.schema()` accepts them. The same holds for any union
/// whose nullable input is proven empty.
#[test]
fn collected_batches_carry_the_frames_nullability() {
    let s = Session::new().unwrap();
    for sql in [
        "EXPLAIN SELECT 1 AS x",
        "SELECT 'a' AS x UNION ALL (SELECT CAST(NULL AS STRING) AS x LIMIT 0)",
    ] {
        let df = block_on(s.sql(sql)).unwrap();
        let schema = block_on(df.schema()).unwrap();
        assert!(schema.field(0).is_nullable(), "{sql}");
        for batch in block_on(df.collect()).unwrap() {
            assert_eq!(batch.schema().fields(), schema.fields(), "{sql}");
        }
    }
}

/// `EXPLAIN INCREMENTAL` (P4-T046, shell): one `plan` row with the five fixed sections.
#[test]
fn explain_incremental_prints_the_fixed_sections() {
    let s = Session::new().unwrap();
    let text = explain_sql(&s, "EXPLAIN INCREMENTAL SELECT 1 AS x");
    assert_eq!(headers(&text), krishiv_sql::explain_incremental::SECTIONS);
}

/// `REFRESH MATERIALIZED VIEW` parses but the session refuses it until the views run.
#[test]
fn refresh_materialized_view_is_refused() {
    let s = Session::new().unwrap();
    let e = block_on(s.sql("REFRESH MATERIALIZED VIEW mv FULL"))
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
}

/// One section's lines of an `EXPLAIN INCREMENTAL` text.
fn section<'a>(text: &'a str, name: &str) -> Vec<&'a str> {
    text.lines()
        .skip_while(|l| *l != format!("== {name} =="))
        .skip(1)
        .take_while(|l| !l.starts_with("== "))
        .collect()
}

#[test]
fn explain_incremental_of_an_aggregate_shows_its_plan_and_state() {
    let s = tpch();
    let text = explain_sql(
        &s,
        "EXPLAIN INCREMENTAL SELECT n_regionkey, count(*) AS n FROM nation GROUP BY n_regionkey",
    );
    let plan = section(&text, "Incremental Plan").join("\n");
    assert!(plan.contains("IncAggregate #"), "{text}");
    assert!(plan.contains("DeltaScan #"), "{text}");
    let state = section(&text, "State per Operator").join("\n");
    assert!(state.contains("IncAggregate: unbounded"), "{text}");
    assert_eq!(
        section(&text, "Refresh-Level Reasons"),
        ["(none)"],
        "{text}"
    );
    assert_eq!(section(&text, "Operator Annotations"), ["(none)"], "{text}");
    assert_eq!(section(&text, "Lints"), ["(none)"], "{text}");
}

#[test]
fn explain_incremental_of_a_top_n_shows_its_plan() {
    let s = tpch();
    let text = explain_sql(
        &s,
        "EXPLAIN INCREMENTAL SELECT n_name FROM nation ORDER BY n_name LIMIT 3",
    );
    let plan = section(&text, "Incremental Plan").join("\n");
    assert!(plan.contains("TopN #"), "{text}");
    assert_eq!(
        section(&text, "Refresh-Level Reasons"),
        ["(none)"],
        "{text}"
    );
}

#[test]
fn explain_incremental_reasons() {
    let s = tpch();
    let one = explain_sql(&s, "EXPLAIN INCREMENTAL SELECT n_name FROM nation LIMIT 3");
    assert_eq!(
        section(&one, "Refresh-Level Reasons"),
        [
            "non_incremental_operator(limit): the query has an operator with no \
          incremental rule: LIMIT, OFFSET or TAIL with no ORDER BY"
        ],
        "{one}"
    );
    assert_eq!(
        section(&one, "Incremental Plan"),
        ["(none: every refresh recomputes the whole result)"],
        "{one}"
    );
    // Every reason, in precedence order: a non-deterministic column beside an outer join.
    let both = explain_sql(
        &s,
        "EXPLAIN INCREMENTAL SELECT n_name, rand() AS x, \
         (SELECT r_name FROM region WHERE r_regionkey = n_regionkey) AS r FROM nation",
    );
    let lines: Vec<&str> = section(&both, "Refresh-Level Reasons")
        .into_iter()
        .map(|l| l.split_once(": ").expect("id: text").0)
        .collect();
    assert_eq!(lines.len(), 2, "{both}");
    assert!(
        lines.contains(&"non_incremental_operator(outer_join)"),
        "{both}"
    );
    assert!(lines.contains(&"non_deterministic_expression"), "{both}");
    let ranks: Vec<u8> = lines
        .iter()
        .map(|l| krishiv_plan::ivm::reason::RefreshReason::from_name(l).precedence())
        .collect();
    assert!(ranks.is_sorted(), "{both}");
}

#[test]
fn explain_incremental_fp_fallback() {
    let s = tpch();
    let text = explain_sql(
        &s,
        "EXPLAIN INCREMENTAL SELECT n_regionkey, sum(CAST(n_nationkey AS DOUBLE)) AS s \
         FROM nation GROUP BY n_regionkey",
    );
    assert_eq!(
        section(&text, "Operator Annotations"),
        [
            "recompute_touched_groups(float_aggregate): recomputes only the groups a change \
          touches, because a floating-point result cannot be adjusted exactly"
        ],
        "{text}"
    );
    assert_eq!(
        section(&text, "Refresh-Level Reasons"),
        ["(none)"],
        "{text}"
    );
}

#[test]
fn explain_incremental_of_a_never_view_names_the_mode() {
    let s = tpch();
    let text = explain_sql(
        &s,
        "EXPLAIN INCREMENTAL CREATE MATERIALIZED VIEW v INCREMENTAL NEVER \
         AS SELECT n_regionkey, count(*) AS c FROM nation GROUP BY n_regionkey",
    );
    assert_eq!(
        section(&text, "Refresh-Level Reasons"),
        ["incremental_never: the view is declared INCREMENTAL NEVER"],
        "{text}"
    );
    assert_eq!(
        section(&text, "Incremental Plan"),
        ["(none: every refresh recomputes the whole result)"],
        "{text}"
    );
    assert_eq!(
        section(&text, "State per Operator"),
        ["(none: every refresh recomputes the whole result)"],
        "{text}"
    );
}

#[test]
fn explain_incremental_lints_an_all_columns_key_without_a_primary_key() {
    let s = tpch();
    let q = "SELECT DISTINCT n_regionkey FROM nation";
    let text = explain_sql(&s, &format!("EXPLAIN INCREMENTAL {q}"));
    assert!(text.contains("ALL_COLUMNS_KEY_NO_PRIMARY_KEY"), "{text}");
    let keyed = explain_sql(
        &s,
        &format!("EXPLAIN INCREMENTAL CREATE MATERIALIZED VIEW v PRIMARY KEY (n_regionkey) AS {q}"),
    );
    assert_eq!(section(&keyed, "Lints"), ["(none)"], "{keyed}");
}

/// A non-deterministic value column under a declared key (M5 §3): incremental, with the serving index at the root;
/// names match by the session's case rule, and without a usable key the reason stays.
#[test]
fn explain_incremental_takes_a_nondeterministic_value_column_under_a_primary_key() {
    let s = tpch();
    let q = "SELECT n_regionkey, count(*) AS c, rand() AS r FROM nation GROUP BY n_regionkey";
    let explain = |key: &str| {
        explain_sql(
            &s,
            &format!("EXPLAIN INCREMENTAL CREATE MATERIALIZED VIEW v {key} AS {q}"),
        )
    };
    let keyed = explain("PRIMARY KEY (N_RegionKey)");
    assert_eq!(
        section(&keyed, "Refresh-Level Reasons"),
        ["(none)"],
        "{keyed}"
    );
    assert!(
        section(&keyed, "Incremental Plan")[0].contains("ServeIndex"),
        "{keyed}"
    );
    for key in ["", "PRIMARY KEY (c)", "PRIMARY KEY (n_regionkey, r)"] {
        let text = explain(key);
        assert!(
            section(&text, "Refresh-Level Reasons")[0].starts_with("non_deterministic_expression"),
            "{text}"
        );
    }
}

/// `INCREMENTAL ALWAYS` follows the same rule.
#[test]
fn mv_always_takes_a_nondeterministic_value_column_under_a_primary_key() {
    let s = tpch();
    let class = |key: &str| {
        block_on(s.sql(&format!(
            "CREATE MATERIALIZED VIEW keyed {key} INCREMENTAL ALWAYS \
             AS SELECT n_regionkey, rand() AS r FROM nation GROUP BY n_regionkey"
        )))
        .map(|_| ())
        .unwrap_err()
        .error_class()
    };
    assert_eq!(class(""), ErrorClass::KrishivMvNotIncrementalizable);
    // Past that check, `nation` is a temporary view, which a stored view may not read; without
    // the `delta` feature the statement does not run at all.
    let next = if cfg!(feature = "delta") {
        ErrorClass::InvalidTempObjReference
    } else {
        ErrorClass::UnsupportedFeatureCreatePipelineDatasetQueryExecution
    };
    assert_eq!(class("PRIMARY KEY (n_regionkey)"), next);
}

#[test]
fn explain_incremental_lints_an_implicitly_cast_join_key() {
    let s = tpch();
    let text = explain_sql(
        &s,
        "EXPLAIN INCREMENTAL SELECT n_name FROM nation JOIN \
         (SELECT CAST(r_regionkey AS SMALLINT) AS k FROM region) r ON n_regionkey = k",
    );
    assert!(text.contains("IMPLICIT_CAST_JOIN_KEY"), "{text}");
    let same = explain_sql(
        &s,
        "EXPLAIN INCREMENTAL SELECT n_name FROM nation JOIN region ON n_regionkey = r_regionkey",
    );
    assert!(!same.contains("IMPLICIT_CAST_JOIN_KEY"), "{same}");
}

#[test]
fn explain_incremental_refuses_a_command() {
    let s = Session::new().unwrap();
    let e = block_on(s.sql("EXPLAIN INCREMENTAL SET spark.sql.ansi.enabled = true"))
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
}

#[test]
fn mv_always_refused_at_create() {
    let s = tpch();
    let e = block_on(s.sql(
        "CREATE MATERIALIZED VIEW some_nations INCREMENTAL ALWAYS \
         AS SELECT n_name FROM nation LIMIT 3",
    ))
    .map(|_| ())
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivMvNotIncrementalizable,
        "{e}"
    );
    assert!(
        e.to_string().contains("non_incremental_operator(limit)"),
        "{e}"
    );
    // A view that can refresh incrementally passes this check (`nation` is a temporary view).
    let e = block_on(
        s.sql("CREATE MATERIALIZED VIEW ok INCREMENTAL ALWAYS AS SELECT n_name FROM nation"),
    )
    .map(|_| ())
    .unwrap_err();
    assert_ne!(
        e.error_class(),
        ErrorClass::KrishivMvNotIncrementalizable,
        "{e}"
    );
}
