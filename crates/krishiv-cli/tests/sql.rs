// SPDX-License-Identifier: Apache-2.0
//! `krishiv sql`: -e, -f, stdin, formats, --table/--conf, errors, TPC-H Q1.
#![expect(
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::io::Write;
use std::process::{Command, Output, Stdio};

fn krishiv(args: &[&str], stdin: Option<&str>) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_krishiv"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn krishiv");
    let mut pipe = child.stdin.take().expect("stdin");
    if let Some(s) = stdin {
        pipe.write_all(s.as_bytes()).expect("write stdin");
    }
    drop(pipe);
    child.wait_with_output().expect("wait")
}

fn out(o: &Output) -> String {
    String::from_utf8(o.stdout.clone()).expect("utf-8")
}
fn err(o: &Output) -> String {
    String::from_utf8(o.stderr.clone()).expect("utf-8")
}

const LINEITEM: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/tpch/q1-lineitem.parquet"
);

#[test]
fn execute_prints_a_table() {
    let o = krishiv(
        &["sql", "-o", "table", "-e", "select 1 as a, 'x' as b"],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    let t = out(&o);
    assert!(t.contains("| a | b |"), "{t}");
    assert!(t.contains("| 1 | x |"), "{t}");
    assert!(t.trim_end().ends_with("1 row"), "{t}");
}

#[test]
fn file_runs_every_statement() {
    let dir = tempfile::tempdir().expect("tempdir");
    let f = dir.path().join("q.sql");
    std::fs::write(&f, "select 1 as a; -- c;\nselect 'p;q' as b;").expect("write");
    let o = krishiv(
        &["sql", "-o", "csv", "-f", f.to_str().expect("utf-8")],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    assert_eq!(out(&o), "a\n1\nb\np;q\n");
}

#[test]
fn stdin_is_read_without_flags() {
    let o = krishiv(
        &["sql", "-o", "csv"],
        Some("select 'a,\"b' as s, cast(null as int) as n"),
    );
    assert!(o.status.success(), "{}", err(&o));
    assert_eq!(out(&o), "s,n\n\"a,\"\"b\",\n");
}

#[test]
fn json_lines() {
    let o = krishiv(
        &[
            "sql",
            "-o",
            "json",
            "-e",
            "select 1 as a, 'x\"' as b, 1.5 as c, cast(null as int) as d",
        ],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    assert_eq!(out(&o), "{\"a\":1,\"b\":\"x\\\"\",\"c\":1.5,\"d\":null}\n");
}

#[test]
fn conf_is_applied() {
    let strict = krishiv(&["sql", "-e", "select 1 / 0"], None);
    assert_eq!(strict.status.code(), Some(1));
    assert!(err(&strict).contains("DIVIDE_BY_ZERO"), "{}", err(&strict));
    let lax = krishiv(
        &[
            "sql",
            "-o",
            "csv",
            "--conf",
            "spark.sql.ansi.enabled=false",
            "-e",
            "select 1 / 0 as x",
        ],
        None,
    );
    assert!(lax.status.success(), "{}", err(&lax));
    assert_eq!(out(&lax), "x\n\n");
    let bad = krishiv(&["sql", "--conf", "novalue", "-e", "select 1"], None);
    assert_eq!(bad.status.code(), Some(2));
}

#[test]
fn syntax_error_exits_1_with_class_sqlstate_and_caret() {
    let o = krishiv(&["sql", "-o", "table", "-e", "xyz 1"], None);
    assert_eq!(o.status.code(), Some(1));
    assert!(out(&o).is_empty());
    let e = err(&o);
    assert!(e.contains("[PARSE_SYNTAX_ERROR]"), "{e}");
    assert!(e.contains("SQLSTATE: 42601"), "{e}");
    assert!(
        e.contains(" (line 1, pos 0)\n\n== SQL ==\nxyz 1\n^^^\n"),
        "{e}"
    );
}

#[test]
fn analysis_error_lines_count_from_the_file_start() {
    let o = krishiv(
        &["sql", "-e", "select 1;\nselect nope from (select 1 as a) t"],
        None,
    );
    assert_eq!(o.status.code(), Some(1));
    let e = err(&o);
    assert!(e.contains("[UNRESOLVED_COLUMN.WITH_SUGGESTION]"), "{e}");
    assert!(
        e.ends_with(
            "\n== SQL (line 2, position 8) ==\nselect nope from (select 1 as a) t\n       ^^^^\n"
        ),
        "{e}"
    );
}

/// A run-time error shows the SQL span that raised it, as an analysis error
/// does (RS-14): a cast and a division in a constant query, the same over a
/// temporary view's column, and a statement past the first line of a file.
/// Both output paths: `--format table` and agent mode (stdout piped, no
/// `--format`).
#[test]
fn runtime_errors_show_their_sql_span() {
    for format in [Some("table"), None] {
        runtime_errors_show_their_sql_span_in(format);
    }
}

fn runtime_errors_show_their_sql_span_in(format: Option<&str>) {
    let ansi = ["--conf", "spark.sql.ansi.enabled=true"];
    let run = |sql: &str| {
        let mut args = vec!["sql"];
        args.extend(ansi);
        if let Some(f) = format {
            args.extend(["--format", f]);
        }
        args.extend(["-e", sql]);
        let o = krishiv(&args, None);
        assert_eq!(o.status.code(), Some(1), "{sql} ({format:?})");
        err(&o)
    };
    let e = run("select cast('abc' as int)");
    assert!(e.contains("[CAST_INVALID_INPUT]"), "{e}");
    assert!(
        e.ends_with("\n== SQL (line 1, position 8) ==\nselect cast('abc' as int)\n       ^^^^^^^^^^^^^^^^^^\n"),
        "{e}"
    );
    let e = run("select 1/0");
    assert!(e.contains("[DIVIDE_BY_ZERO]"), "{e}");
    assert!(
        e.ends_with("\n== SQL (line 1, position 8) ==\nselect 1/0\n       ^^^\n"),
        "{e}"
    );
    let e = run("create temporary view v as select 'abc' as a;\nselect cast(a as int) from v");
    assert!(e.contains("[CAST_INVALID_INPUT]"), "{e}");
    assert!(
        e.ends_with("\n== SQL (line 2, position 8) ==\nselect cast(a as int) from v\n       ^^^^^^^^^^^^^^\n"),
        "{e}"
    );
}

#[test]
fn parse_error_shows_redacted_text() {
    let o = krishiv(&["sql", "-e", "select 'https://user:hunter2@host/p"], None);
    assert_eq!(o.status.code(), Some(1));
    let e = err(&o);
    // The `ParseException` layout over the redacted line, never the secret.
    assert!(e.contains("\n== SQL ==\n"), "{e}");
    assert!(e.contains("user:*********(redact"), "{e}");
    assert!(!e.contains("hunter2"), "{e}");
}

#[test]
fn error_context_shows_redacted_text() {
    let sql = "select nope, 'https://user:hunter2@host/p' as u from (select 1 as a) t";
    let o = krishiv(&["sql", "-e", sql], None);
    assert_eq!(o.status.code(), Some(1));
    let e = err(&o);
    assert!(e.contains("\n       ^^^^"), "{e}");
    assert!(e.contains("user:*********(redact"), "{e}");
    assert!(!e.contains("hunter2"), "{e}");
}

#[test]
fn caret_line_counts_from_the_file_start() {
    let o = krishiv(&["sql", "-e", "select 1;\n\nselect  ) from x"], None);
    assert_eq!(o.status.code(), Some(1));
    assert!(err(&o).contains("(line 3, pos 8)"), "{}", err(&o));
}

#[test]
fn unknown_table_and_missing_file_fail() {
    let o = krishiv(&["sql", "-e", "select * from nope"], None);
    assert_eq!(o.status.code(), Some(1));
    assert!(err(&o).contains("TABLE_OR_VIEW_NOT_FOUND"), "{}", err(&o));
    let o = krishiv(&["sql", "-f", "/nonexistent/x.sql"], None);
    assert_eq!(o.status.code(), Some(1));
    let o = krishiv(
        &["sql", "--table", "t=/nonexistent", "-e", "select 1"],
        None,
    );
    assert_eq!(o.status.code(), Some(1));
}

#[test]
fn a_statement_without_a_result_prints_nothing() {
    // RS-9: DDL used to print an empty box and `0 rows`.
    let o = krishiv(
        &[
            "sql",
            "-o",
            "table",
            "-e",
            "CREATE TEMPORARY VIEW v AS SELECT 1 AS a",
        ],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    assert_eq!(out(&o), "", "a DDL statement prints nothing");

    let o = krishiv(
        &[
            "sql",
            "-o",
            "table",
            "-e",
            "CREATE TEMPORARY VIEW v AS SELECT 1 AS a; SELECT a FROM v",
        ],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    let t = out(&o);
    assert_eq!(t.matches(" row").count(), 1, "one result table only: {t}");
    assert!(!t.contains("0 rows"), "{t}");
    assert!(t.contains("| 1 |"), "{t}");
}

#[test]
fn ddl_prints_nothing_in_csv_and_for_create_table_as() {
    // RS-9: csv used to put a blank header line into piped output after DDL; CREATE TABLE ... AS had the empty box too.
    let o = krishiv(
        &[
            "sql",
            "-o",
            "csv",
            "-e",
            "CREATE TEMPORARY VIEW v AS SELECT 1 AS a; SELECT a FROM v",
        ],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    assert_eq!(out(&o), "a\n1\n");

    let dir = tempfile::tempdir().expect("tempdir");
    let loc = dir.path().join("t");
    let sql = format!(
        "CREATE TABLE t USING parquet LOCATION '{}' AS SELECT 1 AS a; SELECT a FROM t",
        // `/` separators: a Windows path's `\` would be read as a SQL escape.
        loc.to_str().expect("utf-8").replace('\\', "/")
    );
    let o = krishiv(&["sql", "-o", "table", "-e", &sql], None);
    assert!(o.status.success(), "{}", err(&o));
    let t = out(&o);
    assert!(!t.contains("0 rows"), "{t}");
    assert_eq!(t.matches(" row").count(), 1, "{t}");
}

#[test]
fn max_rows_across_several_batches() {
    // RS-11: the cap and the cut notice over a result of more than one batch (4,096 rows each).
    let q = "select id from range(0, 9000)";
    let o = krishiv(&["sql", "-o", "csv", "--max-rows", "4096", "-e", q], None);
    assert!(o.status.success(), "{}", err(&o));
    assert_eq!(out(&o).lines().count(), 4097, "header + 4,096 rows");
    assert!(err(&o).contains("more rows exist"), "{}", err(&o));

    // Exactly the whole result: not cut, even though the stream ends on a batch boundary or an empty batch.
    let o = krishiv(&["sql", "-o", "csv", "--max-rows", "9000", "-e", q], None);
    assert_eq!(out(&o).lines().count(), 9001);
    assert!(!err(&o).contains("more rows exist"), "{}", err(&o));
    let o = krishiv(
        &[
            "sql",
            "-o",
            "csv",
            "--max-rows",
            "8192",
            "-e",
            "select id from range(0, 8192)",
        ],
        None,
    );
    assert_eq!(out(&o).lines().count(), 8193);
    assert!(!err(&o).contains("more rows exist"), "{}", err(&o));
}

#[test]
fn max_rows_says_when_it_cut_the_output() {
    // RS-11: the table footer read `2 rows`, as if that were the whole result.
    let q = "select a from values (1), (2), (3), (4), (5) as t(a) order by a";
    let o = krishiv(&["sql", "-o", "table", "--max-rows", "2", "-e", q], None);
    assert!(o.status.success(), "{}", err(&o));
    let t = out(&o);
    assert!(
        t.contains("| 1 |") && t.contains("| 2 |") && !t.contains("| 3 |"),
        "{t}"
    );
    assert!(
        t.trim_end().ends_with("2 rows"),
        "stdout keeps its shape: {t}"
    );
    assert!(
        err(&o).contains("more rows exist"),
        "the cut is reported on stderr: {}",
        err(&o)
    );

    // Exactly at the cap nothing was cut, so nothing is said.
    let o = krishiv(&["sql", "-o", "csv", "--max-rows", "5", "-e", q], None);
    assert!(o.status.success(), "{}", err(&o));
    assert!(!err(&o).contains("more rows exist"), "{}", err(&o));

    // Machine formats get the same notice on stderr and an unchanged stdout.
    let o = krishiv(&["sql", "-o", "csv", "--max-rows", "2", "-e", q], None);
    assert_eq!(out(&o), "a\n1\n2\n");
    assert!(err(&o).contains("more rows exist"), "{}", err(&o));
}

#[test]
fn timing_goes_to_stderr() {
    let o = krishiv(
        &["sql", "--timing", "-o", "csv", "-e", "select 1 as a"],
        None,
    );
    assert!(err(&o).starts_with("Time: "), "{}", err(&o));
    assert_eq!(out(&o), "a\n1\n");
}

/// TPC-H Q1 over the checked-in `lineitem` fixture; with `KRISHIV_TPCH_SF1`
/// set to a directory holding `lineitem.parquet`, the same query at SF1.
#[test]
fn tpch_q1_over_a_parquet_table() {
    let path = std::env::var("KRISHIV_TPCH_SF1")
        .map_or_else(|_| LINEITEM.to_owned(), |d| format!("{d}/lineitem.parquet"));
    let q1 = "select l_returnflag, l_linestatus, sum(l_quantity) as sum_qty, count(*) as count_order \
              from lineitem where l_shipdate <= date '1998-09-02' \
              group by l_returnflag, l_linestatus order by l_returnflag, l_linestatus";
    let table = format!("lineitem={path}");
    let o = krishiv(&["sql", "-o", "csv", "--table", &table, "-e", q1], None);
    assert!(o.status.success(), "{}", err(&o));
    let want = "l_returnflag,l_linestatus,sum_qty,count_order\n";
    if std::env::var("KRISHIV_TPCH_SF1").is_ok() {
        // TPC-H SF1 Q1 reference rows.
        let t = out(&o);
        assert!(t.starts_with(want), "{t}");
        assert!(t.contains("A,F,37734107.00,1478493\n"), "{t}");
        assert!(t.contains("N,O,74476040.00,2920374\n"), "{t}");
    } else {
        let rows = "A,F,38726.00,1490\nN,F,780.00,33\nN,O,74790.00,2915\nR,F,36245.00,1430\n";
        assert_eq!(out(&o), format!("{want}{rows}"));
    }
}

#[test]
fn dash_file_reads_stdin_and_types_render() {
    let q = "select cast(1.50 as decimal(5,2)) as d, date '2020-01-02' as dt, true as b, 2.5 as f";
    let o = krishiv(&["sql", "-o", "json", "-f", "-"], Some(q));
    assert!(o.status.success(), "{}", err(&o));
    let t = out(&o);
    assert!(
        t.contains("\"d\":1.50") && t.contains("\"dt\":\"2020-01-02\"") && t.contains("\"b\":true"),
        "{t}"
    );
}

#[test]
fn execute_conflicts_with_file() {
    let o = krishiv(&["sql", "-e", "select 1", "-f", "x.sql"], None);
    assert_eq!(o.status.code(), Some(2));
}

#[test]
fn table_registers_a_view_and_empty_input_is_ok() {
    let o = krishiv(
        &[
            "sql",
            "--table",
            &format!("t={LINEITEM}"),
            "-o",
            "csv",
            "-e",
            "select count(*) as n from t",
        ],
        None,
    );
    assert!(
        o.status.success() && out(&o).starts_with("n\n"),
        "{}",
        err(&o)
    );
    let o = krishiv(&["sql"], Some("  ;; "));
    assert!(o.status.success() && out(&o).is_empty());
}

#[test]
fn csv_distinguishes_null_from_empty_and_zone_is_checked() {
    let o = krishiv(
        &[
            "sql",
            "-o",
            "csv",
            "-e",
            "select '' as e, cast(null as string) as n",
        ],
        None,
    );
    assert_eq!(out(&o), "e,n\n\"\",\n");
    let o = krishiv(
        &[
            "sql",
            "--conf",
            "spark.sql.session.timeZone=Mars/Base",
            "-e",
            "select 1",
        ],
        None,
    );
    // `spark-sql --conf` with this zone fails building the session (Spark
    // 4.2.0 run): `INVALID_CONF_VALUE.TIME_ZONE`.
    assert_eq!(o.status.code(), Some(1));
    assert!(
        err(&o).contains("INVALID_CONF_VALUE.TIME_ZONE"),
        "{}",
        err(&o)
    );
    let o = krishiv(
        &[
            "sql",
            "-o",
            "csv",
            "-e",
            "select 1 as a; -- trailing comment",
        ],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    assert_eq!(out(&o), "a\n1\n");
}

#[test]
fn explain_analyze_prints_the_profile() {
    let view = format!("lineitem={LINEITEM}");
    let q = "select l_returnflag, count(*) from lineitem group by l_returnflag";
    let o = krishiv(
        &["sql", "--table", &view, "--explain-analyze", "-e", q],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    let t = out(&o);
    assert!(t.starts_with("== Physical Plan (analyzed) ==\n"), "{t}");
    assert!(t.contains("HashAggregate"), "{t}");
    assert!(t.contains("groups=3"), "{t}");
    let o = krishiv(
        &[
            "sql",
            "--table",
            &view,
            "--explain-analyze",
            "--json",
            "-e",
            q,
        ],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    let p = krishiv::QueryProfile::from_json(out(&o).trim()).expect("profile JSON");
    let result = p
        .metrics
        .operators
        .values()
        .find(|e| e.node.is_none())
        .expect("result sink");
    assert_eq!(result.metrics.rows_in, 3);
}

#[test]
fn explain_analyze_planning_adds_the_stages() {
    let q = "select a from (select 1 as a, 2 as b) where a > 0";
    let o = krishiv(
        &["sql", "--explain-analyze", "--planning", "--json", "-e", q],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    let p = krishiv::QueryProfile::from_json(out(&o).trim()).expect("profile JSON");
    let planning = p.planning.expect("planning member");
    assert!(planning["steps"].as_array().is_some_and(|a| !a.is_empty()));
    let o = krishiv(&["sql", "--explain-analyze", "--planning", "-e", q], None);
    // A usage error (exit 2) before any statement runs.
    assert_eq!(o.status.code(), Some(2));
    assert!(err(&o).contains("needs JSON output"), "{}", err(&o));
}

#[test]
fn explain_analyze_share_drops_who_ran_the_query() {
    let q = "select a from (select 1 as a, 2 as b) where a > 0";
    let plain = krishiv(&["sql", "--explain-analyze", "--json", "-e", q], None);
    assert!(plain.status.success(), "{}", err(&plain));
    let full: serde_json::Value = serde_json::from_str(out(&plain).trim()).expect("profile JSON");
    assert!(
        full.get("trace").is_some(),
        "the plain profile has the trace: {full}"
    );
    assert!(full["usage"].get("principal").is_some(), "{full}");
    let bad = krishiv(
        &[
            "sql",
            "--explain-analyze",
            "--share",
            "--explain-format",
            "dot",
            "-e",
            q,
        ],
        None,
    );
    assert_eq!(bad.status.code(), Some(2));
    assert!(err(&bad).contains("--share"), "{}", err(&bad));
    let o = krishiv(&["sql", "--explain-analyze", "--share", "-e", q], None);
    assert!(o.status.success(), "{}", err(&o));
    let doc: serde_json::Value = serde_json::from_str(out(&o).trim()).expect("profile JSON");
    assert!(doc.get("trace").is_none(), "{doc}");
    assert!(doc["usage"].get("principal").is_none(), "{doc}");
    assert!(doc["usage"].get("tags").is_none(), "{doc}");
    assert!(doc["usage"]["rows_out"].is_u64(), "numbers are kept: {doc}");
    let p = krishiv::QueryProfile::from_json(out(&o).trim()).expect("a shared profile still reads");
    assert!(p.trace.is_none() && p.identity.is_none());
}

#[test]
fn explain_verbose_prints_the_rules() {
    let q = "select a from (select 1 as a, 2 as b) where a > 0";
    let o = krishiv(&["sql", "--explain-verbose", "-e", q], None);
    assert!(o.status.success(), "{}", err(&o));
    let t = out(&o);
    assert!(t.starts_with("== Parsed Logical Plan ==\n"), "{t}");
    assert!(t.contains("== Optimizer: "), "{t}");
    let o = krishiv(&["sql", "--explain-verbose", "--json", "-e", q], None);
    assert!(o.status.success(), "{}", err(&o));
    let v = krishiv::ExplainVerbose::from_json(out(&o).trim()).expect("verbose JSON");
    assert!(!v.steps.is_empty());
}

#[test]
fn explain_format_renders_graphs_json_and_usage_errors() {
    let view = format!("lineitem={LINEITEM}");
    let local = "select a from (select 1 as a, 2 as b) where a > 0";
    let q = "select l_returnflag, count(*) as n from lineitem group by l_returnflag";
    // Mermaid and DOT of the optimizer's stages.
    let o = krishiv(
        &[
            "sql",
            "--explain-verbose",
            "--explain-format",
            "mermaid",
            "-e",
            local,
        ],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    let t = out(&o);
    // Exact text, written out by hand: comparing against the renderer's own
    // output would hide a renderer defect on both sides.
    assert_eq!(
        t,
        "flowchart TD\n    n0[\"Project [1 AS a#0]\"]\n    n1[\"OneRowRelation\"]\n    n0 --> n1\n"
    );
    let o = krishiv(
        &[
            "sql",
            "--explain-verbose",
            "--explain-format",
            "dot",
            "-e",
            local,
        ],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    let t = out(&o);
    assert_eq!(
        t,
        "digraph {\n    n0 [label=\"Project [1 AS a#0]\"];\n    n1 [label=\"OneRowRelation\"];\n    n0 -> n1;\n}\n"
    );
    // The profile as JSON and as a graph.
    let o = krishiv(
        &[
            "sql",
            "--table",
            &view,
            "--explain-analyze",
            "--explain-format",
            "json",
            "-e",
            q,
        ],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    krishiv::QueryProfile::from_json(out(&o).trim()).expect("profile JSON");
    let o = krishiv(
        &[
            "sql",
            "--table",
            &view,
            "--explain-analyze",
            "--explain-format",
            "mermaid",
            "-e",
            q,
        ],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    let t = out(&o);
    assert!(t.starts_with("flowchart TD\n"), "{t}");
    assert!(t.contains("HashAggregate"), "{t}");
    let o = krishiv(
        &[
            "sql",
            "--table",
            &view,
            "--explain-analyze",
            "--explain-format",
            "dot",
            "-e",
            q,
        ],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    assert!(out(&o).starts_with("digraph {\n"), "{}", out(&o));
    // `--json` stays a synonym for `--explain-format json`.
    let o = krishiv(&["sql", "--explain-verbose", "--json", "-e", local], None);
    assert!(o.status.success(), "{}", err(&o));
    krishiv::ExplainVerbose::from_json(out(&o).trim()).expect("verbose JSON");
    let o = krishiv(
        &[
            "sql",
            "--explain-verbose",
            "--json",
            "--explain-format",
            "json",
            "-e",
            local,
        ],
        None,
    );
    assert!(o.status.success(), "{}", err(&o));
    // `--json` with another format, a missing explain flag and an unknown
    // format are usage errors.
    let o = krishiv(
        &[
            "sql",
            "--explain-verbose",
            "--json",
            "--explain-format",
            "dot",
            "-e",
            local,
        ],
        None,
    );
    assert_eq!(o.status.code(), Some(2));
    assert!(err(&o).contains("cannot be used with"), "{}", err(&o));
    let o = krishiv(&["sql", "--explain-format", "mermaid", "-e", local], None);
    assert_eq!(o.status.code(), Some(2));
    let o = krishiv(
        &[
            "sql",
            "--explain-verbose",
            "--explain-format",
            "yaml",
            "-e",
            local,
        ],
        None,
    );
    assert_eq!(o.status.code(), Some(2));
    assert!(err(&o).contains("mermaid"), "{}", err(&o));
}

#[test]
fn explain_flags_are_checked() {
    // Usage errors exit 2.
    let o = krishiv(&["sql", "--json", "-e", "select 1"], None);
    assert_eq!(o.status.code(), Some(2));
    assert!(
        err(&o).contains("the following required arguments were not provided"),
        "{}",
        err(&o)
    );
    let o = krishiv(
        &[
            "sql",
            "--explain-analyze",
            "--explain-verbose",
            "-e",
            "select 1",
        ],
        None,
    );
    assert_eq!(o.status.code(), Some(2));
    assert!(err(&o).contains("cannot be used with"), "{}", err(&o));
}

/// `krishiv sql` with `TZ` set on the process and an ordinary environment
/// otherwise: the session default is read once per process.
fn krishiv_in_zone(tz: &str, sql: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_krishiv"))
        .args(["sql", "-o", "csv", "-e", sql])
        .env("TZ", tz)
        .output()
        .expect("run krishiv")
}

/// An unset session zone is the machine's zone, as in Spark: `current_timezone`,
/// `SET`, casts and printed timestamps agree, at each instant's own offset.
#[test]
fn the_default_session_zone_is_the_machines() {
    let o = krishiv_in_zone(
        "Europe/Berlin",
        "select current_timezone() as z, \
                cast('2024-01-01 10:00:00' as timestamp) as winter, \
                cast('2024-07-01 10:00:00' as timestamp) as summer, \
                unix_timestamp(timestamp'2024-07-01 10:00:00') as u",
    );
    assert!(o.status.success(), "{}", err(&o));
    // 1719820800 is what Spark 4.2.0 gives in this zone.
    assert_eq!(
        out(&o),
        "z,winter,summer,u\nEurope/Berlin,2024-01-01 10:00:00,2024-07-01 10:00:00,1719820800\n"
    );

    let o = krishiv_in_zone("Asia/Kolkata", "set spark.sql.session.timeZone");
    assert_eq!(
        out(&o),
        "key,value\nspark.sql.session.timeZone,Asia/Kolkata\n"
    );
    let o = krishiv_in_zone("Mars/Base", "select current_timezone() as z");
    assert!(o.status.success(), "{}", err(&o));
    assert_eq!(out(&o), "z\nGMT\n");

    // A set zone wins, and `SET TIME ZONE LOCAL` and `RESET` return to the default.
    let o = krishiv_in_zone(
        "Asia/Kolkata",
        "set time zone '+01:00'; \
         select timestamp'2024-01-01 10:00:00' as a, current_timezone() as z; \
         set time zone local; \
         select current_timezone() as z",
    );
    assert!(o.status.success(), "{}", err(&o));
    let text = out(&o);
    assert!(text.contains("2024-01-01 10:00:00,+01:00"), "{text}");
    assert!(text.ends_with("z\nAsia/Kolkata\n"), "{text}");
}

#[test]
fn a_reader_that_goes_away_ends_the_output_quietly() {
    // Far more than a pipe holds, and a second statement after it, whose
    // failure (on stderr, which stays open) shows that it ran.
    let mut child = Command::new(env!("CARGO_BIN_EXE_krishiv"))
        .args(["sql", "-o", "csv", "-e"])
        .arg("select id from range(200000); select raise_error('the second statement ran')")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn krishiv");
    drop(child.stdout.take().expect("stdout"));
    let o = child.wait_with_output().expect("wait");
    assert!(!err(&o).contains("Broken pipe"), "{}", err(&o));
    assert!(err(&o).contains("the second statement ran"), "{}", err(&o));
    assert_eq!(o.status.code(), Some(1), "{}", err(&o));
}
