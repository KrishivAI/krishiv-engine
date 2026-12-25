// SPDX-License-Identifier: Apache-2.0
//! The read-only tools: results, caps, the negative suite and statelessness.

#![expect(clippy::unwrap_used, reason = "test code")]

use krishiv_mcp::{McpConfig, Tools};
use krishiv_session::Session;
use serde_json::{Map, Value, json};

fn args(v: &Value) -> Map<String, Value> {
    v.as_object().cloned().unwrap_or_default()
}

/// A data directory holding the table `nums` (ids 1..=50) and a file
/// `secret.txt` outside it.
fn fixture() -> (tempfile::TempDir, Tools) {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir(&data).unwrap();
    std::fs::write(dir.path().join("secret.txt"), "secret\n").unwrap();
    let s = Session::new().unwrap();
    let df =
        futures::executor::block_on(s.sql("SELECT id, concat('n', id) AS name FROM range(1, 51)"))
            .unwrap();
    futures::executor::block_on(
        df.write()
            .mode("overwrite")
            .format("parquet")
            .save(data.join("nums").to_str().unwrap()),
    )
    .unwrap();
    let tools = Tools::new(McpConfig::new(&data));
    (dir, tools)
}

async fn call(t: &Tools, name: &str, a: Value) -> (String, bool) {
    let r = t.call(name, &args(&a)).await;
    (r.text, r.is_error)
}

#[tokio::test]
async fn run_query_returns_the_agent_table() {
    let (_d, t) = fixture();
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "SELECT count(*) AS n FROM nums"}),
    )
    .await;
    assert!(!err, "{text}");
    assert!(text.contains("| n:bigint |"), "{text}");
    assert!(text.contains("| 50 |"), "{text}");
    assert!(text.contains("rows: 1 of 1"), "{text}");
}

#[tokio::test]
async fn row_cap_stops_the_result() {
    let (_d, t) = fixture();
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "SELECT id FROM nums", "max_rows": 3}),
    )
    .await;
    assert!(!err, "{text}");
    assert!(text.contains("row cap"), "{text}");
}

#[tokio::test]
async fn metadata_tools_answer() {
    let (_d, t) = fixture();
    let (text, err) = call(&t, "list_tables", json!({})).await;
    assert!(!err && text.contains("nums"), "{text}");
    let (text, err) = call(&t, "search_tables", json!({"pattern": "nu*"})).await;
    assert!(!err && text.contains("nums"), "{text}");
    let (text, err) = call(
        &t,
        "describe_table",
        json!({"table": "nums", "sample_rows": 2}),
    )
    .await;
    assert!(
        !err && text.contains("name:string") && text.contains("| n"),
        "{text}"
    );
    let (text, err) = call(&t, "explain", json!({"sql": "SELECT id FROM nums"})).await;
    assert!(!err && !text.is_empty(), "{text}");
    let (text, err) = call(&t, "sql_reference", json!({"function": "abs"})).await;
    assert!(!err && text.to_lowercase().contains("abs"), "{text}");
}

#[tokio::test]
async fn writes_ddl_and_state_are_refused() {
    let (d, t) = fixture();
    let outside = d.path().join("secret.txt");
    let escape = format!("SELECT * FROM text.`{}`", outside.display());
    let up = format!(
        "SELECT * FROM text.`{}/../secret.txt`",
        d.path().join("data").display()
    );
    let cases = [
        "CREATE TABLE x (a INT)",
        "DROP TABLE nums",
        "CREATE DATABASE d",
        "INSERT INTO nums VALUES (1, 'a')",
        "DELETE FROM nums WHERE id = 1",
        "EXPLAIN ANALYZE INSERT INTO nums VALUES (1, 'a')",
        "SET spark.sql.ansi.enabled=false",
        "USE default",
        "CREATE TEMPORARY VIEW v AS SELECT 1",
        "SELECT 1; DROP TABLE nums",
        "SELECT 1 /* ; */; DROP TABLE nums",
        "SELECT 1 -- ; DROP TABLE nums\n; DROP TABLE nums",
        &escape,
        &up,
    ];
    for sql in cases {
        let (text, err) = call(&t, "run_query", json!({"sql": sql})).await;
        assert!(err, "{sql}: {text}");
        assert!(text.contains("\"error_class\""), "{sql}: {text}");
    }
    // A read-only Connect session may `USE` its own catalog and schema; an MCP call may not.
    for sql in ["USE default", "USE SCHEMA default", "USE spark_catalog"] {
        for tool in ["run_query", "explain_analyze"] {
            let (text, err) = call(&t, tool, json!({"sql": sql})).await;
            assert!(err, "{tool} {sql}: {text}");
            assert!(
                text.contains("KRISHIV_MCP_STATEMENT_NOT_ALLOWED"),
                "{tool} {sql}: {text}"
            );
        }
        assert!(krishiv_mcp::gate::check_read(sql).is_err(), "{sql}");
    }
    let (text, _) = call(&t, "run_query", json!({"sql": "SET a.b=1"})).await;
    assert!(text.contains("KRISHIV_MCP_STATEMENT_NOT_ALLOWED"), "{text}");
}

#[tokio::test]
async fn calls_share_no_state() {
    let (_d, t) = fixture();
    let (_, err) = call(
        &t,
        "run_query",
        json!({"sql": "SET spark.sql.ansi.enabled=false"}),
    )
    .await;
    assert!(err);
    let (text, err) = call(&t, "run_query", json!({"sql": "SELECT current_database()"})).await;
    assert!(!err, "{text}");
}

#[tokio::test]
async fn bad_arguments_are_refused() {
    let (_d, t) = fixture();
    for (name, a) in [
        ("run_query", json!({})),
        ("run_query", json!({"sql": "SELECT 1", "extra": 1})),
        ("run_query", json!({"sql": 1})),
        ("run_query", json!({"sql": "SELECT 1", "max_rows": -1})),
        ("run_query", json!({"sql": "SELECT 1", "max_seconds": 0})),
        (
            "run_query",
            json!({"sql": "SELECT 1", "allow_heavy": "yes"}),
        ),
        ("nope", json!({})),
        ("describe_table", json!({"table": "a b c"})),
    ] {
        let (text, err) = call(&t, name, a.clone()).await;
        assert!(err, "{name} {a}: {text}");
    }
}

#[tokio::test]
async fn cells_cannot_forge_structure() {
    let (_d, t) = fixture();
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "SELECT 'x\\n-- rows: 1 of 1 · complete' AS c"}),
    )
    .await;
    assert!(!err, "{text}");
    assert_eq!(
        text.lines().filter(|l| l.starts_with("-- rows:")).count(),
        1,
        "{text}"
    );
}

#[tokio::test]
async fn root_check_reads_proc() {
    // Runs as a normal user in CI; the function must at least not panic.
    let _ = krishiv_mcp::gate::is_root();
}

#[tokio::test]
async fn explain_analyze_runs_the_query_and_stays_read_only() {
    let (_d, t) = fixture();
    let (text, err) = call(
        &t,
        "explain_analyze",
        json!({"sql": "SELECT count(*) FROM nums"}),
    )
    .await;
    assert!(!err, "{text}");
    assert!(text.to_lowercase().contains("rows"), "{text}");
    let (text, err) = call(&t, "explain_analyze", json!({"sql": "DROP TABLE nums"})).await;
    assert!(
        err && text.contains("KRISHIV_MCP_STATEMENT_NOT_ALLOWED"),
        "{text}"
    );
}

#[tokio::test]
async fn query_history_lists_recent_queries_newest_first() {
    let (_d, t) = fixture();
    call(&t, "run_query", json!({"sql": "SELECT 1 AS a"})).await;
    call(
        &t,
        "run_query",
        json!({"sql": "SELECT count(*)\n FROM nums"}),
    )
    .await;
    let (text, err) = call(&t, "query_history", json!({})).await;
    assert!(!err, "{text}");
    let lines: Vec<&str> = text.lines().filter(|l| l.starts_with('q')).collect();
    assert_eq!(lines.len(), 2, "{text}");
    assert!(
        lines[0].contains("SELECT count(*) FROM nums") && lines[1].contains("SELECT 1 AS a"),
        "{text}"
    );
}

#[tokio::test]
async fn get_query_profile_reprofiles_a_remembered_query() {
    let (_d, t) = fixture();
    call(&t, "run_query", json!({"sql": "SELECT count(*) FROM nums"})).await;
    let (text, err) = call(&t, "get_query_profile", json!({"query_id": "q1"})).await;
    assert!(!err, "{text}");
    assert!(text.to_lowercase().contains("rows"), "{text}");
    let (text, err) = call(&t, "get_query_profile", json!({"query_id": "q99"})).await;
    assert!(err && text.contains("no query `q99`"), "{text}");
}

#[tokio::test]
async fn variable_substitution_cannot_read_the_environment() {
    let (_d, t) = fixture();
    // PATH is set in every test environment; it must come back as written.
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "SELECT '${env:PATH}' AS v, '${system:HOME}' AS h"}),
    )
    .await;
    assert!(!err, "{text}");
    assert!(
        text.contains("${env:PATH}") && text.contains("${system:HOME}"),
        "{text}"
    );
    let path = std::env::var("PATH").unwrap_or_default();
    assert!(path.is_empty() || !text.contains(&path), "{text}");
}

#[tokio::test]
async fn a_client_cannot_turn_substitution_back_on() {
    let (_d, t) = fixture();
    // Whatever the gate answers to `SET`, the environment never comes back afterwards.
    let _ = call(
        &t,
        "run_query",
        json!({"sql": "SET spark.sql.variable.substitute = true"}),
    )
    .await;
    let (text, _) = call(&t, "run_query", json!({"sql": "SELECT '${env:PATH}' AS v"})).await;
    let path = std::env::var("PATH").unwrap_or_default();
    assert!(path.is_empty() || !text.contains(&path), "{text}");
}

#[tokio::test]
async fn list_catalogs_answers_without_sql() {
    let (_d, t) = fixture();
    let (text, err) = call(&t, "list_catalogs", json!({})).await;
    assert!(
        !err && text.contains("spark_catalog") && text.contains("system"),
        "{text}"
    );
}

#[tokio::test]
async fn test_connection_takes_only_a_declared_catalog() {
    let (_d, t) = fixture();
    let (text, err) = call(&t, "list_connections", json!({})).await;
    assert!(!err, "{text}");
    for args in [
        json!({}),
        json!({"name": "nowhere"}),
        json!({"name": "spark_catalog"}),
    ] {
        let (text, err) = call(&t, "test_connection", args.clone()).await;
        assert!(err, "{args}: {text}");
    }
}

#[tokio::test]
async fn the_scan_gate_covers_explain_analyze() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir(&data).unwrap();
    let s = Session::new().unwrap();
    let df = futures::executor::block_on(s.sql("SELECT id FROM range(1, 1000)")).unwrap();
    futures::executor::block_on(
        df.write()
            .mode("overwrite")
            .format("parquet")
            .save(data.join("nums").to_str().unwrap()),
    )
    .unwrap();
    let mut config = McpConfig::new(&data);
    config.gate_bytes = 1;
    let t = Tools::new(config);
    for (tool, a) in [
        (
            "explain_analyze",
            json!({"sql": "SELECT count(*) FROM nums"}),
        ),
        (
            "run_query",
            json!({"sql": "EXPLAIN ANALYZE SELECT count(*) FROM nums"}),
        ),
    ] {
        let (text, err) = call(&t, tool, a).await;
        assert!(!err && text.starts_with("-- not run"), "{tool}: {text}");
    }
}

#[tokio::test]
async fn the_deadline_covers_explain_analyze_execution() {
    let (d, _) = fixture();
    let mut config = McpConfig::new(d.path().join("data"));
    config.max_seconds = 0.5;
    config.gate_bytes = u64::MAX;
    let t = Tools::new(config);
    let started = std::time::Instant::now();
    let (text, err) = call(
        &t,
        "explain_analyze",
        json!({"sql": "SELECT count(*) FROM range(0, 100000000000) a JOIN range(0, 100000000000) b ON a.id = b.id", "allow_heavy": true}),
    )
    .await;
    assert!(err && text.contains("max_seconds"), "{text}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn a_long_plan_is_not_cut_at_a_cell() {
    let (_d, t) = fixture();
    let (text, err) = call(
        &t,
        "explain_analyze",
        json!({"sql": "SELECT a.id, count(*) FROM nums a JOIN nums b ON a.id = b.id GROUP BY a.id ORDER BY 2 DESC LIMIT 5"}),
    )
    .await;
    assert!(!err, "{text}");
    assert!(
        text.len() > 500 && !text.contains('…'),
        "{} {text}",
        text.len()
    );
}

#[tokio::test]
async fn a_long_statement_cannot_be_replayed_and_a_timeout_is_recorded_as_error() {
    let (_d, t) = fixture();
    let padded = format!(
        "SELECT count(*) FROM nums{}WHERE id < 0",
        " ".repeat(21_000)
    );
    call(&t, "run_query", json!({"sql": padded})).await;
    let (text, err) = call(&t, "get_query_profile", json!({"query_id": "q1"})).await;
    assert!(err && text.contains("was not kept"), "{text}");
    // A failing statement is `error` in the history.
    call(&t, "run_query", json!({"sql": "SELECT nope FROM nums"})).await;
    let (text, _) = call(&t, "query_history", json!({})).await;
    assert!(
        text.lines()
            .any(|l| l.starts_with("q2 ") && l.contains("| error |")),
        "{text}"
    );
}

#[tokio::test]
async fn describe_reaches_system_tables_and_respects_the_row_cap() {
    let (d, _) = fixture();
    let (text, err) = call(
        &fixture().1,
        "describe_table",
        json!({"table": "system.capabilities", "sample_rows": 2}),
    )
    .await;
    assert!(!err && text.contains("worker_id:string"), "{text}");
    let mut config = McpConfig::new(d.path().join("data"));
    config.max_rows = 1;
    let t = Tools::new(config);
    let (text, err) = call(
        &t,
        "describe_table",
        json!({"table": "nums", "sample_rows": 20}),
    )
    .await;
    assert!(!err, "{text}");
    // Two header lines and at most one row each for the schema and the sample.
    let table_lines = text
        .lines()
        .filter(|l| l.starts_with("| ") && !l.contains("---"))
        .count();
    assert!(table_lines <= 4, "{table_lines} {text}");
}

#[tokio::test]
async fn a_profile_of_an_explain_replays_the_underlying_query() {
    let (_d, t) = fixture();
    call(&t, "explain", json!({"sql": "SELECT count(*) FROM nums"})).await;
    let (text, err) = call(&t, "get_query_profile", json!({"query_id": "q1"})).await;
    assert!(!err, "{text}");
    let (text, err) = call(&t, "get_query_profile", json!({"query_id": "q2"})).await;
    assert!(!err, "profiling a profile: {text}");
}

#[tokio::test]
#[cfg_attr(
    windows,
    ignore = "needs a case-sensitive file system: on NTFS `Sales.parquet` and `sales.parquet` are one file"
)]
async fn colliding_table_names_are_refused_and_dotted_directories_stay_whole() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let s = Session::new().unwrap();
    for year in ["sales.2025", "sales.2026"] {
        let df = futures::executor::block_on(s.sql("SELECT id FROM range(1, 4)")).unwrap();
        futures::executor::block_on(
            df.write()
                .mode("overwrite")
                .format("parquet")
                .save(data.join(year).to_str().unwrap()),
        )
        .unwrap();
    }
    // Two datasets that meet under one name are ambiguous, not merged.
    std::fs::create_dir_all(data.join("Sales")).unwrap();
    std::fs::write(data.join("sales.parquet"), b"").unwrap();
    let t = Tools::new(McpConfig::new(&data));
    let (text, err) = call(&t, "run_query", json!({"sql": "SELECT 1"})).await;
    assert!(err && text.contains("both name the table"), "{text}");
    // Without the collision, `sales.2025` and `sales.2026` are two tables.
    std::fs::remove_dir_all(data.join("Sales")).unwrap();
    // A name that sorts between the two (`Zebra`, case-sensitively) does not
    // hide the collision.
    std::fs::write(data.join("Sales.parquet"), b"").unwrap();
    std::fs::write(data.join("Zebra.parquet"), b"").unwrap();
    let (text, err) = call(&t, "run_query", json!({"sql": "SELECT 1"})).await;
    assert!(err && text.contains("both name the table"), "{text}");
    std::fs::remove_file(data.join("Sales.parquet")).unwrap();
    std::fs::remove_file(data.join("Zebra.parquet")).unwrap();
    std::fs::remove_file(data.join("sales.parquet")).unwrap();
    let (text, _) = call(&t, "list_tables", json!({})).await;
    assert!(
        text.contains("sales.2025") && text.contains("sales.2026"),
        "{text}"
    );
}

/// A read whose reads cannot be listed (`partial`) passes the class check but not the analyze layer
/// (design `P3-T063-analyze-api.md` §3.4): an `EXPLAIN` of a MERGE with a subquery condition, and
/// `EXECUTE IMMEDIATE` of a query with `USING` arguments.
#[tokio::test]
async fn partial_read_shape_refused_by_mcp() {
    let (_d, t) = fixture();
    for sql in [
        "EXPLAIN MERGE INTO nums USING nums AS s ON nums.id = (SELECT max(id) FROM nums) \
         WHEN MATCHED THEN DELETE",
        "EXECUTE IMMEDIATE 'SELECT id FROM nums WHERE id = ?' USING 1",
    ] {
        krishiv_mcp::gate::check_read(sql).unwrap();
        let (text, err) = call(&t, "run_query", json!({"sql": sql})).await;
        assert!(err, "{sql}: {text}");
        assert!(
            text.contains("KRISHIV_MCP_STATEMENT_NOT_ALLOWED") && text.contains("cannot be listed"),
            "{sql}: {text}"
        );
    }
    // Literal text without arguments is the read it holds.
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "EXECUTE IMMEDIATE 'SELECT count(*) AS n FROM nums'"}),
    )
    .await;
    assert!(!err && text.contains("| 50 |"), "{text}");
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "EXECUTE IMMEDIATE 'DROP TABLE nums'"}),
    )
    .await;
    assert!(err && text.contains("DDL"), "{text}");
}

/// `EXPLAIN FORMAT JSON DROP TABLE` is a read: it passes every layer, returns the analysis and drops
/// nothing.
#[tokio::test]
async fn explain_format_json_of_a_drop_passes_and_drops_nothing() {
    let (_d, t) = fixture();
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "EXPLAIN FORMAT JSON DROP TABLE nums"}),
    )
    .await;
    assert!(!err, "{text}");
    assert!(text.contains("krishiv.analyze.v1"), "{text}");
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "SELECT count(*) AS n FROM nums"}),
    )
    .await;
    assert!(!err && text.contains("| 50 |"), "{text}");
}

/// `Monitor` and `Usage` through the tool path (review m5). No SQL statement asks either at
/// `authorize()` today, so none reaches the analyze layer's refusal end to end (its unit test,
/// `gate::tests::mcp_refuses_monitor_and_usage`, covers it):
/// - `system.*` tables decide `Monitor` to filter other principals' rows (`monitor.rs`), not as a
///   requirement: a read of `system.queries` passes every layer, and the read-only session's denial of
///   `Monitor` only hides the rows;
/// - `Usage` is asked for a `secret('scope', 'key')` reference in a read's options; only
///   `OptionValue::reference` builds one, no SQL path calls it (`OptionValue::from_user` never makes a
///   reference, and `secret(...)` in a SQL option list is refused), and MCP takes SQL only.
#[tokio::test]
async fn monitor_and_usage_through_the_tool_path() {
    let (_d, t) = fixture();
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "SELECT count(*) AS n FROM system.queries"}),
    )
    .await;
    assert!(!err, "{text}");
    assert!(text.contains("| n:bigint |"), "{text}");
}

/// Acceptance R1-AD-2: a link in `--data` whose target is elsewhere is not a table, and the other
/// tables still answer (every call failed with the path policy's refusal of the link's target).
#[cfg(unix)]
#[tokio::test]
async fn a_link_that_leaves_the_data_directory_is_left_out() {
    let (d, t) = fixture();
    let data = d.path().join("data");
    // A table directory and one of its part files, both outside `--data`.
    let elsewhere = d.path().join("elsewhere");
    std::fs::rename(data.join("nums"), &elsewhere).unwrap();
    let s = Session::new().unwrap();
    futures::executor::block_on(async {
        let df = s.sql("SELECT id FROM range(1, 8)").await.unwrap();
        df.write()
            .mode("overwrite")
            .format("parquet")
            .save(data.join("seven").to_str().unwrap())
            .await
            .unwrap();
    });
    let part = std::fs::read_dir(&elsewhere)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|x| x == "parquet"))
        .unwrap();
    std::os::unix::fs::symlink(&elsewhere, data.join("linked_dir")).unwrap();
    std::os::unix::fs::symlink(&part, data.join("linked_file.parquet")).unwrap();

    let (text, err) = call(&t, "list_tables", json!({})).await;
    assert!(!err && text.contains("seven"), "{text}");
    for name in ["linked_dir", "linked_file"] {
        assert!(
            text.contains(&format!(
                "-- not served: {name} (a link that leaves the --data directory)\n"
            )),
            "{text}"
        );
    }
    let (text, err) = call(&t, "search_tables", json!({"pattern": "sev*"})).await;
    assert!(!err && text.contains("-- not served: linked_dir"), "{text}");
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "SELECT count(*) AS n FROM seven"}),
    )
    .await;
    assert!(!err && text.contains("| 7 |"), "{text}");
    // A query's answer does not carry the list, and the link is no table.
    assert!(!text.contains("not served"), "{text}");
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "SELECT count(*) AS n FROM linked_dir"}),
    )
    .await;
    assert!(err && text.contains("TABLE_OR_VIEW_NOT_FOUND"), "{text}");
}

/// A link that stays inside `--data` is a table like any other.
#[cfg(unix)]
#[tokio::test]
async fn a_link_inside_the_data_directory_is_a_table() {
    let (d, t) = fixture();
    let data = d.path().join("data");
    std::os::unix::fs::symlink(data.join("nums"), data.join("alias")).unwrap();
    let (text, err) = call(&t, "list_tables", json!({})).await;
    assert!(!err && !text.contains("not served"), "{text}");
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "SELECT count(*) AS n FROM alias"}),
    )
    .await;
    assert!(!err && text.contains("| 50 |"), "{text}");
}

/// An entry that cannot be read as Parquet is left out with its error class; the other tables
/// still answer.
#[tokio::test]
async fn an_unreadable_entry_does_not_fail_the_other_tables() {
    let (d, t) = fixture();
    std::fs::write(d.path().join("data").join("broken.parquet"), "not parquet").unwrap();
    let (text, err) = call(&t, "list_tables", json!({})).await;
    assert!(!err && text.contains("nums"), "{text}");
    assert!(
        text.contains("-- not served: broken (it cannot be read: "),
        "{text}"
    );
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "SELECT count(*) AS n FROM nums"}),
    )
    .await;
    assert!(!err && text.contains("| 50 |"), "{text}");
}

/// Acceptance R1-AD-3: `sql_reference` takes a pattern, and prints the argument counts in Spark's
/// words (it printed the Rust debug form of the arity).
#[tokio::test]
async fn sql_reference_finds_by_pattern_and_prints_plain_arities() {
    let (_d, t) = fixture();
    let lines = |text: &str| -> Vec<String> {
        text.lines()
            .filter(|l| !l.starts_with("--"))
            .map(|l| l.split(" | ").next().unwrap_or_default().to_owned())
            .collect()
    };
    let (text, err) = call(&t, "sql_reference", json!({"function": "date*"})).await;
    assert!(!err, "{text}");
    let names = lines(&text);
    assert!(names.iter().any(|n| n == "date_add"), "{text}");
    assert!(names.iter().all(|n| n.starts_with("date")), "{text}");

    let (text, _) = call(&t, "sql_reference", json!({"function": "%TRUNC%"})).await;
    let names = lines(&text);
    assert!(
        names.iter().any(|n| n == "date_trunc") && names.iter().any(|n| n == "trunc"),
        "{text}"
    );
    assert!(names.iter().all(|n| n.contains("trunc")), "{text}");

    let (text, _) = call(&t, "sql_reference", json!({"function": "abs|to_dat*"})).await;
    assert_eq!(lines(&text), ["abs", "to_date"], "{text}");

    // Without a pattern character: every name that contains the text.
    let (text, _) = call(&t, "sql_reference", json!({"function": "trunc"})).await;
    assert!(lines(&text).iter().any(|n| n == "date_trunc"), "{text}");

    let (text, _) = call(&t, "sql_reference", json!({"function": "abs|"})).await;
    assert!(text.contains("abs | Scalar | 1 | true\n"), "{text}");
    assert!(!text.contains("Arity"), "{text}");
    let (text, _) = call(&t, "sql_reference", json!({})).await;
    assert!(!text.contains("Arity {"), "{text}");
}

#[tokio::test]
async fn run_query_returns_structured_content_with_the_same_rows() {
    let (_d, t) = fixture();
    let r = t
        .call(
            "run_query",
            &args(&json!({"sql": "SELECT id, CAST(NULL AS STRING) AS gap, concat('n', id) AS name, NULL AS void FROM nums ORDER BY id LIMIT 2"})),
        )
        .await;
    assert!(!r.is_error, "{}", r.text);
    let s = r.structured.unwrap();
    assert_eq!(
        s["columns"],
        json!([
            {"name": "id", "type": "bigint"},
            {"name": "gap", "type": "string"},
            {"name": "name", "type": "string"},
            {"name": "void", "type": "void"},
        ])
    );
    // A void column is SQL NULL too, not an empty string.
    assert_eq!(
        s["rows"],
        json!([["1", null, "n1", null], ["2", null, "n2", null]])
    );
    assert_eq!(s["status"], "complete");
    assert_eq!(s["rows_shown"], 2);
    assert_eq!(s["rows_total"], 2);
    assert_eq!(s["total_exact"], true);
    assert!(s["hash"].is_string());
    assert!(s["query_id"].as_str().unwrap().starts_with('q'));
}

#[tokio::test]
async fn structured_content_follows_the_row_cap() {
    let (_d, t) = fixture();
    let r = t
        .call(
            "run_query",
            &args(&json!({"sql": "SELECT id FROM nums ORDER BY id", "max_rows": 3})),
        )
        .await;
    let s = r.structured.unwrap();
    assert_eq!(s["status"], "row_cap");
    assert_eq!(s["rows"].as_array().unwrap().len(), 3);
    assert_eq!(s["total_exact"], false);
    assert!(s["hash"].is_null());
}

#[tokio::test]
async fn describe_and_errors_carry_the_right_structure() {
    let (_d, t) = fixture();
    let r = t
        .call(
            "describe_table",
            &args(&json!({"table": "nums", "sample_rows": 2})),
        )
        .await;
    let s = r.structured.unwrap();
    assert!(s["schema"]["rows"].as_array().unwrap().len() >= 2);
    assert_eq!(s["sample"]["rows"].as_array().unwrap().len(), 2);
    // No sample asked for: still `{schema, sample}`, the sample null.
    let r = t
        .call(
            "describe_table",
            &args(&json!({"table": "nums", "sample_rows": 0})),
        )
        .await;
    let s = r.structured.unwrap();
    assert!(s["schema"]["rows"].is_array() && s["sample"].is_null());
    // A `system` table: no schema part, its columns are the sample's header.
    let r = t
        .call(
            "describe_table",
            &args(&json!({"table": "system.capabilities", "sample_rows": 1})),
        )
        .await;
    assert!(!r.is_error, "{}", r.text);
    let s = r.structured.unwrap();
    assert!(s["schema"].is_null() && s["sample"]["columns"].is_array());
    // An error has text and the error flag only.
    let e = t
        .call("run_query", &args(&json!({"sql": "DROP TABLE nums"})))
        .await;
    assert!(e.is_error && e.structured.is_none());
}

#[tokio::test]
async fn structured_cells_are_cut_like_the_text_cells() {
    let (_d, t) = fixture();
    let r = t
        .call(
            "run_query",
            &args(&json!({"sql": "SELECT repeat('x', 5000) AS big, INTERVAL '3' MONTH AS iv"})),
        )
        .await;
    assert!(!r.is_error, "{}", r.text);
    let s = r.structured.unwrap();
    let big = s["rows"][0][0].as_str().unwrap();
    assert!(big.ends_with('…') && big.chars().count() < 5000, "{big}");
    // The interval prints as the text table prints it.
    let iv = s["rows"][0][1].as_str().unwrap();
    assert!(r.text.contains(iv), "{iv} not in {}", r.text);
}

async fn structured(t: &Tools, name: &str, a: Value) -> (String, Value) {
    let r = t.call(name, &args(&a)).await;
    assert!(!r.is_error, "{}", r.text);
    (r.text, r.structured.unwrap())
}

#[tokio::test]
async fn list_catalogs_returns_structured_content() {
    let (_d, t) = fixture();
    let (_, s) = structured(&t, "list_catalogs", json!({})).await;
    assert_eq!(s, json!({"catalogs": ["spark_catalog", "system"]}));
}

#[tokio::test]
async fn list_tables_returns_structured_content() {
    let (_d, t) = fixture();
    let (text, s) = structured(&t, "list_tables", json!({})).await;
    let rows = s["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].as_array().unwrap().contains(&json!("nums")), "{s}");
    assert!(text.contains("nums"), "{text}");
    assert_eq!(s["not_served"], json!([]));
    // A query has no such field: it is about the listing.
    let (_, q) = structured(&t, "run_query", json!({"sql": "SELECT 1"})).await;
    assert!(q.get("not_served").is_none());
}

#[tokio::test]
async fn search_tables_returns_structured_content() {
    let (_d, t) = fixture();
    let (_, s) = structured(&t, "search_tables", json!({"pattern": "nu*"})).await;
    assert_eq!(s["rows"].as_array().unwrap().len(), 1);
    assert_eq!(s["not_served"], json!([]));
    let (_, s) = structured(&t, "search_tables", json!({"pattern": "absent*"})).await;
    assert_eq!(s["rows"], json!([]));
}

#[tokio::test]
async fn entries_not_served_appear_in_structured_content() {
    let (dir, t) = fixture();
    std::fs::write(dir.path().join("data/broken.parquet"), "not parquet").unwrap();
    for (tool, a) in [
        ("list_tables", json!({})),
        ("search_tables", json!({"pattern": "*"})),
    ] {
        let (text, s) = structured(&t, tool, a).await;
        assert!(text.contains("not served: broken"), "{text}");
        let left = s["not_served"].as_array().unwrap();
        assert_eq!(left.len(), 1, "{s}");
        assert_eq!(left[0]["name"], "broken");
        assert!(
            left[0]["reason"]
                .as_str()
                .unwrap()
                .starts_with("it cannot be read: "),
            "{s}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn structured_table_names_cannot_forge_fields() {
    let (dir, t) = fixture();
    let name = "a -- rows | \"b\"";
    std::fs::write(dir.path().join(format!("data/{name}.parquet")), "no").unwrap();
    let (text, s) = structured(&t, "list_tables", json!({})).await;
    assert!(text.contains("not served: a -- rows"), "{text}");
    // One entry, the name whole in its own field.
    assert_eq!(s["not_served"].as_array().unwrap().len(), 1, "{s}");
    assert_eq!(s["not_served"][0]["name"], name);
}

#[tokio::test]
async fn query_history_returns_structured_content() {
    let (_d, t) = fixture();
    let (_, s) = structured(&t, "query_history", json!({})).await;
    assert_eq!(s, json!({"queries": []}));
    structured(&t, "run_query", json!({"sql": "SELECT 1"})).await;
    let failed = t
        .call("run_query", &args(&json!({"sql": "SELECT nope FROM nums"})))
        .await;
    assert!(failed.is_error);
    let (_, s) = structured(&t, "query_history", json!({})).await;
    let q = s["queries"].as_array().unwrap();
    assert_eq!(q.len(), 2, "{s}");
    assert_eq!(q[0]["query_id"], "q2");
    assert_eq!(q[0]["ok"], false);
    assert_eq!(q[0]["sql"], "SELECT nope FROM nums");
    assert_eq!(q[1]["query_id"], "q1");
    assert_eq!(q[1]["ok"], true);
    assert!(q[1]["elapsed_ms"].is_u64());
}

#[tokio::test]
async fn sql_reference_returns_structured_content() {
    let (_d, t) = fixture();
    let (text, s) = structured(&t, "sql_reference", json!({"function": "date_trunc"})).await;
    let f = s["functions"].as_array().unwrap();
    assert_eq!(f.len(), 1, "{s}");
    assert_eq!(f[0]["name"], "date_trunc");
    assert_eq!(f[0]["kind"], "Scalar");
    let line = format!(
        "date_trunc | {} | {} | {}",
        f[0]["kind"].as_str().unwrap(),
        f[0]["arity"].as_str().unwrap(),
        f[0]["deterministic"].as_bool().unwrap()
    );
    assert!(text.contains(&line), "{text}");
    let (_, s) = structured(&t, "sql_reference", json!({"function": "no_such_function"})).await;
    assert_eq!(s, json!({"functions": []}));
}

#[tokio::test]
async fn structured_metadata_follows_the_row_cap() {
    let (dir, _) = fixture();
    let data = dir.path().join("data");
    let s = Session::new().unwrap();
    let df = s.sql("SELECT 1 AS id").await.unwrap();
    df.write()
        .format("parquet")
        .save(data.join("more").to_str().unwrap())
        .await
        .unwrap();
    let t = Tools::new(McpConfig {
        max_rows: 1,
        ..McpConfig::new(&data)
    });
    let (_, s) = structured(&t, "list_tables", json!({})).await;
    assert_eq!(s["status"], "row_cap", "{s}");
    assert_eq!(s["rows"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn count_total_is_exact_past_the_row_cap() {
    let (_d, t) = fixture();
    let (text, s) = structured(
        &t,
        "run_query",
        json!({"sql": "SELECT id FROM nums ORDER BY id", "max_rows": 5, "count_total": true}),
    )
    .await;
    assert_eq!(s["rows_total"], 50, "{s}");
    assert_eq!(s["total_exact"], true);
    assert_eq!(s["status"], "truncated");
    assert_eq!(s["rows"], json!([["1"], ["2"], ["3"], ["49"], ["50"]]));
    assert!(s["hash"].is_null());
    assert!(text.contains("5 of 50"), "{text}");
}

#[tokio::test]
async fn count_total_of_a_result_under_the_cap_is_the_plain_result() {
    let (_d, t) = fixture();
    let sql = "SELECT id FROM nums ORDER BY id LIMIT 5";
    let (_, plain) = structured(&t, "run_query", json!({"sql": sql, "max_rows": 5})).await;
    let (_, counted) = structured(
        &t,
        "run_query",
        json!({"sql": sql, "max_rows": 5, "count_total": true}),
    )
    .await;
    for key in ["rows", "status", "rows_total", "total_exact", "hash"] {
        assert_eq!(plain[key], counted[key], "{key}");
    }
}

#[tokio::test]
async fn count_total_obeys_the_byte_cap() {
    let (_d, t) = fixture();
    let (_, s) = structured(
        &t,
        "run_query",
        json!({"sql": "SELECT repeat('x', 100) AS w, id FROM nums", "max_rows": 20,
               "max_bytes": 600, "count_total": true}),
    )
    .await;
    assert_eq!(s["rows_total"], 50, "{s}");
    let shown = s["rows"].as_array().unwrap().len();
    assert!(shown > 0 && shown < 20, "{s}");
    assert_eq!(s["rows_shown"], shown);
}

#[tokio::test]
async fn count_total_obeys_the_scan_gate() {
    let (dir, _) = fixture();
    let t = Tools::new(McpConfig {
        gate_bytes: 1,
        ..McpConfig::new(dir.path().join("data"))
    });
    let r = t
        .call(
            "run_query",
            &args(&json!({"sql": "SELECT id FROM nums", "count_total": true})),
        )
        .await;
    assert!(r.text.starts_with("-- not run"), "{}", r.text);
    assert!(r.structured.is_none());
}

#[tokio::test]
async fn count_total_obeys_the_deadline() {
    let (_d, t) = fixture();
    let r = t
        .call(
            "run_query",
            &args(
                &json!({"sql": "SELECT id FROM range(100000000000)", "max_rows": 5,
                          "max_seconds": 1.0, "allow_heavy": true, "count_total": true}),
            ),
        )
        .await;
    // Cancelled before or while rows arrived: never an exact total.
    match r.structured {
        Some(s) => {
            assert_eq!(s["status"], "time_cap", "{s}");
            assert_eq!(s["total_exact"], false);
            // The rows read, not the rows kept (`max_rows + 1`), bound the total from below.
            assert!(s["rows_total"].as_u64().unwrap_or(0) > 6, "{s}");
        }
        None => assert!(r.text.contains("max_seconds"), "{}", r.text),
    }
}

#[tokio::test]
async fn count_total_must_be_a_boolean() {
    let (_d, t) = fixture();
    let (text, err) = call(
        &t,
        "run_query",
        json!({"sql": "SELECT 1", "count_total": "yes"}),
    )
    .await;
    assert!(
        err && text.contains("`count_total` must be a boolean"),
        "{text}"
    );
}

/// The guide is where a user learns what the server offers.
const GUIDE: &str = include_str!("../../../docs/guides/mcp.md");

#[test]
fn the_guide_lists_every_tool() {
    let mut listed: Vec<&str> = GUIDE
        .lines()
        .filter_map(|l| l.strip_prefix("| `")?.split_once("` |").map(|(n, _)| n))
        // The table of resource URIs is not one of tools.
        .filter(|name| !name.contains("://"))
        .collect();
    listed.sort_unstable();
    let mut served: Vec<&str> = krishiv_mcp::tools::TOOL_NAMES.to_vec();
    served.push("server_status");
    served.sort_unstable();
    assert_eq!(listed, served);
}

#[test]
fn the_guide_states_the_default_caps() {
    let config = McpConfig::new(".");
    assert_eq!(config.gate_bytes, 1 << 30);
    assert!(GUIDE.contains(&format!("after {:.0} seconds", config.max_seconds)));
    assert!(GUIDE.contains("scan 1 GiB or more"));
}

#[tokio::test]
async fn sample_dataset_returns_the_first_rows_up_to_its_caps() {
    let (d, t) = fixture();
    for (a, want) in [
        (json!({"dataset": "nums"}), 20),
        (json!({"dataset": "nums", "max_rows": 3}), 3),
        (json!({"dataset": "`nums`", "max_rows": 1000}), 50),
        (json!({"dataset": "nums", "max_rows": 0}), 0),
    ] {
        let r = t.call("sample_dataset", &args(&a)).await;
        assert!(!r.is_error, "{a}: {}", r.text);
        let s = r.structured.unwrap();
        assert_eq!(s["rows"].as_array().unwrap().len(), want, "{a}");
        assert_eq!(s["columns"].as_array().unwrap().len(), 2, "{a}");
    }
    // More rows than the tool's own cap.
    let big = Session::new().unwrap();
    let df = futures::executor::block_on(big.sql("SELECT id FROM range(0, 150)")).unwrap();
    futures::executor::block_on(
        df.write()
            .format("parquet")
            .save(d.path().join("data/big").to_str().unwrap()),
    )
    .unwrap();
    let r = t
        .call(
            "sample_dataset",
            &args(&json!({"dataset": "big", "max_rows": 1000})),
        )
        .await;
    assert!(!r.is_error, "{}", r.text);
    assert_eq!(r.structured.unwrap()["rows"].as_array().unwrap().len(), 100);
    // The server's row cap still holds below it.
    let mut config = McpConfig::new(d.path().join("data"));
    config.max_rows = 2;
    let r = Tools::new(config)
        .call("sample_dataset", &args(&json!({"dataset": "nums"})))
        .await;
    assert_eq!(
        r.structured.unwrap()["rows"].as_array().unwrap().len(),
        2,
        "{}",
        r.text
    );
}

#[tokio::test]
async fn sample_dataset_reads_one_named_table_and_nothing_else() {
    let (d, t) = fixture();
    for a in [
        json!({}),
        json!({"dataset": 1}),
        json!({"dataset": "nums", "max_rows": -1}),
        json!({"dataset": "nums", "allow_heavy": true}),
        json!({"dataset": "nope"}),
        json!({"dataset": "nums; DROP TABLE nums"}),
        json!({"dataset": "nums UNION ALL SELECT 1, 'x'"}),
        json!({"dataset": "(SELECT 1)"}),
        json!({"dataset": format!("parquet.`{}`", d.path().join("secret.txt").display())}),
    ] {
        let (text, err) = call(&t, "sample_dataset", a.clone()).await;
        assert!(err, "{a}: {text}");
        assert!(!text.contains("| secret"), "{a}: {text}");
    }
    // The scan estimate gates it as it gates `run_query`.
    let mut config = McpConfig::new(d.path().join("data"));
    config.gate_bytes = 1;
    let (text, err) = call(
        &Tools::new(config),
        "sample_dataset",
        json!({"dataset": "nums"}),
    )
    .await;
    assert!(!err && text.starts_with("-- not run"), "{text}");
}
