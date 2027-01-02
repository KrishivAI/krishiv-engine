// SPDX-License-Identifier: Apache-2.0
//! `ReadTools`: what the tools answer, what they refuse, their limits and the cost gate.

#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_assistant::{CostApproval, CostQuestion, DATA_FRAMING, ReadLimits, ReadTools};
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{AccessPolicy, AllowAll, EngineRuntime, Principal, PrincipalKind, Session};
use serde_json::{Value, json};

const REFUSED: &str = "KRISHIV_MCP_STATEMENT_NOT_ALLOWED";

async fn run(s: &Session, sql: &str) {
    let done = async { s.sql(sql).await?.collect().await };
    done.await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn runtime(dir: &tempfile::TempDir, gate: &str) -> Arc<EngineRuntime> {
    EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .config("krishiv.agent.gateBytes", gate)
        .build()
        .unwrap()
}

/// A user's session with the table `nums` (ids 1 to 50), a view and a metric view over it.
async fn user(gate: &str) -> (tempfile::TempDir, Session) {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .runtime(runtime(&dir, gate))
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(AllowAll))
        .build()
        .unwrap();
    for sql in [
        "CREATE TABLE nums (id INT, kind STRING) USING parquet COMMENT 'all | numbers'",
        "INSERT INTO nums SELECT CAST(id AS INT), if(id % 2 = 0, 'even', 'odd') FROM range(1, 51)",
        "CREATE VIEW evens AS SELECT id FROM nums WHERE kind = 'even'",
        "CREATE VIEW mv WITH METRICS LANGUAGE YAML AS $$\nversion: 0.1\nsource: nums\ndimensions:\n  - name: kind\n    expr: kind\nmeasures:\n  - name: total\n    expr: sum(id)\n$$",
    ] {
        run(&s, sql).await;
    }
    (dir, s)
}

async fn call(t: &ReadTools, name: &str, args: Value) -> Result<String, String> {
    t.call(name, args.as_object().unwrap()).await
}

async fn query(t: &ReadTools, sql: &str) -> Result<String, String> {
    call(t, "run_query", json!({"sql": sql})).await
}

/// `text` holds every one of `parts`.
#[track_caller]
fn has(text: &str, parts: &[&str]) {
    for part in parts {
        assert!(text.contains(part), "no `{part}` in:\n{text}");
    }
}

#[tokio::test]
async fn every_defined_tool_answers_and_says_its_cells_are_data() {
    let (_dir, s) = user("1g").await;
    let t = ReadTools::new(&s).unwrap();
    let names: Vec<&str> = ReadTools::definitions().iter().map(|d| d.name).collect();
    assert_eq!(
        names,
        [
            "list_tables",
            "describe_table",
            "run_query",
            "explain",
            "sql_reference"
        ]
    );
    for tool in ReadTools::definitions() {
        assert!(tool.description.ends_with(DATA_FRAMING), "{}", tool.name);
        assert_eq!(tool.input_schema["additionalProperties"], json!(false));
        let mut args = json!({});
        for name in tool.input_schema["required"].as_array().unwrap() {
            let name = name.as_str().unwrap();
            args[name] = json!(if name == "sql" { "SELECT 1" } else { "nums" });
        }
        call(&t, tool.name, args)
            .await
            .unwrap_or_else(|e| panic!("{}: {e}", tool.name));
    }
}

#[tokio::test]
async fn a_query_answers_with_its_rows() {
    let (_dir, s) = user("1g").await;
    let t = ReadTools::new(&s).unwrap();
    let text = query(&t, "SELECT count(*) AS n FROM nums").await.unwrap();
    has(&text, &["| n:bigint |", "| 50 |", "rows: 1 of 1"]);
    let text = query(
        &t,
        "SELECT kind, measure(total) AS total FROM mv GROUP BY kind",
    )
    .await
    .unwrap();
    has(&text, &["| even | 650 |", "| odd | 625 |"]);
}

#[tokio::test]
async fn the_model_can_lower_a_limit_and_not_raise_it() {
    let (_dir, s) = user("1g").await;
    let mut limits = ReadLimits::default();
    limits.max_rows = 3;
    let t = ReadTools::new(&s).unwrap().with_limits(limits);
    let rows = async |max_rows: u64| {
        let args = json!({"sql": "SELECT id AS n FROM nums ORDER BY id", "max_rows": max_rows});
        let text = call(&t, "run_query", args).await.unwrap();
        has(&text, &["row cap"]);
        let data = |l: &&str| l.starts_with("| ") && !l.contains("n:int");
        text.lines()
            .filter(data)
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    assert_eq!(rows(2).await, ["| 1 |", "| 2 |"]);
    assert_eq!(rows(1000).await, ["| 1 |", "| 2 |", "| 3 |"]);
}

#[tokio::test]
async fn a_call_past_its_time_limit_ends_with_a_reason() {
    let (_dir, s) = user("1g").await;
    let t = ReadTools::new(&s).unwrap();
    let args = json!({"sql": "SELECT count(*) FROM nums", "max_seconds": 1e-9});
    has(
        &call(&t, "run_query", args).await.unwrap_err(),
        &["time limit", "cancelled"],
    );
    // A query with work for minutes stops at its limit and not at its end.
    let args = json!({
        "sql": "SELECT sum(hash(a.id, b.id)) FROM range(3000000) a CROSS JOIN range(3000000) b",
        "max_seconds": 1,
    });
    // Its stream is open by then, so the answer is what was read, marked as cut. Only a machine too
    // slow to plan it in a second gets the error of the first query.
    // The deadline around the call is only a watchdog against a limit that does not stop it.
    let stopped = tokio::time::timeout(Duration::from_secs(300), call(&t, "run_query", args));
    match stopped
        .await
        .expect("the time limit did not stop the query")
    {
        Ok(text) => has(&text, &["rows: 0 of", "stopped (time cap)"]),
        Err(text) => has(&text, &["time limit", "cancelled"]),
    }
}

#[tokio::test]
async fn the_byte_limit_covers_a_whole_answer() {
    let (_dir, s) = user("1g").await;
    let mut limits = ReadLimits::default();
    limits.max_bytes = 200;
    let t = ReadTools::new(&s).unwrap().with_limits(limits);
    let text = call(&t, "sql_reference", json!({})).await.unwrap();
    has(&text, &["shown; narrow the list with `function`"]);
    // The lines of the list stop at the limit; one footer line follows them.
    let footer = text.lines().last().unwrap();
    assert!(text.len() - footer.len() <= 200, "{text}");
}

#[tokio::test]
async fn whatever_is_not_one_plain_read_is_refused_and_nothing_changes() {
    let (dir, s) = user("1g").await;
    let t = ReadTools::new(&s).unwrap();
    for sql in [
        "INSERT INTO nums VALUES (99, 'x')",
        "DROP TABLE nums",
        "CREATE TABLE copy AS SELECT * FROM nums",
        "SET spark.sql.ansi.enabled = false",
        "SET",
        "SET -v",
        "SET spark.sql.ansi.enabled",
        "EXPLAIN SET",
        "CREATE TEMPORARY FUNCTION f(x INT) RETURNS INT RETURN x",
        "EXPLAIN ANALYZE INSERT INTO nums VALUES (99, 'x')",
        // Reads, but with no estimate for the gate to check.
        "EXECUTE IMMEDIATE 'SELECT * FROM nums'",
        "EXPLAIN ANALYZE EXECUTE IMMEDIATE 'SELECT * FROM nums'",
        "BEGIN SELECT * FROM nums; END",
        // Reads of a kind that is not on the list.
        "LIST JAR",
        "EXPLAIN ANALYZE SHOW TABLES",
        "EXPLAIN EXPLAIN SELECT 1",
    ] {
        has(&query(&t, sql).await.unwrap_err(), &[REFUSED]);
        call(&t, "explain", json!({ "sql": sql }))
            .await
            .unwrap_err();
    }
    let files = format!("SELECT * FROM parquet.`{}/nums`", dir.path().display());
    has(&query(&t, &files).await.unwrap_err(), &[REFUSED]);
    // Two statements are no statement, whatever the first one is.
    query(&t, "SELECT 1; DROP TABLE nums").await.unwrap_err();
    // `explain` never runs the query.
    let args = json!({"sql": "EXPLAIN ANALYZE SELECT * FROM nums"});
    has(&call(&t, "explain", args).await.unwrap_err(), &[REFUSED]);

    let fresh = ReadTools::new(&s).unwrap();
    let text = query(&fresh, "SELECT count(*) AS n FROM nums")
        .await
        .unwrap();
    has(&text, &["| 50 |"]);
    let text = call(&fresh, "list_tables", json!({})).await.unwrap();
    has(&text, &["-- tables: 3 of 3"]);
}

#[tokio::test]
async fn the_kinds_on_the_list_answer() {
    let (_dir, s) = user("1g").await;
    let t = ReadTools::new(&s).unwrap();
    for (sql, part) in [
        ("SHOW TABLES", "nums"),
        ("DESCRIBE TABLE nums", "kind"),
        ("EXPLAIN SELECT * FROM nums", "nums"),
        ("EXPLAIN ANALYZE SELECT * FROM nums", "nums"),
    ] {
        has(&query(&t, sql).await.unwrap(), &[part]);
    }
}

#[tokio::test]
async fn a_secret_in_a_setting_reaches_no_answer() {
    const SECRET: &str = "s3cr3t-value";
    let (_dir, s) = user("1g").await;
    // A name that no redaction rule knows.
    s.conf().set("my.app.note", SECRET).unwrap();
    let t = ReadTools::new(&s).unwrap();
    for sql in [
        "SET",
        "SET -v",
        "SET my.app.note",
        "SELECT '${my.app.note}' AS x",
        "SELECT ${my.app.note} AS x",
        "SELECT '${env:PATH}' AS x",
        "SELECT * FROM system.sessions",
        "SELECT * FROM system.queries",
        "SHOW TABLES",
        "SHOW TBLPROPERTIES nums",
        "DESCRIBE TABLE EXTENDED nums",
        "EXPLAIN ANALYZE SELECT * FROM nums",
    ] {
        for tool in ["run_query", "explain"] {
            let (Ok(text) | Err(text)) = call(&t, tool, json!({ "sql": sql })).await;
            assert!(!text.contains(SECRET), "{tool} {sql}: {text}");
        }
    }
    for (tool, args) in [
        ("list_tables", json!({})),
        ("describe_table", json!({"table": "nums"})),
        ("describe_table", json!({"table": "${my.app.note}"})),
        ("sql_reference", json!({})),
    ] {
        let (Ok(text) | Err(text)) = call(&t, tool, args).await;
        assert!(!text.contains(SECRET), "{tool}: {text}");
    }
}

/// The history holds the text of every statement of the session, with whatever literals it had.
#[tokio::test]
async fn the_query_history_reaches_no_answer() {
    let (_dir, s) = user("1g").await;
    run(&s, "SELECT 'hunter2' AS x").await;
    run(&s, "CREATE VIEW past AS SELECT * FROM system.queries").await;
    let t = ReadTools::new(&s).unwrap();
    for sql in [
        "SELECT * FROM system.queries",
        "SELECT count(*) FROM system.queries WHERE query_text LIKE '%hunter2%'",
        "SELECT * FROM past",
    ] {
        for tool in ["run_query", "explain"] {
            let e = call(&t, tool, json!({ "sql": sql })).await.unwrap_err();
            assert!(!e.contains("'hunter2'"), "{tool} {sql}: {e}");
        }
    }
}

/// A function that calls a service can spend money and send data, so ADR 0071 has the tools refuse
/// it: every one the registry marks as having an effect, also through a view and in a subquery.
#[tokio::test]
async fn a_query_that_calls_a_model_is_refused() {
    let registry = krishiv_functions::registry::builtins();
    let unmarked: Vec<&str> = registry
        .functions()
        .iter()
        .map(|f| f.name)
        .filter(|n| n.starts_with("ai_") || n.starts_with("try_ai_") || n.starts_with("http"))
        .filter(|n| !registry.side_effects(n))
        .collect();
    assert_eq!(unmarked, [""; 0]);

    let (_dir, s) = user("1g").await;
    run(
        &s,
        "CREATE VIEW asks AS SELECT ai_complete('hello', 'm') AS a",
    )
    .await;
    let t = ReadTools::new(&s).unwrap();
    for sql in [
        "SELECT ai_complete('hello', 'm')",
        "SELECT ai_count_tokens('hello', 'm')",
        "SELECT 1 WHERE EXISTS (SELECT ai_embed('hello', 'm'))",
        "SELECT * FROM asks",
        "EXPLAIN ANALYZE SELECT ai_complete('hello', 'm')",
    ] {
        let e = call(&t, "run_query", json!({ "sql": sql }))
            .await
            .unwrap_err();
        assert!(e.contains("calls a model"), "{sql}: {e}");
    }
}

/// Tools whose queries read at most `bytes`.
fn scanning(s: &Session, bytes: u64) -> ReadTools {
    let mut limits = ReadLimits::default();
    limits.max_scan_bytes = bytes;
    ReadTools::new(s).unwrap().with_limits(limits)
}

#[tokio::test]
async fn an_estimate_above_the_scan_limit_is_not_run_and_not_asked_about() {
    // With the cost question on, and off.
    for gate in ["1b", "0"] {
        let (_dir, s) = user(gate).await;
        let person = Person::new(true, Duration::ZERO);
        for bytes in [0, 1] {
            let t = scanning(&s, bytes).with_approval(Arc::clone(&person) as Arc<dyn CostApproval>);
            let text = query(&t, "SELECT * FROM nums").await.unwrap();
            has(&text, &["-- not run", "above the limit of 1 bytes"]);
            assert!(!text.contains("| odd |"), "{text}");
            has(&query(&t, "SELECT 1 AS one").await.unwrap(), &["| 1 |"]);
        }
        assert!(person.asked().is_empty());
    }
}

#[tokio::test]
async fn a_read_stops_at_the_scan_limit() {
    let (_dir, s) = user("1g").await;
    // The sample of a stored table has no estimate, so the limit on the read itself stops it.
    let args = json!({"table": "nums"});
    let text = call(&scanning(&s, 1), "describe_table", args.clone())
        .await
        .unwrap();
    has(&text, &["| kind | string |", "KRISHIV_QUERY_SCAN_LIMIT"]);
    let text = call(&ReadTools::new(&s).unwrap(), "describe_table", args)
        .await
        .unwrap();
    has(&text, &["rows: 5 of"]);
}

#[tokio::test]
async fn a_read_of_unknown_size_runs_says_so_and_stops_at_the_scan_limit() {
    let (_dir, s) = user("1b").await;
    run(&s, "CREATE TABLE plain (word STRING) USING csv").await;
    run(&s, "INSERT INTO plain VALUES ('apple'), ('pear')").await;
    let person = Person::new(true, Duration::ZERO);
    let ask = |t: ReadTools| t.with_approval(Arc::clone(&person) as Arc<dyn CostApproval>);
    let text = query(&ask(ReadTools::new(&s).unwrap()), "SELECT * FROM plain")
        .await
        .unwrap();
    has(&text, &["-- scan size unknown", "| pear |"]);
    let (Ok(text) | Err(text)) = query(&ask(scanning(&s, 1)), "SELECT * FROM plain").await;
    has(&text, &["KRISHIV_QUERY_SCAN_LIMIT"]);
    assert!(!text.contains("| pear |"), "{text}");
    assert!(person.asked().is_empty());
}

#[tokio::test]
async fn a_lower_scan_limit_of_the_user_holds_and_theirs_is_not_changed() {
    const KEY: &str = "krishiv.query.maxScanBytes";
    let (_dir, s) = user("1g").await;
    let before = s.conf().get(KEY);
    query(&scanning(&s, 1), "SELECT * FROM nums").await.unwrap();
    assert_eq!(s.conf().get(KEY), before);
    s.conf().set(KEY, "2b").unwrap();
    let text = query(&scanning(&s, 1 << 30), "SELECT * FROM nums")
        .await
        .unwrap();
    has(&text, &["above the limit of 2 bytes"]);
}

#[tokio::test]
async fn at_the_gate_a_query_does_not_run_and_shows_its_cost() {
    let (_dir, s) = user("1b").await;
    let t = ReadTools::new(&s).unwrap();
    for sql in ["SELECT * FROM nums", "EXPLAIN ANALYZE SELECT * FROM nums"] {
        let text = query(&t, sql).await.unwrap();
        has(&text, &["-- not run: estimated scan"]);
        assert!(!text.contains("| odd |"), "{text}");
    }
    // Nothing scanned, nothing to ask; and a plan costs nothing.
    has(&query(&t, "SELECT 1 AS one").await.unwrap(), &["| 1 |"]);
    let args = json!({"sql": "SELECT * FROM nums"});
    let text = call(&t, "explain", args).await.unwrap();
    assert!(!text.contains("not run"), "{text}");
    has(&text, &["== Physical Plan ==", "nums"]);
    // The sample of a view can scan all of its tables; the columns are still told.
    let text = call(&t, "describe_table", json!({"table": "evens"}))
        .await
        .unwrap();
    has(&text, &["| id | int |", "-- not run: estimated scan"]);
}

/// Answers every question the same way after `wait`, and keeps the questions.
#[derive(Debug)]
struct Person {
    yes: bool,
    wait: Duration,
    asked: Mutex<Vec<CostQuestion>>,
}

impl Person {
    fn new(yes: bool, wait: Duration) -> Arc<Self> {
        let asked = Mutex::default();
        Arc::new(Self { yes, wait, asked })
    }

    fn asked(&self) -> Vec<String> {
        let asked = self.asked.lock().unwrap();
        asked.iter().map(|q| q.sql.clone()).collect()
    }
}

impl CostApproval for Person {
    fn approve<'a>(&'a self, question: &'a CostQuestion) -> BoxFuture<'a, bool> {
        self.asked.lock().unwrap().push(question.clone());
        Box::pin(async move {
            tokio::time::sleep(self.wait).await;
            self.yes
        })
    }
}

#[tokio::test]
async fn a_yes_runs_the_query_it_was_shown_once() {
    let (_dir, s) = user("1b").await;
    let person = Person::new(true, Duration::ZERO);
    let t = ReadTools::new(&s)
        .unwrap()
        .with_approval(Arc::clone(&person) as Arc<dyn CostApproval>);
    let sql = "SELECT count(id) AS n FROM nums";
    has(&query(&t, sql).await.unwrap(), &["| 50 |"]);
    {
        let asked = person.asked.lock().unwrap();
        assert_eq!(asked[0].sql, sql);
        assert_eq!(asked[0].gate_bytes, 1);
        assert!(asked[0].scan_bytes > 0 && !asked[0].plan.is_empty());
    }
    // The same query again, and a changed one, each ask for themselves.
    let changed = "SELECT min(id) AS n FROM nums";
    query(&t, sql).await.unwrap();
    has(&query(&t, changed).await.unwrap(), &["| 1 |"]);
    assert_eq!(person.asked(), [sql, sql, changed]);
    // No question where there is no cost, for a refused statement, or for a sample.
    query(&t, "SELECT 1 AS one").await.unwrap();
    query(&t, "DROP TABLE nums").await.unwrap_err();
    let text = call(&t, "describe_table", json!({"table": "evens"}))
        .await
        .unwrap();
    has(&text, &["-- not run", "too large for a sample"]);
    assert_eq!(person.asked().len(), 3);
}

#[tokio::test]
async fn without_a_yes_the_query_does_not_run_and_the_model_is_told_why() {
    let (_dir, s) = user("1b").await;
    let person = Person::new(false, Duration::ZERO);
    let t = ReadTools::new(&s)
        .unwrap()
        .with_approval(Arc::clone(&person) as Arc<dyn CostApproval>);
    for sql in ["SELECT * FROM nums", "EXPLAIN ANALYZE SELECT * FROM nums"] {
        let text = query(&t, sql).await.unwrap();
        has(&text, &["-- not run", "did not approve"]);
        assert!(!text.contains("| odd |"), "{text}");
    }
    assert_eq!(person.asked().len(), 2);
    let alone = ReadTools::new(&s).unwrap();
    let text = query(&alone, "SELECT * FROM nums").await.unwrap();
    has(&text, &["-- not run", "nobody can approve"]);
}

#[tokio::test]
async fn the_wait_for_an_answer_is_not_time_of_the_query() {
    let (_dir, s) = user("1b").await;
    let t = ReadTools::new(&s)
        .unwrap()
        .with_approval(Person::new(true, Duration::from_secs(6)));
    let args = json!({"sql": "SELECT count(id) AS n FROM nums", "max_seconds": 5});
    has(&call(&t, "run_query", args).await.unwrap(), &["| 50 |"]);
}

#[tokio::test]
async fn a_gate_of_zero_asks_about_no_cost_and_still_refuses_a_write() {
    let (_dir, s) = user("0").await;
    let t = ReadTools::new(&s).unwrap();
    let text = query(&t, "SELECT count(*) AS n FROM nums").await.unwrap();
    has(&text, &["| 50 |"]);
    has(&query(&t, "DROP TABLE nums").await.unwrap_err(), &[REFUSED]);
}

#[tokio::test]
async fn a_listing_shows_types_and_keeps_a_comment_in_its_cell() {
    let (_dir, s) = user("1g").await;
    let t = ReadTools::new(&s).unwrap();
    let text = call(&t, "list_tables", json!({})).await.unwrap();
    has(
        &text,
        &["`mv` | METRIC_VIEW", "`evens` | VIEW", "all \\| numbers"],
    );
    let text = call(&t, "list_tables", json!({"pattern": "n*|x"}))
        .await
        .unwrap();
    has(&text, &["`nums`", "-- tables: 1 of 1"]);
    let mut limits = ReadLimits::default();
    limits.max_rows = 1;
    let few = ReadTools::new(&s).unwrap().with_limits(limits);
    let text = call(&few, "list_tables", json!({})).await.unwrap();
    has(&text, &["-- tables: 1 of 3; narrow the list"]);
    let args = json!({"namespace": "nowhere"});
    has(
        &call(&t, "list_tables", args).await.unwrap_err(),
        &["SCHEMA_NOT_FOUND"],
    );
}

#[tokio::test]
async fn a_description_has_columns_and_a_sample_or_the_metric_views_definition() {
    let (_dir, s) = user("1g").await;
    let t = ReadTools::new(&s).unwrap();
    let describe = async |args: Value| call(&t, "describe_table", args).await;
    let text = describe(json!({"table": "nums", "sample_rows": 2}))
        .await
        .unwrap();
    has(&text, &["| kind | string |", "id:int", "rows: 2 of 2"]);
    let text = describe(json!({"table": "nums", "sample_rows": 0}))
        .await
        .unwrap();
    assert!(!text.contains("id:int"), "{text}");
    let text = describe(json!({"table": "mv"})).await.unwrap();
    has(&text, &["total", "sum(id)"]);
    // `DESCRIBE` does not know a `system` table: its columns are the header of the sample.
    for rows in [0, 2] {
        let text = describe(json!({"table": "system.sessions", "sample_rows": rows}))
            .await
            .unwrap();
        has(&text, &["session_id:string"]);
    }
    // The query history holds the text of the user's statements, so the tools refuse it.
    for table in ["system.queries", "SYSTEM.`Queries`"] {
        let error = describe(json!({ "table": table })).await.unwrap_err();
        has(&error, &[REFUSED, "query history"]);
    }
    let error = describe(json!({"table": "gone"})).await.unwrap_err();
    has(&error, &["TABLE_OR_VIEW_NOT_FOUND"]);
    describe(json!({"table": "nums; DROP TABLE nums"}))
        .await
        .unwrap_err();
}

#[tokio::test]
async fn a_table_without_a_grant_is_neither_listed_nor_read() {
    let dir = tempfile::tempdir().unwrap();
    let rt = runtime(&dir, "1g");
    let grants = Grants::new(Arc::new(MemoryGrantStore::new()));
    let session = |name: &str, admin: bool| {
        let inner: Arc<dyn AccessPolicy> = Arc::new(AllowAll);
        let policy = Arc::new(GrantsPolicy::new(Arc::clone(&grants), inner, admin));
        Session::builder()
            .runtime(Arc::clone(&rt))
            .principal(Principal::new(name, PrincipalKind::User))
            .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
            .grants(policy)
            .build()
            .unwrap()
    };
    let root = session("root", true);
    for sql in [
        "CREATE TABLE open (a INT) USING parquet",
        "CREATE TABLE closed (a INT) USING parquet",
        "GRANT USAGE ON CATALOG spark_catalog TO user:ana",
        "GRANT USAGE ON SCHEMA default TO user:ana",
        "GRANT SELECT ON TABLE open TO user:ana",
    ] {
        run(&root, sql).await;
    }
    let t = ReadTools::new(&session("ana", false)).unwrap();
    query(&t, "SELECT * FROM open").await.unwrap();
    let text = call(&t, "list_tables", json!({})).await.unwrap();
    has(&text, &["`open`"]);
    assert!(!text.contains("closed"), "{text}");
    query(&t, "SELECT * FROM closed").await.unwrap_err();
    call(&t, "explain", json!({"sql": "SELECT * FROM closed"}))
        .await
        .unwrap_err();
    // Hidden and missing read the same.
    let hidden = call(&t, "describe_table", json!({"table": "closed"})).await;
    let missing = call(&t, "describe_table", json!({"table": "gone"})).await;
    assert_eq!(
        hidden.unwrap_err().replace("closed", "gone"),
        missing.unwrap_err()
    );
    for (tool, args) in [
        ("run_query", json!({"sql": "SELECT * FROM closed"})),
        ("explain", json!({"sql": "SELECT * FROM closed"})),
        ("run_query", json!({"sql": "DESCRIBE TABLE closed"})),
    ] {
        let hidden = call(&t, tool, args.clone()).await.unwrap_err();
        let gone: Value =
            serde_json::from_str(&args.to_string().replace("closed", "gone")).unwrap();
        let missing = call(&t, tool, gone).await.unwrap_err();
        assert_eq!(hidden.replace("closed", "gone"), missing, "{tool} {args}");
    }
    // A grant is checked when the call runs, so one that is gone since the copy was made is gone.
    run(&root, "REVOKE SELECT ON TABLE open FROM user:ana").await;
    query(&t, "SELECT * FROM open").await.unwrap_err();
    let text = call(&t, "list_tables", json!({})).await.unwrap();
    assert!(!text.contains("open"), "{text}");
}

#[tokio::test]
async fn a_wrong_argument_is_named() {
    let (_dir, s) = user("1g").await;
    let t = ReadTools::new(&s).unwrap();
    for (tool, args, named) in [
        ("run_query", json!({}), "`sql` is required"),
        ("run_query", json!({"sql": 1}), "`sql` must be a string"),
        (
            "run_query",
            json!({"sql": "SELECT 1", "allow_heavy": true}),
            "unknown argument `allow_heavy`",
        ),
        (
            "run_query",
            json!({"sql": "SELECT 1", "max_rows": -1}),
            "`max_rows` must be",
        ),
        (
            "run_query",
            json!({"sql": "SELECT 1", "max_seconds": 0}),
            "`max_seconds` must be",
        ),
        ("drop_table", json!({}), "there is no tool `drop_table`"),
    ] {
        let error = call(&t, tool, args).await.unwrap_err();
        has(&error, &["INVALID_PARAMETER_VALUE", named]);
    }
}

#[tokio::test]
async fn the_function_list_is_searched_by_name() {
    let (_dir, s) = user("1g").await;
    let t = ReadTools::new(&s).unwrap();
    let args = json!({"function": "date_tr*"});
    let text = call(&t, "sql_reference", args).await.unwrap();
    has(&text, &["\ndate_trunc | ", "-- functions: 1\n"]);
}

#[tokio::test]
async fn a_secret_under_a_plain_key_reaches_no_answer() {
    let (_dir, s) = user("1g").await;
    for sql in [
        "CREATE TABLE kept (id INT) USING parquet OPTIONS ('note' = 'hunter2') TBLPROPERTIES ('remark' = 'hunter2')",
        "ALTER VIEW evens SET TBLPROPERTIES ('remark' = 'hunter2')",
        "ALTER VIEW mv SET TBLPROPERTIES ('remark' = 'hunter2')",
        "CREATE NAMESPACE ns WITH DBPROPERTIES ('remark' = 'hunter2')",
    ] {
        run(&s, sql).await;
    }
    let t = ReadTools::new(&s).unwrap();
    for sql in [
        "SHOW TBLPROPERTIES kept",
        "SHOW TBLPROPERTIES kept ('remark')",
        "SHOW TBLPROPERTIES evens",
        "SHOW CREATE TABLE kept",
        "SHOW CREATE TABLE evens",
        "SHOW TABLE EXTENDED LIKE 'kept'",
        "DESCRIBE TABLE EXTENDED kept",
        "DESCRIBE FORMATTED kept",
        "DESCRIBE TABLE EXTENDED kept AS JSON",
        "DESCRIBE NAMESPACE EXTENDED ns",
        "EXPLAIN DESCRIBE TABLE EXTENDED kept",
    ] {
        for tool in ["run_query", "explain"] {
            let e = call(&t, tool, json!({"sql": sql})).await.unwrap_err();
            assert!(!e.contains("hunter2"), "{tool} {sql}: {e}");
            if tool == "run_query" {
                has(&e, &[REFUSED, "describe_table"]);
            }
        }
    }
    for table in ["kept", "evens", "mv"] {
        let text = call(&t, "describe_table", json!({"table": table})).await;
        let text = text.unwrap();
        assert!(!text.contains("hunter2"), "{text}");
        if table == "mv" {
            has(&text, &["sum(id)"]);
        }
    }
    for sql in [
        "DESCRIBE TABLE kept",
        "DESCRIBE NAMESPACE ns",
        "SHOW COLUMNS IN kept",
    ] {
        let text = query(&t, sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(!text.contains("hunter2"), "{text}");
    }
}

#[tokio::test]
async fn rows_too_wide_to_hold_are_cut_with_a_reason() {
    let (_dir, s) = user("1g").await;
    let t = ReadTools::new(&s).unwrap();
    // 3 MB a row, so 50 rows are past what one answer keeps.
    let wide = |rows: u32| {
        format!("SELECT repeat(concat('x', id), 1500000) AS w FROM nums WHERE id <= {rows}")
    };
    let few = query(&t, &wide(2)).await.unwrap();
    has(&few, &["rows: 2 of 2"]);
    assert!(!few.contains("too wide"), "{few}");
    let many = format!("{} UNION ALL {}", wide(50), wide(50));
    let cut = query(&t, &many).await.unwrap();
    has(
        &cut,
        &["-- stopped reading: the rows are too wide", "stopped"],
    );
}
