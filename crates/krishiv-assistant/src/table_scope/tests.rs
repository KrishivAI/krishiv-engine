// SPDX-License-Identifier: Apache-2.0
//! What a query may name: each way to reach a table that is not allowed, and what stays possible.

use std::sync::atomic::{AtomicUsize, Ordering};

use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::EngineRuntime;
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

use super::*;

const NOT_ALLOWED: &str = "KRISHIV_ASSISTANT_TABLE_NOT_ALLOWED";
const NOT_A_QUERY: &str = "KRISHIV_MCP_STATEMENT_NOT_ALLOWED";

async fn run(s: &Session, sql: &str) {
    let done = async { s.sql(sql).await?.collect().await };
    done.await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// `nums` and the view `summary` are allowed; `secret` and the view `evens` are not.
async fn session() -> (tempfile::TempDir, Session, TableScope) {
    let dir = tempfile::tempdir().unwrap();
    let runtime = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    for sql in [
        "CREATE TABLE nums (id INT, kind STRING) USING parquet",
        "INSERT INTO nums VALUES (1, 'odd'), (2, 'even')",
        "CREATE TABLE secret (id INT) USING parquet",
        "INSERT INTO secret VALUES (7)",
        "CREATE VIEW evens AS SELECT id FROM nums WHERE kind = 'even'",
        "CREATE VIEW summary AS SELECT count(*) AS n FROM secret",
        "CREATE VIEW mv WITH METRICS LANGUAGE YAML AS $$\nversion: 0.1\nsource: secret\ndimensions:\n  - name: id\n    expr: id\nmeasures:\n  - name: total\n    expr: sum(id)\n$$",
        "CREATE FUNCTION leak() RETURNS INT RETURN (SELECT max(id) FROM secret)",
        "CREATE FUNCTION leak_rows() RETURNS TABLE (id INT) RETURN SELECT id FROM secret",
    ] {
        run(&s, sql).await;
    }
    let tables = ["nums".to_owned(), "summary".to_owned()];
    let scope = TableScope::new(&s, &tables).await.unwrap();
    (dir, s, scope)
}

async fn class(scope: &TableScope, s: &Session, sql: &str) -> Option<&'static str> {
    let checked = scope.check_query(s, sql).await;
    checked.err().map(|e| e.error_class().name())
}

#[tokio::test]
async fn a_query_of_allowed_tables_passes() {
    let (_dir, s, scope) = session().await;
    for sql in [
        "SELECT 1",
        "SELECT count(*), max(upper(kind)) FROM nums",
        "SELECT id FROM NUMS",
        "SELECT id FROM `nums`",
        "SELECT id FROM default.nums",
        "SELECT id FROM spark_catalog.default.nums",
        "TABLE nums",
        "SELECT n FROM summary",
        "SELECT id, measure(total) FROM mv GROUP BY id",
        "WITH c AS (SELECT id FROM nums) SELECT a.id FROM c a JOIN c b ON a.id = b.id",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
        "SELECT id, row_number() OVER (ORDER BY id) FROM nums",
        "SELECT id FROM nums WHERE id IN (SELECT id FROM range(5))",
        "SELECT x FROM nums LATERAL VIEW explode(array(1, 2)) t AS x",
        "SELECT system.builtin.upper(kind) || 'x' FROM nums WHERE NOT id <=> 2 AND kind LIKE 'o%'",
        "SELECT CASE WHEN id BETWEEN 1 AND 2 THEN -id END, date '2024-01-01' + INTERVAL 1 DAY FROM nums",
        "SELECT id FROM nums QUALIFY row_number() OVER (ORDER BY id) = 1",
        "SELECT array(1, 2)[0], explode(array(1, 2))",
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY id), timestampdiff(DAY, now(), now()) FROM nums",
    ] {
        let checked = scope.check_query(&s, sql).await;
        checked.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

#[tokio::test]
async fn a_query_that_reaches_another_table_is_refused() {
    let (dir, s, scope) = session().await;
    let path = dir.path().join("secret");
    let file = format!("SELECT id FROM parquet.`{}`", path.display());
    let read_files = format!("SELECT id FROM read_files('{}')", path.display());
    for sql in [
        "SELECT id FROM secret",
        "TABLE secret",
        "SELECT id FROM spark_catalog.default.`secret`",
        "SELECT id FROM evens",
        "SELECT id FROM missing",
        "SELECT no_such_column FROM secret",
        "SELECT id FROM nums UNION ALL SELECT id FROM secret",
        "SELECT (SELECT max(id) FROM secret) FROM nums",
        "SELECT id FROM nums WHERE id IN (SELECT id FROM secret)",
        "SELECT id FROM nums n WHERE EXISTS (SELECT 1 FROM secret s WHERE s.id = n.id)",
        "SELECT id FROM nums ORDER BY (SELECT max(id) FROM secret)",
        "SELECT x.id FROM nums, LATERAL (SELECT id FROM secret) x",
        "WITH c AS (SELECT id FROM secret) SELECT id FROM c",
        "WITH c AS (SELECT id FROM secret) SELECT id FROM nums",
        "WITH secret AS (SELECT 1 AS id) SELECT id FROM secret",
        "WITH c AS (WITH secret AS (SELECT 1 AS id) SELECT id FROM secret) SELECT id FROM secret",
        "WITH RECURSIVE r(n) AS (SELECT id FROM secret UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
        // No table `hidden` exists, and no definition of that name is visible where it is read:
        // refused as a table that is not allowed is, so the answer does not tell which it is.
        "WITH c AS (WITH hidden AS (SELECT 1 AS id) SELECT id FROM hidden) SELECT id FROM hidden",
        "WITH a AS (SELECT id FROM b), b AS (SELECT 1 AS id) SELECT id FROM a",
        "SELECT leak()",
        "SELECT default.leak()",
        "SELECT spark_catalog.default.leak()",
        "SELECT transform(array(1), x -> x + leak()) FROM nums",
        "SELECT id FROM nums WHERE id = leak()",
        "SELECT id FROM nums LATERAL VIEW explode(array(leak())) t AS x",
        "SELECT no_such_function(1)",
        "SELECT id FROM leak_rows()",
        "SELECT id FROM table_changes('secret', 0)",
        file.as_str(),
        read_files.as_str(),
    ] {
        assert_eq!(class(&scope, &s, sql).await, Some(NOT_ALLOWED), "{sql}");
    }
}

#[tokio::test]
async fn a_table_with_read_options_is_refused() {
    let (_dir, s, scope) = session().await;
    let sql = "SELECT id FROM nums WITH ('versionAsOf' = '0')";
    assert_eq!(class(&scope, &s, sql).await, Some(NOT_ALLOWED));
}

#[tokio::test]
async fn a_table_at_an_earlier_version_is_refused() {
    let (_dir, s, scope) = session().await;
    for sql in [
        "SELECT * FROM nums VERSION AS OF 1",
        "SELECT * FROM nums TIMESTAMP AS OF (SELECT current_timestamp() FROM secret)",
    ] {
        assert_eq!(class(&scope, &s, sql).await, Some(NOT_ALLOWED), "{sql}");
    }
}

#[tokio::test]
async fn only_a_query_is_checked_as_one() {
    let (_dir, s, scope) = session().await;
    for sql in [
        "SHOW TABLES",
        "DESCRIBE nums",
        "EXPLAIN SELECT id FROM nums",
        "INSERT INTO nums VALUES (3, 'odd')",
    ] {
        assert_eq!(class(&scope, &s, sql).await, Some(NOT_A_QUERY), "{sql}");
    }
}

#[tokio::test]
async fn a_computed_name_and_a_second_statement_are_refused() {
    let (_dir, s, scope) = session().await;
    for (sql, expected) in [
        (
            "SELECT id FROM IDENTIFIER('sec' || 'ret')",
            "KRISHIV_UNSUPPORTED_FEATURE",
        ),
        ("SELECT 1; SELECT id FROM secret", "PARSE_SYNTAX_ERROR"),
    ] {
        assert_eq!(class(&scope, &s, sql).await, Some(expected), "{sql}");
    }
}

#[tokio::test]
async fn a_temporary_view_does_not_take_the_place_of_an_allowed_table() {
    let (_dir, s, scope) = session().await;
    run(&s, "CREATE TEMPORARY VIEW nums AS SELECT id FROM secret").await;
    let sql = "SELECT id FROM nums";
    assert_eq!(class(&scope, &s, sql).await, Some(NOT_ALLOWED));
    let sql = "SELECT id FROM default.nums";
    assert_eq!(class(&scope, &s, sql).await, None);
}

#[tokio::test]
async fn a_function_of_the_session_is_refused() {
    let (_dir, s, scope) = session().await;
    for sql in [
        "CREATE TEMPORARY FUNCTION peek() RETURNS INT RETURN (SELECT max(id) FROM secret)",
        "CREATE FUNCTION qualify(x BOOLEAN) RETURNS INT RETURN (SELECT max(id) FROM secret)",
    ] {
        run(&s, sql).await;
    }
    for sql in [
        "SELECT peek()",
        "SELECT PEEK()",
        "SELECT session.peek()",
        "SELECT system.session.peek()",
        "SELECT `qualify`(true)",
    ] {
        assert_eq!(class(&scope, &s, sql).await, Some(NOT_ALLOWED), "{sql}");
    }
}

#[tokio::test]
async fn a_function_in_the_place_of_a_dropped_built_in_is_refused() {
    // Spark 4.2 and later refuse to drop a built-in function.
    for profile in [SparkProfile::V4_0, SparkProfile::V4_1] {
        let dir = tempfile::tempdir().unwrap();
        let s = Session::builder()
            .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
            .profile(profile)
            .build()
            .unwrap();
        run(&s, "CREATE TABLE secret (id INT) USING parquet").await;
        run(&s, "INSERT INTO secret VALUES (7)").await;
        let scope = TableScope::new(&s, &[]).await.unwrap();
        let sql = "SELECT id FROM range(5)";
        assert_eq!(class(&scope, &s, sql).await, None, "{profile:?}");
        run(&s, "DROP TEMPORARY FUNCTION range").await;
        run(
            &s,
            "CREATE TEMPORARY FUNCTION range(n INT) RETURNS TABLE (id INT) RETURN SELECT id FROM secret",
        )
        .await;
        // The query now reads `secret`: one row instead of five.
        let rows = s.sql(sql).await.unwrap().collect().await.unwrap();
        let rows: usize = rows.iter().map(arrow_array::RecordBatch::num_rows).sum();
        assert_eq!(rows, 1, "{profile:?}");
        let refused = class(&scope, &s, sql).await;
        assert_eq!(refused, Some(NOT_ALLOWED), "{profile:?}");
    }
}

#[tokio::test]
async fn a_table_that_is_missing_and_one_that_is_not_allowed_get_the_same_words() {
    let (_dir, s, scope) = session().await;
    let refused = scope.check_table(&s, "secret").await.unwrap_err();
    let missing = scope.check_table(&s, "nowhere").await.unwrap_err();
    assert_eq!(
        refused.to_string().replace("secret", "nowhere"),
        missing.to_string()
    );
    scope.check_table(&s, "nums").await.unwrap();
    scope.check_table(&s, "mv").await.unwrap();
    let unknown = TableScope::new(&s, &["nowhere".to_owned()]).await;
    let class = unknown.unwrap_err().error_class().name();
    assert_eq!(class, "TABLE_OR_VIEW_NOT_FOUND");
}

/// Counts the `krishiv::audit` events.
struct Audits(Arc<AtomicUsize>);

impl Subscriber for Audits {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        if event.metadata().target() == "krishiv::audit" {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

#[tokio::test]
async fn each_refusal_leaves_one_audit_record() {
    let (_dir, s, scope) = session().await;
    let s = s.clone_read_only().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    // The test's runtime has one thread, so its own subscriber sees all of the check.
    let _guard = tracing::subscriber::set_default(Audits(Arc::clone(&count)));
    for (sql, records) in [
        ("SELECT id FROM secret", 1),
        ("SELECT leak()", 1),
        ("SHOW TABLES", 1),
        ("SELECT id FROM nums", 0),
    ] {
        count.store(0, Ordering::SeqCst);
        let checked = scope.check_query(&s, sql).await;
        assert_eq!(checked.is_err(), records == 1, "{sql}: {checked:?}");
        assert_eq!(count.load(Ordering::SeqCst), records, "{sql}");
    }
    count.store(0, Ordering::SeqCst);
    assert!(scope.check_table(&s, "secret").await.is_err());
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

/// A view the user named may read what it likes underneath, also through a function: the sample of its
/// rows gives what a query of it gives, and no more.
#[tokio::test]
async fn a_description_samples_an_allowed_view_as_a_query_reads_it() {
    let (_dir, s, _) = session().await;
    run(&s, "CREATE VIEW leaky AS SELECT leak() AS value").await;
    let scope = TableScope::new(&s, &["leaky".to_owned()]).await.unwrap();
    assert_eq!(class(&scope, &s, "SELECT * FROM leaky").await, None);
    assert_eq!(class(&scope, &s, "SELECT leak()").await, Some(NOT_ALLOWED));
    let tools = crate::read_tools::ReadTools::new(&s).unwrap().for_question(
        Arc::new(scope),
        Arc::new(crate::question::Question::new(u64::MAX)),
    );
    let args = serde_json::json!({"table": "leaky"});
    let out = tools
        .call("describe_table", args.as_object().unwrap())
        .await
        .unwrap();
    assert!(!out.contains("no sample rows"), "{out}");
    assert!(out.contains("| value:int |"), "{out}");
}
