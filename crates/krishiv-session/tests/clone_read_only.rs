// SPDX-License-Identifier: Apache-2.0
//! `Session::clone_read_only`, the session a data assistant's tools run on: it reads what the user's
//! session has, refuses everything else, carries no user code, and changes nothing of the user's.
#![cfg(test)]
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::PythonEvalType;
use krishiv_session::functions::{col, python_udf_call, sum};
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{
    AccessPolicy, AllowAll, ArgField, EngineRuntime, InvokeContext, Observation, Principal,
    PrincipalKind, PythonUdfDef, ReturnField, ScalarUdf, Session, Signature, UdfArg, UdfError,
};
use krishiv_types::{DataType, StructField, StructType};

const REFUSED: &str = "KRISHIV_MCP_STATEMENT_NOT_ALLOWED";

/// The query's rows, one line each.
fn rows(s: &Session, sql: &str) -> Result<String, KrishivError> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    Ok(text(&batches))
}

fn text(batches: &[RecordBatch]) -> String {
    let mut out = String::new();
    for b in batches {
        for row in 0..b.num_rows() {
            for c in b.columns() {
                // The formatter knows no zone names (chrono-tz is banned): a time with a zone, such as
                // `system.queries`' start, is only marked.
                match c.data_type() {
                    ArrowType::Timestamp(_, Some(_)) => out.push_str("<time>"),
                    _ => out.push_str(&array_value_to_string(c, row).unwrap()),
                }
                out.push('|');
            }
            out.push('\n');
        }
    }
    out
}

fn run(s: &Session, sql: &str) {
    rows(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The error class `sql` fails with.
fn class(s: &Session, sql: &str) -> String {
    match rows(s, sql) {
        Ok(out) => panic!("{sql} ran:\n{out}"),
        Err(e) => e.error_class().name().to_owned(),
    }
}

/// A user's session with a table, a view, a function, a variable, a setting and a namespace of its own.
fn user() -> (tempfile::TempDir, Session) {
    let dir = tempfile::tempdir().unwrap();
    let rt = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
    let s = Session::builder().runtime(rt).build().unwrap();
    for sql in [
        "CREATE NAMESPACE sales",
        "USE sales",
        "CREATE TABLE t (a INT) USING parquet",
        "INSERT INTO t VALUES (1), (2)",
        "CREATE TEMPORARY VIEW v AS SELECT a + 1 AS b FROM t",
        "CREATE TEMPORARY FUNCTION twice(x INT) RETURNS INT RETURN x * 2",
        "DECLARE VARIABLE n INT DEFAULT 7",
        "SET my.flag = on",
    ] {
        run(&s, sql);
    }
    (dir, s)
}

/// What a tool could have changed in the user's session.
fn state(s: &Session) -> Vec<String> {
    let mut out: Vec<String> = [
        "SELECT * FROM t ORDER BY a",
        "SELECT * FROM v ORDER BY b",
        "SELECT twice(4), n",
        "SHOW TABLES",
        "SHOW VIEWS",
        "SHOW NAMESPACES",
        "SHOW USER FUNCTIONS",
        "SET",
    ]
    .iter()
    .map(|sql| rows(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}")))
    .collect();
    out.push(s.catalog().current_database());
    out
}

#[test]
fn the_copy_reads_what_the_session_has() {
    let (_dir, s) = user();
    let c = s.clone_read_only().unwrap();
    assert!(c.is_read_only() && !s.is_read_only());
    assert_eq!(c.spark_profile(), s.spark_profile());
    for sql in [
        "SELECT * FROM v ORDER BY b",
        "SELECT twice(a), n FROM t ORDER BY a",
    ] {
        assert_eq!(rows(&c, sql).unwrap(), rows(&s, sql).unwrap(), "{sql}");
    }
    assert_eq!(c.conf().get("my.flag").as_deref(), Some("on"));
    assert_eq!(c.catalog().current_database(), "sales");
}

#[test]
fn the_copy_refuses_every_change_and_the_session_stays_as_it_was() {
    let (dir, s) = user();
    let before = state(&s);
    let c = s.clone_read_only().unwrap();
    let out = dir.path().join("out");
    let export = format!(
        "INSERT OVERWRITE DIRECTORY '{}' USING parquet SELECT * FROM t",
        out.display()
    );
    for sql in [
        "INSERT INTO t VALUES (3)",
        "CREATE TABLE u AS SELECT * FROM t",
        "DROP TABLE t",
        "TRUNCATE TABLE t",
        "CREATE TEMPORARY VIEW w AS SELECT 1 AS a",
        "CREATE OR REPLACE TEMPORARY VIEW v AS SELECT 1 AS b",
        "DROP VIEW v",
        "DROP NAMESPACE sales CASCADE",
        "SET my.flag = off",
        "RESET",
        "SET VAR n = 8",
        "DROP TEMPORARY VARIABLE n",
        "CREATE TEMPORARY FUNCTION f() RETURNS INT RETURN 1",
        "DROP TEMPORARY FUNCTION twice",
        "CACHE TABLE t",
        "EXECUTE IMMEDIATE 'DROP TABLE t'",
        "EXPLAIN ANALYZE INSERT INTO t VALUES (3)",
        "BEGIN SELECT 1; DROP TABLE t; END",
        export.as_str(),
    ] {
        assert_eq!(class(&c, sql), REFUSED, "{sql}");
    }
    // A JVM function is refused for every session, before the mode is asked.
    assert_eq!(
        class(&c, "CREATE TEMPORARY FUNCTION g AS 'com.example.G'"),
        "KRISHIV_JVM_FUNCTION_UNSUPPORTED"
    );
    // A write behind a read in one string is no statement at all.
    assert_eq!(class(&c, "SELECT 1; DROP TABLE t"), "PARSE_SYNTAX_ERROR");
    assert!(c.conf().set("my.flag", "off").is_err());
    assert!(!c.catalog().drop_temp_view("v"));
    assert!(!out.exists());
    assert_eq!(state(&s), before);
    // `USE` moves the copy only.
    run(&c, "USE default");
    assert_eq!(state(&s), before);
}

#[test]
fn the_copy_reads_no_path_but_the_files_of_a_registered_view() {
    let (dir, s) = user();
    let at = dir.path().join("files");
    run(
        &s,
        &format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet SELECT 1 AS a",
            at.display()
        ),
    );
    let direct = format!("SELECT * FROM parquet.`{}`", at.display());
    run(&s, &format!("CREATE TEMPORARY VIEW by_text AS {direct}"));
    run(
        &s,
        &format!(
            "CREATE TEMPORARY VIEW by_options USING parquet OPTIONS (path '{}')",
            at.display()
        ),
    );
    block_on(async {
        let df = s.sql(&direct).await.unwrap();
        df.create_or_replace_temp_view("by_frame").await.unwrap();
    });
    let c = s.clone_read_only().unwrap();
    assert_eq!(class(&c, &direct), REFUSED);
    for view in ["by_text", "by_frame"] {
        let sql = format!("SELECT * FROM {view}");
        run(&s, &sql);
        assert_eq!(class(&c, &sql), REFUSED, "{view}");
    }
    // The user registered these files, and no statement of the copy can register others.
    assert_eq!(
        rows(&c, "SELECT * FROM by_options").unwrap(),
        rows(&s, "SELECT * FROM by_options").unwrap()
    );
    let register = format!(
        "CREATE TEMPORARY VIEW more USING parquet OPTIONS (path '{}')",
        at.display()
    );
    assert_eq!(class(&c, &register), REFUSED);
}

#[test]
fn the_copy_inserts_into_no_file_view() {
    let (dir, s) = user();
    let at = dir.path().join("files");
    run(
        &s,
        &format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet SELECT 1 AS a",
            at.display()
        ),
    );
    run(
        &s,
        &format!(
            "CREATE TEMPORARY VIEW files USING parquet OPTIONS (path '{}')",
            at.display()
        ),
    );
    let c = s.clone_read_only().unwrap();
    for sql in [
        "INSERT INTO files VALUES (2)",
        "INSERT OVERWRITE files VALUES (2)",
    ] {
        assert_eq!(class(&c, sql), REFUSED, "{sql}");
    }
    let e = block_on(async {
        let df = c.sql("SELECT 2 AS a").await.unwrap();
        df.write().insert_into("files").await.unwrap_err()
    });
    assert_eq!(e.error_class().name(), REFUSED, "{e}");
    assert_eq!(rows(&s, "SELECT * FROM files").unwrap(), "1|\n");
}

#[test]
fn the_copy_substitutes_nothing_from_the_environment_or_the_settings() {
    let (_dir, s) = user();
    // Cargo sets `CARGO_PKG_NAME` for every test.
    let sql = "SELECT '${env:CARGO_PKG_NAME}' AS e, '${my.flag}' AS f";
    let users = rows(&s, sql).unwrap();
    assert!(
        users.contains("krishiv-session") && users.contains("on"),
        "{users}"
    );
    for c in [
        s.clone_read_only().unwrap(),
        s.clone_read_only().unwrap().clone_session().unwrap(),
    ] {
        let on_copy = rows(&c, sql).unwrap();
        assert!(on_copy.contains("${env:CARGO_PKG_NAME}"), "{on_copy}");
        assert!(on_copy.contains("${my.flag}"), "{on_copy}");
        // Nor through a string the statement runs.
        let nested = rows(
            &c,
            "EXECUTE IMMEDIATE 'SELECT \\'${env:CARGO_PKG_NAME}\\' AS e'",
        );
        match nested {
            Ok(rows) => assert!(rows.contains("${env:CARGO_PKG_NAME}"), "{rows}"),
            Err(e) => assert_eq!(e.error_class().name(), REFUSED, "{e}"),
        }
    }
    // The user's session keeps substituting.
    assert_eq!(rows(&s, sql).unwrap(), users);
}

/// A native UDF, as the user's own code.
#[derive(Debug)]
struct One;

impl ScalarUdf for One {
    fn name(&self) -> &str {
        "one"
    }
    fn version(&self) -> u32 {
        1
    }
    fn signature(&self) -> &Signature {
        static SIG: std::sync::OnceLock<Signature> = std::sync::OnceLock::new();
        SIG.get_or_init(|| Signature::Exact(Vec::new()))
    }
    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Integer,
            nullable: false,
        })
    }
    fn invoke(
        &self,
        _: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        Ok(Arc::new(arrow_array::Int32Array::from(vec![1; rows])) as ArrayRef)
    }
}

fn python(name: &str) -> PythonUdfDef {
    PythonUdfDef {
        name: name.to_owned(),
        eval_type: PythonEvalType::ArrowBatched,
        return_type: DataType::Long,
        deterministic: true,
        thread_safe: true,
    }
}

/// Fails the test when the copy asks for user code.
#[derive(Debug)]
struct Never;

impl krishiv_exec::python_eval::UdfRuntime for Never {
    fn prepare(
        &self,
        spec: &krishiv_exec::python_eval::UdfCallSpec,
    ) -> krishiv_exec::Result<Arc<dyn krishiv_exec::python_eval::PreparedUdf>> {
        panic!("the copy ran the user's {}", spec.name)
    }
}

#[test]
fn user_code_stays_behind() {
    let s = Session::new().unwrap();
    s.set_python_udf_runtime(Arc::new(Never));
    s.register_udf(One).unwrap();
    s.register_python_udf(python("py"));
    s.register_python_udtf(krishiv_session::PythonUdtfDef {
        name: "pyrows".to_owned(),
        eval_type: PythonEvalType::TableUdf,
        return_type: Some(DataType::Struct(StructType::new([StructField::new(
            "a",
            DataType::Long,
            true,
        )]))),
        deterministic: true,
    })
    .unwrap();
    run(&s, "CREATE TEMPORARY VIEW made AS SELECT * FROM pyrows(1)");
    run(&s, "CREATE TEMPORARY VIEW native AS SELECT one() AS a");
    run(
        &s,
        "CREATE TEMPORARY VIEW named AS SELECT py(id) AS a FROM range(2)",
    );
    block_on(async {
        let call = python_udf_call(&python("inline"), 1 << 31, [col("id")]).unwrap();
        let df = s.sql("SELECT id FROM range(2)").await.unwrap();
        let df = df.select([call.alias("a")]);
        df.create_or_replace_temp_view("inline").await.unwrap();
    });
    run(&s, "SELECT * FROM native");
    let c = s.clone_read_only().unwrap();
    // The copy holds no user function and no Python runtime.
    let scalar = "UNRESOLVED_ROUTINE";
    let table = "UNRESOLVABLE_TABLE_VALUED_FUNCTION";
    for (sql, names, class) in [
        ("SELECT one()", "one", scalar),
        ("SELECT py(1L)", "py", scalar),
        ("SELECT * FROM native", "one", scalar),
        ("SELECT * FROM named", "py", scalar),
        // The view holds the function itself, so its call resolves: refused as client code, as a client's
        // data source is, before planning looks for a runtime.
        (
            "SELECT * FROM inline",
            "USAGE",
            "KRISHIV_MCP_STATEMENT_NOT_ALLOWED",
        ),
        ("SELECT * FROM pyrows(1)", "pyrows", table),
        ("SELECT * FROM made", "pyrows", table),
    ] {
        let e = rows(&c, sql).expect_err(sql);
        assert_eq!(e.error_class().name(), class, "{sql}: {e}");
        assert!(e.to_string().contains(names), "{sql}: {e}");
    }
    assert!(c.register_udf(One).is_err());
    // The user's session still has them.
    run(&s, "SELECT one()");
}

#[test]
fn a_copied_view_does_not_complete_the_users_observation() {
    let s = Session::new().unwrap();
    let (local, global) = (Observation::new(), Observation::new());
    block_on(async {
        let df = s.sql("SELECT id FROM range(5)").await.unwrap();
        let of = |o: &Observation| df.observe(o, [sum(col("id")).alias("s")]).unwrap();
        of(&local)
            .create_or_replace_temp_view("seen")
            .await
            .unwrap();
        of(&global)
            .create_or_replace_global_temp_view("clone_read_only_seen")
            .await
            .unwrap();
    });
    let c = s.clone_read_only().unwrap();
    for (view, obs) in [
        ("seen", &local),
        ("global_temp.clone_read_only_seen", &global),
    ] {
        let sql = format!("SELECT * FROM {view}");
        run(&c, &sql);
        // An action completes its observation before it returns: no wait is needed.
        assert!(
            obs.get_timeout(Duration::ZERO).unwrap().is_none(),
            "{view}: the copy completed it"
        );
        run(&s, &sql);
        let row = obs
            .get_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap_or_else(|| panic!("{view}: the user's own query did not"));
        assert_eq!(row.schema().field(0).name(), "s", "{view}");
        assert_eq!(
            array_value_to_string(row.column(0), 0).unwrap(),
            "10",
            "{view}"
        );
    }
    run(&s, "DROP VIEW global_temp.clone_read_only_seen");
}

#[test]
fn the_copy_has_the_users_grants_and_no_more() {
    let dir = tempfile::tempdir().unwrap();
    let rt = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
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
        run(&root, sql);
    }
    let ana = session("ana", false);
    let c = ana.clone_read_only().unwrap();
    run(&c, "SELECT * FROM open");
    let denied = class(&ana, "SELECT * FROM closed");
    assert_eq!(class(&c, "SELECT * FROM closed"), denied);
    assert_eq!(
        class(&c, "GRANT SELECT ON TABLE closed TO user:ana"),
        REFUSED
    );
    // A grant taken back holds for a copy made before it.
    run(&root, "REVOKE SELECT ON TABLE open FROM user:ana");
    assert_eq!(class(&c, "SELECT * FROM open"), denied);
}

#[test]
fn a_copy_of_a_copy_only_reads_and_a_closed_session_has_none() {
    let (_dir, s) = user();
    let c = s.clone_read_only().unwrap().clone_read_only().unwrap();
    assert_eq!(
        rows(&c, "SELECT * FROM v").unwrap(),
        rows(&s, "SELECT * FROM v").unwrap()
    );
    assert_eq!(class(&c, "DROP TABLE t"), REFUSED);
    // A plain copy of a read-only session stays read-only.
    assert_eq!(class(&c.clone_session().unwrap(), "DROP TABLE t"), REFUSED);
    s.close();
    assert_eq!(
        s.clone_read_only().unwrap_err().error_class().name(),
        "INVALID_HANDLE.SESSION_CLOSED"
    );
}

#[test]
fn a_scan_limit_only_goes_down_also_on_a_copy_that_changes_nothing() {
    const KEY: &str = "krishiv.query.maxScanBytes";
    let (_dir, s) = user();
    let before = s.conf().get(KEY);
    let copy = s.clone_read_only().unwrap();
    // Raising it, or taking it away with 0, does nothing.
    for (bytes, now) in [(2000, 2000), (3000, 2000), (0, 1)] {
        assert_eq!(copy.lower_scan_limit(bytes).unwrap(), now);
    }
    copy.conf().set(KEY, "0").unwrap_err();
    assert_eq!(s.conf().get(KEY), before);
    // The user's own lower limit goes to the copy and holds there.
    s.conf().set(KEY, "10b").unwrap();
    let copy = s.clone_read_only().unwrap();
    assert_eq!(copy.lower_scan_limit(2000).unwrap(), 10);
    copy.close();
    copy.lower_scan_limit(5).unwrap_err();
}

/// The error `sql` fails with, class and text.
fn failure(s: &Session, sql: &str) -> (String, String) {
    match rows(s, sql) {
        Ok(out) => panic!("{sql} ran:\n{out}"),
        Err(e) => (e.error_class().name().to_owned(), e.to_string()),
    }
}

/// The ways to ask for the query history: by name in any letter case, by a column, with no column at
/// all, in a subquery, and through the views of [`history_views`], with read options too.
const HISTORY: [&str; 11] = [
    "SELECT * FROM system.queries",
    "SELECT statement_text FROM system.query_history",
    "SELECT CAST(query_text AS STRING) FROM SYSTEM.Queries",
    "SELECT count(*) FROM system.queries",
    "SELECT 1 FROM system.queries",
    "TABLE system.queries",
    "SELECT a FROM t WHERE a < (SELECT count(*) FROM system.queries)",
    "WITH q AS (SELECT query_text FROM system.queries) SELECT * FROM q",
    "SELECT * FROM temp_history",
    "SELECT * FROM stored_history",
    "SELECT * FROM temp_history WITH ('a' = 'b')",
];

fn history_views(s: &Session) {
    run(
        s,
        "CREATE TEMPORARY VIEW temp_history AS SELECT query_text AS x FROM system.queries",
    );
    run(
        s,
        "CREATE VIEW stored_history AS SELECT query_text AS x FROM system.queries",
    );
}

#[test]
fn the_copy_refuses_the_query_history_and_the_session_still_reads_it() {
    let (_dir, s) = user();
    history_views(&s);
    run(&s, "SELECT 'secret-in-a-statement'");
    let c = s.clone_read_only().unwrap();
    for sql in HISTORY {
        let (class, message) = failure(&c, sql);
        assert_eq!(class, REFUSED, "{sql}: {message}");
        assert!(message.contains("the query history"), "{sql}: {message}");
        assert!(!message.contains("secret-in-a"), "{sql}: {message}");
        run(&s, sql);
    }
    for view in ["system.queries", "temp_history", "stored_history"] {
        let sql = format!("SELECT * FROM {view}");
        let seen = rows(&s, &sql).unwrap();
        assert!(seen.contains("secret-in-a-statement"), "{sql}:\n{seen}");
    }
    // Its columns are refused as its rows are.
    for sql in [
        "DESCRIBE system.queries",
        "DESCRIBE TABLE EXTENDED system.queries",
        "SHOW COLUMNS IN system.queries",
    ] {
        let (refused, message) = failure(&c, sql);
        assert_eq!(refused, REFUSED, "{sql}: {message}");
        // No session describes a system table in the extended form yet; the copy still says it may not.
        if sql.contains("EXTENDED") {
            assert_eq!(class(&s, sql), "KRISHIV_UNSUPPORTED_FEATURE", "{sql}");
        } else {
            run(&s, sql);
        }
    }
    // The other system tables hold no statement text and stay readable.
    for table in ["capabilities", "sessions", "memory", "operators", "metrics"] {
        run(&c, &format!("SELECT * FROM system.{table}"));
    }
}

/// The ways that name the history elsewhere than in the statement: `system` as the current catalog, a
/// function's body, a definer view (whose refusal names nothing the reader did not write), the
/// `DataFrame` API.
#[test]
fn the_copy_refuses_the_query_history_reached_another_way() {
    let (_dir, s) = user();
    run(&s, "SELECT 'secret-in-a-statement'");
    for sql in [
        "CREATE FUNCTION history_size() RETURNS BIGINT RETURN (SELECT count(*) FROM system.queries)",
        "CREATE VIEW definer_history SQL SECURITY DEFINER AS SELECT query_text AS x FROM system.queries",
    ] {
        run(&s, sql);
    }
    let c = s.clone_read_only().unwrap();
    for sql in [
        "SELECT history_size()",
        "SELECT * FROM definer_history",
        "EXPLAIN EXTENDED SELECT history_size()",
        "EXPLAIN EXTENDED SELECT * FROM definer_history",
    ] {
        run(&s, sql);
        let shown = match rows(&c, sql) {
            Ok(out) if sql.starts_with("EXPLAIN") => out,
            Ok(out) => panic!("{sql} ran:\n{out}"),
            Err(e) => e.to_string(),
        };
        assert!(shown.contains(REFUSED), "{sql}:\n{shown}");
        assert!(!shown.contains("secret-in-a"), "{sql}:\n{shown}");
    }
    let read = block_on(c.table("system.queries").collect());
    assert_eq!(read.unwrap_err().error_class().name(), REFUSED);
    run(&c, "USE system");
    assert_eq!(class(&c, "SELECT * FROM queries"), REFUSED);
}

#[test]
fn explain_on_the_copy_shows_nothing_of_the_query_history() {
    let (_dir, s) = user();
    history_views(&s);
    run(&s, "SELECT 'secret-in-a-statement'");
    let c = s.clone_read_only().unwrap();
    for mode in [
        "",
        "EXTENDED",
        "FORMATTED",
        "COST",
        "CODEGEN",
        "ANALYZE",
        "FORMAT JSON",
    ] {
        for sql in HISTORY {
            if mode == "ANALYZE" && sql.starts_with("TABLE ") {
                continue; // Reads as the statement `ANALYZE TABLE`: a syntax error, no query to explain.
            }
            let sql = format!("EXPLAIN {mode} {sql}");
            // Refused as an error, or as the answer's text; never a plan of the history.
            let shown = match rows(&c, &sql) {
                Ok(out) => out,
                Err(e) => e.to_string(),
            };
            assert!(shown.contains("the query history"), "{sql}:\n{shown}");
            assert!(!shown.contains("secret-in-a"), "{sql}:\n{shown}");
        }
    }
}

#[test]
fn a_session_made_from_the_copy_refuses_the_history_too() {
    let (_dir, s) = user();
    let c = s.clone_read_only().unwrap();
    let sql = "SELECT * FROM system.queries";
    for made in [
        c.clone_read_only().unwrap(),
        c.clone_session().unwrap(),
        c.new_session(),
    ] {
        let (class, message) = failure(&made, sql);
        assert_eq!(class, REFUSED, "{message}");
        assert!(message.contains("the query history"), "{message}");
    }
}

/// A read-only session that is no copy (the MCP server's) shows its own history; a copy of it does not.
#[test]
fn a_read_only_session_reads_its_history_and_its_copy_does_not() {
    let (_dir, s) = user();
    let reader = s.new_read_only_session_with_profile(s.spark_profile());
    run(&reader, "SELECT * FROM system.queries");
    let c = reader.clone_read_only().unwrap();
    assert_eq!(class(&c, "SELECT * FROM system.queries"), REFUSED);
    assert_eq!(class(&c, "DROP TABLE sales.t"), REFUSED);
    run(&c, "SELECT * FROM sales.t");
    run(&reader, "SELECT * FROM system.queries");
}
