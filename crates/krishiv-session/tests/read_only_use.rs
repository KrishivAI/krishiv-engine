// SPDX-License-Identifier: Apache-2.0
//! A read-only session (ON-E1) may change one thing, its own current catalog and namespace (`USE`,
//! `setCurrentCatalog`, `setCurrentDatabase`): every other statement of class `SESSION`, and a `USE`
//! inside another statement, stays refused, and `USE` tells nothing of an object the caller may not see.
#![cfg(test)]
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::PolicyVersion;
use krishiv_session::auth::{Role, RolePolicy};
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{AccessPolicy, AllowAll, EngineRuntime, Principal, PrincipalKind, Session};

const REFUSED: &str = "KRISHIV_MCP_STATEMENT_NOT_ALLOWED";

fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await }).map(|_| ())
}

/// The session's `(catalog, namespace)`.
fn position(s: &Session) -> (String, String) {
    let c = s.catalog();
    (c.current_catalog(), c.current_database())
}

fn at(catalog: &str, namespace: &str) -> (String, String) {
    (catalog.to_owned(), namespace.to_owned())
}

/// A writable session with the namespace `sales`, and a read-only one made from it.
fn sessions() -> (Session, Session) {
    let base = Session::new().unwrap();
    run(&base, "CREATE NAMESPACE sales").unwrap();
    let s = base.new_read_only_session_with_profile(base.spark_profile());
    (base, s)
}

#[test]
fn every_use_form_moves_this_session_only() {
    let (base, s) = sessions();
    let default = at("spark_catalog", "default");
    let sales = at("spark_catalog", "sales");
    for sql in [
        "USE sales",
        "USE DATABASE sales",
        "USE SCHEMA sales",
        "USE NAMESPACE sales",
        "USE spark_catalog.sales",
        "USE IDENTIFIER('sales')",
        "use `sales` -- a comment",
    ] {
        run(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(position(&s), sales, "{sql}");
        run(&s, "USE default").unwrap();
        assert_eq!(position(&s), default);
    }
    run(&s, "USE system").unwrap();
    assert_eq!(position(&s).0, "system");
    run(&s, "USE spark_catalog").unwrap();
    block_on(s.catalog().set_current_database("sales")).unwrap();
    assert_eq!(position(&s), sales);
    block_on(s.catalog().set_current_catalog("spark_catalog")).unwrap();
    assert_eq!(
        position(&s),
        sales,
        "the current catalog again changes nothing"
    );
    // Neither the session it was made from nor a new one moved, and the moved session still only reads.
    assert_eq!(position(&base), default);
    let other = base.new_read_only_session_with_profile(base.spark_profile());
    assert_eq!(position(&other), default);
    assert!(s.is_read_only());
    let e = run(&s, "CREATE TABLE t (a INT) USING parquet").unwrap_err();
    assert_eq!(e.error_class().name(), REFUSED, "{e}");
}

/// What else is of class `SESSION`, and a `USE` carried by another statement.
#[test]
fn every_other_session_statement_stays_refused() {
    let (_base, s) = sessions();
    let mut unparsed = Vec::new();
    for sql in [
        "SET",
        "SET -v",
        "SET spark.sql.shuffle.partitions",
        "SET spark.sql.shuffle.partitions = 7",
        "SET TIME ZONE 'UTC'",
        "SET CATALOG spark_catalog",
        "RESET",
        "RESET spark.sql.shuffle.partitions",
        "DECLARE VARIABLE x INT DEFAULT 1",
        "SET VARIABLE x = 2",
        "DROP TEMPORARY VARIABLE x",
        "CREATE TEMPORARY VIEW v AS SELECT 1 AS a",
        "CREATE GLOBAL TEMPORARY VIEW v AS SELECT 1 AS a",
        "CREATE TEMPORARY FUNCTION f() RETURNS INT RETURN 1",
        "CACHE TABLE c AS SELECT 1 AS a",
        "EXECUTE IMMEDIATE 'USE sales'",
        "EXPLAIN ANALYZE USE sales",
        "BEGIN USE sales; END",
        "BEGIN USE sales; SELECT 1; END",
        "BEGIN USE sales; CREATE TABLE t (a INT) USING parquet; END",
    ] {
        let e = run(&s, sql).err().unwrap_or_else(|| panic!("{sql}: ran"));
        if e.error_class().name() == REFUSED {
            assert!(e.to_string().contains("read-only session"), "{sql}: {e}");
            assert!(!e.to_string().contains("MCP server"), "{sql}: {e}");
        } else {
            unparsed.push(format!("{sql}: {}", e.error_class().name()));
        }
        assert_eq!(position(&s), at("spark_catalog", "default"), "{sql} moved");
    }
    // Not statements of this grammar, so refused before any session rule.
    assert_eq!(unparsed, ["SET CATALOG spark_catalog: INVALID_SET_SYNTAX"]);
}

/// The value a `SET key` or a one-row query answers in its column `i`.
fn value(s: &Session, sql: &str, i: usize) -> String {
    let b = block_on(async { s.sql(sql).await.unwrap().collect().await }).unwrap();
    arrow_cast::display::array_value_to_string(b[0].column(i), 0).unwrap()
}

/// A session the statement API keeps also runs its own temporary views over a query and one setting.
#[test]
fn a_kept_session_has_its_own_views_and_one_setting() {
    let (base, s) = sessions();
    let s = s.kept_for_statements();
    for sql in [
        "CREATE TEMPORARY VIEW v AS SELECT 1 AS a",
        "CREATE OR REPLACE TEMPORARY VIEW v AS SELECT 2 AS a",
        "CREATE TEMP VIEW w AS SELECT a + 1 AS b FROM v",
        "SET spark.sql.shuffle.partitions = 7",
    ] {
        run(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(value(&s, "SELECT b FROM w", 0), "3");
    let key = "spark.sql.shuffle.partitions";
    assert_eq!(s.conf().get(key).as_deref(), Some("7"));
    assert_ne!(base.conf().get(key).as_deref(), Some("7"));
    run(&s, "RESET spark.sql.shuffle.partitions").unwrap();
    assert_eq!(s.conf().get(key), base.conf().get(key));
    run(&s, "DROP VIEW session.w").unwrap();
    run(&s, "SELECT * FROM w").unwrap_err();
    run(&s, "DROP VIEW IF EXISTS v").unwrap();
    run(&s, "SELECT * FROM v").unwrap_err();
    // No other session sees the views or may make its own.
    run(&s, "CREATE TEMPORARY VIEW v AS SELECT 1 AS a").unwrap();
    run(&base, "SELECT * FROM v").unwrap_err();
    assert!(s.is_read_only());
    for other in [s.clone_session().unwrap(), s.new_session()] {
        let e = run(&other, "CREATE TEMPORARY VIEW x AS SELECT 1 AS a").unwrap_err();
        assert_eq!(e.error_class().name(), REFUSED, "{e}");
    }
}

/// Everything beside that stays refused in a kept session, and changes nothing.
#[test]
fn a_kept_read_only_session_runs_nothing_else() {
    let (base, s) = sessions();
    run(&base, "CREATE VIEW stored AS SELECT 1 AS a").unwrap();
    run(&base, "CREATE DATABASE session").unwrap();
    run(&base, "CREATE VIEW session.stored AS SELECT 1 AS a").unwrap();
    let s = s.kept_for_statements();
    run(&s, "CREATE TEMPORARY VIEW mine AS SELECT 1 AS a").unwrap();
    for sql in [
        "SET",
        "SET -v",
        "SET TIME ZONE 'UTC'",
        "SET spark.sql.session.timeZone = UTC",
        "SET spark.sql.ansi.enabled = false",
        "SET my.unknown.key = 1",
        "SET hivevar:spark.sql.shuffle.partitions = 7",
        "SET spark.sql.shuffle.Partitions = 7",
        "SET krishiv.sql.shuffle.partitionsHint = 7",
        "SET PATH = spark_catalog.sales",
        "RESET",
        "RESET spark.sql.ansi.enabled",
        "DECLARE VARIABLE x INT DEFAULT 1",
        "CREATE GLOBAL TEMPORARY VIEW v AS SELECT 1 AS a",
        "CREATE TEMPORARY VIEW v USING parquet OPTIONS (path '/tmp/x')",
        "CREATE VIEW v AS SELECT 1 AS a",
        "ALTER VIEW mine AS SELECT 2 AS a",
        "DROP VIEW stored",
        "DROP VIEW session.stored",
        "DROP TABLE mine",
        "DROP TABLE session.mine",
        "ALTER VIEW mine RENAME TO yours",
        "DROP VIEW default.stored",
        "DROP VIEW IF EXISTS global_temp.v",
        "CREATE TEMPORARY FUNCTION f() RETURNS INT RETURN 1",
        "CACHE TABLE c AS SELECT 1 AS a",
        "EXECUTE IMMEDIATE 'CREATE TEMPORARY VIEW v AS SELECT 1 AS a'",
        "BEGIN CREATE TEMPORARY VIEW v AS SELECT 1 AS a; END",
        "BEGIN SET spark.sql.shuffle.partitions = 7; END",
    ] {
        let e = run(&s, sql).err().unwrap_or_else(|| panic!("{sql}: ran"));
        assert_eq!(e.error_class().name(), REFUSED, "{sql}: {e}");
    }
    run(&base, "SELECT * FROM stored").unwrap();
    run(&base, "SELECT * FROM session.stored").unwrap();
    assert_eq!(value(&s, "SELECT a FROM mine", 0), "1");
    run(&s, "SELECT * FROM v").unwrap_err();
    let frame = block_on(s.sql("SELECT 1 AS a")).unwrap();
    let e = block_on(frame.create_or_replace_temp_view("v")).unwrap_err();
    assert_eq!(e.error_class().name(), REFUSED, "{e}");
    let e = s.conf().set("spark.sql.ansi.enabled", "false").unwrap_err();
    assert_eq!(e.error_class().name(), REFUSED, "{e}");
}

/// Only the marked handle has the kept-session rules: another handle of the same session has not.
#[test]
fn another_handle_of_a_kept_session_stays_refused() {
    let (_base, s) = sessions();
    let kept = s.kept_for_statements();
    run(&kept, "CREATE TEMPORARY VIEW v AS SELECT 1 AS a").unwrap();
    for sql in [
        "CREATE TEMPORARY VIEW w AS SELECT 1 AS a",
        "DROP VIEW v",
        "DROP VIEW session.v",
        "DROP TABLE v",
        "SET spark.sql.shuffle.partitions = 7",
        "RESET spark.sql.shuffle.partitions",
    ] {
        let e = run(&s, sql).err().unwrap_or_else(|| panic!("{sql}: ran"));
        assert_eq!(e.error_class().name(), REFUSED, "{sql}: {e}");
    }
    let key = "spark.sql.shuffle.partitions";
    assert_eq!(
        s.conf().set(key, "7").unwrap_err().error_class().name(),
        REFUSED
    );
    run(&kept, "SET spark.sql.shuffle.partitions = 7").unwrap();
    // It is one session: what the marked handle made is there for the other.
    assert_eq!(value(&s, "SELECT a FROM v", 0), "1");
}

/// A comment does not change what a local view over a query is; a global view or one over files
/// stays refused with it.
#[test]
fn a_kept_sessions_view_may_have_a_comment() {
    let (_base, s) = sessions();
    let s = s.kept_for_statements();
    run(&s, "CREATE TEMPORARY VIEW v COMMENT 'c' AS SELECT 1 AS a").unwrap();
    run(
        &s,
        "CREATE OR REPLACE TEMPORARY VIEW v COMMENT 'd' AS SELECT 2 AS a",
    )
    .unwrap();
    assert_eq!(value(&s, "SELECT a FROM v", 0), "2");
    for sql in [
        "CREATE GLOBAL TEMPORARY VIEW g COMMENT 'c' AS SELECT 1 AS a",
        "CREATE TEMPORARY VIEW f (a INT) USING parquet OPTIONS (path '/tmp/x')",
        "CREATE VIEW p COMMENT 'c' AS SELECT 1 AS a",
    ] {
        let e = run(&s, sql).err().unwrap_or_else(|| panic!("{sql}: ran"));
        assert_eq!(e.error_class().name(), REFUSED, "{sql}: {e}");
    }
}

/// The number of views is bounded; a replace needs no place and a drop frees one.
#[test]
fn a_kept_session_holds_a_bounded_number_of_views() {
    let (_base, s) = sessions();
    let s = s.kept_for_statements();
    for i in 0..100 {
        run(
            &s,
            &format!("CREATE TEMPORARY VIEW v{i} AS SELECT {i} AS a"),
        )
        .unwrap();
    }
    for sql in [
        "CREATE TEMPORARY VIEW more AS SELECT 1 AS a",
        "CREATE OR REPLACE TEMPORARY VIEW more AS SELECT 1 AS a",
        "CREATE TEMPORARY VIEW more COMMENT 'c' AS SELECT 1 AS a",
    ] {
        let e = run(&s, sql).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_SESSION_MODE_NOT_ALLOWED",
            "{e}"
        );
        assert!(e.to_string().contains("more than 100"), "{e}");
    }
    run(&s, "CREATE OR REPLACE TEMPORARY VIEW v0 AS SELECT 5 AS a").unwrap();
    assert_eq!(value(&s, "SELECT a FROM v0", 0), "5");
    run(&s, "DROP VIEW v1").unwrap();
    run(&s, "CREATE TEMPORARY VIEW more AS SELECT 1 AS a").unwrap();
}

/// A namespace the caller may not list answers as one that does not exist, and the session stays.
#[test]
fn use_of_a_hidden_namespace_answers_as_for_a_missing_one() {
    let dir = tempfile::tempdir().unwrap();
    let rt = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
    let grants = Grants::new(Arc::new(MemoryGrantStore::new()));
    let session = |name: &str, admin: bool, system: Arc<dyn AccessPolicy>| {
        let policy = Arc::new(GrantsPolicy::new(Arc::clone(&grants), system, admin));
        Session::builder()
            .runtime(Arc::clone(&rt))
            .principal(Principal::new(name, PrincipalKind::User))
            .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
            .grants(policy)
            .build()
            .unwrap()
    };
    let root = session("root", true, Arc::new(AllowAll));
    for sql in [
        "CREATE NAMESPACE hidden",
        "CREATE NAMESPACE shown",
        "GRANT USAGE ON CATALOG spark_catalog TO user:ana",
        "GRANT USAGE ON SCHEMA shown TO user:ana",
    ] {
        run(&root, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let viewer = RolePolicy::new(Some(Role::Viewer), Role::Admin, PolicyVersion(1));
    let ana = session("ana", false, Arc::new(viewer));
    let ana = ana.new_read_only_session_with_profile(ana.spark_profile());
    let start = position(&ana);
    let answer = |how: &str, name: &str| {
        let e = match how {
            "setCurrentDatabase" => block_on(ana.catalog().set_current_database(name)),
            "setCurrentCatalog" => block_on(ana.catalog().set_current_catalog(name)),
            sql => run(&ana, &sql.replace("{}", name)),
        };
        let e = e.err().unwrap_or_else(|| panic!("{how} {name}: ran"));
        assert_eq!(position(&ana), start, "{how} {name} moved");
        format!("{}: {e}", e.error_class().name()).replace(name, "<n>")
    };
    for how in [
        "USE {}",
        "USE SCHEMA {}",
        "USE spark_catalog.{}",
        "setCurrentDatabase",
        "setCurrentCatalog",
    ] {
        let hidden = answer(how, "hidden");
        assert_eq!(hidden, answer(how, "absent"), "{how}");
        assert!(!hidden.contains(REFUSED), "{how}: {hidden}");
    }
    run(&ana, "USE shown").unwrap();
    assert_eq!(position(&ana), at("spark_catalog", "shown"));
}
