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
