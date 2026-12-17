// SPDX-License-Identifier: Apache-2.0
//! A no-paths session (WR-1): beside read-only, a session that runs statements of class `READ`,
//! `WRITE` and `DDL` under the principal's normal grants, and reads and writes no path. Every
//! other class refuses, except a `USE` of its own current catalog and namespace.
#![cfg(test)]
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{AccessPolicy, AllowAll, EngineRuntime, Principal, PrincipalKind, Session};

const MODE: &str = "KRISHIV_SESSION_MODE_NOT_ALLOWED";

fn run(s: &Session, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

fn rows(s: &Session, sql: &str) -> usize {
    run(s, sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(arrow_array::RecordBatch::num_rows)
        .sum()
}

fn refused(s: &Session, sql: &str) -> String {
    let e = run(s, sql).err().unwrap_or_else(|| panic!("{sql}: ran"));
    assert_eq!(e.error_class().name(), MODE, "{sql}: {e}");
    let text = e.to_string();
    assert!(text.contains("no-paths"), "{sql}: names the mode: {text}");
    assert!(!text.contains("MCP server"), "{sql}: {text}");
    text
}

/// A writable base session on its own warehouse, and a no-paths session made from it.
fn sessions() -> (tempfile::TempDir, Session, Session) {
    let dir = tempfile::tempdir().unwrap();
    let rt = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
    let base = Session::builder().runtime(rt).build().unwrap();
    let s = base.new_no_paths_session_with_profile(base.spark_profile());
    (dir, base, s)
}

#[test]
fn reads_and_writes_run() {
    let (_dir, _base, s) = sessions();
    assert!(s.is_no_paths());
    assert!(!s.is_read_only());
    run(&s, "CREATE TABLE t (a INT) USING parquet").unwrap();
    run(&s, "INSERT INTO t VALUES (1), (2), (3)").unwrap();
    assert_eq!(rows(&s, "SELECT * FROM t"), 3);
    run(
        &s,
        "CREATE TABLE u USING parquet AS SELECT a FROM t WHERE a > 1",
    )
    .unwrap();
    assert_eq!(rows(&s, "SELECT * FROM u"), 2);
    run(&s, "TRUNCATE TABLE t").unwrap();
    run(&s, "INSERT INTO t VALUES (5)").unwrap();
    run(&s, "INSERT OVERWRITE u SELECT a FROM t").unwrap();
    assert_eq!(rows(&s, "SELECT * FROM u"), 1);
    run(&s, "DROP TABLE u").unwrap();
    run(&s, "DROP TABLE t").unwrap();
}

#[test]
fn a_path_is_refused_whatever_its_form() {
    let (dir, base, s) = sessions();
    let p = dir.path().join("data");
    let p = p.to_str().unwrap();
    // The control: the same path reads in a session that may.
    run(
        &base,
        &format!("INSERT OVERWRITE DIRECTORY '{p}' USING parquet SELECT 1 AS a"),
    )
    .unwrap();
    assert_eq!(rows(&base, &format!("SELECT * FROM parquet.`{p}`")), 1);
    run(&base, "CREATE TABLE t (a INT) USING parquet").unwrap();
    for sql in [
        format!("SELECT * FROM parquet.`{p}`"),
        format!("SELECT * FROM parquet.`{p}/*`"),
        format!("SELECT * FROM parquet.`file:{p}`"),
        format!("SELECT * FROM parquet.`file://{p}`"),
        format!("SELECT * FROM csv.`{p}`"),
        format!("WITH c AS (SELECT * FROM parquet.`{p}`) SELECT * FROM c"),
        format!("SELECT * FROM t WHERE a IN (SELECT a FROM parquet.`{p}`)"),
        format!("SELECT EXISTS (SELECT 1 FROM parquet.`{p}`)"),
        format!("EXECUTE IMMEDIATE 'SELECT * FROM parquet.`{p}`'"),
        format!("INSERT INTO t SELECT a FROM parquet.`{p}`"),
        format!("CREATE TABLE x USING parquet AS SELECT * FROM parquet.`{p}`"),
        format!("CREATE TABLE y (a INT) USING parquet LOCATION '{p}/y'"),
        format!("CREATE TABLE z USING parquet LOCATION '{p}/z' AS SELECT 1 AS a"),
        format!("INSERT OVERWRITE DIRECTORY '{p}/out' USING parquet SELECT 1 AS a"),
    ] {
        refused(&s, &sql);
    }
    assert!(!dir.path().join("data/out").exists());
    // ADD FILE is of class ADMIN.
    refused(&s, &format!("ADD FILE '{p}/f.txt'"));
}

#[test]
fn only_the_sessions_own_position_may_change() {
    let (_dir, base, s) = sessions();
    run(&base, "CREATE NAMESPACE sales").unwrap();
    run(&s, "USE sales").unwrap();
    assert_eq!(s.catalog().current_database(), "sales");
    assert_eq!(base.catalog().current_database(), "default");
    block_on(s.catalog().set_current_database("default")).unwrap();
    for sql in [
        "SET spark.sql.shuffle.partitions = 7",
        "RESET",
        "DECLARE VARIABLE x INT DEFAULT 1",
        "CREATE TEMPORARY VIEW v AS SELECT 1 AS a",
        "CREATE TEMPORARY FUNCTION f() RETURNS INT RETURN 1",
        "CACHE TABLE c AS SELECT 1 AS a",
        "ADD JAR '/tmp/a.jar'",
    ] {
        refused(&s, sql);
    }
    assert!(s.conf().set("my.app.flag", "on").is_err());
    assert_eq!(s.conf().get("my.app.flag"), None);
}

#[test]
fn a_derived_session_keeps_the_mode() {
    let (_dir, base, s) = sessions();
    assert!(s.clone_session().unwrap().is_no_paths());
    assert!(s.new_session().is_no_paths());
    let p = Principal::new("ana", PrincipalKind::User);
    assert!(s.new_session_as(p, Arc::new(AllowAll)).is_no_paths());
    // A read-only session stays read-only when a no-paths one is asked of it: the stricter wins.
    let ro = base.new_read_only_session_with_profile(base.spark_profile());
    let both = ro.new_no_paths_session_with_profile(ro.spark_profile());
    assert!(both.is_read_only());
    assert!(!both.is_no_paths());
}

#[test]
fn writes_follow_the_principals_grants() {
    let dir = tempfile::tempdir().unwrap();
    let rt = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
    let grants = Grants::new(Arc::new(MemoryGrantStore::new()));
    let session = |name: &str, admin: bool| {
        let policy = Arc::new(GrantsPolicy::new(
            Arc::clone(&grants),
            Arc::new(AllowAll),
            admin,
        ));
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
        "CREATE TABLE granted (a INT) USING parquet",
        "CREATE TABLE ungranted (a INT) USING parquet",
        "GRANT USAGE ON CATALOG spark_catalog TO user:ana",
        "GRANT USAGE ON SCHEMA default TO user:ana",
        "GRANT SELECT ON TABLE granted TO user:ana",
        "GRANT MODIFY ON TABLE granted TO user:ana",
    ] {
        run(&root, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let ana = session("ana", false);
    let ana = ana.new_no_paths_session_with_profile(ana.spark_profile());
    run(&ana, "INSERT INTO granted VALUES (1)").unwrap();
    assert_eq!(rows(&ana, "SELECT * FROM granted"), 1);
    for sql in [
        "INSERT INTO ungranted VALUES (1)",
        "SELECT * FROM ungranted",
        "DROP TABLE ungranted",
    ] {
        let e = run(&ana, sql).err().unwrap_or_else(|| panic!("{sql}: ran"));
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "{sql}: {e}"
        );
    }
    // Nothing is widened: no grant on `granted` allows a path.
    let p = dir.path().to_str().unwrap();
    refused(&ana, &format!("SELECT * FROM parquet.`{p}/x`"));
}

/// Review P1 (rev-o1 at 21a219ab9): a table's grants never let a no-paths session reach its
/// directory by path, whatever the privilege: not a read, not a directory write, not a `LOCATION`.
#[test]
fn a_granted_tables_directory_is_not_reachable_by_path() {
    let dir = tempfile::tempdir().unwrap();
    let rt = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
    let grants = Grants::new(Arc::new(MemoryGrantStore::new()));
    let session = |name: &str, admin: bool| {
        let policy = Arc::new(GrantsPolicy::new(
            Arc::clone(&grants),
            Arc::new(AllowAll),
            admin,
        ));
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
        "CREATE TABLE granted (a INT) USING parquet",
        "INSERT INTO granted VALUES (1), (2)",
        "GRANT USAGE ON CATALOG spark_catalog TO user:ana",
        "GRANT USAGE ON SCHEMA default TO user:ana",
        "GRANT SELECT ON TABLE granted TO user:ana",
        "GRANT MODIFY ON TABLE granted TO user:ana",
        "GRANT CREATE ON SCHEMA default TO user:ana",
    ] {
        run(&root, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let ana = session("ana", false);
    let ana = ana.new_no_paths_session_with_profile(ana.spark_profile());
    // The table itself still works for ana.
    assert_eq!(rows(&ana, "SELECT * FROM granted"), 2);
    let p = dir.path().to_str().unwrap();
    for sql in [
        format!("SELECT * FROM parquet.`{p}/granted`"),
        format!("SELECT * FROM parquet.`{p}/granted/*`"),
        // The statement's own write target does not open its directory to a path it names itself.
        format!("INSERT INTO granted SELECT * FROM parquet.`{p}/granted`"),
        format!("INSERT OVERWRITE granted SELECT * FROM parquet.`{p}/granted/*`"),
        format!(
            "INSERT INTO granted SELECT a FROM granted WHERE EXISTS (SELECT 1 FROM parquet.`{p}/granted`)"
        ),
        format!("INSERT OVERWRITE DIRECTORY '{p}/granted' USING parquet SELECT 99 AS a"),
        format!("CREATE TABLE inside (a INT) USING parquet LOCATION '{p}/granted/inside'"),
        format!("CREATE TABLE own (a INT) USING parquet LOCATION '{p}/own'"),
    ] {
        refused(&ana, &sql);
    }
    assert_eq!(rows(&root, "SELECT * FROM granted"), 2, "data untouched");
}
