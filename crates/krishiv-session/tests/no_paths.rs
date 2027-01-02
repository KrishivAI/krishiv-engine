// SPDX-License-Identifier: Apache-2.0
//! A no-paths session (WR-1): beside read-only, a session that runs statements of class `READ`,
//! `WRITE` and `DDL` under the principal's normal grants, and reads and writes no path. Every
//! other class refuses, except a `USE` of its own current catalog and namespace.
#![cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{
    AccessDecision, AccessPolicy, AllowAll, EngineRuntime, Principal, PrincipalKind, Privilege,
    Securable, Session,
};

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

/// The first column of `sql` as text, in the order given.
fn column(s: &Session, sql: &str) -> Vec<String> {
    run(s, sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .flat_map(|b| {
            let a = b.column(0);
            (0..a.len())
                .map(|i| arrow_cast::display::array_value_to_string(a, i).unwrap())
                .collect::<Vec<_>>()
        })
        .collect()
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
    for e in [
        s.conf().set("my.app.flag", "on").unwrap_err(),
        s.conf().unset("spark.sql.shuffle.partitions").unwrap_err(),
    ] {
        assert_eq!(e.error_class().name(), MODE, "{e}");
        assert!(e.to_string().contains("no-paths"), "names the mode: {e}");
    }
    assert_eq!(s.conf().get("my.app.flag"), None);
}

/// A session the statement API keeps: its own views over a query and one setting, and no path.
#[test]
fn a_kept_session_has_its_own_views_but_no_path() {
    let (dir, base, s) = sessions();
    let p = dir.path().join("data");
    let p = p.to_str().unwrap();
    run(
        &base,
        &format!("INSERT OVERWRITE DIRECTORY '{p}' USING parquet SELECT 1 AS a"),
    )
    .unwrap();
    run(&base, "CREATE TABLE t USING parquet AS SELECT 1 AS a").unwrap();
    let s = s.kept_for_statements();
    run(&s, "CREATE TEMPORARY VIEW v AS SELECT a FROM t WHERE a < 9").unwrap();
    assert_eq!(column(&s, "SELECT a FROM v"), ["1"]);
    // The view keeps its query, not its rows.
    run(&s, "INSERT INTO t VALUES (2)").unwrap();
    assert_eq!(rows(&s, "SELECT a FROM v"), 2);
    run(&s, "SET spark.sql.shuffle.partitions = 7").unwrap();
    run(&s, "RESET spark.sql.shuffle.partitions").unwrap();
    for sql in [
        format!("CREATE TEMPORARY VIEW f AS SELECT * FROM parquet.`{p}`"),
        format!("CREATE OR REPLACE TEMPORARY VIEW v AS SELECT * FROM parquet.`{p}`"),
        format!("CREATE TEMPORARY VIEW f USING parquet OPTIONS (path '{p}')"),
        "SET TIME ZONE 'UTC'".to_owned(),
        "SET spark.sql.ansi.enabled = false".to_owned(),
        "SET my.unknown.key = 1".to_owned(),
        "RESET".to_owned(),
        "DECLARE VARIABLE x INT DEFAULT 1".to_owned(),
        "CREATE TEMPORARY FUNCTION f() RETURNS INT RETURN 1".to_owned(),
        "CACHE TABLE c AS SELECT 1 AS a".to_owned(),
    ] {
        refused(&s, &sql);
    }
    assert_eq!(rows(&s, "SELECT a FROM v"), 2);
    run(&s, "DROP VIEW v").unwrap();
    run(&s, "SELECT a FROM v").unwrap_err();
    assert_eq!(rows(&s, "SELECT a FROM t"), 2);
}

/// What a kept statement runs inside itself has the rules of the mode: the table is made, the view
/// after it is not.
#[test]
fn a_kept_sessions_script_makes_no_view() {
    let (_dir, _base, s) = sessions();
    let s = s.kept_for_statements();
    refused(
        &s,
        "BEGIN CREATE TABLE made (a INT) USING parquet; \
         CREATE TEMPORARY VIEW v AS SELECT 1 AS a; END",
    );
    assert_eq!(rows(&s, "SELECT * FROM made"), 0);
    for sql in [
        "EXECUTE IMMEDIATE 'CREATE TEMPORARY VIEW v AS SELECT 1 AS a'",
        "EXECUTE IMMEDIATE 'SET spark.sql.shuffle.partitions = 7'",
        "BEGIN INSERT INTO made VALUES (1); \
         EXECUTE IMMEDIATE 'CREATE TEMPORARY VIEW v AS SELECT 1 AS a'; END",
    ] {
        refused(&s, sql);
    }
    assert_eq!(rows(&s, "SELECT * FROM made"), 1);
    run(&s, "SELECT * FROM v").unwrap_err();
    // The handle itself is as it was.
    run(&s, "CREATE TEMPORARY VIEW v AS SELECT 1 AS a").unwrap();
}

/// A view of a kept session is changed by that session's own statements only, whatever the spelling:
/// another handle of it, a script and `EXECUTE IMMEDIATE` have the rules of the mode.
#[test]
fn a_kept_view_is_dropped_by_its_own_session_only() {
    let (_dir, base, s) = sessions();
    run(&base, "CREATE DATABASE session").unwrap();
    run(&base, "CREATE VIEW session.stored AS SELECT 5 AS a").unwrap();
    let kept = s.kept_for_statements();
    run(&kept, "CREATE TEMPORARY VIEW v AS SELECT 1 AS a").unwrap();
    for sql in [
        "DROP VIEW v",
        "DROP VIEW session.v",
        "DROP VIEW IF EXISTS Session.V",
        "DROP VIEW system.session.v",
        "DROP TABLE v",
        "DROP TABLE session.v",
        "DROP TABLE IF EXISTS system.session.v",
        "ALTER VIEW v RENAME TO w",
        "ALTER TABLE v RENAME TO w",
    ] {
        refused(&s, sql);
        for inside in [
            format!("BEGIN {sql}; END"),
            format!("EXECUTE IMMEDIATE '{sql}'"),
        ] {
            // A script's names are placed first, and `system` is the engine's own there.
            if inside.starts_with("BEGIN") && sql.contains("system.session") {
                for handle in [&s, &kept] {
                    let e = run(handle, &inside).unwrap_err();
                    assert_eq!(e.error_class().name(), "KRISHIV_RESERVED_NAME", "{inside}");
                }
                continue;
            }
            refused(&s, &inside);
            refused(&kept, &inside);
        }
        // Of these a kept session runs `DROP VIEW` only.
        if !sql.starts_with("DROP VIEW") {
            refused(&kept, sql);
        }
        assert_eq!(column(&kept, "SELECT a FROM v"), ["1"], "{sql}");
    }
    for name in ["session.v", "system.session.v", "Session.V"] {
        run(&kept, &format!("DROP VIEW {name}")).unwrap_or_else(|e| panic!("{name}: {e}"));
        run(&kept, "SELECT a FROM v").unwrap_err();
        run(&kept, "CREATE TEMPORARY VIEW v AS SELECT 1 AS a").unwrap();
    }
    // A name that is no view of the session is the stored view of a database `session`.
    assert_eq!(column(&kept, "SELECT a FROM session.stored"), ["5"]);
    run(&kept, "DROP VIEW session.stored").unwrap();
    run(&base, "SELECT a FROM session.stored").unwrap_err();
}

/// Allows all but what `deny` says; at the first question about the privilege `at` it runs `change`, another
/// statement between the check and the run.
pub(crate) struct ChangeOnCheck {
    changed: AtomicBool,
    pub(crate) session: OnceLock<Session>,
    at: Privilege,
    change: &'static str,
    deny: fn(&Securable) -> bool,
}

impl ChangeOnCheck {
    pub(crate) fn new(
        at: Privilege,
        change: &'static str,
        deny: fn(&Securable) -> bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            changed: AtomicBool::new(false),
            session: OnceLock::new(),
            at,
            change,
            deny,
        })
    }

    pub(crate) fn changed(&self) -> bool {
        self.changed.load(Ordering::SeqCst)
    }
}

impl AccessPolicy for ChangeOnCheck {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(0)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        if privilege == self.at
            && let Some(session) = self.session.get()
            && !self.changed.swap(true, Ordering::SeqCst)
        {
            let (session, change) = (session.clone(), self.change);
            // Its own thread: this one already runs an executor.
            std::thread::spawn(move || run(&session, change).map(drop))
                .join()
                .unwrap()
                .unwrap();
        }
        let decision = if (self.deny)(securable) {
            AccessDecision::Deny {
                reason: "the test says so".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// A view made after the check, as the statement is about to run, is still not changed by a handle
/// whose mode refuses it.
#[test]
fn a_view_made_after_the_check_is_not_changed() {
    for sql in [
        "DROP VIEW v",
        "DROP VIEW session.v",
        "DROP VIEW IF EXISTS session.v",
        "DROP TABLE v",
        "DROP TABLE session.v",
        "ALTER VIEW v RENAME TO w",
        "ALTER TABLE v RENAME TO w",
    ] {
        let policy = ChangeOnCheck::new(
            Privilege::Drop,
            "CREATE TEMPORARY VIEW v AS SELECT 1 AS a",
            |_| false,
        );
        let (_dir, base, _) = sessions();
        let s = Session::builder()
            .runtime(Arc::clone(base.runtime()))
            .access_policy(Arc::<ChangeOnCheck>::clone(&policy))
            .build()
            .unwrap();
        let s = s.new_no_paths_session_with_profile(s.spark_profile());
        let kept = s.kept_for_statements();
        policy.session.set(kept.clone()).unwrap();
        // Refused, or done as if the view were not there.
        let _ = run(&s, sql);
        assert!(policy.changed(), "{sql}");
        assert_eq!(column(&kept, "SELECT a FROM v"), ["1"], "{sql}");
    }
}

/// The list of a statement's objects has what its run asks about: no stored object for a kept
/// session's drop of its own view.
#[test]
fn a_kept_drop_lists_no_stored_object() {
    let (_dir, _base, s) = sessions();
    let kept = s.kept_for_statements();
    let listed = |sql: &str| block_on(kept.statement_info(sql)).unwrap().securables.len();
    assert_eq!(listed("DROP VIEW session.v"), 1);
    run(&kept, "CREATE TEMPORARY VIEW v AS SELECT 1 AS a").unwrap();
    assert_eq!(listed("DROP VIEW session.v"), 0);
    assert_eq!(listed("DROP VIEW v"), 0);
    assert_eq!(listed("DROP VIEW session.other"), 1);
}

/// Every session of a principal shares the global temporary views, so a no-paths session changes
/// none, kept or not.
#[test]
fn a_global_temporary_view_is_never_changed() {
    let (_dir, base, s) = sessions();
    run(&base, "CREATE GLOBAL TEMPORARY VIEW g AS SELECT 1 AS a").unwrap();
    for s in [s.clone(), s.kept_for_statements()] {
        for sql in [
            "CREATE GLOBAL TEMPORARY VIEW h AS SELECT 1 AS a",
            "CREATE OR REPLACE GLOBAL TEMPORARY VIEW g AS SELECT 2 AS a",
            "CREATE GLOBAL TEMPORARY VIEW h USING parquet OPTIONS (path '/tmp/x')",
            "ALTER VIEW global_temp.g AS SELECT 2 AS a",
            "DROP VIEW global_temp.g",
            "DROP VIEW GLOBAL_TEMP.g",
        ] {
            refused(&s, sql);
        }
    }
    assert_eq!(column(&base, "SELECT a FROM global_temp.g"), ["1"]);
    run(&base, "SELECT * FROM global_temp.h").unwrap_err();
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

/// Fable review of d98503a4c, finding 1: a path the user writes is refused when it lies in the
/// statement's own target, whatever the principal's policy allows.
#[test]
fn a_path_inside_the_statements_own_target_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().to_str().unwrap();
    let rt = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", p)
        .build()
        .unwrap();
    let full = Session::builder().runtime(rt).build().unwrap();
    run(&full, "CREATE TABLE t (a INT) USING parquet").unwrap();
    run(&full, "INSERT INTO t VALUES (1), (2)").unwrap();
    let s = full.new_no_paths_session_with_profile(full.spark_profile());
    for sql in [
        format!("INSERT INTO t SELECT a FROM parquet.`{p}/t`"),
        format!("INSERT INTO t SELECT a FROM parquet.`{p}/t/*`"),
        format!("INSERT OVERWRITE t SELECT a FROM parquet.`{p}/t`"),
        format!("EXECUTE IMMEDIATE 'INSERT INTO t SELECT a FROM parquet.`{p}/t`'"),
        format!("CREATE TABLE own (a INT) USING parquet LOCATION '{p}/own'"),
        format!("CREATE TABLE own2 USING parquet LOCATION '{p}/own2/sub' AS SELECT 1 AS a"),
        format!("INSERT OVERWRITE DIRECTORY '{p}/t' USING parquet SELECT 9 AS a"),
    ] {
        refused(&s, &sql);
    }
    assert_eq!(rows(&full, "SELECT * FROM t"), 2, "data untouched");
    assert!(!dir.path().join("own").exists() && !dir.path().join("own2").exists());
}

/// Fable review of d98503a4c, finding 2: DataFrame and ingest writes to managed tables name no
/// path, so they run.
#[test]
fn data_frame_and_ingest_writes_to_managed_tables_run() {
    let (_dir, _base, s) = sessions();
    run(&s, "CREATE TABLE t (a INT) USING parquet").unwrap();
    futures::executor::block_on(async {
        let five = || async { s.sql("SELECT 5 AS a").await.unwrap() };
        five().await.write().insert_into("t").await.unwrap();
        let df = five().await;
        df.write()
            .format("parquet")
            .save_as_table("sat")
            .await
            .unwrap();
        let df = five().await;
        df.write()
            .mode("append")
            .format("parquet")
            .save_as_table("sat")
            .await
            .unwrap();
        let df = five().await;
        df.write_to_table("v2")
            .using("parquet")
            .create()
            .await
            .unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "a",
            arrow_schema::DataType::Int32,
            true,
        )]));
        let target = krishiv_session::IngestTarget {
            catalog: None,
            schema: None,
            table: "ing".to_owned(),
            temporary: false,
            if_missing: krishiv_session::IfTableMissing::Create,
            if_exists: krishiv_session::IfTableExists::Fail,
        };
        let batch = arrow_array::RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(arrow_array::Int32Array::from(vec![1]))],
        )
        .unwrap();
        s.ingest(target, schema, futures::stream::iter(vec![Ok(batch)]))
            .await
            .unwrap();
    });
    assert_eq!(
        column(&s, "SELECT a FROM t"),
        ["5"],
        "insert_into wrote its row"
    );
    assert_eq!(rows(&s, "SELECT * FROM sat"), 2);
    assert_eq!(rows(&s, "SELECT * FROM v2"), 1);
    assert_eq!(rows(&s, "SELECT * FROM ing"), 1);
}

/// Fable review of d98503a4c, finding 3: `DROP NAMESPACE ... CASCADE` drops managed tables; a
/// write to an external table is a write by path and stays refused.
#[test]
fn cascade_drops_managed_tables_and_an_external_write_is_refused() {
    let (dir, base, s) = sessions();
    let out = dir.path().join("outside");
    run(
        &base,
        &format!(
            "CREATE TABLE ext (a INT) USING parquet LOCATION '{}'",
            out.display()
        ),
    )
    .unwrap();
    refused(&s, "INSERT INTO ext VALUES (6)");
    for sql in [
        "CREATE NAMESPACE nc",
        "CREATE TABLE nc.t1 (a INT) USING parquet",
        "INSERT INTO nc.t1 VALUES (1)",
        "CREATE TABLE nc.t2 (a INT) USING parquet",
        "DROP NAMESPACE nc CASCADE",
    ] {
        run(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(rows(&s, "SHOW NAMESPACES LIKE 'nc'"), 0);
}

/// Fable review of 1fc4e03b0, finding 2: partition statements on a managed table name no path the
/// caller wrote, so they run; a partition registered at a written `LOCATION` stays refused, also
/// when it points inside the table.
#[test]
fn partition_statements_on_a_managed_table_run() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().to_str().unwrap();
    let rt = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", p)
        .build()
        .unwrap();
    let full = Session::builder().runtime(rt).build().unwrap();
    let s = full.new_no_paths_session_with_profile(full.spark_profile());
    run(
        &s,
        "CREATE TABLE pt (a INT, p INT) USING parquet PARTITIONED BY (p)",
    )
    .unwrap();
    let partitions = |s: &Session| {
        let mut names = column(s, "SHOW PARTITIONS pt");
        names.sort();
        names
    };
    run(&s, "ALTER TABLE pt ADD PARTITION (p = 1)").unwrap();
    assert_eq!(partitions(&s), ["p=1"]);
    run(&s, "INSERT INTO pt PARTITION (p = 1) VALUES (10)").unwrap();
    assert_eq!(column(&s, "SELECT a FROM pt"), ["10"]);
    run(&s, "ALTER TABLE pt ADD PARTITION (p = 2)").unwrap();
    assert_eq!(partitions(&s), ["p=1", "p=2"]);
    run(
        &s,
        "ALTER TABLE pt PARTITION (p = 2) RENAME TO PARTITION (p = 3)",
    )
    .unwrap();
    assert_eq!(partitions(&s), ["p=1", "p=3"]);
    run(&s, "TRUNCATE TABLE pt PARTITION (p = 1)").unwrap();
    assert!(column(&s, "SELECT a FROM pt").is_empty(), "truncated");
    assert_eq!(partitions(&s), ["p=1", "p=3"], "the partition itself stays");
    run(&s, "ALTER TABLE pt DROP PARTITION (p = 3)").unwrap();
    assert_eq!(partitions(&s), ["p=1"]);
    // A partition directory the catalog does not know yet, which REPAIR registers.
    std::fs::create_dir_all(dir.path().join("pt").join("p=7")).unwrap();
    run(&s, "MSCK REPAIR TABLE pt").unwrap();
    assert_eq!(partitions(&s), ["p=1", "p=7"]);
    refused(
        &s,
        &format!("ALTER TABLE pt ADD PARTITION (p = 9) LOCATION '{p}/pt/p=9'"),
    );
    refused(
        &s,
        &format!("ALTER TABLE pt ADD PARTITION (p = 8) LOCATION '{p}/elsewhere'"),
    );
}

/// Fable review of 1fc4e03b0, finding 1: `CREATE TABLE … USING delta` with columns names no path.
#[cfg(feature = "delta")]
#[test]
fn creating_an_empty_managed_delta_table_runs() {
    let (dir, _base, s) = sessions();
    run(&s, "CREATE TABLE d (a INT) USING delta").unwrap();
    run(&s, "CREATE OR REPLACE TABLE d (a INT, b INT) USING delta").unwrap();
    assert_eq!(
        column(&s, "DESCRIBE TABLE d"),
        ["a", "b"],
        "the replacement's schema"
    );
    assert_eq!(rows(&s, "SELECT * FROM d"), 0);
    let at = dir.path().join("dloc");
    refused(
        &s,
        &format!(
            "CREATE TABLE d2 (a INT) USING delta LOCATION '{}'",
            at.display()
        ),
    );
    assert!(!at.exists());
}

/// An admin holds `MONITOR`, and writing needs a role that holds it. In a no-paths session that
/// role still shows nobody else's work: not a statement's text, not a session, not an operator, and
/// not through a write either.
#[test]
fn the_system_tables_hold_only_the_callers_own_rows() {
    let dir = tempfile::tempdir().unwrap();
    let rt = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
    let admin = |name: &str| {
        Session::builder()
            .runtime(Arc::clone(&rt))
            .principal(Principal::new(name, PrincipalKind::User))
            .access_policy(Arc::new(AllowAll))
            .build()
            .unwrap()
    };
    let (ana_base, ben_base) = (admin("ana"), admin("ben"));
    let no_paths = |s: &Session| s.new_no_paths_session_with_profile(s.spark_profile());
    let (ana, ben) = (no_paths(&ana_base), no_paths(&ben_base));
    run(&ana_base, "CREATE TABLE seen (who STRING) USING parquet").unwrap();
    assert_eq!(rows(&ana, "SELECT 'literal of ana' AS a"), 1);
    assert_eq!(rows(&ben, "SELECT 'literal of ben' AS a"), 1);

    for (s, base, other) in [(&ana, &ana_base, "ben"), (&ben, &ben_base, "ana")] {
        // The operators of the other's queries, by id from the unrestricted control: they must
        // not be listed for the caller, whatever `system.queries` shows it.
        let ids = column(
            base,
            &format!(
                "SELECT o.query_id FROM system.operators o \
                 JOIN system.queries q ON o.query_id = q.query_id WHERE q.principal = '{other}'"
            ),
        );
        assert!(!ids.is_empty(), "the control lists {other}'s operators");
        let list = ids
            .iter()
            .map(|i| format!("'{i}'"))
            .collect::<Vec<_>>()
            .join(", ");
        assert_eq!(
            rows(
                s,
                &format!("SELECT query_id FROM system.operators WHERE query_id IN ({list})")
            ),
            0,
            "operators of {other}"
        );
        for from in [
            "SELECT principal FROM system.queries",
            "SELECT principal FROM system.sessions",
        ] {
            let of = |who: &str| format!("SELECT * FROM ({from}) WHERE principal = '{who}'");
            let own = if other == "ben" { "ana" } else { "ben" };
            // The control: the same admin sees the other's rows without the mode.
            assert!(rows(base, &of(other)) > 0, "{from}: the control is empty");
            assert_eq!(rows(s, &of(other)), 0, "{from}: shows {other}");
            assert!(rows(s, &of(own)) > 0, "{from}: hides the caller's own");
            run(s, "TRUNCATE TABLE seen").unwrap();
            run(s, &format!("INSERT INTO seen {from}")).unwrap();
            let copied = format!("SELECT * FROM seen WHERE who = '{other}'");
            assert_eq!(rows(s, &copied), 0, "{from}: a write copies {other}");
            assert_eq!(
                column(s, "SELECT DISTINCT who FROM seen"),
                [own],
                "{from}: a write copies the caller's own principal, no NULL"
            );
        }
        let text = format!(
            "SELECT * FROM system.queries WHERE query_text LIKE '%literal of {other}%' \
             AND principal = '{other}'"
        );
        assert!(rows(base, &text) > 0);
        assert_eq!(rows(s, &text), 0);
    }
}

/// A partition value with a character the engine escapes in a directory name (`[`, `]`) still
/// makes its default directory inside the table, which the engine's own question may reach.
#[test]
fn a_partition_value_the_engine_escapes_still_runs() {
    let (_dir, _base, s) = sessions();
    run(
        &s,
        "CREATE TABLE ep (a INT, p STRING) USING parquet PARTITIONED BY (p)",
    )
    .unwrap();
    run(&s, "ALTER TABLE ep ADD PARTITION (p = 'a[b]')").unwrap();
    run(&s, "INSERT INTO ep PARTITION (p = 'c{d}') VALUES (1)").unwrap();
    assert_eq!(column(&s, "SELECT p FROM ep"), ["c{d}"]);
    let mut names = column(&s, "SHOW PARTITIONS ep");
    names.sort();
    assert_eq!(names, ["p=a%5Bb%5D", "p=c%7Bd}"]);
}

/// A source provider is the caller's code: a no-paths session refuses it as it refuses a
/// read-only one, with its own class.
#[test]
fn a_source_provider_is_refused() {
    let (_dir, _base, s) = sessions();
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "a",
        arrow_schema::DataType::Int32,
        true,
    )]));
    let source: krishiv_session::BatchSource = Arc::new(|| Ok(vec![]));
    let e = s
        .put_source_provider("x", "label", schema, source, None)
        .expect_err("refused");
    assert_eq!(e.error_class().name(), MODE, "{e}");
    assert!(e.to_string().contains("no-paths"), "{e}");
}
