// SPDX-License-Identifier: Apache-2.0
//! `DROP TABLE` waits for the access policy to answer about the table's directory (CR-22). Another
//! session may drop the table and create it again meanwhile; the drop must never remove that new table
//! (or its files) on the old table's answer.
#![cfg(test)]

use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::{
    AccessDecision, AccessPolicy, AllowAll, EngineRuntime, Principal, PrincipalKind, Privilege,
    Securable, Session,
};

type Hook = Box<dyn FnOnce() + Send>;

/// Allows everything; the first `MODIFY` on a path runs `hook` (once) first, and later ones are
/// denied, so a second look at the table's directory is visible as a refusal.
struct PauseOnFirstPath {
    hook: Mutex<Option<Hook>>,
    asked: Mutex<usize>,
}

impl AccessPolicy for PauseOnFirstPath {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = if matches!(securable, Securable::Path(_)) && privilege == Privilege::Modify
        {
            let first = {
                let mut asked = self.asked.lock().unwrap();
                *asked += 1;
                *asked == 1
            };
            if first {
                if let Some(hook) = self.hook.lock().unwrap().take() {
                    hook();
                }
                AccessDecision::Allow
            } else {
                AccessDecision::Deny {
                    reason: "second look".to_owned(),
                }
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await.map(|_| ()) })
}

fn count(s: &Session) -> i64 {
    let batches =
        block_on(async { s.sql("SELECT count(*) FROM t").await?.collect().await }).unwrap();
    arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(batches[0].column(0))
        .value(0)
}

#[test]
fn a_drop_that_waited_for_the_policy_never_removes_a_table_created_meanwhile() {
    let tmp = tempfile::tempdir().unwrap();
    let wh = tmp.path().canonicalize().unwrap().join("wh");
    std::fs::create_dir_all(&wh).unwrap();
    let rt = EngineRuntime::builder().build().unwrap();
    let owner = Session::builder()
        .runtime(Arc::clone(&rt))
        .principal(Principal::new("owner", PrincipalKind::User))
        .access_policy(Arc::new(AllowAll))
        .config("spark.sql.warehouse.dir", wh.to_str().unwrap())
        .build()
        .unwrap();
    run(&owner, "CREATE TABLE t (a INT) USING parquet").unwrap();
    run(&owner, "INSERT INTO t VALUES (1)").unwrap();

    let other = owner.clone();
    let hook: Hook = Box::new(move || {
        std::thread::scope(|scope| {
            scope.spawn(|| {
                run(&other, "DROP TABLE t").unwrap();
                run(&other, "CREATE TABLE t (a INT) USING parquet").unwrap();
                run(&other, "INSERT INTO t VALUES (7), (8)").unwrap();
            });
        });
    });
    let policy = Arc::new(PauseOnFirstPath {
        hook: Mutex::new(Some(hook)),
        asked: Mutex::new(0),
    });
    let ana = Session::builder()
        .runtime(rt)
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::<PauseOnFirstPath>::clone(&policy))
        .config("spark.sql.warehouse.dir", wh.to_str().unwrap())
        .build()
        .unwrap();

    // The first answer was about the table that no longer exists: the drop looks again at the new
    // one, which the policy refuses, and the new table keeps its rows.
    let err = run(&ana, "DROP TABLE t").expect_err("the second look is denied");
    assert_eq!(err.error_class().name(), "KRISHIV_INSUFFICIENT_PERMISSIONS");
    assert_eq!(*policy.asked.lock().unwrap(), 2);
    assert_eq!(count(&owner), 2);
}

#[test]
fn a_cascading_drop_that_waited_for_the_policy_never_removes_a_table_created_meanwhile() {
    let tmp = tempfile::tempdir().unwrap();
    let wh = tmp.path().canonicalize().unwrap().join("wh");
    std::fs::create_dir_all(&wh).unwrap();
    let rt = EngineRuntime::builder().build().unwrap();
    let owner = Session::builder()
        .runtime(Arc::clone(&rt))
        .principal(Principal::new("owner", PrincipalKind::User))
        .access_policy(Arc::new(AllowAll))
        .config("spark.sql.warehouse.dir", wh.to_str().unwrap())
        .build()
        .unwrap();
    run(&owner, "CREATE DATABASE d").unwrap();
    run(&owner, "CREATE TABLE d.t (a INT) USING parquet").unwrap();

    let other = owner.clone();
    let hook: Hook = Box::new(move || {
        std::thread::scope(|scope| {
            scope.spawn(|| {
                run(&other, "CREATE TABLE d.u (a INT) USING parquet").unwrap();
                run(&other, "INSERT INTO d.u VALUES (7), (8)").unwrap();
            });
        });
    });
    let policy = Arc::new(PauseOnFirstPath {
        hook: Mutex::new(Some(hook)),
        asked: Mutex::new(0),
    });
    let ana = Session::builder()
        .runtime(rt)
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(policy)
        .config("spark.sql.warehouse.dir", wh.to_str().unwrap())
        .build()
        .unwrap();

    // The policy was never asked about `d.u`'s directory, so the namespace changed under the
    // statement: nothing is dropped, and the new table keeps its rows.
    let err = run(&ana, "DROP DATABASE d CASCADE").expect_err("the namespace changed meanwhile");
    assert!(
        err.to_string().contains("was changed by another statement"),
        "{err}"
    );
    run(&owner, "SELECT a FROM d.t").expect("nothing was dropped");
    let rows = block_on(async { owner.sql("SELECT a FROM d.u").await?.collect().await }).unwrap();
    assert_eq!(
        rows.iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        2
    );
}

#[test]
fn a_truncate_that_waited_for_the_policy_never_clears_a_table_created_meanwhile() {
    for partitioned in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let wh = tmp.path().canonicalize().unwrap().join("wh");
        std::fs::create_dir_all(&wh).unwrap();
        let rt = EngineRuntime::builder().build().unwrap();
        let owner = Session::builder()
            .runtime(Arc::clone(&rt))
            .principal(Principal::new("owner", PrincipalKind::User))
            .access_policy(Arc::new(AllowAll))
            .config("spark.sql.warehouse.dir", wh.to_str().unwrap())
            .build()
            .unwrap();
        let create = if partitioned {
            "CREATE TABLE t (a INT, p INT) USING parquet PARTITIONED BY (p)"
        } else {
            "CREATE TABLE t (a INT, p INT) USING parquet"
        };
        run(&owner, create).unwrap();
        run(&owner, "INSERT INTO t VALUES (1, 1)").unwrap();

        let other = owner.clone();
        let hook: Hook = Box::new(move || {
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    run(&other, "DROP TABLE t").unwrap();
                    run(&other, create).unwrap();
                    // A partitioned TRUNCATE holds the location's DDL lock while it waits, so a
                    // write into the new table would wait for the statement under test.
                    if !partitioned {
                        run(&other, "INSERT INTO t VALUES (7, 1), (8, 1)").unwrap();
                    }
                });
            });
        });
        let policy = Arc::new(PauseOnFirstPath {
            hook: Mutex::new(Some(hook)),
            asked: Mutex::new(0),
        });
        let ana = Session::builder()
            .runtime(rt)
            .principal(Principal::new("ana", PrincipalKind::User))
            .access_policy(policy)
            .config("spark.sql.warehouse.dir", wh.to_str().unwrap())
            .build()
            .unwrap();
        let sql = if partitioned {
            "TRUNCATE TABLE t PARTITION (p = 1)"
        } else {
            "TRUNCATE TABLE t"
        };
        let err = run(&ana, sql).expect_err("the table was replaced meanwhile");
        assert!(
            err.to_string().contains("was changed by another statement"),
            "partitioned {partitioned}: {err}"
        );
        assert_eq!(count(&owner), if partitioned { 0 } else { 2 });
    }
}

/// A write replaces the catalog entry but not the table: a statement that waited for the policy
/// while another session inserted still runs.
#[test]
fn an_insert_during_the_policy_wait_fails_neither_truncate_nor_a_cascading_drop() {
    for sql in ["TRUNCATE TABLE d.t", "DROP DATABASE d CASCADE"] {
        let tmp = tempfile::tempdir().unwrap();
        let wh = tmp.path().canonicalize().unwrap().join("wh");
        std::fs::create_dir_all(&wh).unwrap();
        let rt = EngineRuntime::builder().build().unwrap();
        let owner = Session::builder()
            .runtime(Arc::clone(&rt))
            .principal(Principal::new("owner", PrincipalKind::User))
            .access_policy(Arc::new(AllowAll))
            .config("spark.sql.warehouse.dir", wh.to_str().unwrap())
            .build()
            .unwrap();
        run(&owner, "CREATE DATABASE d").unwrap();
        run(&owner, "CREATE TABLE d.t (a INT) USING parquet").unwrap();

        let other = owner.clone();
        let hook: Hook = Box::new(move || {
            std::thread::scope(|scope| {
                scope.spawn(|| run(&other, "INSERT INTO d.t VALUES (7), (8)").unwrap());
            });
        });
        let policy = Arc::new(PauseOnFirstPath {
            hook: Mutex::new(Some(hook)),
            asked: Mutex::new(0),
        });
        let ana = Session::builder()
            .runtime(rt)
            .principal(Principal::new("ana", PrincipalKind::User))
            .access_policy(policy)
            .config("spark.sql.warehouse.dir", wh.to_str().unwrap())
            .build()
            .unwrap();

        run(&ana, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        if sql.starts_with("TRUNCATE") {
            let rows =
                block_on(async { owner.sql("SELECT a FROM d.t").await?.collect().await }).unwrap();
            assert_eq!(
                rows.iter()
                    .map(arrow_array::RecordBatch::num_rows)
                    .sum::<usize>(),
                0
            );
        } else {
            run(&owner, "SELECT a FROM d.t").expect_err("the database is gone");
            assert!(!wh.join("d.db").join("t").exists());
        }
    }
}
