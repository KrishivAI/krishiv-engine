// SPDX-License-Identifier: Apache-2.0
//! Write-audit-publish through SQL on a declared Iceberg REST table (design 0.4 branches and tags
//! §4): row-level statements under `spark.wap.branch` read and change that branch and never `main`,
//! and a write under `spark.wap.id` adds a snapshot no ref points at, which `publish_changes` brings
//! to `main` later. The `INSERT`s under `spark.wap.branch` are in `branch_write_tests.rs`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, Privilege, Securable,
    SparkProfile,
};
use krishiv_session::Session;

use super::branch_write_tests::{Table, branch, main_rows, refused};
use super::dml_tests::{operations, read_back, run, writable, writable_as, writable_under};
use super::read_tests::pairs;

/// A row-level statement on `lake.db.t` and the rows it leaves of `main`'s (1,a), (2,b), (3,c).
fn statements() -> [(&'static str, Vec<(i64, String)>); 5] {
    [
        (
            "DELETE FROM lake.db.t WHERE id = 1",
            pairs(&[(2, "b"), (3, "c")]),
        ),
        // A file taken whole, from the metadata alone.
        (
            "DELETE FROM lake.db.t WHERE id >= 3",
            pairs(&[(1, "a"), (2, "b")]),
        ),
        ("DELETE FROM lake.db.t", Vec::new()),
        (
            "UPDATE lake.db.t SET name = 'z' WHERE id = 1",
            pairs(&[(1, "z"), (2, "b"), (3, "c")]),
        ),
        (
            "MERGE INTO lake.db.t t USING (SELECT 1L AS id UNION ALL SELECT 9L) s ON t.id = s.id \
             WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, 'n')",
            pairs(&[(2, "b"), (3, "c"), (9, "n")]),
        ),
    ]
}

/// The snapshots staged under the id `id`.
fn staged(t: &Table, id: &str) -> Vec<serde_json::Value> {
    t.lake.lock().unwrap().metadata["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|s| s["summary"]["wap.id"] == id)
        .cloned()
        .collect()
}

/// The branch does not exist: the statement reads `main`'s current snapshot and makes the branch.
#[test]
fn a_row_level_statement_makes_the_wap_branch_from_main() {
    for (sql, left) in statements() {
        let t = Table::new(true);
        let main = t.head("main");
        let s = writable(&t.server);
        run(&s, "SET spark.wap.branch=audit").unwrap();
        run(&s, sql).unwrap();
        assert_eq!(read_back(&s), left, "{sql}");
        run(&s, "RESET spark.wap.branch").unwrap();
        assert_eq!(branch(&s, "audit"), left, "{sql}");
        assert_eq!(t.head("main"), main, "{sql}");
        assert_eq!(read_back(&s), main_rows(), "{sql}");
    }
}

/// Runs `sql` with `change` applied to the session at the statement's `nth` load of the table;
/// whether the statement loaded it that often.
fn run_changing(
    t: &Table,
    s: &Session,
    sql: &str,
    nth: usize,
    change: impl Fn(&Session) + Send + 'static,
) -> bool {
    let loads = Arc::new(AtomicUsize::new(0));
    let (seen, session) = (Arc::clone(&loads), s.clone());
    t.lake.lock().unwrap().at_load = Some(Box::new(move || {
        if seen.fetch_add(1, Ordering::SeqCst) + 1 == nth {
            change(&session);
        }
    }));
    let result = run(s, sql);
    t.lake.lock().unwrap().at_load = None;
    result.unwrap();
    loads.load(Ordering::SeqCst) >= nth
}

/// Where a statement writes is fixed when it starts. Another thread of the session that resets the
/// setting, at any of the statement's loads of the table, never turns an audited write into one on
/// `main`.
#[test]
fn a_setting_reset_during_a_statement_does_not_move_it_to_main() {
    for (key, value) in [("spark.wap.branch", "audit"), ("spark.wap.id", "w1")] {
        for (sql, _) in statements() {
            let mut nth = 1;
            loop {
                let t = Table::new(true);
                let main = t.head("main");
                let s = writable(&t.server);
                s.conf().set(key, value).unwrap();
                let hit = run_changing(&t, &s, sql, nth, move |s| s.conf().unset(key).unwrap());
                let what = format!("{key}, load {nth}: {sql}");
                assert_eq!(t.head("main"), main, "{what}");
                if key == "spark.wap.id" {
                    assert_eq!(staged(&t, "w1").len(), 1, "{what}");
                } else {
                    assert!(t.head("audit").is_some(), "{what}");
                }
                if !hit {
                    break;
                }
                nth += 1;
            }
            assert!(nth > 1, "{sql}: the table was never loaded");
        }
    }
}

/// The other way round: a setting made during a statement is for the next one.
#[test]
fn a_setting_made_during_a_statement_does_not_move_it_from_main() {
    for (key, value) in [("spark.wap.branch", "audit"), ("spark.wap.id", "w1")] {
        for (sql, left) in statements() {
            let mut nth = 1;
            loop {
                let t = Table::new(true);
                let s = writable(&t.server);
                let hit = run_changing(&t, &s, sql, nth, move |s| {
                    s.conf().set(key, value).unwrap();
                });
                s.conf().unset(key).unwrap();
                let what = format!("{key}, load {nth}: {sql}");
                assert_eq!(read_back(&s), left, "{what}");
                assert_eq!(t.head("audit"), None, "{what}");
                assert!(staged(&t, "w1").is_empty(), "{what}");
                if !hit {
                    break;
                }
                nth += 1;
            }
            assert!(nth > 1, "{sql}: the table was never loaded");
        }
    }
}

/// A statement has one configuration, also for what it reads besides its target: a subquery of its
/// condition and the source of a `MERGE`, each planned anew for the find and for the rewrite. The
/// setting another thread makes would send these reads to branch `b`, whose highest id is 2, or to
/// another time zone.
#[test]
fn a_setting_made_during_a_statement_does_not_change_what_it_reads() {
    let highest = "(SELECT max(id) FROM lake.db.t)";
    let zoned = "(SELECT id FROM lake.db.t WHERE id = if(current_timezone() = 'UTC', 3L, 2L))";
    for (key, value, read) in [
        ("spark.wap.branch", "b", highest),
        ("spark.sql.session.timeZone", "Asia/Tokyo", zoned),
    ] {
        let source = read.replace("(SELECT max(id) ", "(SELECT max(id) AS id ");
        for (sql, left) in [
            (
                format!("DELETE FROM lake.db.t WHERE id IN {read}"),
                pairs(&[(1, "a"), (2, "b")]),
            ),
            (
                format!("UPDATE lake.db.t SET name = 'z' WHERE id IN {read}"),
                pairs(&[(1, "a"), (2, "b"), (3, "z")]),
            ),
            (
                format!(
                    "MERGE INTO lake.db.t t USING {source} s ON t.id = s.id \
                     WHEN MATCHED THEN UPDATE SET name = 'z' \
                     WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, 'n')"
                ),
                pairs(&[(1, "a"), (2, "b"), (3, "z")]),
            ),
        ] {
            let mut nth = 1;
            loop {
                let t = Table::new(true);
                let b = t.head("b");
                let s = writable(&t.server);
                s.conf().set("spark.sql.session.timeZone", "UTC").unwrap();
                let hit = run_changing(&t, &s, &sql, nth, move |s| {
                    s.conf().set(key, value).unwrap();
                });
                s.conf().unset("spark.wap.branch").unwrap();
                let what = format!("{key}, load {nth}: {sql}");
                assert_eq!(read_back(&s), left, "{what}");
                assert_eq!(t.head("b"), b, "{what}");
                if !hit {
                    break;
                }
                nth += 1;
            }
            assert!(nth > 1, "{sql}: the table was never loaded");
        }
    }
}

/// Allows everything; a question about a change of `t`, after as many as the number says, runs `SET
/// spark.wap.branch=b`, as another thread of the session may while the policy is asked.
#[derive(Default)]
struct SetsBranch(Mutex<Option<(Session, usize)>>);

impl AccessPolicy for SetsBranch {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        if privilege == Privilege::Modify
            && let Some((s, _)) = self.0.lock().unwrap().take_if(|(_, before)| {
                let now = *before == 0;
                *before = before.saturating_sub(1);
                now
            })
        {
            s.conf().set("spark.wap.branch", "b").unwrap();
        }
        Box::pin(std::future::ready(Ok(AccessDecision::Allow)))
    }
}

/// The configuration is fixed before the access check: a branch set during it changes none of the tables the statement
/// reads, however the statement is run. The highest id is 3 on `main` and 2 on `b`.
#[test]
fn a_setting_made_during_the_access_check_is_for_the_next_statement() {
    const B: &str = "lake.db.t.branch_b";
    const HIGHEST: &str = "(SELECT max(id) FROM lake.db.t)";
    for (sql, left) in [
        (format!("DELETE FROM {B} WHERE id < {HIGHEST}"), pairs(&[])),
        (
            format!("UPDATE {B} SET name = 'z' WHERE id < {HIGHEST}"),
            pairs(&[(1, "z"), (2, "z")]),
        ),
        (
            format!(
                "MERGE INTO {B} t USING (SELECT max(id) AS id FROM lake.db.t) s ON t.id = s.id \
                 WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, 'n')"
            ),
            pairs(&[(1, "a"), (2, "b"), (3, "n")]),
        ),
    ] {
        // A script first asks for all its statements, before any of them starts, then for each. One check asks twice:
        // whether the name is a branch of `t`, then for the right to change `t`.
        for (text, before) in [
            (sql.clone(), 0),
            (format!("BEGIN {sql}; END"), 2),
            (format!("EXECUTE IMMEDIATE \"{sql}\""), 0),
        ] {
            let t = Table::new(true);
            let main = t.head("main");
            let policy = Arc::new(SetsBranch::default());
            let s = writable_under(
                &t.server,
                Some(Arc::clone(&policy) as Arc<dyn AccessPolicy>),
            );
            *policy.0.lock().unwrap() = Some((s.clone(), before));
            run(&s, &text).unwrap_or_else(|e| panic!("{text}: {e}"));
            assert!(policy.0.lock().unwrap().is_none(), "{text}: never asked");
            assert_eq!(branch(&s, "b"), left, "{text}");
            assert_eq!(t.head("main"), main, "{text}");
            // The session itself has the new setting: the next statement reads `b`.
            assert_eq!(read_back(&s), left, "{text}");
        }
    }
}

/// An existing branch: the rows come from it, not from `main`, which alone holds `id = 3`.
#[test]
fn a_row_level_statement_reads_the_wap_branch() {
    let t = Table::new(true);
    let main = t.head("main");
    let s = writable(&t.server);
    run(&s, "SET spark.wap.branch=b").unwrap();
    run(&s, "UPDATE lake.db.t SET name = 'z' WHERE id IN (1, 3)").unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(1, "z"), (2, "b")]));
    // The next statement continues on the branch; its condition reads the branch as well.
    run(
        &s,
        "DELETE FROM lake.db.t WHERE id IN (SELECT id FROM lake.db.t WHERE name = 'z')",
    )
    .unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(2, "b")]));
    run(
        &s,
        "MERGE INTO lake.db.t t USING (SELECT 3L AS id) s ON t.id = s.id \
         WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, 'n')",
    )
    .unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(2, "b"), (3, "n")]));
    assert_eq!(t.head("main"), main);
    assert_eq!(branch(&s, "main"), main_rows());
}

/// Without `write.wap.enabled` the settings do nothing.
#[test]
fn a_table_without_wap_ignores_the_settings() {
    for setting in ["spark.wap.branch=audit", "spark.wap.id=w1"] {
        let t = Table::new(false);
        let s = writable(&t.server);
        run(&s, &format!("SET {setting}")).unwrap();
        run(&s, "DELETE FROM lake.db.t WHERE id = 1").unwrap();
        assert_eq!(t.head("audit"), None, "{setting}");
        assert!(staged(&t, "w1").is_empty(), "{setting}");
        assert_eq!(read_back(&s), pairs(&[(2, "b"), (3, "c")]), "{setting}");
    }
}

#[test]
fn a_tag_is_no_wap_branch_to_write_to() {
    let t = Table::new(true);
    let s = writable(&t.server);
    run(&s, "SET spark.wap.branch=x").unwrap();
    for (sql, _) in statements() {
        let e = refused(&t, &s, sql);
        assert!(e.to_string().contains("x is a tag, not a branch"), "{e}");
    }
}

/// The branch a statement names wins over `spark.wap.branch` from Spark 4.1; before, both conflict.
#[test]
fn a_named_branch_and_a_wap_branch() {
    let sql = "DELETE FROM lake.db.t.branch_b WHERE id = 1";
    let t = Table::new(true);
    let main = t.head("main");
    let s = writable(&t.server);
    run(&s, "SET spark.wap.branch=audit").unwrap();
    run(&s, sql).unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(2, "b")]));
    assert_eq!((t.head("audit"), t.head("main")), (None, main));

    let t = Table::new(true);
    let s = writable_as(&t.server, SparkProfile::V3_5);
    run(&s, "SET spark.wap.branch=audit").unwrap();
    let e = refused(&t, &s, sql);
    assert!(
        e.to_string().contains(
            "Cannot write to both branch and WAP branch, but got branch [b] and WAP branch [audit]"
        ),
        "{e}"
    );
}

/// Every kind of write to a branch the statement names goes to that branch while the session's
/// setting names another, whether or not the statement reads that branch too.
#[test]
fn every_write_to_a_named_branch_leaves_the_wap_branch_alone() {
    const B: &str = "lake.db.t.branch_b";
    let appended = pairs(&[(1, "a"), (2, "b"), (9, "n")]);
    let replaced = pairs(&[(9, "n")]);
    let shifted = pairs(&[(1, "a"), (2, "b"), (11, "a"), (12, "b")]);
    let only_shifted = pairs(&[(11, "a"), (12, "b")]);
    let merge = "MERGE INTO lake.db.t.branch_b t USING (SELECT id + 1 AS id FROM \
                 lake.db.t.branch_b) s ON t.id = s.id WHEN MATCHED THEN DELETE";
    let cases = [
        (format!("INSERT INTO {B} VALUES (9L, 'n')"), &appended),
        (
            format!("INSERT INTO {B} SELECT id + 10, name FROM {B}"),
            &shifted,
        ),
        (format!("INSERT OVERWRITE {B} VALUES (9L, 'n')"), &replaced),
        (
            format!("INSERT OVERWRITE {B} SELECT id + 10, name FROM {B}"),
            &only_shifted,
        ),
        (
            format!("INSERT INTO {B} REPLACE WHERE true VALUES (9L, 'n')"),
            &replaced,
        ),
        (
            format!("INSERT INTO {B} REPLACE WHERE true SELECT id + 10, name FROM {B}"),
            &only_shifted,
        ),
        (
            format!("UPDATE {B} SET name = 'z' WHERE id IN (SELECT id FROM {B} WHERE id = 1)"),
            &pairs(&[(1, "z"), (2, "b")]),
        ),
        (merge.to_owned(), &pairs(&[(1, "a")])),
        ("append".to_owned(), &appended),
        ("overwrite".to_owned(), &replaced),
    ];
    for wap in [true, false] {
        for audit_exists in [true, false] {
            for (write, expected) in &cases {
                let t = Table::new(wap);
                let s = writable(&t.server);
                if audit_exists {
                    run(&s, "ALTER TABLE lake.db.t CREATE BRANCH audit").unwrap();
                }
                let (main, audit) = (t.head("main"), t.head("audit"));
                assert_eq!(audit.is_some(), audit_exists);
                run(&s, "SET spark.wap.branch=audit").unwrap();
                let case = format!("wap {wap}, audit {audit_exists}: {write}");
                let to_branch = |overwrite: bool| {
                    futures::executor::block_on(async {
                        let df = s.sql("SELECT 9L AS id, 'n' AS name").await?;
                        match overwrite {
                            true => df.write_to_table(B).overwrite("true").await,
                            false => df.write_to_table(B).append().await,
                        }
                    })
                };
                let done = match write.as_str() {
                    "append" => to_branch(false),
                    "overwrite" => to_branch(true),
                    sql => run(&s, sql),
                };
                done.unwrap_or_else(|e| panic!("{case}: {e}"));
                assert_eq!(&&branch(&s, "b"), expected, "{case}");
                assert_eq!(t.head("main"), main, "{case}");
                assert_eq!(t.head("audit"), audit, "{case}");
            }
        }
    }
}

/// A write that follows `spark.wap.branch` and reads its own target, which follows it too.
#[test]
fn a_write_to_the_wap_branch_may_read_it() {
    let replaced = pairs(&[(9, "n")]);
    let shifted = pairs(&[(11, "a"), (12, "b"), (13, "c")]);
    for (sql, expected) in [
        (
            "INSERT INTO lake.db.t REPLACE WHERE true VALUES (9L, 'n')",
            &replaced,
        ),
        (
            "INSERT INTO lake.db.t REPLACE WHERE true SELECT id + 10, name FROM lake.db.t",
            &shifted,
        ),
        (
            "INSERT OVERWRITE lake.db.t SELECT id + 10, name FROM lake.db.t",
            &shifted,
        ),
    ] {
        for audit_exists in [true, false] {
            let t = Table::new(true);
            let main = t.head("main");
            let s = writable(&t.server);
            if audit_exists {
                run(&s, "ALTER TABLE lake.db.t CREATE BRANCH audit").unwrap();
            }
            run(&s, "SET spark.wap.branch=audit").unwrap();
            run(&s, sql).unwrap_or_else(|e| panic!("audit {audit_exists}: {sql}: {e}"));
            assert_eq!(&branch(&s, "audit"), expected, "{audit_exists}: {sql}");
            assert_eq!(t.head("main"), main, "{audit_exists}: {sql}");
        }
    }
}

#[test]
fn a_wap_id_and_a_wap_branch_conflict() {
    let t = Table::new(true);
    let s = writable(&t.server);
    run(&s, "SET spark.wap.branch=audit").unwrap();
    run(&s, "SET spark.wap.id=w1").unwrap();
    let insert = "INSERT INTO lake.db.t VALUES (9L, 'n')";
    for sql in statements().map(|(sql, _)| sql).into_iter().chain([insert]) {
        let e = refused(&t, &s, sql);
        assert!(
            e.to_string()
                .contains("Cannot set both WAP ID and branch, but got ID [w1] and branch [audit]"),
            "{sql}: {e}"
        );
    }
}

/// Every statement adds one snapshot on top of `main`'s that no ref points at; the procedure then
/// brings it to `main`.
#[test]
fn a_staged_write_is_seen_only_once_it_was_brought_to_main() {
    let mut inserted = main_rows();
    inserted.push((9, "n".to_owned()));
    let insert = ("INSERT INTO lake.db.t VALUES (9L, 'n')", inserted);
    for (sql, left) in statements().into_iter().chain([insert]) {
        let t = Table::new(true);
        let (refs, main) = (t.refs(), t.head("main"));
        let s = writable(&t.server);
        run(&s, "SET spark.wap.id=w1").unwrap();
        run(&s, sql).unwrap();
        // A read does not follow the setting.
        assert_eq!(read_back(&s), main_rows(), "{sql}");
        run(&s, "RESET spark.wap.id").unwrap();
        assert_eq!(t.refs(), refs, "{sql}");
        let snapshots = staged(&t, "w1");
        assert_eq!(snapshots.len(), 1, "{sql}");
        assert_eq!(snapshots[0]["parent-snapshot-id"].as_i64(), main, "{sql}");
        assert_eq!(read_back(&s), main_rows(), "{sql}");

        run(&s, "CALL lake.system.publish_changes('db.t', 'w1')").unwrap();
        assert_eq!(read_back(&s), left, "{sql}");
        assert_eq!(
            t.head("main"),
            snapshots[0]["snapshot-id"].as_i64(),
            "{sql}"
        );
    }
}

/// §4.1: a staged write counts as done for its key though nobody brought it to `main` yet, so a
/// retry stages nothing more; another key is another write.
#[test]
fn a_retried_staged_write_is_not_staged_again() {
    let t = Table::new(true);
    let refs = t.refs();
    let s = writable(&t.server);
    run(&s, "SET spark.wap.id=w1").unwrap();
    for (key, count) in [("job-1", 1), ("job-1", 1), ("job-2", 2)] {
        s.conf().set("krishiv.write.idempotencyKey", key).unwrap();
        run(&s, "INSERT INTO lake.db.t VALUES (9L, 'n')").unwrap();
        assert_eq!(operations(&t.server).len(), count, "{key}");
        assert_eq!(staged(&t, "w1").len(), count, "{key}");
    }
    assert_eq!(t.refs(), refs);
}
