// SPDX-License-Identifier: Apache-2.0
//! Automatic compaction after a statement that writes a declared Iceberg table
//! (`krishiv.iceberg.autoCompact.enabled`).

use arrow_array::cast::AsArray;
use krishiv_connectors_iceberg::testing::write_table;

use super::rewrite_partial_tests::{Table, sql, text};
use super::write_tests::{Fault, catalog, fork};

/// Turns it on in `t`'s session, due at `min_files`.
fn turn_on(t: &Table, min_files: u32) {
    for (key, value) in [
        ("enabled", "true".to_owned()),
        ("minFiles", min_files.to_string()),
    ] {
        sql(
            &t.s,
            &format!("SET krishiv.iceberg.autoCompact.{key}={value}"),
        )
        .unwrap();
    }
}

fn insert(t: &Table, ids: std::ops::Range<i32>, p: i32) {
    for id in ids {
        sql(&t.s, &format!("INSERT INTO lake.db.t VALUES ({id}, {p})")).unwrap();
    }
}

fn ids(t: &Table) -> Vec<i32> {
    sql(&t.s, "REFRESH TABLE lake.db.t").unwrap();
    sql(&t.s, "SELECT id FROM lake.db.t ORDER BY id")
        .unwrap()
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<arrow_array::types::Int32Type>()
                .values()
                .to_vec()
        })
        .collect()
}

/// Per snapshot, whether an automatic compaction made it; one must replace files, never rows.
fn compactions(t: &Table) -> Vec<bool> {
    t.snapshots()
        .iter()
        .map(|s| {
            let marked = s["summary"]["krishiv.auto-compact"] == "true";
            if marked {
                assert_eq!(text(&s["summary"]["operation"]), "replace");
            }
            marked
        })
        .collect()
}

#[test]
fn the_write_that_makes_the_table_due_compacts_it() {
    let t = Table::after(&[""; 0]);
    turn_on(&t, 5);
    insert(&t, 0..4, 0);
    assert_eq!(compactions(&t), [false; 4]);
    insert(&t, 4..5, 0);
    assert_eq!(compactions(&t), [false, false, false, false, false, true]);
    assert_eq!(t.live(), 1);
    assert_eq!(ids(&t), [0, 1, 2, 3, 4]);
    // The count starts anew.
    insert(&t, 5..9, 0);
    assert_eq!(t.live(), 5);
    insert(&t, 9..10, 0);
    assert_eq!(t.live(), 1);
    assert_eq!(ids(&t), (0..10).collect::<Vec<_>>());
}

#[test]
fn it_is_off_by_default() {
    let t = Table::after(&[""; 0]);
    insert(&t, 0..6, 0);
    assert_eq!(compactions(&t), [false; 6]);
    assert_eq!(t.live(), 6);
}

#[test]
fn partitions_it_did_not_count_are_left_alone() {
    let t = Table::after(&[""; 0]);
    insert(&t, 0..6, 1);
    turn_on(&t, 5);
    insert(&t, 6..11, 0);
    // One file of partition 0 and the six of partition 1.
    assert_eq!(t.live(), 7);
    assert_eq!(ids(&t), (0..11).collect::<Vec<_>>());
}

/// A file of three quarters of the target size is not small: it is neither counted nor rewritten.
#[test]
fn files_of_the_target_size_make_no_table_due() {
    let t = Table::after(&[""; 0]);
    turn_on(&t, 5);
    sql(&t.s, "SET krishiv.iceberg.autoCompact.targetFileBytes=100").unwrap();
    insert(&t, 0..6, 0);
    assert_eq!(compactions(&t), [false; 6]);
    sql(&t.s, "SET krishiv.iceberg.autoCompact.targetFileBytes=64m").unwrap();
    insert(&t, 6..11, 0);
    assert_eq!(compactions(&t).last(), Some(&true));
    assert_eq!(t.live(), 1);
    assert_eq!(ids(&t), (0..11).collect::<Vec<_>>());
}

/// A run reads at most the limit; what it left is rewritten by a later one.
#[test]
fn a_run_stops_at_its_byte_limit() {
    let t = Table::after(&[""; 0]);
    turn_on(&t, 10);
    insert(&t, 0..9, 0);
    let largest = t
        .snapshots()
        .iter()
        .map(|s| {
            text(&s["summary"]["added-files-size"])
                .parse::<u64>()
                .unwrap()
        })
        .max()
        .unwrap();
    // Five files and a half.
    let limit = largest * 11 / 2;
    sql(
        &t.s,
        &format!("SET krishiv.iceberg.autoCompact.maxBytesPerRun={limit}"),
    )
    .unwrap();
    insert(&t, 9..10, 0);
    assert_eq!(compactions(&t).last(), Some(&true));
    assert_eq!(t.live(), 6, "five files became one, five are left");
    sql(&t.s, "SET krishiv.iceberg.autoCompact.maxBytesPerRun=1g").unwrap();
    insert(&t, 10..20, 0);
    assert_eq!(compactions(&t).iter().filter(|c| **c).count(), 2);
    assert_eq!(t.live(), 1);
    assert_eq!(ids(&t), (0..20).collect::<Vec<_>>());
}

/// The run's queries are listed as their own, naming the write's.
#[test]
fn a_run_is_listed_as_its_own_query() {
    let t = Table::after(&[""; 0]);
    turn_on(&t, 5);
    insert(&t, 0..5, 0);
    let rows = sql(
        &t.s,
        "SELECT count(*) FROM system.queries c JOIN system.queries w \
         ON c.query_text LIKE concat('automatic compaction of %`t` after query ', w.query_id) \
         WHERE w.query_text LIKE 'INSERT INTO lake.db.t %'",
    )
    .unwrap();
    let n = rows[0]
        .column(0)
        .as_primitive::<arrow_array::types::Int64Type>()
        .value(0);
    assert_eq!(n, 1);
}

/// A row-level statement counts its files and compacts too, its deletes applied.
#[test]
fn a_delete_that_makes_the_table_due_compacts_it() {
    let t = Table::after(&["INSERT INTO lake.db.t VALUES (0, 0), (1, 0)"]);
    turn_on(&t, 5);
    insert(&t, 2..6, 0);
    sql(&t.s, "DELETE FROM lake.db.t WHERE id = 1").unwrap();
    assert_eq!(compactions(&t).last(), Some(&true));
    assert_eq!(t.live(), 1);
    assert_eq!(ids(&t), [0, 2, 3, 4, 5]);
}

#[test]
fn a_write_to_a_branch_compacts_nothing() {
    let t = Table::after(&["INSERT INTO lake.db.t VALUES (0, 0)"]);
    sql(&t.s, "ALTER TABLE lake.db.t CREATE BRANCH audit").unwrap();
    turn_on(&t, 5);
    for id in 1..7 {
        sql(
            &t.s,
            &format!("INSERT INTO lake.db.t.branch_audit VALUES ({id}, 0)"),
        )
        .unwrap();
    }
    assert!(!compactions(&t).contains(&true));
}

/// The write is done whatever the catalog says to the compaction's commit.
#[test]
fn a_failed_compaction_fails_no_write() {
    for fault in [Fault::RefusedWithClass, Fault::LostAfterApply] {
        let t = Table::after(&[""; 0]);
        turn_on(&t, 5);
        insert(&t, 0..4, 0);
        t.lake.lock().unwrap().answer_with(&[Fault::Answer, fault]);
        insert(&t, 4..5, 0);
        // Files of a commit without an answer are kept: the table may hold them.
        assert_eq!(ids(&t), [0, 1, 2, 3, 4], "{fault:?}");
        if matches!(fault, Fault::RefusedWithClass) {
            assert_eq!(compactions(&t), [false; 5]);
        }
    }
}

/// Another writer's delete lands between the plan and the commit: its rows stay deleted.
#[test]
fn a_concurrent_delete_wins() {
    let t = Table::after(&[""; 0]);
    turn_on(&t, 6);
    insert(&t, 0..5, 0);
    let (server, rival) = fork(&t.lake);
    let other = super::read_tests::session_with(
        krishiv_session::catalog_decl::DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[],
    );
    sql(&other, "DELETE FROM lake.db.t WHERE id = 3").unwrap();
    t.lake.lock().unwrap().overtake(&rival.lock().unwrap());
    // Changes nothing, so the first commit is the compaction's.
    turn_on(&t, 5);
    sql(&t.s, "DELETE FROM lake.db.t WHERE id = 99").unwrap();
    assert!(t.lake.lock().unwrap().overtaken(), "it tried to commit");
    assert_eq!(ids(&t), [0, 1, 2, 4]);
    assert!(!compactions(&t).contains(&true));
}

/// Everything allowed but reading the table `t`.
struct WriteOnly;

impl krishiv_session::AccessPolicy for WriteOnly {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_session::Principal,
        securable: &'a krishiv_session::Securable,
        privilege: krishiv_session::Privilege,
    ) -> krishiv_plan::analyzer::BoxFuture<
        'a,
        Result<krishiv_session::AccessDecision, krishiv_common::error::KrishivError>,
    > {
        use krishiv_session::{AccessDecision, Privilege, Securable};
        let denied = privilege == Privilege::Select
            && matches!(securable, Securable::Table(t) if t.name == "t");
        Box::pin(std::future::ready(Ok(if denied {
            AccessDecision::Deny {
                reason: "write only".to_owned(),
            }
        } else {
            AccessDecision::Allow
        })))
    }
}

/// A user who may append to the table but not read it never rewrites it, and the appends succeed.
#[test]
fn a_table_the_user_may_not_read_is_not_compacted() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let s = super::dml_tests::writable_under(&server, Some(std::sync::Arc::new(WriteOnly)));
    for text in [
        "SET krishiv.iceberg.autoCompact.enabled=true",
        "SET krishiv.iceberg.autoCompact.minFiles=5",
    ] {
        sql(&s, text).unwrap();
    }
    for id in 10..16 {
        sql(&s, &format!("INSERT INTO lake.db.t VALUES ({id}, 'x')")).unwrap();
    }
    let lake = lake.lock().unwrap();
    let snapshots = lake.metadata["snapshots"].as_array().unwrap();
    assert!(snapshots.len() >= 6, "every append is committed");
    assert!(
        snapshots
            .iter()
            .all(|s| s["summary"]["krishiv.auto-compact"].is_null())
    );
}

const OWNER: &str = "krishiv.maintenance.compaction";
const OPTION: &str = "krishiv.catalog.lake.option.maintenance.compaction";

/// What the catalog says about the table wins over the session's `enabled`, and over its own
/// option; a value this version does not know stops the engine too.
#[test]
fn a_table_somebody_else_compacts_is_left_alone() {
    for (option, config, compacted) in [
        (None, None, true),
        (None, Some("catalog"), false),
        (None, Some("off"), false),
        (None, Some("somebody"), false),
        (Some("catalog"), None, false),
        (Some("off"), None, false),
        (Some("catalog"), Some("off"), false),
    ] {
        let options: Vec<_> = option.map(|v| (OPTION, v)).into_iter().collect();
        let t = Table::declared_with(&options, &[""; 0]);
        if let Some(owner) = config {
            t.lake.lock().unwrap().config = serde_json::json!({ OWNER: owner });
        }
        turn_on(&t, 5);
        insert(&t, 0..5, 0);
        let case = format!("option {option:?}, config {config:?}");
        assert_eq!(compactions(&t).contains(&true), compacted, "{case}");
        assert_eq!(ids(&t), [0, 1, 2, 3, 4], "{case}");
        // The user's own call is not automatic.
        if !compacted {
            sql(
                &t.s,
                "CALL lake.system.rewrite_data_files(table => 'db.t', options => map('min-input-files', '2'))",
            )
            .unwrap();
            assert_eq!(t.live(), 1, "{case}");
        }
    }
}

/// The owner is read again before each run: a policy that changes takes effect without a restart.
#[test]
fn a_changed_owner_is_seen_by_the_next_run() {
    let t = Table::after(&[""; 0]);
    turn_on(&t, 5);
    insert(&t, 0..5, 0);
    assert_eq!(t.live(), 1);
    t.lake.lock().unwrap().config = serde_json::json!({ OWNER: "catalog" });
    insert(&t, 5..11, 0);
    assert_eq!(t.live(), 7);
    t.lake.lock().unwrap().config = serde_json::json!({});
    insert(&t, 11..16, 0);
    assert_eq!(compactions(&t).iter().filter(|c| **c).count(), 2);
    assert_eq!(ids(&t), (0..16).collect::<Vec<_>>());
}
