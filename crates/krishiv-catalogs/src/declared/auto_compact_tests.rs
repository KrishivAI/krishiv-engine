// SPDX-License-Identifier: Apache-2.0
//! Automatic compaction after a statement that writes a declared Iceberg table
//! (`krishiv.iceberg.autoCompact.enabled`).

use arrow_array::Array as _;
use arrow_array::cast::AsArray;
use krishiv_connectors_iceberg::testing::{live_files, write_table};

use super::rewrite_partial_tests::{Table, sql, text};
use super::write_tests::{At, Fault, catalog, fork};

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
    // The next run is for another partition's files, and takes what is left here too.
    sql(&t.s, "SET krishiv.iceberg.autoCompact.maxBytesPerRun=1g").unwrap();
    insert(&t, 10..20, 1);
    assert_eq!(compactions(&t).iter().filter(|c| **c).count(), 2);
    assert!(t.live() <= 3, "{} files", t.live());
    assert_eq!(ids(&t), (0..20).collect::<Vec<_>>());
}

/// On format version 3 each row keeps its id and the number of the commit that last changed it.
#[test]
fn rows_of_a_v3_table_keep_their_lineage() {
    let t = Table::after(&[""; 0]);
    super::rewrite_position_deletes_tests::upgrade(&t);
    turn_on(&t, 5);
    insert(&t, 0..5, 0);
    assert_eq!(compactions(&t).last(), Some(&true));
    let files = live_files(&t.lake.lock().unwrap().metadata).unwrap();
    assert_eq!(files.len(), 1);
    let rows = sql(
        &t.s,
        &format!(
            "SELECT CAST(id AS BIGINT), _row_id, _last_updated_sequence_number \
             FROM parquet.`{}` ORDER BY id",
            files[0].location
        ),
    )
    .unwrap();
    let column = |i: usize| -> Vec<i64> {
        rows.iter()
            .flat_map(|b| {
                let values = b.column(i).as_primitive::<arrow_array::types::Int64Type>();
                assert_eq!(values.null_count(), 0);
                values.values().to_vec()
            })
            .collect()
    };
    assert_eq!(column(0), [0, 1, 2, 3, 4]);
    assert_eq!(column(1), [0, 1, 2, 3, 4]);
    assert_eq!(column(2), [1, 2, 3, 4, 5]);
    assert_eq!(ids(&t), [0, 1, 2, 3, 4]);
}

const CHANGES: [&str; 3] = [
    "DELETE FROM lake.db.t WHERE id = 1",
    "UPDATE lake.db.t SET id = 11 WHERE id = 1",
    "MERGE INTO lake.db.t t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE",
];

fn changed(change: &str) -> Vec<i32> {
    if change.starts_with("UPDATE") {
        vec![0, 2, 3, 4, 11]
    } else {
        vec![0, 2, 3, 4]
    }
}

const SOON: std::time::Duration = std::time::Duration::from_secs(60);

/// A statement that opened the table before a compaction's commit and lists itself after it reads
/// the table again instead of losing to it.
#[test]
fn a_statement_that_opened_the_table_before_a_compaction_does_not_conflict() {
    for change in CHANGES {
        let t = Table::after(&[""; 0]);
        turn_on(&t, 5);
        insert(&t, 0..4, 0);
        let (loaded, go_on) = t.lake.lock().unwrap().hold(At::Loaded);
        let s = t.s.clone();
        let statement = std::thread::spawn(move || sql(&s, change).map(|_| ()));
        loaded.recv_timeout(SOON).unwrap();
        insert(&t, 4..5, 0);
        assert_eq!(compactions(&t).last(), Some(&true), "{change}");
        go_on.send(()).unwrap();
        statement.join().unwrap().unwrap();
        assert_eq!(ids(&t), changed(change), "{change}");
    }
}

/// A statement that comes while a compaction commits waits for it.
#[test]
fn a_statement_during_a_compactions_commit_does_not_conflict() {
    for change in CHANGES {
        let t = Table::after(&[""; 0]);
        turn_on(&t, 5);
        insert(&t, 0..4, 0);
        let (committing, go_on) = t.lake.lock().unwrap().hold(At::Compaction);
        let s = t.s.clone();
        let write =
            std::thread::spawn(move || sql(&s, "INSERT INTO lake.db.t VALUES (4, 0)").map(|_| ()));
        committing.recv_timeout(SOON).unwrap();
        let s = t.s.clone();
        let statement = std::thread::spawn(move || sql(&s, change).map(|_| ()));
        // Long enough to open the table; it has to wait for the commit.
        std::thread::sleep(std::time::Duration::from_millis(500));
        assert!(!statement.is_finished(), "{change}");
        go_on.send(()).unwrap();
        write.join().unwrap().unwrap();
        statement.join().unwrap().unwrap();
        assert!(compactions(&t).contains(&true), "{change}");
        assert_eq!(ids(&t), changed(change), "{change}");
    }
}

/// `spark.wap.branch` sends the writes of a table to a branch only when the table allows it.
#[test]
fn a_wap_branch_the_table_ignores_keeps_no_compaction_back() {
    let t = Table::after(&[""; 0]);
    turn_on(&t, 5);
    sql(&t.s, "SET spark.wap.branch=audit").unwrap();
    insert(&t, 0..5, 0);
    assert_eq!(compactions(&t).last(), Some(&true));
    assert_eq!(t.live(), 1);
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

/// Takes the right to change the table away once it has this many snapshots. Of a branch it says
/// nothing: that name has one part more.
struct ReadOnlyFrom(
    std::sync::Arc<std::sync::Mutex<super::write_tests::Lake>>,
    usize,
);

impl ReadOnlyFrom {
    fn revoked(&self) -> bool {
        let lake = self.0.lock().unwrap();
        lake.metadata["snapshots"].as_array().unwrap().len() >= self.1
    }
}

impl krishiv_session::AccessPolicy for ReadOnlyFrom {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(u64::from(self.revoked()))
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
        let denied = self.revoked()
            && privilege == Privilege::Modify
            && matches!(securable, Securable::Table(t) if t.namespace.len() == 1);
        Box::pin(std::future::ready(Ok(if denied {
            AccessDecision::Deny {
                reason: "read only".to_owned(),
            }
        } else {
            AccessDecision::Allow
        })))
    }
}

/// A run asks for the right to change the table itself, and not only the write before it: a
/// streaming query got its right long before its runs.
#[test]
fn a_right_taken_away_before_the_run_is_noticed() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    for (name, taken_away) in [
        ("lake.db.t", false),
        ("lake.db.t", true),
        ("lake.db.t.branch_main", false),
        ("lake.db.t.branch_main", true),
    ] {
        let (server, lake) = catalog(&table, &[]);
        let count = |lake: &std::sync::Mutex<super::write_tests::Lake>| {
            let lake = lake.lock().unwrap();
            lake.metadata["snapshots"].as_array().unwrap().len()
        };
        let before = count(&lake);
        // The fifth insert makes the table due, and its commit takes the right away.
        let limit = if taken_away { before + 5 } else { usize::MAX };
        let policy = ReadOnlyFrom(std::sync::Arc::clone(&lake), limit);
        let s = super::dml_tests::writable_under(&server, Some(std::sync::Arc::new(policy)));
        for text in [
            "SET krishiv.iceberg.autoCompact.enabled=true",
            "SET krishiv.iceberg.autoCompact.minFiles=5",
        ] {
            sql(&s, text).unwrap();
        }
        for id in 10..15 {
            sql(&s, &format!("INSERT INTO {name} VALUES ({id}, 'x')")).unwrap();
        }
        assert_eq!(
            count(&lake),
            before + 5 + usize::from(!taken_away),
            "{name}, taken away: {taken_away}"
        );
    }
}

/// Puts another table under the name once the table has this many snapshots.
struct ReplacedAt(
    std::sync::Arc<std::sync::Mutex<super::write_tests::Lake>>,
    usize,
);

impl krishiv_session::AccessPolicy for ReplacedAt {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(0)
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_session::Principal,
        _: &'a krishiv_session::Securable,
        _: krishiv_session::Privilege,
    ) -> krishiv_plan::analyzer::BoxFuture<
        'a,
        Result<krishiv_session::AccessDecision, krishiv_common::error::KrishivError>,
    > {
        let mut lake = self.0.lock().unwrap();
        if lake.metadata["snapshots"].as_array().unwrap().len() >= self.1 {
            lake.metadata["table-uuid"] = "00000000-0000-4000-8000-00000000000b".into();
        }
        Box::pin(std::future::ready(Ok(
            krishiv_session::AccessDecision::Allow,
        )))
    }
}

/// The run is for the table that was written, not for the one that has its name since.
#[test]
fn a_table_put_under_the_name_before_the_run_is_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    for replaced in [false, true] {
        let (server, lake) = catalog(&table, &[]);
        let count = |lake: &std::sync::Mutex<super::write_tests::Lake>| {
            let lake = lake.lock().unwrap();
            lake.metadata["snapshots"].as_array().unwrap().len()
        };
        let before = count(&lake);
        // The first question after the fifth insert's commit is the run's.
        let at = if replaced { before + 5 } else { usize::MAX };
        let policy = ReplacedAt(std::sync::Arc::clone(&lake), at);
        let s = super::dml_tests::writable_under(&server, Some(std::sync::Arc::new(policy)));
        for text in [
            "SET krishiv.iceberg.autoCompact.enabled=true",
            "SET krishiv.iceberg.autoCompact.minFiles=5",
        ] {
            sql(&s, text).unwrap();
        }
        for id in 10..15 {
            sql(&s, &format!("INSERT INTO lake.db.t VALUES ({id}, 'x')")).unwrap();
        }
        assert_eq!(count(&lake), before + 5 + usize::from(!replaced));
    }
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
