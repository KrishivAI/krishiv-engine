// SPDX-License-Identifier: Apache-2.0
//! `DELETE`, `UPDATE` and `MERGE INTO` a declared Iceberg REST table through SQL (W1 step 3,
//! design `0.4-commit-protocol` §3, §12.3): the fake catalog of `write_tests.rs` applies each
//! commit, and the rows are read back. A `DELETE` the table takes whole from metadata commits
//! Iceberg's `delete` (Spark's `canDeleteWhere`); one that matches part of a file rewrites the
//! files it touches.

use arrow_array::cast::AsArray as _;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::Session;

use super::read_tests::{pairs, rows, session_under};
use super::tests::path;
use super::write_tests::{Fault, LEASE_LOST, catalog};
use crate::iceberg_rest::test_server::Server;

/// An embedded session with the writable declared catalog `lake` on `server`.
pub(super) fn writable(server: &Server) -> Session {
    writable_under(server, None)
}

/// [`writable`] under the access policy `policy`.
fn writable_under(
    server: &Server,
    policy: Option<std::sync::Arc<dyn krishiv_session::AccessPolicy>>,
) -> Session {
    session_under(
        policy,
        krishiv_session::catalog_decl::DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[],
    )
}

pub(super) fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await }).map(|_| ())
}

/// The `operation` of each snapshot the catalog was sent, in order.
pub(super) fn operations(server: &Server) -> Vec<String> {
    server
        .seen()
        .iter()
        .filter(|s| s.method == "POST" && path(s) == "/v1/namespaces/db/tables/t")
        .flat_map(|s| {
            let body: serde_json::Value = serde_json::from_str(&s.body).unwrap();
            body["updates"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|u| u["action"] == "add-snapshot")
                .map(|u| {
                    u["snapshot"]["summary"]["operation"]
                        .as_str()
                        .unwrap()
                        .to_owned()
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

pub(super) fn read_back(s: &Session) -> Vec<(i64, String)> {
    rows(s, "SELECT id, name FROM lake.db.t ORDER BY id")
}

/// The test table's files are `(1, 'a'), (2, 'b')` and `(3, 'c')`. `id >= 3` takes the second
/// file whole by its column bounds: one `delete` commit, no file read or written. `id = 1` matches
/// part of the first file, so it is rewritten (`overwrite`). No condition takes every file whole.
#[test]
fn delete_from_a_declared_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    run(&s, "DELETE FROM lake.db.t WHERE id >= 3").unwrap();
    assert_eq!(read_back(&s), pairs(&[(1, "a"), (2, "b")]));
    assert_eq!(operations(&server), ["delete"]);
    run(&s, "DELETE FROM lake.db.t WHERE id = 1").unwrap();
    assert_eq!(read_back(&s), pairs(&[(2, "b")]));
    assert_eq!(operations(&server), ["delete", "overwrite"]);
    run(&s, "DELETE FROM lake.db.t").unwrap();
    assert_eq!(read_back(&s), pairs(&[]));
    assert_eq!(operations(&server), ["delete", "overwrite", "delete"]);
}

/// `TRUNCATE TABLE` takes every file in one `delete` commit, as Spark's does on Iceberg.
#[test]
fn truncate_empties_a_declared_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    run(&s, "TRUNCATE TABLE lake.db.t").unwrap();
    assert_eq!(read_back(&s), pairs(&[]));
    assert_eq!(operations(&server), ["delete"]);
    let e = run(&s, "TRUNCATE TABLE lake.db.missing").unwrap_err();
    assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND", "{e}");
}

/// `UPDATE` rewrites the file it touches, and so does a `MERGE` that updates and inserts.
#[test]
fn update_and_merge_rewrite_a_declared_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    run(&s, "UPDATE lake.db.t SET name = 'z' WHERE id = 1").unwrap();
    assert_eq!(read_back(&s), pairs(&[(1, "z"), (2, "b"), (3, "c")]));
    assert_eq!(operations(&server), ["overwrite"]);
    run(
        &s,
        "MERGE INTO lake.db.t t USING (SELECT 2L AS id, 'y' AS name UNION ALL SELECT 4L, 'd') s \
         ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET name = s.name \
         WHEN NOT MATCHED THEN INSERT *",
    )
    .unwrap();
    assert_eq!(
        read_back(&s),
        pairs(&[(1, "z"), (2, "y"), (3, "c"), (4, "d")])
    );
    assert_eq!(operations(&server), ["overwrite", "overwrite"]);
}

/// Spark's `MERGE` statements and races (`GEN=gen_iceberg_merge_goldens.py`).
fn merge_golden() -> serde_json::Value {
    serde_json::from_str(include_str!(
        "../../../../tests/spark-golden/iceberg-oracle/merge.json"
    ))
    .unwrap()
}

/// The golden's rows by id (-1 for a `NULL` one), its seed values as the fixture names them.
fn golden_rows(rows: &serde_json::Value) -> Vec<(i64, String)> {
    let mut rows: Vec<(i64, String)> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let r: serde_json::Value = serde_json::from_str(r.as_str().unwrap()).unwrap();
            let name = match r["v"].as_str().unwrap() {
                "x" => "a",
                "y" => "b",
                "z" => "c",
                other => other,
            };
            (r["id"].as_i64().unwrap_or(-1), name.to_owned())
        })
        .collect();
    rows.sort();
    rows
}

/// A golden snapshot's operation and the delete files' counters it recorded.
fn deletes_of(snapshot: &serde_json::Value) -> (String, Vec<Option<String>>) {
    let text = |key: &str| snapshot[key].as_str().map(str::to_owned);
    (
        text("operation").unwrap(),
        [
            "added-position-deletes",
            "added-position-delete-files",
            "total-position-deletes",
            "total-delete-files",
        ]
        .map(text)
        .to_vec(),
    )
}

/// The snapshots of `metadata` in commit order: the fake catalog lists them in none.
fn in_commit_order(metadata: &serde_json::Value) -> Vec<&serde_json::Value> {
    let mut snapshots: Vec<_> = metadata["snapshots"].as_array().unwrap().iter().collect();
    snapshots.sort_by_key(|s| s["sequence-number"].as_i64().unwrap());
    snapshots
}

/// The snapshots of `metadata` after the first `skip`, as [`deletes_of`] gives Spark's.
fn snapshots_after(
    metadata: &serde_json::Value,
    skip: usize,
) -> Vec<(String, Vec<Option<String>>)> {
    in_commit_order(metadata)
        .into_iter()
        .skip(skip)
        .map(|s| deletes_of(&s["summary"]))
        .collect()
}

/// Spark's `MERGE` over a source with two rows of one key, statement by statement
/// (`iceberg-oracle/merge.json`, Spark 4.1 with Iceberg): which statements raise
/// `MERGE_CARDINALITY_VIOLATION`, the rows the others leave (a `NOT MATCHED BY SOURCE` statement
/// writes the matched row twice) and the operation of their snapshot. The golden's table has the
/// fixture's rows and files under other names, and a partition column the statements lose here.
/// Delta's `MERGE` settings change nothing. Both modes, and in merge-on-read the delete files'
/// counters are Spark's too.
#[test]
fn merge_treats_duplicate_source_rows_as_spark_does() {
    let golden = merge_golden();
    for (mode, cases) in [
        (MERGE_MODES[0], &golden["cardinality"]),
        (MERGE_MODES[1], &golden["merge_on_read"]["cardinality"]),
    ] {
        let cases = cases.as_array().unwrap();
        assert!(cases.len() >= 14, "{mode}: {}", cases.len());
        for case in cases {
            let name = format!("{mode} {}", case["name"].as_str().unwrap());
            let sql = golden_merge(case);
            for delta_settings in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let mut table = write_table(dir.path()).unwrap();
                table.metadata["properties"]["write.merge.mode"] = mode.into();
                let (server, lake) = catalog(&table, &[]);
                let s = writable(&server);
                if delta_settings {
                    for (key, v) in [
                        ("spark.databricks.delta.schema.autoMerge.enabled", "true"),
                        (
                            "spark.databricks.delta.merge.optimizeInsertOnlyMerge.enabled",
                            "false",
                        ),
                    ] {
                        s.conf().set(key, v).unwrap();
                    }
                }
                let seeds = lake.lock().unwrap().metadata["snapshots"]
                    .as_array()
                    .unwrap()
                    .len();
                let result = run(&s, &sql);
                let mut got = read_back(&s);
                got.sort();
                assert_eq!(got, golden_rows(&case["rows"]), "{name}: {result:?}");
                if case["result"]["ok"] == true {
                    result.unwrap_or_else(|e| panic!("{name}: {e}"));
                } else {
                    let e = result.expect_err(&name);
                    let error = &case["result"]["error"];
                    assert_eq!(e.error_class().name(), error["class"], "{name}: {e}");
                    assert_eq!(e.sql_state(), error["sqlstate"].as_str(), "{name}");
                }
                let committed = snapshots_after(&lake.lock().unwrap().metadata, seeds);
                assert_as_spark(mode, &name, &committed, &case["snapshots"]);
            }
        }
    }
}

/// The golden statement over the fixture's table, which has no partition column.
fn golden_merge(case: &serde_json::Value) -> String {
    case["merge"]
        .as_str()
        .unwrap()
        .replace("<t>", "lake.db.t")
        .replace("'a' AS p, 'q' AS v", "'q' AS name")
        .replace(", 'a', 'r'", ", 'r'")
        .replace(", 'a', ", ", ")
        .replace(", 'b', ", ", ")
        .replace("v(id, p, v)", "v(id, name)")
        .replace("SET v = ", "SET name = ")
        .replace("s.v", "s.name")
}

/// `committed` are the snapshots Spark added; only the merge-on-read golden records the delete
/// files' counters.
fn assert_as_spark(
    mode: &str,
    name: &str,
    committed: &[(String, Vec<Option<String>>)],
    spark: &serde_json::Value,
) {
    let spark: Vec<_> = spark.as_array().unwrap().iter().map(deletes_of).collect();
    if mode == "merge-on-read" {
        assert_eq!(committed, spark, "{name}");
    } else {
        let operations = |s: &[(String, Vec<Option<String>>)]| -> Vec<String> {
            s.iter().map(|(operation, _)| operation.clone()).collect()
        };
        assert_eq!(operations(committed), operations(&spark), "{name}");
    }
}

/// Each kind of clause as Spark runs it in both modes (`clauses` of `iceberg-oracle/merge.json`),
/// on a table whose first file already has a deleted row, with a `NULL` key in the source: the rows
/// and the snapshot. `update_moves_partition` needs the partition column the fixture lacks.
#[test]
fn a_merge_after_a_delete_commits_as_in_spark() {
    let golden = merge_golden();
    for mode in MERGE_MODES {
        let cases = golden["clauses"][mode].as_array().unwrap();
        assert!(cases.len() >= 9, "{mode}: {}", cases.len());
        for case in cases {
            let case_name = case["name"].as_str().unwrap();
            if case_name == "update_moves_partition" {
                continue;
            }
            let name = format!("{mode} {case_name}");
            let dir = tempfile::tempdir().unwrap();
            let mut table = write_table(dir.path()).unwrap();
            for key in ["write.merge.mode", "write.delete.mode"] {
                table.metadata["properties"][key] = mode.into();
            }
            // Spark's table: `id` is nullable, and the source has a NULL key to insert.
            table.metadata["schemas"][0]["fields"][0]["required"] = false.into();
            let (server, lake) = catalog(&table, &[]);
            let s = writable(&server);
            run(&s, "DELETE FROM lake.db.t WHERE id = 2").unwrap();
            let seeds = lake.lock().unwrap().metadata["snapshots"]
                .as_array()
                .unwrap()
                .len();
            run(&s, &golden_merge(case)).unwrap_or_else(|e| panic!("{name}: {e}"));
            let mut got = rows(&s, "SELECT coalesce(id, -1L) AS id, name FROM lake.db.t");
            got.sort();
            assert_eq!(got, golden_rows(&case["rows"]), "{name}");
            let committed = snapshots_after(&lake.lock().unwrap().metadata, seeds);
            assert_as_spark(mode, &name, &committed, &case["snapshots"]);
        }
    }
}

/// Two writers of one key, as Spark leaves them (`races` of `iceberg-oracle/merge.json`): the
/// `INSERT` commits between the `MERGE`'s read and its commit. An insert-only `MERGE` appends on
/// top, so the key is there twice; an upsert fails with Spark's message and only the `INSERT`
/// stays. Merge-on-read does the same, and under `snapshot` isolation its upsert lands as well.
/// `file_races`: a merge-on-read upsert is refused under both levels when a `DELETE` of another
/// row of its file, or a compaction, commits first.
/// The golden holds the `MERGE` open with a slow function; here the catalog orders the
/// two commits (`Lake::race_from`).
#[test]
fn a_merge_races_another_writer_as_in_spark() {
    let golden = merge_golden();
    let races = |v: &serde_json::Value| v.as_array().unwrap().clone();
    let mut all = races(&golden["races"]);
    all.extend(races(&golden["merge_on_read"]["races"]));
    all.extend(races(&golden["merge_on_read"]["file_races"]));
    assert_eq!(all.len(), 10);
    for race in &all {
        let name = race["name"].as_str().unwrap();
        let sql = |field: &str| {
            race[field]
                .as_str()
                .unwrap()
                .replace("<t>", "lake.db.t")
                .replace("CALL o.system", "CALL lake.system")
                .replace(" AND slow(t.id)", "")
                .replace("'a' AS p, 'held' AS v", "'held' AS name")
                .replace("(9,'a','other')", "(9,'other')")
                .replace("SET v = s.v", "SET name = s.name")
        };
        let dir = tempfile::tempdir().unwrap();
        let mut table = write_table(dir.path()).unwrap();
        for prop in race["props"].as_str().unwrap().split(',') {
            let (key, value) = prop.split_once('=').unwrap();
            let (key, value) = (key.trim_matches('\''), value.trim_matches('\''));
            if key != "format-version" {
                table.metadata["properties"][key] = value.into();
            }
        }
        let (server, lake) = catalog(&table, &[]);
        let before = lake.lock().unwrap().version();
        let seeds = before.0["snapshots"].as_array().unwrap().len();
        // Each statement in its own session: none sees another's cached load.
        run(&writable(&server), &sql("other")).unwrap();
        lake.lock().unwrap().race_from(before);
        let result = run(&writable(&server), &sql("held"));
        assert!(
            lake.lock().unwrap().rival.is_none(),
            "{name}: no commit met the rival one"
        );
        if race["held_result"]["ok"] == true {
            result.unwrap_or_else(|e| panic!("{name}: {e}"));
        } else {
            let e = result.expect_err(name);
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivIcebergCommitConflict,
                "{name}: {e}"
            );
            let message = race["held_result"]["error"]["message"].as_str().unwrap();
            let message = message.strip_suffix("<files>").unwrap();
            assert!(e.to_string().contains(message), "{name}: {e}");
        }
        let mut got = read_back(&writable(&server));
        got.sort();
        assert_eq!(got, golden_rows(&race["rows"]), "{name}");
        let operation = |s: &serde_json::Value| s.as_str().unwrap().to_owned();
        let committed: Vec<String> = in_commit_order(&lake.lock().unwrap().metadata)
            .into_iter()
            .skip(seeds)
            .map(|s| operation(&s["summary"]["operation"]))
            .collect();
        let spark: Vec<String> = race["snapshots_after_seed"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| operation(&s["operation"]))
            .collect();
        assert_eq!(committed, spark, "{name}");
    }
}

/// The two values of `write.merge.mode`.
const MERGE_MODES: [&str; 2] = ["copy-on-write", "merge-on-read"];

/// E34 for `MERGE`: the append of an insert-only statement and the change of an upsert each
/// record the key, and a retry writes nothing, in both modes.
#[test]
fn a_merge_repeated_with_the_same_idempotency_key_applies_once() {
    for mode in MERGE_MODES {
        let dir = tempfile::tempdir().unwrap();
        let mut table = write_table(dir.path()).unwrap();
        table.metadata["properties"]["write.merge.mode"] = mode.into();
        let (server, _lake) = catalog(&table, &[]);
        let s = writable(&server);
        let source = "MERGE INTO lake.db.t t USING (SELECT 4L AS id, 'd' AS name) s ON t.id = s.id";
        for (key, clauses, expected, commits) in [
            ("ins", "WHEN NOT MATCHED THEN INSERT *", "d", vec!["append"]),
            (
                "ups",
                "WHEN MATCHED THEN UPDATE SET name = concat(t.name, 'x') \
                 WHEN NOT MATCHED THEN INSERT *",
                "dx",
                vec!["append", "overwrite"],
            ),
        ] {
            s.conf().set("krishiv.write.idempotencyKey", key).unwrap();
            for attempt in ["first", "retry"] {
                run(&s, &format!("{source} {clauses}")).unwrap();
                let mut got = read_back(&s);
                got.sort();
                assert_eq!(
                    got,
                    pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, expected)]),
                    "{mode} {key} {attempt}"
                );
                assert_eq!(operations(&server), commits, "{mode} {key} {attempt}");
            }
        }
    }
}

/// The same `MERGE` leaves the same rows in both modes, whatever clauses it has, and only the
/// merge-on-read one adds delete files.
#[test]
fn a_merge_gives_the_same_rows_in_both_modes() {
    let source = "MERGE INTO lake.db.t t USING \
                  (SELECT * FROM VALUES (1L, 'x'), (2L, 'y'), (4L, 'z') AS v(id, name)) s \
                  ON t.id = s.id";
    // The clauses and the rows after them; each changes at least one row of the table.
    let cases = [
        (
            "WHEN MATCHED AND s.id = 1 THEN UPDATE SET * WHEN MATCHED THEN DELETE \
             WHEN NOT MATCHED THEN INSERT *",
            pairs(&[(1, "x"), (3, "c"), (4, "z")]),
        ),
        (
            "WHEN MATCHED THEN UPDATE SET name = concat(t.name, s.name) \
             WHEN NOT MATCHED BY SOURCE THEN DELETE",
            pairs(&[(1, "ax"), (2, "by")]),
        ),
        (
            "WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, 'new') \
             WHEN NOT MATCHED BY SOURCE THEN UPDATE SET name = 'gone'",
            pairs(&[(1, "a"), (2, "b"), (3, "gone"), (4, "new")]),
        ),
        (
            "WHEN MATCHED AND s.id = 2 THEN DELETE",
            pairs(&[(1, "a"), (3, "c")]),
        ),
    ];
    for (clauses, expected) in cases {
        for mode in MERGE_MODES {
            let dir = tempfile::tempdir().unwrap();
            let mut table = write_table(dir.path()).unwrap();
            table.metadata["properties"]["write.merge.mode"] = mode.into();
            let (server, lake) = catalog(&table, &[]);
            let s = writable(&server);
            run(&s, &format!("{source} {clauses}")).unwrap_or_else(|e| panic!("{mode}: {e}"));
            let mut got = read_back(&s);
            got.sort();
            assert_eq!(got, expected, "{mode}: {clauses}");
            assert_eq!(operations(&server).len(), 1, "{mode}: {clauses}");
            let lake = lake.lock().unwrap();
            let snapshots = in_commit_order(&lake.metadata);
            let deletes = &snapshots.last().unwrap()["summary"]["added-position-deletes"];
            assert_eq!(
                deletes.is_string(),
                mode == "merge-on-read",
                "{mode}: {clauses}: {deletes}"
            );
        }
    }
}

/// A merge-on-read `MERGE` with only `WHEN NOT MATCHED` clauses is an append, as a
/// copy-on-write one is.
#[test]
fn an_insert_only_merge_on_read_merge_appends() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = write_table(dir.path()).unwrap();
    table.metadata["properties"]["write.merge.mode"] = "merge-on-read".into();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    run(
        &s,
        "MERGE INTO lake.db.t t \
         USING (SELECT * FROM VALUES (1L, 'x'), (4L, 'd') AS v(id, name)) s ON t.id = s.id \
         WHEN NOT MATCHED THEN INSERT *",
    )
    .unwrap();
    let mut got = read_back(&s);
    got.sort();
    assert_eq!(got, pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")]));
    assert_eq!(operations(&server), ["append"]);
}

/// Two source rows that change one row of the table fail the statement in both modes, and
/// nothing is committed.
#[test]
fn a_merge_cardinality_violation_commits_nothing_in_either_mode() {
    for mode in MERGE_MODES {
        let dir = tempfile::tempdir().unwrap();
        let mut table = write_table(dir.path()).unwrap();
        table.metadata["properties"]["write.merge.mode"] = mode.into();
        let (server, _lake) = catalog(&table, &[]);
        let s = writable(&server);
        let e = run(
            &s,
            "MERGE INTO lake.db.t t \
             USING (SELECT * FROM VALUES (1L, 'x'), (1L, 'y') AS v(id, name)) s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET *",
        )
        .unwrap_err();
        let class = e.error_class();
        assert_eq!(class.name(), "MERGE_CARDINALITY_VIOLATION", "{mode}: {e}");
        assert!(operations(&server).is_empty(), "{mode}");
        let mut got = read_back(&s);
        got.sort();
        assert_eq!(got, pairs(&[(1, "a"), (2, "b"), (3, "c")]), "{mode}");
    }
}

/// An unknown `write.merge.mode` fails the statement instead of choosing a mode.
#[test]
fn a_merge_under_an_unknown_mode_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = write_table(dir.path()).unwrap();
    table.metadata["properties"]["write.merge.mode"] = "sideways".into();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    let e = run(
        &s,
        "MERGE INTO lake.db.t t USING (SELECT 1L AS id) s ON t.id = s.id \
         WHEN MATCHED THEN DELETE",
    )
    .unwrap_err();
    assert!(e.to_string().contains("sideways"), "{e}");
    assert!(operations(&server).is_empty());
}

/// E34: `INSERT`, `UPDATE` and `DELETE` repeated under the same `krishiv.write.idempotencyKey` each
/// commit one snapshot, which records the key; a new key applies the statement again. The last
/// `DELETE` takes a whole file from metadata, the first rewrites one.
#[test]
fn a_statement_repeated_with_the_same_idempotency_key_applies_once() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    let insert = "INSERT INTO lake.db.t VALUES (4, 'd')";
    let update = "UPDATE lake.db.t SET name = concat(name, 'x') WHERE id = 1";
    let mut commits = 0;
    for (key, statement, expected) in [
        (
            "ins-1",
            insert,
            pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")]),
        ),
        (
            "upd-1",
            update,
            pairs(&[(1, "ax"), (2, "b"), (3, "c"), (4, "d")]),
        ),
        (
            "upd-2",
            update,
            pairs(&[(1, "axx"), (2, "b"), (3, "c"), (4, "d")]),
        ),
        (
            "del-1",
            "DELETE FROM lake.db.t WHERE id = 2",
            pairs(&[(1, "axx"), (3, "c"), (4, "d")]),
        ),
        (
            "del-2",
            "DELETE FROM lake.db.t WHERE id = 3",
            pairs(&[(1, "axx"), (4, "d")]),
        ),
    ] {
        s.conf().set("krishiv.write.idempotencyKey", key).unwrap();
        commits += 1;
        for attempt in ["first", "retry"] {
            run(&s, statement).unwrap();
            assert_eq!(read_back(&s), expected, "{key} {attempt}");
            assert_eq!(operations(&server).len(), commits, "{key} {attempt}");
        }
    }
    // The keys are the table's: an earlier one still stops a statement that would match rows.
    s.conf()
        .set("krishiv.write.idempotencyKey", "del-2")
        .unwrap();
    run(&s, "DELETE FROM lake.db.t").unwrap();
    assert_eq!(read_back(&s), pairs(&[(1, "axx"), (4, "d")]));
    assert_eq!(operations(&server).len(), commits);
}

/// A declared catalog without `option.write` has no row-level table: Spark's refusal of a v2
/// table without the capability.
#[test]
fn dml_into_a_read_only_declared_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = super::read_tests::session(&server, None);
    for sql in [
        "DELETE FROM lake.db.t WHERE id = 1",
        "UPDATE lake.db.t SET name = 'z'",
    ] {
        let e = run(&s, sql).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            "{sql}: {e}"
        );
    }
    let e = run(&s, "DELETE FROM lake.db.missing WHERE id = 1").unwrap_err();
    assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND", "{e}");
}

/// A condition with a subquery never takes the metadata-only path: the subquery is a join by the
/// time the condition is bound, so any `Filter` of the plan is only part of it (first statement)
/// or a condition on another table (second). Neither statement matches a row. The filter that would be
/// taken is `true` in both: the fixture's files have no bounds that decide anything else.
#[test]
fn a_delete_with_a_subquery_in_its_condition_is_never_metadata_only() {
    for condition in [
        "true AND id IN (SELECT 99L)",
        "id IN (SELECT id FROM s WHERE true)",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let table = write_table(dir.path()).unwrap();
        let (server, _lake) = catalog(&table, &[]);
        let s = writable(&server);
        run(&s, "CREATE TEMPORARY VIEW s AS SELECT 99L AS id").unwrap();
        run(&s, &format!("DELETE FROM lake.db.t WHERE {condition}")).unwrap();
        assert_eq!(
            read_back(&s),
            pairs(&[(1, "a"), (2, "b"), (3, "c")]),
            "{condition}"
        );
        assert!(
            operations(&server).iter().all(|op| op == "overwrite"),
            "{condition}: {:?}",
            operations(&server)
        );
    }
}

/// Every privilege allowed; `Select` on the table `src` only through a row filter (E14).
struct GuardedSource;

impl krishiv_session::AccessPolicy for GuardedSource {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_session::Principal,
        securable: &'a krishiv_session::Securable,
        privilege: krishiv_session::Privilege,
    ) -> krishiv_plan::analyzer::BoxFuture<'a, Result<krishiv_session::AccessDecision, KrishivError>>
    {
        use krishiv_session::{AccessDecision, Privilege, Securable};
        let guarded = privilege == Privilege::Select
            && matches!(securable, Securable::Table(t) if t.name == "src");
        let decision = if guarded {
            AccessDecision::AllowWith(krishiv_plan::analyzer::RowColumnPolicy {
                row_filter: None,
                column_masks: std::collections::BTreeMap::new(),
            })
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// Rows read through a row filter or masks are never copied into a declared catalog's table, by a
/// statement or by the `DataFrame` writer, and nothing is committed.
#[test]
fn a_write_of_guarded_rows_to_a_declared_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable_under(&server, Some(std::sync::Arc::new(GuardedSource)));
    let batch = arrow_array::RecordBatch::try_from_iter([
        (
            "id",
            std::sync::Arc::new(arrow_array::Int64Array::from(vec![7])) as arrow_array::ArrayRef,
        ),
        (
            "name",
            std::sync::Arc::new(arrow_array::StringArray::from(vec!["g"])),
        ),
    ])
    .unwrap();
    for name in ["src", "open"] {
        s.register_batches(name, batch.schema(), vec![batch.clone()])
            .unwrap();
    }
    let denied = |r: Result<(), KrishivError>, what: &str| {
        let e = r.expect_err(what);
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "{what}: {e}"
        );
    };
    for sql in [
        "INSERT INTO lake.db.t SELECT id, name FROM src",
        "INSERT OVERWRITE lake.db.t SELECT id, name FROM src",
        "INSERT INTO lake.db.t SELECT id, name FROM open WHERE id IN (SELECT id FROM src)",
    ] {
        denied(run(&s, sql), sql);
    }
    let written = block_on(async {
        s.sql("SELECT id, name FROM src")
            .await?
            .write()
            .insert_into("lake.db.t")
            .await
    });
    denied(written.map(|_| ()), "DataFrame insert_into");
    assert!(operations(&server).is_empty());
    // The same write of an open table is taken.
    run(&s, "INSERT INTO lake.db.t SELECT id, name FROM open").unwrap();
    assert_eq!(operations(&server), ["append"]);
}

/// The catalog refuses an `INSERT`'s commit with a class (ADR 0075 A point 8): the statement
/// fails with that class and the status after one request, and the table is as it was.
#[test]
fn an_insert_refused_with_a_class_names_it_after_one_request() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[Fault::RefusedWithClass]);
    let s = writable(&server);
    let e = run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergCommitRefused,
        "{e}"
    );
    assert_eq!(e.sql_state(), Some("40000"));
    let text = e.to_string();
    assert!(text.contains(LEASE_LOST), "{text}");
    assert!(text.contains("HTTP 403"), "{text}");
    // One commit request reached the catalog.
    assert_eq!(operations(&server), ["append"]);
    assert_eq!(read_back(&s), pairs(&[(1, "a"), (2, "b"), (3, "c")]));
}

/// `DESCRIBE TABLE` of a declared table gives its columns, and `EXTENDED` names its provider, which is what
/// `dbt` reads a relation from.
#[test]
fn describe_of_a_declared_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    let names = |sql: &str| -> Vec<String> {
        let batches = block_on(async { s.sql(sql).await?.collect().await }).unwrap();
        let mut out = Vec::new();
        for b in batches {
            let text = |column: usize, row: usize| -> String {
                let array = b.column(column);
                array
                    .as_string_view_opt()
                    .map(|v| v.value(row).to_owned())
                    .or_else(|| {
                        array
                            .as_string_opt::<i32>()
                            .map(|v| v.value(row).to_owned())
                    })
                    .unwrap_or_default()
            };
            for row in 0..b.num_rows() {
                out.push(format!("{}={}", text(0, row), text(1, row)));
            }
        }
        out
    };
    let plain = names("DESCRIBE TABLE lake.db.t");
    assert_eq!(plain, ["id=bigint", "name=string"]);
    let extended = names("DESCRIBE TABLE EXTENDED lake.db.t");
    assert!(
        extended.contains(&"Name=lake.db.t".to_owned()),
        "{extended:?}"
    );
    assert!(
        extended.contains(&"Provider=iceberg".to_owned()),
        "{extended:?}"
    );
    let e = run(&s, "DESCRIBE TABLE lake.db.missing").unwrap_err();
    assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND", "{e}");
}

/// The tables the policy refuses: every privilege but the ones `allows` names.
pub(super) struct DeniesTables(
    pub(super) fn(&krishiv_session::Securable, krishiv_session::Privilege) -> bool,
);

impl krishiv_session::AccessPolicy for DeniesTables {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_session::Principal,
        securable: &'a krishiv_session::Securable,
        privilege: krishiv_session::Privilege,
    ) -> krishiv_plan::analyzer::BoxFuture<'a, Result<krishiv_session::AccessDecision, KrishivError>>
    {
        use krishiv_session::AccessDecision;
        let decision = if (self.0)(securable, privilege) {
            AccessDecision::Deny {
                reason: "test".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// A name that selects a branch is described under the base table's rights: a principal refused
/// there learns nothing of the branch or the table, whatever it may do on the longer name.
#[test]
fn describe_of_a_branch_asks_the_rights_of_its_base_table() {
    use krishiv_session::Securable;
    let dir = tempfile::tempdir().unwrap();
    let mut table = write_table(dir.path()).unwrap();
    let first = table.snapshots[0];
    table.metadata["refs"]["b"] = serde_json::json!({"snapshot-id": first, "type": "branch"});
    let (server, _lake) = catalog(&table, &[]);
    let open = writable(&server);
    run(&open, "DESCRIBE TABLE lake.db.t.branch_b").unwrap();
    let e = run(&open, "DESCRIBE TABLE lake.db.t.branch_nope").unwrap_err();
    assert_ne!(
        e.error_class().name(),
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
        "{e}"
    );

    // Every table of `db` refused; names below it (`db.t.*`) allowed.
    let policy = DeniesTables(|on, _| matches!(on, Securable::Table(t) if t.namespace == ["db"]));
    let s = writable_under(&server, Some(std::sync::Arc::new(policy)));
    for name in [
        "lake.db.t.branch_b",
        "lake.db.t.branch_nope",
        "lake.db.nope.branch_b",
    ] {
        let e = run(&s, &format!("DESCRIBE TABLE {name}")).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "{name}: {e}"
        );
    }
}

/// `DESCRIBE EXTENDED` asks for `Select`, as for a table of the session catalog.
#[test]
fn describe_extended_of_a_declared_table_asks_for_select() {
    use krishiv_session::{Privilege, Securable};
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let policy = DeniesTables(|on, privilege| {
        privilege == Privilege::Select && matches!(on, Securable::Table(t) if t.name == "t")
    });
    let s = writable_under(&server, Some(std::sync::Arc::new(policy)));
    run(&s, "DESCRIBE TABLE lake.db.t").unwrap();
    let e = run(&s, "DESCRIBE TABLE EXTENDED lake.db.t").unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
        "{e}"
    );
}
