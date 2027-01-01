// SPDX-License-Identifier: Apache-2.0
//! `DELETE`, `UPDATE` and `MERGE INTO` a declared Iceberg REST table through SQL (W1 step 3,
//! design `0.4-commit-protocol` §3, §12.3): the fake catalog of `write_tests.rs` applies each
//! commit, and the rows are read back. A `DELETE` the table takes whole from metadata commits
//! Iceberg's `delete` (Spark's `canDeleteWhere`); one that matches part of a file rewrites the
//! files it touches.

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::Session;

use super::read_tests::{pairs, rows, session_under};
use super::tests::path;
use super::write_tests::{Fault, LEASE_LOST, catalog};
use crate::iceberg_rest::test_server::Server;

/// An embedded session with the writable declared catalog `lake` on `server`.
fn writable(server: &Server) -> Session {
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

fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await }).map(|_| ())
}

/// The `operation` of each snapshot the catalog was sent, in order.
fn operations(server: &Server) -> Vec<String> {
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

fn read_back(s: &Session) -> Vec<(i64, String)> {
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

/// A multi-table insert writes each clause into the declared table, and every clause is checked
/// before the first write.
#[test]
fn multi_table_insert_into_a_declared_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    let e = run(
        &s,
        "FROM (SELECT 7 AS i) INSERT INTO lake.db.t SELECT i, 'x' \
         INSERT INTO lake.db.missing SELECT i, 'y'",
    )
    .unwrap_err();
    assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND", "{e}");
    assert!(operations(&server).is_empty());
    run(
        &s,
        "FROM (SELECT 7 AS i) INSERT INTO lake.db.t SELECT i, 'x' \
         INSERT INTO lake.db.t SELECT i + 1, 'y'",
    )
    .unwrap();
    assert_eq!(
        read_back(&s),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (7, "x"), (8, "y")])
    );
    assert_eq!(operations(&server), ["append", "append"]);
    // A clause that reads what an earlier clause writes would see its rows: refused, and nothing
    // of the statement is written. The first clause may read its own target.
    let e = run(
        &s,
        "FROM (SELECT id, name FROM lake.db.t WHERE id = 1) \
         INSERT INTO lake.db.t SELECT id, 'p' INSERT INTO lake.db.t SELECT id, 'q'",
    )
    .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    assert_eq!(operations(&server), ["append", "append"]);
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

/// Spark's `MERGE` over a source with two rows of one key, statement by statement
/// (`iceberg-oracle/merge.json`, Spark 4.1 with Iceberg): which statements raise
/// `MERGE_CARDINALITY_VIOLATION`, the rows the others leave (a `NOT MATCHED BY SOURCE` statement
/// writes the matched row twice) and the operation of their snapshot. The golden's table has the
/// fixture's rows and files under other names, and a partition column the statements lose here.
/// Delta's `MERGE` settings change nothing.
#[test]
fn merge_treats_duplicate_source_rows_as_spark_does() {
    let golden: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/spark-golden/iceberg-oracle/merge.json"
    ))
    .unwrap();
    let cases = golden["cardinality"].as_array().unwrap();
    assert!(cases.len() >= 14, "{}", cases.len());
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let sql = case["merge"]
            .as_str()
            .unwrap()
            .replace("<t>", "lake.db.t")
            .replace("'a' AS p, 'q' AS v", "'q' AS name")
            .replace(", 'a', 'r'", ", 'r'")
            .replace("SET v = ", "SET name = ")
            .replace("s.v", "s.name");
        let value = |v: &str| match v {
            "x" => "a".to_owned(),
            "y" => "b".to_owned(),
            "z" => "c".to_owned(),
            other => other.to_owned(),
        };
        for delta_settings in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let table = write_table(dir.path()).unwrap();
            let (server, _lake) = catalog(&table, &[]);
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
            let result = run(&s, &sql);
            if case["result"]["ok"] == true {
                result.unwrap_or_else(|e| panic!("{name}: {e}"));
                let mut expected: Vec<(i64, String)> = case["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| {
                        let r: serde_json::Value =
                            serde_json::from_str(r.as_str().unwrap()).unwrap();
                        (r["id"].as_i64().unwrap(), value(r["v"].as_str().unwrap()))
                    })
                    .collect();
                expected.sort();
                let mut got = read_back(&s);
                got.sort();
                assert_eq!(got, expected, "{name}");
                let snapshots: Vec<&str> = case["snapshots"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|s| s["operation"].as_str().unwrap())
                    .collect();
                assert_eq!(operations(&server), snapshots, "{name}");
            } else {
                let e = result.expect_err(name);
                let error = &case["result"]["error"];
                assert_eq!(e.error_class().name(), error["class"], "{name}: {e}");
                assert_eq!(e.sql_state(), error["sqlstate"].as_str(), "{name}");
                assert_eq!(read_back(&s), pairs(&[(1, "a"), (2, "b"), (3, "c")]));
                assert!(operations(&server).is_empty(), "{name}");
            }
        }
    }
}

/// Two writers of one key, as Spark leaves them (`races` of `iceberg-oracle/merge.json`): the
/// `INSERT` commits between the `MERGE`'s read and its commit. An insert-only `MERGE` appends on
/// top, so the key is there twice; an upsert fails with Spark's message and only the `INSERT`
/// stays. The golden holds the `MERGE` open with a slow function; here the catalog orders the
/// two commits (`Lake::race_from`).
#[test]
fn a_merge_races_an_insert_of_its_key_as_in_spark() {
    let golden: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/spark-golden/iceberg-oracle/merge.json"
    ))
    .unwrap();
    let races = golden["races"].as_array().unwrap();
    assert_eq!(races.len(), 2);
    for race in races {
        let name = race["name"].as_str().unwrap();
        let sql = |field: &str| {
            race[field]
                .as_str()
                .unwrap()
                .replace("<t>", "lake.db.t")
                .replace(" AND slow(t.id)", "")
                .replace("'a' AS p, 'held' AS v", "'held' AS name")
                .replace("(9,'a','other')", "(9,'other')")
                .replace("SET v = s.v", "SET name = s.name")
        };
        let dir = tempfile::tempdir().unwrap();
        let table = write_table(dir.path()).unwrap();
        let (server, lake) = catalog(&table, &[]);
        let before = lake.lock().unwrap().version();
        let seeds = before.0["snapshots"].as_array().unwrap().len();
        // Each statement in its own session: none sees another's cached load.
        run(&writable(&server), &sql("other")).unwrap();
        lake.lock().unwrap().race_from(before);
        let result = run(&writable(&server), &sql("held"));
        assert!(
            lake.lock().unwrap().rival.is_none(),
            "{name}: no commit met the rival insert"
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
        let mut expected: Vec<(i64, String)> = race["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                let r: serde_json::Value = serde_json::from_str(r.as_str().unwrap()).unwrap();
                let v = match r["v"].as_str().unwrap() {
                    "x" => "a",
                    "y" => "b",
                    "z" => "c",
                    other => other,
                };
                (r["id"].as_i64().unwrap(), v.to_owned())
            })
            .collect();
        expected.sort();
        let mut got = read_back(&writable(&server));
        got.sort();
        assert_eq!(got, expected, "{name}");
        let operation = |s: &serde_json::Value| s.as_str().unwrap().to_owned();
        let committed: Vec<String> = lake.lock().unwrap().metadata["snapshots"]
            .as_array()
            .unwrap()
            .iter()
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

/// E34 for `MERGE`: the append of an insert-only statement and the rewrite of an upsert each
/// record the key, and a retry writes nothing.
#[test]
fn a_merge_repeated_with_the_same_idempotency_key_applies_once() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    let source = "MERGE INTO lake.db.t t USING (SELECT 4L AS id, 'd' AS name) s ON t.id = s.id";
    for (key, clauses, expected, commits) in [
        ("ins", "WHEN NOT MATCHED THEN INSERT *", "d", vec!["append"]),
        (
            "ups",
            "WHEN MATCHED THEN UPDATE SET name = concat(t.name, 'x') WHEN NOT MATCHED THEN INSERT *",
            "dx",
            vec!["append", "overwrite"],
        ),
    ] {
        s.conf().set("krishiv.write.idempotencyKey", key).unwrap();
        for attempt in ["first", "retry"] {
            run(&s, &format!("{source} {clauses}")).unwrap();
            assert_eq!(
                read_back(&s),
                pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, expected)]),
                "{key} {attempt}"
            );
            assert_eq!(operations(&server), commits, "{key} {attempt}");
        }
    }
}

/// A `MERGE` into a merge-on-read table is refused before anything is written.
#[test]
fn merge_into_a_merge_on_read_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = write_table(dir.path()).unwrap();
    table.metadata["properties"]["write.merge.mode"] = "merge-on-read".into();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    let e = run(
        &s,
        "MERGE INTO lake.db.t t USING (SELECT 1L AS id) s ON t.id = s.id \
         WHEN MATCHED THEN DELETE",
    )
    .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    assert!(e.to_string().contains("merge-on-read"), "{e}");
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
