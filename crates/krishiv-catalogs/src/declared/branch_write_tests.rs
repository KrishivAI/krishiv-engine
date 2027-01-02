// SPDX-License-Identifier: Apache-2.0
//! Writes to a branch of a declared Iceberg REST table through SQL and the `DataFrame` writers: the
//! branch is named by the table's name (`t.branch_b`), the write option `branch` or, on a table
//! with `write.wap.enabled`, by `spark.wap.branch`. Each test reads both `main` and the branch
//! back and compares the refs the fake catalog of `write_tests.rs` holds: a write that is refused
//! must leave every ref where it was, and no write to a branch may move `main`.

use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, PolicyVersion, Principal, PrincipalKind, Privilege, Securable,
};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{
    EngineRuntime, PushStart, PushTarget, Session, StatementCheck, StatementCheckAnswer,
};

use super::IcebergRestFactory;
use super::dml_tests::{operations, read_back, run, writable};
use super::read_tests::{pairs, rows};
use super::write_tests::{Lake, catalog};
use crate::iceberg_rest::test_server::Server;

/// The table of `write_table` with branch `b` and tag `x` at its first snapshot, `main` at its
/// second.
struct Table {
    _dir: tempfile::TempDir,
    server: Server,
    lake: Arc<Mutex<Lake>>,
    first: i64,
}

impl Table {
    fn new(wap: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut table = write_table(dir.path()).unwrap();
        let (first, last) = (table.snapshots[0], table.snapshots[1]);
        table.metadata["refs"] = serde_json::json!({
            "main": {"snapshot-id": last, "type": "branch"},
            "b": {"snapshot-id": first, "type": "branch"},
            "x": {"snapshot-id": first, "type": "tag"},
        });
        if wap {
            table.metadata["properties"]["write.wap.enabled"] = "true".into();
        }
        let (server, lake) = catalog(&table, &[]);
        Self {
            _dir: dir,
            server,
            lake,
            first,
        }
    }

    /// The snapshot `name` points at, if the ref exists.
    fn head(&self, name: &str) -> Option<i64> {
        self.lake.lock().unwrap().metadata["refs"][name]["snapshot-id"].as_i64()
    }

    fn refs(&self) -> serde_json::Value {
        self.lake.lock().unwrap().metadata["refs"].clone()
    }
}

fn branch(s: &Session, name: &str) -> Vec<(i64, String)> {
    rows(
        s,
        &format!("SELECT id, name FROM lake.db.t.branch_{name} ORDER BY id"),
    )
}

fn main_rows() -> Vec<(i64, String)> {
    pairs(&[(1, "a"), (2, "b"), (3, "c")])
}

/// `sql` fails, sends no commit and moves no ref.
fn refused(t: &Table, s: &Session, sql: &str) -> KrishivError {
    let before = t.refs();
    let Err(e) = run(s, sql) else {
        panic!("{sql} succeeded")
    };
    assert_eq!(operations(&t.server), [""; 0], "{sql}");
    assert_eq!(t.refs(), before, "{sql}");
    e
}

/// The rows come from the branch and the commit goes to it: `id = 1` matches part of a file and
/// rewrites it, `id >= 3` matches no row of the branch, only one of `main`.
#[test]
fn row_level_statements_on_a_branch_leave_main_alone() {
    let t = Table::new(false);
    let main = t.head("main");
    let s = writable(&t.server);
    run(&s, "UPDATE lake.db.t.branch_b SET name = 'z' WHERE id = 1").unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(1, "z"), (2, "b")]));
    run(&s, "DELETE FROM lake.db.t.branch_b WHERE id = 1").unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(2, "b")]));
    run(&s, "DELETE FROM lake.db.t.branch_b WHERE id >= 3").unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(2, "b")]));
    assert_eq!(read_back(&s), main_rows());
    assert_eq!(t.head("main"), main);
    assert_ne!(t.head("b"), Some(t.first));
}

/// A `DELETE` of every row is committed from metadata alone, to the branch too.
#[test]
fn a_metadata_only_delete_on_a_branch_leaves_main_alone() {
    let t = Table::new(false);
    let main = t.head("main");
    let s = writable(&t.server);
    run(&s, "DELETE FROM lake.db.t.branch_b").unwrap();
    assert_eq!(operations(&t.server), ["delete"]);
    assert_eq!(branch(&s, "b"), []);
    assert_eq!(read_back(&s), main_rows());
    assert_eq!(t.head("main"), main);
}

/// The name as written qualifies a branch's columns, as Iceberg 1.12.0 on Spark has it: the name of
/// the table alone does not.
#[test]
fn a_branch_qualifies_its_columns_by_its_own_name() {
    let t = Table::new(false);
    let s = writable(&t.server);
    let first = pairs(&[(1, "a")]);
    for (from, column) in [
        ("branch_b", "branch_b"),
        ("branch_b", "t.branch_b"),
        ("branch_b", "lake.db.t.branch_b"),
        ("tag_x", "tag_x"),
        ("tag_x", "t.tag_x"),
    ] {
        let sql = format!("SELECT id, name FROM lake.db.t.{from} WHERE {column}.id = 1");
        assert_eq!(rows(&s, &sql), first, "{sql}");
    }
    for sql in [
        "SELECT t.id FROM lake.db.t.branch_b",
        "DELETE FROM lake.db.t.branch_b WHERE t.id = 1",
        "UPDATE lake.db.t.branch_b SET name = 'z' WHERE t.id = 1",
        "UPDATE lake.db.t.branch_b SET t.name = 'z'",
    ] {
        // `UNRESOLVED_COLUMN.WITH_SUGGESTION`.
        let e = refused(&t, &s, sql);
        assert_eq!(
            e.error_class().name(),
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            "{sql}"
        );
    }
    run(
        &s,
        "UPDATE lake.db.t.branch_b SET branch_b.name = 'y' WHERE branch_b.id = 1",
    )
    .unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(1, "y"), (2, "b")]));
    run(
        &s,
        "UPDATE lake.db.t.branch_b SET t.branch_b.name = 'z' WHERE id = 1",
    )
    .unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(1, "z"), (2, "b")]));
    run(&s, "DELETE FROM lake.db.t.branch_b WHERE branch_b.id = 1").unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(2, "b")]));
    assert_eq!(read_back(&s), main_rows());
}

/// The reads of the Spark runs with Iceberg 1.12.0: the same qualifiers resolve on every version.
#[test]
fn the_qualifiers_of_a_ref_are_those_of_spark() {
    let t = Table::new(false);
    let s = writable(&t.server);
    for golden in [
        include_str!("../../../../tests/fixtures/iceberg-1.12.0/ref-columns-spark-3.5.9.json"),
        include_str!("../../../../tests/fixtures/iceberg-1.12.0/ref-columns-spark-4.0.0.json"),
        include_str!("../../../../tests/fixtures/iceberg-1.12.0/ref-columns-spark-4.1.0.json"),
    ] {
        let golden: serde_json::Value = serde_json::from_str(golden).unwrap();
        let mut reads = 0;
        for case in golden["cases"].as_array().unwrap() {
            let sql = case["sql"].as_str().unwrap().replace("cat.", "lake.");
            if !sql.ends_with(" WHERE id = 1") || !sql.starts_with("SELECT") {
                continue;
            }
            reads += 1;
            let out = block_on(async { s.sql(&sql).await?.collect().await });
            if let Ok(batches) = &out {
                let ids: Vec<Vec<String>> = batches
                    .iter()
                    .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().iter())
                    .map(|id| vec![id.to_string()])
                    .collect();
                assert_eq!(serde_json::json!(ids), case["rows"], "{sql}");
            }
            let class = out.err().map(|e| e.error_class().name());
            let spark = case["error"].as_str().map(|e| {
                let (class, _) = e.trim_start_matches('[').split_once(']').unwrap();
                class
            });
            assert_eq!(class, spark, "Spark {}: {sql}", golden["spark"]);
        }
        assert_eq!(reads, 30);
    }
}

#[test]
fn merge_into_a_branch_changes_the_branch_and_never_main() {
    let t = Table::new(false);
    let main = t.head("main");
    let s = writable(&t.server);
    run(
        &s,
        "MERGE INTO lake.db.t.branch_b t USING (SELECT 1L AS id) s ON t.id = s.id \
         WHEN MATCHED THEN DELETE",
    )
    .unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(2, "b")]));
    assert_eq!(read_back(&s), main_rows());
    assert_eq!(t.head("main"), main);
}

#[test]
fn an_insert_goes_to_the_branch_its_name_gives() {
    let t = Table::new(false);
    let main = t.head("main");
    let s = writable(&t.server);
    run(&s, "INSERT INTO lake.db.t.branch_b VALUES (9L, 'n')").unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(1, "a"), (2, "b"), (9, "n")]));
    run(&s, "INSERT OVERWRITE lake.db.t.branch_b VALUES (7L, 'o')").unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(7, "o")]));
    assert_eq!(read_back(&s), main_rows());
    assert_eq!(t.head("main"), main);
}

/// The option `branch` names an existing branch or one the write makes from `main`'s head.
#[test]
fn a_dataframe_write_goes_to_the_branch_its_option_gives() {
    let t = Table::new(false);
    let main = t.head("main");
    let s = writable(&t.server);
    let row = || block_on(s.sql("SELECT 9L AS id, 'n' AS name")).unwrap();
    block_on(
        row()
            .write_to_table("lake.db.t")
            .option("branch", "b")
            .append(),
    )
    .unwrap();
    assert_eq!(branch(&s, "b"), pairs(&[(1, "a"), (2, "b"), (9, "n")]));
    block_on(
        row()
            .write_to_table("lake.db.t")
            .option("branch", "new")
            .append(),
    )
    .unwrap();
    assert_eq!(
        branch(&s, "new"),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (9, "n")])
    );
    assert_eq!(read_back(&s), main_rows());
    assert_eq!(t.head("main"), main);
}

/// A branch in the name must exist; only the option and `spark.wap.branch` make one.
#[test]
fn a_name_with_a_missing_branch_is_refused() {
    let t = Table::new(false);
    let s = writable(&t.server);
    for sql in [
        "INSERT INTO lake.db.t.branch_none VALUES (9L, 'n')",
        "DELETE FROM lake.db.t.branch_none WHERE id = 1",
        "UPDATE lake.db.t.branch_none SET name = 'z'",
    ] {
        refused(&t, &s, sql);
    }
    assert_eq!(t.head("none"), None);
}

#[test]
fn a_write_at_a_fixed_version_is_refused() {
    let t = Table::new(false);
    let s = writable(&t.server);
    let snapshot = format!("snapshot_id_{}", t.first);
    for version in ["tag_x", snapshot.as_str()] {
        for sql in [
            format!("INSERT INTO lake.db.t.{version} VALUES (9L, 'n')"),
            format!("DELETE FROM lake.db.t.{version} WHERE id = 1"),
            format!("UPDATE lake.db.t.{version} SET name = 'z'"),
        ] {
            let e = refused(&t, &s, &sql);
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivUnsupportedFeature,
                "{sql}: {e}"
            );
        }
    }
}

/// `spark.wap.branch` moves an `INSERT` only on a table with `write.wap.enabled`, and makes the
/// branch when it does not exist.
#[test]
fn an_insert_goes_to_the_wap_branch_of_a_table_that_enables_it() {
    for wap in [true, false] {
        let t = Table::new(wap);
        let main = t.head("main");
        let s = writable(&t.server);
        run(&s, "SET spark.wap.branch=audit").unwrap();
        run(&s, "INSERT INTO lake.db.t VALUES (9L, 'n')").unwrap();
        assert_eq!(t.head("audit").is_some(), wap);
        assert_eq!(t.head("main") == main, wap);
        run(&s, "RESET spark.wap.branch").unwrap();
        let mut with_row = main_rows();
        with_row.push((9, "n".to_owned()));
        if wap {
            assert_eq!(branch(&s, "audit"), with_row);
            assert_eq!(read_back(&s), main_rows());
        } else {
            assert_eq!(read_back(&s), with_row);
        }
    }
}

/// A read that selects no version follows `spark.wap.branch` when the table enables WAP and holds a ref of that
/// name (a tag counts); a version the statement names itself wins.
#[test]
fn a_read_follows_the_wap_branch_of_a_table_that_enables_it() {
    for wap in [true, false] {
        let t = Table::new(wap);
        let s = writable(&t.server);
        let b = branch(&s, "b");
        assert_ne!(b, main_rows());
        for (name, redirected) in [("b", true), ("x", true), ("missing", false)] {
            run(&s, &format!("SET spark.wap.branch={name}")).unwrap();
            let expected = if wap && redirected {
                b.clone()
            } else {
                main_rows()
            };
            assert_eq!(read_back(&s), expected, "wap {wap}, {name}");
            assert_eq!(branch(&s, "main"), main_rows(), "wap {wap}, {name}");
            let by_clause = "SELECT id, name FROM lake.db.t VERSION AS OF 'main' ORDER BY id";
            assert_eq!(rows(&s, by_clause), main_rows(), "wap {wap}, {name}");
        }
        run(&s, "RESET spark.wap.branch").unwrap();
        assert_eq!(read_back(&s), main_rows());
    }
}

/// A session reads its own audited rows: the write makes the branch, the next read follows it.
#[test]
fn a_session_reads_what_it_wrote_to_its_wap_branch() {
    let t = Table::new(true);
    let s = writable(&t.server);
    run(&s, "SET spark.wap.branch=audit").unwrap();
    assert_eq!(read_back(&s), main_rows());
    run(&s, "INSERT INTO lake.db.t VALUES (9L, 'n')").unwrap();
    let mut with_row = main_rows();
    with_row.push((9, "n".to_owned()));
    assert_eq!(read_back(&s), with_row);
    assert_eq!(branch(&s, "main"), main_rows());
}

/// A row-level statement does not write to a WAP branch yet: it is refused, never run on `main`.
#[test]
fn a_row_level_statement_with_a_wap_branch_never_runs_on_main() {
    let t = Table::new(true);
    let s = writable(&t.server);
    run(&s, "SET spark.wap.branch=audit").unwrap();
    for sql in [
        "DELETE FROM lake.db.t WHERE id = 1",
        "DELETE FROM lake.db.t",
        "UPDATE lake.db.t SET name = 'z' WHERE id = 1",
    ] {
        let e = refused(&t, &s, sql);
        assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
        assert!(e.to_string().contains("spark.wap.branch"), "{sql}: {e}");
    }
    let t = Table::new(false);
    let s = writable(&t.server);
    run(&s, "SET spark.wap.branch=audit").unwrap();
    run(&s, "DELETE FROM lake.db.t WHERE id = 1").unwrap();
    assert_eq!(read_back(&s), pairs(&[(2, "b"), (3, "c")]));
}

/// A staged write (`spark.wap.id`) is not built: refused, never committed to `main`.
#[test]
fn a_staged_write_is_refused() {
    let t = Table::new(true);
    let s = writable(&t.server);
    run(&s, "SET spark.wap.id=w1").unwrap();
    let e = refused(&t, &s, "INSERT INTO lake.db.t VALUES (9L, 'n')");
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
}

/// Allows every read and denies every write to the table `db.t`.
struct NoWriteToT;

impl AccessPolicy for NoWriteToT {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> futures::future::BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let denied = privilege == Privilege::Modify
            && matches!(securable, Securable::Table(t) if t.name == "t" && t.namespace == ["db"]);
        Box::pin(async move {
            Ok(if denied {
                AccessDecision::Deny {
                    reason: "db.t is read-only".to_owned(),
                }
            } else {
                AccessDecision::Allow
            })
        })
    }
}

/// A branch is the table to a policy: who may not write `db.t` may not write `db.t.branch_b`.
#[test]
fn a_write_to_a_branch_is_authorized_as_its_base_table() {
    let t = Table::new(false);
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(IcebergRestFactory))
        .setting("krishiv.catalog.lake.type", "iceberg-rest")
        .setting("krishiv.catalog.lake.uri", t.server.base.as_str())
        .setting("krishiv.catalog.lake.storage", "allowed-prefixes")
        .setting("krishiv.catalog.lake.option.write", "true");
    let s = Session::builder()
        .runtime(EngineRuntime::builder().catalogs(setup).build().unwrap())
        .access_policy(Arc::new(NoWriteToT))
        .build()
        .unwrap();
    for table in ["t", "t.branch_b"] {
        for sql in [
            format!("INSERT INTO lake.db.{table} VALUES (9L, 'n')"),
            format!("DELETE FROM lake.db.{table} WHERE id = 1"),
            format!("UPDATE lake.db.{table} SET name = 'z'"),
        ] {
            let e = refused(&t, &s, &sql);
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivInsufficientPermissions,
                "{sql}: {e}"
            );
        }
    }
}

/// What a check of `sql` answers, with `catalog`.`namespace` current.
fn check(s: &Session, sql: &str, catalog: &str, namespace: &str) -> StatementCheckAnswer {
    check_with(s, sql, catalog, namespace, &[])
}

/// [`check`] with the request's own `settings`.
fn check_with(
    s: &Session,
    sql: &str,
    catalog: &str,
    namespace: &str,
    settings: &[(&str, &str)],
) -> StatementCheckAnswer {
    let request = StatementCheck {
        sql: sql.to_owned(),
        catalog: catalog.to_owned(),
        namespace: namespace.to_owned(),
        settings: settings
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect(),
        ..StatementCheck::default()
    };
    let caller = Principal::new("statements", PrincipalKind::Service);
    block_on(s.check_statement(caller, request, ())).unwrap()
}

/// The writes that a complete check of `sql` lists.
fn checked_writes(s: &Session, sql: &str) -> Vec<String> {
    let a = check(s, sql, "spark_catalog", "default");
    assert!(a.complete(), "{sql}: {a:?}");
    a.objects
        .iter()
        .filter(|o| o.write)
        .map(|o| format!("{} {} {}", o.privilege, o.kind, o.name.join(".")))
        .collect()
}

/// A statement check lists the write of a branch as its run asks for it: on the table.
#[test]
fn a_check_lists_the_write_of_a_branch_on_its_base_table() {
    let t = Table::new(false);
    let s = writable(&t.server);
    for sql in [
        "INSERT INTO lake.db.t.branch_b VALUES (9L, 'n')",
        "DELETE FROM lake.db.t.branch_b WHERE id = 1",
        "UPDATE lake.db.t.branch_b SET name = 'z'",
        "MERGE INTO lake.db.t.branch_b AS t USING (SELECT 1L AS id) AS s ON t.id = s.id WHEN MATCHED THEN DELETE",
        "INSERT INTO lake.db.t VALUES (9L, 'n')",
    ] {
        assert_eq!(checked_writes(&s, sql), ["MODIFY table lake.db.t"], "{sql}");
    }
    assert_eq!(operations(&t.server), [""; 0]);
}

/// A run asks for the name as written and the folded one: where the first is a branch and the second a
/// table, a check lists both. Another spelling of one table is that table once.
#[test]
fn a_check_lists_both_objects_that_the_spellings_of_a_name_stand_for() {
    let t = Table::new(false);
    {
        let mut lake = t.lake.lock().unwrap();
        let first = lake.metadata["refs"]["b"].clone();
        lake.metadata["refs"]["B"] = first;
        lake.other = Some("/v1/namespaces/db%1Ft/tables/branch_b".to_owned());
    }
    let s = writable(&t.server);
    for sql in [
        "INSERT INTO lake.db.t.branch_B VALUES (9L, 'n')",
        "DELETE FROM lake.db.t.branch_B WHERE id = 1",
    ] {
        assert_eq!(
            checked_writes(&s, sql),
            ["MODIFY table lake.db.t", "MODIFY table lake.db.t.branch_b"],
            "{sql}"
        );
    }
    t.lake.lock().unwrap().other = Some("/v1/namespaces/db/tables/MyT".to_owned());
    for sql in [
        "INSERT INTO lake.db.MyT VALUES (9L, 'n')",
        "DELETE FROM lake.db.MyT WHERE id = 1",
    ] {
        assert_eq!(
            checked_writes(&s, sql),
            ["MODIFY table lake.db.MyT", "MODIFY table lake.db.myt"],
            "{sql}"
        );
    }
    // Two tables whose names differ in case only, both with the branch, for a session that has not seen the table `branch_b`.
    t.lake.lock().unwrap().other = Some("/v1/namespaces/db/tables/T".to_owned());
    let s = writable(&t.server);
    for sql in [
        "INSERT INTO lake.db.T.branch_b VALUES (9L, 'n')",
        "DELETE FROM lake.db.T.branch_b WHERE id = 1",
        "INSERT INTO lake.db.T VALUES (9L, 'n')",
        "DELETE FROM lake.db.T WHERE id = 1",
    ] {
        assert_eq!(
            checked_writes(&s, sql),
            ["MODIFY table lake.db.T", "MODIFY table lake.db.t"],
            "{sql}"
        );
    }
    assert_eq!(operations(&t.server), [""; 0]);
}

/// A `MERGE` source that names a file is a file to a check too, as when it runs: no catalog is asked
/// for the path, whatever object it may hold under that name.
#[test]
fn a_check_of_a_merge_from_a_file_asks_no_catalog_for_it() {
    for held in [false, true] {
        let t = Table::new(false);
        if held {
            t.lake.lock().unwrap().other =
                Some("/v1/namespaces/csv/tables/%2Fprivate%2Fdata".to_owned());
        }
        let s = writable(&t.server);
        for source in [
            "csv.`/private/data`",
            "csv.`/private/data` WITH (header = 'true')",
            "IDENTIFIER('csv.`/private/data`')",
            "IDENTIFIER('csv.`/private/data`') WITH (header = 'true')",
        ] {
            let sql = format!(
                "MERGE INTO lake.db.t AS t USING {source} AS s ON t.id = s.id WHEN MATCHED THEN DELETE"
            );
            let a = check(&s, &sql, "lake", "db");
            let codes: Vec<&str> = a.incomplete.iter().map(|r| r.code()).collect();
            assert_eq!(codes, ["PATH_READ"], "{sql}: {a:?}");
        }
        let asked = t.server.seen();
        assert!(
            asked.iter().all(|r| !r.target.contains("private")),
            "{asked:?}"
        );
    }
}

/// The run of a `MERGE` replaces the variables of its source's text once more, and a check reads the same text.
#[test]
fn a_check_of_a_merge_source_replaces_variables_as_often_as_its_run() {
    for held in ["%2Fprivate%2Fdata", "%24%7Bb%7D", "none"] {
        let t = Table::new(false);
        t.lake.lock().unwrap().other = Some(format!("/v1/namespaces/csv/tables/{held}"));
        let s = writable(&t.server);
        for source in ["csv.`${a}{b}`", "IDENTIFIER('csv.`${a}{b}`')"] {
            let sql = format!(
                "MERGE INTO lake.db.t AS t USING {source} AS s ON t.id = s.id WHEN MATCHED THEN DELETE"
            );
            let settings = [("a", "$"), ("b", "/private/data")];
            let a = check_with(&s, &sql, "lake", "db", &settings);
            let codes: Vec<&str> = a.incomplete.iter().map(|r| r.code()).collect();
            assert_eq!(codes, ["PATH_READ"], "{sql}: {a:?}");
        }
        let asked = t.server.seen();
        assert!(
            asked.iter().all(|r| !r.target.contains("/csv")),
            "{asked:?}"
        );
    }
}

/// A push stream's mark belongs to the table, not to a branch: where `spark.wap.branch` would send
/// its rows to one, the open is refused, and so is the next group of a stream opened before.
#[test]
fn push_ingest_into_a_wap_branch_is_refused() {
    let ids: arrow_array::ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![9]));
    let names: arrow_array::ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["n"]));
    let batch = arrow_array::RecordBatch::try_from_iter([("id", ids), ("name", names)]).unwrap();
    let open = |s: &Session, stream: &str| {
        let target = PushTarget {
            catalog: Some("lake".to_owned()),
            schema: Some("db".to_owned()),
            table: "t".to_owned(),
            stream: stream.to_owned(),
        };
        block_on(s.open_push(target, batch.schema(), PushStart::New))
    };
    for wap in [true, false] {
        let t = Table::new(wap);
        let s = writable(&t.server);
        let before = t.refs();
        let mut push = open(&s, "a").unwrap();
        run(&s, "SET spark.wap.branch=audit").unwrap();
        let group = futures::stream::iter([Ok((batch.clone(), 1))]);
        let pushed = block_on(push.append(group));
        drop(push);
        let opened = open(&s, "b");
        if wap {
            for e in [pushed.unwrap_err(), opened.unwrap_err()] {
                assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
                assert!(e.to_string().contains("spark.wap.branch"), "{e}");
            }
            assert_eq!(t.refs(), before);
        } else {
            assert_eq!(pushed.unwrap(), 1);
            opened.unwrap();
            assert_eq!(t.head("audit"), None);
        }
    }
}
