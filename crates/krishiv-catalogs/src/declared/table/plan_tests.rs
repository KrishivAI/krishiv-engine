// SPDX-License-Identifier: Apache-2.0
//! Reads of a declared REST table whose catalog plans its scans: the catalog is in this process, the table is a real
//! one on local disk, and its manifests are deleted so that only the catalog's plan can name its files.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use serde_json::{Value, json};

use super::super::super::read_tests::{rows, session};
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};

const TABLE: &str = "/v1/namespaces/db/tables/t";
const OFFERED: [&str; 5] = [
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan",
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}",
    "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}",
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks",
];

/// `db.t` with rows 1 and 2 in one file and row 3 in another, and no manifest left.
fn table(dir: &Path) -> (WrittenTable, Vec<Value>) {
    let table = write_table(dir).unwrap();
    let root = dir.join("db/t");
    let mut manifests = 0;
    for entry in std::fs::read_dir(root.join("metadata")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "avro") {
            std::fs::remove_file(path).unwrap();
            manifests += 1;
        }
    }
    assert!(manifests > 0, "the table had no manifest to delete");
    let mut files: Vec<_> = std::fs::read_dir(root.join("data"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    files.sort();
    assert_eq!(files.len(), 2);
    let tasks = files
        .iter()
        .zip([2, 1])
        .map(|(path, rows)| {
            let name = path.file_name().unwrap().to_str().unwrap();
            json!({"data-file": {
                "spec-id": 0, "partition": [], "content": "data", "file-format": "parquet",
                "file-path": format!("{}/data/{name}", table.location),
                "file-size-in-bytes": std::fs::metadata(path).unwrap().len(),
                "record-count": rows,
            }})
        })
        .collect();
    (table, tasks)
}

/// A catalog that offers planning, answers `loadTable` with `table` and every other table request with `answer`.
fn catalog(
    table: &WrittenTable,
    mut answer: impl FnMut(&Seen) -> Reply + Send + 'static,
) -> Server {
    let load = json!({
        "metadata-location": table.metadata_location,
        "metadata": table.metadata,
        "config": {"scan-planning-mode": "server"},
    })
    .to_string();
    let config = json!({"defaults": {}, "overrides": {}, "endpoints": OFFERED}).to_string();
    serve(
        move |r| match r.target.split('?').next().unwrap_or_default() {
            "/v1/config" => Reply::Json(200, config.clone()),
            TABLE => Reply::Json(200, load.clone()),
            t if t.starts_with(TABLE) => answer(r),
            _ => Reply::Json(
                404,
                r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#
                    .into(),
            ),
        },
    )
}

fn ok(body: &Value) -> Reply {
    Reply::Json(200, body.to_string())
}

/// The requests below the table as `METHOD tail`.
fn calls(server: &Server) -> Vec<String> {
    server
        .seen()
        .iter()
        .filter_map(|s| {
            let tail = s.target.strip_prefix(TABLE)?.strip_prefix('/')?;
            Some(format!("{} {tail}", s.method))
        })
        .collect()
}

fn named(rows: &[(i64, &str)]) -> Vec<(i64, String)> {
    rows.iter().map(|(i, n)| (*i, (*n).to_owned())).collect()
}

#[test]
fn a_planned_table_reads_the_files_of_the_plan() {
    let dir = tempfile::tempdir().unwrap();
    let (table, tasks) = table(dir.path());
    let snapshot = table.snapshots[1];
    let plan = json!({"status": "completed", "file-scan-tasks": tasks});
    let server = catalog(&table, move |_| ok(&plan));
    let s = session(&server, None);
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t WHERE id > 1"),
        named(&[(2, "b"), (3, "c")]),
        "the engine applies the filter itself"
    );
    let seen = server.seen();
    let plan = seen.iter().find(|r| r.target.ends_with("/plan")).unwrap();
    let body: Value = serde_json::from_str(&plan.body).unwrap();
    assert_eq!(body["snapshot-id"], json!(snapshot));
    assert_eq!(body["use-snapshot-schema"], json!(false));
    assert!(body.get("filter").is_none() && body.get("select").is_none());
}

#[test]
fn a_submitted_plan_is_polled_and_its_tasks_fetched() {
    let dir = tempfile::tempdir().unwrap();
    let (table, tasks) = table(dir.path());
    let polls = AtomicUsize::new(0);
    let server = catalog(&table, move |r| {
        if r.method == "POST" && r.target.ends_with("/plan") {
            ok(&json!({"status": "submitted", "plan-id": "p1"}))
        } else if r.target.ends_with("/plan/p1") {
            if polls.fetch_add(1, Ordering::Relaxed) == 0 {
                ok(&json!({"status": "submitted", "plan-id": "p1"}))
            } else {
                ok(
                    &json!({"status": "completed", "plan-tasks": ["a"], "file-scan-tasks": [tasks[0]]}),
                )
            }
        } else {
            ok(&json!({"file-scan-tasks": [tasks[1]]}))
        }
    });
    let s = session(&server, None);
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t"),
        named(&[(1, "a"), (2, "b"), (3, "c")])
    );
    let calls = calls(&server);
    assert_eq!(calls[..3], ["POST plan", "GET plan/p1", "GET plan/p1"]);
    assert!(calls.contains(&"POST tasks".to_owned()), "{calls:?}");
}

#[test]
fn a_failed_plan_fails_the_read() {
    let dir = tempfile::tempdir().unwrap();
    let (table, _) = table(dir.path());
    let server = catalog(&table, |_| {
        ok(&json!({
            "status": "failed",
            "error": {"message": "secret text", "type": "X", "code": 500},
        }))
    });
    let s = session(&server, None);
    let e =
        block_on(async { s.sql("SELECT id FROM lake.db.t").await?.collect().await }).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure, "{e}");
    assert!(e.to_string().contains("`lake`"), "{e}");
}

/// The answers of the tasks never come: the plan is cancelled when the read is dropped.
#[test]
fn a_dropped_read_cancels_its_plan() {
    let dir = tempfile::tempdir().unwrap();
    let (table, _) = table(dir.path());
    let server = catalog(&table, |r| {
        if r.target.ends_with("/plan") {
            ok(&json!({"status": "submitted", "plan-id": "p1"}))
        } else if r.method == "DELETE" {
            Reply::Json(204, String::new())
        } else {
            ok(&json!({"status": "submitted", "plan-id": "p1"}))
        }
    });
    let s = session(&server, None);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let read = async { s.sql("SELECT id FROM lake.db.t").await?.collect().await };
        let ended = tokio::time::timeout(Duration::from_secs(2), read).await;
        assert!(ended.is_err(), "the plan never completes");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while !calls(&server).contains(&"DELETE plan/p1".to_owned()) {
            assert!(tokio::time::Instant::now() < deadline, "not cancelled");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
}

#[test]
fn a_write_to_a_planned_table_is_refused_before_a_request_for_a_plan() {
    let dir = tempfile::tempdir().unwrap();
    let (table, _) = table(dir.path());
    let server = catalog(&table, |_| panic!("no planning call"));
    let s = session(&server, None);
    let sql = "INSERT INTO lake.db.t VALUES (4, 'd')";
    block_on(async { s.sql(sql).await?.collect().await }).unwrap_err();
    assert!(calls(&server).is_empty());
}
