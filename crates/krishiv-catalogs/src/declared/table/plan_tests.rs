// SPDX-License-Identifier: Apache-2.0
//! Reads of a declared REST table whose catalog plans its scans: the catalog is in this process, the table is a real
//! one on local disk, and its manifests are deleted so that only the catalog's plan can name its files.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_connectors_iceberg::testing::{WrittenTable, storage_registrations, write_table};
use krishiv_session::catalog_decl::DeclMode;
use serde_json::{Value, json};

use super::super::super::read_tests::{rows, session, session_under, session_with};
use super::super::super::vended_read_tests::{self, WRITER, ids, s3_table, signed_with, vended};
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};
use crate::s3_test_server::{S3Server, serve_s3};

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
fn catalog(table: &WrittenTable, answer: impl FnMut(&Seen) -> Reply + Send + 'static) -> Server {
    let config = json!({"scan-planning-mode": "server"});
    catalog_with(table, &config, answer)
}

/// [`catalog`] with the `config` of its `loadTable` answers.
fn catalog_with(
    table: &WrittenTable,
    table_config: &Value,
    answer: impl FnMut(&Seen) -> Reply + Send + 'static,
) -> Server {
    let load = json!({
        "metadata-location": table.metadata_location,
        "metadata": table.metadata,
        "config": table_config,
    });
    catalog_loading(&load, answer)
}

/// [`catalog`] with its whole `loadTable` answer.
fn catalog_loading(
    load: &Value,
    mut answer: impl FnMut(&Seen) -> Reply + Send + 'static,
) -> Server {
    let load = load.to_string();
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
    assert_eq!(body["use-snapshot-schema"], json!(true));
    let sent = body["filter"].to_string();
    assert!(
        sent.contains(r#""type":"gt""#) && sent.contains(r#""term":"id""#),
        "{sent}"
    );
    assert_eq!(body["select"], json!(["id", "name"]));
}

/// The bodies of the plan requests.
fn plan_bodies(server: &Server) -> Vec<Value> {
    let seen = server.seen();
    let plans = seen.iter().filter(|r| r.target.ends_with("/plan"));
    plans
        .map(|r| serde_json::from_str(&r.body).unwrap())
        .collect()
}

/// A column only the filter reads is in `select`, and what the catalog's language cannot say is not sent.
#[test]
fn the_request_names_every_column_read_and_only_the_filter_it_can_say() {
    let dir = tempfile::tempdir().unwrap();
    let (table, tasks) = table(dir.path());
    let plan = json!({"status": "completed", "file-scan-tasks": tasks});
    let server = catalog(&table, move |_| ok(&plan));
    let s = session(&server, None);
    assert_eq!(
        rows(
            &s,
            "SELECT id, 'x' FROM lake.db.t WHERE name < 'c' AND length(name) + id = 3"
        ),
        named(&[(2, "x")])
    );
    let bodies = plan_bodies(&server);
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0]["select"], json!(["id", "name"]));
    let sent = bodies[0]["filter"].to_string();
    assert!(
        sent.contains(r#""value":"c""#) && !sent.contains('3'),
        "{sent}"
    );
}

/// A catalog that lists fewer files because of the filter gives the same rows.
#[test]
fn a_file_the_catalog_leaves_out_is_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let (table, tasks) = table(dir.path());
    let plan = json!({"status": "completed", "file-scan-tasks": [tasks[1]]});
    let server = catalog(&table, move |_| ok(&plan));
    let s = session(&server, None);
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t WHERE id = 3"),
        named(&[(3, "c")])
    );
}

/// `EXPLAIN` asks the catalog for nothing and shows what a run would send; each run asks again.
#[test]
fn explain_asks_for_no_plan_and_each_run_asks_for_one() {
    let dir = tempfile::tempdir().unwrap();
    let (table, tasks) = table(dir.path());
    let plan = json!({"status": "completed", "file-scan-tasks": tasks});
    let server = catalog(&table, move |_| ok(&plan));
    let s = session(&server, None);
    let text = block_on(async {
        let batches = s
            .sql("EXPLAIN SELECT id FROM lake.db.t WHERE id > 1")
            .await?
            .collect()
            .await?;
        Ok::<_, krishiv_common::error::KrishivError>(format!("{batches:?}"))
    })
    .unwrap();
    assert!(
        text.contains("PlannedBy: catalog, CatalogFilter: "),
        "{text}"
    );
    assert!(calls(&server).is_empty(), "{:?}", calls(&server));
    let frame = block_on(s.sql("SELECT id FROM lake.db.t WHERE id > 1")).unwrap();
    for _ in 0..2 {
        block_on(frame.collect()).unwrap();
    }
    assert_eq!(plan_bodies(&server).len(), 2);
}

/// A run leaves no storage registration behind, however often one query runs. The count is the process's, so
/// the test measures in a process of its own: other tests of this one register and release meanwhile.
#[test]
fn repeated_runs_keep_no_storage_registration() {
    const RUNS: usize = 40;
    const ALONE: &str = "KRISHIV_TEST_REGISTRATIONS_ALONE";
    if std::env::var_os(ALONE).is_none() {
        let (_, module) = module_path!().split_once("::").unwrap();
        let name = format!("{module}::repeated_runs_keep_no_storage_registration");
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--nocapture"])
            .env(ALONE, "1")
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && text.contains("1 passed"),
            "{text}\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let (table, tasks) = table(dir.path());
    let plan = json!({"status": "completed", "file-scan-tasks": tasks});
    let server = catalog(&table, move |_| ok(&plan));
    let s = session(&server, None);
    let frame = block_on(s.sql("SELECT id FROM lake.db.t WHERE id > 1")).unwrap();
    block_on(frame.collect()).unwrap();
    let before = storage_registrations();
    for _ in 0..RUNS {
        block_on(frame.collect()).unwrap();
    }
    let after = storage_registrations();
    assert_eq!(plan_bodies(&server).len(), RUNS + 1);
    assert_eq!(after, before);
}

/// The plan names whole files: the engine applies the row filter to the rows read from them.
#[test]
fn a_planned_table_applies_its_read_restrictions() {
    let dir = tempfile::tempdir().unwrap();
    let (table, tasks) = table(dir.path());
    let filter = json!({"type": "gt", "left": {"type": "reference", "id": 1}, "right": 1});
    let load = json!({
        "metadata-location": table.metadata_location,
        "metadata": table.metadata,
        "config": {"scan-planning-mode": "server"},
        "read-restrictions": {"required-row-filter": filter},
    });
    let plan = json!({"status": "completed", "file-scan-tasks": tasks});
    let server = catalog_loading(&load, move |_| ok(&plan));
    let s = session(&server, None);
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t"),
        named(&[(2, "b"), (3, "c")])
    );
    assert_eq!(calls(&server), ["POST plan"]);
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
    assert!(!e.to_string().contains("secret text"), "{e}");
}

/// A plan cannot name a file outside what the catalog's location rule allows, a delete file included.
#[test]
fn a_planned_file_at_a_refused_location_fails_the_read() {
    let dir = tempfile::tempdir().unwrap();
    let (table, tasks) = table(dir.path());
    let outside = "http://169.254.169.254/latest/x.parquet";
    let mut data = tasks.clone();
    data[1]["data-file"]["file-path"] = json!(outside);
    let mut deleted = tasks;
    deleted[0]["delete-file-references"] = json!([0]);
    let delete = json!({
        "spec-id": 0, "partition": [], "content": "position-deletes", "file-format": "parquet",
        "file-path": outside, "file-size-in-bytes": 10, "record-count": 1,
    });
    for plan in [
        json!({"status": "completed", "file-scan-tasks": data}),
        json!({"status": "completed", "file-scan-tasks": deleted, "delete-files": [delete]}),
    ] {
        let server = catalog(&table, move |_| ok(&plan));
        let s = session(&server, None);
        let e = block_on(async { s.sql("SELECT id FROM lake.db.t").await?.collect().await })
            .unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCatalogLocationRefused,
            "{e}"
        );
    }
}

/// The `token` of the `loadTable` config authorizes the planning requests; refused once, it is not sent again.
#[test]
fn a_tables_own_token_authorizes_its_planning() {
    let dir = tempfile::tempdir().unwrap();
    let (table, tasks) = table(dir.path());
    let config = json!({"scan-planning-mode": "server", "token": "table-token"});
    let server = catalog_with(&table, &config, move |r| {
        if r.target.ends_with("/plan") {
            ok(&json!({"status": "submitted", "plan-id": "p1"}))
        } else if r.header("authorization") == Some("Bearer table-token") {
            Reply::Json(401, "{}".into())
        } else if r.target.ends_with("/plan/p1") {
            ok(&json!({"status": "completed", "plan-tasks": ["a"], "file-scan-tasks": [tasks[0]]}))
        } else {
            ok(&json!({"file-scan-tasks": [tasks[1]]}))
        }
    });
    let s = session(&server, None);
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t"),
        named(&[(1, "a"), (2, "b"), (3, "c")])
    );
    let sent: Vec<(String, bool)> = server
        .seen()
        .iter()
        .filter_map(|r| {
            let tail = r.target.strip_prefix(TABLE)?.strip_prefix('/')?;
            let own = r.header("authorization") == Some("Bearer table-token");
            Some((tail.to_owned(), own))
        })
        .collect();
    let expected = [
        ("plan", true),
        ("plan/p1", true),
        ("plan/p1", false),
        ("tasks", false),
    ];
    assert_eq!(sent, expected.map(|(t, own)| (t.to_owned(), own)));
}

/// Every privilege allowed; `t` only without the rows its filter hides.
struct HidesARow;

impl krishiv_session::AccessPolicy for HidesARow {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_session::Principal,
        securable: &'a krishiv_session::Securable,
        _: krishiv_session::Privilege,
    ) -> krishiv_plan::analyzer::BoxFuture<
        'a,
        Result<krishiv_session::AccessDecision, krishiv_common::error::KrishivError>,
    > {
        use krishiv_session::{AccessDecision, Securable};
        let decision = match securable {
            Securable::Table(t) if t.name == "t" => {
                let hides = krishiv_sql::parse_and_lower_named_expression(
                    "name <> 'b'",
                    &krishiv_sql::ParserOptions::default(),
                    krishiv_plan::SourceId(0),
                );
                AccessDecision::AllowWith(krishiv_plan::analyzer::RowColumnPolicy {
                    row_filter: Some(hides.unwrap()),
                    column_masks: std::collections::BTreeMap::new(),
                })
            }
            _ => AccessDecision::Allow,
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// The catalog learns neither a policy's filter nor, over one, the query's: which files it then leaves out could
/// show what the policy hides.
#[test]
fn no_filter_is_sent_for_a_table_with_a_row_policy() {
    let dir = tempfile::tempdir().unwrap();
    let (table, tasks) = table(dir.path());
    let plan = json!({"status": "completed", "file-scan-tasks": tasks});
    let server = catalog(&table, move |_| ok(&plan));
    let pairs = [
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.storage", "allowed-prefixes"),
    ];
    let policy = std::sync::Arc::new(HidesARow);
    let s = session_under(Some(policy), DeclMode::Embedded, &pairs, &[]);
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t WHERE id > 1"),
        named(&[(3, "c")])
    );
    let bodies = plan_bodies(&server);
    assert_eq!(bodies.len(), 1);
    assert!(bodies[0].get("filter").is_none(), "{}", bodies[0]);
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

/// On a catalog that takes writes, so that the refusal is the planned table's and not the read-only catalog's.
#[test]
fn a_change_of_a_planned_table_is_refused_before_a_request_for_a_plan() {
    let dir = tempfile::tempdir().unwrap();
    let (table, _) = table(dir.path());
    let server = catalog(&table, |r| {
        panic!("no request below the table: {} {}", r.method, r.target)
    });
    let s = session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[],
    );
    for sql in [
        "INSERT INTO lake.db.t VALUES (4, 'd')",
        "ALTER TABLE lake.db.t CREATE TAG t1",
        "CALL lake.system.rewrite_manifests('db.t')",
        "DELETE FROM lake.db.t WHERE id = 1",
    ] {
        let e = block_on(async { s.sql(sql).await?.collect().await }).unwrap_err();
        assert!(
            e.to_string().contains("whose scans the catalog plans"),
            "{sql}: {e}"
        );
    }
    assert!(calls(&server).is_empty(), "{:?}", calls(&server));
}

#[test]
fn a_time_travelled_read_asks_for_its_snapshot_and_schema() {
    let dir = tempfile::tempdir().unwrap();
    let (table, tasks) = table(dir.path());
    let first = table.snapshots[0];
    let plan = json!({"status": "completed", "file-scan-tasks": [tasks[0]]});
    let server = catalog(&table, move |_| ok(&plan));
    let s = session(&server, None);
    let sql = format!("SELECT id, name FROM lake.db.t VERSION AS OF {first}");
    assert_eq!(rows(&s, &sql), named(&[(1, "a"), (2, "b")]));
    let seen = server.seen();
    let plan = seen.iter().find(|r| r.target.ends_with("/plan")).unwrap();
    let body: Value = serde_json::from_str(&plan.body).unwrap();
    assert_eq!(body["snapshot-id"], json!(first));
    assert_eq!(body["use-snapshot-schema"], json!(true));
}

const HOUR: Duration = Duration::from_secs(3600);

/// `db.t` on `s3` and the plan tasks of its two data files.
fn s3_planned(s3: &S3Server) -> (WrittenTable, Vec<Value>) {
    let table = s3_table(s3);
    let files: Vec<String> = s3
        .objects()
        .into_iter()
        .filter(|o| o.ends_with(".parquet"))
        .collect();
    assert_eq!(files.len(), 2, "{files:?}");
    let tasks = files
        .iter()
        .zip([2, 1])
        .map(|(object, rows)| {
            json!({"data-file": {
                "spec-id": 0, "partition": [], "content": "data", "file-format": "parquet",
                "file-path": format!("s3://{object}"),
                "file-size-in-bytes": s3.size(object).unwrap(),
                "record-count": rows,
            }})
        })
        .collect();
    (table, tasks)
}

/// A catalog that vends `AKIATABLEKEY` for the table, answers a plan with `plan`, and `credentials` with
/// `AKIARENEWEDKEY` for the plan `p1` and `AKIAOTHERKEY` for anything else.
fn vending_catalog(table: &WrittenTable, plan: Value) -> Server {
    let credential = |key: &str| -> Value {
        serde_json::from_str(&vended("s3://bucket/wh", key, HOUR)).unwrap()
    };
    let load = json!({
        "metadata-location": table.metadata_location,
        "metadata": table.metadata,
        "config": {"scan-planning-mode": "server"},
        "storage-credentials": [credential("AKIATABLEKEY")],
    });
    let renewed = json!({"storage-credentials": [credential("AKIARENEWEDKEY")]});
    let other = json!({"storage-credentials": [credential("AKIAOTHERKEY")]});
    let mut offered = OFFERED.to_vec();
    offered.push("GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials");
    let config = json!({"defaults": {}, "overrides": {}, "endpoints": offered});
    serve(move |r| {
        let (at, query) = r.target.split_once('?').unwrap_or((&r.target, ""));
        match at.strip_prefix(TABLE) {
            Some("") => ok(&load),
            Some("/plan") => ok(&plan),
            Some("/credentials") if query.contains("planId=p1") => ok(&renewed),
            Some("/credentials") => ok(&other),
            _ if at == "/v1/config" => ok(&config),
            _ => Reply::Json(404, "{}".into()),
        }
    })
}

/// The keys that signed the storage requests of one read of a table whose plan brought `credentials`, and the
/// catalog that planned it.
fn keys_of_a_read(credentials: &[String]) -> (std::collections::BTreeSet<Option<String>>, Server) {
    let s3 = serve_s3();
    let (table, tasks) = s3_planned(&s3);
    let mut plan = json!({"status": "completed", "plan-id": "p1", "file-scan-tasks": tasks});
    if !credentials.is_empty() {
        let list: Vec<Value> = credentials
            .iter()
            .map(|c| serde_json::from_str(c).unwrap())
            .collect();
        plan["storage-credentials"] = Value::Array(list);
    }
    let server = vending_catalog(&table, plan);
    let s = vended_read_tests::session(&server, &s3);
    s3.deny(WRITER);
    s3.clear_seen();
    assert_eq!(ids(&s), vec![1, 2, 3]);
    (s3.key_ids(), server)
}

/// The credentials of a plan open its files; the table's own are not used beside them.
#[test]
fn a_plans_credentials_sign_its_reads() {
    let (keys, _) = keys_of_a_read(&[vended("s3://bucket/wh", "AKIAPLANKEY", HOUR)]);
    assert_eq!(keys, signed_with(&["AKIAPLANKEY"]));
}

#[test]
fn a_plan_without_credentials_is_read_with_the_tables() {
    let (keys, server) = keys_of_a_read(&[]);
    assert_eq!(keys, signed_with(&["AKIATABLEKEY"]));
    assert_eq!(calls(&server), ["POST plan"]);
}

/// Credentials that are used up when the plan arrives are renewed for that plan, never by the table's.
#[test]
fn a_plans_expired_credentials_are_renewed_for_the_plan() {
    let (keys, server) = keys_of_a_read(&[vended("s3://bucket/wh", "AKIAPLANKEY", Duration::ZERO)]);
    assert_eq!(keys, signed_with(&["AKIARENEWEDKEY"]));
    let renewals: Vec<String> = calls(&server)
        .into_iter()
        .filter(|c| c.contains("credentials"))
        .collect();
    assert!(!renewals.is_empty());
    assert!(
        renewals.iter().all(|c| c.contains("planId=p1")),
        "{renewals:?}"
    );
}
