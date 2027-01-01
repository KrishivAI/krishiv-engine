// SPDX-License-Identifier: Apache-2.0
//! The addon's Rust side without Node: a session, a streamed query, cancel, close.

use std::collections::HashMap;

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use krishiv_common::error::KrishivError;

use crate::{NativePipelineRun, NativeQuery, NativeSession};

fn run<T>(f: impl std::future::Future<Output = T>) -> T {
    futures::executor::block_on(f)
}

fn open() -> NativeSession {
    NativeSession::build(HashMap::new()).unwrap()
}

/// Every chunk of `query` concatenated, read back as one IPC stream.
fn drain(query: &NativeQuery) -> Result<Vec<RecordBatch>, KrishivError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = run(query.step())? {
        bytes.extend(chunk);
    }
    Ok(read(&bytes))
}

fn read(bytes: &[u8]) -> Vec<RecordBatch> {
    StreamReader::try_new(bytes, None)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn a_query_streams_its_rows_as_ipc() {
    let session = open();
    let query = NativeQuery::new(
        session.session().unwrap(),
        "SELECT id, CAST(id AS STRING) AS s FROM range(5)".to_owned(),
    );
    let batches = drain(&query).unwrap();
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 5);
    assert_eq!(batches[0].schema().field(1).name(), "s");
    // After the end, `next()` keeps answering `null`.
    assert!(run(query.step()).unwrap().is_none());
}

#[test]
fn a_failure_carries_the_spark_error_class() {
    let session = open();
    let query = NativeQuery::new(
        session.session().unwrap(),
        "SELECT * FROM no_such_table".to_owned(),
    );
    let e = drain(&query).unwrap_err();
    assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND");
    let json: serde_json::Value = serde_json::from_str(&crate::error::to_json(&e)).unwrap();
    assert_eq!(json["sqlState"], "42P01");
    // A failed query is over.
    assert!(run(query.step()).unwrap().is_none());
}

#[test]
fn a_cancelled_query_rejects_with_operation_canceled() {
    let session = open();
    let query = NativeQuery::new(session.session().unwrap(), "SELECT 1".to_owned());
    query.stop();
    let e = run(query.step()).unwrap_err();
    assert_eq!(e.error_class().name(), "OPERATION_CANCELED");
    assert!(run(query.step()).unwrap().is_none());
}

#[test]
fn a_cancel_while_streaming_ends_the_stream() {
    let session = open();
    let query = NativeQuery::new(
        session.session().unwrap(),
        "SELECT id FROM range(10)".to_owned(),
    );
    // The schema chunk: the query is running.
    assert!(run(query.step()).unwrap().is_some());
    query.stop();
    let e = run(query.step()).unwrap_err();
    assert_eq!(e.error_class().name(), "OPERATION_CANCELED");
}

#[test]
fn configuration_reaches_the_session_and_close_is_final() {
    let session = NativeSession::build(HashMap::from([(
        "spark.sql.session.timeZone".to_owned(),
        "UTC".to_owned(),
    )]))
    .unwrap();
    let inner = session.session().unwrap();
    assert_eq!(
        inner.conf().get("spark.sql.session.timeZone").as_deref(),
        Some("UTC")
    );
    session.shut();
    session.shut();
    let e = session.session().unwrap_err();
    assert_eq!(e.error_class().name(), "INVALID_HANDLE.SESSION_CLOSED");
}

#[test]
fn get_conf_reads_set_values_and_defaults() {
    let session = open();
    session
        .session()
        .unwrap()
        .conf()
        .set("spark.sql.session.timeZone", "Asia/Kolkata")
        .unwrap();
    assert_eq!(
        session
            .conf_value("spark.sql.session.timeZone")
            .unwrap()
            .as_deref(),
        Some("Asia/Kolkata")
    );
    assert_eq!(
        session
            .conf_value("spark.sql.ansi.enabled")
            .unwrap()
            .as_deref(),
        Some("true")
    );
    assert_eq!(session.conf_value("my.app.flag").unwrap(), None);
    session.shut();
    let e = session.conf_value("spark.sql.ansi.enabled").unwrap_err();
    assert_eq!(e.error_class().name(), "INVALID_HANDLE.SESSION_CLOSED");
}

#[test]
fn pool_bytes_report_what_a_grouping_query_held() {
    let session = open();
    let query = NativeQuery::new(
        session.session().unwrap(),
        "SELECT id % 1000 AS k, count(*) FROM range(100000) GROUP BY 1".to_owned(),
    );
    drain(&query).unwrap();
    let (reserved, peak) = session.pool_bytes().unwrap();
    assert!(peak > 0 && peak >= reserved, "{reserved} {peak}");
    session.shut();
    let e = session.pool_bytes().unwrap_err();
    assert_eq!(e.error_class().name(), "INVALID_HANDLE.SESSION_CLOSED");
}

#[test]
fn the_handles_debug_without_their_state() {
    let session = open();
    assert_eq!(format!("{session:?}"), "NativeSession { .. }");
    let query = NativeQuery::new(session.session().unwrap(), "SELECT 1".to_owned());
    assert_eq!(format!("{query:?}"), "NativeQuery { cancelled: false, .. }");
    query.stop();
    assert_eq!(format!("{query:?}"), "NativeQuery { cancelled: true, .. }");
}

#[test]
fn the_version_is_the_crate_version() {
    assert_eq!(crate::version(), env!("CARGO_PKG_VERSION"));
}

#[test]
fn the_cancel_guard_refuses_before_and_during_the_work() {
    use crate::query::Cancel;

    let cancel = Cancel::default();
    assert_eq!(run(cancel.guard(async { Ok(3) })).unwrap(), 3);
    // Tripped while the work waits: the work is dropped.
    let during = run(async {
        let work = cancel.guard(futures::future::pending::<Result<(), KrishivError>>());
        let trip = async { cancel.trip() };
        futures::future::join(work, trip).await.0
    });
    assert_eq!(
        during.unwrap_err().error_class().name(),
        "OPERATION_CANCELED"
    );
    // Tripped by the time the work is ready: the cancel wins over the result.
    let cancel = Cancel::default();
    let raced = run(cancel.guard(async {
        cancel.trip();
        Ok(4)
    }));
    assert_eq!(
        raced.unwrap_err().error_class().name(),
        "OPERATION_CANCELED"
    );
    // Already tripped: the work never starts.
    let before = run(cancel.guard(async { Ok(()) })).unwrap_err();
    assert_eq!(before.error_class().name(), "OPERATION_CANCELED");
}

#[test]
fn an_ended_state_advances_to_nothing() {
    let session = open();
    let inner = session.session().unwrap();
    for mut state in [crate::query::State::Done, crate::query::State::Cancelled] {
        assert!(
            run(crate::query::advance(&inner, &mut state))
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn an_empty_result_still_has_its_schema_and_string_views_go_out_as_utf8() {
    let session = open();
    let query = NativeQuery::new(
        session.session().unwrap(),
        "SELECT 'x' AS s, id FROM range(3) WHERE id < 0".to_owned(),
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = run(query.step()).unwrap() {
        bytes.extend(chunk);
    }
    let reader = StreamReader::try_new(bytes.as_slice(), None).unwrap();
    let schema = reader.schema();
    assert_eq!(schema.field(0).name(), "s");
    assert_eq!(schema.field(0).data_type(), &arrow_schema::DataType::Utf8);
    assert_eq!(
        reader
            .map(Result::unwrap)
            .map(|b| b.num_rows())
            .sum::<usize>(),
        0
    );

    let query = NativeQuery::new(session.session().unwrap(), "SELECT 'x' AS s".to_owned());
    let batches = drain(&query).unwrap();
    assert_eq!(
        batches[0].schema().field(0).data_type(),
        &arrow_schema::DataType::Utf8
    );
}

/// A pipeline of one view, which needs no refresher.
fn view_request(dir: &std::path::Path, more: &str) -> String {
    format!(
        r#"{{"name": "views", "storage": "file://{}", "sql": "CREATE TEMPORARY VIEW v AS SELECT 1 AS a; CREATE MATERIALIZED VIEW total AS SELECT sum(a) AS s FROM v"{more}}}"#,
        dir.display()
    )
}

fn messages(run_: &NativePipelineRun) -> Vec<serde_json::Value> {
    let mut all = Vec::new();
    while let Some(text) = run(run_.step()).unwrap().unwrap() {
        all.push(serde_json::from_str(&text).unwrap());
    }
    all
}

#[test]
fn a_dry_run_ends_with_its_plan() {
    let session = open();
    let dir = std::env::temp_dir().join("krishiv-node-dry-run");
    let request = view_request(&dir, r#", "dryRun": true"#);
    let dry = NativePipelineRun::new(session.session().unwrap(), request);
    let all = messages(&dry);
    let last = all.last().unwrap();
    assert!(last["plan"].is_object(), "{last}");
    assert!(last["run"].is_null(), "{last}");
    assert!(run(dry.step()).unwrap().unwrap().is_none());
    let listed = run(session.call("list", "", String::new(), 0)).unwrap();
    assert_eq!(listed.unwrap(), "[]");
}

#[test]
fn a_definition_answers_its_name_and_storage() {
    let session = open();
    let dir = std::env::temp_dir().join("krishiv-node-spec");
    let spec = session.spec_of(&view_request(&dir, "")).unwrap().unwrap();
    let spec: serde_json::Value = serde_json::from_str(&spec).unwrap();
    assert_eq!(spec["name"], "views");
    assert_eq!(spec["storage"], format!("file://{}", dir.display()));
}

#[test]
fn a_bad_pipeline_request_is_an_error_as_json() {
    let session = open();
    let missing = session.spec_of(r#"{"sql": "SELECT 1"}"#).unwrap();
    let error: serde_json::Value = serde_json::from_str(&missing.unwrap_err()).unwrap();
    assert_eq!(
        error["message"],
        "Invalid pipeline request: `storage` is missing"
    );
    let bad = NativePipelineRun::new(session.session().unwrap(), "{".to_owned());
    assert!(run(bad.step()).unwrap().is_err());
    // A failure ends the run.
    assert!(run(bad.step()).unwrap().unwrap().is_none());
}

#[test]
fn a_cancelled_pipeline_run_rejects_once() {
    let session = open();
    let dir = std::env::temp_dir().join("krishiv-node-cancel");
    let cancelled = NativePipelineRun::new(session.session().unwrap(), view_request(&dir, ""));
    cancelled.stop();
    let error = run(cancelled.step()).unwrap_err();
    assert!(error.to_string().contains("OPERATION_CANCELED"), "{error}");
    assert!(run(cancelled.step()).unwrap().unwrap().is_none());
}

#[test]
fn an_unknown_pipeline_is_not_found() {
    let session = open();
    let error = run(session.call("status", "name", "nobody".to_owned(), 0)).unwrap_err();
    assert!(
        error.to_string().contains("KRISHIV_PIPELINE_NOT_FOUND"),
        "{error}"
    );
}
