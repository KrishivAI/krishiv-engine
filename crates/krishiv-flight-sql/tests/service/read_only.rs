// SPDX-License-Identifier: Apache-2.0
//! ON-E1 over Flight SQL: the read-only header `x-krishiv-read-only: true` reaches Flight SQL
//! through Connect's shared auth layer, so a Flight session opened with it only reads. Statements
//! (`GetFlightInfo`), updates (`DoPut`) and prepared statements are refused with
//! `KRISHIV_MCP_STATEMENT_NOT_ALLOWED`, each `SetSessionOptions` setting with a classless `ERROR` (its `catalog` and
//! `schema`, the session's own position, are taken), and a session cookie keeps the read-only and the writable
//! session apart in both directions (review of 1b89271d7, finding 1).

use arrow_flight::sql::{
    ActionCreatePreparedStatementRequest, ActionCreatePreparedStatementResult, Any,
    CommandGetSqlInfo, CommandPreparedStatementUpdate, CommandStatementUpdate, DoPutUpdateResult,
};

use krishiv_flight_sql::session_options::{
    ErrorValue, GET_SESSION_OPTIONS, GetSessionOptionsResult, OptionValue, SET_SESSION_OPTIONS,
    SetSessionOptionsRequest, SetSessionOptionsResult,
};

use super::session_options::text;
use super::updates::put_of;
use super::*;

const REFUSED: &str = "KRISHIV_MCP_STATEMENT_NOT_ALLOWED";
const HEADER: &str = "x-krishiv-read-only";

/// The class a refusal names.
fn class_of(e: &Status) -> &str {
    e.metadata()
        .get("x-krishiv-error-class")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
}

/// [`authed`] as the operator `ops`, asking for a read-only session when `read_only`.
fn asked<T>(message: T, cookie: Option<&str>, read_only: bool) -> Request<T> {
    let mut r = authed(message, OPS, cookie);
    if read_only {
        r.metadata_mut()
            .insert(HEADER, "true".parse().expect("header"));
    }
    r
}

/// `GetFlightInfo(CommandStatementQuery{sql})`: the info and the session id set.
async fn statement(
    h: &mut Harness,
    cookie: Option<&str>,
    read_only: bool,
    sql: &str,
) -> Result<(FlightInfo, Option<String>), Status> {
    let cmd = CommandStatementQuery {
        query: sql.to_owned(),
        transaction_id: None,
    };
    let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
    let response = h
        .client
        .get_flight_info(asked(descriptor, cookie, read_only))
        .await?;
    let id = set_cookie(response.metadata());
    Ok((response.into_inner(), id))
}

/// `DoPut(CommandStatementUpdate{sql})`: the record count and the session id set.
async fn update(
    h: &mut Harness,
    cookie: Option<&str>,
    read_only: bool,
    sql: &str,
) -> Result<(i64, Option<String>), Status> {
    let cmd = CommandStatementUpdate {
        query: sql.to_owned(),
        transaction_id: None,
    };
    let request = asked(futures::stream::iter([put_of(&cmd)]), cookie, read_only);
    let response = h.client.do_put(request).await?;
    let id = set_cookie(response.metadata());
    let results: Vec<_> = response.into_inner().try_collect().await?;
    let result = DoPutUpdateResult::decode(results[0].app_metadata.as_ref()).expect("result");
    Ok((result.record_count, id))
}

fn refused<T: std::fmt::Debug>(result: Result<T, Status>, what: &str) {
    match result {
        Ok(v) => panic!("{what}: a read-only session ran it: {v:?}"),
        Err(status) => assert_eq!(class_of(&status), REFUSED, "{what}: {status:?}"),
    }
}

/// The writes of the ON-E1 row, sent every way a Flight client sends a statement.
const WRITES: [&str; 6] = [
    "CREATE TABLE t (x INT)",
    "INSERT INTO t VALUES (1)",
    "CREATE TEMPORARY VIEW v AS SELECT 1 AS x",
    "SET spark.sql.shuffle.partitions=7",
    "CACHE TABLE c AS SELECT 1",
    "CREATE TEMPORARY FUNCTION f() RETURNS INT RETURN 1",
];

#[tokio::test(flavor = "multi_thread")]
async fn a_read_passes_and_every_write_is_refused() {
    let mut h = start(FlightSqlConfig::default()).await;
    // Calling a function still runs; only registering one is refused (`WRITES`).
    statement(&mut h, None, true, "SELECT abs(-1), upper('a')")
        .await
        .expect("a function call");
    let (info, cookie) = statement(&mut h, None, true, "SELECT * FROM range(3)")
        .await
        .expect("a read");
    let cookie = cookie.expect("a session cookie");
    let stream = h
        .client
        .do_get(asked(ticket(&info), Some(&cookie), true))
        .await
        .expect("fetch")
        .into_inner()
        .map_err(|s| FlightError::Tonic(Box::new(s)));
    let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(stream)
        .try_collect()
        .await
        .expect("batches");
    assert_eq!(rows(&batches), 3);
    for sql in WRITES {
        refused(update(&mut h, Some(&cookie), true, sql).await, sql);
        refused(statement(&mut h, Some(&cookie), true, sql).await, sql);
        refused(update(&mut h, None, true, sql).await, sql);
    }
    // Nothing the refused statements would have made exists in the session.
    let missing = statement(&mut h, Some(&cookie), true, "SELECT * FROM v")
        .await
        .expect_err("the refused view exists");
    assert_eq!(class_of(&missing), "TABLE_OR_VIEW_NOT_FOUND", "{missing:?}");
}

/// `GetSqlInfo(FLIGHT_SQL_SERVER_READ_ONLY)` as `ops`, with the read-only header when `read_only`:
/// the boolean the server reports.
async fn reports_read_only(h: &mut Harness, read_only: bool) -> bool {
    use arrow_array::{Array, BooleanArray, UnionArray};
    let cmd = CommandGetSqlInfo { info: vec![3] };
    let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
    let info = h
        .client
        .get_flight_info(asked(descriptor, None, read_only))
        .await
        .expect("info")
        .into_inner();
    let stream = h
        .client
        .do_get(asked(ticket(&info), None, read_only))
        .await
        .expect("fetch")
        .into_inner()
        .map_err(|s| FlightError::Tonic(Box::new(s)));
    let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(stream)
        .try_collect()
        .await
        .expect("batches");
    assert_eq!(rows(&batches), 1);
    let union = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<UnionArray>()
        .expect("a union");
    let value = union.value(0);
    value
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("a boolean")
        .value(0)
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_info_says_read_only_for_a_read_only_session_only() {
    let mut h = start(FlightSqlConfig::default()).await;
    assert!(reports_read_only(&mut h, true).await, "read-only session");
    assert!(!reports_read_only(&mut h, false).await, "writable session");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_path_read_is_refused() {
    let mut h = start(FlightSqlConfig::default()).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let sql = format!("SELECT * FROM parquet.`{}`", dir.path().display());
    refused(statement(&mut h, None, true, &sql).await, "a read by path");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_write_is_refused() {
    let mut h = start(FlightSqlConfig::default()).await;
    for sql in WRITES {
        let request = ActionCreatePreparedStatementRequest {
            query: sql.to_owned(),
            transaction_id: None,
        };
        let action = Action::new("CreatePreparedStatement", request.as_any().encode_to_vec());
        let created = match h.client.do_action(asked(action, None, true)).await {
            Ok(response) => response.into_inner().try_collect::<Vec<_>>().await,
            Err(status) => Err(status),
        };
        // Creating classifies the statement; whether it refuses there or at the run, the write
        // never runs in the read-only session.
        let results = match created {
            Err(status) => {
                assert_eq!(class_of(&status), REFUSED, "{sql} at create: {status:?}");
                continue;
            }
            Ok(results) => results,
        };
        let any = Any::decode(results[0].body.as_ref()).expect("Any");
        let handle = any
            .unpack::<ActionCreatePreparedStatementResult>()
            .expect("unpack")
            .expect("a create result")
            .prepared_statement_handle;
        let cmd = CommandPreparedStatementUpdate {
            prepared_statement_handle: handle,
        };
        // In its own session the run is refused; the same caller without the header is another
        // owner, to whom the handle is unknown, so it never runs the write in a writable session.
        for (read_only, class) in [
            (true, REFUSED),
            (false, "INVALID_HANDLE.OPERATION_NOT_FOUND"),
        ] {
            let request = asked(futures::stream::iter([put_of(&cmd)]), None, read_only);
            let run = match h.client.do_put(request).await {
                Ok(response) => response.into_inner().try_collect::<Vec<_>>().await,
                Err(status) => Err(status),
            };
            let status = run.expect_err(sql);
            assert_eq!(
                class_of(&status),
                class,
                "{sql}, read-only {read_only}: {status:?}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn set_session_options_changes_only_the_position() {
    // `grant_sessions` is a factory that ignores the caller's read-only flag: the manager must
    // still give the read-only caller a read-only session.
    let wh = tempfile::tempdir().expect("tempdir");
    let mut h = start_with(
        FlightSqlConfig::default(),
        Setup {
            factory: Some(grant_sessions(wh.path())),
            ..Setup::default()
        },
    )
    .await;
    // A schema that exists, so a refusal is the read-only session's, not a missing name's.
    statement(&mut h, None, false, "CREATE DATABASE other_db")
        .await
        .expect("a writable session makes the schema");
    let (_, cookie) = statement(&mut h, None, true, "SELECT 1")
        .await
        .expect("a read");
    let cookie = cookie.expect("a session cookie");
    // `catalog` and `schema` take their own path (`set_current_catalog` / `set_current_database`),
    // not `authorize_set_key`'s: the session's own position, which a read-only session may change.
    let names = ["spark.sql.shuffle.partitions", "schema", "catalog"];
    let request = SetSessionOptionsRequest {
        session_options: [
            (names[0].to_owned(), text("7")),
            (names[1].to_owned(), text("other_db")),
            (names[2].to_owned(), text("spark_catalog")),
        ]
        .into_iter()
        .collect(),
    };
    // Control: a writable session takes the same request (`catalog` is already `spark_catalog`, the
    // one catalog there is), so an error the read-only session reports is its refusal.
    let action = Action::new(SET_SESSION_OPTIONS, request.encode_to_vec());
    let results: Vec<_> = h
        .client
        .do_action(asked(action, None, false))
        .await
        .expect("a writable set")
        .into_inner()
        .try_collect()
        .await
        .expect("results");
    let result = SetSessionOptionsResult::decode(results[0].body.as_ref()).expect("result");
    assert!(
        result.errors.is_empty(),
        "a writable session refused: {:?}",
        result.errors
    );
    let before = session_options(&mut h, &cookie).await;
    let action = Action::new(SET_SESSION_OPTIONS, request.encode_to_vec());
    // The call succeeds, as the protocol says; the setting is refused with a classless `ERROR`
    // (the class is in the audit record), not `INVALID_VALUE`: the value is valid.
    let results: Vec<_> = h
        .client
        .do_action(asked(action, Some(&cookie), true))
        .await
        .expect("the call succeeds")
        .into_inner()
        .try_collect()
        .await
        .expect("results");
    let result = SetSessionOptionsResult::decode(results[0].body.as_ref()).expect("result");
    assert_eq!(
        result
            .errors
            .iter()
            .map(|(name, e)| (name.as_str(), e.value))
            .collect::<Vec<_>>(),
        [(names[0], ErrorValue::Error as i32)],
        "{:?}",
        result.errors
    );
    let after = session_options(&mut h, &cookie).await;
    assert_eq!(
        after.get(names[0]),
        before.get(names[0]),
        "the setting changed (absent stays absent)"
    );
    let at = |options: &std::collections::HashMap<String, Option<OptionValue>>| {
        options.get("schema").cloned().flatten()
    };
    assert_eq!(
        at(&before),
        Some(OptionValue::StringValue("default".to_owned()))
    );
    assert_eq!(
        at(&after),
        Some(OptionValue::StringValue("other_db".to_owned()))
    );
}

/// The read-only session `cookie`'s options, by name (`None`: shown without a value).
async fn session_options(
    h: &mut Harness,
    cookie: &str,
) -> std::collections::HashMap<String, Option<OptionValue>> {
    let action = Action::new(GET_SESSION_OPTIONS, Vec::new());
    let response = h
        .client
        .do_action(asked(action, Some(cookie), true))
        .await
        .expect("get options");
    let results: Vec<_> = response.into_inner().try_collect().await.expect("results");
    GetSessionOptionsResult::decode(results[0].body.as_ref())
        .expect("result")
        .session_options
        .into_iter()
        .map(|(name, v)| (name, v.option_value))
        .collect()
}

/// A cookie names a session of one owner; the read-only flag is part of the owner, so the same
/// cookie with and without the header reaches two sessions, never the other's.
#[tokio::test(flavor = "multi_thread")]
async fn a_cookie_never_crosses_between_read_only_and_writable() {
    let mut h = start(FlightSqlConfig::default()).await;
    // Writable first: its view is not in a read-only session presented with its cookie.
    let (_, writable) = update(
        &mut h,
        None,
        false,
        "CREATE TEMPORARY VIEW mine AS SELECT 1 AS x",
    )
    .await
    .expect("the writable session makes a view");
    let writable = writable.expect("a cookie");
    let e = statement(&mut h, Some(&writable), true, "SELECT * FROM mine")
        .await
        .expect_err("the read-only call reached the writable session");
    assert_eq!(class_of(&e), "TABLE_OR_VIEW_NOT_FOUND", "{e:?}");
    // Read-only first: the same cookie without the header is not that session, so it writes in a
    // session of its own and the read-only one stays without the view.
    let (_, read_only) = statement(&mut h, None, true, "SELECT 1")
        .await
        .expect("a read");
    let read_only = read_only.expect("a cookie");
    let (_, other) = update(
        &mut h,
        Some(&read_only),
        false,
        "CREATE TEMPORARY VIEW theirs AS SELECT 1 AS x",
    )
    .await
    .expect("a writable call is not refused as read-only");
    assert_ne!(
        other.as_deref(),
        Some(read_only.as_str()),
        "the same session"
    );
    let e = statement(&mut h, Some(&read_only), true, "SELECT * FROM theirs")
        .await
        .expect_err("the read-only session has the writable call's view");
    assert_eq!(class_of(&e), "TABLE_OR_VIEW_NOT_FOUND", "{e:?}");
}

/// The read-only confirmation in `metadata` (`applied`), if any.
fn confirmed(metadata: &tonic::metadata::MetadataMap) -> Option<&str> {
    metadata.get(HEADER).and_then(|v| v.to_str().ok())
}

/// Every Flight SQL response to a read-only request confirms it (`x-krishiv-read-only: applied`,
/// set by Connect's shared auth layer): a statement's info, its fetch and a refusal; a request
/// without the header gets none.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_response_confirms_the_header_was_applied() {
    let mut h = start(FlightSqlConfig::default()).await;
    let cmd = CommandStatementQuery {
        query: "SELECT * FROM range(3)".to_owned(),
        transaction_id: None,
    };
    let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
    let response = h
        .client
        .get_flight_info(asked(descriptor.clone(), None, true))
        .await
        .expect("a read");
    assert_eq!(confirmed(response.metadata()), Some("applied"));
    let cookie = set_cookie(response.metadata()).expect("a session cookie");
    let fetch = h
        .client
        .do_get(asked(ticket(&response.into_inner()), Some(&cookie), true))
        .await
        .expect("fetch");
    assert_eq!(confirmed(fetch.metadata()), Some("applied"));
    let refusal = update(&mut h, Some(&cookie), true, WRITES[0])
        .await
        .expect_err("a write");
    assert_eq!(class_of(&refusal), REFUSED);
    assert_eq!(confirmed(refusal.metadata()), Some("applied"));
    let writable = h
        .client
        .get_flight_info(asked(descriptor, None, false))
        .await
        .expect("a read");
    assert_eq!(confirmed(writable.metadata()), None);
}
