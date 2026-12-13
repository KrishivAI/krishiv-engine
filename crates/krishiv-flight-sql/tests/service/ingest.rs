// SPDX-License-Identifier: Apache-2.0
//! `DoPut(CommandStatementIngest)` end to end: bulk loads into temporary and permanent tables.

use arrow_array::{Int64Array, StringArray};
use arrow_flight::FlightData;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::sql::{
    CommandStatementIngest, DoPutUpdateResult, TableDefinitionOptions, TableExistsOption,
    TableNotExistOption,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use super::*;

fn command(
    table: &str,
    temporary: bool,
    missing: TableNotExistOption,
    exists: TableExistsOption,
) -> CommandStatementIngest {
    CommandStatementIngest {
        table_definition_options: Some(TableDefinitionOptions {
            if_not_exist: missing.into(),
            if_exists: exists.into(),
        }),
        table: table.to_owned(),
        temporary,
        ..CommandStatementIngest::default()
    }
}

/// ADBC's modes.
fn create(table: &str, temporary: bool) -> CommandStatementIngest {
    command(
        table,
        temporary,
        TableNotExistOption::Create,
        TableExistsOption::Fail,
    )
}

fn append(table: &str, temporary: bool) -> CommandStatementIngest {
    command(
        table,
        temporary,
        TableNotExistOption::Fail,
        TableExistsOption::Append,
    )
}

/// ADBC's `create_append`: a table that is absent is created, one that exists is added to.
fn create_append(table: &str, temporary: bool) -> CommandStatementIngest {
    command(
        table,
        temporary,
        TableNotExistOption::Create,
        TableExistsOption::Append,
    )
}

fn replace(table: &str, temporary: bool) -> CommandStatementIngest {
    command(
        table,
        temporary,
        TableNotExistOption::Create,
        TableExistsOption::Replace,
    )
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
    ]))
}

fn batch(from: i64, rows: i64) -> RecordBatch {
    let n: Int64Array = (from..from + rows).map(Some).collect();
    let s: StringArray = (from..from + rows)
        .map(|i| Some(format!("row {i}")))
        .collect();
    RecordBatch::try_new(schema(), vec![Arc::new(n), Arc::new(s)]).expect("batch")
}

/// Sends `command` with `batches` of `schema`: the record count and the session id set.
async fn load(
    h: &mut Harness,
    token: &str,
    cookie: Option<&str>,
    command: &CommandStatementIngest,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
) -> Result<(i64, Option<String>), Status> {
    load_with(&mut h.client, token, cookie, command, schema, batches).await
}

async fn load_with(
    client: &mut FlightServiceClient<Channel>,
    token: &str,
    cookie: Option<&str>,
    command: &CommandStatementIngest,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
) -> Result<(i64, Option<String>), Status> {
    let data: Vec<_> = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .with_flight_descriptor(Some(FlightDescriptor::new_cmd(
            command.as_any().encode_to_vec(),
        )))
        .build(futures::stream::iter(batches.into_iter().map(Ok)))
        .try_collect()
        .await
        .expect("encode");
    let response = client
        .do_put(authed(futures::stream::iter(data), token, cookie))
        .await?;
    let id = set_cookie(response.metadata());
    let results: Vec<_> = response.into_inner().try_collect().await?;
    let result = DoPutUpdateResult::decode(results[0].app_metadata.as_ref()).expect("result");
    Ok((result.record_count, id))
}

/// The rows of `table` as `(n, s)`, in order of `n`.
async fn read(h: &mut Harness, cookie: Option<&str>, table: &str) -> Vec<(i64, String)> {
    let sql = format!("SELECT n, s FROM {table} ORDER BY n");
    let (info, set) = info(h, OPS, cookie, &sql).await.expect("info");
    let cookie = set.as_deref().or(cookie).map(str::to_owned);
    let batches = fetch(h, OPS, cookie.as_deref(), ticket(&info))
        .await
        .expect("fetch");
    let mut out = Vec::new();
    for b in &batches {
        let n = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("BIGINT");
        let s = b
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("STRING");
        out.extend((0..b.num_rows()).map(|i| (n.value(i), s.value(i).to_owned())));
    }
    out
}

fn expected(rows: std::ops::Range<i64>) -> Vec<(i64, String)> {
    rows.map(|i| (i, format!("row {i}"))).collect()
}

async fn with_grants() -> (Harness, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let setup = Setup {
        factory: Some(grant_sessions(dir.path())),
        ..Setup::default()
    };
    (start_with(FlightSqlConfig::default(), setup).await, dir)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_permanent_table_is_created_appended_to_and_replaced() {
    let (mut h, _dir) = with_grants().await;
    let (count, cookie) = load(
        &mut h,
        OPS,
        None,
        &create("loaded", false),
        schema(),
        vec![batch(0, 3), batch(3, 2)],
    )
    .await
    .expect("create");
    assert_eq!(count, 5);
    assert_eq!(cookie, None, "a permanent load leaves no session state");
    assert_eq!(read(&mut h, None, "loaded").await, expected(0..5));

    let e = load(
        &mut h,
        OPS,
        None,
        &create("loaded", false),
        schema(),
        vec![batch(0, 1)],
    )
    .await
    .expect_err("it exists");
    assert!(
        e.message().contains("TABLE_OR_VIEW_ALREADY_EXISTS"),
        "{e:?}"
    );
    let (count, _) = load(
        &mut h,
        OPS,
        None,
        &append("loaded", false),
        schema(),
        vec![batch(5, 2)],
    )
    .await
    .expect("append");
    assert_eq!(count, 2);
    assert_eq!(read(&mut h, None, "loaded").await, expected(0..7));

    let (count, _) = load(
        &mut h,
        OPS,
        None,
        &replace("loaded", false),
        schema(),
        vec![batch(9, 1)],
    )
    .await
    .expect("replace");
    assert_eq!(count, 1);
    assert_eq!(read(&mut h, None, "loaded").await, expected(9..10));

    // `create_append` creates an absent table, then adds to it.
    for (from, rows, want) in [(0, 2, 0..2), (2, 3, 0..5)] {
        let (count, _) = load(
            &mut h,
            OPS,
            None,
            &create_append("either", false),
            schema(),
            vec![batch(from, rows)],
        )
        .await
        .expect("create_append");
        assert_eq!(count, rows);
        assert_eq!(read(&mut h, None, "either").await, expected(want));
    }

    let e = load(
        &mut h,
        OPS,
        None,
        &append("absent", false),
        schema(),
        vec![batch(0, 1)],
    )
    .await
    .expect_err("no table");
    assert!(e.message().contains("TABLE_OR_VIEW_NOT_FOUND"), "{e:?}");
    // Columns that do not fit the table are refused and nothing is added.
    let other = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
    let rows = RecordBatch::try_new(
        Arc::clone(&other),
        vec![Arc::new(Int64Array::from(vec![1]))],
    )
    .expect("batch");
    let e = load(
        &mut h,
        OPS,
        None,
        &append("loaded", false),
        other,
        vec![rows],
    )
    .await
    .expect_err("other columns");
    assert!(e.message().contains("INCOMPATIBLE_DATA_FOR_TABLE"), "{e:?}");
    assert_eq!(read(&mut h, None, "loaded").await, expected(9..10));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_temporary_table_lives_in_its_session() {
    let mut h = start(FlightSqlConfig::default()).await;
    let (count, cookie) = load(
        &mut h,
        OPS,
        None,
        &create("tmp", true),
        schema(),
        vec![batch(0, 3)],
    )
    .await
    .expect("create");
    assert_eq!(count, 3);
    let cookie = cookie.expect("the table is session state");
    assert_eq!(read(&mut h, Some(&cookie), "tmp").await, expected(0..3));
    let c = Some(cookie.as_str());
    load(
        &mut h,
        OPS,
        c,
        &append("tmp", true),
        schema(),
        vec![batch(3, 2)],
    )
    .await
    .expect("append");
    assert_eq!(read(&mut h, c, "tmp").await, expected(0..5));
    load(
        &mut h,
        OPS,
        c,
        &replace("tmp", true),
        schema(),
        vec![batch(7, 1)],
    )
    .await
    .expect("replace");
    assert_eq!(read(&mut h, c, "tmp").await, expected(7..8));
    // A table with no rows keeps its columns.
    let (count, _) = load(&mut h, OPS, c, &create("none", true), schema(), Vec::new())
        .await
        .expect("empty");
    assert_eq!(count, 0);
    assert_eq!(read(&mut h, c, "none").await, expected(0..0));
}

/// Two appends of one session at once both land.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_appends_to_a_temporary_table_keep_every_row() {
    let mut h = start(FlightSqlConfig::default()).await;
    let (_, cookie) = load(
        &mut h,
        OPS,
        None,
        &create("tmp", true),
        schema(),
        vec![batch(0, 1)],
    )
    .await
    .expect("create");
    let cookie = cookie.expect("session state");
    let (mut a, mut b) = (h.client.clone(), h.client.clone());
    let c = Some(cookie.as_str());
    let command = append("tmp", true);
    let (x, y) = tokio::join!(
        load_with(&mut a, OPS, c, &command, schema(), vec![batch(1, 4)]),
        load_with(&mut b, OPS, c, &command, schema(), vec![batch(5, 4)]),
    );
    x.expect("first append");
    y.expect("second append");
    assert_eq!(read(&mut h, c, "tmp").await, expected(0..9));
}

/// Many batches pass through a session whose memory pool is far smaller than the data.
#[tokio::test(flavor = "multi_thread")]
async fn a_load_larger_than_the_sessions_memory_spills() {
    let base = Session::builder()
        .config("krishiv.session.memoryLimit", "32m")
        .build()
        .expect("session");
    let setup = Setup {
        base: Some(base),
        ..Setup::default()
    };
    let mut h = start_with(FlightSqlConfig::default(), setup).await;
    let batches: Vec<_> = (0..400).map(|i| batch(i * 8192, 8192)).collect();
    let (count, cookie) = load(&mut h, OPS, None, &create("big", true), schema(), batches)
        .await
        .expect("load");
    assert_eq!(count, 400 * 8192);
    let cookie = cookie.expect("cookie");
    let (info, _) = info(
        &mut h,
        OPS,
        Some(&cookie),
        "SELECT count(*), sum(n) FROM big",
    )
    .await
    .expect("info");
    let out = fetch(&mut h, OPS, Some(&cookie), ticket(&info))
        .await
        .expect("fetch");
    let value = |c: usize| {
        out[0]
            .column(c)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("BIGINT")
            .value(0)
    };
    let rows = 400 * 8192;
    assert_eq!((value(0), value(1)), (rows, rows * (rows - 1) / 2));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_load_needs_a_credential_and_the_right_to_write() {
    let (mut h, _dir) = with_grants().await;
    let data = vec![super::updates::put_of(&create("t", false))];
    let e = h
        .client
        .do_put(Request::new(futures::stream::iter(data)))
        .await
        .expect_err("no token");
    assert_eq!(e.code(), Code::Unauthenticated, "{e:?}");
    load(
        &mut h,
        OPS,
        None,
        &create("owned", false),
        schema(),
        vec![batch(0, 1)],
    )
    .await
    .expect("the admin loads");
    for command in [
        create("theirs", false),
        create_append("theirs", false),
        create_append("owned", false),
        append("owned", false),
        replace("owned", false),
    ] {
        let e = load(&mut h, OTHER, None, &command, schema(), vec![batch(0, 1)])
            .await
            .expect_err("no grant");
        assert_eq!(e.code(), Code::PermissionDenied, "{e:?}");
    }
    assert_eq!(read(&mut h, None, "owned").await, expected(0..1));
}

#[tokio::test(flavor = "multi_thread")]
async fn what_a_load_cannot_honour_is_refused_by_name() {
    let mut h = start(FlightSqlConfig::default()).await;
    let mut in_transaction = create("t", true);
    in_transaction.transaction_id = Some(vec![1].into());
    let mut with_option = create("t", true);
    with_option
        .options
        .insert("compression".to_owned(), "zstd".to_owned());
    let mut qualified = create("t", true);
    qualified.schema = Some("default".to_owned());
    for (command, named) in [
        (in_transaction, "transaction"),
        (with_option, "compression"),
        (qualified, "temporary table in a catalog or database"),
    ] {
        let e = load(&mut h, OPS, None, &command, schema(), vec![batch(0, 1)])
            .await
            .expect_err(named);
        assert!(e.message().contains(named), "{e:?}");
    }
    for (missing, exists) in [
        (TableNotExistOption::Unspecified, TableExistsOption::Fail),
        (TableNotExistOption::Create, TableExistsOption::Unspecified),
    ] {
        let command = command("t", true, missing, exists);
        let e = load(&mut h, OPS, None, &command, schema(), Vec::new())
            .await
            .expect_err("unspecified");
        assert_eq!(e.code(), Code::InvalidArgument, "{e:?}");
    }
}

/// zstd-compressed IPC bodies, as a client may ask its encoder for.
fn zstd() -> arrow_ipc::writer::IpcWriteOptions {
    arrow_ipc::writer::IpcWriteOptions::default()
        .try_with_compression(Some(arrow_ipc::CompressionType::ZSTD))
        .expect("zstd")
}

/// The `DoPut` messages of `command` with `batches`, encoded with `options`.
async fn put_of(
    command: &CommandStatementIngest,
    options: arrow_ipc::writer::IpcWriteOptions,
    batches: Vec<RecordBatch>,
) -> Vec<FlightData> {
    FlightDataEncoderBuilder::new()
        .with_options(options)
        .with_schema(schema())
        .with_flight_descriptor(Some(FlightDescriptor::new_cmd(
            command.as_any().encode_to_vec(),
        )))
        .build(futures::stream::iter(batches.into_iter().map(Ok)))
        .try_collect()
        .await
        .expect("encode")
}

/// Sends `request` to `DoPut` and reads its answer.
async fn put(
    h: &mut Harness,
    request: Request<futures::stream::Iter<std::vec::IntoIter<FlightData>>>,
) -> Result<Vec<arrow_flight::PutResult>, Status> {
    h.client
        .do_put(request)
        .await?
        .into_inner()
        .try_collect()
        .await
}

/// A compressed batch declares its decoded size, which the decoder would allocate: it is refused
/// before any decoder sees it (0.3.2 release security review, finding 1), and nothing is loaded.
#[tokio::test(flavor = "multi_thread")]
async fn a_compressed_load_is_refused() {
    let (mut h, _dir) = with_grants().await;
    let data = put_of(&create("packed", false), zstd(), vec![batch(0, 1000)]).await;
    assert!(data.len() > 1, "a schema message and a batch");
    let e = put(&mut h, authed(futures::stream::iter(data), OPS, None))
        .await
        .expect_err("a compressed body");
    assert_eq!(e.code(), Code::InvalidArgument, "{e:?}");
    assert!(e.message().contains("compressed"), "{e:?}");
    let e = load(
        &mut h,
        OPS,
        None,
        &append("packed", false),
        schema(),
        vec![batch(0, 1)],
    )
    .await
    .expect_err("the refused load created no table");
    assert!(e.message().contains("TABLE_OR_VIEW_NOT_FOUND"), "{e:?}");
}

/// The access checks come before any batch is decoded: a batch whose body is not IPC is never
/// read when the caller may not write, or its session is read-only.
#[tokio::test(flavor = "multi_thread")]
async fn access_is_checked_before_a_batch_is_decoded() {
    let (mut h, _dir) = with_grants().await;
    let broken = |mut data: Vec<FlightData>| {
        data.last_mut().expect("a batch").data_body = Default::default();
        futures::stream::iter(data)
    };
    let uncompressed = arrow_ipc::writer::IpcWriteOptions::default;

    let data = put_of(
        &create("theirs", false),
        uncompressed(),
        vec![batch(0, 100)],
    )
    .await;
    let e = put(&mut h, authed(broken(data), OTHER, None))
        .await
        .expect_err("no grant");
    assert_eq!(e.code(), Code::PermissionDenied, "{e:?}");

    let data = put_of(&create("t", true), uncompressed(), vec![batch(0, 100)]).await;
    let mut request = authed(broken(data), OPS, None);
    request
        .metadata_mut()
        .insert("x-krishiv-read-only", "true".parse().expect("header"));
    let e = put(&mut h, request).await.expect_err("read-only");
    assert_eq!(
        e.metadata()
            .get("x-krishiv-error-class")
            .and_then(|v| v.to_str().ok()),
        Some("KRISHIV_MCP_STATEMENT_NOT_ALLOWED"),
        "{e:?}"
    );

    // The same stream from a caller who may write is read, and fails as not IPC.
    let data = put_of(&create("mine", false), uncompressed(), vec![batch(0, 100)]).await;
    let e = put(&mut h, authed(broken(data), OPS, None))
        .await
        .expect_err("a broken body");
    assert_eq!(e.code(), Code::InvalidArgument, "{e:?}");
}
