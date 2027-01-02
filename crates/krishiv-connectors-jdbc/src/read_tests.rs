// SPDX-License-Identifier: Apache-2.0
//! A read against a scripted server.

use std::sync::Arc;

use arrow_array::Int32Array;
use arrow_array::cast::AsArray as _;
use arrow_array::types::Int32Type;
use arrow_schema::{DataType, Field, Schema};
use krishiv_kernels::datetime::{ZoneRef, resolve_zone};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

use super::*;
use crate::clock::SparkLine;
use crate::options::Release;
use crate::sql::Select;
use crate::url::SslMode;

struct Free;

impl Memory for Free {
    fn grow(&mut self, _: usize) -> bool {
        true
    }
}

const INT4: u32 = 23;
const TEXT: u32 = 25;
const TEXT_ARRAY: u32 = 1009;
const INTERVAL: u32 = 1186;
const INTERVAL_ARRAY: u32 = 1187;
/// What the server says it expects of every statement.
const PLAN: &[u8] = b"Seq Scan on \"x rows=9 y\"  (cost=0.00..1.05 rows=5 width=4)";
const CANCEL: u32 = 80_877_102;

/// What the server answers a `COPY` with.
#[derive(Clone, Copy)]
pub(crate) struct Script {
    pub(crate) rows: i32,
    /// Whether the `COPY` ends; without it the server stays busy.
    pub(crate) ends: bool,
}

/// What the server saw.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Seen {
    Simple(String),
    Parsed(String),
    Cancel,
}

fn frame(out: &mut Vec<u8>, kind: u8, body: &[u8]) {
    out.push(kind);
    out.extend_from_slice(&(u32::try_from(body.len()).unwrap() + 4).to_be_bytes());
    out.extend_from_slice(body);
}

fn text(body: &[u8]) -> String {
    let end = body.iter().position(|byte| *byte == 0).unwrap();
    String::from_utf8(body[..end].to_vec()).unwrap()
}

fn copy_data(script: Script, out: &mut Vec<u8>) {
    frame(out, b'H', &[1, 0, 1, 0, 1]);
    let mut data = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0".to_vec();
    for value in 0..script.rows {
        data.extend_from_slice(&1_i16.to_be_bytes());
        data.extend_from_slice(&4_i32.to_be_bytes());
        data.extend_from_slice(&value.to_be_bytes());
    }
    if script.ends {
        data.extend_from_slice(&(-1_i16).to_be_bytes());
    }
    frame(out, b'd', &data);
    if script.ends {
        frame(out, b'c', &[]);
        frame(out, b'C', b"COPY\0");
    }
}

/// One column `n` for every statement that returns rows: of `text` for a plan, of the type a
/// conversion gives, or else `int4`.
///
/// `SELECT *` from the table `"typed"` names its columns `span`, `spans`, `words` and `number`.
fn description(query: &str, out: &mut Vec<u8>) {
    frame(out, b't', &0_i16.to_be_bytes());
    if query.starts_with("SELECT * FROM \"typed\"") {
        let columns = [
            ("span", INTERVAL),
            ("spans", INTERVAL_ARRAY),
            ("words", TEXT),
            ("number", INT4),
        ];
        let mut body = i16::try_from(columns.len()).unwrap().to_be_bytes().to_vec();
        for (name, oid) in columns {
            body.extend_from_slice(name.as_bytes());
            body.extend_from_slice(&[0; 7]);
            body.extend_from_slice(&oid.to_be_bytes());
            body.extend_from_slice(&(-1_i16).to_be_bytes());
            body.extend_from_slice(&(-1_i32).to_be_bytes());
            body.extend_from_slice(&1_i16.to_be_bytes());
        }
        return frame(out, b'T', &body);
    }
    if query.contains("TO PROGRAM") {
        return frame(out, b'n', &[]);
    }
    let mut body = 1_i16.to_be_bytes().to_vec();
    body.extend_from_slice(b"n\0");
    body.extend_from_slice(&[0; 6]);
    let (oid, width) = if query.starts_with("EXPLAIN") {
        (TEXT, -1_i16)
    } else if query.contains("::text[]") {
        (TEXT_ARRAY, -1)
    } else if query.contains("format(") {
        (TEXT, -1)
    } else {
        (INT4, 4)
    };
    body.extend_from_slice(&oid.to_be_bytes());
    body.extend_from_slice(&width.to_be_bytes());
    body.extend_from_slice(&(-1_i32).to_be_bytes());
    body.extend_from_slice(&1_i16.to_be_bytes());
    frame(out, b'T', &body);
}

async fn session(mut stream: TcpStream, script: Script, seen: mpsc::UnboundedSender<Seen>) {
    let length = stream.read_u32().await.unwrap();
    let mut startup = vec![0; length as usize - 4];
    stream.read_exact(&mut startup).await.unwrap();
    if startup.starts_with(&CANCEL.to_be_bytes()) {
        seen.send(Seen::Cancel).unwrap();
        return;
    }
    let mut out = Vec::new();
    frame(&mut out, b'R', &0_u32.to_be_bytes());
    frame(&mut out, b'K', &[0; 8]);
    frame(&mut out, b'Z', b"I");
    stream.write_all(&out).await.unwrap();
    let mut query = String::new();
    let mut copying = false;
    let mut busy = false;
    let mut out = Vec::new();
    while let Ok(kind) = stream.read_u8().await {
        let length = stream.read_u32().await.unwrap();
        let mut body = vec![0; length as usize - 4];
        stream.read_exact(&mut body).await.unwrap();
        match kind {
            b'Q' => {
                seen.send(Seen::Simple(text(&body))).unwrap();
                frame(&mut out, b'C', b"OK\0");
                frame(&mut out, b'Z', b"T");
            }
            b'P' => {
                let name = body.iter().position(|byte| *byte == 0).unwrap();
                query = text(&body[name + 1..]);
                seen.send(Seen::Parsed(query.clone())).unwrap();
                frame(&mut out, b'1', &[]);
            }
            b'D' => description(&query, &mut out),
            b'B' => frame(&mut out, b'2', &[]),
            b'E' if query.starts_with("COPY") => {
                copying = true;
                copy_data(script, &mut out);
            }
            b'E' if query.starts_with("EXPLAIN") => {
                let mut row = 1_i16.to_be_bytes().to_vec();
                row.extend_from_slice(&i32::try_from(PLAN.len()).unwrap().to_be_bytes());
                row.extend_from_slice(PLAN);
                frame(&mut out, b'D', &row);
                frame(&mut out, b'C', b"EXPLAIN\0");
            }
            b'E' => frame(&mut out, b'C', b"OK\0"),
            b'C' => frame(&mut out, b'3', &[]),
            b'S' => {
                // A `COPY` that does not end has no `ReadyForQuery` yet. The `Sync` that only
                // prepared it does: without one the driver gives the rows to that request.
                if script.ends || !copying {
                    frame(&mut out, b'Z', b"T");
                }
            }
            _ => break,
        }
        if matches!(kind, b'Q' | b'S') {
            let reply = std::mem::take(&mut out);
            // A server busy in a `COPY` answers nothing that comes after it.
            if !busy {
                stream.write_all(&reply).await.unwrap();
                busy = copying && !script.ends;
            }
        }
    }
}

pub(crate) async fn server(script: Script) -> (Target, mpsc::UnboundedReceiver<Seen>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (seen, received) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(session(stream, script, seen.clone()));
        }
    });
    let target = Target {
        host: "127.0.0.1".to_owned(),
        port,
        database: None,
        user: "reader".to_owned(),
        password: None,
        settings: Vec::new(),
        ssl_mode: SslMode::Disable,
        roots: Vec::new(),
        system_roots: false,
        scram_only: false,
        max_message: 1 << 20,
        timeout: Duration::from_secs(10),
    };
    (target, received)
}

fn options(extra: &[(&str, &str)]) -> Options {
    let mut given = vec![("url", "jdbc:postgresql://host/db"), ("dbtable", "t")];
    given.extend_from_slice(extra);
    Options::parse(given, Release::V4_2).unwrap()
}

async fn start(target: &Target, options: &Options) -> Result<Rows, ReadError> {
    let mut reader = Reader::open(target, |_| true, Free).await?;
    let columns = reader.describe(options).await?;
    let read: Vec<ReadAs> = columns
        .iter()
        .map(|column| ReadAs {
            decoder: column.decoder(),
            dimensions: column.dimensions,
        })
        .collect();
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
    let statement = Statement::rows(options, &[Select::Column("n")], &[]);
    reader
        .rows(options, &statement, schema, &read, 2, 1 << 20)
        .await
}

fn utc() -> ZoneRef {
    resolve_zone("UTC").unwrap()
}

fn values(batch: &RecordBatch) -> Vec<i32> {
    let column: &Int32Array = batch.column(0).as_primitive::<Int32Type>();
    column.values().to_vec()
}

#[tokio::test]
async fn rows_arrive_in_batches_after_the_text_was_parsed_alone() {
    let (target, mut seen) = server(Script {
        rows: 3,
        ends: true,
    })
    .await;
    let zone = utc();
    let clock = Clock::new(&zone, SparkLine::V4);
    let mut rows = start(&target, &options(&[])).await.unwrap();
    let mut batches = Vec::new();
    while let Some(batch) = rows.next_batch(&clock).await.unwrap() {
        batches.push(values(&batch));
    }
    assert_eq!(batches, [vec![0, 1], vec![2]]);
    drop(rows);
    let mut got = Vec::new();
    while let Ok(event) = seen.try_recv() {
        got.push(event);
    }
    let select = "SELECT \"n\" FROM t".to_owned();
    assert_eq!(
        got,
        [
            Seen::Parsed("SELECT * FROM t\nWHERE 1=0".to_owned()),
            Seen::Simple("BEGIN".to_owned()),
            Seen::Parsed(select.clone()),
            Seen::Parsed(format!("COPY (\n{select}\n) TO STDOUT (FORMAT binary)")),
            Seen::Simple("COMMIT".to_owned()),
        ]
    );
}

async fn cancelled(seen: &mut mpsc::UnboundedReceiver<Seen>) {
    let wait = async { while seen.recv().await != Some(Seen::Cancel) {} };
    tokio::time::timeout(Duration::from_secs(10), wait)
        .await
        .expect("no cancel request");
}

#[tokio::test]
async fn a_read_dropped_early_is_cancelled_on_the_server() {
    let (target, mut seen) = server(Script {
        rows: 2,
        ends: false,
    })
    .await;
    let zone = utc();
    let clock = Clock::new(&zone, SparkLine::V4);
    let mut rows = start(&target, &options(&[])).await.unwrap();
    assert!(rows.next_batch(&clock).await.unwrap().is_some());
    drop(rows);
    cancelled(&mut seen).await;
}

#[tokio::test]
async fn the_query_timeout_stops_a_busy_server() {
    let (target, mut seen) = server(Script {
        rows: 0,
        ends: false,
    })
    .await;
    let zone = utc();
    let clock = Clock::new(&zone, SparkLine::V4);
    let mut rows = start(&target, &options(&[("queryTimeout", "1")]))
        .await
        .unwrap();
    let error = rows.next_batch(&clock).await.unwrap_err();
    assert!(matches!(error, ReadError::TimedOut(1)), "{error}");
    assert!(rows.next_batch(&clock).await.unwrap().is_none());
    // Cancelled while the caller still holds the rows.
    cancelled(&mut seen).await;
    drop(rows);
}

#[tokio::test]
async fn text_that_returns_no_rows_and_a_negative_fetch_size_are_refused() {
    let (target, _seen) = server(Script {
        rows: 0,
        ends: true,
    })
    .await;
    let program = options(&[("prepareQuery", "COPY x TO PROGRAM 'sh' ")]);
    let error = start(&target, &program).await.unwrap_err();
    assert!(matches!(error, ReadError::NotRows), "{error}");
    let error = start(&target, &options(&[("fetchsize", "-1")]))
        .await
        .unwrap_err();
    assert!(matches!(error, ReadError::FetchSize(-1)), "{error}");
}

/// A read of `t` under `guard`, with nothing asked before it.
async fn guarded(target: &Target, guard: Guard) -> Result<Rows, ReadError> {
    let read = ReadAs {
        decoder: Decoder::Int4,
        dimensions: 0,
    };
    expecting(target, guard, &options(&[]), read).await
}

/// A read of `t` whose column was described as `read` tells.
async fn expecting(
    target: &Target,
    guard: Guard,
    options: &Options,
    read: ReadAs,
) -> Result<Rows, ReadError> {
    selecting(target, guard, options, Select::Column("n"), read).await
}

/// A read of `select` from `t`, which was described as `read` tells.
async fn selecting(
    target: &Target,
    guard: Guard,
    options: &Options,
    select: Select<'_>,
    read: ReadAs,
) -> Result<Rows, ReadError> {
    let reader = Reader::open_with(target, |_| true, Free, guard).await?;
    let data_type = match read.dimensions {
        0 => read.decoder.arrow_type(false),
        dimensions => crate::array::arrow_type(read.decoder, false, dimensions),
    };
    let schema = Arc::new(Schema::new(vec![Field::new("n", data_type, true)]));
    let statement = Statement::rows(options, &[select], &[]);
    reader
        .rows(options, &statement, schema, &[read], 2, 1 << 20)
        .await
}

/// The server's column is an `int4`: as a `real` its bits would be another number.
#[tokio::test]
async fn a_column_whose_type_changed_since_it_was_described_is_not_read() {
    let (target, mut seen) = server(Script {
        rows: 1,
        ends: true,
    })
    .await;
    let lent = Guard {
        read_only: true,
        ..Guard::default()
    };
    for guard in [Guard::default(), lent] {
        for (decoder, dimensions) in [(Decoder::Float4, 0), (Decoder::Date, 0), (Decoder::Int4, 1)]
        {
            let read = ReadAs {
                decoder,
                dimensions,
            };
            let error = expecting(&target, guard, &options(&[]), read)
                .await
                .unwrap_err();
            assert!(matches!(error, ReadError::ColumnsChanged), "{error}");
        }
    }
    let copies = |event: &Seen| matches!(event, Seen::Parsed(text) if text.starts_with("COPY"));
    assert!(!all(&mut seen).iter().any(copies));
}

/// A column asked for as text is text in the answer whatever it is now: `'{a,b}'` in a `text`
/// column that was an `interval[]` would be read as an array.
#[tokio::test]
async fn a_column_read_as_text_is_checked_by_its_own_type() {
    let lent = Guard {
        read_only: true,
        ..Guard::default()
    };
    let cases = [
        (Select::ArrayText("spans"), 1, true),
        (Select::ArrayText("span"), 1, false),
        (Select::ArrayText("words"), 1, false),
        (Select::ServerText("span"), 0, true),
        (Select::ServerText("spans"), 0, false),
        (Select::ServerText("words"), 0, false),
        (Select::ServerText("number"), 0, false),
        // The column is gone: the server would take a table's name for the whole row.
        (Select::ServerText("typed"), 0, false),
    ];
    for guard in [Guard::default(), lent] {
        for (select, dimensions, same) in cases {
            let (target, mut seen) = server(Script {
                rows: 1,
                ends: true,
            })
            .await;
            let read = ReadAs {
                decoder: Decoder::ServerText,
                dimensions,
            };
            let started = selecting(
                &target,
                guard,
                &options(&[("dbtable", "\"typed\"")]),
                select,
                read,
            )
            .await;
            match started {
                Ok(_) => assert!(same, "{select:?}"),
                Err(ReadError::ColumnsChanged) => assert!(!same, "{select:?}"),
                Err(error) => panic!("{select:?}: {error}"),
            }
            let copied = all(&mut seen)
                .iter()
                .any(|event| matches!(event, Seen::Parsed(text) if text.starts_with("COPY")));
            assert_eq!(copied, same, "{select:?}");
        }
    }
}

#[test]
fn only_a_lent_session_refuses_another_precision() {
    let numeric = |precision, scale| Decoder::Numeric { precision, scale };
    assert!(readable(numeric(10, 2), numeric(12, 4), false));
    assert!(!readable(numeric(10, 2), numeric(12, 4), true));
    assert!(readable(numeric(10, 2), numeric(10, 2), true));
    assert!(!readable(numeric(10, 2), Decoder::Float8, false));
    assert!(!readable(Decoder::ServerText, Decoder::Text, true));
    assert!(!readable(Decoder::Timestamp, Decoder::TimestampTz, false));
}

#[tokio::test]
async fn a_session_with_limits_runs_no_statement_of_the_caller_before_them() {
    let (target, mut seen) = server(Script {
        rows: 1,
        ends: true,
    })
    .await;
    let options = options(&[("sessionInitStatement", "DELETE FROM t")]);
    let read = ReadAs {
        decoder: Decoder::Int4,
        dimensions: 0,
    };
    for guard in [
        Guard {
            read_only: true,
            ..Guard::default()
        },
        Guard {
            statement_timeout: Some(Duration::from_secs(1)),
            ..Guard::default()
        },
    ] {
        let error = expecting(&target, guard, &options, read).await.unwrap_err();
        assert!(matches!(error, ReadError::InitStatement), "{error}");
    }
    // A reader that is dropped sends a cancel request, in its own time; no statement was sent.
    assert_eq!(statements(&mut seen), []);
    // Without limits it runs first, outside the transaction, as Spark's does.
    drop(
        expecting(&target, Guard::default(), &options, read)
            .await
            .unwrap(),
    );
    let got = statements(&mut seen);
    assert_eq!(
        got[..2],
        [
            Seen::Parsed("DELETE FROM t".to_owned()),
            Seen::Simple("BEGIN".to_owned())
        ]
    );
}

/// What the server was asked to run, without the cancel requests.
fn statements(seen: &mut mpsc::UnboundedReceiver<Seen>) -> Vec<Seen> {
    let mut seen = all(seen);
    seen.retain(|s| *s != Seen::Cancel);
    seen
}

fn all(seen: &mut mpsc::UnboundedReceiver<Seen>) -> Vec<Seen> {
    std::iter::from_fn(|| seen.try_recv().ok()).collect()
}

#[tokio::test]
async fn a_guarded_read_tells_the_server_its_limits_before_it_reads() {
    let (target, mut seen) = server(Script {
        rows: 1,
        ends: true,
    })
    .await;
    let guard = Guard {
        read_only: true,
        statement_timeout: Some(Duration::from_millis(1500)),
        max_estimated_rows: Some(5),
        until: None,
    };
    let zone = utc();
    let clock = Clock::new(&zone, SparkLine::V4);
    let mut rows = guarded(&target, guard).await.unwrap();
    assert_eq!(
        values(&rows.next_batch(&clock).await.unwrap().unwrap()),
        [0]
    );
    let select = "SELECT \"n\" FROM t".to_owned();
    let mut got = all(&mut seen);
    got.truncate(4);
    assert_eq!(
        got,
        [
            Seen::Simple("BEGIN READ ONLY; SET LOCAL statement_timeout = 1500".to_owned()),
            Seen::Parsed(select.clone()),
            Seen::Parsed(format!("EXPLAIN {select}")),
            Seen::Parsed(format!("COPY (\n{select}\n) TO STDOUT (FORMAT binary)")),
        ]
    );
}

#[tokio::test]
async fn a_read_the_server_expects_too_many_rows_of_never_starts() {
    let (target, mut seen) = server(Script {
        rows: 1,
        ends: true,
    })
    .await;
    let guard = Guard {
        max_estimated_rows: Some(4),
        ..Guard::default()
    };
    let error = guarded(&target, guard).await.unwrap_err();
    assert!(
        matches!(
            error,
            ReadError::TooManyRows {
                estimated: 5,
                limit: 4
            }
        ),
        "{error}"
    );
    let copies = |event: &Seen| matches!(event, Seen::Parsed(text) if text.starts_with("COPY"));
    assert!(!all(&mut seen).iter().any(copies));
}

#[tokio::test]
async fn a_session_ends_when_its_time_is_over() {
    let (target, mut seen) = server(Script {
        rows: 0,
        ends: false,
    })
    .await;
    let guard = Guard {
        until: Some(Instant::now() + Duration::from_millis(500)),
        ..Guard::default()
    };
    let zone = utc();
    let clock = Clock::new(&zone, SparkLine::V4);
    let mut rows = guarded(&target, guard).await.unwrap();
    let error = rows.next_batch(&clock).await.unwrap_err();
    assert!(matches!(error, ReadError::Expired), "{error}");
    cancelled(&mut seen).await;
    // Too late even to connect.
    let error = guarded(&target, guard).await.unwrap_err();
    assert!(matches!(error, ReadError::Expired), "{error}");
}

#[test]
fn the_estimate_is_the_last_number_of_rows_a_plan_line_names() {
    let line = std::str::from_utf8(PLAN).unwrap();
    assert_eq!(planned_rows(line), Some(5));
    assert_eq!(planned_rows(""), None);
    assert_eq!(
        planned_rows("Result  (cost=0.00..0.01 rows=x width=0)"),
        None
    );
}

/// A server that answers the sign-in with an error of this SQLSTATE.
async fn refusing(state: &'static str) -> Target {
    let (target, _seen) = server(Script {
        rows: 0,
        ends: true,
    })
    .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let length = stream.read_u32().await.unwrap();
        let mut startup = vec![0; length as usize - 4];
        stream.read_exact(&mut startup).await.unwrap();
        let mut out = Vec::new();
        let body = format!("SFATAL\0VFATAL\0C{state}\0Mrole reader is not welcome\0\0");
        frame(&mut out, b'E', body.as_bytes());
        stream.write_all(&out).await.unwrap();
    });
    Target { port, ..target }
}

#[tokio::test]
async fn a_failure_has_one_fixed_word_and_the_servers_sqlstate() {
    for (state, reason) in [
        ("28P01", "auth_failed"),
        ("28000", "auth_failed"),
        ("3D000", "database_missing"),
        ("42501", "permission_denied"),
        ("53300", "server_error"),
    ] {
        let target = refusing(state).await;
        let error = guarded(&target, Guard::default()).await.unwrap_err();
        assert_eq!(
            (error.reason(), error.sqlstate()),
            (reason, Some(state)),
            "{error}"
        );
    }
    let target = refusing("53300").await;
    let error = Reader::open(&target, |_| false, Free).await.unwrap_err();
    assert_eq!((error.reason(), error.sqlstate()), ("egress_refused", None));
    let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = free.local_addr().unwrap().port();
    drop(free);
    let closed = Target { port, ..target };
    let error = guarded(&closed, Guard::default()).await.unwrap_err();
    assert_eq!((error.reason(), error.sqlstate()), ("tcp_refused", None));
    assert_eq!(ReadError::NotRows.reason(), "server_error");
}
