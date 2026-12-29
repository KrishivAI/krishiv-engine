// SPDX-License-Identifier: Apache-2.0
//! The Rust ingest client against a server, with connections that break on the way.

use std::net::SocketAddr;

use arrow_schema::{Field, Schema, SchemaRef};
use krishiv_flight_sql::{IngestOptions, IngestStream, PushLimits};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;

use super::push_ingest::{count, values, with_table};
use super::*;

/// A TCP proxy in front of the server whose connections a test breaks.
struct Proxy {
    addr: SocketAddr,
    /// Whether what the server says is thrown away.
    mute: watch::Sender<bool>,
    /// Ends every connection open at a change.
    cut: watch::Sender<()>,
}

impl Proxy {
    async fn start(server: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (mute, muted) = watch::channel(false);
        let (cut, cuts) = watch::channel(());
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let mut cuts = cuts.clone();
                cuts.mark_unchanged();
                let pipe = pipe(client, server, muted.clone());
                tokio::spawn(async move {
                    tokio::select! {
                        () = pipe => {}
                        _ = cuts.changed() => {}
                    }
                });
            }
        });
        Self { addr, mute, cut }
    }

    async fn channel(&self) -> Channel {
        Channel::from_shared(format!("http://{}", self.addr))
            .expect("uri")
            .connect()
            .await
            .expect("connect")
    }

    fn cut(&self) {
        self.cut.send_replace(());
    }
}

/// Copies both ways until one side ends. A connection that lost bytes to `muted` stays silent: what
/// follows a gap would be no HTTP/2.
async fn pipe(client: TcpStream, server: SocketAddr, muted: watch::Receiver<bool>) {
    let Ok(server) = TcpStream::connect(server).await else {
        return;
    };
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    let requests = async {
        let _ = tokio::io::copy(&mut from_client, &mut to_server).await;
    };
    let answers = async {
        let mut buffer = vec![0; 16 << 10];
        let mut silent = false;
        while let Ok(n @ 1..) = from_server.read(&mut buffer).await {
            silent |= *muted.borrow();
            if !silent && to_client.write_all(&buffer[..n]).await.is_err() {
                return;
            }
        }
    };
    tokio::select! {
        () = requests => {}
        () = answers => {}
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "n",
        arrow_schema::DataType::Int64,
        true,
    )]))
}

/// The rows numbered `from..=to`; the producer's offset of a row is its number.
fn numbered(from: i64, to: i64) -> RecordBatch {
    let n: Int64Array = (from..=to).map(Some).collect();
    RecordBatch::try_new(schema(), vec![Arc::new(n)]).expect("batch")
}

fn options() -> IngestOptions {
    let mut options = IngestOptions::new("t", "s");
    options.token = Some(OPS.to_owned());
    options.linger = Some(Duration::from_secs(1));
    options
}

/// Fails a test that hangs instead of waiting for the runner's limit.
async fn soon<T>(work: impl Future<Output = T>) -> T {
    timeout(Duration::from_secs(60), work)
        .await
        .expect("still waiting after 60 s")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_producer_that_starts_again_goes_on_after_the_last_commit() {
    let (mut h, cookie, _dir) = with_table(PushLimits::default()).await;
    let proxy = Proxy::start(h.addr).await;
    let channel = proxy.channel().await;

    let mut stream = IngestStream::open(channel.clone(), schema(), options())
        .await
        .expect("open");
    assert_eq!(stream.committed(), None);
    stream.append(&numbered(0, 4), 4).await.expect("append");
    soon(stream.flush()).await.expect("flush");
    assert_eq!(stream.committed(), Some(4));
    stream.append(&numbered(5, 9), 9).await.expect("append");
    assert_eq!(soon(stream.close()).await.expect("close"), Some(9));

    let mut again = options();
    again.resume = true;
    let mut stream = IngestStream::open(channel, schema(), again)
        .await
        .expect("open again");
    assert_eq!(stream.committed(), Some(9));
    // A producer that sends from its start again: what the table holds is dropped.
    stream.append(&numbered(0, 9), 9).await.expect("append");
    stream.append(&numbered(10, 11), 11).await.expect("append");
    assert_eq!(soon(stream.close()).await.expect("close"), Some(11));
    assert_eq!(
        values(&mut h, &cookie, "SELECT n FROM t").await,
        (0..12).collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_connection_loses_no_row_and_doubles_none() {
    let (mut h, cookie, _dir) = with_table(PushLimits::default()).await;
    let proxy = Proxy::start(h.addr).await;
    let mut stream = IngestStream::open(proxy.channel().await, schema(), options())
        .await
        .expect("open");
    for i in 0..12 {
        let (from, to) = (i * 10, i * 10 + 9);
        stream
            .append(&numbered(from, to), to)
            .await
            .expect("append");
        // Cuts between a batch and its commit, after a commit, and two in a row.
        match i {
            2 | 7 | 8 => proxy.cut(),
            5 => {
                soon(stream.flush()).await.expect("flush");
                proxy.cut();
            }
            _ => {}
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(soon(stream.close()).await.expect("close"), Some(119));
    assert_eq!(
        values(&mut h, &cookie, "SELECT n FROM t").await,
        (0..120).collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_whose_answer_was_lost_is_not_sent_again() {
    let (mut h, cookie, _dir) = with_table(PushLimits::default()).await;
    let proxy = Proxy::start(h.addr).await;
    let mut stream = IngestStream::open(proxy.channel().await, schema(), options())
        .await
        .expect("open");
    proxy.mute.send_replace(true);
    stream.append(&numbered(0, 9), 9).await.expect("append");
    soon(async {
        while count(&mut h, &cookie).await == 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert_eq!(stream.committed(), None, "the answer did not get through");

    proxy.mute.send_replace(false);
    proxy.cut();
    soon(stream.flush()).await.expect("flush");
    assert_eq!(stream.committed(), Some(9));
    assert_eq!(soon(stream.close()).await.expect("close"), Some(9));
    assert_eq!(
        values(&mut h, &cookie, "SELECT n FROM t").await,
        (0..10).collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_stream_says_why() {
    let (h, _cookie, _dir) = with_table(PushLimits::default()).await;
    let proxy = Proxy::start(h.addr).await;
    let channel = proxy.channel().await;

    let mut never_committed = options();
    never_committed.resume = true;
    let error = IngestStream::open(channel.clone(), schema(), never_committed)
        .await
        .expect_err("the table holds no offset");
    assert_eq!(error.error_class(), Some("KRISHIV_INGEST_MARK_LOST"));
    assert_eq!(error.sql_state(), Some("55000"));
    assert_eq!(error.code(), Code::FailedPrecondition);

    let mut missing = options();
    missing.table = "missing".to_owned();
    let error = IngestStream::open(channel, schema(), missing)
        .await
        .expect_err("no such table");
    assert_eq!(error.error_class(), Some("TABLE_OR_VIEW_NOT_FOUND"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_newer_stream_of_the_same_id_ends_the_older_one_for_good() {
    let (mut h, cookie, _dir) = with_table(PushLimits::default()).await;
    let proxy = Proxy::start(h.addr).await;
    let channel = proxy.channel().await;
    let mut older = IngestStream::open(channel.clone(), schema(), options())
        .await
        .expect("open");
    let mut newer = IngestStream::open(channel, schema(), options())
        .await
        .expect("open");
    newer.append(&numbered(0, 4), 4).await.expect("append");
    assert_eq!(soon(newer.close()).await.expect("close"), Some(4));

    // It does not open again: the two would take the stream from each other in turns.
    let sent = older.append(&numbered(0, 2), 2).await;
    let error = match sent {
        Ok(()) => soon(older.close()).await.expect_err("taken over"),
        Err(error) => error,
    };
    assert_eq!(error.error_class(), Some("KRISHIV_INGEST_FENCED"));
    assert_eq!(count(&mut h, &cookie).await, 5);
}
