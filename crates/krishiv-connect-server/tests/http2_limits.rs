// SPDX-License-Identifier: Apache-2.0
//! The HTTP/2 limits against a client that ignores them (F-33, T-D1): raw
//! frames, because a well-behaved client never goes past the advertised cap.

#![expect(
    clippy::expect_used,
    reason = "test helpers fail the test by panicking"
)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use krishiv_connect_server::{ConnectServer, ConnectServerConfig, SessionLimits, SessionManager};
use krishiv_session::Session;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

const HEADERS: u8 = 1;
const RST_STREAM: u8 = 3;
const SETTINGS: u8 = 4;
const PING: u8 = 6;
const GOAWAY: u8 = 7;
const CONTINUATION: u8 = 9;
const END_HEADERS: u8 = 0x4;
const ACK: u8 = 0x1;
const MAX_CONCURRENT_STREAMS: u16 = 3;
const REFUSED_STREAM: u32 = 0x7;
const CANCEL: u32 = 0x8;
const ENHANCE_YOUR_CALM: u32 = 0xb;

fn frame(out: &mut Vec<u8>, kind: u8, flags: u8, stream: u32, payload: &[u8]) {
    let len = u32::try_from(payload.len()).expect("frame length");
    out.extend_from_slice(&len.to_be_bytes()[1..]);
    out.extend_from_slice(&[kind, flags]);
    out.extend_from_slice(&stream.to_be_bytes());
    out.extend_from_slice(payload);
}

/// The request headers of a gRPC call whose message never follows (HPACK, no
/// Huffman, nothing added to the dynamic table).
fn open_stream(out: &mut Vec<u8>, stream: u32) {
    // `:method: POST`, `:scheme: http`.
    let mut block = vec![0x83, 0x86];
    for (name, value) in [
        // `:path`, `:authority`, `content-type` by static table index.
        (
            &[0x04][..],
            "/spark.connect.SparkConnectService/AnalyzePlan",
        ),
        (&[0x01][..], "localhost"),
        (&[0x0f, 0x10][..], "application/grpc"),
    ] {
        block.extend_from_slice(name);
        block.push(u8::try_from(value.len()).expect("short value"));
        block.extend_from_slice(value.as_bytes());
    }
    frame(out, HEADERS, END_HEADERS, stream, &block);
}

struct Frame {
    kind: u8,
    flags: u8,
    stream: u32,
    payload: Vec<u8>,
}

async fn read_frame(socket: &mut TcpStream) -> Frame {
    let read = async {
        let mut head = [0u8; 9];
        socket.read_exact(&mut head).await.expect("frame head");
        let len = u32::from_be_bytes([0, head[0], head[1], head[2]]);
        let mut payload = vec![0; usize::try_from(len).expect("frame length")];
        socket
            .read_exact(&mut payload)
            .await
            .expect("frame payload");
        Frame {
            kind: head[3],
            flags: head[4],
            stream: u32::from_be_bytes([head[5], head[6], head[7], head[8]]),
            payload,
        }
    };
    tokio::time::timeout(Duration::from_secs(20), read)
        .await
        .expect("the server answers")
}

fn word(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes.try_into().expect("four bytes"))
}

/// A connection that has exchanged `SETTINGS`, and the server's stream cap.
async fn connect(addr: SocketAddr) -> (TcpStream, Option<u32>) {
    let mut socket = TcpStream::connect(addr).await.expect("connect");
    let mut hello = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    frame(&mut hello, SETTINGS, 0, 0, &[]);
    socket.write_all(&hello).await.expect("preface");
    let settings = loop {
        let f = read_frame(&mut socket).await;
        if f.kind == SETTINGS && f.flags & ACK == 0 {
            break f;
        }
    };
    let cap = settings
        .payload
        .as_chunks::<6>()
        .0
        .iter()
        .find(|s| s[..2] == [0, 3])
        .map(|s| word(&s[2..]));
    let mut ack = Vec::new();
    frame(&mut ack, SETTINGS, ACK, 0, &[]);
    socket.write_all(&ack).await.expect("ack");
    (socket, cap)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::disallowed_methods,
    reason = "the test macro blocks on its runtime"
)]
async fn the_stream_cap_and_the_reset_cap_hold_against_a_client_that_ignores_them() {
    let manager = Arc::new(SessionManager::from_base(
        Session::new().expect("session"),
        SessionLimits::default(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let config = ConnectServerConfig {
        max_concurrent_streams: u32::from(MAX_CONCURRENT_STREAMS),
        max_pending_accept_resets: 10,
        ..ConnectServerConfig::default()
    };
    let (stop, stopped) = oneshot::channel::<()>();
    let done = tokio::spawn(ConnectServer::new(manager, config).serve(listener, async {
        let _ = stopped.await;
    }));

    // One stream past the cap is refused; the ones under it stay open.
    let (mut socket, cap) = connect(addr).await;
    assert_eq!(cap, Some(u32::from(MAX_CONCURRENT_STREAMS)));
    let mut out = Vec::new();
    for stream in [1, 3, 5, 7] {
        open_stream(&mut out, stream);
    }
    socket.write_all(&out).await.expect("open");
    let refused = loop {
        let f = read_frame(&mut socket).await;
        assert_ne!(f.kind, GOAWAY, "the connection stays");
        if f.kind == RST_STREAM {
            break f;
        }
    };
    assert_eq!(
        (refused.stream, word(&refused.payload)),
        (7, REFUSED_STREAM)
    );

    // Streams opened and reset at once never count against the cap, so the
    // reset cap ends the connection.
    let (mut flooding, _) = connect(addr).await;
    let mut out = Vec::new();
    for stream in (1..400).step_by(2) {
        open_stream(&mut out, stream);
        frame(&mut out, RST_STREAM, 0, stream, &CANCEL.to_be_bytes());
    }
    flooding.write_all(&out).await.expect("flood");
    let goaway = loop {
        let f = read_frame(&mut flooding).await;
        if f.kind == GOAWAY {
            break f;
        }
    };
    assert_eq!(word(&goaway.payload[4..8]), ENHANCE_YOUR_CALM);

    // The server still takes new connections.
    let (_, cap) = connect(addr).await;
    assert_eq!(cap, Some(u32::from(MAX_CONCURRENT_STREAMS)));
    drop((socket, flooding));
    stop.send(()).expect("stop");
    done.await.expect("join").expect("serve");
}

/// A new client gets the server's `SETTINGS`. The timeout only stops a hang: a tight
/// deadline would fail on a loaded runner.
async fn still_answers(addr: SocketAddr) {
    tokio::time::timeout(Duration::from_secs(30), connect(addr))
        .await
        .expect("other clients are answered");
}

/// The abuse cases of the threat model §4.9 (F-33): the server stays up and
/// other clients are answered while each attacker is still connected.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::disallowed_methods,
    reason = "the test macro blocks on its runtime"
)]
async fn floods_and_stalled_clients_do_not_starve_other_clients() {
    let manager = Arc::new(SessionManager::from_base(
        Session::new().expect("session"),
        SessionLimits::default(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, stopped) = oneshot::channel::<()>();
    let server = ConnectServer::new(manager, ConnectServerConfig::default());
    let done = tokio::spawn(server.serve(listener, async {
        let _ = stopped.await;
    }));

    // The server may close an attacker's connection at any point, so the
    // attackers' writes are allowed to fail.
    let (mut pinging, _) = connect(addr).await;
    let mut out = Vec::new();
    for _ in 0..1_000 {
        frame(&mut out, PING, 0, 0, &[0; 8]);
    }
    let _ = pinging.write_all(&out).await;
    still_answers(addr).await;

    // A header block that never ends.
    let (mut headers, _) = connect(addr).await;
    let mut field = vec![0x00, 1, b'x', 100];
    field.extend([b'y'; 100]);
    let block = field.repeat(10);
    let mut out = Vec::new();
    frame(&mut out, HEADERS, 0, 1, &block);
    for _ in 0..2_000 {
        frame(&mut out, CONTINUATION, 0, 1, &block);
    }
    let _ = headers.write_all(&out).await;
    still_answers(addr).await;

    let (mut streaming, _) = connect(addr).await;
    let mut out = Vec::new();
    for stream in (1..2_000).step_by(2) {
        open_stream(&mut out, stream);
    }
    let _ = streaming.write_all(&out).await;
    still_answers(addr).await;

    // Slowloris: connections that send part of the preface and stall.
    let mut stalled = Vec::new();
    for _ in 0..200 {
        let mut socket = TcpStream::connect(addr).await.expect("connect");
        socket.write_all(b"PRI * HTTP").await.expect("half preface");
        stalled.push(socket);
    }
    still_answers(addr).await;

    // Stop without waiting for the stalled connections to be drained.
    drop((pinging, headers, streaming, stalled));
    stop.send(()).expect("stop");
    done.await.expect("join").expect("serve");
}
