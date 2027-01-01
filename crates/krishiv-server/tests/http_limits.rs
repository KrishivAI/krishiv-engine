// SPDX-License-Identifier: Apache-2.0
//! Abuse of the admin HTTP listener: connections that never finish a request
//! are dropped, so they cannot hold the connection cap for ever.

#![expect(
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::net::SocketAddr;
use std::time::Duration;

use axum::Router;
use axum::routing::get;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A guard against a hang, not a latency target.
const ANSWER_LIMIT: Duration = Duration::from_secs(60);

async fn start(max_connections: usize) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local address");
    let app = Router::new().route("/healthz", get(|| async { "ok" }));
    tokio::spawn(krishiv_server::admin::serve_capped(
        listener,
        app,
        max_connections,
        std::future::pending::<()>(),
    ));
    addr
}

async fn still_answers(addr: SocketAddr) {
    let answer = async {
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream
            .write_all(b"GET /healthz HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
            .await
            .expect("send");
        let mut answer = Vec::new();
        stream.read_to_end(&mut answer).await.expect("read");
        assert!(answer.starts_with(b"HTTP/1.1 200"), "{answer:?}");
    };
    tokio::time::timeout(ANSWER_LIMIT, answer)
        .await
        .expect("the listener answered");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::disallowed_methods,
    reason = "the test macro blocks on its runtime"
)]
async fn stalled_connections_do_not_hold_the_cap() {
    let starts: [&[u8]; 4] = [
        b"",
        b"GET /healthz HT",
        b"GET /healthz HTTP/1.1\r\nhost: x\r\n",
        b"PRI * HTTP/2.0\r\n",
    ];
    let addr = start(starts.len()).await;
    let mut stalled = Vec::new();
    for bytes in starts {
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream.write_all(bytes).await.expect("send");
        stalled.push(stream);
    }
    // The cap is full: this is answered only once a stalled one is dropped.
    still_answers(addr).await;
    for mut stream in stalled {
        let mut rest = Vec::new();
        // A reset counts as closed too; only a hang fails.
        let _closed = tokio::time::timeout(ANSWER_LIMIT, stream.read_to_end(&mut rest))
            .await
            .expect("the stalled connection was closed");
    }
}
