// SPDX-License-Identifier: Apache-2.0
//! The lingering close of a dropped [`CappedStream`].
#![expect(
    clippy::disallowed_methods,
    reason = "test runtimes: `#[tokio::test]` and the runtime-less drop test block on their runtime"
)]

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

/// A served connection and the client's end of it.
async fn pair(lingering: &Lingering) -> (CappedStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let client = TcpStream::connect(listener.local_addr().expect("addr"))
        .await
        .expect("connect");
    let (server, remote) = listener.accept().await.expect("accept");
    let permit = Arc::new(Semaphore::new(1))
        .try_acquire_owned()
        .expect("permit");
    let stream = CappedStream {
        inner: Conn::Plain(server),
        info: PeerInfo {
            remote: Some(remote),
            leaf: None,
        },
        held: Some(Held {
            _permit: permit,
            _open: lingering.open(),
        }),
    };
    (stream, client)
}

/// The server sends its last bytes and drops the connection while bytes the
/// client sent are unread and the client still writes: the client reads the
/// whole response and a clean end, not a reset (which would drop it).
#[tokio::test]
async fn a_dropped_connection_closes_without_resetting_a_client_that_still_writes() {
    let lingering = Lingering::default();
    let (mut server, mut client) = pair(&lingering).await;
    client.write_all(b"unread").await.expect("client write");
    // The server reads nothing, so `unread` is queued in its socket.
    tokio::time::sleep(Duration::from_millis(50)).await;
    server
        .write_all(b"last frames")
        .await
        .expect("server write");
    drop(server);
    tokio::time::sleep(Duration::from_millis(50)).await;
    // A window update for what the client reads, after the server closed.
    client
        .write_all(b"window update")
        .await
        .expect("still writes");
    let mut got = Vec::new();
    client
        .read_to_end(&mut got)
        .await
        .expect("a clean end, not a reset");
    assert_eq!(got, b"last frames");
    // The client closes its side: the lingering close ends.
    drop(client);
    tokio::time::timeout(Duration::from_secs(5), lingering.closed())
        .await
        .expect("no connection left open or lingering");
}

/// A client that never closes holds the lingering close for [`LINGER`] at
/// most; until then the connection counts as open.
#[tokio::test(start_paused = true)]
async fn a_lingering_close_ends_after_linger() {
    let lingering = Lingering::default();
    let (server, _client) = pair(&lingering).await;
    drop(server);
    let wait = lingering.closed();
    tokio::pin!(wait);
    assert!(
        tokio::time::timeout(LINGER - Duration::from_millis(100), &mut wait)
            .await
            .is_err(),
        "the close ended before LINGER with the client still connected"
    );
    tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .expect("the close ends at LINGER");
}

/// Without a runtime (one being dropped) the connection just closes.
#[test]
fn a_connection_dropped_outside_a_runtime_closes_at_once() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let lingering = Lingering::default();
    let (server, client) = runtime.block_on(pair(&lingering));
    drop(server);
    assert_eq!(lingering.0.open.load(Ordering::Acquire), 0);
    drop((client, runtime));
}
