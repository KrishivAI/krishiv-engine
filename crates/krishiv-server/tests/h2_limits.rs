// SPDX-License-Identifier: Apache-2.0
//! The admin server's HTTP/2 limits, on the wire of a running server (P3-T001 design §3.3).
#![cfg(feature = "admin-api")]
#![expect(clippy::unwrap_used, reason = "test helpers sit outside #[test] fns")]

use std::net::SocketAddr;
use std::time::Duration;

use axum::Router;
use axum::routing::get;
use krishiv_server::admin::serve_capped;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const HEADERS: u8 = 1;
const RST_STREAM: u8 = 3;
const SETTINGS: u8 = 4;
const GOAWAY: u8 = 7;
const WAIT: Duration = Duration::from_secs(30);

async fn start() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().route("/", get(|| async { "ok" }));
    tokio::spawn(serve_capped(listener, app, 16, std::future::pending()));
    addr
}

fn frame(out: &mut Vec<u8>, kind: u8, flags: u8, stream: u32, payload: &[u8]) {
    let length = u32::try_from(payload.len()).unwrap().to_be_bytes();
    out.extend_from_slice(&length[1..]);
    out.extend_from_slice(&[kind, flags]);
    out.extend_from_slice(&stream.to_be_bytes());
    out.extend_from_slice(payload);
}

/// `GET /` on `stream`, complete: HPACK static entries and a literal `:authority`.
fn request(out: &mut Vec<u8>, stream: u32) {
    frame(
        out,
        HEADERS,
        0x5,
        stream,
        &[0x82, 0x86, 0x84, 0x01, 0x01, b'a'],
    );
}

async fn connect(addr: SocketAddr) -> TcpStream {
    let mut tcp = TcpStream::connect(addr).await.unwrap();
    let mut hello = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    frame(&mut hello, SETTINGS, 0, 0, &[]);
    tcp.write_all(&hello).await.unwrap();
    tcp
}

/// The next frame of type `wanted`: its stream and payload.
async fn next(tcp: &mut TcpStream, wanted: u8) -> (u32, Vec<u8>) {
    loop {
        let mut head = [0; 9];
        timeout(WAIT, tcp.read_exact(&mut head))
            .await
            .unwrap()
            .unwrap();
        let length = u32::from_be_bytes([0, head[0], head[1], head[2]]);
        let stream = u32::from_be_bytes([head[5], head[6], head[7], head[8]]);
        let mut payload = vec![0; length as usize];
        timeout(WAIT, tcp.read_exact(&mut payload))
            .await
            .unwrap()
            .unwrap();
        if head[3] == wanted {
            return (stream, payload);
        }
    }
}

#[tokio::test]
async fn settings_carry_the_limits() {
    let mut tcp = connect(start().await).await;
    let (_, payload) = next(&mut tcp, SETTINGS).await;
    let settings: Vec<(u16, u32)> = payload
        .as_chunks::<6>()
        .0
        .iter()
        .map(|s| {
            (
                u16::from_be_bytes([s[0], s[1]]),
                u32::from_be_bytes([s[2], s[3], s[4], s[5]]),
            )
        })
        .collect();
    // SETTINGS_MAX_CONCURRENT_STREAMS and SETTINGS_MAX_HEADER_LIST_SIZE.
    assert!(settings.contains(&(3, 64)), "{settings:?}");
    assert!(settings.contains(&(6, 16 << 10)), "{settings:?}");
}

#[tokio::test]
async fn a_reset_flood_closes_its_connection_and_no_other() {
    let addr = start().await;
    let mut flood = connect(addr).await;
    let mut burst = Vec::new();
    for n in 0..200 {
        let stream = 2 * n + 1;
        request(&mut burst, stream);
        // CANCEL.
        frame(&mut burst, RST_STREAM, 0, stream, &8_u32.to_be_bytes());
    }
    flood.write_all(&burst).await.unwrap();
    let (_, goaway) = next(&mut flood, GOAWAY).await;
    // ENHANCE_YOUR_CALM.
    assert_eq!(goaway.get(4..8), Some(11_u32.to_be_bytes().as_slice()));

    let mut other = connect(addr).await;
    let mut one = Vec::new();
    request(&mut one, 1);
    other.write_all(&one).await.unwrap();
    assert_eq!(next(&mut other, HEADERS).await.0, 1);
}
