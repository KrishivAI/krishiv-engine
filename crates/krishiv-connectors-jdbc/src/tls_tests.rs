// SPDX-License-Identifier: Apache-2.0

use std::io::ErrorKind;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::request_tls;

async fn answered(answer: &[u8]) -> Result<bool, ErrorKind> {
    let (mut server, mut client) = tokio::io::duplex(64);
    server.write_all(answer).await.unwrap();
    if answer.is_empty() {
        // Close the sending half; the request can still be written.
        server.shutdown().await.unwrap();
    }
    let result = request_tls(&mut client).await.map_err(|e| e.kind());
    let mut sent = [0; 8];
    server.read_exact(&mut sent).await.unwrap();
    assert_eq!(sent, [0, 0, 0, 8, 4, 210, 22, 47]);
    result
}

#[tokio::test]
async fn only_a_lone_s_or_n_is_an_answer() {
    assert_eq!(answered(b"S").await, Ok(true));
    assert_eq!(answered(b"N").await, Ok(false));
    assert_eq!(answered(b"").await, Err(ErrorKind::UnexpectedEof));
    for bad in [&b"E"[..], b"SR", b"NN"] {
        assert_eq!(answered(bad).await, Err(ErrorKind::InvalidData), "{bad:?}");
    }
}
