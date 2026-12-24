// SPDX-License-Identifier: Apache-2.0
//! Asks a server on a bare socket to switch to TLS (design 1.2).
//!
//! The connector sends this itself, so that the streams over TLS start at the startup packet.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// `SSLRequest`: its own length, 8, then the code 80877103.
const REQUEST: [u8; 8] = [0, 0, 0, 8, 4, 210, 22, 47];

/// Whether the server will speak TLS on `stream`, on which nothing has been sent yet.
///
/// # Errors
/// When the stream fails or closes, when the answer is not `S` or `N`, or when more arrived behind it:
/// those bytes are plaintext, and must never be read as part of the encrypted conversation.
pub async fn request_tls<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S) -> io::Result<bool> {
    stream.write_all(&REQUEST).await?;
    stream.flush().await?;
    let mut answer = [0; 2];
    let n = stream.read(&mut answer).await?;
    match (n, answer[0]) {
        (0, _) => Err(io::ErrorKind::UnexpectedEof.into()),
        (1, b'S') => Ok(true),
        (1, b'N') => Ok(false),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the server's answer to the TLS request is not a lone S or N",
        )),
    }
}

#[cfg(test)]
#[path = "tls_tests.rs"]
mod tests;
