// SPDX-License-Identifier: Apache-2.0

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::{BoundedStream, LimitError, Memory, SIGN_IN_LIMIT};

/// Memory with a fixed amount to give.
struct Budget(usize);

impl Memory for Budget {
    fn grow(&mut self, bytes: usize) -> bool {
        self.0
            .checked_sub(bytes)
            .map(|left| self.0 = left)
            .is_some()
    }
}

fn message(kind: u8, length: usize) -> Vec<u8> {
    let mut bytes = vec![kind];
    bytes.extend_from_slice(&u32::try_from(length).unwrap().to_be_bytes());
    bytes.resize(1 + length, 0);
    bytes
}

/// Sends `bytes` in pieces of `step` and returns what came through and why it stopped.
async fn run(
    bytes: &[u8],
    step: usize,
    limit: usize,
    memory: usize,
) -> (usize, Option<LimitError>) {
    let (mut server, client) = tokio::io::duplex(bytes.len().max(1));
    let mut client = BoundedStream::new(client, Budget(memory), limit);
    let mut read = 0;
    let mut buf = vec![0; step];
    for piece in bytes.chunks(step) {
        server.write_all(piece).await.unwrap();
        match client.read(&mut buf).await {
            Ok(n) => read += n,
            Err(_) => break,
        }
    }
    (read, client.failure().cloned())
}

#[tokio::test]
async fn messages_within_the_limit_pass_however_they_are_cut() {
    let mut bytes = message(b'R', 8);
    bytes.extend(message(b'Z', 5));
    bytes.extend(message(b'd', 2 * SIGN_IN_LIMIT));
    bytes.extend(message(b'C', 4));
    for step in [1, 3, 7, bytes.len()] {
        let (read, failure) = run(&bytes, step, 2 * SIGN_IN_LIMIT, 2 * SIGN_IN_LIMIT).await;
        assert_eq!((read, failure), (bytes.len(), None), "step {step}");
    }
}

#[tokio::test]
async fn the_large_limit_starts_only_after_ready_for_query() {
    let bytes = message(b'E', SIGN_IN_LIMIT + 1);
    let (read, failure) = run(&bytes, 4096, usize::MAX, usize::MAX).await;
    assert_eq!(
        failure,
        Some(LimitError::TooLarge {
            length: SIGN_IN_LIMIT + 1,
            limit: SIGN_IN_LIMIT
        })
    );
    assert_eq!(read, 0);
}

#[tokio::test]
async fn a_header_over_the_limit_never_reaches_the_reader_whole() {
    let mut bytes = message(b'Z', 5);
    bytes.extend(message(b'D', 101));
    // One byte at a time, the reader gets the first four bytes of the bad header and no more.
    let (read, failure) = run(&bytes, 1, 100, 1000).await;
    assert_eq!(read, 6 + 4);
    assert_eq!(
        failure,
        Some(LimitError::TooLarge {
            length: 101,
            limit: 100
        })
    );
}

#[tokio::test]
async fn memory_is_reserved_for_the_longest_message_only() {
    let mut bytes = message(b'Z', 5);
    for _ in 0..3 {
        bytes.extend(message(b'D', 60));
    }
    assert_eq!(run(&bytes, 16, 100, 60).await.1, None);
    bytes.extend(message(b'D', 61));
    assert_eq!(
        run(&bytes, 16, 100, 60).await.1,
        Some(LimitError::NoMemory(61))
    );
}

#[tokio::test]
async fn a_length_shorter_than_itself_is_refused() {
    let bytes = [b'Z', 0, 0, 0, 3];
    assert_eq!(
        run(&bytes, 5, 100, 100).await.1,
        Some(LimitError::BadLength)
    );
}
