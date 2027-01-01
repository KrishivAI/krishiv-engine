// SPDX-License-Identifier: Apache-2.0
//! What the clients of all queue services share: retries, and how an answer is read.

use std::collections::hash_map::RandomState;
use std::future::Future;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use krishiv_common::redact::redact;
use krishiv_store::egress::EgressRefusal;
use reqwest::header::{CONTENT_ENCODING, HeaderMap};
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::error::QueueError;

/// The user agent of requests.
pub(crate) const AGENT: &str = concat!("krishiv/", env!("CARGO_PKG_VERSION"));

/// Ten messages of 1 MiB, each byte escaped to at most three, and what comes with them.
const MAX_RESPONSE_BYTES: usize = 32 << 20;

/// An answer up to this size is read beside all others. Ten events of a file are far smaller.
const SMALL_RESPONSE_BYTES: usize = 1 << 20;

/// How many larger answers are in memory at the same time in this process; the others wait. Without this, one source with
/// many requests at once could be made to hold [`MAX_RESPONSE_BYTES`] for each.
static LARGE_RESPONSES: Semaphore = Semaphore::const_new(LARGE_AT_ONCE);
const LARGE_AT_ONCE: usize = 4;

/// The longest receipt that is kept. SQS has up to 1024 characters; the other services have shorter ones.
pub(crate) const MAX_RECEIPT_BYTES: usize = 4096;

/// After this many failed requests in a row that remove messages, the rest of the batch is left in the queue.
const REMOVAL_FAILURES: usize = 16;

const FIRST_PAUSE: Duration = Duration::from_millis(200);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);

/// An answer that is not a redirect.
pub(crate) struct Answer {
    pub(crate) status: u16,
    pub(crate) headers: HeaderMap,
    pub(crate) body: Vec<u8>,
    /// Held until a large body is read and dropped.
    _large: Option<SemaphorePermit<'static>>,
}

impl Answer {
    #[cfg(test)]
    pub(crate) fn new(status: u16, headers: HeaderMap, body: Vec<u8>) -> Self {
        Self {
            status,
            headers,
            body,
            _large: None,
        }
    }

    pub(crate) fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// Reads an answer up to a limit. A redirect is refused: it could lead out of the service.
pub(crate) async fn read(mut response: reqwest::Response) -> Result<Answer, QueueError> {
    let status = response.status().as_u16();
    if (300..400).contains(&status) {
        return Err(QueueError::Protocol("a redirect, which is not followed"));
    }
    let headers = response.headers().clone();
    if headers
        .get(CONTENT_ENCODING)
        .is_some_and(|e| !e.as_bytes().eq_ignore_ascii_case(b"identity"))
    {
        return Err(QueueError::Protocol(
            "it is compressed, which was not asked for",
        ));
    }
    let mut body = Vec::new();
    let mut large = None;
    while let Some(chunk) = response.chunk().await.map_err(transport_error)? {
        if body.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return Err(QueueError::Protocol("it is too large"));
        }
        if large.is_none() && body.len().saturating_add(chunk.len()) > SMALL_RESPONSE_BYTES {
            let permit = LARGE_RESPONSES.acquire().await;
            large = Some(permit.map_err(|_| QueueError::Protocol("it is too large for now"))?);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Answer {
        status,
        headers,
        body,
        _large: large,
    })
}

/// Runs `send` until it succeeds, fails for good, or ran `attempts` times. Its argument says whether the service refused
/// the credentials of the last attempt, so that new ones are needed.
pub(crate) async fn with_retries<T, F, R>(
    action: &str,
    attempts: u32,
    send: F,
) -> Result<T, QueueError>
where
    F: Fn(bool) -> R + Send + Sync,
    R: Future<Output = Result<T, QueueError>> + Send,
{
    let mut attempt = 1;
    let mut refused = false;
    loop {
        let error = match send(refused).await {
            Ok(answer) => return Ok(answer),
            Err(e) => e,
        };
        // New credentials are worth one try, not every attempt.
        let renew = error.is_expired_credentials() && !refused;
        let again = attempt < attempts && (error.is_transient() || renew);
        tracing::warn!(
            target: "krishiv::cloudfiles",
            action,
            attempt,
            again,
            error = %error,
            detail = error.log_detail().as_str(),
            "a call to the queue's service failed"
        );
        if !again {
            return Err(error);
        }
        refused = renew;
        if !renew {
            tokio::time::sleep(pause(attempt)).await;
        }
        attempt += 1;
    }
}

/// `text` from outside as it may be logged: without the secrets that can be found in it, and short. The secrets go first,
/// as one that was cut off is harder to find.
pub(crate) fn for_log(text: &str) -> String {
    redact(text).chars().take(300).collect()
}

/// A receipt of an answer, when it has one of a usable length.
pub(crate) fn receipt(receipt: Option<&str>) -> Result<&str, QueueError> {
    receipt
        .filter(|r| !r.is_empty() && r.len() <= MAX_RECEIPT_BYTES)
        .ok_or(QueueError::Protocol("a message has no valid receipt"))
}

/// Counts the failed requests in a row while the messages of a batch are removed. A message that is not removed only comes
/// back, so a service that is down is not worth a request, with its timeout, for each of thousands.
#[derive(Default)]
pub(crate) struct RemovalFailures(AtomicUsize);

impl RemovalFailures {
    /// Whether the rest is to be left in the queue.
    pub(crate) fn give_up(&self) -> bool {
        self.0.load(Ordering::Relaxed) >= REMOVAL_FAILURES
    }

    /// Notes whether the service did its work, be it that it refused one message.
    pub(crate) fn note(&self, served: bool) {
        if served {
            self.0.store(0, Ordering::Relaxed);
        } else {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub(crate) fn transport_error(e: reqwest::Error) -> QueueError {
    if e.is_timeout() {
        return QueueError::Timeout;
    }
    if let Some(refusal) = EgressRefusal::find_in(&e) {
        return QueueError::Egress(refusal);
    }
    let e = e.without_url();
    let detail =
        std::error::Error::source(&e).map_or_else(|| e.to_string(), |s| format!("{e}: {s}"));
    QueueError::Transport { detail }
}

/// The pause after failed attempt `attempt` (from 1): doubling, and between half and all of that, so that callers that
/// were throttled together do not come back together.
fn pause(attempt: u32) -> Duration {
    let full = FIRST_PAUSE
        .saturating_mul(1 << (attempt - 1).min(10))
        .min(LONGEST_PAUSE);
    // A new `RandomState` is seeded differently each time.
    let random = u32::try_from(RandomState::new().build_hasher().finish() % 1000).unwrap_or(0);
    full / 2 + full * random / 2000
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Serves one answer with a body of `bytes` bytes to each connection and gives its URL.
    async fn server(bytes: usize) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let _ = socket.read(&mut [0; 4096]).await;
                    let head = format!(
                        "HTTP/1.1 200 X\r\ncontent-length: {bytes}\r\nconnection: close\r\n\r\n"
                    );
                    let _ = socket.write_all(head.as_bytes()).await;
                    let _ = socket.write_all(&vec![b'x'; bytes]).await;
                });
            }
        });
        url
    }

    #[tokio::test]
    async fn only_a_few_large_answers_are_in_memory_at_once() {
        let client = crate::fake::connector()
            .catalog_client(Duration::from_secs(30), true, AGENT)
            .unwrap();
        let (small, large) = (server(1000).await, server(SMALL_RESPONSE_BYTES + 1).await);
        let get = async |url: &str| read(client.get(url).send().await.unwrap()).await;
        let mut held = Vec::new();
        for _ in 0..LARGE_AT_ONCE {
            held.push(get(&large).await.unwrap());
        }
        assert_eq!(get(&small).await.unwrap().body.len(), 1000);
        let mut next = std::pin::pin!(get(&large));
        let waits = tokio::time::timeout(Duration::from_millis(200), &mut next).await;
        assert!(waits.is_err());
        held.pop();
        assert_eq!(next.await.unwrap().body.len(), SMALL_RESPONSE_BYTES + 1);
    }

    #[test]
    fn a_receipt_has_a_limited_length() {
        let longest = "r".repeat(MAX_RECEIPT_BYTES);
        assert_eq!(receipt(Some(&longest)).unwrap(), longest);
        for wrong in [None, Some(""), Some(&*format!("{longest}r"))] {
            assert!(receipt(wrong).is_err());
        }
    }

    #[test]
    fn pauses_grow_to_a_limit() {
        for (attempt, full) in [(1, 200), (2, 400), (3, 800), (6, 5000), (u32::MAX, 5000)] {
            let p = pause(attempt);
            let full = Duration::from_millis(full);
            assert!(full / 2 <= p && p <= full, "{attempt}: {p:?}");
        }
    }
}
