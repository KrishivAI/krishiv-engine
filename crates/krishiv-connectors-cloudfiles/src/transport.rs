// SPDX-License-Identifier: Apache-2.0
//! What the clients of all queue services share: retries, and how an answer is read.

use std::collections::hash_map::RandomState;
use std::future::Future;
use std::hash::{BuildHasher, Hasher};
use std::time::Duration;

use krishiv_store::egress::EgressRefusal;
use reqwest::header::{CONTENT_ENCODING, HeaderMap};

use crate::error::QueueError;

/// The user agent of requests.
pub(crate) const AGENT: &str = concat!("krishiv/", env!("CARGO_PKG_VERSION"));

/// Ten messages of 1 MiB, each byte escaped to at most three, and what comes with them.
const MAX_RESPONSE_BYTES: usize = 32 << 20;

const FIRST_PAUSE: Duration = Duration::from_millis(200);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);

/// An answer that is not a redirect.
pub(crate) struct Answer {
    pub(crate) status: u16,
    pub(crate) headers: HeaderMap,
    pub(crate) body: Vec<u8>,
}

impl Answer {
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
    while let Some(chunk) = response.chunk().await.map_err(transport_error)? {
        if body.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return Err(QueueError::Protocol("it is too large"));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Answer {
        status,
        headers,
        body,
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
            detail = shortened(error.log_detail()).as_str(),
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

pub(crate) fn shortened(text: &str) -> String {
    text.chars().take(300).collect()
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

    #[test]
    fn pauses_grow_to_a_limit() {
        for (attempt, full) in [(1, 200), (2, 400), (3, 800), (6, 5000), (u32::MAX, 5000)] {
            let p = pause(attempt);
            let full = Duration::from_millis(full);
            assert!(full / 2 <= p && p <= full, "{attempt}: {p:?}");
        }
    }
}
