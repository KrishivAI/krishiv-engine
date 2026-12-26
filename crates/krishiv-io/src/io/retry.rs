// SPDX-License-Identifier: Apache-2.0
//! Retry policy of one store request: which failures are transient, what the error says, the
//! jitter mix and the `If-Unmodified-Since` limit.

use std::time::Duration;

use super::{FileRef, TransientError};
use crate::error::{changed, not_found, request_error, store_failed};

/// The `If-Unmodified-Since` limit for a file seen as modified at `micros`
/// (no ETag). The token is truncated to microseconds, so the rest of that
/// microsecond is allowed (stores keep nanoseconds). A whole-second token is
/// most likely an HTTP date (one-second resolution) of a store that keeps a
/// finer mtime, and the header is itself formatted to the second, so the limit
/// is the next second boundary. A change to the file up to about two seconds
/// after the planned mtime can therefore go unseen on a store without an
/// ETag, as with any HTTP-date validator.
pub(super) fn unmodified_since_limit(micros: i64) -> Option<chrono::DateTime<chrono::Utc>> {
    let slack_ns = if micros % 1_000_000 == 0 {
        1_000_000_000
    } else {
        999
    };
    micros
        .checked_mul(1000)
        .and_then(|ns| ns.checked_add(slack_ns))
        .map(chrono::DateTime::from_timestamp_nanos)
}

pub(super) fn splitmix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Why one attempt failed.
pub(super) enum Attempt {
    Retry(Option<Duration>),
    Fail(krishiv_common::error::KrishivError),
}

/// Classifies a store error: transient failures are retried.
pub(super) fn classify(e: &object_store::Error, file: &FileRef) -> Attempt {
    let path = file.display_path();
    match e {
        object_store::Error::NotFound { .. } => Attempt::Fail(not_found(&path)),
        object_store::Error::Precondition { .. } | object_store::Error::NotModified { .. } => {
            Attempt::Fail(changed(&path, &file.version.to_string()))
        }
        object_store::Error::Generic { .. } => match transient(e) {
            Some(retry_after) => Attempt::Retry(retry_after),
            None => Attempt::Fail(store_failed(&path, 1, &store_reason(e))),
        },
        other => Attempt::Fail(request_error(&path, 1, other, &store_reason(other))),
    }
}

/// The reason of a `KRISHIV_OBJECT_STORE_REQUEST_FAILED` for `e`: its own text, then why the
/// request did not complete when that text does not say it (SK3 E2: object_store names the
/// request, "error sending request", not that the store host's DNS lookup failed or that the
/// egress policy refused it). The cause added is an egress refusal of the store client's
/// resolver, else the deepest I/O error of the source chain (an OS error, a refused connection,
/// std's "failed to lookup address information"), left out when its text holds a URL, so no
/// presigned query string reaches the error or the log.
pub(super) fn store_reason(e: &object_store::Error) -> String {
    let text = e.to_string();
    let egress = krishiv_store::egress::EgressRefusal::find_in(e);
    let mut io_cause = None;
    let mut cur: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(e);
    while let Some(err) = cur {
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            io_cause = Some(io);
        }
        cur = err.source();
    }
    let cause = match (egress, io_cause) {
        (Some(r), _) => format!("the egress policy refused the store host ({r})"),
        (None, Some(io)) => io.to_string(),
        (None, None) => return text,
    };
    if cause.contains("://") {
        return text;
    }
    if text.contains(&cause) {
        text
    } else {
        format!("{text} (cause: {cause})")
    }
}

/// `Some(retry_after)` when `e` is worth retrying: a [`TransientError`] or
/// a timed-out / reset I/O error anywhere in its source chain.
pub(super) fn transient(e: &object_store::Error) -> Option<Option<Duration>> {
    let object_store::Error::Generic { source, .. } = e else {
        return None;
    };
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(source.as_ref());
    while let Some(err) = cur {
        if let Some(t) = err.downcast_ref::<TransientError>() {
            return Some(t.retry_after);
        }
        if let Some(io) = err.downcast_ref::<std::io::Error>()
            && matches!(
                io.kind(),
                std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::Interrupted
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
            )
        {
            return Some(None);
        }
        cur = err.source();
    }
    None
}
