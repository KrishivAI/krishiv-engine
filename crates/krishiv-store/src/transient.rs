// SPDX-License-Identifier: Apache-2.0
//! The error a store adapter wraps a failure in to have the request made again.

use std::fmt;
use std::time::Duration;

/// A store failure that is worth retrying (throttling, unavailability). Store
/// adapters wrap such failures in it (as `object_store::Error::Generic`'s
/// source); the scheduler retries them, waiting at least `retry_after`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransientError {
    /// The server's `Retry-After`, if it sent one.
    pub retry_after: Option<Duration>,
}

impl fmt::Display for TransientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "service unavailable (transient)")?;
        if let Some(d) = self.retry_after {
            write!(f, ", retry after {d:?}")?;
        }
        Ok(())
    }
}

impl std::error::Error for TransientError {}
