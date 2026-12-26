// SPDX-License-Identifier: Apache-2.0
//! What a call to Kinesis can fail with. The service's own message is kept for the log only: `Display` names the
//! kind of failure and the service's error code, never text the service wrote, and `Debug` shows the same.

use krishiv_store::egress::EgressRefusal;

/// What one call can fail with.
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum KinesisError {
    /// The call did not finish in time.
    #[error("the request timed out")]
    Timeout,
    /// Connecting, sending or reading failed.
    #[error("the connection failed")]
    Transport {
        /// The reason, for the log.
        detail: String,
    },
    /// The service answered with an error.
    #[error("the service answered {} (HTTP {status})", code.as_deref().unwrap_or("without an error code"))]
    Service {
        /// The HTTP status.
        status: u16,
        /// The error code, for example `ResourceNotFoundException`.
        code: Option<String>,
        /// The service's message, for the log.
        message: Option<String>,
    },
    /// The answer is not what the API describes.
    #[error("the service's answer could not be read: {0}")]
    Protocol(&'static str),
    /// No credentials could be had.
    #[error("no AWS credentials could be obtained")]
    Credentials {
        /// The reason, for the log.
        detail: String,
    },
    /// The HTTP client could not be built, so nothing was sent.
    #[error("the HTTP client could not be built{}", if *no_tls_roots { ": no TLS root certificates were found" } else { "" })]
    Client {
        /// The reason, for the log.
        detail: String,
        /// The system trust store is empty.
        no_tls_roots: bool,
    },
    /// The endpoint, the region or the stream name cannot be used.
    #[error("invalid Kinesis configuration: {0}")]
    Config(&'static str),
    /// The egress policy refused the host, so nothing was sent.
    #[error("the egress policy refused the host")]
    Egress(EgressRefusal),
}

impl std::fmt::Debug for KinesisError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "KinesisError({self})")
    }
}

impl KinesisError {
    /// The service's error code, when the service answered with one.
    #[must_use]
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Service { code, .. } => code.as_deref(),
            _ => None,
        }
    }

    /// Whether the same call can succeed later: throttling, a failure inside the service, or the connection.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Timeout | Self::Transport { .. } => true,
            Self::Service { status, .. } => {
                *status >= 500 || self.code().is_some_and(is_transient_code)
            }
            _ => false,
        }
    }

    /// Whether the credentials were refused because they are no longer valid, so that new ones may work.
    #[must_use]
    pub fn is_expired_credentials(&self) -> bool {
        matches!(
            self.code(),
            Some("ExpiredTokenException" | "ExpiredToken" | "UnrecognizedClientException")
        )
    }

    /// The part of the failure that belongs in the log and not in an error message.
    #[must_use]
    pub fn log_detail(&self) -> &str {
        match self {
            Self::Transport { detail }
            | Self::Credentials { detail }
            | Self::Client { detail, .. } => detail,
            Self::Service { message, .. } => message.as_deref().unwrap_or(""),
            _ => "",
        }
    }
}

/// Whether a request, or one record of a `PutRecords` request, that failed with `code` can be sent again as it is.
#[must_use]
pub fn is_transient_code(code: &str) -> bool {
    matches!(
        code,
        "ProvisionedThroughputExceededException"
            | "LimitExceededException"
            | "KMSThrottlingException"
            | "ThrottlingException"
            | "RequestLimitExceeded"
            | "RequestTimeout"
            | "RequestTimeoutException"
            | "InternalFailure"
            | "InternalFailureException"
            | "ServiceUnavailable"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service(status: u16, code: &str) -> KinesisError {
        KinesisError::Service {
            status,
            code: Some(code.to_owned()),
            message: Some("for account 123456789012".to_owned()),
        }
    }

    #[test]
    fn throttling_and_server_failures_are_transient_and_client_errors_are_not() {
        assert!(service(400, "ProvisionedThroughputExceededException").is_transient());
        assert!(service(500, "Whatever").is_transient());
        assert!(KinesisError::Timeout.is_transient());
        assert!(!service(400, "ResourceNotFoundException").is_transient());
        assert!(!service(400, "ExpiredIteratorException").is_transient());
        assert!(!KinesisError::Config("x").is_transient());
    }

    #[test]
    fn the_text_has_the_code_and_not_the_services_message() {
        let e = service(400, "AccessDeniedException");
        assert_eq!(
            e.to_string(),
            "the service answered AccessDeniedException (HTTP 400)"
        );
        assert!(!format!("{e:?}").contains("123456789012"));
        assert_eq!(e.log_detail(), "for account 123456789012");
    }

    #[test]
    fn only_refused_credentials_ask_for_new_ones() {
        assert!(service(400, "ExpiredTokenException").is_expired_credentials());
        assert!(!service(400, "AccessDeniedException").is_expired_credentials());
    }
}
