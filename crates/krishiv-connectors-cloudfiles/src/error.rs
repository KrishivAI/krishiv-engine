// SPDX-License-Identifier: Apache-2.0
//! Why a queue could not be used.

use std::fmt;

use krishiv_common::error::{
    KrishivCloudFilesQueueError, KrishivError, KrishivInvalidFormatOptionValue,
};
use krishiv_store::egress::EgressRefusal;

use crate::transport::for_log;

/// An option that cannot be used. Its value is not shown: a URL or a connection string with a secret can stand in the
/// wrong option.
pub(crate) fn invalid(option: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: "(not shown)".to_owned(),
        option: format!("\"{option}\""),
        format: "\"cloudFiles\"".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

/// A failed call. Neither `Display` nor `Debug` shows text from the service or from the user's options.
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum QueueError {
    /// No answer in time.
    #[error("the service did not answer in time")]
    Timeout,
    /// The connection failed.
    #[error("the connection to the service failed")]
    Transport {
        /// For the log.
        detail: String,
    },
    /// The service refused the call.
    #[error("the service answered {} (HTTP {status})", code.as_deref().unwrap_or("with an error"))]
    Service {
        /// The HTTP status.
        status: u16,
        /// The service's error code.
        code: Option<String>,
        /// The service's text, for the log.
        message: Option<String>,
    },
    /// The answer is not one of the service.
    #[error("the answer of the service cannot be used: {0}")]
    Protocol(&'static str),
    /// There are no credentials to sign with.
    #[error("the credentials cannot be used")]
    Credentials {
        /// For the log.
        detail: String,
    },
    /// The HTTP client could not be built.
    #[error("the HTTP client cannot be built")]
    Client {
        /// For the log.
        detail: String,
    },
    /// The egress policy does not allow the host.
    #[error("{0}")]
    Egress(EgressRefusal),
}

impl fmt::Debug for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "QueueError({self})")
    }
}

impl QueueError {
    fn code(&self) -> Option<&str> {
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
                *status >= 500
                    || matches!(
                        self.code(),
                        Some(
                            "RequestThrottled"
                                | "KmsThrottled"
                                | "ThrottlingException"
                                | "RequestLimitExceeded"
                                | "RequestTimeout"
                                | "RequestTimeoutException"
                                | "InternalFailure"
                                | "ServiceUnavailable"
                        )
                    )
            }
            _ => false,
        }
    }

    /// Whether the credentials were refused because they are no longer valid, so that new ones may work.
    #[must_use]
    pub fn is_expired_credentials(&self) -> bool {
        matches!(
            self.code(),
            Some(
                "ExpiredTokenException"
                    | "ExpiredToken"
                    | "UnrecognizedClientException"
                    // Azure: a bearer token, and a signature or token of any kind.
                    | "InvalidAuthenticationInfo"
                    | "AuthenticationFailed"
            )
        )
    }

    /// The part of the failure that belongs in the log and not in an error message: short, and without the secrets that
    /// can be found in it.
    #[must_use]
    pub fn log_detail(&self) -> String {
        let detail = match self {
            Self::Transport { detail } | Self::Credentials { detail } | Self::Client { detail } => {
                detail
            }
            Self::Service { message, .. } => message.as_deref().unwrap_or(""),
            _ => "",
        };
        for_log(detail)
    }

    /// The error of a query that could not `operation`.
    pub(crate) fn during(&self, operation: &str) -> KrishivError {
        KrishivCloudFilesQueueError {
            operation: operation.to_owned(),
            reason: self.to_string(),
        }
        .into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service(status: u16, code: &str) -> QueueError {
        QueueError::Service {
            status,
            code: Some(code.to_owned()),
            message: Some("for account 123456789012".to_owned()),
        }
    }

    #[test]
    fn throttling_and_server_failures_are_transient_and_client_errors_are_not() {
        assert!(service(400, "RequestThrottled").is_transient());
        assert!(service(503, "Whatever").is_transient());
        assert!(QueueError::Timeout.is_transient());
        assert!(!service(400, "QueueDoesNotExist").is_transient());
        assert!(!QueueError::Protocol("x").is_transient());
    }

    #[test]
    fn the_text_has_the_code_and_not_the_services_message() {
        let e = service(400, "AccessDeniedException");
        assert_eq!(
            e.to_string(),
            "the service answered AccessDeniedException (HTTP 400)"
        );
        assert!(!format!("{e:?} {}", e.during("receive")).contains("123456789012"));
        assert_eq!(e.log_detail(), "for account 123456789012");
    }

    #[test]
    fn the_detail_for_the_log_is_short_and_has_no_secret() {
        let url = "https://acct.queue.core.windows.net/q?sv=2020-10-02&sig=hidden7f3a";
        for detail in [
            format!("cannot open {url}"),
            format!("{}{url}", "x ".repeat(120)),
            "password=hidden7f3a".to_owned(),
        ] {
            let message = Some(detail.clone());
            for e in [
                QueueError::Credentials {
                    detail: detail.clone(),
                },
                QueueError::Transport { detail },
                QueueError::Service {
                    status: 400,
                    code: None,
                    message,
                },
            ] {
                let text = e.log_detail();
                assert!(!text.contains("hidden") && !text.is_empty(), "{text}");
                assert!(text.chars().count() <= 300);
            }
        }
    }
}
