// SPDX-License-Identifier: Apache-2.0
//! What can go wrong between the client and the service.

use std::fmt;

use krishiv_store::egress::EgressRefusal;
use tonic::Code;

/// A failed exchange with the server. The text names a kind or the server's code, never the server's words; those are
/// in [`PubsubError::log_detail`].
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub(crate) enum PubsubError {
    /// No answer in time.
    #[error("the server did not answer in time")]
    Timeout,
    /// The network failed.
    #[error("the connection failed")]
    Transport {
        /// The system's words.
        detail: String,
    },
    /// The server refused the request.
    #[error("the server answered {}", code_name(*code))]
    Service {
        /// The gRPC status code.
        code: Code,
        /// The server's words.
        message: String,
    },
    /// The server sent bytes that are not the protocol.
    #[error("the server's answer cannot be read: {0}")]
    Protocol(&'static str),
    /// The settings cannot be used.
    #[error("{reason}")]
    Client {
        /// Why.
        reason: &'static str,
        /// The library's words.
        detail: String,
    },
    /// The egress policy refused an address.
    #[error("the egress policy refused the server: {0}")]
    Egress(EgressRefusal),
    /// The connection is gone.
    #[error("the server closed the connection")]
    Closed,
}

impl PubsubError {
    pub(crate) fn service(code: Code, message: impl Into<String>) -> Self {
        Self::Service {
            code,
            message: message.into(),
        }
    }

    pub(crate) fn client(reason: &'static str) -> Self {
        Self::Client {
            reason,
            detail: String::new(),
        }
    }

    pub(crate) fn transport(e: &std::io::Error) -> Self {
        Self::Transport {
            detail: e.to_string(),
        }
    }

    /// The error behind a status: the server's own answer, or what the client met on the way.
    pub(crate) fn status(status: &tonic::Status) -> Self {
        if let Some(refusal) = EgressRefusal::find_in(status) {
            return Self::Egress(refusal);
        }
        let mut source = std::error::Error::source(status);
        while let Some(e) = source {
            if let Some(own) = e.downcast_ref::<Self>() {
                return own.clone();
            }
            if let Some(own) = e
                .downcast_ref::<std::io::Error>()
                .and_then(std::io::Error::get_ref)
                .and_then(|inner| inner.downcast_ref::<Self>())
            {
                return own.clone();
            }
            source = e.source();
        }
        Self::service(status.code(), status.message())
    }

    /// Whether the same request can succeed later.
    pub(crate) fn is_transient(&self) -> bool {
        match self {
            Self::Timeout | Self::Transport { .. } | Self::Closed => true,
            Self::Service { code, .. } => matches!(
                code,
                Code::Cancelled
                    | Code::Unknown
                    | Code::DeadlineExceeded
                    | Code::ResourceExhausted
                    | Code::Aborted
                    | Code::Internal
                    | Code::Unavailable
            ),
            Self::Protocol(_) | Self::Client { .. } | Self::Egress(_) => false,
        }
    }

    /// Text for the log only. It can hold names of projects and topics.
    pub(crate) fn log_detail(&self) -> &str {
        match self {
            Self::Transport { detail } | Self::Client { detail, .. } => detail,
            Self::Service { message, .. } => message,
            _ => "",
        }
    }
}

impl fmt::Debug for PubsubError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PubsubError({self})")
    }
}

/// The code as Google's documentation writes it.
fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "CANCELLED",
        Code::Unknown => "UNKNOWN",
        Code::InvalidArgument => "INVALID_ARGUMENT",
        Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        Code::NotFound => "NOT_FOUND",
        Code::AlreadyExists => "ALREADY_EXISTS",
        Code::PermissionDenied => "PERMISSION_DENIED",
        Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        Code::FailedPrecondition => "FAILED_PRECONDITION",
        Code::Aborted => "ABORTED",
        Code::OutOfRange => "OUT_OF_RANGE",
        Code::Unimplemented => "UNIMPLEMENTED",
        Code::Internal => "INTERNAL",
        Code::Unavailable => "UNAVAILABLE",
        Code::DataLoss => "DATA_LOSS",
        Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_text_has_the_code_and_not_the_servers_words() {
        let status = tonic::Status::permission_denied("projects/acme/topics/secret");
        let e = PubsubError::status(&status);
        assert_eq!(e.to_string(), "the server answered PERMISSION_DENIED");
        assert!(!format!("{e:?}").contains("acme"));
        assert_eq!(e.log_detail(), "projects/acme/topics/secret");
    }

    #[test]
    fn a_busy_server_is_worth_another_attempt_and_a_refusal_is_not() {
        let of = |code| PubsubError::service(code, "").is_transient();
        assert!(of(Code::Unavailable) && of(Code::ResourceExhausted));
        assert!(!of(Code::Unauthenticated) && !of(Code::NotFound));
        assert!(PubsubError::Closed.is_transient());
        assert!(!PubsubError::Protocol("x").is_transient());
    }

    #[test]
    fn a_status_made_from_our_own_error_gives_it_back() {
        let status = tonic::Status::from_error(Box::new(PubsubError::client("no key")));
        assert_eq!(PubsubError::status(&status), PubsubError::client("no key"));
    }
}
