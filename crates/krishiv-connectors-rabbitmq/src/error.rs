// SPDX-License-Identifier: Apache-2.0
//! What can go wrong between the clients and a broker.

use std::fmt;

use krishiv_store::egress::EgressRefusal;

/// The reply codes of AMQP 0.9.1 that the connector decides on.
pub(crate) mod reply {
    pub(crate) const CONTENT_TOO_LARGE: u16 = 311;
    pub(crate) const NO_ROUTE: u16 = 312;
    pub(crate) const NO_CONSUMERS: u16 = 313;
    pub(crate) const CONNECTION_FORCED: u16 = 320;
    pub(crate) const ACCESS_REFUSED: u16 = 403;
    pub(crate) const NOT_FOUND: u16 = 404;
    pub(crate) const RESOURCE_LOCKED: u16 = 405;
    pub(crate) const PRECONDITION_FAILED: u16 = 406;
    pub(crate) const RESOURCE_ERROR: u16 = 506;
    pub(crate) const INTERNAL_ERROR: u16 = 541;
}

/// The response codes of the stream protocol that the connector decides on.
pub(crate) mod response {
    pub(crate) const OK: u16 = 1;
    pub(crate) const NO_STREAM: u16 = 2;
    pub(crate) const NOT_AVAILABLE: u16 = 6;
    pub(crate) const AUTHENTICATION: u16 = 8;
    pub(crate) const INTERNAL_ERROR: u16 = 0x0f;
}

/// The code of a refusal. The two protocols number theirs independently.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Code {
    /// A reply code of AMQP 0.9.1.
    Reply(u16),
    /// A response code of the stream protocol.
    Response(u16),
}

/// A failed exchange with the broker. The text names a kind or the broker's code, never the broker's words; those are
/// in [`RabbitError::log_detail`].
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub(crate) enum RabbitError {
    /// No answer in time.
    #[error("the broker did not answer in time")]
    Timeout,
    /// The network failed.
    #[error("the connection failed")]
    Transport {
        /// The system's words.
        detail: String,
    },
    /// The broker refused the request.
    #[error("the broker answered {code}")]
    Service {
        /// The broker's code.
        code: Code,
        /// The broker's words.
        message: String,
    },
    /// The broker did not take a message.
    #[error("the broker did not confirm a message")]
    Unconfirmed,
    /// The broker sent bytes that are not the protocol.
    #[error("the broker's answer cannot be read: {0}")]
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
    #[error("the egress policy refused the broker: {0}")]
    Egress(EgressRefusal),
    /// The connection is gone.
    #[error("the broker closed the connection")]
    Closed,
}

impl RabbitError {
    pub(crate) fn reply(code: u16, message: impl Into<String>) -> Self {
        Self::Service {
            code: Code::Reply(code),
            message: message.into(),
        }
    }

    pub(crate) fn response(code: u16) -> Self {
        Self::Service {
            code: Code::Response(code),
            message: String::new(),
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

    /// Whether the same request can succeed later.
    pub(crate) fn is_transient(&self) -> bool {
        match self {
            Self::Timeout | Self::Transport { .. } | Self::Closed | Self::Unconfirmed => true,
            Self::Service { code, .. } => matches!(
                *code,
                Code::Reply(
                    reply::CONNECTION_FORCED | reply::RESOURCE_ERROR | reply::INTERNAL_ERROR
                ) | Code::Response(response::NOT_AVAILABLE | response::INTERNAL_ERROR)
            ),
            Self::Protocol(_) | Self::Client { .. } | Self::Egress(_) => false,
        }
    }

    /// Text for the log only. It can hold names of the broker's queues.
    pub(crate) fn log_detail(&self) -> &str {
        match self {
            Self::Transport { detail } | Self::Client { detail, .. } => detail,
            Self::Service { message, .. } => message,
            _ => "",
        }
    }
}

impl fmt::Debug for RabbitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RabbitError({self})")
    }
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (code, name) = match *self {
            Self::Reply(code) => (
                code,
                match code {
                    reply::CONTENT_TOO_LARGE => "content too large",
                    reply::NO_ROUTE => "no route",
                    reply::NO_CONSUMERS => "no consumers",
                    reply::CONNECTION_FORCED => "connection forced",
                    402 => "invalid path",
                    reply::ACCESS_REFUSED => "access refused",
                    reply::NOT_FOUND => "not found",
                    reply::RESOURCE_LOCKED => "resource locked",
                    reply::PRECONDITION_FAILED => "precondition failed",
                    501 => "frame error",
                    502 => "syntax error",
                    503 => "command invalid",
                    504 => "channel error",
                    505 => "unexpected frame",
                    reply::RESOURCE_ERROR => "resource error",
                    530 => "not allowed",
                    540 => "not implemented",
                    reply::INTERNAL_ERROR => "internal error",
                    _ => "unknown reply",
                },
            ),
            Self::Response(code) => (
                code,
                match code {
                    response::NO_STREAM => "stream does not exist",
                    3 => "subscription id already exists",
                    4 => "subscription id does not exist",
                    5 => "stream already exists",
                    response::NOT_AVAILABLE => "stream not available",
                    7 => "SASL mechanism not supported",
                    response::AUTHENTICATION => "authentication failure",
                    9 => "SASL error",
                    0x0a => "SASL challenge",
                    0x0b => "authentication failure, loopback only",
                    0x0c => "virtual host access failure",
                    0x0d => "unknown frame",
                    0x0e => "frame too large",
                    response::INTERNAL_ERROR => "internal error",
                    0x10 => "access refused",
                    0x11 => "precondition failed",
                    _ => "unknown response",
                },
            ),
        };
        write!(f, "{code} ({name})")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_text_has_the_code_and_not_the_brokers_words() {
        let error = RabbitError::reply(reply::NOT_FOUND, "no queue 'payroll'");
        assert_eq!(error.to_string(), "the broker answered 404 (not found)");
        assert!(!format!("{error:?}").contains("payroll"));
        assert!(error.log_detail().contains("payroll"));
        let error = RabbitError::response(response::NO_STREAM);
        assert_eq!(
            error.to_string(),
            "the broker answered 2 (stream does not exist)"
        );
    }

    #[test]
    fn a_stopping_broker_is_worth_another_attempt_and_a_refused_login_is_not() {
        assert!(RabbitError::reply(reply::CONNECTION_FORCED, "").is_transient());
        assert!(RabbitError::response(response::NOT_AVAILABLE).is_transient());
        assert!(RabbitError::Closed.is_transient());
        assert!(!RabbitError::reply(reply::ACCESS_REFUSED, "").is_transient());
        assert!(!RabbitError::response(response::AUTHENTICATION).is_transient());
        assert!(!RabbitError::Protocol("x").is_transient());
    }
}
