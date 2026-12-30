// SPDX-License-Identifier: Apache-2.0
//! What can go wrong between the client and a broker.

use std::fmt;

use krishiv_store::egress::EgressRefusal;

use crate::proto::ServerError;

/// A failed exchange with the cluster. The text names a kind or the broker's code, never the broker's words; those are
/// in [`PulsarError::log_detail`].
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub(crate) enum PulsarError {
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
    #[error("the broker answered {}", code_name(*code))]
    Service {
        /// The number of the protocol's `ServerError`.
        code: i32,
        /// The broker's words.
        message: String,
    },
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
    /// The broker closed the consumer or the producer, or the connection is gone.
    #[error("the broker closed the connection")]
    Closed,
}

impl PulsarError {
    pub(crate) fn service(code: i32, message: impl Into<String>) -> Self {
        Self::Service {
            code,
            message: message.into(),
        }
    }

    pub(crate) fn transport(e: &std::io::Error) -> Self {
        Self::Transport {
            detail: e.to_string(),
        }
    }

    pub(crate) fn code(&self) -> Option<ServerError> {
        match self {
            Self::Service { code, .. } => ServerError::try_from(*code).ok(),
            _ => None,
        }
    }

    /// Whether the same request can succeed later.
    pub(crate) fn is_transient(&self) -> bool {
        match self {
            Self::Timeout | Self::Transport { .. } | Self::Closed => true,
            Self::Service { .. } => matches!(
                self.code(),
                Some(
                    ServerError::MetadataError
                        | ServerError::PersistenceError
                        | ServerError::ConsumerBusy
                        | ServerError::ServiceNotReady
                        | ServerError::TooManyRequests
                        | ServerError::ProducerBusy
                )
            ),
            Self::Protocol(_) | Self::Client { .. } | Self::Egress(_) => false,
        }
    }

    /// Text for the log only. It can hold names of the cluster.
    pub(crate) fn log_detail(&self) -> &str {
        match self {
            Self::Transport { detail } | Self::Client { detail, .. } => detail,
            Self::Service { message, .. } => message,
            _ => "",
        }
    }
}

impl fmt::Debug for PulsarError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PulsarError({self})")
    }
}

fn code_name(code: i32) -> String {
    ServerError::try_from(code).map_or_else(
        |_| format!("error {code}"),
        |known| known.as_str_name().to_owned(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_text_has_the_code_and_not_the_brokers_words() {
        let e = PulsarError::service(ServerError::TopicNotFound as i32, "topic acme/secret");
        assert_eq!(e.to_string(), "the broker answered TopicNotFound");
        assert!(!format!("{e:?}").contains("acme"));
        assert_eq!(e.log_detail(), "topic acme/secret");
        assert_eq!(
            PulsarError::service(999, "").to_string(),
            "the broker answered error 999"
        );
    }

    #[test]
    fn a_busy_broker_is_worth_another_attempt_and_a_refused_login_is_not() {
        let of = |code: ServerError| PulsarError::service(code as i32, "").is_transient();
        assert!(of(ServerError::ServiceNotReady) && of(ServerError::ConsumerBusy));
        assert!(!of(ServerError::AuthorizationError) && !of(ServerError::TopicNotFound));
        assert!(PulsarError::Closed.is_transient());
        assert!(!PulsarError::Protocol("x").is_transient());
    }
}
