// SPDX-License-Identifier: Apache-2.0
//! What a call to NATS can fail with. The server's own message is kept for the log only: `Display` names the kind of
//! failure and the server's error code, never text the server wrote, and `Debug` shows the same.

use std::error::Error;

use async_nats::jetstream::Error as JetStreamError;
use async_nats::jetstream::context::{
    GetStreamError, GetStreamErrorKind, PublishError, PublishErrorKind, RequestError,
    RequestErrorKind,
};
use async_nats::jetstream::stream::{
    ConsumerError, ConsumerErrorKind, RawMessageError, RawMessageErrorKind,
};
use async_nats::{ConnectError, ConnectErrorKind};
use krishiv_store::egress::EgressRefusal;

/// The consumer is gone: it was idle for too long, or its server restarted.
const CONSUMER_NOT_FOUND: u64 = 10014;

/// What one call can fail with.
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum NatsFailure {
    /// The call did not finish in time.
    #[error("the request timed out")]
    Timeout,
    /// Connecting, sending or reading failed.
    #[error("the connection failed")]
    Transport {
        /// The reason, for the log.
        detail: String,
    },
    /// No server took the request: JetStream is off, no stream takes the subject, or the stream has no leader now.
    #[error(
        "no server answers this request (is JetStream on, and does a stream take the subject?)"
    )]
    NoResponders,
    /// JetStream answered with an error.
    #[error("the server answered JetStream error {code}")]
    Server {
        /// The JetStream error code, for example 10059 for a stream that does not exist.
        code: u64,
        /// The server's message, for the log.
        detail: String,
    },
    /// The user, token or certificate was refused.
    #[error("the server refused the login")]
    Login {
        /// The server's message, for the log.
        detail: String,
    },
    /// The answer is not what the request describes.
    #[error("the server's answer could not be read: {0}")]
    Protocol(&'static str),
    /// The client could not be set up or refused the call, so nothing was sent.
    #[error("the request could not be made: {reason}")]
    Client {
        /// What is wrong, without any value of the user's.
        reason: &'static str,
        /// The cause, for the log.
        detail: String,
    },
    /// The egress policy refused the host, so nothing was sent.
    #[error("the egress policy refused the host")]
    Egress(EgressRefusal),
}

impl std::fmt::Debug for NatsFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NatsFailure({self})")
    }
}

impl NatsFailure {
    /// The failure behind an error of the client library. The library nests its errors, so the first one that says
    /// what happened is taken.
    #[must_use]
    pub fn of(error: &(dyn Error + 'static)) -> Self {
        let mut next = Some(error);
        while let Some(e) = next {
            if let Some(failure) = Self::known(e) {
                return failure;
            }
            next = e.source();
        }
        Self::Transport {
            detail: error.to_string(),
        }
    }

    /// What `error` itself says, without its causes.
    fn known(error: &(dyn Error + 'static)) -> Option<Self> {
        if let Some(e) = error.downcast_ref::<JetStreamError>() {
            return Some(Self::jetstream(e));
        }
        if let Some(e) = error.downcast_ref::<RequestError>() {
            return match e.kind() {
                RequestErrorKind::NoResponders => Some(Self::NoResponders),
                RequestErrorKind::TimedOut => Some(Self::Timeout),
                RequestErrorKind::InvalidSubject => {
                    Some(Self::invalid("a subject is not valid", e))
                }
                RequestErrorKind::Other => None,
            };
        }
        if let Some(e) = error.downcast_ref::<GetStreamError>() {
            return match e.kind() {
                GetStreamErrorKind::JetStream(e) => Some(Self::jetstream(&e)),
                GetStreamErrorKind::EmptyName | GetStreamErrorKind::InvalidStreamName => {
                    Some(Self::invalid("the stream name is not valid", e))
                }
                GetStreamErrorKind::Request => None,
            };
        }
        if let Some(e) = error.downcast_ref::<ConsumerError>() {
            return match e.kind() {
                ConsumerErrorKind::JetStream(e) => Some(Self::jetstream(&e)),
                ConsumerErrorKind::TimedOut => Some(Self::Timeout),
                _ => None,
            };
        }
        if let Some(e) = error.downcast_ref::<RawMessageError>() {
            return match e.kind() {
                RawMessageErrorKind::JetStream(e) => Some(Self::jetstream(&e)),
                RawMessageErrorKind::InvalidSubject => {
                    Some(Self::invalid("a subject is not valid", e))
                }
                _ => None,
            };
        }
        if let Some(e) = error.downcast_ref::<PublishError>() {
            return match e.kind() {
                PublishErrorKind::StreamNotFound => Some(Self::NoResponders),
                PublishErrorKind::TimedOut | PublishErrorKind::MaxAckPending => Some(Self::Timeout),
                PublishErrorKind::MaxPayloadExceeded => Some(Self::too_large()),
                _ => None,
            };
        }
        let e = error.downcast_ref::<ConnectError>()?;
        let detail = e.to_string();
        Some(match e.kind() {
            ConnectErrorKind::Authentication | ConnectErrorKind::AuthorizationViolation => {
                Self::Login { detail }
            }
            ConnectErrorKind::TimedOut => Self::Timeout,
            ConnectErrorKind::ServerParse | ConnectErrorKind::Configuration => Self::Client {
                reason: "the address or the TLS settings cannot be used",
                detail,
            },
            _ => Self::Transport { detail },
        })
    }

    fn jetstream(error: &JetStreamError) -> Self {
        Self::Server {
            code: error.error_code().0,
            detail: error.to_string(),
        }
    }

    fn invalid(reason: &'static str, error: &dyn Error) -> Self {
        Self::Client {
            reason,
            detail: error.to_string(),
        }
    }

    /// A message over the server's limit.
    pub(crate) fn too_large() -> Self {
        Self::Client {
            reason: "a message is larger than the server takes (its max_payload)",
            detail: String::new(),
        }
    }

    /// The JetStream error code, when the server answered with one.
    #[must_use]
    pub fn code(&self) -> Option<u64> {
        match self {
            Self::Server { code, .. } => Some(*code),
            _ => None,
        }
    }

    /// Whether the consumer has to be made again.
    pub(crate) fn is_consumer_gone(&self) -> bool {
        self.code() == Some(CONSUMER_NOT_FOUND)
    }

    /// Whether the same call can succeed later: the connection, an election, or a server that is out of resources.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Timeout | Self::Transport { .. } | Self::NoResponders => true,
            // Cluster incomplete, no peers, not active, not assigned, not available, not leader; insufficient
            // resources; the store refused the message; stream or consumer offline.
            Self::Server { code, .. } => {
                matches!(code, 10004..=10009 | 10023 | 10077 | 10118 | 10119)
            }
            _ => false,
        }
    }

    /// Whether the connection should be made again before the next call.
    #[must_use]
    pub fn needs_reconnect(&self) -> bool {
        matches!(self, Self::Timeout | Self::Transport { .. })
    }

    /// The part of the failure that belongs in the log and not in an error message.
    #[must_use]
    pub fn log_detail(&self) -> &str {
        match self {
            Self::Transport { detail }
            | Self::Server { detail, .. }
            | Self::Login { detail }
            | Self::Client { detail, .. } => detail,
            _ => "",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(code: u64) -> NatsFailure {
        NatsFailure::Server {
            code,
            detail: "secret text".to_owned(),
        }
    }

    #[test]
    fn the_server_s_text_is_only_for_the_log() {
        let failure = server(10059);
        assert_eq!(
            failure.to_string(),
            "the server answered JetStream error 10059"
        );
        assert_eq!(
            format!("{failure:?}"),
            "NatsFailure(the server answered JetStream error 10059)"
        );
        assert_eq!(failure.log_detail(), "secret text");
        assert_eq!(failure.code(), Some(10059));
    }

    #[test]
    fn an_election_is_transient_and_a_missing_stream_is_not() {
        for code in [10008, 10023, 10077] {
            assert!(server(code).is_transient() && !server(code).needs_reconnect());
        }
        for code in [10014, 10039, 10059, 10060, 10071] {
            assert!(!server(code).is_transient(), "{code}");
        }
        assert!(server(10014).is_consumer_gone() && !server(10059).is_consumer_gone());
        assert!(NatsFailure::NoResponders.is_transient());
        assert!(!NatsFailure::NoResponders.needs_reconnect());
        assert!(NatsFailure::Timeout.needs_reconnect());
    }

    #[test]
    fn the_failure_is_found_behind_the_library_s_errors() {
        let refused: JetStreamError =
            serde_json::from_str(r#"{"code":404,"err_code":10059,"description":"secret"}"#)
                .unwrap();
        let nested = RequestError::with_source(RequestErrorKind::Other, refused);
        let nested = GetStreamError::with_source(GetStreamErrorKind::Request, nested);
        assert_eq!(NatsFailure::of(&nested).code(), Some(10059));
        let request = |kind| {
            NatsFailure::of(&ConsumerError::with_source(
                ConsumerErrorKind::Request,
                RequestError::new(kind),
            ))
        };
        assert_eq!(request(RequestErrorKind::TimedOut), NatsFailure::Timeout);
        assert_eq!(
            request(RequestErrorKind::NoResponders),
            NatsFailure::NoResponders
        );
        let login = NatsFailure::of(&ConnectError::new(ConnectErrorKind::AuthorizationViolation));
        assert!(matches!(login, NatsFailure::Login { .. }));
        let other = NatsFailure::of(&std::io::Error::other("secret"));
        assert_eq!(other.to_string(), "the connection failed");
    }
}
