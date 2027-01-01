// SPDX-License-Identifier: Apache-2.0
//! What can go wrong between the client and a broker.

use std::fmt;

use krishiv_store::egress::EgressRefusal;

/// The broker's reason codes of MQTT 5 that the connector decides on.
pub(crate) mod reason {
    pub(crate) const SUCCESS: u8 = 0x00;
    pub(crate) const UNSPECIFIED: u8 = 0x80;
    pub(crate) const BAD_LOGIN: u8 = 0x86;
    pub(crate) const NOT_AUTHORIZED: u8 = 0x87;
    pub(crate) const SERVER_UNAVAILABLE: u8 = 0x88;
    pub(crate) const SERVER_BUSY: u8 = 0x89;
    pub(crate) const SHUTTING_DOWN: u8 = 0x8b;
    pub(crate) const KEEP_ALIVE: u8 = 0x8d;
    pub(crate) const TAKEN_OVER: u8 = 0x8e;
    pub(crate) const UNKNOWN_PACKET_ID: u8 = 0x92;
    pub(crate) const QUOTA: u8 = 0x97;
    pub(crate) const RATE: u8 = 0x9f;
    pub(crate) const MAX_CONNECT_TIME: u8 = 0xa0;
}

/// A failed exchange with the broker. The text names a kind or the broker's code, never the broker's words; those are
/// in [`MqttError::log_detail`].
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub(crate) enum MqttError {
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
        /// The reason code of MQTT 5; the return codes of 3.1.1 are translated.
        code: u8,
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
    /// The connection is gone.
    #[error("the broker closed the connection")]
    Closed,
}

impl MqttError {
    pub(crate) fn service(code: u8, message: impl Into<String>) -> Self {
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

    /// Whether the same request can succeed later.
    pub(crate) fn is_transient(&self) -> bool {
        match self {
            Self::Timeout | Self::Transport { .. } | Self::Closed => true,
            Self::Service { code, .. } => matches!(
                *code,
                reason::UNSPECIFIED
                    | reason::SERVER_UNAVAILABLE
                    | reason::SERVER_BUSY
                    | reason::SHUTTING_DOWN
                    | reason::KEEP_ALIVE
                    | reason::QUOTA
                    | reason::RATE
                    | reason::MAX_CONNECT_TIME
            ),
            Self::Protocol(_) | Self::Client { .. } | Self::Egress(_) => false,
        }
    }

    /// Text for the log only. It can hold names of the broker's topics.
    pub(crate) fn log_detail(&self) -> &str {
        match self {
            Self::Transport { detail } | Self::Client { detail, .. } => detail,
            Self::Service { message, .. } => message,
            _ => "",
        }
    }
}

impl fmt::Debug for MqttError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MqttError({self})")
    }
}

fn code_name(code: u8) -> String {
    let name = match code {
        reason::UNSPECIFIED => "unspecified error",
        0x81 => "malformed packet",
        0x82 => "protocol error",
        0x83 => "implementation specific error",
        0x84 => "unsupported protocol version",
        0x85 => "client identifier not valid",
        reason::BAD_LOGIN => "bad user name or password",
        reason::NOT_AUTHORIZED => "not authorized",
        reason::SERVER_UNAVAILABLE => "server unavailable",
        reason::SERVER_BUSY => "server busy",
        0x8a => "banned",
        reason::SHUTTING_DOWN => "server shutting down",
        0x8c => "bad authentication method",
        reason::KEEP_ALIVE => "keep alive timeout",
        reason::TAKEN_OVER => "session taken over",
        0x8f => "topic filter invalid",
        0x90 => "topic name invalid",
        reason::UNKNOWN_PACKET_ID => "packet identifier not found",
        0x93 => "receive maximum exceeded",
        0x95 => "packet too large",
        0x96 => "message rate too high",
        reason::QUOTA => "quota exceeded",
        0x98 => "administrative action",
        0x99 => "payload format invalid",
        0x9a => "retain not supported",
        0x9b => "QoS not supported",
        0x9c => "use another server",
        0x9d => "server moved",
        0x9e => "shared subscriptions not supported",
        reason::RATE => "connection rate exceeded",
        reason::MAX_CONNECT_TIME => "maximum connect time",
        0xa2 => "wildcard subscriptions not supported",
        _ => return format!("reason code 0x{code:02x}"),
    };
    format!("0x{code:02x} ({name})")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_text_has_the_code_and_not_the_brokers_words() {
        let e = MqttError::service(reason::NOT_AUTHORIZED, "topic acme/secret");
        assert_eq!(e.to_string(), "the broker answered 0x87 (not authorized)");
        assert!(!format!("{e:?}").contains("acme"));
        assert_eq!(e.log_detail(), "topic acme/secret");
        assert_eq!(
            MqttError::service(0xff, "").to_string(),
            "the broker answered reason code 0xff"
        );
    }

    #[test]
    fn a_busy_broker_is_worth_another_attempt_and_a_refused_login_is_not() {
        let of = |code: u8| MqttError::service(code, "").is_transient();
        assert!(of(reason::SERVER_BUSY) && of(reason::SHUTTING_DOWN));
        assert!(!of(reason::BAD_LOGIN) && !of(reason::TAKEN_OVER));
        assert!(MqttError::Closed.is_transient());
        assert!(!MqttError::Protocol("x").is_transient());
    }
}
