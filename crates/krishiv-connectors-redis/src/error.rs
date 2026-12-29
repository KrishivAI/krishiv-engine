// SPDX-License-Identifier: Apache-2.0
//! What a call to Redis can fail with. The server's own message is kept for the log only: `Display` names the kind of
//! failure and the server's error code, never text the server wrote, and `Debug` shows the same.

use krishiv_store::egress::EgressRefusal;
use redis::ErrorKind;

/// What one call can fail with.
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RedisFailure {
    /// The call did not finish in time.
    #[error("the request timed out")]
    Timeout,
    /// Connecting, sending or reading failed.
    #[error("the connection failed")]
    Transport {
        /// The reason, for the log.
        detail: String,
    },
    /// The server answered with an error.
    #[error("the server answered {}", code.as_deref().unwrap_or("an error without a code"))]
    Server {
        /// The error code, for example `WRONGTYPE`.
        code: Option<String>,
        /// The server's message, for the log.
        detail: String,
    },
    /// The user name or the password was refused.
    #[error("the server refused the user name or the password")]
    Login {
        /// The server's message, for the log.
        detail: String,
    },
    /// The answer is not what the command describes.
    #[error("the server's answer could not be read: {0}")]
    Protocol(&'static str),
    /// The client could not be set up, so nothing was sent.
    #[error("the client could not be set up: {reason}")]
    Client {
        /// What is wrong, without any value of the user's.
        reason: &'static str,
        /// The cause, for the log.
        detail: String,
    },
    /// The cluster sent the command from node to node and never took it.
    #[error("the cluster redirected the command too often")]
    Redirects,
    /// The egress policy refused the host, so nothing was sent.
    #[error("the egress policy refused the host: {0}")]
    Egress(EgressRefusal),
}

impl std::fmt::Debug for RedisFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RedisFailure({self})")
    }
}

impl RedisFailure {
    /// The failure behind an error of the client library.
    #[must_use]
    pub fn of(error: &redis::RedisError) -> Self {
        let detail = error.to_string();
        if let Some(refusal) = EgressRefusal::find_in(error) {
            return Self::Egress(refusal);
        }
        if error.is_timeout() {
            return Self::Timeout;
        }
        match error.kind() {
            ErrorKind::AuthenticationFailed => Self::Login { detail },
            ErrorKind::Io => Self::Transport { detail },
            ErrorKind::Parse | ErrorKind::UnexpectedReturnType => {
                Self::Protocol("it is not a valid reply")
            }
            ErrorKind::Server(_) | ErrorKind::Extension => Self::Server {
                code: error.code().filter(|c| is_code(c)).map(str::to_owned),
                detail,
            },
            ErrorKind::InvalidClientConfig => Self::Client {
                reason: "the TLS settings or the certificates cannot be used",
                detail,
            },
            _ => Self::Client {
                reason: "the client library refused the call",
                detail,
            },
        }
    }

    /// The server's error code, when it answered with one.
    #[must_use]
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Server { code, .. } => code.as_deref(),
            _ => None,
        }
    }

    /// Whether the same call can succeed later: the connection, a failover, or a server that is starting.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Timeout | Self::Transport { .. } | Self::Redirects => true,
            Self::Server { .. } => matches!(
                self.code(),
                Some(
                    "BUSY"
                        | "CLUSTERDOWN"
                        | "LOADING"
                        | "MASTERDOWN"
                        | "NOREPLICAS"
                        | "READONLY"
                        | "TRYAGAIN"
                )
            ),
            _ => false,
        }
    }

    /// Whether the connection should be made again before the next call. A server that became a replica answers
    /// `READONLY` for as long as the connection lives, though the name already leads to the new master.
    #[must_use]
    pub fn needs_reconnect(&self) -> bool {
        matches!(
            self,
            Self::Timeout | Self::Transport { .. } | Self::Redirects
        ) || matches!(self.code(), Some("READONLY" | "MASTERDOWN" | "CLUSTERDOWN"))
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

/// Whether `code` is a word such as `WRONGTYPE` and not the beginning of a sentence.
fn is_code(code: &str) -> bool {
    (1..=32).contains(&code.len())
        && code
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(code: &str) -> RedisFailure {
        RedisFailure::Server {
            code: Some(code.to_owned()),
            detail: "secret text".to_owned(),
        }
    }

    #[test]
    fn the_server_s_text_is_only_for_the_log() {
        let failure = server("WRONGTYPE");
        assert_eq!(failure.to_string(), "the server answered WRONGTYPE");
        assert_eq!(
            format!("{failure:?}"),
            "RedisFailure(the server answered WRONGTYPE)"
        );
        assert_eq!(failure.log_detail(), "secret text");
        assert!(is_code("MOVED") && !is_code("User") && !is_code("") && !is_code(&"A".repeat(33)));
    }

    #[test]
    fn a_failover_is_transient_and_a_wrong_command_is_not() {
        assert!(server("LOADING").is_transient() && !server("LOADING").needs_reconnect());
        assert!(server("READONLY").is_transient() && server("READONLY").needs_reconnect());
        assert!(RedisFailure::Timeout.needs_reconnect());
        for code in ["WRONGTYPE", "NOPERM", "OOM"] {
            assert!(!server(code).is_transient(), "{code}");
        }
    }
}
