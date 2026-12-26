// SPDX-License-Identifier: Apache-2.0
//! What can go wrong between the client and a server.

use std::fmt;

use krishiv_store::egress::EgressRefusal;

/// A failed exchange with the cluster. The text names a kind or the server's code, never the server's words; those are
/// in [`FlussError::log_detail`].
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub(crate) enum FlussError {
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
        /// The number in the protocol's list of errors.
        code: i32,
        /// The server's words.
        message: String,
    },
    /// The server sent bytes that are not the protocol.
    #[error("the server's answer cannot be read: {0}")]
    Protocol(&'static str),
    /// Something of the table this connector cannot do. The text is ours and names the user's own table or column.
    #[error("{0}")]
    Unsupported(String),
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

impl FlussError {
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

    /// The number of the server's error.
    pub(crate) fn code(&self) -> Option<i32> {
        match self {
            Self::Service { code, .. } => Some(*code),
            _ => None,
        }
    }

    /// Whether the same request can succeed later. The codes are those of the upstream client's list,
    /// a fenced leader and a login that the server asks to repeat.
    pub(crate) fn is_transient(&self) -> bool {
        match self {
            Self::Timeout | Self::Transport { .. } | Self::Closed => true,
            Self::Service { code, .. } => TRANSIENT.contains(code),
            Self::Protocol(_) | Self::Unsupported(_) | Self::Client { .. } | Self::Egress(_) => {
                false
            }
        }
    }

    /// Whether the bucket's leader has to be looked up again.
    pub(crate) fn is_moved(&self) -> bool {
        match self {
            Self::Transport { .. } | Self::Closed | Self::Timeout => true,
            Self::Service { code, .. } => {
                matches!(
                    *code,
                    NOT_LEADER | UNKNOWN_TABLE_OR_BUCKET | LEADER_NOT_AVAILABLE | FENCED_LEADER
                )
            }
            _ => false,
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

impl fmt::Debug for FlussError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FlussError({self})")
    }
}

pub(crate) const TABLE_NOT_EXIST: i32 = 7;
pub(crate) const NOT_LEADER: i32 = 12;
pub(crate) const OFFSET_OUT_OF_RANGE: i32 = 19;
pub(crate) const UNKNOWN_TABLE_OR_BUCKET: i32 = 21;
pub(crate) const FENCED_LEADER: i32 = 24;
pub(crate) const PARTITION_NOT_EXISTS: i32 = 36;
pub(crate) const INVALID_TIMESTAMP: i32 = 38;
pub(crate) const LEADER_NOT_AVAILABLE: i32 = 44;

/// The codes upstream's client retries, and 24 (fenced leader epoch) and 51 (retriable login), which a new look-up
/// or login resolves.
const TRANSIENT: [i32; 19] = [
    1, 3, 9, 10, 11, 12, 14, 21, 24, 25, 26, 28, 29, 44, 51, 65, 70, 72, 73,
];

/// The protocol's errors that this client can meet.
const NAMES: [(i32, &str); 43] = [
    (-1, "UnknownServerError"),
    (1, "NetworkException"),
    (2, "UnsupportedVersion"),
    (3, "CorruptMessage"),
    (4, "DatabaseNotExist"),
    (7, "TableNotExist"),
    (9, "SchemaNotExist"),
    (10, "LogStorage"),
    (11, "KvStorage"),
    (12, "NotLeaderOrFollower"),
    (13, "RecordTooLarge"),
    (14, "CorruptRecord"),
    (15, "InvalidTable"),
    (18, "InvalidRequiredAcks"),
    (19, "LogOffsetOutOfRange"),
    (20, "NonPrimaryKeyTable"),
    (21, "UnknownTableOrBucket"),
    (24, "FencedLeaderEpoch"),
    (25, "RequestTimeOut"),
    (26, "Storage"),
    (28, "NotEnoughReplicasAfterAppend"),
    (29, "NotEnoughReplicas"),
    (30, "SecurityToken"),
    (31, "OutOfOrderSequence"),
    (32, "DuplicateSequence"),
    (33, "UnknownWriterId"),
    (34, "InvalidColumnProjection"),
    (35, "InvalidTargetColumn"),
    (36, "PartitionNotExists"),
    (37, "TableNotPartitioned"),
    (38, "InvalidTimestamp"),
    (44, "LeaderNotAvailable"),
    (46, "Authenticate"),
    (47, "SecurityDisabled"),
    (48, "Authorization"),
    (51, "RetriableAuthenticate"),
    (65, "NotCoordinatorLeader"),
    (70, "DiskWriteLocked"),
    (72, "StorageBackpressure"),
    (73, "HistoricalPartitionThrottled"),
    (74, "InvalidBucketRouting"),
    (81, "InvalidRequest"),
    (53, "LakeSnapshotNotExist"),
];

fn code_name(code: i32) -> String {
    NAMES
        .iter()
        .find(|(known, _)| *known == code)
        .map_or_else(|| format!("error {code}"), |(_, name)| (*name).to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_text_has_the_code_and_not_the_servers_words() {
        let e = FlussError::service(TABLE_NOT_EXIST, "table acme.secret");
        assert_eq!(e.to_string(), "the server answered TableNotExist");
        assert!(!format!("{e:?}").contains("acme"));
        assert_eq!(e.log_detail(), "table acme.secret");
        assert_eq!(
            FlussError::service(999, "").to_string(),
            "the server answered error 999"
        );
    }

    #[test]
    fn a_moved_leader_is_worth_another_attempt_and_a_refused_login_is_not() {
        let of = |code: i32| FlussError::service(code, "").is_transient();
        assert!(of(NOT_LEADER) && of(LEADER_NOT_AVAILABLE) && of(51));
        assert!(!of(46) && !of(48) && !of(TABLE_NOT_EXIST) && !of(OFFSET_OUT_OF_RANGE));
        assert!(FlussError::Closed.is_transient());
        assert!(!FlussError::Protocol("x").is_transient());
    }
}
