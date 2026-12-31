// SPDX-License-Identifier: Apache-2.0
//! The codec's error type.

/// Why a plan could not be encoded or decoded. Messages name structure
/// (a node, a field, an option key), never a value: a plan may hold
/// literals and options that are sensitive (ADR 0038).
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum CodecError {
    /// The plan holds something `krishiv.plan.v1` cannot carry: an
    /// unresolved expression, an inline secret, a URL with credentials.
    #[error("cannot encode the plan: {0}")]
    Unsupported(String),
    /// The bytes are not a valid `krishiv.plan.v1` plan: malformed
    /// protobuf, a reference out of range, a count that does not match.
    #[error("corrupt plan: {0}")]
    Corrupt(String),
    /// A plan written before the feature header that needs a newer reader
    /// version than the frozen format version.
    #[error("the plan needs reader version {required}, this reader implements {supported}")]
    TooNew {
        /// The writer's `min_reader_version`.
        required: u32,
        /// The version this reader implements.
        supported: u32,
    },
    /// The plan is of a wire epoch this reader does not implement.
    #[error("the plan is of epoch {epoch}, this reader implements epoch {supported}")]
    UnsupportedEpoch {
        /// The plan's epoch.
        epoch: u32,
        /// The epoch this reader implements.
        supported: u32,
    },
    /// The plan uses features this reader does not implement (ids unknown to
    /// it, or left out of its [`ReaderFeatures`](crate::ReaderFeatures)).
    #[error("the plan uses features [{}] that this reader does not implement", missing.join(", "))]
    UnsupportedFeatures {
        /// The ids of the missing features, sorted.
        missing: Vec<String>,
    },
    /// The plan is larger or deeper than the decoder's [`Limits`](crate::Limits).
    #[error("the plan exceeds a decode limit: {0}")]
    Limit(String),
    /// The plan reads through an SDK connector (`ReadSource::Connector`).
    /// Connectors run in embedded and single-process server mode only in 0.4
    /// (IE-11d E7), so a plan that would travel to a worker is refused here.
    #[error(
        "the connector {connector} cannot be shipped in a plan: connectors run only in embedded and single-process server mode"
    )]
    ConnectorUnavailable {
        /// The connector's registered name.
        connector: String,
    },
}

impl CodecError {
    /// The engine error of a refusal that has a Krishiv error class
    /// (`KRISHIV_CONNECTOR_UNAVAILABLE`); `None` for every other error.
    #[must_use]
    pub fn krishiv_error(&self) -> Option<krishiv_common::error::KrishivError> {
        match self {
            Self::ConnectorUnavailable { connector } => Some(
                krishiv_common::error::KrishivConnectorUnavailable {
                    connector: connector.clone(),
                    reason: "a plan holding a connector read cannot be encoded for a worker."
                        .to_owned(),
                }
                .into(),
            ),
            _ => None,
        }
    }

    /// The engine error of a plan that `node` cannot read because another
    /// release wrote it, and of every error that has a class of its own;
    /// `None` for the rest.
    #[must_use]
    pub fn krishiv_error_at(&self, node: &str) -> Option<krishiv_common::error::KrishivError> {
        use krishiv_common::error::{
            KrishivProtocolFeatureUnsupported, KrishivProtocolVersionUnsupported,
        };
        let version = |found: String, max: String| {
            KrishivProtocolVersionUnsupported {
                node: node.to_owned(),
                found,
                min: "1".to_owned(),
                max,
                hint: "The number is that of the plan format: upgrade Krishiv on that node."
                    .to_owned(),
            }
            .into()
        };
        match self {
            Self::TooNew {
                required,
                supported,
            } => Some(version(required.to_string(), supported.to_string())),
            Self::UnsupportedEpoch { epoch, supported } => {
                Some(version(epoch.to_string(), supported.to_string()))
            }
            Self::UnsupportedFeatures { missing } => Some(
                KrishivProtocolFeatureUnsupported {
                    node: node.to_owned(),
                    features: missing.join(", "),
                }
                .into(),
            ),
            _ => self.krishiv_error(),
        }
    }
}

/// A [`CodecError::Corrupt`].
pub(crate) fn corrupt(what: impl Into<String>) -> CodecError {
    CodecError::Corrupt(what.into())
}

/// Result of the codec.
pub type Result<T> = std::result::Result<T, CodecError>;
