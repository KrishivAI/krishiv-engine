// SPDX-License-Identifier: Apache-2.0
//! What a call to a Lance Namespace server can fail with, and the Krishiv error it becomes. Nothing the server says
//! in free text reaches a Krishiv error; the detail goes to the log, target `krishiv::catalog`.

use krishiv_common::error::{
    KrishivCatalogDelegationUnavailable, KrishivCatalogFailure, KrishivCatalogLimitExceeded,
    KrishivError,
};

use super::config::NamespaceLimits;
use crate::http::error::{HttpError, HttpLimit};

/// The protocol's error codes the client acts on (`ErrorResponse.code`).
pub(crate) mod code {
    pub(crate) const UNSUPPORTED: i64 = 0;
    pub(crate) const NAMESPACE_NOT_FOUND: i64 = 1;
    pub(crate) const NAMESPACE_EXISTS: i64 = 2;
    pub(crate) const NAMESPACE_NOT_EMPTY: i64 = 3;
    pub(crate) const TABLE_NOT_FOUND: i64 = 4;
    pub(crate) const TABLE_EXISTS: i64 = 5;
}

/// What a call can fail with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NamespaceError {
    /// The shared client or a token source failed.
    Http(HttpError),
    /// The server answered with an error status; `code` is the protocol's error code, if the body has one.
    Status {
        status: u16,
        code: Option<i64>,
        message: Option<String>,
    },
    /// The response is not what the protocol says.
    Protocol(&'static str),
    /// A listing has more entries than the limit.
    Entries,
    /// A listing has more pages than the limit.
    Pages,
}

impl From<HttpError> for NamespaceError {
    fn from(error: HttpError) -> Self {
        Self::Http(error)
    }
}

/// Longest detail a log line carries.
const LOGGED_DETAIL_CHARS: usize = 300;

fn shortened(text: &str) -> String {
    let mut out: String = text.chars().take(LOGGED_DETAIL_CHARS).collect();
    if text.chars().count() > LOGGED_DETAIL_CHARS {
        out.push('…');
    }
    out
}

pub(crate) fn quoted(part: &str) -> String {
    format!("`{}`", part.replace('`', "``"))
}

impl NamespaceError {
    /// Whether the server said the object is not there: a 404 with the protocol's own code. Any other 404 (a wrong
    /// base URL, a proxy) is a failure, not an absent object.
    pub(crate) fn is_absent(&self) -> bool {
        matches!(
            self,
            Self::Status {
                status: 404,
                code: Some(code::NAMESPACE_NOT_FOUND | code::TABLE_NOT_FOUND),
                ..
            }
        )
    }

    /// The protocol's error code, when the server sent one.
    pub(crate) fn code(&self) -> Option<i64> {
        match self {
            Self::Status { code, .. } => *code,
            _ => None,
        }
    }

    /// Whether the server does not have the operation.
    fn is_unsupported(&self) -> bool {
        matches!(
            self,
            Self::Status {
                code: Some(code::UNSUPPORTED),
                ..
            } | Self::Status { status: 406, .. }
        )
    }

    /// A short description for the log; never a credential.
    fn detail(&self) -> String {
        match self {
            Self::Http(e) => match e {
                HttpError::Timeout => "the request timed out".to_owned(),
                HttpError::Limit(l) => format!("limit exceeded: {l:?}"),
                HttpError::Redirect(s) => format!("a redirect ({s}), which is not followed"),
                HttpError::Status(s) => format!("the token endpoint answered HTTP {s}"),
                HttpError::TokenRefused { status, error } => format!(
                    "the token endpoint refused the client credentials: HTTP {status} {}",
                    error.as_deref().unwrap_or("(no error code)")
                ),
                HttpError::Protocol(d) => format!("protocol: {}", shortened(d)),
                HttpError::Transport(d) => format!("transport: {}", shortened(d)),
                HttpError::Client { detail, .. } => format!("HTTP client: {}", shortened(detail)),
                HttpError::Egress(refusal) => format!("egress policy: {refusal}"),
                HttpError::TokenFile(d) => format!("token file: {}", shortened(d)),
                HttpError::Delegation(d) => format!("delegation: {}", shortened(d)),
                HttpError::DelegationLimit { what, value, .. } => {
                    format!("limit exceeded: {value} {what}")
                }
            },
            Self::Status {
                status,
                code,
                message,
            } => format!(
                "HTTP {status}, error code {}: {}",
                code.map_or_else(|| "(none)".to_owned(), |c| c.to_string()),
                shortened(message.as_deref().unwrap_or(""))
            ),
            Self::Protocol(d) => format!("protocol: {d}"),
            Self::Entries => "limit exceeded: entries".to_owned(),
            Self::Pages => "limit exceeded: pages".to_owned(),
        }
    }

    /// The reason a user is told.
    fn reason(&self) -> String {
        if self.is_unsupported() {
            return "the server does not support this operation".to_owned();
        }
        match self {
            Self::Http(HttpError::Client {
                no_tls_roots: true, ..
            }) => "the HTTP client could not be built: no TLS root certificates were found \
                   (install the CA certificates, or point SSL_CERT_FILE at a bundle)"
                .to_owned(),
            Self::Http(HttpError::Client { .. }) => {
                "the HTTP client could not be built; the server log has the detail (target \
                 `krishiv::catalog`)"
                    .to_owned()
            }
            Self::Http(HttpError::Egress(_)) => "the egress policy refused the host".to_owned(),
            Self::Http(HttpError::TokenFile(_)) => {
                "the catalog's token file could not be read".to_owned()
            }
            Self::Http(HttpError::TokenRefused { status, .. }) => {
                format!("the token endpoint refused the client credentials (HTTP {status})")
            }
            _ => "the call failed; the server log has the detail (target `krishiv::catalog`)"
                .to_owned(),
        }
    }

    /// The limit this failure ran into: what is counted, its value, how to raise it.
    fn limit(&self, limits: &NamespaceLimits) -> Option<(&'static str, usize, &'static str)> {
        Some(match self {
            Self::Http(HttpError::Limit(HttpLimit::Bytes)) => (
                "bytes in one response",
                limits.max_response_bytes,
                "a higher `krishiv.catalog.maxMetadataBytes`",
            ),
            Self::Http(HttpError::Limit(HttpLimit::Depth)) => (
                "the nesting depth of a response",
                limits.max_depth,
                "a higher depth limit, which is not a setting yet",
            ),
            Self::Entries => (
                "entries in one listing",
                limits.max_list_entries,
                "a higher listing limit, which is not a setting yet",
            ),
            Self::Pages => (
                "pages in one listing",
                limits.max_pages,
                "a higher page limit, which is not a setting yet",
            ),
            _ => return None,
        })
    }

    /// The Krishiv error for this failure of `catalog` while it worked on `relation` (a quoted name). Logs the
    /// detail on `krishiv::catalog`.
    pub(crate) fn into_error(
        self,
        catalog: &str,
        relation: &str,
        limits: &NamespaceLimits,
    ) -> KrishivError {
        if let Some((what, value, config)) = self.limit(limits) {
            return KrishivCatalogLimitExceeded {
                source: format!(
                    "The response of the Lance namespace {} for {relation}",
                    quoted(catalog)
                ),
                limit: what.to_owned(),
                value: value.to_string(),
                config: config.to_owned(),
            }
            .into();
        }
        match self {
            Self::Http(HttpError::Delegation(reason)) => KrishivCatalogDelegationUnavailable {
                catalog: quoted(catalog),
                reason,
            }
            .into(),
            Self::Http(HttpError::DelegationLimit {
                what,
                value,
                config,
            }) => KrishivCatalogLimitExceeded {
                source: format!(
                    "Delegated access to the Lance namespace {} for this user",
                    quoted(catalog)
                ),
                limit: what.to_owned(),
                value: value.to_string(),
                config: format!("a higher `{config}`"),
            }
            .into(),
            error => {
                tracing::warn!(
                    target: "krishiv::catalog",
                    catalog,
                    relation,
                    detail = error.detail().as_str(),
                    "a Lance namespace call failed"
                );
                KrishivCatalogFailure {
                    catalog: quoted(catalog),
                    relation_name: relation.to_owned(),
                    reason: error.reason(),
                }
                .into()
            }
        }
    }
}
