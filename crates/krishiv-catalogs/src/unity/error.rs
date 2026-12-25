// SPDX-License-Identifier: Apache-2.0
//! What a call to a Unity Catalog server can fail with, and the Krishiv error each becomes (design P3-lakehouse §5.6):
//! a limit is `KRISHIV_CATALOG_LIMIT_EXCEEDED`, anything else `KRISHIV_CATALOG_FAILURE`, both naming the catalog and
//! the relation, with the detail in the log only (cut short). A server's own message never reaches the error text.

use krishiv_common::error::{
    KrishivCatalogDelegationUnavailable, KrishivCatalogFailure, KrishivCatalogLimitExceeded,
    KrishivError,
};

use super::config::UnityLimits;
use crate::http::error::{HttpError, HttpLimit};

/// Which limit a call ran into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnityLimit {
    /// The response body is larger than `max_response_bytes`.
    Bytes,
    /// The JSON nests deeper than `max_depth`.
    Depth,
    /// A listing returned more than `max_list_entries` entries over its pages.
    Entries,
    /// A listing took more than `max_pages` pages.
    Pages,
    /// A table has more columns than `max_columns`.
    Columns,
}

/// What a call can fail with.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum UnityError {
    /// The call did not finish within `request_timeout`.
    Timeout,
    /// A limit of [`UnityLimits`] was exceeded: nothing was loaded.
    Limit(UnityLimit),
    /// The server answered with a redirect, which is never followed.
    Redirect(u16),
    /// The server answered with an error status; `code` and `message` are the body's `error_code` and `message`, or the
    /// `error.type` and `error.message` of the Delta API's form.
    Status {
        /// The HTTP status.
        status: u16,
        /// The body's `error_code` or `error.type`, when it had one.
        code: Option<String>,
        /// The body's `message` or `error.message`, when it had one (log only).
        message: Option<String>,
    },
    /// The response is not what the API says (bad JSON, a missing field, a compressed body, a listing that repeats
    /// its page token).
    Protocol(String),
    /// Connecting or reading failed.
    Transport(String),
    /// The HTTP client could not be built, so nothing was ever sent (SK3 E1, as Iceberg REST's).
    Client {
        /// The builder's reason, for the log.
        detail: String,
        /// The system trust store is empty (`krishiv_store::is_missing_tls_roots`).
        no_tls_roots: bool,
    },
    /// The egress policy refused the host, before anything was sent (SK3 E1).
    Egress(krishiv_store::egress::EgressRefusal),
    /// The token endpoint refused the client credentials; `error` is the OAuth `error` code only (UC-5).
    TokenRefused {
        /// The HTTP status.
        status: u16,
        /// The OAuth2 `error` code (`invalid_client`, ...), never `error_description`.
        error: Option<String>,
    },
    /// The catalog's `token = file:` could not be read when a request needed it (as Iceberg REST's); nothing was
    /// sent. The reason names no path and no token.
    TokenFile(String),
    /// A delegated catalog has no usable user token, or the IdP refused the exchange (UC-5, as Iceberg REST's). The
    /// reason is Krishiv's own text: at most an OAuth `error` code, never a token or `error_description`.
    Delegation(String),
    /// A token-exchange limit was reached.
    DelegationLimit {
        /// What is counted.
        what: &'static str,
        /// The limit.
        value: usize,
        /// The key that sets it.
        config: &'static str,
    },
}

impl From<HttpError> for UnityError {
    /// Variant for variant; a token endpoint's bare status becomes a status with no UC error code.
    fn from(e: HttpError) -> Self {
        match e {
            HttpError::Timeout => Self::Timeout,
            HttpError::Limit(HttpLimit::Bytes) => Self::Limit(UnityLimit::Bytes),
            HttpError::Limit(HttpLimit::Depth) => Self::Limit(UnityLimit::Depth),
            HttpError::Redirect(s) => Self::Redirect(s),
            HttpError::Status(status) => Self::Status {
                status,
                code: None,
                message: None,
            },
            HttpError::TokenRefused { status, error } => Self::TokenRefused { status, error },
            HttpError::Protocol(d) => Self::Protocol(d),
            HttpError::Transport(d) => Self::Transport(d),
            HttpError::Client {
                detail,
                no_tls_roots,
            } => Self::Client {
                detail,
                no_tls_roots,
            },
            HttpError::Egress(r) => Self::Egress(r),
            HttpError::TokenFile(d) => Self::TokenFile(d),
            HttpError::Delegation(d) => Self::Delegation(d),
            HttpError::DelegationLimit {
                what,
                value,
                config,
            } => Self::DelegationLimit {
                what,
                value,
                config,
            },
        }
    }
}

/// Longest detail a log line carries.
const LOGGED_DETAIL_CHARS: usize = 300;

pub(crate) fn shortened(text: &str) -> String {
    let mut out: String = text.chars().take(LOGGED_DETAIL_CHARS).collect();
    if text.chars().count() > LOGGED_DETAIL_CHARS {
        out.push('…');
    }
    out
}

pub(crate) fn quoted(part: &str) -> String {
    format!("`{}`", part.replace('`', "``"))
}

impl UnityError {
    /// A short description for the log; never the token.
    #[must_use]
    pub fn detail(&self) -> String {
        match self {
            Self::Timeout => "the request timed out".to_owned(),
            Self::Limit(l) => format!("limit exceeded: {l:?}"),
            Self::Redirect(s) => format!("a redirect ({s}), which is not followed"),
            Self::Status {
                status,
                code,
                message,
            } => format!(
                "HTTP {status} {}: {}",
                code.as_deref().unwrap_or("(no error code)"),
                shortened(message.as_deref().unwrap_or(""))
            ),
            Self::Protocol(d) => format!("protocol: {}", shortened(d)),
            Self::Transport(d) => format!("transport: {}", shortened(d)),
            Self::Client { detail, .. } => format!("HTTP client: {}", shortened(detail)),
            Self::Egress(refusal) => format!("egress policy: {refusal}"),
            Self::TokenRefused { status, error } => format!(
                "the token endpoint refused the client credentials: HTTP {status} {}",
                error.as_deref().unwrap_or("(no error code)")
            ),
            Self::TokenFile(d) => format!("token file: {}", shortened(d)),
            Self::Delegation(d) => format!("delegation: {}", shortened(d)),
            Self::DelegationLimit { what, value, .. } => format!("limit exceeded: {value} {what}"),
        }
    }

    /// The reason a user is told: the kind when nothing was sent (the client, the egress policy), so
    /// a missing trust store or a refused host is not read as a server failure; else only where the
    /// detail is.
    fn reason(&self) -> String {
        match self {
            Self::Client {
                no_tls_roots: true, ..
            } => "the HTTP client could not be built: no TLS root certificates were found \
                  (install the CA certificates, or point SSL_CERT_FILE at a bundle)"
                .to_owned(),
            Self::Client { .. } => {
                "the HTTP client could not be built; the server log has the detail (target \
                 `krishiv::catalog`)"
                    .to_owned()
            }
            Self::Egress(_) => "the egress policy refused the host".to_owned(),
            Self::TokenFile(_) => "the catalog's token file could not be read".to_owned(),
            Self::TokenRefused { status, .. } => {
                format!("the token endpoint refused the client credentials (HTTP {status})")
            }
            _ => "the call failed; the server log has the detail (target `krishiv::catalog`)"
                .to_owned(),
        }
    }

    /// The Krishiv error for this failure of `catalog` while it loaded `relation` (a quoted name). Logs the detail
    /// on `krishiv::catalog`.
    #[must_use]
    pub fn into_error(self, catalog: &str, relation: &str, limits: &UnityLimits) -> KrishivError {
        match self {
            Self::Delegation(reason) => {
                return KrishivCatalogDelegationUnavailable {
                    catalog: quoted(catalog),
                    reason,
                }
                .into();
            }
            Self::DelegationLimit {
                what,
                value,
                config,
            } => {
                return KrishivCatalogLimitExceeded {
                    source: format!(
                        "Delegated access to the Unity catalog {} for this user",
                        quoted(catalog)
                    ),
                    limit: what.to_owned(),
                    value: value.to_string(),
                    config: format!("a higher `{config}`"),
                }
                .into();
            }
            _ => {}
        }
        if let Self::Limit(limit) = self {
            let (what, value, config) = match limit {
                UnityLimit::Bytes => (
                    "bytes in one response",
                    limits.max_response_bytes.to_string(),
                    "a higher `krishiv.catalog.maxMetadataBytes`",
                ),
                UnityLimit::Depth => (
                    "the nesting depth of a response",
                    limits.max_depth.to_string(),
                    "a higher depth limit, which is not a setting yet",
                ),
                UnityLimit::Entries => (
                    "entries in one listing",
                    limits.max_list_entries.to_string(),
                    "a higher listing limit, which is not a setting yet",
                ),
                UnityLimit::Pages => (
                    "pages in one listing",
                    limits.max_pages.to_string(),
                    "a higher page limit, which is not a setting yet",
                ),
                UnityLimit::Columns => (
                    "columns in one table",
                    limits.max_columns.to_string(),
                    "`krishiv.catalog.maxColumns`",
                ),
            };
            return KrishivCatalogLimitExceeded {
                source: format!(
                    "The response of the Unity catalog {} for {relation}",
                    quoted(catalog)
                ),
                limit: what.to_owned(),
                value,
                config: config.to_owned(),
            }
            .into();
        }
        tracing::warn!(
            target: "krishiv::catalog",
            catalog,
            table = relation,
            detail = self.detail().as_str(),
            "a Unity catalog call failed"
        );
        KrishivCatalogFailure {
            catalog: quoted(catalog),
            relation_name: relation.to_owned(),
            reason: self.reason(),
        }
        .into()
    }
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    #[test]
    fn limits_name_the_limit_and_the_rest_name_only_the_catalog_and_the_relation() {
        let limits = UnityLimits::default();
        let e = UnityError::Limit(UnityLimit::Bytes).into_error("uc", "`s`.`t`", &limits);
        assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLimitExceeded);
        assert!(
            e.to_string().contains("krishiv.catalog.maxMetadataBytes"),
            "{e}"
        );
        for err in [
            UnityError::Timeout,
            UnityError::Redirect(302),
            UnityError::Status {
                status: 500,
                code: Some("X".into()),
                message: Some("secret=hunter2".into()),
            },
            UnityError::Protocol("p".into()),
            UnityError::Transport("t".into()),
            UnityError::Client {
                detail: "d".into(),
                no_tls_roots: false,
            },
            UnityError::Egress(krishiv_store::egress::EgressRefusal::NoAllowedAddress),
        ] {
            let e = err.into_error("uc", "`s`.`t`", &limits);
            assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
            let text = e.to_string();
            assert!(text.contains("`uc`") && text.contains("`s`.`t`"), "{text}");
            assert!(!text.contains("hunter2"), "{text}");
        }
    }

    #[test]
    fn a_call_that_never_left_says_why() {
        let limits = UnityLimits::default();
        let text = |err: UnityError| err.into_error("c", "`s`.`t`", &limits).to_string();
        let roots = text(UnityError::Client {
            detail: "No CA certificates were loaded from the system".into(),
            no_tls_roots: true,
        });
        assert!(roots.contains("no TLS root certificates"), "{roots}");
        let egress = text(UnityError::Egress(
            krishiv_store::egress::EgressRefusal::PrivateAddress,
        ));
        assert!(
            egress.contains("the egress policy refused the host"),
            "{egress}"
        );
        assert!(!egress.contains("private"), "{egress}");
    }

    #[test]
    fn token_and_delegation_failures_keep_their_classes_and_no_secret() {
        let limits = UnityLimits::default();
        let refused = UnityError::from(HttpError::TokenRefused {
            status: 401,
            error: Some("invalid_client".into()),
        })
        .into_error("uc", "`s`.`t`", &limits);
        assert_eq!(refused.error_class(), ErrorClass::KrishivCatalogFailure);
        assert!(refused.to_string().contains("HTTP 401"), "{refused}");
        let token_file = UnityError::from(HttpError::TokenFile("the token file is empty".into()))
            .into_error("uc", "`s`.`t`", &limits);
        assert_eq!(token_file.error_class(), ErrorClass::KrishivCatalogFailure);
        assert!(
            token_file
                .to_string()
                .contains("token file could not be read"),
            "{token_file}"
        );
        let delegated = UnityError::from(HttpError::Delegation("no user token".into()))
            .into_error("uc", "`s`.`t`", &limits);
        assert_eq!(
            delegated.error_class(),
            ErrorClass::KrishivCatalogDelegationUnavailable
        );
        let limited = UnityError::from(HttpError::DelegationLimit {
            what: "exchanges per minute",
            value: 5,
            config: "krishiv.catalog.delegation.maxExchangesPerMinute",
        })
        .into_error("uc", "`s`.`t`", &limits);
        assert_eq!(
            limited.error_class(),
            ErrorClass::KrishivCatalogLimitExceeded
        );
        assert!(
            limited.to_string().contains("maxExchangesPerMinute"),
            "{limited}"
        );
        assert_eq!(
            UnityError::from(HttpError::Limit(HttpLimit::Depth)),
            UnityError::Limit(UnityLimit::Depth)
        );
        assert!(matches!(
            UnityError::from(HttpError::Status(503)),
            UnityError::Status {
                status: 503,
                code: None,
                ..
            }
        ));
    }

    #[test]
    fn details_are_cut_short() {
        let d = UnityError::Protocol("x".repeat(10_000)).detail();
        assert!(d.chars().count() < 400, "{}", d.len());
    }
}
