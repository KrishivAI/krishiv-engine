// SPDX-License-Identifier: Apache-2.0
//! What a call to a AWS Glue server can fail with, and the Krishiv error each becomes (design P3-lakehouse §5.6):
//! a limit is `KRISHIV_CATALOG_LIMIT_EXCEEDED`, anything else `KRISHIV_CATALOG_FAILURE`, both naming the catalog and
//! the relation, with the detail in the log only (cut short). A server's own message never reaches the error text.

use krishiv_common::error::{KrishivCatalogFailure, KrishivCatalogLimitExceeded, KrishivError};

use super::config::GlueLimits;

/// Which limit a call ran into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GlueLimit {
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
pub enum GlueError {
    /// The call did not finish within `request_timeout`.
    Timeout,
    /// A limit of [`GlueLimits`] was exceeded: nothing was loaded.
    Limit(GlueLimit),
    /// The server answered with a redirect, which is never followed.
    Redirect(u16),
    /// The server answered with an error status; `code` and `message` are the body's `__type` (the part after any `#`) and `message`.
    Status {
        /// The HTTP status.
        status: u16,
        /// The body's error type, when it had one.
        code: Option<String>,
        /// The body's `message`, when it had one (log only).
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
    /// The process has no AWS credentials to sign with, or the service that gives them failed; the text is for
    /// the log. Nothing was sent to Glue.
    Credentials(String),
    /// The egress policy refused the host, before anything was sent (SK3 E1).
    Egress(krishiv_store::egress::EgressRefusal),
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

impl GlueError {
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
            } => shortened(&format!(
                "HTTP {status} {}: {}",
                code.as_deref().unwrap_or("(no error code)"),
                message.as_deref().unwrap_or("")
            )),
            Self::Protocol(d) => format!("protocol: {}", shortened(d)),
            Self::Transport(d) => format!("transport: {}", shortened(d)),
            Self::Client { detail, .. } => format!("HTTP client: {}", shortened(detail)),
            Self::Credentials(d) => format!("credentials: {}", shortened(d)),
            Self::Egress(refusal) => format!("egress policy: {refusal}"),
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
            Self::Credentials(_) => {
                "no AWS credentials could be obtained: set option.accessKeyId and option.secretAccessKey, or give \
                 the process AWS credentials (environment variables, a web identity token, a container or \
                 instance role) and check that the service that gives them answers; the server \
                 log has the detail (target `krishiv::catalog`)"
                    .to_owned()
            }
            Self::Egress(_) => "the egress policy refused the host".to_owned(),
            _ => "the call failed; the server log has the detail (target `krishiv::catalog`)"
                .to_owned(),
        }
    }

    /// The Krishiv error for this failure of `catalog` while it loaded `relation` (a quoted name). Logs the detail
    /// on `krishiv::catalog`.
    #[must_use]
    pub fn into_error(self, catalog: &str, relation: &str, limits: &GlueLimits) -> KrishivError {
        if let Self::Limit(limit) = self {
            let (what, value, config) = match limit {
                GlueLimit::Bytes => (
                    "bytes in one response",
                    limits.max_response_bytes.to_string(),
                    "a higher `krishiv.catalog.maxMetadataBytes`",
                ),
                GlueLimit::Depth => (
                    "the nesting depth of a response",
                    limits.max_depth.to_string(),
                    "a higher depth limit, which is not a setting yet",
                ),
                GlueLimit::Entries => (
                    "entries in one listing",
                    limits.max_list_entries.to_string(),
                    "a higher listing limit, which is not a setting yet",
                ),
                GlueLimit::Pages => (
                    "pages in one listing",
                    limits.max_pages.to_string(),
                    "a higher page limit, which is not a setting yet",
                ),
                GlueLimit::Columns => (
                    "columns in one table",
                    limits.max_columns.to_string(),
                    "`krishiv.catalog.maxColumns`",
                ),
            };
            return KrishivCatalogLimitExceeded {
                source: format!(
                    "The response of the Glue catalog {} for {relation}",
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
            "a Glue catalog call failed"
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
        let limits = GlueLimits::default();
        let e = GlueError::Limit(GlueLimit::Bytes).into_error("glue", "`s`.`t`", &limits);
        assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLimitExceeded);
        assert!(
            e.to_string().contains("krishiv.catalog.maxMetadataBytes"),
            "{e}"
        );
        for err in [
            GlueError::Timeout,
            GlueError::Redirect(302),
            GlueError::Status {
                status: 500,
                code: Some("X".into()),
                message: Some("secret=hunter2".into()),
            },
            GlueError::Protocol("p".into()),
            GlueError::Transport("t".into()),
            GlueError::Credentials("c".into()),
            GlueError::Client {
                detail: "d".into(),
                no_tls_roots: false,
            },
            GlueError::Egress(krishiv_store::egress::EgressRefusal::NoAllowedAddress),
        ] {
            let e = err.into_error("glue", "`s`.`t`", &limits);
            assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
            let text = e.to_string();
            assert!(
                text.contains("`glue`") && text.contains("`s`.`t`"),
                "{text}"
            );
            assert!(!text.contains("hunter2"), "{text}");
        }
    }

    #[test]
    fn a_call_that_never_left_says_why() {
        let limits = GlueLimits::default();
        let text = |err: GlueError| err.into_error("c", "`s`.`t`", &limits).to_string();
        let roots = text(GlueError::Client {
            detail: "No CA certificates were loaded from the system".into(),
            no_tls_roots: true,
        });
        assert!(roots.contains("no TLS root certificates"), "{roots}");
        let egress = text(GlueError::Egress(
            krishiv_store::egress::EgressRefusal::PrivateAddress,
        ));
        assert!(
            egress.contains("the egress policy refused the host"),
            "{egress}"
        );
        assert!(!egress.contains("private"), "{egress}");
    }

    #[test]
    fn details_are_cut_short() {
        let d = GlueError::Protocol("x".repeat(10_000)).detail();
        assert!(d.chars().count() < 400, "{}", d.len());
    }
}
