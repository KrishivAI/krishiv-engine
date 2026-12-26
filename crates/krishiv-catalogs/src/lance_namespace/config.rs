// SPDX-License-Identifier: Apache-2.0
//! The declaration of one Lance Namespace REST server: its base URL, the namespace it serves, how requests
//! authenticate and the limits.

use std::time::Duration;

use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue, KrishivUnsupportedFeature};
use krishiv_common::secret::SecretString;
use url::Url;

pub use crate::auth::tokens::RestAuth;

/// The separator of an object path in a request (the protocol's default). It is sent on every request, so a server
/// configured with another one still reads the path as written.
pub const DELIMITER: &str = "$";

/// The longest name of a namespace or table.
const MAX_NAME: usize = 255;

/// The limits of one call, checked before or while a response is parsed. `max_response_bytes` is
/// `krishiv.catalog.maxMetadataBytes`, `request_timeout` is `krishiv.catalog.requestTimeout`.
#[derive(Debug, Clone)]
pub struct NamespaceLimits {
    /// The whole call, a paged listing included.
    pub request_timeout: Duration,
    /// The largest response body.
    pub max_response_bytes: usize,
    /// The deepest JSON nesting.
    pub max_depth: usize,
    /// Entries in one listing over all its pages.
    pub max_list_entries: usize,
    /// Pages in one listing.
    pub max_pages: usize,
}

impl Default for NamespaceLimits {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(30),
            max_response_bytes: 256 << 20,
            max_depth: 64,
            max_list_entries: 1_000_000,
            max_pages: 10_000,
        }
    }
}

pub(crate) fn invalid(key: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: "(not shown)".to_owned(),
        key: format!("\"{key}\""),
        reason: reason.to_owned(),
    }
    .into()
}

impl NamespaceLimits {
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` for a zero limit, a zero timeout or a depth over 128.
    pub fn validate(&self) -> Result<(), KrishivError> {
        if self.request_timeout.is_zero() {
            return Err(invalid("requestTimeout", "it must be more than zero"));
        }
        for (key, value) in [
            ("maxMetadataBytes", self.max_response_bytes),
            ("maxDepth", self.max_depth),
            ("maxListEntries", self.max_list_entries),
            ("maxPages", self.max_pages),
        ] {
            if value == 0 {
                return Err(invalid(key, "it must be more than zero"));
            }
        }
        if self.max_depth > 128 {
            return Err(invalid("maxDepth", "it must be at most 128"));
        }
        Ok(())
    }
}

/// How requests to a namespace server authenticate: the three schemes of the protocol.
#[derive(Debug, Clone)]
pub enum NamespaceAuth {
    /// `Authorization: Bearer`, from a token, a token file, the client-credentials grant or the end user's
    /// identity. A grant that names no token endpoint uses the server's own (`<uri>/oauth/token`).
    Bearer(RestAuth),
    /// `x-api-key`: [`RestAuth::Token`], or [`RestAuth::Reread`] for a key file that rotates.
    ApiKey(RestAuth),
}

/// One Lance Namespace REST server as its declaration describes it.
#[derive(Debug, Clone)]
pub struct NamespaceConfig {
    /// The server (`https://host[:port][/prefix]`); requests go to `<uri>/v1/...`.
    pub uri: Url,
    /// The namespace this catalog serves, as its path; empty is the server's root namespace.
    pub root: Vec<String>,
    /// How requests authenticate.
    pub auth: NamespaceAuth,
    /// Allow `http://`. Off by default: a token over plain HTTP is a token anyone on the path can read.
    pub allow_http: bool,
    /// The limits.
    pub limits: NamespaceLimits,
    /// The egress policy connector every request goes out on: the server's policy scoped to this catalog's declared
    /// hosts, no redirects. `None` is a connector under no rule (embedded use, tests), still with no redirect
    /// followed and no ambient proxy.
    pub egress: Option<krishiv_store::PolicyConnector>,
}

impl NamespaceConfig {
    /// A declaration for the root namespace at `uri`, no authentication, default limits.
    ///
    /// # Errors
    /// `uri` is not a URL.
    pub fn new(uri: &str) -> Result<Self, KrishivError> {
        Ok(Self {
            uri: Url::parse(uri).map_err(|_| invalid("uri", "it is not a URL"))?,
            root: Vec::new(),
            auth: NamespaceAuth::Bearer(RestAuth::None),
            allow_http: false,
            limits: NamespaceLimits::default(),
            egress: None,
        })
    }

    /// The connector requests go out on: [`Self::egress`], or one under no rule.
    pub(crate) fn connector(&self) -> krishiv_store::PolicyConnector {
        self.egress.clone().unwrap_or_else(|| {
            use krishiv_store::egress::{EgressPolicy, PrivateAddresses, ProviderEndpoints};
            let policy = EgressPolicy::new(
                PrivateAddresses::Allow,
                Vec::new(),
                ProviderEndpoints::default(),
            );
            krishiv_store::PolicyConnector::new(
                policy.scope(Vec::<String>::new()),
                krishiv_store::Redirects::None,
                None,
            )
            .without_provider_literals()
        })
    }

    /// Checks the declaration before anything connects: scheme, credentials in the URL, token endpoints, the
    /// namespace path, limits.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for `http://` without `allow_http`; `KRISHIV_INVALID_CONFIG_VALUE` for a
    /// malformed URI, token endpoint, namespace or limit, or a token exchange without an endpoint.
    pub fn validate(&self) -> Result<(), KrishivError> {
        check_url(&self.uri, self.allow_http, "uri", false)?;
        if !self.root.iter().all(|part| is_name(part)) {
            return Err(invalid("namespace", "it is not a usable namespace path"));
        }
        if let NamespaceAuth::Bearer(auth) = &self.auth {
            match auth {
                RestAuth::ClientCredentials {
                    token_endpoint: Some(endpoint),
                    ..
                }
                | RestAuth::Delegated {
                    token_endpoint: Some(endpoint),
                    ..
                } => check_url(endpoint, self.allow_http, "tokenEndpoint", true)?,
                RestAuth::Delegated {
                    forward: false,
                    token_endpoint: None,
                    ..
                } => {
                    return Err(invalid(
                        "tokenEndpoint",
                        "a token exchange needs its endpoint; the Lance Namespace protocol defines none",
                    ));
                }
                _ => {}
            }
        }
        self.limits.validate()
    }

    /// The token endpoint of a client-credentials grant that names none: the protocol's `/oauth/token`.
    pub(crate) fn token_endpoint(&self) -> Result<Url, KrishivError> {
        let mut url = self.uri.clone();
        url.path_segments_mut()
            .map_err(|()| invalid("uri", "it cannot be a base URL"))?
            .pop_if_empty()
            .extend(["oauth", "token"]);
        Ok(url)
    }
}

/// `allow_query`: an OAuth token endpoint may carry a query (RFC 6749 section 3.2); the base URI may not.
fn check_url(
    url: &Url,
    allow_http: bool,
    what: &str,
    allow_query: bool,
) -> Result<(), KrishivError> {
    match url.scheme() {
        "https" => {}
        "http" if allow_http => {}
        "http" => {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "a plain `http://` Lance Namespace `{what}` (the credentials would cross the network in clear)"
                ),
            }
            .into());
        }
        _ => return Err(invalid(what, "it must be an https URL")),
    }
    if url.host_str().is_none_or(str::is_empty) {
        return Err(invalid(what, "it has no host"));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(invalid(what, "credentials do not belong in the URL"));
    }
    if url.fragment().is_some() || (!allow_query && url.query().is_some()) {
        return Err(invalid(what, "it has a query or a fragment"));
    }
    Ok(())
}

/// Whether `name` can be one part of an object path: a name that is empty, `.` or `..`, or holds the delimiter, a
/// path separator or a control character would address another object than the one asked for.
#[must_use]
pub fn is_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME
        && name != "."
        && name != ".."
        && !name.contains(DELIMITER)
        && !name.contains(['/', '\\'])
        && !name.chars().any(char::is_control)
}
