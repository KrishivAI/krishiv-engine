// SPDX-License-Identifier: Apache-2.0
//! The declaration of one Unity Catalog: the server, the UC catalog it serves, how requests authenticate and the
//! limits (design P3-lakehouse §3, §5.6; `0.4-unity.md` §2, UC-5). Vended credentials are UC-3, not here.

use std::time::Duration;

use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue, KrishivUnsupportedFeature};
use url::Url;

pub use crate::auth::tokens::RestAuth;

/// The scope of a client-credentials grant that names none: `all-apis`, as the UC Spark connector's
/// `auth.oauth.scope` default.
pub const DEFAULT_SCOPE: &str = "all-apis";

/// The path of the OSS server's own token endpoint under `uri`, where `auth = delegated` exchanges a token when the
/// declaration names no `tokenEndpoint`.
/// Unity Catalog's token exchange, a control-plane route (`UnityCatalogServer` `CONTROL_PATH`, v0.7.0), not under
/// `/api/2.1/unity-catalog`.
pub(crate) const TOKEN_EXCHANGE_PATH: [&str; 5] = ["api", "1.0", "unity-control", "auth", "tokens"];

/// The limits of one call, checked before or while a response is parsed. `max_response_bytes` is
/// `krishiv.catalog.maxMetadataBytes`, `request_timeout` is `krishiv.catalog.requestTimeout`.
#[derive(Debug, Clone)]
pub struct UnityLimits {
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
    /// Columns of one table, nested fields included (`krishiv.catalog.maxColumns`).
    pub max_columns: usize,
}

impl Default for UnityLimits {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(30),
            max_response_bytes: 256 << 20,
            max_depth: 64,
            max_list_entries: 1_000_000,
            max_pages: 10_000,
            max_columns: 10_000,
        }
    }
}

fn invalid(key: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: "(not shown)".to_owned(),
        key: format!("\"{key}\""),
        reason: reason.to_owned(),
    }
    .into()
}

impl UnityLimits {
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
            ("maxColumns", self.max_columns),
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

/// One Unity Catalog as its declaration describes it.
#[derive(Debug, Clone)]
pub struct UnityConfig {
    /// The server (`https://host[:port][/prefix]`); requests go to `<uri>/api/2.1/unity-catalog/...`.
    pub uri: Url,
    /// The UC catalog this Krishiv catalog serves (one Krishiv catalog per UC catalog).
    pub catalog: String,
    /// How requests authenticate: none, a static token, the OAuth2 client-credentials grant (its `token_endpoint`
    /// is required: Unity Catalog has no default one; the scope defaults to [`DEFAULT_SCOPE`]) or the end user's
    /// identity (an exchange with no `token_endpoint` goes to the server's own `/api/1.0/unity-control/auth/tokens`, in Unity Catalog's form: no actor).
    pub auth: RestAuth,
    /// Allow `http://`. Off by default: a token over plain HTTP is a token anyone on the path can read. Local test
    /// servers turn it on.
    pub allow_http: bool,
    /// The limits.
    pub limits: UnityLimits,
    /// The egress policy connector every request goes out on (design P3-T067 §5.2): the server's policy scoped to
    /// this catalog's declared hosts, no redirects. `None` is a connector under no rule (embedded use, tests), still
    /// with no redirect followed and no ambient proxy.
    pub egress: Option<krishiv_store::PolicyConnector>,
}

impl UnityConfig {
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

    /// A declaration for the UC catalog `catalog` at `uri`, no authentication, default limits.
    ///
    /// # Errors
    /// `uri` is not a URL, or `catalog` is not a usable name.
    pub fn new(uri: &str, catalog: &str) -> Result<Self, KrishivError> {
        let uri = Url::parse(uri).map_err(|_| invalid("uri", "it is not a URL"))?;
        if !is_name(catalog) {
            return Err(invalid("catalog", "it is not a usable catalog name"));
        }
        Ok(Self {
            uri,
            catalog: catalog.to_owned(),
            auth: RestAuth::None,
            allow_http: false,
            limits: UnityLimits::default(),
            egress: None,
        })
    }

    /// Checks the declaration before anything connects: scheme, credentials in the URL, token endpoints, limits.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for `http://` without `allow_http`; `KRISHIV_INVALID_CONFIG_VALUE` for a
    /// malformed URI, token endpoint or limit, or a client-credentials grant without a token endpoint.
    pub fn validate(&self) -> Result<(), KrishivError> {
        check_url(&self.uri, self.allow_http, "uri", false)?;
        if !is_name(&self.catalog) {
            return Err(invalid("catalog", "it is not a usable catalog name"));
        }
        match &self.auth {
            RestAuth::ClientCredentials {
                token_endpoint: Some(endpoint),
                ..
            }
            | RestAuth::Delegated {
                token_endpoint: Some(endpoint),
                ..
            } => check_url(endpoint, self.allow_http, "tokenEndpoint", true)?,
            RestAuth::ClientCredentials {
                token_endpoint: None,
                ..
            } => return Err(no_token_endpoint()),
            _ => {}
        }
        // Unity Catalog's own exchange refuses any actor token ("Actor tokens not currently supported", v0.7.0); a
        // declared `tokenEndpoint` is an RFC 8693 endpoint that may take one.
        if let RestAuth::Delegated { actor: Some(_), .. } = &self.auth
            && self.own_exchange()
        {
            return Err(invalid(
                "actorToken",
                "Unity Catalog's token exchange takes no actor token",
            ));
        }
        // Nor does it take a client login, which would otherwise be left out without a word.
        if let RestAuth::Delegated {
            client: Some(_), ..
        } = &self.auth
            && self.own_exchange()
        {
            return Err(invalid(
                "clientId",
                "Unity Catalog's token exchange takes no client login; declare the `tokenEndpoint` of an identity \
                 provider that does",
            ));
        }
        self.limits.validate()
    }

    /// Whether the delegated exchange goes to the server's own control-plane route (`auth = delegated`, `exchange`,
    /// no `tokenEndpoint`): only that one speaks Unity Catalog's form and refuses an actor.
    pub(crate) fn own_exchange(&self) -> bool {
        matches!(
            self.auth,
            RestAuth::Delegated {
                forward: false,
                token_endpoint: None,
                ..
            }
        )
    }

    /// The token endpoint of a delegated exchange that names none: the server's own.
    pub(crate) fn exchange_endpoint(&self) -> Result<Url, KrishivError> {
        let mut url = self.uri.clone();
        url.path_segments_mut()
            .map_err(|()| invalid("uri", "it cannot be a base URL"))?
            .pop_if_empty()
            .extend(TOKEN_EXCHANGE_PATH);
        Ok(url)
    }
}

/// A client-credentials grant with no token endpoint: Unity Catalog's Spark connector has none to fall back on
/// either (`auth.oauth.uri` is required with `auth.type = oauth`).
pub(crate) fn no_token_endpoint() -> KrishivError {
    invalid(
        "tokenEndpoint",
        "client-credentials needs the token endpoint (Spark option auth.oauth.uri); Unity Catalog has no default",
    )
}

/// `allow_query`: an OAuth token endpoint may carry a query (RFC 6749 section 3.2); the catalog base URI may not.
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
                    "a plain `http://` Unity Catalog `{what}` (the token would cross the network in clear)"
                ),
            }
            .into());
        }
        _ => return Err(invalid(what, "it is not an http(s) URL")),
    }
    if url.host_str().is_none_or(str::is_empty) {
        return Err(invalid(what, "it has no host"));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(invalid(what, "it carries credentials"));
    }
    if url.fragment().is_some() || (!allow_query && url.query().is_some()) {
        return Err(invalid(what, "it carries a query or fragment"));
    }
    Ok(())
}

/// Whether `name` is one UC name part Krishiv will put in a URL: not empty, not `.` or `..`, no `.` (it would make the
/// three-level `full_name` ambiguous), `/`, `\` or control characters.
pub(crate) fn is_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && name != ".."
        && !name
            .chars()
            .any(|c| c.is_control() || matches!(c, '.' | '/' | '\\'))
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    #[test]
    fn plain_http_needs_the_declaration_to_allow_it() {
        let mut c = UnityConfig::new("http://localhost:8080", "unity").unwrap();
        assert_eq!(
            c.validate().unwrap_err().error_class(),
            ErrorClass::KrishivUnsupportedFeature
        );
        c.allow_http = true;
        c.validate().unwrap();
    }

    #[test]
    fn malformed_declarations_are_refused() {
        for uri in [
            "ftp://h/x",
            "https://u:p@h/x",
            "https://h/x?t=1",
            "https://h/#f",
        ] {
            assert!(
                UnityConfig::new(uri, "unity").unwrap().validate().is_err(),
                "{uri}"
            );
        }
        assert!(UnityConfig::new("not a url", "unity").is_err());
        for name in ["", "..", "a.b", "a/b", "a\nb"] {
            assert!(UnityConfig::new("https://h", name).is_err(), "{name:?}");
        }
        let mut c = UnityConfig::new("https://h", "unity").unwrap();
        c.limits.max_depth = 0;
        assert!(c.validate().is_err());
        c.limits.max_depth = 129;
        assert!(c.validate().is_err());
    }

    #[test]
    fn a_token_endpoint_may_carry_a_query_the_base_uri_may_not() {
        let with = Url::parse("https://idp.example/token?tenant=analytics").unwrap();
        let without = Url::parse("https://idp.example/token").unwrap();
        check_url(&with, false, "tokenEndpoint", true).unwrap();
        check_url(&without, false, "tokenEndpoint", true).unwrap();
        assert!(check_url(&with, false, "uri", false).is_err());
        check_url(&without, false, "uri", false).unwrap();
        let fragment = Url::parse("https://idp.example/token?t=1#f").unwrap();
        assert!(check_url(&fragment, false, "tokenEndpoint", true).is_err());
    }

    #[test]
    fn the_token_is_not_printed() {
        let mut c = UnityConfig::new("https://h", "unity").unwrap();
        c.auth = RestAuth::Token(krishiv_common::secret::SecretString::new("hunter2"));
        assert!(!format!("{c:?}").contains("hunter2"));
    }
}
