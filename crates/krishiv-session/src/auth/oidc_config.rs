// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.auth.oidc.*` settings (design §3.3; ADR 0046 §6).
//!
//! ```text
//! krishiv.auth.oidc.issuer              = https://idp.example.com/  (exact match on `iss`; turns OIDC on)
//! krishiv.auth.oidc.audience            = krishiv                   (must be in `aud`; required)
//! krishiv.auth.oidc.jwksUri             = https://..                (default: discovered from the issuer)
//! krishiv.auth.oidc.algorithms          = RS256                     (allowlist of RS256, RS384, RS512, ES256, ES384)
//! krishiv.auth.oidc.principalClaim      = sub
//! krishiv.auth.oidc.roleClaim           = groups                    (its values are matched against the lists below)
//! krishiv.auth.oidc.roles.{viewer,operator,admin} = a, b           (role-claim values by role)
//! krishiv.auth.oidc.clockSkew           = 60s                       (0s to 5m)
//! krishiv.auth.oidc.maxLifetime         = 24h                       (1m to 24h; `exp - iat`, or `exp - now` without `iat`)
//! krishiv.auth.oidc.jwksRefresh         = 10m                       (1m to 24h)
//! krishiv.auth.oidc.scopeCheck          = log                       (off, log or enforce: a token whose `scope` names other surfaces)
//! krishiv.auth.oidc.allowInsecureIssuer = false                     (http:// issuer and JWKS; tests only)
//! ```
//!
//! An issuer that is not a location, such as a control plane whose tokens say `iss = platform`,
//! is accepted as a plain name (ASCII letters, digits, `.`, `_` and `-`) when `jwksUri` says where
//! its keys are: the name is only compared with `iss`, never fetched, and there is no discovery.
//!
//! Besides `audience`, a token may name the compute audience `krishiv:cmp:<krishiv.compute.id>`
//! (HQ-E11; review p2-t8-router edb10bd04 finding 2): the platform mints a token bound to one
//! compute with it, and an engine without HQ-E11 refuses that token on its audience. The engine
//! derives it from `krishiv.compute.id`; with no id (or an empty one) there is none. It is never
//! configured: an `audience` that starts with `krishiv:cmp:` is refused at startup, so a token
//! for one compute cannot be made valid on every compute of a configuration.
//!
//! The OIDC role lists are separate from `krishiv.auth.roles.*`, which name certificate
//! principals: a group value and a certificate name never share a namespace, so an identity
//! provider group cannot be named like a certificate principal to take its role, nor the reverse.
//! Lists are comma separated, so a value that contains a comma (an LDAP distinguished name such
//! as `CN=admins,OU=..`) cannot be listed: have the provider emit plain group names.
//!
//! A build without the `oidc` feature refuses every one of these keys, so a configuration that
//! asks for OIDC never starts a server that cannot check its tokens.

use std::time::Duration;

use krishiv_common::error::KrishivError;

use super::config::{RoleLists, parse_duration};
use super::jose::Alg;
use super::scope::ScopeCheck;
use super::secret_ref::invalid;

const PREFIX: &str = "krishiv.auth.oidc.";
/// The prefix of the signed act-as assertion's verifier (P3-T061 §4.1, unit I3).
pub(crate) const ASSERTION_PREFIX: &str = "krishiv.auth.impersonation.assertion.";
/// The prefix of the audience derived from `krishiv.compute.id` (HQ-E11).
pub(crate) const COMPUTE_AUDIENCE_PREFIX: &str = "krishiv:cmp:";

/// The OIDC settings.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OidcConfig {
    /// The issuer; OIDC is on when set.
    pub issuer: Option<String>,
    /// The audience every token must name.
    pub audience: Option<String>,
    /// The JWK set location; discovered from the issuer when unset.
    pub jwks_uri: Option<String>,
    /// The algorithms accepted.
    pub algorithms: Vec<Alg>,
    /// The claim naming the principal.
    pub principal_claim: String,
    /// The claim holding the groups the role lists match.
    pub role_claim: String,
    /// `krishiv.auth.oidc.roles.*`: role-claim values by role.
    pub roles: RoleLists,
    /// Allowed clock difference for `exp`, `nbf` and `iat`.
    pub clock_skew: Duration,
    /// The longest lifetime a token may have (P3-T061 Q4).
    pub max_lifetime: Duration,
    /// How often the JWK set is fetched again.
    pub jwks_refresh: Duration,
    /// `http://` issuer and JWK set locations are allowed (tests only).
    pub allow_insecure_issuer: bool,
    /// What happens to a token whose `scope` names other surfaces.
    pub scope_check: ScopeCheck,
    /// The key prefix these settings are read from: OIDC access tokens, or signed act-as
    /// assertions.
    prefix: &'static str,
    /// `krishiv:cmp:<krishiv.compute.id>`, accepted besides `audience` (HQ-E11).
    compute_audience: Option<String>,
}

impl Default for OidcConfig {
    fn default() -> Self {
        Self {
            issuer: None,
            audience: None,
            jwks_uri: None,
            algorithms: vec![Alg::Rs256],
            principal_claim: "sub".to_owned(),
            role_claim: "groups".to_owned(),
            roles: RoleLists::default(),
            clock_skew: Duration::from_mins(1),
            max_lifetime: Duration::from_hours(24),
            jwks_refresh: Duration::from_mins(10),
            allow_insecure_issuer: false,
            scope_check: ScopeCheck::default(),
            prefix: PREFIX,
            compute_audience: None,
        }
    }
}

/// Whether an issuer is a name and not a location: without `:` and `/` it cannot be a URL. A host
/// whose `https://` was left out is a name too; it then matches no token whose `iss` is the URL.
fn is_plain_name(issuer: &str) -> bool {
    !issuer.is_empty()
        && issuer
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

impl OidcConfig {
    /// The verifier settings of signed act-as assertions, `krishiv.auth.impersonation.assertion.*`
    /// (P3-T061 §4.1): the same keys as OIDC but `roles.*` (an end user's role comes from
    /// `krishiv.auth.impersonation.roles.*`, A3), and a 5 minute default `maxLifetime`: an
    /// assertion is minted per connection, not per login.
    #[must_use]
    pub(crate) fn assertion() -> Self {
        Self {
            max_lifetime: Duration::from_mins(5),
            prefix: ASSERTION_PREFIX,
            ..Self::default()
        }
    }

    /// These settings, unset (the default of their prefix). The compute audience is kept: it
    /// comes from `krishiv.compute.id`, not from an OIDC key.
    fn unset(&self) -> Self {
        let unset = if self.prefix == ASSERTION_PREFIX {
            Self::assertion()
        } else {
            Self::default()
        };
        Self {
            compute_audience: self.compute_audience.clone(),
            ..unset
        }
    }

    /// The audience derived from `krishiv.compute.id`, accepted besides `audience` (HQ-E11).
    #[must_use]
    pub fn compute_audience(&self) -> Option<&str> {
        self.compute_audience.as_deref()
    }

    /// Derives the compute audience from `krishiv.compute.id`; a blank id derives none.
    pub(crate) fn set_compute_id(&mut self, id: &str) {
        let id = id.trim();
        self.compute_audience = (!id.is_empty()).then(|| format!("{COMPUTE_AUDIENCE_PREFIX}{id}"));
    }

    /// Applies `key = raw` if it is one of these settings; returns whether it was.
    pub(crate) fn apply(&mut self, key: &str, raw: &str) -> Result<bool, KrishivError> {
        let Some(rest) = key.strip_prefix(self.prefix) else {
            return Ok(false);
        };
        let text = || -> Result<String, KrishivError> {
            let v = raw.trim();
            if v.is_empty() {
                return Err(invalid(key, raw, "must not be empty"));
            }
            Ok(v.to_owned())
        };
        match rest {
            "issuer" => self.issuer = Some(text()?),
            "audience" => self.audience = Some(text()?),
            "jwksUri" => self.jwks_uri = Some(text()?),
            "algorithms" => {
                let mut algs = Vec::new();
                for name in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    let alg = Alg::parse(name).ok_or_else(|| {
                        invalid(
                            key,
                            raw,
                            "expected a list of RS256, RS384, RS512, ES256, ES384",
                        )
                    })?;
                    if !algs.contains(&alg) {
                        algs.push(alg);
                    }
                }
                if algs.is_empty() {
                    return Err(invalid(key, raw, "at least one algorithm"));
                }
                self.algorithms = algs;
            }
            "principalClaim" => self.principal_claim = text()?,
            "roleClaim" => self.role_claim = text()?,
            // Not a key of the assertion's verifier: an assertion names no surface.
            "scopeCheck" if self.prefix == PREFIX => {
                self.scope_check = ScopeCheck::parse(raw.trim())
                    .ok_or_else(|| invalid(key, raw, "expected off, log or enforce"))?;
            }
            "clockSkew" => {
                self.clock_skew = parse_duration(key, raw)?;
                if self.clock_skew > Duration::from_mins(5) {
                    return Err(invalid(key, raw, "must be between 0s and 5m"));
                }
            }
            "maxLifetime" => {
                self.max_lifetime = parse_duration(key, raw)?;
                if !(Duration::from_mins(1)..=Duration::from_hours(24)).contains(&self.max_lifetime)
                {
                    return Err(invalid(key, raw, "must be between 1m and 24h"));
                }
            }
            "jwksRefresh" => {
                self.jwks_refresh = parse_duration(key, raw)?;
                if !(Duration::from_mins(1)..=Duration::from_hours(24)).contains(&self.jwks_refresh)
                {
                    return Err(invalid(key, raw, "must be between 1m and 24h"));
                }
            }
            _ if rest.starts_with("roles.") && self.prefix == PREFIX => {
                let name = rest.strip_prefix("roles.").unwrap_or_default();
                let Some(role) = super::Role::parse(name).filter(|r| r.as_str() == name) else {
                    return Ok(false);
                };
                self.roles.set(key, role, raw)?;
            }
            "allowInsecureIssuer" => {
                self.allow_insecure_issuer = match raw.trim().to_ascii_lowercase().as_str() {
                    "true" => true,
                    "false" => false,
                    _ => return Err(invalid(key, raw, "expected true or false")),
                };
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// Whether OIDC is configured.
    #[must_use]
    pub fn is_on(&self) -> bool {
        self.issuer.is_some()
    }

    /// The location the JWK set is fetched from first: `jwksUri`, else the discovery document
    /// `<issuer>/.well-known/openid-configuration`, whose `jwks_uri` is then used. `None` for an
    /// issuer that is a plain name.
    #[must_use]
    pub fn discovery_uri(&self) -> Option<String> {
        let issuer = self.issuer.as_deref().filter(|i| !is_plain_name(i));
        issuer.map(|i| {
            format!(
                "{}/.well-known/openid-configuration",
                i.trim_end_matches('/')
            )
        })
    }

    /// Whether `uri` may be fetched: `https://`, or `http://` with `allowInsecureIssuer`; a
    /// non-empty host; no user information (it would be logged) and no fragment.
    #[must_use]
    pub fn uri_allowed(&self, uri: &str) -> bool {
        let lower = uri.to_ascii_lowercase();
        let rest = if let Some(rest) = lower.strip_prefix("https://") {
            rest
        } else if let Some(rest) = lower.strip_prefix("http://")
            && self.allow_insecure_issuer
        {
            rest
        } else {
            return false;
        };
        let authority = rest.split(['/', '?']).next().unwrap_or_default();
        !authority.is_empty() && !authority.contains('@') && !uri.contains('#')
    }

    /// Startup checks: [`OidcConfig::validate_values`], and a build with the `oidc` feature
    /// when any OIDC key is given.
    pub(crate) fn validate(&self) -> Result<(), KrishivError> {
        self.validate_values()?;
        if !cfg!(feature = "oidc") && *self != self.unset() {
            return Err(invalid(
                &format!("{}issuer", self.prefix),
                self.issuer.as_deref().unwrap_or_default(),
                "this build has no OIDC (the `oidc` feature of krishiv-session is off)",
            ));
        }
        Ok(())
    }

    /// The checks of the values themselves: an issuer with any other OIDC key, an audience
    /// with the issuer and not a compute audience, and `https://` locations unless
    /// `allowInsecureIssuer` (design §3.5's fourth refusal). An issuer that is a plain name is no
    /// location; it needs `jwksUri`.
    pub(crate) fn validate_values(&self) -> Result<(), KrishivError> {
        let prefix = self.prefix;
        let Some(issuer) = &self.issuer else {
            if *self != self.unset() {
                return Err(invalid(
                    &format!("{prefix}issuer"),
                    "",
                    &format!("required when any {prefix}* setting is given"),
                ));
            }
            return Ok(());
        };
        let Some(audience) = &self.audience else {
            return Err(invalid(
                &format!("{prefix}audience"),
                "",
                &format!("required with {prefix}issuer"),
            ));
        };
        if audience.starts_with(COMPUTE_AUDIENCE_PREFIX) {
            return Err(invalid(
                &format!("{prefix}audience"),
                audience,
                &format!(
                    "a {COMPUTE_AUDIENCE_PREFIX} audience is derived from krishiv.compute.id, \
                     never configured"
                ),
            ));
        }
        let https_only = format!(
            "must be an https:// URL (http:// only with {prefix}allowInsecureIssuer, for tests)"
        );
        if is_plain_name(issuer) {
            if self.jwks_uri.is_none() {
                return Err(invalid(
                    &format!("{prefix}issuer"),
                    issuer,
                    &format!("{https_only}, or a plain name with {prefix}jwksUri set"),
                ));
            }
        } else if !self.uri_allowed(issuer) {
            return Err(invalid(&format!("{prefix}issuer"), issuer, &https_only));
        }
        if let Some(uri) = &self.jwks_uri
            && !self.uri_allowed(uri)
        {
            return Err(invalid(&format!("{prefix}jwksUri"), uri, &https_only));
        }
        Ok(())
    }
}
