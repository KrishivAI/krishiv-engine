// SPDX-License-Identifier: Apache-2.0
//! The token check of the MCP HTTP endpoint (`design/0.4-mcp-http.md` §3).
//!
//! `/mcp` takes one credential, a signed JWT whose `aud` names this endpoint. It is stricter than the SQL surfaces:
//! no static token, no certificate in place of a token, no compute audience, at most [`MAX_LIFETIME_SECS`] of
//! lifetime, and `iat` and `jti` are required so that a token can be revoked. The token's `iss` picks the key set, so
//! a key of one issuer never verifies a token of the other.
//!
//! The caller answers every refusal with the same bytes. [`McpRefusal::reason`] is for the log only.

use std::sync::Arc;
use std::time::Instant;

use krishiv_common::error::KrishivError;

use super::config::RoleLists;
use super::jose::{self, Alg, ClaimRules, Identity, JoseError, Jwk, Jws, verify_signature};
use super::oidc::{Oidc, Verified};
use super::secret_ref::invalid;
use super::{AuthFailure, Role};

/// The longest `exp - iat` a token may have, whichever issuer signed it.
pub(crate) const MAX_LIFETIME_SECS: u64 = 900;

/// The config key of the endpoint's audience.
const AUDIENCE_KEY: &str = "krishiv.mcp.audience";

/// The config key of the local issuer's URL.
const ISSUER_KEY: &str = "krishiv.mcp.issuer.url";

/// Audience prefixes that belong to platform tokens and can never name this endpoint.
const RESERVED_AUDIENCES: [&str; 2] = ["krishiv:cmp:", "krishiv:ws:"];

/// Which issuer signed a token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpIssuer {
    /// The configured OIDC issuer (`krishiv.auth.oidc.issuer`).
    Oidc,
    /// The server's own MCP issuer (`krishiv.mcp.issuer.url`).
    Local,
}

impl McpIssuer {
    /// The value in audit records: `oidc` or `local`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Oidc => "oidc",
            Self::Local => "local",
        }
    }
}

/// A caller whose token passed every check here. Revocation and limits come after.
#[derive(Debug, Clone, PartialEq)]
pub struct McpCaller {
    /// The principal the token names.
    pub principal: String,
    /// The highest role the token's groups give, `viewer` when they give none.
    pub role: Role,
    /// The token's groups, for an access provider that decides by group. Empty for a token of the local issuer,
    /// whose `groups` claim holds an engine role name and no group.
    pub groups: Vec<String>,
    /// The token's `jti`.
    pub token_id: String,
    /// The token's `iat`, in Unix seconds.
    pub issued_at: f64,
    /// The token's `exp`, in Unix seconds.
    pub expires_at: u64,
    /// Which issuer signed it.
    pub issuer: McpIssuer,
}

/// Why a token was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct McpRefusal {
    /// The failed check, for the `krishiv::auth` log. Never holds a token value.
    pub(crate) reason: &'static str,
    /// Whose token it was, when one of our issuers signed it for another audience: a real token used where it
    /// should not be, which is audited (§6.3). `None` for every other refusal.
    pub(crate) misused: Option<MisusedToken>,
}

/// The audit fields of a token with a good signature and the wrong audience.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MisusedToken {
    /// The principal the token names, when it is a usable name.
    pub(crate) principal: Option<String>,
    /// The token's `jti`, when it is a usable name.
    pub(crate) token_id: Option<String>,
    /// Which issuer signed it.
    pub(crate) issuer: McpIssuer,
}

/// What [`McpTokens::verify`] found.
#[derive(Debug, PartialEq)]
pub(crate) enum McpVerified {
    /// The token is good.
    Ok(McpCaller),
    /// The token is refused.
    Refused(McpRefusal),
    /// The OIDC key set does not hold the token's key: refresh it, then ask again with `may_refresh` off.
    Refresh,
}

/// The public half of the server's own MCP issuer.
pub(crate) struct LocalIssuer {
    /// The `iss` of its tokens.
    pub(crate) url: String,
    /// The current public key and, during a rotation, the previous one. Each has a `kid`.
    pub(crate) keys: Vec<Jwk>,
}

impl LocalIssuer {
    /// Whether one of the held keys, picked by `kid`, signed the token.
    fn signed(&self, jws: &Jws<'_>) -> bool {
        let Some(kid) = jws.header.kid.as_deref() else {
            return false;
        };
        jws.header.alg == Alg::Es256
            && self
                .keys
                .iter()
                .filter(|key| key.kid.as_deref() == Some(kid) && key.fits(Alg::Es256))
                .any(|key| verify_signature(Alg::Es256, key, jws.signing_input, &jws.signature))
    }
}

/// The token check of `/mcp`.
pub(crate) struct McpTokens {
    audience: String,
    skew_secs: u64,
    oidc: Option<(Arc<Oidc>, RoleLists)>,
    local: Option<LocalIssuer>,
}

impl McpTokens {
    /// Builds the check, refusing a configuration in which a token could pass for another surface's.
    ///
    /// # Errors
    ///
    /// When no issuer is given, when the audience is empty, reserved or the SQL surfaces' own, or when both issuers
    /// have one URL.
    pub(crate) fn new(
        audience: String,
        skew_secs: u64,
        oidc: Option<(Arc<Oidc>, RoleLists)>,
        local: Option<LocalIssuer>,
    ) -> Result<Self, KrishivError> {
        if audience.is_empty() {
            return Err(invalid(
                AUDIENCE_KEY,
                &audience,
                "the MCP endpoint needs an audience",
            ));
        }
        if RESERVED_AUDIENCES
            .iter()
            .any(|prefix| audience.starts_with(prefix))
        {
            return Err(invalid(
                AUDIENCE_KEY,
                &audience,
                "the prefixes krishiv:cmp: and krishiv:ws: are reserved for platform tokens",
            ));
        }
        if let Some((oidc, _)) = &oidc {
            if oidc.audience() == audience {
                return Err(invalid(
                    AUDIENCE_KEY,
                    &audience,
                    "it must differ from krishiv.auth.oidc.audience, or an SQL token would open the MCP endpoint",
                ));
            }
            if local
                .as_ref()
                .is_some_and(|local| local.url == oidc.issuer())
            {
                return Err(invalid(
                    ISSUER_KEY,
                    oidc.issuer(),
                    "it must differ from krishiv.auth.oidc.issuer",
                ));
            }
        }
        if oidc.is_none() && local.is_none() {
            return Err(invalid(
                "krishiv.mcp.http.enabled",
                "true",
                "the MCP endpoint needs a token issuer: set krishiv.auth.oidc.issuer or krishiv.mcp.issuer.enabled",
            ));
        }
        Ok(Self {
            audience,
            skew_secs,
            oidc,
            local,
        })
    }

    /// Checks `token`, and that `certificate`, the principal of the connection's client certificate if it has one,
    /// is the principal the token names.
    pub(crate) fn verify(
        &self,
        token: &str,
        certificate: Option<&str>,
        now: Instant,
        unix_now: u64,
        may_refresh: bool,
    ) -> McpVerified {
        let verified = self.check(token, now, unix_now, may_refresh);
        match verified {
            McpVerified::Ok(caller) if certificate.is_some_and(|name| name != caller.principal) => {
                refused("certificate principal")
            }
            other => other,
        }
    }

    fn check(&self, token: &str, now: Instant, unix_now: u64, may_refresh: bool) -> McpVerified {
        let jws = match jose::parse_jws(token) {
            Ok(jws) => jws,
            Err(e) => return refused(reason_of(&e)),
        };
        let Ok(Some(issuer)) = jws.claims.opt_str("iss") else {
            return refused("iss");
        };
        // The unverified `iss` only picks the key set; the signature is checked against that set alone.
        if let Some((oidc, roles)) = self
            .oidc
            .as_ref()
            .filter(|(oidc, _)| oidc.issuer() == issuer)
        {
            match oidc.check_signature(&jws, now, may_refresh) {
                Ok(()) => {}
                Err(outcome) => match *outcome {
                    Verified::Refresh => return McpVerified::Refresh,
                    Verified::Failed(AuthFailure::Unavailable) => {
                        return refused("keys unavailable");
                    }
                    _ => return refused("signature"),
                },
            }
            let rules = self.rules(oidc.issuer(), oidc.principal_claim(), oidc.role_claim());
            return self.caller(&jws, &rules, unix_now, McpIssuer::Oidc, |group| {
                roles.role_of(group)
            });
        }
        if let Some(local) = self.local.as_ref().filter(|local| local.url == issuer) {
            if !local.signed(&jws) {
                return refused("signature");
            }
            let rules = self.rules(&local.url, "sub", "groups");
            return self.caller(&jws, &rules, unix_now, McpIssuer::Local, local_role);
        }
        refused("iss")
    }

    fn rules<'a>(
        &'a self,
        issuer: &'a str,
        principal_claim: &'a str,
        role_claim: &'a str,
    ) -> ClaimRules<'a> {
        ClaimRules {
            issuer,
            audience: &self.audience,
            compute_audience: None,
            principal_claim,
            role_claim,
            skew_secs: self.skew_secs,
            max_lifetime_secs: MAX_LIFETIME_SECS,
        }
    }

    /// The claims of a token whose signature is already checked.
    fn caller(
        &self,
        jws: &Jws<'_>,
        rules: &ClaimRules<'_>,
        unix_now: u64,
        issuer: McpIssuer,
        role_of: impl Fn(&str) -> Option<Role>,
    ) -> McpVerified {
        // The shared claim check allows a token without `iat`; a revocation of a principal needs it.
        let Some(issued_at) = jws.claims.get("iat").and_then(serde_json::Value::as_f64) else {
            return refused("iat");
        };
        let identity = match jose::check_claims(&jws.claims, rules, unix_now) {
            Ok(identity) => identity,
            Err(e @ JoseError::Invalid("audience")) => {
                let name = |claim: &str| {
                    let value = jws.claims.opt_str(claim).ok().flatten()?;
                    jose::is_name(value).then(|| value.to_owned())
                };
                return McpVerified::Refused(McpRefusal {
                    reason: reason_of(&e),
                    misused: Some(MisusedToken {
                        principal: name(rules.principal_claim),
                        token_id: name("jti"),
                        issuer,
                    }),
                });
            }
            Err(e) => return refused(reason_of(&e)),
        };
        let Identity {
            principal,
            groups,
            token_id,
            act,
            exp,
            ..
        } = identity;
        if act.is_some() || jws.claims.get("act").is_some() {
            return refused("act");
        }
        let Some(token_id) = token_id else {
            return refused("jti");
        };
        let role = groups
            .iter()
            .filter_map(|group| role_of(group))
            .max()
            .unwrap_or(Role::Viewer);
        let groups = match issuer {
            McpIssuer::Oidc => groups,
            McpIssuer::Local => Vec::new(),
        };
        McpVerified::Ok(McpCaller {
            principal,
            role,
            groups,
            token_id,
            issued_at,
            expires_at: exp,
            issuer,
        })
    }
}

/// The local issuer writes engine role names, so they are read as such and never through the OIDC role lists.
fn local_role(group: &str) -> Option<Role> {
    match group {
        "viewer" => Some(Role::Viewer),
        "operator" => Some(Role::Operator),
        "admin" => Some(Role::Admin),
        _ => None,
    }
}

fn refused(reason: &'static str) -> McpVerified {
    McpVerified::Refused(McpRefusal {
        reason,
        misused: None,
    })
}

fn reason_of(e: &JoseError) -> &'static str {
    match e {
        JoseError::Expired => "expired",
        JoseError::Invalid("audience") => "aud",
        JoseError::Invalid("issued in the future") => "iat in the future",
        JoseError::Invalid("lifetime") => "lifetime over 900 s",
        JoseError::Invalid(reason) => reason,
        // A refusal a later `krishiv-jose` adds: still refused, without a named reason.
        _ => "invalid token",
    }
}
