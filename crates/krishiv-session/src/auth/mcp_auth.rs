// SPDX-License-Identifier: Apache-2.0
//! Sign-in for the MCP endpoint `krishiv server` serves over HTTP at `/mcp`.
//!
//! [`McpHttpConfig`] reads the `krishiv.mcp.*` settings and refuses a set-up in which the endpoint could not work or
//! would not be safe. [`McpAuth`] is built from it once per server. It checks the caller of each request, signs tokens
//! when the local issuer is on, and revokes them.
//!
//! The endpoint takes one kind of credential: a signed bearer token of at most 15 minutes that names the endpoint's own
//! audience. Static tokens are never looked up. A client certificate never signs a caller in; when there is one, its
//! principal must be the token's.
//!
//! It shares two things with [`ServerAuth`]: the per-address failure throttle, so that failures on one surface count on
//! all, and the OIDC key set, so that there is one fetch thread.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use krishiv_common::config::{
    COMPUTE_ID, Config, ConfigEntry, MCP_AUDIENCE, MCP_HTTP_ENABLED, MCP_HTTP_WRITE_TOOLS,
    MCP_ISSUER_ENABLED, MCP_ISSUER_KEY_FILE, MCP_ISSUER_PREVIOUS_KEY_FILE, MCP_ISSUER_URL,
    MCP_LIMITS_CONCURRENT, MCP_LIMITS_MAX_BYTES, MCP_LIMITS_MAX_COST, MCP_LIMITS_MAX_ROWS,
    MCP_LIMITS_PER_MINUTE, MCP_LIMITS_PER_TOKEN, MCP_LIMITS_TIMEOUT, MCP_REVOCATION_FILE,
    PLATFORM_ACCESS_CHECK_URL,
};
use krishiv_common::error::KrishivError;

use super::mcp::{MAX_LIFETIME_SECS, McpCaller, McpIssuer, McpRefusal, McpTokens, McpVerified};
use super::mcp_issuer::{McpSigner, MintError, MintedToken};
use super::oidc::unix_now;
use super::program::ProgramClass;
use super::revocations::{Revocations, Revoke, RevokeError};
use super::secret_ref::invalid;
use super::server::timeless;
use super::{AuthConfig, MtlsConfig, Role, ServerAuth};

/// What one principal may use through the endpoint (`krishiv.mcp.limits.*`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct McpLimits {
    /// The most rows one call returns.
    pub max_rows: u64,
    /// The most result bytes one call returns.
    pub max_bytes: u64,
    /// The highest estimated cost of a query, `None` for no limit.
    pub max_cost: Option<u64>,
    /// The longest a call may run.
    pub timeout: Duration,
    /// How many calls of one principal may run at once.
    pub concurrent: u64,
    /// How many calls one principal may make in a minute.
    pub per_minute: u64,
    /// How many calls one token may make in a minute, `None` for no limit of its own.
    pub per_token: Option<u64>,
}

/// The server's own token issuer (`krishiv.mcp.issuer.*`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct McpIssuerConfig {
    /// The `iss` of its tokens.
    pub url: String,
    /// The PKCS#8 PEM file of the P-256 key it signs with.
    pub key_file: PathBuf,
    /// The key before a rotation: its tokens are still accepted, and it signs nothing.
    pub previous_key_file: Option<PathBuf>,
}

/// The settings of the MCP endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct McpHttpConfig {
    /// The audience a token must name, exactly.
    pub audience: String,
    /// The file that keeps the revocations over a restart.
    pub revocation_file: PathBuf,
    /// The local issuer, when it is on.
    pub issuer: Option<McpIssuerConfig>,
    /// The limits of one principal.
    pub limits: McpLimits,
    /// Whether `krishiv.mcp.http.writeTools` names `run_write`, the one tool that writes.
    pub run_write: bool,
}

impl McpHttpConfig {
    /// Reads the settings, `None` when `krishiv.mcp.http.enabled` is false.
    ///
    /// # Errors
    ///
    /// `KRISHIV_INVALID_CONFIG_VALUE` naming the key when a required setting is missing, or when the engine belongs to
    /// the platform, which serves MCP itself.
    pub fn from_config(config: &Config) -> Result<Option<Self>, KrishivError> {
        if !flag(config, &MCP_HTTP_ENABLED) {
            return Ok(None);
        }
        for entry in [&COMPUTE_ID, &PLATFORM_ACCESS_CHECK_URL] {
            if text(config, entry).is_some() {
                return Err(invalid(
                    MCP_HTTP_ENABLED.key,
                    "true",
                    &format!(
                        "`{}` is set, so this engine is a compute of the platform: use the platform's MCP endpoint",
                        entry.key
                    ),
                ));
            }
        }
        let audience = required(config, &MCP_AUDIENCE, &MCP_HTTP_ENABLED)?;
        let revocation_file = required(config, &MCP_REVOCATION_FILE, &MCP_HTTP_ENABLED)?.into();
        let issuer = if flag(config, &MCP_ISSUER_ENABLED) {
            Some(McpIssuerConfig {
                url: required(config, &MCP_ISSUER_URL, &MCP_ISSUER_ENABLED)?,
                key_file: required(config, &MCP_ISSUER_KEY_FILE, &MCP_ISSUER_ENABLED)?.into(),
                previous_key_file: text(config, &MCP_ISSUER_PREVIOUS_KEY_FILE).map(PathBuf::from),
            })
        } else {
            None
        };
        let run_write = write_tools(config)?;
        Ok(Some(Self {
            run_write,
            audience,
            revocation_file,
            issuer,
            limits: McpLimits {
                max_rows: count(config, &MCP_LIMITS_MAX_ROWS)?,
                max_bytes: present(
                    config
                        .get(&MCP_LIMITS_MAX_BYTES)
                        .and_then(krishiv_common::config::ConfigValue::as_size),
                    &MCP_LIMITS_MAX_BYTES,
                )?,
                max_cost: optional_count(config, &MCP_LIMITS_MAX_COST),
                timeout: present(
                    config
                        .get(&MCP_LIMITS_TIMEOUT)
                        .and_then(krishiv_common::config::ConfigValue::as_duration),
                    &MCP_LIMITS_TIMEOUT,
                )?,
                concurrent: count(config, &MCP_LIMITS_CONCURRENT)?,
                per_minute: count(config, &MCP_LIMITS_PER_MINUTE)?,
                per_token: optional_count(config, &MCP_LIMITS_PER_TOKEN),
            },
        }))
    }
}

/// Whether the write tool is on; a name that is not a write tool is refused.
fn write_tools(config: &Config) -> Result<bool, KrishivError> {
    let mut on = false;
    let list = text(config, &MCP_HTTP_WRITE_TOOLS).unwrap_or_default();
    for name in list.split(',').map(str::trim).filter(|n| !n.is_empty()) {
        if name != "run_write" {
            return Err(invalid(
                MCP_HTTP_WRITE_TOOLS.key,
                name,
                "the one write tool is `run_write`",
            ));
        }
        on = true;
    }
    Ok(on)
}

fn flag(config: &Config, entry: &'static ConfigEntry) -> bool {
    config
        .get(entry)
        .and_then(krishiv_common::config::ConfigValue::as_bool)
        == Some(true)
}

/// The value of a text setting; an empty one counts as unset.
fn text<'a>(config: &'a Config, entry: &'static ConfigEntry) -> Option<&'a str> {
    config
        .get(entry)
        .and_then(krishiv_common::config::ConfigValue::as_str)
        .filter(|value| !value.is_empty())
}

fn required(
    config: &Config,
    entry: &'static ConfigEntry,
    by: &'static ConfigEntry,
) -> Result<String, KrishivError> {
    text(config, entry).map(str::to_owned).ok_or_else(|| {
        invalid(
            entry.key,
            "",
            &format!("it is required when `{}` is true", by.key),
        )
    })
}

fn optional_count(config: &Config, entry: &'static ConfigEntry) -> Option<u64> {
    config
        .get(entry)
        .and_then(krishiv_common::config::ConfigValue::as_int)
        .and_then(|value| u64::try_from(value).ok())
}

fn count(config: &Config, entry: &'static ConfigEntry) -> Result<u64, KrishivError> {
    present(optional_count(config, entry), entry)
}

/// The value of a setting that has a default, so it is only missing when the registry is wrong.
fn present<T>(value: Option<T>, entry: &'static ConfigEntry) -> Result<T, KrishivError> {
    value.ok_or_else(|| invalid(entry.key, "", "a value is required"))
}

/// The caller of a request was refused. The answer is the same 401 whatever the reason, which is in the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct McpUnauthorized;

/// The sign-in of the MCP endpoint: one per server.
pub struct McpAuth {
    server: Arc<ServerAuth>,
    mtls: MtlsConfig,
    tokens: McpTokens,
    signer: Option<McpSigner>,
    /// The server's own list: a revocation here refuses the principal on every listener.
    revocations: Arc<Revocations>,
}

/// Names no key and no caller.
impl std::fmt::Debug for McpAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpAuth")
            .field("issues_tokens", &self.signer.is_some())
            .finish_non_exhaustive()
    }
}

impl McpAuth {
    /// Opens the keys and the revocation file, and logs once what a token needs.
    ///
    /// `auth` is the configuration `server` was built from.
    ///
    /// # Errors
    ///
    /// `KRISHIV_INVALID_CONFIG_VALUE` when there is no issuer, when the audience or issuer address is one that another
    /// surface uses, or when a key file or the revocation file cannot be used.
    pub fn new(
        config: &McpHttpConfig,
        auth: &AuthConfig,
        server: Arc<ServerAuth>,
    ) -> Result<Self, KrishivError> {
        let skew_secs = auth.oidc.clock_skew.as_secs();
        let signer = config
            .issuer
            .as_ref()
            .map(|issuer| {
                McpSigner::open(
                    issuer.url.clone(),
                    config.audience.clone(),
                    &issuer.key_file,
                    issuer.previous_key_file.as_deref(),
                )
            })
            .transpose()?;
        let oidc = server
            .oidc()
            .map(|oidc| (Arc::clone(oidc), auth.oidc.roles.clone()));
        let issuers: Vec<&str> = [
            auth.oidc.issuer.as_deref().filter(|_| oidc.is_some()),
            config.issuer.as_ref().map(|issuer| issuer.url.as_str()),
        ]
        .into_iter()
        .flatten()
        .collect();
        let tokens = McpTokens::new(
            config.audience.clone(),
            skew_secs,
            oidc,
            signer.as_ref().map(McpSigner::verifier),
        )?;
        let revocations = Arc::clone(server.revocation_list());
        revocations.open_file(
            "krishiv.mcp.revocation.file",
            &config.revocation_file,
            unix_now(),
        )?;
        tracing::info!(
            target: "krishiv::auth",
            issuers = %issuers.join(", "),
            audience = %config.audience,
            "/mcp accepts signed bearer tokens only: 15 minutes at most, `iat` and `jti` required"
        );
        Ok(Self {
            server,
            mtls: auth.mtls.clone(),
            tokens,
            signer,
            revocations,
        })
    }

    /// Whether `peer` failed too often and is refused for a while. The server asks before it looks at the request.
    ///
    /// # Errors
    ///
    /// [`McpUnauthorized`] when it is.
    pub fn check_throttle(&self, peer: SocketAddr) -> Result<(), McpUnauthorized> {
        if self.server.throttle().is_blocked(peer.ip(), Instant::now()) {
            return Err(log_refusal(peer, "throttled"));
        }
        Ok(())
    }

    /// The caller of one request.
    ///
    /// `authorization` holds the value of every `Authorization` header of the request, and `certificate` the leaf of a
    /// verified client certificate. The key set is fetched at most once when it lacks the token's key.
    ///
    /// # Errors
    ///
    /// [`McpUnauthorized`] when there is not exactly one good token, when a client certificate names another principal
    /// or is one that the program role lists do not let in here, or when the token is revoked. The reason is logged
    /// (target `krishiv::auth`). A real token that is revoked or was made for another audience is also audited (target
    /// `krishiv::audit`).
    pub async fn authenticate(
        &self,
        peer: SocketAddr,
        authorization: &[&[u8]],
        certificate: Option<&[u8]>,
    ) -> Result<McpCaller, McpUnauthorized> {
        let token = match authorization {
            [] => return Err(log_refusal(peer, "no bearer token")),
            [value] => bearer(value).ok_or("not a bearer token"),
            _ => Err("more than one Authorization header"),
        }
        .map_err(|reason| self.refuse(peer, reason))?;
        let principal = match certificate.filter(|_| self.mtls.is_on()) {
            None => None,
            Some(leaf) => Some(
                self.certificate_principal(leaf)
                    .map_err(|reason| self.refuse(peer, reason))?,
            ),
        };
        let caller = match self.verify(token, principal.as_deref()).await {
            Ok(caller) => caller,
            Err(McpRefusal { reason, misused }) => {
                if let Some(token) = misused {
                    audit_refusal(
                        token.principal.as_deref(),
                        token.token_id.as_deref(),
                        token.issuer,
                        reason,
                    );
                }
                return Err(match reason {
                    // Neither says that the caller is guessing.
                    "expired" | "keys unavailable" => log_refusal(peer, reason),
                    _ => self.refuse(peer, reason),
                });
            }
        };
        // The certificate is a credential of its own, without an issue time: a token issued after its principal's
        // revocation does not bring it back.
        let revoked_certificate = principal
            .as_deref()
            .is_some_and(|name| self.revocations.refuses(timeless(name), unix_now()));
        if revoked_certificate || self.revocations.is_revoked(&caller) {
            audit_refusal(
                Some(&caller.principal),
                Some(&caller.token_id),
                caller.issuer,
                "revoked",
            );
            return Err(self.refuse(peer, "revoked"));
        }
        Ok(caller)
    }

    /// The principal the client certificate `leaf` names, by the rules [`ServerAuth`] applies to it.
    ///
    /// A confirmed program only opens sessions that the platform's access check confirms. This endpoint asks for no
    /// such check, so it refuses the program, whatever the token says.
    fn certificate_principal(&self, leaf: &[u8]) -> Result<String, &'static str> {
        match self.mtls.program.classify(leaf) {
            ProgramClass::Unset => self
                .mtls
                .principal_of(leaf)
                .map(|(principal, _)| principal)
                .ok_or("unreadable certificate"),
            ProgramClass::Trusted(uri) => Ok(uri),
            ProgramClass::Confirmed(_) => Err("confirmed program certificate"),
            ProgramClass::Refused => Err("certificate role not accepted"),
        }
    }

    async fn verify(
        &self,
        token: &str,
        certificate: Option<&str>,
    ) -> Result<McpCaller, McpRefusal> {
        let ask = |may_refresh| {
            self.tokens
                .verify(token, certificate, Instant::now(), unix_now(), may_refresh)
        };
        let mut verified = ask(true);
        if verified == McpVerified::Refresh {
            if let Some(oidc) = self.server.oidc() {
                // An error means the fetch thread has stopped, which the second check then reports.
                drop(oidc.refresh().await);
            }
            verified = ask(false);
        }
        match verified {
            McpVerified::Ok(caller) => Ok(caller),
            McpVerified::Refused(refusal) => Err(refusal),
            McpVerified::Refresh => Err(McpRefusal {
                reason: "keys unavailable",
                misused: None,
            }),
        }
    }

    /// Refuses a request whose credential is wrong, which counts toward the throttle of its address.
    fn refuse(&self, peer: SocketAddr, reason: &'static str) -> McpUnauthorized {
        let refused = log_refusal(peer, reason);
        if self
            .server
            .throttle()
            .record_failure(peer.ip(), Instant::now())
        {
            tracing::warn!(
                target: "krishiv::auth",
                peer = %peer.ip(),
                "authentication failures from this address are throttled"
            );
        }
        refused
    }

    /// Signs a token for `principal`, for the admin `admin`. Without `ttl` it lives 15 minutes.
    ///
    /// # Errors
    ///
    /// [`MintError`] when the local issuer is off, when the principal or lifetime is refused, when a revocation of
    /// the principal still covers a token issued now, or when signing fails.
    pub fn mint(
        &self,
        admin: &str,
        principal: &str,
        role: Role,
        ttl: Option<Duration>,
    ) -> Result<MintedToken, MintError> {
        let signer = self.signer.as_ref().ok_or(MintError::NoIssuer)?;
        let ttl_secs = ttl.map_or(MAX_LIFETIME_SECS, |ttl| ttl.as_secs());
        let now = unix_now();
        if let Some(wait_secs) = self.revocations.principal_wait(principal, now) {
            return Err(MintError::Revoked { wait_secs });
        }
        let minted = signer.mint(principal, role, ttl_secs, now)?;
        tracing::info!(
            target: "krishiv::audit",
            admin = ?admin,
            principal = ?principal,
            roles = role.as_str(),
            jti = %minted.token_id,
            exp = minted.expires_at,
            "MCP token issued"
        );
        Ok(minted)
    }

    /// Refuses a token, or every token a principal has now, for the admin `admin`.
    ///
    /// # Errors
    ///
    /// [`RevokeError::Name`] when no token can match and [`RevokeError::Full`] when the list has no room: nothing was
    /// revoked. [`RevokeError::NotSaved`] when the revocation is active and could not be confirmed as saved, so do
    /// not rely on it after a restart.
    pub fn revoke(&self, admin: &str, what: Revoke<'_>) -> Result<(), RevokeError> {
        let now = unix_now();
        let result = self.revocations.revoke(what, now);
        if !matches!(result, Err(RevokeError::Name(_) | RevokeError::Full)) {
            let (jti, principal) = match what {
                Revoke::Token(jti) => (Some(jti), None),
                Revoke::Principal(principal) => (None, Some(principal)),
            };
            tracing::info!(
                target: "krishiv::audit",
                admin = ?admin,
                jti,
                principal,
                at = now,
                saved = result.is_ok(),
                "MCP access revoked"
            );
        }
        result
    }

    /// The public keys of the local issuer as a JWK set, `None` when it is off.
    #[must_use]
    pub fn jwks(&self) -> Option<serde_json::Value> {
        self.signer.as_ref().map(McpSigner::jwks)
    }
}

/// The token of an `Authorization: Bearer <token>` value. The scheme is read in any case (RFC 9110, 11.1).
fn bearer(value: &[u8]) -> Option<&str> {
    let (scheme, token) = std::str::from_utf8(value).ok()?.split_once(' ')?;
    let token = token.trim_matches(' ');
    (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty()).then_some(token)
}

fn log_refusal(peer: SocketAddr, reason: &'static str) -> McpUnauthorized {
    tracing::warn!(target: "krishiv::auth", surface = "mcp", peer = %peer, reason, "authentication failed");
    McpUnauthorized
}

/// The audit record of a real token used where it should not be. The names passed the shared name check.
fn audit_refusal(
    principal: Option<&str>,
    jti: Option<&str>,
    issuer: McpIssuer,
    reason: &'static str,
) {
    tracing::warn!(
        target: "krishiv::audit",
        principal,
        jti,
        issuer = issuer.as_str(),
        reason,
        "MCP token refused"
    );
}
