// SPDX-License-Identifier: Apache-2.0
//! The server's own issuer of MCP tokens (`design/0.4-mcp-http.md` §4): ES256, keys from files.
//!
//! A key is never generated silently: [`create_key_file`] is the `krishiv auth mcp-key init` command.

use std::path::Path;

use aws_lc_rs::digest;
use aws_lc_rs::rand::{SecureRandom as _, SystemRandom};
use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair as _};
use krishiv_common::error::KrishivError;
use krishiv_common::secret::{SecretString, wipe_bytes};
use serde_json::{Value, json};

use super::Role;
use super::jose::{self, Jwk, KeyMaterial};
use super::mcp::{LocalIssuer, MAX_LIFETIME_SECS};
use super::secret_ref::{invalid, read_private_file};
use crate::durable_file;

const ISSUER_KEY: &str = "krishiv.mcp.issuer.url";
const KEY_FILE_KEY: &str = "krishiv.mcp.issuer.keyFile";
const PREVIOUS_KEY_FILE_KEY: &str = "krishiv.mcp.issuer.previousKeyFile";

/// The longest key file read. A P-256 key is about 250 bytes.
const MAX_KEY_FILE_BYTES: usize = 8 << 10;

const PEM_BEGIN: &str = "-----BEGIN PRIVATE KEY-----";
const PEM_END: &str = "-----END PRIVATE KEY-----";

/// A token the issuer signed.
#[derive(Clone, PartialEq, Eq)]
pub struct MintedToken {
    /// The token itself, a secret.
    pub token: String,
    /// Its `jti`.
    pub token_id: String,
    /// Its `exp`, in Unix seconds.
    pub expires_at: u64,
}

/// Never prints the token.
impl std::fmt::Debug for MintedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MintedToken")
            .field("token_id", &self.token_id)
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

/// Why no token was signed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MintError {
    /// This server signs no tokens.
    #[error("this server signs no MCP tokens: `krishiv.mcp.issuer.enabled` is false")]
    NoIssuer,
    /// The principal cannot be a token's `sub`.
    #[error("the principal is empty, too long, or has a control or format character")]
    Principal,
    /// The lifetime is zero or too long.
    #[error("a token lives between 1 second and 15 minutes")]
    Lifetime,
    /// The principal was revoked so recently that the token would be refused.
    #[error(
        "the principal was revoked, and a token issued now would be refused: try again in {wait_secs} seconds"
    )]
    Revoked {
        /// The seconds until a new token is accepted.
        wait_secs: u64,
    },
    /// The system's random source or the signature failed.
    #[error("the token could not be signed")]
    Signing,
}

/// The issuer: signs with the current key; the previous one only verifies.
pub(crate) struct McpSigner {
    url: String,
    audience: String,
    key: EcdsaKeyPair,
    current: Jwk,
    previous: Option<Jwk>,
    random: SystemRandom,
}

impl McpSigner {
    /// Reads the key files.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` when the URL is empty, or a key file is unreadable, open to group or others, or
    /// not one PKCS#8 PEM P-256 key, or both files hold one key.
    pub(crate) fn open(
        url: String,
        audience: String,
        key_file: &Path,
        previous_key_file: Option<&Path>,
    ) -> Result<Self, KrishivError> {
        if url.is_empty() {
            return Err(invalid(
                ISSUER_KEY,
                &url,
                "the local MCP issuer needs a URL",
            ));
        }
        let key = read_key(KEY_FILE_KEY, key_file)?;
        let current = public_jwk(&key).ok_or_else(|| no_public_part(KEY_FILE_KEY, key_file))?;
        let previous = previous_key_file
            .map(|path| {
                let previous = public_jwk(&read_key(PREVIOUS_KEY_FILE_KEY, path)?)
                    .ok_or_else(|| no_public_part(PREVIOUS_KEY_FILE_KEY, path))?;
                if previous.kid == current.kid {
                    return Err(invalid(
                        PREVIOUS_KEY_FILE_KEY,
                        &format!("file:{}", path.display()),
                        "it holds the same key as krishiv.mcp.issuer.keyFile",
                    ));
                }
                Ok(previous)
            })
            .transpose()?;
        Ok(Self {
            url,
            audience,
            key,
            current,
            previous,
            random: SystemRandom::new(),
        })
    }

    /// The public half, for the token check.
    pub(crate) fn verifier(&self) -> LocalIssuer {
        LocalIssuer {
            url: self.url.clone(),
            keys: self.keys().cloned().collect(),
        }
    }

    /// The JWK set of `/.well-known/jwks.json`: public keys only.
    pub(crate) fn jwks(&self) -> Value {
        let keys: Vec<Value> = self
            .keys()
            .filter_map(|key| {
                let (x, y) = coordinates(key)?;
                Some(json!({
                    "kty": "EC", "crv": "P-256", "x": x, "y": y,
                    "use": "sig", "alg": "ES256", "kid": key.kid,
                }))
            })
            .collect();
        json!({ "keys": keys })
    }

    /// Signs a token for `principal` that lives `ttl_secs` from `now`.
    ///
    /// # Errors
    /// [`MintError`] when the principal or lifetime is refused, or signing fails.
    pub(crate) fn mint(
        &self,
        principal: &str,
        role: Role,
        ttl_secs: u64,
        now: u64,
    ) -> Result<MintedToken, MintError> {
        if !jose::is_name(principal) {
            return Err(MintError::Principal);
        }
        if ttl_secs == 0 || ttl_secs > MAX_LIFETIME_SECS {
            return Err(MintError::Lifetime);
        }
        let mut id = [0_u8; 16];
        self.random.fill(&mut id).map_err(|_| MintError::Signing)?;
        let token_id = b64url(&id);
        let expires_at = now.saturating_add(ttl_secs);
        let header = json!({"alg": "ES256", "typ": "JWT", "kid": self.current.kid});
        let claims = json!({
            "iss": self.url, "sub": principal, "aud": self.audience, "iat": now, "exp": expires_at,
            "jti": token_id, "groups": [role.as_str()],
        });
        let mut token = format!(
            "{}.{}",
            b64url(header.to_string().as_bytes()),
            b64url(claims.to_string().as_bytes())
        );
        let signature = self
            .key
            .sign(&self.random, token.as_bytes())
            .map_err(|_| MintError::Signing)?;
        token.push('.');
        token.push_str(&b64url(signature.as_ref()));
        Ok(MintedToken {
            token,
            token_id,
            expires_at,
        })
    }

    fn keys(&self) -> impl Iterator<Item = &Jwk> {
        std::iter::once(&self.current).chain(&self.previous)
    }
}

/// Writes a new P-256 key to `path` (PKCS#8 PEM, mode 0600) and returns its `kid`. Never overwrites a file.
///
/// # Errors
/// `AlreadyExists` when something is at `path`, or the I/O error.
pub fn create_key_file(path: &Path) -> std::io::Result<String> {
    let failed = |_| std::io::Error::other("the key could not be generated");
    let key = EcdsaKeyPair::generate(&ECDSA_P256_SHA256_FIXED_SIGNING).map_err(failed)?;
    let der = key.to_pkcs8v1().map_err(failed)?;
    durable_file::create(path, to_pem(der.as_ref()).expose_secret().as_bytes())?;
    public_jwk(&key)
        .and_then(|jwk| jwk.kid)
        .ok_or_else(|| std::io::Error::other("the key has no thumbprint"))
}

fn read_key(config_key: &str, path: &Path) -> Result<EcdsaKeyPair, KrishivError> {
    let pem = read_private_file(config_key, path, MAX_KEY_FILE_BYTES)?;
    from_pem(pem.expose_secret())
        .and_then(|mut der| {
            let key = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &der).ok();
            wipe_bytes(&mut der);
            key
        })
        .ok_or_else(|| {
            invalid(
                config_key,
                &format!("file:{}", path.display()),
                "the file is not one PKCS#8 PEM private key on P-256; make one with krishiv auth mcp-key init",
            )
        })
}

fn no_public_part(config_key: &str, path: &Path) -> KrishivError {
    invalid(
        config_key,
        &format!("file:{}", path.display()),
        "the public part of the key cannot be read",
    )
}

/// The verifying half of `key`, read back through the JWK-set parser: it is the only source of a [`Jwk`],
/// so the local key passes the checks a fetched one does.
fn public_jwk(key: &EcdsaKeyPair) -> Option<Jwk> {
    let (x, y) = key.public_key().as_ref().get(1..)?.split_at_checked(32)?;
    let set = json!({"keys": [{
        "kty": "EC", "crv": "P-256", "alg": "ES256", "x": b64url(x), "y": b64url(y),
    }]});
    let mut jwk = jose::parse_jwks(set.to_string().as_bytes()).ok()?.pop()?;
    jwk.kid = thumbprint(&jwk);
    Some(jwk)
}

/// The affine coordinates of a P-256 key, base64url.
fn coordinates(key: &Jwk) -> Option<(String, String)> {
    let KeyMaterial::Ec { point, .. } = &key.material else {
        return None;
    };
    let (x, y) = point.get(1..)?.split_at_checked(32)?;
    Some((b64url(x), b64url(y)))
}

/// The RFC 7638 thumbprint: SHA-256 over the required members, in this order, without spaces.
fn thumbprint(key: &Jwk) -> Option<String> {
    let (x, y) = coordinates(key)?;
    let members = format!(r#"{{"crv":"P-256","kty":"EC","x":"{x}","y":"{y}"}}"#);
    let hash = digest::digest(&digest::SHA256, members.as_bytes());
    Some(b64url(hash.as_ref()))
}

/// Unpadded base64url (RFC 7515 §2).
fn b64url(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let mut bits = 0_u32;
        for i in 0..3 {
            bits = (bits << 8) | u32::from(chunk.get(i).copied().unwrap_or(0));
        }
        for i in 0..=chunk.len() {
            out.push(char::from(ALPHABET[((bits >> (18 - 6 * i)) & 63) as usize]));
        }
    }
    out
}

/// The PEM of a PKCS#8 key. Every buffer that holds key text is sized once, so growing it leaves no copy
/// behind, and is zeroed on drop.
pub(super) fn to_pem(der: &[u8]) -> SecretString {
    const LINE: usize = 64;
    let encoded = SecretString::new(b64url(der));
    let padded = encoded.expose_secret().len().next_multiple_of(4);
    let body = encoded
        .expose_secret()
        .chars()
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            c => c,
        })
        .chain(std::iter::repeat('='))
        .take(padded);
    let mut pem =
        String::with_capacity(PEM_BEGIN.len() + padded + padded.div_ceil(LINE) + PEM_END.len() + 2);
    pem.push_str(PEM_BEGIN);
    for (i, c) in body.enumerate() {
        if i.is_multiple_of(LINE) {
            pem.push('\n');
        }
        pem.push(c);
    }
    pem.push('\n');
    pem.push_str(PEM_END);
    pem.push('\n');
    SecretString::new(pem)
}

/// The DER of a file that is exactly one `PRIVATE KEY` block. The caller wipes it.
fn from_pem(text: &str) -> Option<Vec<u8>> {
    let body = text.trim().strip_prefix(PEM_BEGIN)?.strip_suffix(PEM_END)?;
    // The base64url alphabet is refused here: PEM uses the standard one.
    if body.contains(['-', '_']) {
        return None;
    }
    // Sized once and zeroed on drop, as in `to_pem`.
    let mut encoded = String::with_capacity(body.len());
    for c in body.chars().filter(|c| !c.is_ascii_whitespace()) {
        encoded.push(match c {
            '+' => '-',
            '/' => '_',
            c => c,
        });
    }
    let encoded = SecretString::new(encoded);
    let encoded = encoded.expose_secret();
    if !encoded.len().is_multiple_of(4) {
        return None;
    }
    let unpadded = encoded
        .strip_suffix("==")
        .or(encoded.strip_suffix('='))
        .unwrap_or(encoded);
    jose::b64url_decode(unpadded).ok()
}
