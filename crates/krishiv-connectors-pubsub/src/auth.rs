// SPDX-License-Identifier: Apache-2.0
//! Bearer tokens: a token signed here with a service account's key, or Google's application
//! default credentials.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{RSA_PKCS1_SHA256, RsaKeyPair};
use krishiv_common::secret::SecretString;
use krishiv_store::egress::{EgressRefusal, EgressScope};
use krishiv_store::{PolicyConnector, Redirects};
use object_store::gcp::{GcpCredentialProvider, GoogleCloudStorageBuilder};
use rustls::pki_types::PrivatePkcs8KeyDer;
use rustls::pki_types::pem::PemObject;
use serde_json::json;
use tokio::sync::Mutex;
use tonic::metadata::{Ascii, MetadataValue};

use crate::error::PubsubError;

/// Who a signed token is for.
const AUDIENCE: &str = "https://pubsub.googleapis.com/";
/// How long a signed token is valid; Google accepts no more.
const LIFETIME: Duration = Duration::from_secs(3_600);
/// A signed token is replaced this long before it ends.
const EARLY: Duration = Duration::from_secs(300);

/// How the client signs in.
#[derive(Debug, Clone)]
pub(crate) enum Login {
    /// Not at all (an emulator).
    None,
    /// With a service account's key.
    ServiceAccount(ServiceKey),
    /// With what the environment gives.
    ApplicationDefault,
}

/// A service account's key.
#[derive(Clone)]
pub(crate) struct ServiceKey {
    pair: Arc<RsaKeyPair>,
    email: String,
    id: String,
}

impl fmt::Debug for ServiceKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ServiceKey(redacted)")
    }
}

impl ServiceKey {
    /// Reads the JSON file Google gives for a key. `None` when it is not one.
    pub(crate) fn parse(text: &SecretString) -> Option<Self> {
        let json: serde_json::Value = serde_json::from_str(text.expose_secret()).ok()?;
        let field = |name: &str| {
            json.get(name)
                .and_then(serde_json::Value::as_str)
                .filter(|v| !v.is_empty())
        };
        let der = PrivatePkcs8KeyDer::from_pem_slice(field("private_key")?.as_bytes()).ok()?;
        Some(Self {
            pair: Arc::new(RsaKeyPair::from_pkcs8(der.secret_pkcs8_der()).ok()?),
            email: field("client_email")?.to_owned(),
            id: field("private_key_id")?.to_owned(),
        })
    }

    /// A token valid from `now` (seconds since 1970) for [`LIFETIME`].
    fn sign(&self, now: u64) -> Result<String, PubsubError> {
        let header = json!({"alg": "RS256", "typ": "JWT", "kid": self.id});
        let claims = json!({
            "iss": self.email,
            "sub": self.email,
            "aud": AUDIENCE,
            "iat": now,
            "exp": now.saturating_add(LIFETIME.as_secs()),
        });
        let mut token = base64url(header.to_string().as_bytes());
        token.push('.');
        token.push_str(&base64url(claims.to_string().as_bytes()));
        let mut signature = vec![0; self.pair.public_modulus_len()];
        self.pair
            .sign(
                &RSA_PKCS1_SHA256,
                &SystemRandom::new(),
                token.as_bytes(),
                &mut signature,
            )
            .map_err(|_| PubsubError::client("the service account key cannot sign"))?;
        token.push('.');
        token.push_str(&base64url(&signature));
        Ok(token)
    }
}

/// Base64 with the URL alphabet, without padding.
fn base64url(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let word = chunk
            .iter()
            .chain(std::iter::repeat(&0))
            .take(3)
            .fold(0_u32, |word, b| (word << 8) | u32::from(*b));
        for place in 0..=chunk.len() {
            let index = (word >> (18 - 6 * place)) & 63;
            if let Some(c) = ALPHABET.get(index as usize) {
                out.push(char::from(*c));
            }
        }
    }
    out
}

/// Gives the `authorization` value of each request.
pub(crate) struct Auth {
    login: Login,
    scope: EgressScope,
    signed: Mutex<Option<(MetadataValue<Ascii>, Instant)>>,
    provider: Mutex<Option<GcpCredentialProvider>>,
}

impl fmt::Debug for Auth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Auth")
            .field("login", &self.login)
            .finish_non_exhaustive()
    }
}

impl Auth {
    pub(crate) fn new(login: Login, scope: EgressScope) -> Self {
        Self {
            login,
            scope,
            signed: Mutex::new(None),
            provider: Mutex::new(None),
        }
    }

    /// The value to send now, or `None` when the client does not sign in.
    pub(crate) async fn bearer(&self) -> Result<Option<MetadataValue<Ascii>>, PubsubError> {
        match &self.login {
            Login::None => Ok(None),
            Login::ServiceAccount(key) => {
                let mut signed = self.signed.lock().await;
                if let Some((value, until)) = signed.as_ref()
                    && Instant::now() < *until
                {
                    return Ok(Some(value.clone()));
                }
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| PubsubError::client("the system clock is before 1970"))?;
                let value = header(&key.sign(now.as_secs())?)?;
                *signed = Some((
                    value.clone(),
                    Instant::now() + LIFETIME.saturating_sub(EARLY),
                ));
                Ok(Some(value))
            }
            Login::ApplicationDefault => {
                let credential = self
                    .provider()
                    .await?
                    .get_credential()
                    .await
                    .map_err(|e| default_failed(&e))?;
                if credential.bearer.is_empty() {
                    return Err(PubsubError::client(
                        "the application default credentials give no token",
                    ));
                }
                header(&credential.bearer).map(Some)
            }
        }
    }

    /// The provider of the application default credentials; it caches and renews its token.
    async fn provider(&self) -> Result<GcpCredentialProvider, PubsubError> {
        let mut provider = self.provider.lock().await;
        if let Some(provider) = provider.as_ref() {
            return Ok(Arc::clone(provider));
        }
        // The store is never used: only its credentials are. Their scope is `cloud-platform`.
        let store = GoogleCloudStorageBuilder::from_env()
            .with_bucket_name("unused")
            .with_http_connector(PolicyConnector::new(
                self.scope.clone(),
                Redirects::None,
                None,
            ))
            .build()
            .map_err(|e| PubsubError::Client {
                reason: "the application default credentials cannot be used",
                detail: e.to_string(),
            })?;
        Ok(Arc::clone(provider.insert(Arc::clone(store.credentials()))))
    }
}

/// The failure of a token request. It can pass, so the caller may ask again.
fn default_failed(e: &object_store::Error) -> PubsubError {
    match EgressRefusal::find_in(e) {
        Some(refusal) => PubsubError::Egress(refusal),
        None => PubsubError::Transport {
            detail: e.to_string(),
        },
    }
}

fn header(token: &str) -> Result<MetadataValue<Ascii>, PubsubError> {
    let mut value = MetadataValue::try_from(format!("Bearer {token}"))
        .map_err(|_| PubsubError::client("the token cannot be sent in a header"))?;
    value.set_sensitive(true);
    Ok(value)
}

#[cfg(test)]
pub(crate) mod tests {
    use aws_lc_rs::encoding::AsDer;
    use aws_lc_rs::rsa::{KeyPair, KeySize};
    use aws_lc_rs::signature::{KeyPair as _, RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};

    use super::*;

    /// A key file made for this test run.
    pub(crate) fn key_file() -> String {
        let pair = KeyPair::generate(KeySize::Rsa2048).unwrap();
        let der = AsDer::<aws_lc_rs::encoding::Pkcs8V1Der<'_>>::as_der(&pair).unwrap();
        let mut body = base64url(der.as_ref()).replace('-', "+").replace('_', "/");
        while !body.len().is_multiple_of(4) {
            body.push('=');
        }
        let pem = format!("-----BEGIN PRIVATE KEY-----\n{body}\n-----END PRIVATE KEY-----\n");
        json!({
            "type": "service_account",
            "private_key": pem,
            "private_key_id": "key-7",
            "client_email": "reader@example.iam.gserviceaccount.com",
        })
        .to_string()
    }

    fn unbase64url(text: &str) -> Vec<u8> {
        let mut out = Vec::new();
        let (mut word, mut bits) = (0_u32, 0);
        for c in text.bytes() {
            let value = match c {
                b'A'..=b'Z' => c - b'A',
                b'a'..=b'z' => c - b'a' + 26,
                b'0'..=b'9' => c - b'0' + 52,
                b'-' => 62,
                _ => 63,
            };
            word = (word << 6) | u32::from(value);
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                out.push(u8::try_from((word >> bits) & 255).unwrap());
            }
        }
        out
    }

    #[test]
    fn base64url_has_no_padding() {
        for (bytes, text) in [
            (&b""[..], ""),
            (b"f", "Zg"),
            (b"ab", "YWI"),
            (b"foo", "Zm9v"),
            (&[251, 255, 254], "-__-"),
        ] {
            assert_eq!(base64url(bytes), text);
        }
    }

    #[test]
    fn a_token_is_signed_with_the_key_of_the_account() {
        let key = ServiceKey::parse(&SecretString::new(key_file())).unwrap();
        let token = key.sign(1_000).unwrap();
        let (signed, signature) = token.rsplit_once('.').unwrap();
        let (head, claims) = signed.split_once('.').unwrap();
        let head: serde_json::Value = serde_json::from_slice(&unbase64url(head)).unwrap();
        assert_eq!(head, json!({"alg": "RS256", "typ": "JWT", "kid": "key-7"}));
        let claims: serde_json::Value = serde_json::from_slice(&unbase64url(claims)).unwrap();
        assert_eq!(claims["iss"], "reader@example.iam.gserviceaccount.com");
        assert_eq!(claims["sub"], claims["iss"]);
        assert_eq!(claims["aud"], AUDIENCE);
        assert_eq!(
            (&claims["iat"], &claims["exp"]),
            (&json!(1_000), &json!(4_600))
        );
        UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, key.pair.public_key().as_ref())
            .verify(signed.as_bytes(), &unbase64url(signature))
            .unwrap();
    }

    #[test]
    fn a_text_that_is_no_key_file_is_refused() {
        let file = key_file();
        for text in [
            "",
            "{}",
            "not json",
            &file.replace("private_key_id", "other"),
            &file.replace("client_email", "other"),
            &file.replace("BEGIN PRIVATE", "BEGIN PUBLIC"),
        ] {
            assert!(ServiceKey::parse(&SecretString::new(text)).is_none());
        }
    }

    #[tokio::test]
    async fn a_token_is_kept_and_never_printed() {
        let key = ServiceKey::parse(&SecretString::new(key_file())).unwrap();
        let auth = Auth::new(Login::ServiceAccount(key), crate::fake::scope());
        let first = auth.bearer().await.unwrap().unwrap();
        let second = auth.bearer().await.unwrap().unwrap();
        assert_eq!(first, second);
        let token = first.to_str().unwrap().strip_prefix("Bearer ").unwrap();
        let printed = format!("{first:?} {auth:?}");
        assert!(!printed.contains(token), "{printed}");
        assert!(!printed.contains("reader@"), "{printed}");
    }
}
