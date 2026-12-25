// SPDX-License-Identifier: Apache-2.0

//! The key service: who wraps and unwraps the keys of Parquet files.
//!
//! The service and its address come from the server's configuration only. A
//! file names a KMS instance and URL too; they are never used, so a file
//! cannot make the engine connect anywhere.

use std::collections::BTreeMap;
use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures::future::BoxFuture;
use krishiv_common::Principal;
use krishiv_common::error::KrishivParquetKeyUnavailable;
use krishiv_common::secret::SecretString;
use zeroize::Zeroizing;

use super::cipher;
use crate::error::Result;
use crate::io::SecretResolver;
use krishiv_common::error::KrishivError;

/// Who asks the key service for what.
#[derive(Clone, Copy)]
pub struct KeyRequest<'a> {
    /// Who runs the query. A service that keeps grants checks this principal.
    pub principal: &'a Principal,
    /// The master key, as the options or the file name it. Text from a file is
    /// not trusted: look it up, never build a path or URL from it.
    pub master_key_id: &'a str,
    /// The option `parquet.encryption.key.access.token`.
    pub token: Option<&'a SecretString>,
    /// Resolves the server's secrets for the query.
    pub secrets: &'a dyn SecretResolver,
}

impl fmt::Debug for KeyRequest<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyRequest")
            .field("master_key_id", &self.master_key_id)
            .field("token", &self.token.is_some())
            .finish_non_exhaustive()
    }
}

/// Wraps and unwraps the keys of Parquet files with master keys that never
/// leave the service (parquet-java's `KmsClient`).
///
/// Errors reach the user: they must hold no key, token or wrapped key.
pub trait ParquetKeyService: Send + Sync + fmt::Debug {
    /// `key` wrapped by the request's master key, as text to store in a file.
    ///
    /// # Errors
    /// The master key is unknown, or the principal may not use it.
    fn wrap_key<'a>(
        &'a self,
        request: KeyRequest<'a>,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<String>>;

    /// The key [`Self::wrap_key`] made `wrapped` from.
    ///
    /// # Errors
    /// The master key is unknown, the principal may not use it, or `wrapped`
    /// was not made with it.
    fn unwrap_key<'a>(
        &'a self,
        request: KeyRequest<'a>,
        wrapped: &'a str,
    ) -> BoxFuture<'a, Result<Zeroizing<Vec<u8>>>>;

    /// Whether the request's principal may use its master key now. Asked each
    /// time a key the engine still holds is used again, so that a revoked
    /// grant takes effect at once.
    ///
    /// # Errors
    /// The master key is unknown, or the principal may not use it. The two
    /// should read the same, so that nobody can probe for key ids.
    fn authorize<'a>(&'a self, request: KeyRequest<'a>) -> BoxFuture<'a, Result<()>>;
}

/// An id from a file is cut here in messages.
const SHOWN: usize = 128;

/// `KRISHIV_PARQUET_KEY_UNAVAILABLE` for the key `id`.
pub(super) fn unavailable(id: &str, reason: &str) -> KrishivError {
    KrishivParquetKeyUnavailable {
        key_id: id.chars().take(SHOWN).collect(),
        reason: reason.to_owned(),
    }
    .into()
}

/// The built-in service `secrets`: each master key is a secret of the server,
/// holding the base64 text of a 128 or 256-bit AES key.
///
/// Keys are wrapped as parquet-java's `KeyToolkit.encryptKeyLocally` does, so
/// files are exchangeable with any client that wraps locally with the same
/// master keys.
#[derive(Debug, Clone, Default)]
pub struct SecretsKeyService {
    keys: BTreeMap<String, (String, String)>,
}

impl SecretsKeyService {
    /// A service of `keys`: master key id to the scope and key of its secret.
    #[must_use]
    pub fn new(keys: BTreeMap<String, (String, String)>) -> Self {
        Self { keys }
    }

    /// The master key of `request`, resolved for its principal. An unknown id
    /// and a refused secret are one error; the server's log has the reason.
    async fn master(&self, request: KeyRequest<'_>) -> Result<Zeroizing<Vec<u8>>> {
        let id = request.master_key_id;
        let refuse = |reason: &dyn fmt::Display| {
            // The id may come from a file: quoted, so it cannot forge a line.
            let shown: String = id.chars().take(SHOWN).collect();
            tracing::warn!(
                principal = %request.principal.name,
                master_key_id = ?shown,
                %reason,
                "a Parquet master key was refused"
            );
            unavailable(id, "the server has no such key, or you may not use it")
        };
        let (scope, key) = self
            .keys
            .get(id)
            .ok_or_else(|| refuse(&"the id is not configured"))?;
        let secret = request
            .secrets
            .resolve(request.principal, scope, key)
            .await
            .map_err(|e| refuse(&e))?;
        STANDARD
            .decode(secret.expose_secret().trim())
            .map(Zeroizing::new)
            .ok()
            .filter(|k| cipher::is_key_length(k.len()))
            .ok_or_else(|| {
                unavailable(
                    id,
                    "its secret is not the base64 text of a 128 or 256-bit key",
                )
            })
    }
}

impl ParquetKeyService for SecretsKeyService {
    fn wrap_key<'a>(
        &'a self,
        request: KeyRequest<'a>,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            let id = request.master_key_id;
            let master = self.master(request).await?;
            cipher::seal(&master, key, id.as_bytes())
                .map(|sealed| STANDARD.encode(sealed))
                .map_err(|reason| unavailable(id, reason))
        })
    }

    fn unwrap_key<'a>(
        &'a self,
        request: KeyRequest<'a>,
        wrapped: &'a str,
    ) -> BoxFuture<'a, Result<Zeroizing<Vec<u8>>>> {
        Box::pin(async move {
            let id = request.master_key_id;
            let master = self.master(request).await?;
            STANDARD
                .decode(wrapped)
                .ok()
                .and_then(|sealed| cipher::open(&master, &sealed, id.as_bytes()))
                .ok_or_else(|| {
                    unavailable(id, "the file's key was not wrapped with this master key")
                })
        })
    }

    fn authorize<'a>(&'a self, request: KeyRequest<'a>) -> BoxFuture<'a, Result<()>> {
        // Resolving the secret is what checks the grant.
        Box::pin(async move { self.master(request).await.map(drop) })
    }
}
