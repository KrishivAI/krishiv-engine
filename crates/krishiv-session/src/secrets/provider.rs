// SPDX-License-Identifier: Apache-2.0
//! The providers behind a scope: `env`, `file` and `kubernetes`, and the interface a host's own
//! provider implements. A provider only reads; grammar of the scope, `USAGE` and the tenant are
//! checked before it is asked.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::SecretString;

use super::path::{self, Layout, PathFailure};

/// The largest value of the `env` provider, in bytes, as for the server's own secrets.
const MAX_ENV_BYTES: usize = 16 * 1024;

/// Why a provider has no value for a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SecretReadError {
    /// The scope has no such key, or the key is not in the provider's grammar.
    NotFound,
    /// The provider could not answer. The text goes to the server log only, never to the query's
    /// error; it must not contain the value.
    Unavailable(String),
}

/// Reads the keys of one scope. Registered through a [`SecretProviderFactory`].
pub trait SecretProvider: fmt::Debug + Send + Sync {
    /// The value of `key` now. The engine caches it for `krishiv.secrets.refreshInterval` within
    /// a query, so a provider needs no cache of its own.
    ///
    /// # Errors
    /// [`SecretReadError`].
    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<SecretString, SecretReadError>>;
}

/// Makes the provider of the scopes declared with `krishiv.secrets.<scope>.provider = <name>`.
/// Given to [`crate::EngineRuntimeBuilder::secret_provider`].
pub trait SecretProviderFactory: fmt::Debug + Send + Sync {
    /// The name in `krishiv.secrets.<scope>.provider`; not `env`, `file` or `kubernetes`.
    fn name(&self) -> &str;

    /// The provider of `scope`. `options` are the scope's settings other than `provider`,
    /// `tenants` and `minRole`, without their prefix. It runs while the runtime is built and must
    /// refuse an option it does not know, without repeating a value that may be a credential.
    ///
    /// # Errors
    /// The startup refusal.
    fn build(
        &self,
        scope: &str,
        options: &BTreeMap<String, String>,
    ) -> Result<Arc<dyn SecretProvider>, KrishivError>;
}

/// How the `env` provider looks a variable up; a function, so a test needs no process variable.
pub(super) type EnvLookup = fn(&str) -> Option<std::ffi::OsString>;

/// The `env` provider: `<prefix><key>`. The environment is fixed for the process, so the first
/// answer is kept.
pub(super) struct EnvProvider {
    prefix: String,
    lookup: EnvLookup,
    seen: Mutex<HashMap<String, SecretString>>,
}

impl fmt::Debug for EnvProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnvProvider")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl EnvProvider {
    pub(super) fn new(prefix: String, lookup: EnvLookup) -> Self {
        Self {
            prefix,
            lookup,
            seen: Mutex::default(),
        }
    }

    fn value(&self, key: &str) -> Result<SecretString, SecretReadError> {
        let valid = !key.is_empty()
            && key
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
        if !valid {
            return Err(SecretReadError::NotFound);
        }
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(value) = seen.get(key) {
            return Ok(value.clone());
        }
        let name = format!("{}{key}", self.prefix);
        let raw = (self.lookup)(&name).ok_or(SecretReadError::NotFound)?;
        let text = raw
            .into_string()
            .map_err(|_| SecretReadError::Unavailable(format!("{name} is not UTF-8")))?;
        if text.len() > MAX_ENV_BYTES {
            return Err(SecretReadError::Unavailable(format!(
                "{name} is longer than {MAX_ENV_BYTES} bytes"
            )));
        }
        let value = SecretString::from(text);
        seen.insert(key.to_owned(), value.clone());
        Ok(value)
    }
}

impl SecretProvider for EnvProvider {
    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<SecretString, SecretReadError>> {
        Box::pin(std::future::ready(self.value(key)))
    }
}

/// The `file` and `kubernetes` providers: the file `key` under the directory, read at each call,
/// so a changed file or a kubelet swap shows at the next one.
#[derive(Debug)]
pub(super) struct DirectoryProvider {
    root: Arc<Path>,
    layout: Layout,
}

impl DirectoryProvider {
    pub(super) fn new(root: PathBuf, layout: Layout) -> Self {
        Self {
            root: root.into(),
            layout,
        }
    }
}

impl SecretProvider for DirectoryProvider {
    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<SecretString, SecretReadError>> {
        Box::pin(async move {
            let (root, layout, name) = (Arc::clone(&self.root), self.layout, key.to_owned());
            let read = tokio::task::spawn_blocking(move || {
                path::read_key(&root, &name, layout).map(SecretString::from)
            })
            .await
            .map_err(|_| SecretReadError::Unavailable("the read was cancelled".to_owned()))?;
            read.map_err(|failure| match failure {
                PathFailure::BadKey | PathFailure::NotFound => SecretReadError::NotFound,
                PathFailure::Escapes => SecretReadError::Unavailable(format!(
                    "{}: a link leaves the directory",
                    self.root.join(key).display()
                )),
                PathFailure::Unavailable(why)
                | PathFailure::Mode(why)
                | PathFailure::Content(why) => SecretReadError::Unavailable(why),
            })
        })
    }
}
