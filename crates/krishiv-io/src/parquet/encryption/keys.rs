// SPDX-License-Identifier: Apache-2.0

//! The data keys of files: made and wrapped for a write, unwrapped for a read,
//! with a cache of the key encryption keys in front of the key service.
//!
//! Does this assume one process? No: a cache only saves calls. Every process
//! asks the service itself, and a file carries all another process needs.

use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures::StreamExt as _;
use futures::future::BoxFuture;
use krishiv_common::Principal;
use krishiv_common::error::ErrorClass;
use krishiv_common::secret::SecretString;
use tokio::time::Instant;
use zeroize::Zeroizing;

use super::cipher;
use super::material::{KeyMaterial, WrappedKek};
use super::service::{KeyRequest, ParquetKeyService, unavailable};
use crate::error::Result;
use crate::io::SecretResolver;

/// Entries of each cache. A full cache drops the expired ones, then all.
const MAX_ENTRIES: usize = 1024;
/// The length of a key encryption key's id, parquet-java's.
const KEK_ID: usize = 16;

/// Requests one file may make to the key service. A footer names the keys, so
/// without a limit a small file could cause any number of requests.
pub(super) const MAX_REQUESTS: usize = 256;
/// Requests of one file that run at the same time.
const MAX_CONCURRENT: usize = 16;

/// A key, shared by the readers that use it and wiped with the last of them.
pub(super) type Key = Arc<Zeroizing<Vec<u8>>>;

/// Who uses the keys, for how long an unwrapped key may be kept.
pub(super) struct Access<'a> {
    pub(super) principal: &'a Principal,
    pub(super) token: Option<SecretString>,
    pub(super) secrets: &'a dyn SecretResolver,
    /// The option `cache.lifetime.seconds`; the server's limit applies too.
    pub(super) lifetime: Duration,
}

impl Access<'_> {
    fn caller(&self) -> Caller {
        Caller {
            principal: self.principal.clone(),
            token: self.token.as_ref().map(SecretString::fingerprint),
        }
    }

    fn request<'a>(&'a self, master_key_id: &'a str) -> KeyRequest<'a> {
        KeyRequest {
            principal: self.principal,
            master_key_id,
            token: self.token.as_ref(),
            secrets: self.secrets,
        }
    }
}

/// Whose cache entry it is: one principal never reads another's.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Caller {
    principal: Principal,
    token: Option<[u8; 16]>,
}

/// A key encryption key of a file. All a file says about the key is part of
/// it, so a crafted file cannot place a key under another file's name.
#[derive(Clone, PartialEq, Eq, Hash)]
struct ReadId {
    caller: Caller,
    master: String,
    id: Vec<u8>,
    wrapped: String,
}

/// The key encryption key new files of one caller and master key share.
#[derive(Clone, PartialEq, Eq, Hash)]
struct WriteId {
    caller: Caller,
    master: String,
    bytes: usize,
}

/// A key of ours and what a file stores about it.
#[derive(Clone)]
struct Kek {
    key: Key,
    wrapped: WrappedKek,
}

/// What a file needs the key service for: a key encryption key (`kek` is its
/// id), or a data key that only the master key wraps. All columns whose data
/// keys share a key encryption key are one question.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Question {
    master: String,
    kek: Option<Vec<u8>>,
    wrapped: String,
}

impl Question {
    fn of(material: &KeyMaterial) -> Self {
        let (kek, wrapped) = match &material.kek {
            Some(kek) => (Some(kek.id.clone()), &kek.wrapped),
            None => (None, &material.wrapped_dek),
        };
        Self {
            master: material.master_key_id.clone(),
            kek,
            wrapped: wrapped.clone(),
        }
    }
}

/// The questions of one file and their answers.
#[derive(Default)]
pub(super) struct Asked(HashMap<Question, Result<Key>>);

impl Asked {
    /// The data key of `material`, whose question was answered.
    fn data_key(&self, material: &KeyMaterial) -> Result<Key> {
        let master = &material.master_key_id;
        let answer = match self.0.get(&Question::of(material)) {
            Some(answer) => answer.clone(),
            None => Err(unavailable(master, "it was not asked for")),
        };
        let key = answer.map_err(|e| {
            let missing = e.error_class() == ErrorClass::KrishivParquetKeyUnavailable;
            if missing && material.other_kms {
                unavailable(
                    master,
                    "the key service did not give it, and the file names a KMS instance or URL that is not this server's",
                )
            } else {
                e
            }
        })?;
        let Some(kek) = &material.kek else {
            return Ok(key);
        };
        let data = STANDARD
            .decode(&material.wrapped_dek)
            .ok()
            .and_then(|sealed| cipher::open(&key, &sealed, &kek.id))
            .ok_or_else(|| {
                unavailable(
                    master,
                    "the file's key encryption key does not open its data key",
                )
            })?;
        checked(master, data)
    }
}

/// A file needs more than [`MAX_REQUESTS`] requests to the key service.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct TooManyRequests;

/// Values with the time they were made at.
struct Cache<K, V>(Mutex<HashMap<K, (Instant, V)>>);

impl<K: Eq + Hash, V: Clone> Cache<K, V> {
    fn new() -> Self {
        Self(Mutex::new(HashMap::new()))
    }

    fn get(&self, key: &K, lifetime: Duration) -> Option<V> {
        let mut entries = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (at, value) = entries.get(key)?;
        if at.elapsed() < lifetime {
            return Some(value.clone());
        }
        // An expired key does not stay in memory until the next `put`.
        entries.remove(key);
        None
    }

    /// Keeps `value`, asked for at `at`. `limit` is the longest any entry lives.
    fn put(&self, key: K, at: Instant, value: V, limit: Duration) {
        let mut entries = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        entries.retain(|_, (at, _)| at.elapsed() < limit);
        if entries.len() >= MAX_ENTRIES {
            entries.clear();
        }
        entries.insert(key, (at, value));
    }
}

/// The keys of Parquet files: a key service and the caches in front of it.
/// One per engine, shared by its queries.
pub struct ParquetKeys {
    service: Arc<dyn ParquetKeyService>,
    max_lifetime: Duration,
    read: Cache<ReadId, Key>,
    write: Cache<WriteId, Kek>,
}

impl std::fmt::Debug for ParquetKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetKeys")
            .field("service", &self.service)
            .field("max_lifetime", &self.max_lifetime)
            .finish_non_exhaustive()
    }
}

impl ParquetKeys {
    /// Keys from `service`. An unwrapped key encryption key is kept for
    /// `max_lifetime` at most, whatever a query's options say. The service is
    /// asked at every use whether the principal may still use it.
    #[must_use]
    pub fn new(service: Arc<dyn ParquetKeyService>, max_lifetime: Duration) -> Self {
        Self {
            service,
            max_lifetime,
            read: Cache::new(),
            write: Cache::new(),
        }
    }

    /// The data keys `materials` hold, in their order. `asked` is what the
    /// same file asked before: no question goes to the service twice.
    ///
    /// Dropping the future stops the requests that are still running.
    ///
    /// # Errors
    /// [`TooManyRequests`], before any request of this call is made.
    pub(super) async fn unwrap_all(
        &self,
        asked: &mut Asked,
        materials: &[KeyMaterial],
        access: &Access<'_>,
    ) -> Result<Vec<Result<Key>>, TooManyRequests> {
        let new: HashSet<Question> = materials
            .iter()
            .map(Question::of)
            .filter(|q| !asked.0.contains_key(q))
            .collect();
        if asked.0.len() + new.len() > MAX_REQUESTS {
            return Err(TooManyRequests);
        }
        let mut requests: Vec<BoxFuture<'_, (Question, Result<Key>)>> = Vec::new();
        for question in new {
            requests.push(Box::pin(async move {
                let answer = self.ask(&question, access).await;
                (question, answer)
            }));
        }
        let answers: Vec<_> = futures::stream::iter(requests)
            .buffer_unordered(MAX_CONCURRENT)
            .collect()
            .await;
        asked.0.extend(answers);
        Ok(materials.iter().map(|m| asked.data_key(m)).collect())
    }

    /// Exactly one request to the service: it unwraps the key, or allows the
    /// use of the one we still hold.
    async fn ask(&self, question: &Question, access: &Access<'_>) -> Result<Key> {
        let Question {
            master,
            kek,
            wrapped,
        } = question;
        let request = access.request(master);
        let Some(kek) = kek else {
            return checked(master, self.service.unwrap_key(request, wrapped).await?);
        };
        let id = ReadId {
            caller: access.caller(),
            master: master.clone(),
            id: kek.clone(),
            wrapped: wrapped.clone(),
        };
        if let Some(key) = self.read.get(&id, self.lifetime(access)) {
            self.service.authorize(request).await?;
            return Ok(key);
        }
        let at = Instant::now();
        let key = checked(master, self.service.unwrap_key(request, wrapped).await?)?;
        self.read.put(id, at, Arc::clone(&key), self.max_lifetime);
        Ok(key)
    }

    /// A new data key of `bytes` bytes and its material. With `kek_bytes` it is
    /// wrapped twice: by a key encryption key, and that one by the service.
    pub(super) async fn create(
        &self,
        master: &str,
        bytes: usize,
        kek_bytes: Option<usize>,
        access: &Access<'_>,
    ) -> Result<(Key, KeyMaterial)> {
        let refuse = |reason| unavailable(master, reason);
        let data = cipher::random(bytes).map_err(refuse)?;
        let (wrapped_dek, kek) = if let Some(bytes) = kek_bytes {
            let kek = self.kek(master, bytes, access).await?;
            let sealed = cipher::seal(&kek.key, &data, &kek.wrapped.id).map_err(refuse)?;
            (STANDARD.encode(sealed), Some(kek.wrapped))
        } else {
            let wrapped = self.service.wrap_key(access.request(master), &data).await?;
            (wrapped, None)
        };
        let material = KeyMaterial {
            master_key_id: master.to_owned(),
            wrapped_dek,
            kek,
            other_kms: false,
        };
        Ok((Arc::new(data), material))
    }

    /// The key encryption key for new files.
    async fn kek(&self, master: &str, bytes: usize, access: &Access<'_>) -> Result<Kek> {
        let id = WriteId {
            caller: access.caller(),
            master: master.to_owned(),
            bytes,
        };
        if let Some(kek) = self.write.get(&id, self.lifetime(access)) {
            self.service.authorize(access.request(master)).await?;
            return Ok(kek);
        }
        let refuse = |reason| unavailable(master, reason);
        let at = Instant::now();
        let key = cipher::random(bytes).map_err(refuse)?;
        let name = cipher::random(KEK_ID).map_err(refuse)?.to_vec();
        let wrapped = self.service.wrap_key(access.request(master), &key).await?;
        let kek = Kek {
            key: Arc::new(key),
            wrapped: WrappedKek { id: name, wrapped },
        };
        self.write.put(id, at, kek.clone(), self.max_lifetime);
        Ok(kek)
    }

    fn lifetime(&self, access: &Access<'_>) -> Duration {
        access.lifetime.min(self.max_lifetime)
    }
}

fn checked(master: &str, key: Zeroizing<Vec<u8>>) -> Result<Key> {
    if cipher::is_key_length(key.len()) {
        Ok(Arc::new(key))
    } else {
        Err(unavailable(master, "it unwraps to a key of a wrong length"))
    }
}
