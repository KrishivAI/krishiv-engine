// SPDX-License-Identifier: Apache-2.0
//! Reads of a declared Iceberg REST table with `storage = vended` (design P3-T067 §4.1, §4.3, §4.4).
//!
//! - **Answers.** The vended part of a `loadTable` answer (its `storage-credentials`, the credential keys of its
//!   `config`, the table location, when it was fetched) is kept in [`VendedCache`] per cache identity and table: the
//!   caller's and its token's claims on a `delegated` catalog, the catalog's otherwise ([`cache_identity`]), never shared
//!   across them. The cache is one per process, bounded by `krishiv.catalog.vended.maxEntries` (least recently used out
//!   first); an entry is dropped at its answer's expiry (the earliest credential expiry, else fetched plus `krishiv.catalog.vendedDefaultTtl`),
//!   on `REFRESH TABLE`, when its catalog is dropped, or on eviction. Not when the last session of its identity
//!   ends: the expiry bounds it (design §4.3 as amended in unit 3).
//! - **Table token.** A `token` in the `loadTable` answer's `config` is kept with the answer and sent as the bearer
//!   of that table's `loadCredentials` and reload only (the declared catalog host; a 401 or 419 falls back to the caller's
//!   token), never to the token endpoint or to storage (§4.1).
//! - **Refresh.** [`VendedSource`] is the `CredentialSource` of one scope of one query: the cached credential of the
//!   longest prefix covering the scope (after a refresh that narrowed the prefix below the scope's root, the one
//!   credential of the prefixes inside it; storage decides each file, the read's confinement is unchanged) while it
//!   is valid for longer than the refresh skew, else a new answer from
//!   `loadCredentials` with the same caller, or a reload of the table when the catalog does not advertise the endpoint
//!   or answers it 404. A second fetch while the cache still holds the answer this source last served means the
//!   store refused that credential (`CredentialCache::invalidate`), so it fetches a new answer instead of serving it
//!   again (§4.3, the forced refresh after a 403).
//!   Refresh endpoints a catalog sends are never followed (they are not even kept).
//! - **Writes.** [`VendedOp::ReadWrite`] asks for a write credential before the first file is opened, whatever the
//!   `loadTable` answer vended (a Krishiv catalog vends a read one there), and every refresh asks for one again, so a
//!   rewrite longer than a credential's life goes on. A catalog without `loadCredentials` answers with the table
//!   reloaded: its credentials are what the caller's grants give. A write never uses a read's answer.
//! - **Scopes.** One store scope per vended prefix: a full URL or bucket prefix is its own scope; a bare scheme prefix
//!   becomes the buckets of the table's location and metadata location in that family; with no `storage-credentials`,
//!   the table location. [`VendedPaths`] refuses any location outside those scopes
//!   (`KRISHIV_CATALOG_LOCATION_REFUSED`, before any request), so no file of the table is read with the server's own
//!   or ambient credentials. A vended prefix opens nothing to path reads: only this table's scans use these stores.
//! - **Store options.** A location opens with the options the catalog names for it, of the keys `allowConfigKeys` lists
//!   (`store_options.rs`); an option of the read itself wins.
//! - **Block-cache scope (§4.4).** `Principal` of the length-prefixed (catalog, principal id, tenant) on a `delegated`
//!   catalog, of the catalog alone otherwise; `delegated_by` is left out.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::secret::SecretString;
use krishiv_exec::files::{LocatedPath, PathLocator};
use krishiv_session::auth::CredentialKind;
use krishiv_session::catalog_registry::{CatalogCaller, IdentityKey, ScanInputs};
use krishiv_store::{
    CacheScope, CredentialScope, CredentialSource, ObjectScheme, ParsedUrl, ScopedCredential,
    effective_skew, parse_object_url,
};

use super::store_options::S3_ENDPOINT_KEY;
use crate::iceberg_rest::types::StorageCredential;
use crate::iceberg_rest::vended::{
    VendedPrefix, answer_expires_at, covering, credential, keep_credentials, narrowed, table_token,
};
use crate::iceberg_rest::{LoadedTable, RestCaller, RestClient};
use crate::location::{LocationRule, refused};

use super::store_options::StoreOptions;

/// What a vended credential is asked for: part of the cache key, so an answer for a read never serves a write (design
/// 0.4-unity §4.2). An Iceberg REST catalog is asked for [`VendedOp::ReadWrite`] by `loadCredentials` with
/// `X-Krishiv-Access: write`; its `loadTable` answer is a read's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum VendedOp {
    /// Scans.
    Read,
    /// Writes: an Iceberg procedure's reads, files and deletes; Unity's `READ_WRITE` (UC-6 and UC-7).
    ReadWrite,
}

/// A vended-answer cache key: the catalog instance (two runtimes declaring a catalog of one name against different
/// servers never share an answer), the cache identity, the namespace, the table as asked and the operation.
pub(crate) type Key = (u64, CacheIdentity, Vec<String>, String, VendedOp);

/// The vended part of one catalog answer (module docs). Holds secrets: its `Debug` shows none.
pub(crate) struct VendedAnswer {
    credentials: Vec<StorageCredential>,
    config: BTreeMap<String, SecretString>,
    location: String,
    fetched: SystemTime,
    /// When the answer was received, in the order of the process (a counter, never the wall clock): which of two
    /// answers is newer, whatever the clock did between them. `fetched` stays the base of the default expiry.
    received: u64,
    /// The table's own bearer token from the `loadTable` answer (§4.1), when the catalog sent one.
    table_token: Option<SecretString>,
    /// [`VendedCache::drops`] read before the `loadTable` request this answer came from: the answer is offered
    /// when a read opens the table, which may be after a `REFRESH TABLE`, and is then kept nowhere
    /// ([`VendedCache::put_if_newer`]). 0 for a refresh's answer, which [`VendedCache::publish`] checks instead.
    drops: u64,
    /// The host of the S3-compatible storage the credentials are for, when the catalog names one that is not AWS
    /// (`s3.endpoint`, or Unity Catalog 0.8.0's location settings); empty when it cannot be read. Never used as an
    /// endpoint: without one in the server's settings the access is refused ([`VendedTable::check_endpoint`]).
    store_endpoint: Option<String>,
}

impl std::fmt::Debug for VendedAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VendedAnswer")
            .field("credentials", &self.credentials.len())
            .finish_non_exhaustive()
    }
}

impl VendedAnswer {
    /// The vended part of a `loadTable` answer requested after `drops` `REFRESH TABLE` drops
    /// ([`VendedCache::drops`] read before the request), received at `fetched` ([`VendedClock::now`]).
    pub(crate) fn of_table(t: &LoadedTable, drops: u64, fetched: SystemTime) -> Self {
        let mut answer = Self::at(
            t.storage_credentials.clone(),
            t.config.clone(),
            t.location.clone(),
            fetched,
        );
        answer.table_token = table_token(&t.config);
        answer.drops = drops;
        answer
    }

    /// An answer fetched now by the system clock (tests that build answers by hand).
    #[cfg(test)]
    pub(crate) fn new(
        credentials: Vec<StorageCredential>,
        config: BTreeMap<String, SecretString>,
        location: String,
    ) -> Self {
        Self::at(credentials, config, location, SystemTime::now())
    }

    /// An answer received at `fetched`.
    pub(crate) fn at(
        credentials: Vec<StorageCredential>,
        config: BTreeMap<String, SecretString>,
        location: String,
        fetched: SystemTime,
    ) -> Self {
        let store_endpoint = credentials
            .iter()
            .map(|c| &c.config)
            .chain(std::iter::once(&config))
            .filter_map(|c| c.get(S3_ENDPOINT_KEY))
            .map(|v| v.expose_secret().trim())
            .filter(|v| !v.is_empty())
            .find_map(other_store);
        Self {
            table_token: None,
            drops: 0,
            store_endpoint,
            credentials: credentials
                .into_iter()
                .map(|c| StorageCredential {
                    prefix: c.prefix,
                    config: keep_credentials(c.config),
                })
                .collect(),
            config: keep_credentials(config),
            location,
            fetched,
            received: {
                static NEXT: AtomicU64 = AtomicU64::new(0);
                NEXT.fetch_add(1, Ordering::Relaxed)
            },
        }
    }

    /// This answer, for storage at `endpoint` when the catalog names one. Storage Unity Catalog calls S3-compatible is
    /// a store of its own whatever its host; a plain endpoint may be AWS's.
    #[cfg(feature = "unity-session")]
    pub(crate) fn on_store_endpoint(
        mut self,
        endpoint: Option<&crate::unity::UcStoreEndpoint>,
    ) -> Self {
        use crate::unity::UcStoreEndpoint::{Compatible, Named};
        self.store_endpoint = endpoint.and_then(|e| match e {
            Compatible(e) => Some(host_or_empty(e)),
            Named(e) => other_store(e),
        });
        self
    }

    /// This answer as received after every other one (tests of a held answer that won a race).
    #[cfg(all(test, feature = "unity-session"))]
    pub(crate) fn received_last(mut self) -> Self {
        self.received = u64::MAX;
        self
    }

    /// The storage credentials it holds (tests of the catalogs that build answers).
    #[cfg(all(test, feature = "unity-session"))]
    pub(crate) fn credentials(&self) -> &[StorageCredential] {
        &self.credentials
    }

    #[cfg(feature = "session")]
    /// The table's own token, for its signing requests.
    pub(crate) fn table_token(&self) -> Option<&SecretString> {
        self.table_token.as_ref()
    }

    /// The table location the answer was given for.
    pub(crate) fn location(&self) -> &str {
        &self.location
    }

    /// When the answer stops being good: its cache entry is dropped then (module docs).
    fn expires_at(&self, default_ttl: Duration) -> SystemTime {
        answer_expires_at(
            self.credentials
                .iter()
                .map(|c| &c.config)
                .chain(std::iter::once(&self.config)),
            self.fetched,
            default_ttl,
        )
    }

    /// Whether the answer vends anything at all.
    pub(crate) fn is_empty(&self) -> bool {
        self.credentials.is_empty() && self.config.is_empty()
    }
}

/// The host of `endpoint` when it is not S3 of AWS, where a key goes with no endpoint set; empty when `endpoint` has
/// no host, so that a store a catalog names badly still counts as named.
fn other_store(endpoint: &str) -> Option<String> {
    let host = host_or_empty(endpoint);
    let aws = ["amazonaws.com", "amazonaws.com.cn", "api.aws"]
        .iter()
        .filter_map(|domain| {
            host.trim_end_matches('.')
                .strip_suffix(domain)?
                .strip_suffix('.')
        })
        .any(is_s3_service);
    (!aws).then_some(host)
}

/// The host of `endpoint`, empty when it has none.
fn host_or_empty(endpoint: &str) -> String {
    krishiv_store::egress::host_of(endpoint.trim()).unwrap_or_default()
}

/// Whether `labels`, a host without its AWS domain, is an S3 endpoint AWS lists
/// (<https://docs.aws.amazon.com/general/latest/gr/s3.html> and the S3 endpoint rules of AWS's SDKs, which add S3
/// Express zones, access points, Object Lambda and Outposts): a name of its own, then an optional `dualstack`, region
/// and `vpce`, with anything in front of it (a bucket, a VPC endpoint). Anyone can run a store behind another name of
/// AWS's domain (a load balancer, `s3-1.us-east-1.elb`, or an instance, `ec2-1-2-3-4.compute-1`), so the name is
/// taken by its place, never looked for in the host.
fn is_s3_service(labels: &str) -> bool {
    let region = |l: &str| l.matches('-').count() > 1 && l.ends_with(|c: char| c.is_ascii_digit());
    let mut labels = labels.rsplit('.').peekable();
    let _ = labels.next_if_eq(&"vpce");
    let _ = labels.next_if(|l| !l.starts_with("s3") && region(l));
    let _ = labels.next_if_eq(&"dualstack");
    labels.next().is_some_and(|name| {
        matches!(
            name,
            "s3" | "s3-fips"
                | "s3-accelerate"
                | "s3-external-1"
                | "s3-global"
                | "s3-accesspoint"
                | "s3-accesspoint-fips"
                | "s3-object-lambda"
                | "s3-object-lambda-fips"
                | "s3-outposts"
                | "s3tables"
                | "s3tables-fips"
        ) || name.starts_with("s3express-")
            || name.strip_prefix("s3-").is_some_and(region)
    })
}

/// One cached answer: the answer, the tick it was last used at, when it expires.
type Entry = (Arc<VendedAnswer>, u64, SystemTime);

#[derive(Debug, Default)]
struct State {
    entries: HashMap<Key, Entry>,
    tick: u64,
    /// The catalog instances alive ([`VendedCache::register_instance`] until [`VendedCache::drop_instance`]): an
    /// answer for any other (one fetched by a query still running when its catalog was dropped) is never kept. It
    /// holds only live catalogs, so recreating runtimes does not grow it.
    live: HashSet<u64>,
    /// Moved by every `REFRESH TABLE` ([`VendedCache::drop_table`]): a refresh fetched across one is not kept.
    drops: u64,
}

impl State {
    fn drop_expired(&mut self, now: SystemTime) {
        self.entries.retain(|_, (_, _, expires)| *expires > now);
    }

    fn put(
        &mut self,
        key: Key,
        answer: Arc<VendedAnswer>,
        expires: SystemTime,
        max: usize,
        now: SystemTime,
    ) {
        if !self.live.contains(&key.0) {
            return;
        }
        self.drop_expired(now);
        if expires <= now {
            // Already expired: the next `get` would drop it, so it must not evict a live entry when full. It still
            // supersedes what the key held.
            self.entries.remove(&key);
            return;
        }
        self.tick += 1;
        // The least-recently-used scan is O(entries) under the lock once full; fine at the default 10,000 (it runs
        // once per query-table open that missed), revisit if `maxEntries` grows by orders of magnitude.
        while self.entries.len() >= max.max(1) && !self.entries.contains_key(&key) {
            let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, (_, used, _))| *used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.entries.insert(key, (answer, self.tick, expires));
    }
}

/// The wall clock of vended answers (fetch time, cache expiry, the refresh skew): the system clock. In tests it is
/// frozen at its creation and moves only when the test moves it ([`Self::advance`]), so a slow runner never expires
/// an answer early. The store's own credential cache keeps the system clock; it is built per query, so its first
/// credential of a scope always comes from [`VendedSource`].
#[derive(Debug)]
#[cfg_attr(not(test), derive(Default))]
pub(crate) struct VendedClock {
    /// The time the test clock was created.
    #[cfg(test)]
    start: SystemTime,
    /// How far a test moved the clock ahead, in milliseconds.
    #[cfg(test)]
    ahead_ms: AtomicU64,
}

#[cfg(test)]
impl Default for VendedClock {
    fn default() -> Self {
        Self {
            start: SystemTime::now(),
            ahead_ms: AtomicU64::new(0),
        }
    }
}

impl VendedClock {
    /// Now.
    pub(crate) fn now(&self) -> SystemTime {
        #[cfg(test)]
        let now = self.start + Duration::from_millis(self.ahead_ms.load(Ordering::Relaxed));
        #[cfg(not(test))]
        let now = SystemTime::now();
        now
    }

    /// Moves the clock `by` ahead.
    #[cfg(test)]
    pub(crate) fn advance(&self, by: Duration) {
        let ms = u64::try_from(by.as_millis()).unwrap_or(u64::MAX);
        self.ahead_ms.fetch_add(ms, Ordering::Relaxed);
    }
}

/// The vended answers of every declared catalog of the process (module docs).
#[derive(Debug, Default)]
pub(crate) struct VendedCache {
    inner: Mutex<State>,
    clock: Arc<VendedClock>,
}

impl VendedCache {
    /// The process's cache.
    pub(crate) fn global() -> Arc<Self> {
        static GLOBAL: OnceLock<Arc<VendedCache>> = OnceLock::new();
        Arc::clone(GLOBAL.get_or_init(|| Arc::new(Self::default())))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// An empty cache on `clock`: a scan planned by its catalog keeps its credentials in one of its own, on the
    /// table's clock.
    pub(crate) fn with_clock(clock: Arc<VendedClock>) -> Self {
        Self {
            inner: Mutex::default(),
            clock,
        }
    }

    /// The cache's clock.
    pub(crate) fn clock(&self) -> &Arc<VendedClock> {
        &self.clock
    }

    /// Now by the cache's clock.
    pub(crate) fn now(&self) -> SystemTime {
        self.clock.now()
    }

    /// The answer held for `key` unless it expired (an expired one is dropped).
    pub(crate) fn get(&self, key: &Key) -> Option<Arc<VendedAnswer>> {
        let mut state = self.lock();
        state.tick += 1;
        let now = state.tick;
        match state.entries.get_mut(key) {
            Some((_, _, expires)) if *expires <= self.clock.now() => {
                state.entries.remove(key);
                None
            }
            Some((a, used, _)) => {
                *used = now;
                Some(Arc::clone(a))
            }
            None => None,
        }
    }

    /// Keeps `answer` for `key` until its expiry (`default_ttl` for a credential without one), the least recently
    /// used entry out first past `max` entries; expired entries are dropped first. Tests only: a refresh goes
    /// through [`Self::publish`], a `loadTable` answer through [`Self::put_if_newer`].
    #[cfg(test)]
    pub(crate) fn put(
        &self,
        key: Key,
        answer: Arc<VendedAnswer>,
        default_ttl: Duration,
        max: usize,
    ) {
        let expires = answer.expires_at(default_ttl);
        let now = self.now();
        self.lock().put(key, answer, expires, max, now);
    }

    /// Keeps the `loadTable` answer `answer` for `key` unless the entry held was fetched later (an answer that raced
    /// a refresh) or a `REFRESH TABLE` dropped answers since its request (`answer.drops`: a query analyzed before
    /// the refresh and run after it must not put back what the refresh discarded), under one lock. Any
    /// `REFRESH TABLE` counts, as for [`Self::publish`]. Takes only `loadTable` answers
    /// ([`VendedAnswer::of_table`] with the count read before their request): a refresh's answer carries 0 and goes
    /// through [`Self::publish`], which would refuse it here after the first `REFRESH TABLE`.
    pub(crate) fn put_if_newer(
        &self,
        key: Key,
        answer: Arc<VendedAnswer>,
        default_ttl: Duration,
        max: usize,
    ) {
        let expires = answer.expires_at(default_ttl);
        let mut state = self.lock();
        if state.drops != answer.drops {
            return;
        }
        let newer = state
            .entries
            .get(&key)
            .is_none_or(|(held, _, _)| held.received < answer.received);
        if newer {
            state.put(key, answer, expires, max, self.clock.now());
        }
    }

    /// Drops every identity's answer for `namespace.name` of the catalog `instance` (`REFRESH TABLE`), and moves
    /// [`Self::drops`], so a refresh that started before it keeps nothing.
    pub(crate) fn drop_table(&self, instance: u64, namespace: &[String], name: &str) {
        let mut state = self.lock();
        state.drops += 1;
        state
            .entries
            .retain(|(i, _, ns, n, _), _| !(*i == instance && ns == namespace && n == name));
    }

    /// The count of `REFRESH TABLE` drops so far: read before a refresh fetches, given to [`Self::publish`].
    pub(crate) fn drops(&self) -> u64 {
        self.lock().drops
    }

    /// Keeps the refreshed `answer` for `key` and returns it, under one lock, unless a live entry fetched later that
    /// `serves` accepts is held (another query's newer answer for this table: that one is returned and kept) or a
    /// `REFRESH TABLE` dropped answers since `drops` was read (the answer is returned for this use only, so no later
    /// query reads credentials the refresh discarded). A newer entry `serves` rejects (an answer for an earlier table
    /// of this name) is replaced, so later opens do not refetch until it expires (review 32eba71b4 nit). Any
    /// `REFRESH TABLE` counts, not only this table's: a refresh across one is merely not cached. A query still
    /// running on the earlier table of this name can likewise replace the newer table's answer here; that costs the
    /// newer table's next open one refetch (`serves` refuses the answer it finds), and no read is given a wrong one.
    pub(crate) fn publish(
        &self,
        key: Key,
        answer: Arc<VendedAnswer>,
        default_ttl: Duration,
        max: usize,
        drops: u64,
        serves: impl Fn(&VendedAnswer) -> bool,
    ) -> Arc<VendedAnswer> {
        let expires = answer.expires_at(default_ttl);
        let mut state = self.lock();
        if state.drops != drops {
            return answer;
        }
        let now = self.clock.now();
        if let Some((held, _, held_expires)) = state.entries.get(&key)
            && *held_expires > now
            && held.received > answer.received
            && serves(held)
        {
            return Arc::clone(held);
        }
        state.put(key, Arc::clone(&answer), expires, max, now);
        answer
    }

    /// Makes the catalog `instance` alive: its answers may be kept until [`Self::drop_instance`].
    pub(crate) fn register_instance(&self, instance: u64) {
        self.lock().live.insert(instance);
    }

    /// Drops every answer of the catalog `instance` (the catalog was dropped); none is kept for it later.
    pub(crate) fn drop_instance(&self, instance: u64) {
        let mut state = self.lock();
        state.live.remove(&instance);
        state.entries.retain(|(i, _, _, _, _), _| *i != instance);
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lock().entries.len()
    }
}

/// How one table's credentials are asked for again, and how its faults are named: the catalog's own call behind
/// one seam, so the cache, scopes, paths and refresh above it serve every catalog kind (design 0.4-unity §4.2).
pub(crate) trait VendedFetch: Send + Sync + std::fmt::Debug {
    /// The declared catalog's name, for errors and logs.
    fn catalog(&self) -> &str;
    /// The table as the query named it, for errors and logs.
    fn relation(&self) -> &str;
    /// A new answer for this table and caller, stamped with `clock`; `token` is the table token the last answer
    /// carried (catalogs without table tokens ignore it).
    fn fetch_blocking(
        &self,
        token: Option<&SecretString>,
        clock: &VendedClock,
    ) -> Result<VendedAnswer, KrishivError>;

    /// Whether a held `answer` was fetched for this table, so it may serve this read. The key names the table by its
    /// name only; a catalog whose answers are not replaced at each load (Unity's) checks that the name still names
    /// the same table (review f0a0a3e2c F1). The default serves every held answer.
    fn serves(&self, _answer: &VendedAnswer) -> bool {
        true
    }
}

/// The location refusal `rule` for `fetch`'s table.
pub(crate) fn refused_for(fetch: &dyn VendedFetch, rule: LocationRule) -> KrishivError {
    refused(fetch.catalog(), fetch.relation(), rule)
}

/// [`VendedFetch::fetch_blocking`] off the compute workers.
async fn fetch_off_workers(
    fetch: Arc<dyn VendedFetch>,
    token: Option<SecretString>,
    clock: Arc<VendedClock>,
) -> Result<VendedAnswer, KrishivError> {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => {
            let this = Arc::clone(&fetch);
            handle
                .spawn_blocking(move || this.fetch_blocking(token.as_ref(), &clock))
                .await
                .map_err(|e| {
                    // A panic or cancellation of the blocking fetch: a Krishiv fault, logged as one (no secrets).
                    tracing::warn!(target: "krishiv::catalog", catalog = fetch.catalog(), table = fetch.relation(), panicked = e.is_panic(), "the vended credential fetch did not finish");
                    refused_for(&*fetch, LocationRule::NoVendedCredential)
                })?
        }
        Err(_) => fetch.fetch_blocking(token.as_ref(), &clock),
    }
}

/// [`VendedFetch`] of an Iceberg REST table: `loadCredentials`, else the table reloaded.
#[derive(Clone)]
pub(crate) struct Refetch {
    pub(crate) client: Arc<RestClient>,
    pub(crate) caller: RestCaller,
    pub(crate) namespace: Vec<String>,
    pub(crate) table: String,
    pub(crate) catalog: String,
    pub(crate) relation: String,
    pub(crate) location: String,
    /// What the credentials are for; the same operation as the cache key's.
    pub(crate) op: VendedOp,
}

impl std::fmt::Debug for Refetch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Refetch")
            .field("relation", &self.relation)
            .finish_non_exhaustive()
    }
}

impl VendedFetch for Refetch {
    fn catalog(&self) -> &str {
        &self.catalog
    }

    fn relation(&self) -> &str {
        &self.relation
    }

    /// A new answer: `loadCredentials`, or the table reloaded when the catalog does not advertise it or answers it
    /// 404 (the reload tells whether the table is really gone). Both are sent with the table's own `token` when the
    /// last answer carried one; a `loadCredentials` answer keeps that token unless the catalog refused it (401 or 419), in
    /// which case neither the reload nor the new answer carries it.
    /// `clock` stamps the new answer's fetch time.
    fn fetch_blocking(
        &self,
        token: Option<&SecretString>,
        clock: &VendedClock,
    ) -> Result<VendedAnswer, KrishivError> {
        let (ns, t) = (&self.namespace, self.table.as_str());
        let mut token = token;
        let reload = |mut token: Option<&SecretString>| match self.client.load_table_for(
            &self.caller,
            &mut token,
            ns,
            t,
        )? {
            // A table that asks for signing now is refused, as at its first load (§4.5).
            Some(table) if super::table::asks_for_signing(&table) => {
                Err(super::unsupported(format!(
                    "Iceberg REST remote signing for the table {}",
                    self.relation
                )))
            }
            // A refresh's answer: `publish` checks the drops it read.
            Some(table) => Ok(VendedAnswer::of_table(&table, 0, clock.now())),
            None => Err(refused_for(self, LocationRule::NoVendedCredential)),
        };
        match self.client.load_credentials_for(
            &self.caller,
            &mut token,
            ns,
            t,
            self.op == VendedOp::ReadWrite,
        ) {
            Ok(Some(credentials)) => {
                let mut answer = VendedAnswer::at(
                    credentials,
                    BTreeMap::new(),
                    self.location.clone(),
                    clock.now(),
                );
                answer.table_token = token.cloned();
                Ok(answer)
            }
            Ok(None) => reload(token),
            Err(e) if e.error_class() == ErrorClass::KrishivUnsupportedFeature => reload(token),
            Err(e) => Err(e),
        }
    }

    /// A read's held answer is replaced by each `loadTable` answer; a write's is not, so one fetched for an earlier
    /// table of this name, elsewhere, is fetched again instead of refusing this table's files until it expires.
    fn serves(&self, answer: &VendedAnswer) -> bool {
        self.op == VendedOp::Read || answer.location() == self.location
    }
}

/// What one table's vended reads share: the cache, its key and bound, the default TTL and the refresh skew.
#[derive(Debug, Clone)]
pub(crate) struct VendedTable {
    pub(crate) cache: Arc<VendedCache>,
    pub(crate) key: Key,
    pub(crate) max_entries: usize,
    pub(crate) default_ttl: Duration,
    pub(crate) skew: Duration,
    pub(crate) refetch: Arc<dyn VendedFetch>,
    /// [`VendedRead::staged`]: the create's own answer serves the whole statement, the cache is neither read nor
    /// filled (another table of that name may use it) and the catalog is never asked.
    pub(crate) staged: bool,
    /// The query's configuration: whether it sets an S3 endpoint.
    pub(crate) config: Arc<Config>,
    /// The catalog's store options: whether `allowConfigKeys` lets it give one.
    pub(crate) options: StoreOptions,
}

impl VendedTable {
    /// Refuses `answer` for the files of `url` when its S3 keys are for a store of its own and the server has no S3
    /// endpoint set, and `allowConfigKeys` lets the catalog give none: they would go to AWS. Every answer is checked before a key of it is used, a refreshed one as the
    /// first. A file in Google or Azure storage uses no S3 key, whatever S3 endpoint the catalog names beside it.
    fn check_endpoint(&self, answer: &VendedAnswer, url: &ParsedUrl) -> Result<(), KrishivError> {
        let Some(host) = &answer.store_endpoint else {
            return Ok(());
        };
        if url.scheme != ObjectScheme::S3 {
            return Ok(());
        }
        if self.options.names_endpoint(url) || krishiv_store::s3_endpoint_is_set(&*self.config)? {
            return Ok(());
        }
        tracing::warn!(
            target: "krishiv::catalog",
            catalog = self.refetch.catalog(),
            table = self.refetch.relation(),
            catalog_endpoint_host = host.as_str(),
            "the catalog vends keys for S3-compatible storage; set its endpoint in fs.s3a.endpoint, Krishiv takes \
             none from a catalog"
        );
        Err(refused_for(
            &*self.refetch,
            LocationRule::StoreEndpointNotSet,
        ))
    }

    /// The cached answer, else `own` (the `loadTable` answer of this query, used for it alone when the cache did
    /// not keep it: a `REFRESH TABLE` since its request, review 2ed68fa67 F1), else a new one (kept).
    pub(crate) async fn answer(
        &self,
        own: Option<&Arc<VendedAnswer>>,
    ) -> Result<Arc<VendedAnswer>, KrishivError> {
        if let Some(a) = self.held().or_else(|| own.cloned()) {
            return Ok(a);
        }
        self.refreshed(None).await
    }

    /// The cached answer, when it was fetched for this table ([`VendedFetch::serves`]); one that was not is
    /// replaced by the next refresh, which publishes under the same key.
    fn held(&self) -> Option<Arc<VendedAnswer>> {
        if self.staged {
            return None;
        }
        self.cache.get(&self.key).filter(|a| self.refetch.serves(a))
    }

    /// A new answer, kept; `previous` is the answer it replaces (its table token is sent with the refresh).
    async fn refreshed(
        &self,
        previous: Option<&VendedAnswer>,
    ) -> Result<Arc<VendedAnswer>, KrishivError> {
        if self.staged {
            return Err(self.staged_expired());
        }
        let token = previous.and_then(|p| p.table_token.clone());
        let drops = self.cache.drops();
        let fresh = Arc::new(
            fetch_off_workers(
                Arc::clone(&self.refetch),
                token,
                Arc::clone(self.cache.clock()),
            )
            .await?,
        );
        let kept = self.cache.publish(
            self.key.clone(),
            fresh,
            self.default_ttl,
            self.max_entries,
            drops,
            // A held answer for an earlier table of this name never serves this one (review 7ab36697b F1).
            |held| self.refetch.serves(held),
        );
        Ok(kept)
    }

    /// "No vended credential" for this table.
    pub(crate) fn refused(&self) -> KrishivError {
        refused_for(&*self.refetch, LocationRule::NoVendedCredential)
    }

    fn staged_expired(&self) -> KrishivError {
        refused_for(&*self.refetch, LocationRule::StagedCredentialExpired)
    }

    /// Keeps the `loadTable` answer `answer` unless the cache holds a newer one.
    pub(crate) fn offer(&self, answer: Arc<VendedAnswer>) {
        if self.staged {
            return;
        }
        self.cache
            .put_if_newer(self.key.clone(), answer, self.default_ttl, self.max_entries);
    }

    /// The credential `answer` gives `url`: the longest prefix covering it, else the one credential of the prefixes
    /// inside it (a refresh that narrowed the prefix); `None` when it gives none.
    fn pick(
        &self,
        answer: &VendedAnswer,
        url: &ParsedUrl,
    ) -> Result<Option<ScopedCredential>, KrishivError> {
        let fault = |detail: String| {
            tracing::warn!(target: "krishiv::catalog", catalog = self.refetch.catalog(), table = self.refetch.relation(), detail, "a catalog vended a credential Krishiv cannot use");
            self.refused()
        };
        let covered = covering(&answer.credentials, &answer.config, &answer.location, url)
            .map_err(|f| fault(f.0))?
            .map(|(_, config)| config);
        // A refresh may narrow the prefix below the scope's root: its credential still serves the scope.
        let config = match covered {
            Some(c) => Some(c),
            None => narrowed(&answer.credentials, &answer.config, &answer.location, url)
                .map_err(|f| fault(f.0))?,
        };
        let Some(config) = config else {
            return Ok(None);
        };
        credential(config, url, answer.fetched, self.default_ttl).map_err(|f| fault(f.0))
    }

    /// The store scopes of `answer` (module docs): each as a location text, deduplicated, in a stable order.
    pub(crate) fn scopes(
        &self,
        answer: &VendedAnswer,
        metadata_location: &str,
    ) -> Result<Vec<String>, KrishivError> {
        let fault = || self.refused();
        let mut out = Vec::new();
        let mut add = |s: String| {
            if !out.contains(&s) {
                out.push(s);
            }
        };
        if answer.credentials.is_empty() {
            add(answer.location.clone());
            return Ok(out);
        }
        for c in &answer.credentials {
            match VendedPrefix::parse(&c.prefix).map_err(|_| fault())? {
                VendedPrefix::Scheme(family) => {
                    for own in [answer.location.as_str(), metadata_location] {
                        if let Ok(url) = parse_object_url(own)
                            && url.scheme == family
                        {
                            add(scheme_scope(&url));
                        }
                    }
                }
                VendedPrefix::Bucket { .. } | VendedPrefix::Path { .. } => add(c.prefix.clone()),
            }
        }
        Ok(out)
    }

    /// The source of the scope at `location`; `own` is the query's `loadTable` answer ([`Self::answer`]).
    pub(crate) fn source(
        &self,
        location: &str,
        own: Option<Arc<VendedAnswer>>,
    ) -> Result<VendedSource, KrishivError> {
        let url = parse_object_url(location).map_err(|_| self.refused())?;
        Ok(VendedSource {
            table: self.clone(),
            url,
            own,
            served: Mutex::new(None),
        })
    }
}

/// The scope a bare-scheme prefix gives the table location `url`: its store, except that an Azure location keeps its
/// own host (`blob` or `dfs`), since the store id names the `dfs` alias and the SAS key is looked up by the host the
/// catalog wrote (`adls.sas-token.<host>`).
fn scheme_scope(url: &ParsedUrl) -> String {
    match (&url.scheme, &url.host) {
        (ObjectScheme::Azure, Some(host)) => format!("{}://{}@{host}", url.scheme_text, url.bucket),
        _ => url.store_id.key().to_owned(),
    }
}

/// The `CredentialSource` of one vended scope of one query (module docs).
#[derive(Debug)]
pub(crate) struct VendedSource {
    table: VendedTable,
    url: ParsedUrl,
    /// The query's own `loadTable` answer: used when the cache holds none and nothing was served yet, so its table
    /// token is the bearer of the first refresh (review 2ed68fa67 F1).
    own: Option<Arc<VendedAnswer>>,
    /// The answer this source last served a credential from.
    served: Mutex<Option<Arc<VendedAnswer>>>,
}

impl VendedSource {
    /// The credential now, fetching a new answer when the cached one gives none, one about to expire (within the
    /// refresh skew, at most half its lifetime: the store's [`effective_skew`], so the two agree), or is the one this source served before (the
    /// store asks again only when it refused it or it is about to expire, by the same rule).
    pub(crate) async fn current(&self) -> Result<ScopedCredential, KrishivError> {
        let t = &self.table;
        if t.staged {
            return self.staged();
        }
        // The held answer, else (it expired, was evicted or never kept) the one this source served, whose token may
        // still be good when its storage credential is not, else the query's own `loadTable` answer.
        let (served_before, candidate) = {
            let served = self.served.lock().unwrap_or_else(PoisonError::into_inner);
            let candidate = t
                .held()
                .or_else(|| served.clone())
                .or_else(|| self.own.clone());
            let before = matches!((&*served, &candidate), (Some(s), Some(c)) if Arc::ptr_eq(s, c));
            (before, candidate)
        };
        // Also when it is not served below: a refresh's answer need not name the endpoint again.
        if let Some(a) = &candidate {
            t.check_endpoint(a, &self.url)?;
        }
        if let Some(a) = &candidate
            && !served_before
            && let Some(c) = t.pick(a, &self.url)?
            && c.expires_at()
                .is_none_or(|e| e > t.cache.now() + effective_skew(t.skew, a.fetched, e))
        {
            self.serve(a);
            return Ok(c);
        }
        // The answer replaced carries the table token.
        let fresh = t.refreshed(candidate.as_deref()).await?;
        t.check_endpoint(&fresh, &self.url)?;
        let c = t.pick(&fresh, &self.url)?.ok_or_else(|| t.refused())?;
        self.serve(&fresh);
        Ok(c)
    }

    /// The credential of a staged table: the create's own, until it expires, as it has no successor.
    fn staged(&self) -> Result<ScopedCredential, KrishivError> {
        let t = &self.table;
        let own = self.own.as_deref().ok_or_else(|| t.refused())?;
        let c = t.pick(own, &self.url)?.ok_or_else(|| t.refused())?;
        if c.expires_at().is_some_and(|e| e <= t.cache.now()) {
            return Err(t.staged_expired());
        }
        Ok(c)
    }

    fn serve(&self, answer: &Arc<VendedAnswer>) {
        *self.served.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(answer));
    }
}

#[async_trait]
impl CredentialSource for VendedSource {
    async fn fetch(&self, _scope: &CredentialScope) -> krishiv_store::Result<ScopedCredential> {
        self.current().await
    }
}

/// Whose entry a declared catalog's table and credential caches use (`cache_identity`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct CacheIdentity {
    pub(crate) identity: IdentityKey,
    /// The kind and claims fingerprint of the token the answer was asked with; `None` for the server's own entry
    /// and for a caller without a token (`option.actAsUser`).
    pub(crate) claims: Option<(CredentialKind, [u8; 16])>,
}

/// The cache identity of `caller`: on a `delegated` catalog the caller's own identity and its token's claims, the
/// server's otherwise (§3.5). The catalog answers the token, not only the person: one person's tokens may differ in
/// audience or scope, so each set of claims has an entry of its own; a refreshed token with the same claims keeps its
/// entry. The actor is left out: two agents of one person read as that person, so they share the entry. That is sound
/// only while the platform never gives an actor fewer rights than its person; if it starts to, the actor belongs in
/// this key.
pub(crate) fn cache_identity(
    caller: &CatalogCaller,
    catalog: &str,
    delegated: bool,
) -> CacheIdentity {
    if !delegated {
        return CacheIdentity {
            identity: IdentityKey::server(catalog),
            claims: None,
        };
    }
    let mut identity = caller.identity.clone();
    identity.actor = None;
    CacheIdentity {
        identity,
        claims: caller
            .credential
            .as_ref()
            .map(|c| (c.kind(), c.claims_fingerprint())),
    }
}

/// The block-cache scope of a vended read (§4.4): every part length-prefixed, an absent part `-`.
pub(crate) fn cache_scope(identity: &IdentityKey, delegated: bool) -> CacheScope {
    let mut parts = vec![Some(identity.catalog.as_str())];
    if delegated {
        parts.push(identity.principal_id.as_deref());
        parts.push(identity.tenant.as_deref());
    }
    let mut out = String::from("vended:");
    for p in parts {
        match p {
            None => out.push('-'),
            Some(p) => out.push_str(&format!("{}:{p}", p.len())),
        }
    }
    CacheScope::Principal(out)
}

/// A catalog's part of every vended key, shared by all its clones: retired from the vended cache when the last clone
/// goes (a `CALL` clones the catalog; its clone's drop must not retire the live catalog's entries).
#[derive(Debug)]
pub(crate) struct Instance {
    pub(crate) id: u64,
    vended: Arc<VendedCache>,
}

impl Instance {
    /// A new instance id, unique in the process, registered with `vended`.
    pub(crate) fn register(vended: &Arc<VendedCache>) -> Arc<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        vended.register_instance(id);
        Arc::new(Self {
            id,
            vended: Arc::clone(vended),
        })
    }
}

impl Drop for Instance {
    fn drop(&mut self) {
        self.vended.drop_instance(self.id);
    }
}

/// What a vended read of one table needs (module docs).
#[derive(Debug)]
pub(crate) struct VendedRead {
    pub(crate) cache: Arc<VendedCache>,
    pub(crate) key: Key,
    pub(crate) identity: IdentityKey,
    pub(crate) delegated: bool,
    pub(crate) refetch: Arc<dyn VendedFetch>,
    /// The table is staged by a create: the catalog does not hold it, so it cannot be asked for a write credential,
    /// and the create's own answer is the one the files are written with (as Java's `RESTSessionCatalog` does).
    pub(crate) staged: bool,
}

impl VendedRead {
    /// The path locator of a vended read of `relation` (module docs): `own` is the answer the table load gave, if
    /// any (Iceberg's `loadTable`, for a write only the bearer of the first request: module docs; Unity has none, so its first answer is fetched here, at the first open, never at
    /// a load or `DESCRIBE`). `None` when the answer holds no credential and names no object store (Unity's `file:`
    /// answer); the caller decides what that means. Every file opens with the catalog's store `options` for it.
    pub(crate) async fn paths(
        &self,
        inputs: &ScanInputs,
        own: Option<Arc<VendedAnswer>>,
        metadata_location: &str,
        options: StoreOptions,
        relation: &str,
    ) -> Result<Option<Arc<dyn PathLocator>>, KrishivError> {
        use krishiv_common::config::{
            CATALOG_VENDED_DEFAULT_TTL, CATALOG_VENDED_MAX_ENTRIES, ConfigValue,
            IO_CREDENTIALS_REFRESH_SKEW,
        };
        let config = &inputs.config;
        let duration = |e| config.get(e).and_then(ConfigValue::as_duration);
        let default_ttl = duration(&CATALOG_VENDED_DEFAULT_TTL).unwrap_or(Duration::from_secs(900));
        let table = VendedTable {
            cache: Arc::clone(&self.cache),
            key: self.key.clone(),
            max_entries: config
                .get(&CATALOG_VENDED_MAX_ENTRIES)
                .and_then(ConfigValue::as_int)
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(10_000),
            default_ttl,
            skew: duration(&IO_CREDENTIALS_REFRESH_SKEW)
                .unwrap_or(krishiv_store::DEFAULT_REFRESH_SKEW),
            refetch: Arc::clone(&self.refetch),
            staged: self.staged,
            config: Arc::clone(config),
            options: options.clone(),
        };
        // The load's own answer first, before a write key is asked for.
        let load = own.clone();
        if let Some(a) = &own {
            let scopes = table
                .scopes(a, metadata_location)
                .unwrap_or_else(|_| vec![a.location().to_owned()]);
            for url in scopes.iter().filter_map(|s| parse_object_url(s).ok()) {
                table.check_endpoint(a, &url)?;
            }
        }
        // The answer the load gave, kept unless the cache holds a newer one for this identity or a `REFRESH TABLE`
        // came since its request; either way this query reads with it when the cache holds nothing.
        let (own, answer) = match own {
            Some(load) if self.key.4 == VendedOp::ReadWrite && !self.staged => {
                let answer = match table.held() {
                    Some(a) => a,
                    None => table.refreshed(Some(&load)).await?,
                };
                (Some(Arc::clone(&answer)), answer)
            }
            own => {
                if let Some(a) = &own {
                    table.offer(Arc::clone(a));
                }
                let answer = table.answer(own.as_ref()).await?;
                (own, answer)
            }
        };
        if answer.is_empty() {
            return Ok(None);
        }
        let refuse = |rule| refused(table.refetch.catalog(), relation, rule);
        let scopes = table.scopes(&answer, metadata_location)?;
        let mut sources = Vec::new();
        let mut prefixes = Vec::new();
        for location in &scopes {
            let scope = CredentialScope::new(location)
                .map_err(|_| refuse(LocationRule::NoVendedCredential))?;
            let source = table.source(location, own.clone())?;
            table.check_endpoint(&answer, &source.url)?;
            // A key given after the load may come without the endpoint, and for a scope the load did not have.
            if let Some(load) = &load {
                table.check_endpoint(load, &source.url)?;
            }
            let source: Arc<dyn CredentialSource> = Arc::new(source);
            sources.push((scope, source));
            prefixes.push(
                VendedPrefix::parse(location)
                    .map_err(|_| refuse(LocationRule::NoVendedCredential))?,
            );
        }
        let inner = inputs
            .stores
            .paths(cache_scope(&self.identity, self.delegated), sources);
        Ok(Some(Arc::new(VendedPaths {
            inner,
            prefixes,
            options,
            catalog: table.refetch.catalog().to_owned(),
            relation: relation.to_owned(),
        })))
    }
}

/// The locator of one vended table read: only locations under a registered scope, else refused (module docs).
#[derive(Debug)]
pub(crate) struct VendedPaths {
    pub(crate) inner: Arc<dyn PathLocator>,
    pub(crate) prefixes: Vec<VendedPrefix>,
    /// The store options the catalog names.
    pub(crate) options: StoreOptions,
    pub(crate) catalog: String,
    pub(crate) relation: String,
}

impl VendedPaths {
    fn check(&self, path: &str) -> Result<(), KrishivError> {
        let covered = parse_object_url(path)
            .ok()
            .is_some_and(|url| self.prefixes.iter().any(|p| p.covers(&url)));
        if covered {
            Ok(())
        } else {
            Err(refused(
                &self.catalog,
                &self.relation,
                LocationRule::OutsideVendedPrefixes,
            ))
        }
    }
}

/// The options of a read that names none.
static NO_OPTIONS: BTreeMap<String, krishiv_common::secret::OptionValue> = BTreeMap::new();

impl PathLocator for VendedPaths {
    fn locate(&self, path: &str) -> Result<LocatedPath, KrishivError> {
        self.check(path)?;
        let options = self.options.over(path, &NO_OPTIONS);
        if options.is_empty() {
            self.inner.locate(path)
        } else {
            self.inner.locate_with_options(path, &options)
        }
    }

    fn locate_with_options(
        &self,
        path: &str,
        options: &BTreeMap<String, krishiv_common::secret::OptionValue>,
    ) -> Result<LocatedPath, KrishivError> {
        self.check(path)?;
        self.inner
            .locate_with_options(path, &self.options.over(path, options))
    }

    fn qualified_display(&self, path: &str) -> Result<String, KrishivError> {
        self.check(path)?;
        self.inner.qualified_display(path)
    }
}

#[cfg(test)]
#[path = "vended_tests.rs"]
mod tests;
