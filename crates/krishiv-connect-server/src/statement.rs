// SPDX-License-Identifier: Apache-2.0
//! The SQL statement API v1 (ADR 0067; design `platform-statement-api.md` HQ1-HQ17, engine rows
//! HQ-E1 and HQ-E2): `/api/sql/v1/statements` over HTTP, served on the Spark Connect listener.
//!
//! A caller (the bearer token's subject and tenant) submits one statement or script; it runs in a
//! fresh session of that caller from the Connect session manager (transport `statement`) and its
//! result is kept on local disk as Arrow IPC chunks (`store`) or streamed as the answer itself.
//! A statement belongs to its caller: any other caller, and any unknown id, gets one answer, `403
//! KRISHIV_STATEMENT_ACCESS_DENIED`. Every request authenticates through the listener's
//! [`ConnectAuth`] (surface `statement`), so the same tokens and audiences apply.
//!
//! - `model`: request parsing and the statement object;
//! - `registry`: records, states, the per-caller limit, waiting, the age sweep;
//! - `store`: the kept results on disk;
//! - `remote`: kept results in object storage, read after a restart;
//! - `reads`: the bound on result reads in progress per caller;
//! - `run`: running a statement (kept or streamed);
//! - `json`: JSON rows of a small result;
//! - `routes`: the axum routes.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use krishiv_common::config::{
    Config, ConfigEntry, ConfigValue, SERVER_ALLOWED_HOSTS, STATEMENT_CHUNK_BYTES,
    STATEMENT_MAX_ACTIVE_PER_CALLER, STATEMENT_MAX_RESULT_BYTES, STATEMENT_MAX_STORE_BYTES,
    STATEMENT_RESULT_DIR, STATEMENT_RESULT_TTL, STATEMENT_STREAM_IDLE_TIMEOUT,
};

use crate::auth::ConnectAuth;
use crate::manager::SessionManager;

mod json;
mod model;
mod params;
mod reads;
mod registry;
mod remote;
mod routes;
mod run;
mod store;

use registry::Registry;
pub use remote::ResultObjectStore;
pub use routes::PREFIX;
use store::{ResultStore, StoreConfig};

/// The revision of the `statement.v1` surface in `system.capabilities` (ADR 0067 §7): raised by
/// each additive change.
pub const STATEMENT_V1_REVISION: i64 = 1;

/// How often kept results are checked for their age.
const SWEEP_INTERVAL: Duration = Duration::from_secs(30);

/// How often the object store is listed for expired results.
const REMOTE_SWEEP_INTERVAL: Duration = Duration::from_secs(600);

/// The statement API's settings (`krishiv.statement.*`). Built with
/// [`StatementConfig::from_config`]; later fields are added without a breaking change.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StatementConfig {
    /// The result store's root.
    pub result_dir: PathBuf,
    /// The chunk size.
    pub chunk_bytes: u64,
    /// How long a result is kept after its statement finished.
    pub result_ttl: Duration,
    /// The most bytes all kept results take.
    pub max_store_bytes: u64,
    /// The most bytes one statement's result takes, kept or streamed.
    pub max_result_bytes: u64,
    /// The most pending or running statements per caller.
    pub max_active_per_caller: usize,
    /// How long a streamed result may go unread.
    pub stream_idle_timeout: Duration,
    /// The most result reads (a chunk, or a JSON answer with rows) one caller may have in
    /// progress; one more answers `429 KRISHIV_STATEMENT_TOO_MANY_READS`. Not a config key:
    /// [`DEFAULT_MAX_READS_PER_CALLER`] unless a host sets it.
    pub max_reads_per_caller: usize,
    /// Whether the listener is bound to a loopback address: then a request's `Host` must be a
    /// loopback name or one of [`Self::allowed_hosts`] (DNS rebinding). `true` unless the host
    /// that mounts the router says otherwise.
    pub loopback: bool,
    /// Host names (no port) served besides the loopback names: `krishiv.server.allowedHosts`.
    pub allowed_hosts: Vec<String>,
    /// Where finished results are also uploaded, to be read after a restart (ADR 0067 §8).
    /// `None` unless the host sets it ([`ResultObjectStore::from_config`]).
    pub result_object_store: Option<ResultObjectStore>,
}

/// The default of [`StatementConfig::max_reads_per_caller`]: a client reads chunks a few at a
/// time; each read in progress holds one open file and one piece of it.
pub const DEFAULT_MAX_READS_PER_CALLER: usize = 8;

impl StatementConfig {
    /// The settings of `config`; `default_dir` is the result store's root when
    /// `krishiv.statement.resultDir` is unset (`krishiv server` passes a `statement-results`
    /// directory inside its spill directory).
    #[must_use]
    pub fn from_config(config: &Config, default_dir: PathBuf) -> Self {
        let size = |e: &ConfigEntry| match config.get(e) {
            Some(ConfigValue::Size(n)) => Some(*n),
            _ => None,
        };
        let duration = |e: &ConfigEntry| match config.get(e) {
            Some(ConfigValue::Duration(d)) => Some(*d),
            _ => None,
        };
        let result_dir = match config.get(&STATEMENT_RESULT_DIR) {
            Some(ConfigValue::String(s)) if !s.trim().is_empty() => PathBuf::from(s.to_string()),
            _ => default_dir,
        };
        let max_active = match config.get(&STATEMENT_MAX_ACTIVE_PER_CALLER) {
            Some(ConfigValue::Int(n)) => usize::try_from(*n).unwrap_or(1).max(1),
            _ => 20,
        };
        Self {
            result_dir,
            chunk_bytes: size(&STATEMENT_CHUNK_BYTES).unwrap_or(16 * 1024 * 1024),
            result_ttl: duration(&STATEMENT_RESULT_TTL).unwrap_or(Duration::from_secs(3600)),
            max_store_bytes: size(&STATEMENT_MAX_STORE_BYTES).unwrap_or(50 << 30),
            max_result_bytes: size(&STATEMENT_MAX_RESULT_BYTES).unwrap_or(10 << 30),
            max_active_per_caller: max_active,
            stream_idle_timeout: duration(&STATEMENT_STREAM_IDLE_TIMEOUT)
                .unwrap_or(Duration::from_secs(300)),
            max_reads_per_caller: DEFAULT_MAX_READS_PER_CALLER,
            loopback: true,
            result_object_store: None,
            allowed_hosts: match config.get(&SERVER_ALLOWED_HOSTS) {
                Some(ConfigValue::String(s)) => s
                    .split(',')
                    .map(str::trim)
                    .filter(|h| !h.is_empty())
                    .map(str::to_owned)
                    .collect(),
                _ => Vec::new(),
            },
        }
    }
}

/// What every route shares.
#[derive(Debug)]
pub(crate) struct StatementInner {
    manager: Arc<SessionManager>,
    auth: Arc<ConnectAuth>,
    registry: Registry,
    store: Arc<ResultStore>,
    reads: reads::Reads,
    config: StatementConfig,
    draining: Arc<AtomicBool>,
}

/// The statement API of one process: build it once, mount [`StatementApi::router`] on the
/// Connect listener, and keep it (or the router) alive while the listener serves.
#[derive(Debug, Clone)]
pub struct StatementApi {
    inner: Arc<StatementInner>,
}

impl StatementApi {
    /// The API over `manager`'s sessions, authenticating with `auth` (the Connect listener's),
    /// refusing new statements while `draining` is set. Opens the result store (module `store`):
    /// creates its root private to this user and removes results an earlier process left; registers
    /// the `statement.v1` row of `system.capabilities` (`preview`).
    ///
    /// # Errors
    /// The I/O error that kept the store from opening.
    pub fn new(
        manager: Arc<SessionManager>,
        auth: Arc<ConnectAuth>,
        draining: Arc<AtomicBool>,
        config: StatementConfig,
    ) -> std::io::Result<Self> {
        let store = ResultStore::open(StoreConfig {
            dir: config.result_dir.clone(),
            chunk_bytes: config.chunk_bytes,
            max_bytes: config.max_store_bytes,
            max_statement_bytes: config.max_result_bytes,
        })?;
        krishiv_session::register_surface(
            "statement.v1",
            &STATEMENT_V1_REVISION.to_string(),
            "preview",
        );
        Ok(Self {
            inner: Arc::new(StatementInner {
                manager,
                auth,
                registry: Registry::new(config.max_active_per_caller),
                store: Arc::new(store),
                reads: reads::Reads::new(config.max_reads_per_caller),
                config,
                draining,
            }),
        })
    }

    /// The routes under [`PREFIX`], each authenticating its request.
    pub fn router(&self) -> axum::Router {
        routes::router(Arc::clone(&self.inner))
    }

    /// One pass of the age sweep: results past `krishiv.statement.resultTtl` are removed and their
    /// statements read `closed`; statements finished a day ago are forgotten; removals that
    /// failed before are tried again.
    pub async fn sweep(&self) {
        let expired = self
            .inner
            .registry
            .sweep(tokio::time::Instant::now(), self.inner.config.result_ttl);
        if let Some(remote) = &self.inner.config.result_object_store {
            for (id, _) in &expired {
                remote.remove(id).await;
            }
        }
        let store = Arc::clone(&self.inner.store);
        let _ = tokio::task::spawn_blocking(move || {
            store.retry_removals();
            for (id, bytes) in expired {
                store.remove(&id, bytes);
            }
        })
        .await;
    }

    /// Runs [`Self::sweep`] every 30 seconds until the returned task is aborted.
    pub fn spawn_sweeper(&self) -> tokio::task::JoinHandle<()> {
        let api = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(SWEEP_INTERVAL);
            let mut listed: Option<tokio::time::Instant> = None;
            loop {
                tick.tick().await;
                api.sweep().await;
                if let Some(remote) = &api.inner.config.result_object_store
                    && listed.is_none_or(|at| at.elapsed() >= REMOTE_SWEEP_INTERVAL)
                {
                    listed = Some(tokio::time::Instant::now());
                    remote
                        .sweep(std::time::SystemTime::now(), api.inner.config.result_ttl)
                        .await;
                }
            }
        })
    }

    /// Cancels every statement still pending or running (at shutdown).
    pub fn cancel_all(&self) {
        for r in self.inner.registry.unfinished() {
            r.cancel();
        }
    }

    /// Stops the API at shutdown (ADR 0067 §4, "when the process stops"; HQ-E7 calls it after the
    /// listener stopped accepting): cancels every unfinished statement, waits at most `grace` for
    /// them to end, then removes every kept result from the store, so a stopped server leaves none
    /// on disk. What finished within `grace` then reads `closed` (succeeded ones) or its final
    /// state; a statement still running after it can no longer create or commit a result (the
    /// store is closed) and ends `failed`, so nothing it writes outlives the shutdown. One that
    /// committed its result just before the store closed may read `succeeded`; its result is gone
    /// (`410`).
    pub async fn shutdown(&self, grace: Duration) {
        // First, so a submit whose body was still arriving is refused, never left running.
        self.inner.registry.close();
        self.cancel_all();
        let deadline = tokio::time::Instant::now() + grace;
        for r in self.inner.registry.unfinished() {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            r.wait_final(left).await;
        }
        for r in self.inner.registry.all() {
            // The bytes come back through `remove_all`'s reset; only the state changes here.
            let _ = r.close_result();
        }
        let store = Arc::clone(&self.inner.store);
        let _ = tokio::task::spawn_blocking(move || store.remove_all()).await;
    }

    /// Bytes the kept results take now.
    #[must_use]
    pub fn stored_bytes(&self) -> u64 {
        self.inner.store.used_bytes()
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::Duration;

    use krishiv_common::config::Config;

    use super::StatementConfig;

    #[test]
    fn the_statement_keys_are_read_and_default_as_documented() {
        let d = StatementConfig::from_config(&Config::new(), PathBuf::from("/d"));
        assert_eq!(d.result_dir, PathBuf::from("/d"));
        assert_eq!(d.chunk_bytes, 16 * 1024 * 1024);
        assert_eq!(d.result_ttl, Duration::from_secs(3600));
        assert_eq!(d.max_store_bytes, 50 << 30);
        assert_eq!(d.max_active_per_caller, 20);
        assert_eq!(d.stream_idle_timeout, Duration::from_secs(300));

        let mut c = Config::new();
        for (k, v) in [
            ("krishiv.statement.resultDir", "/kept"),
            ("krishiv.statement.chunkBytes", "2m"),
            ("krishiv.statement.resultTtl", "90s"),
            ("krishiv.statement.maxStoreBytes", "3g"),
            ("krishiv.statement.maxActivePerCaller", "7"),
            ("krishiv.statement.streamIdleTimeout", "45s"),
        ] {
            c.set(k, v).unwrap();
        }
        for bad in ["0", "-3"] {
            assert!(
                Config::new()
                    .set("krishiv.statement.maxActivePerCaller", bad)
                    .is_err(),
                "{bad}"
            );
        }
        let mut blank = Config::new();
        blank.set("krishiv.statement.resultDir", "  ").unwrap();
        assert_eq!(
            StatementConfig::from_config(&blank, PathBuf::from("/d")).result_dir,
            PathBuf::from("/d"),
            "a blank resultDir is the default directory"
        );
        let s = StatementConfig::from_config(&c, PathBuf::from("/d"));
        assert_eq!(s.result_dir, PathBuf::from("/kept"));
        assert_eq!(s.chunk_bytes, 2 * 1024 * 1024);
        assert_eq!(s.result_ttl, Duration::from_secs(90));
        assert_eq!(s.max_store_bytes, 3 << 30);
        assert_eq!(s.max_active_per_caller, 7);
        assert_eq!(s.stream_idle_timeout, Duration::from_secs(45));
    }
}
