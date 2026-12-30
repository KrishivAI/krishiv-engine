// SPDX-License-Identifier: Apache-2.0
//! The spill directory manager: one session directory per process, one
//! sub-directory per query, a byte cap over all of it, and cleanup of what
//! crashed processes left behind.
//!
//! # Layout
//! ```text
//! <krishiv.spill.dir>/
//!   krishiv-spill-<id>.lock     held (advisory exclusive lock) while the process lives
//!   krishiv-spill-<id>/         the session directory (mode 0700)
//!     q<N>/                     one query's scope
//!       <M>.spill               a finished spill file
//!       <M>.spill.tmp           a file being written
//! ```
//! Every name below the configured directory is generated here from counters
//! and a process-unique id; nothing a user or a query supplies ever reaches a
//! path, so a path cannot leave the directory it is built in.
//!
//! # Crash cleanup
//! Liveness is the lock, not a process id: the kernel drops a lock when its
//! holder dies, however it died, and a recycled pid cannot fake a live
//! owner. [`SpillManager::open`] first reclaims every `krishiv-spill-*`
//! session whose lock it can take, then creates its own. The lock file is
//! created before the directory and removed after it, so a directory without
//! a lock file is debris. Locks do not work across hosts: keep
//! `krishiv.spill.dir` on a local file system.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_ipc::writer::{IpcWriteContext, IpcWriteOptions};
use arrow_schema::{ArrowError, SchemaRef};
use krishiv_common::config::{
    Config, ConfigValue, SPILL_COMPRESSION, SPILL_DIR, SPILL_DROP_BEHIND_BYTES, SPILL_MAX_BYTES,
    SPILL_ZSTD_LEVEL,
};

use super::writer::SpillWriter;
use super::{SpillCodec, SpillError};
use crate::Reservation;

pub(crate) const PREFIX: &str = "krishiv-spill-";
pub(crate) const LOCK_SUFFIX: &str = ".lock";
/// Prefix of a lock file not yet published under its final name; startup
/// scans ignore it (it does not start with [`PREFIX`]).
const PENDING_PREFIX: &str = ".krishiv-spill-new-";
/// How long an unpublished lock file may exist before its start is taken for dead.
const PENDING_STALE_AFTER: Duration = Duration::from_secs(60);
const ID_ATTEMPTS: u32 = 16;
/// The largest codec state the manager keeps between writes
/// ([`SpillCodec::retained_scratch_bytes`]); a larger one (zstd at a high
/// level after a large buffer) is dropped after its write.
pub(crate) const KEEP_CONTEXT_MAX: usize = 4 << 20;
/// The most codec state the manager keeps between writes, all contexts
/// together: a process-wide budget outside the memory pools (as a thread's
/// stack is), so it is small and fixed, whatever the core count.
pub(crate) const KEEP_CONTEXTS_TOTAL: usize = 16 << 20;
/// The codec state kept between writes by every manager of the process
/// together, held under [`KEEP_CONTEXTS_TOTAL`]: a session's spill manager
/// and each reliable checkpoint's own manager share the one budget.
static KEPT_CONTEXT_BYTES: AtomicUsize = AtomicUsize::new(0);

/// Takes `bytes` of the process-wide kept-context budget, or refuses
/// without taking any.
fn reserve_kept(bytes: usize) -> bool {
    KEPT_CONTEXT_BYTES
        .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
            held.checked_add(bytes)
                .filter(|n| *n <= KEEP_CONTEXTS_TOTAL)
        })
        .is_ok()
}

/// Gives `bytes` back to the process-wide kept-context budget.
fn release_kept(bytes: usize) {
    // The closure always returns `Some`, so the update cannot fail.
    let _ = KEPT_CONTEXT_BYTES.try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
        debug_assert!(held >= bytes, "released {bytes} kept bytes, {held} held");
        Some(held.saturating_sub(bytes))
    });
}

/// What writes left in a write context: the largest buffer its codec
/// compressed and the largest IPC metadata (a batch or dictionary message)
/// its FlatBuffer builder finished.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ContextUse {
    /// The largest buffer compressed, in bytes.
    pub(crate) buffer: usize,
    /// The largest metadata message finished, in bytes.
    pub(crate) metadata: usize,
}

impl ContextUse {
    /// The larger of each field.
    pub(crate) fn max(self, other: Self) -> Self {
        Self {
            buffer: self.buffer.max(other.buffer),
            metadata: self.metadata.max(other.metadata),
        }
    }
}

/// The bytes a FlatBuffer builder keeps after finishing `metadata` bytes:
/// its buffer survives `reset` and grows by doubling from empty, so it is
/// the next power of two (a message of 200,000 columns' field nodes and
/// buffers is several MiB).
fn metadata_bytes(metadata: usize) -> usize {
    if metadata == 0 {
        0
    } else {
        metadata.checked_next_power_of_two().unwrap_or(usize::MAX)
    }
}

/// The codec state all managers of the process keep between writes.
#[cfg(test)]
pub(crate) fn kept_context_bytes() -> usize {
    KEPT_CONTEXT_BYTES.load(Ordering::Acquire)
}

/// Where and how to spill.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpillConfig {
    /// `krishiv.spill.dir`: the directory the session directories live in.
    pub dir: PathBuf,
    /// `krishiv.spill.maxBytes`: the cap over all spill files of the process.
    pub max_bytes: u64,
    /// `krishiv.spill.compression`: the codec for files written.
    pub codec: SpillCodec,
    /// `krishiv.spill.zstd.level`: used when `codec` is [`SpillCodec::Zstd`].
    pub zstd_level: i64,
    /// `krishiv.spill.dropBehindBytes`: the drop-behind window of writers
    /// (see [`SpillWriter`](super::SpillWriter)); 0 disables it.
    pub drop_behind: u64,
}

impl Default for SpillConfig {
    fn default() -> Self {
        Self::from_config(&Config::new())
    }
}

impl SpillConfig {
    /// Reads the `krishiv.spill.*` keys of `config`, with their defaults.
    pub fn from_config(config: &Config) -> Self {
        let dir = config
            .get(&SPILL_DIR)
            .and_then(|v| v.as_str())
            .map_or_else(default_dir, PathBuf::from);
        let max_bytes = config
            .get(&SPILL_MAX_BYTES)
            .and_then(ConfigValue::as_size)
            .unwrap_or(u64::MAX);
        let codec = config
            .get(&SPILL_COMPRESSION)
            .and_then(|v| v.as_str())
            .and_then(SpillCodec::from_name)
            .unwrap_or_default();
        let zstd_level = config
            .get(&SPILL_ZSTD_LEVEL)
            .and_then(ConfigValue::as_int)
            .unwrap_or(1);
        let drop_behind = config
            .get(&SPILL_DROP_BEHIND_BYTES)
            .and_then(ConfigValue::as_size)
            .unwrap_or(8 << 20);
        Self {
            dir,
            max_bytes,
            codec,
            zstd_level,
            drop_behind,
        }
    }
}

#[derive(Debug)]
pub(crate) struct ManagerInner {
    session_dir: PathBuf,
    lock_path: PathBuf,
    cap: u64,
    used: AtomicU64,
    /// The part of `used` charged as [`DiskUse::Shuffle`]. Only reported:
    /// the cap is on `used`.
    shuffle_used: AtomicU64,
    /// The part of `used` charged as [`DiskUse::PythonWorker`].
    python_used: AtomicU64,
    codec: SpillCodec,
    zstd_level: i64,
    pub(crate) drop_behind: u64,
    next_scope: AtomicU64,
    stale_removed: usize,
    /// Arrow write contexts (the LZ4 encoder or the zstd context, see
    /// [`codec_scratch`](super::codec_scratch), and the FlatBuffer builder
    /// of the metadata) free between writes, each with what its writes left
    /// in it. A write takes one and gives
    /// it back, so the codec state outlives a frame without a writer owning
    /// it: what is kept follows the writes running at once, not the writers
    /// open (a grace join `scatter` or aggregate disk `split` opens 8 to 64
    /// per task). At most `keep` of them, each at most [`KEEP_CONTEXT_MAX`]
    /// and those of every manager of the process together at most
    /// [`KEEP_CONTEXTS_TOTAL`] (with LZ4 about 0.56 MiB each, so past 28
    /// cores the total, not the core count, bounds the idle set): outside the
    /// memory pools like a thread's stack, as is a context in use (one per
    /// write running).
    contexts: Mutex<Vec<(IpcWriteContext, ContextUse)>>,
    pub(crate) keep: usize,
    /// Frame writes holding their memory, and how many ended: a write
    /// refused spill scratch waits for one of them to end
    /// ([`ManagerInner::frame_grant`]).
    frames: Mutex<Frames>,
    /// Signalled when a frame write ends.
    frame_ended: Condvar,
    /// Holds the advisory lock; released by the kernel when dropped or when
    /// the process dies.
    _lock: File,
}

/// The frame writes of a manager that hold their memory.
#[derive(Debug, Default)]
struct Frames {
    /// Writes holding memory now.
    active: usize,
    /// Writes that held memory and ended.
    ended: u64,
}

/// How long a write refused spill scratch sleeps between cancellation
/// checks while it waits for another frame write to end.
const FRAME_WAIT_TICK: Duration = Duration::from_millis(20);

impl ManagerInner {
    /// Gives a frame write its memory: `grant` asks for it while the frames
    /// lock is held, and a granted write counts as active before the lock is
    /// released, so a write refused meanwhile always sees it (it holds
    /// memory now, or it has ended). The caller ends the write with
    /// [`frame_end`](Self::frame_end) once its memory is back.
    ///
    /// A refusal with `wait` set (a spill-scratch reservation: the pools'
    /// floor is shared by every spill under them) waits while other frame
    /// writes hold memory, and asks again each time one ends; each holder
    /// gives its memory back when its frame is written, without waiting on
    /// another write. The refusal stands when no frame write holds memory
    /// (nothing would give it back: lent credit, another reservation's
    /// scratch) and once `wait` has passed since the first refusal: frame
    /// writes are counted per manager, not per pool, so writes of other
    /// queries on this manager keep the count up while the floor stays held.
    ///
    /// Returns `Ok(Err(refusal))` when the refusal stands.
    ///
    /// # Errors
    /// [`SpillError::Cancelled`] if `scope` is cancelled while waiting.
    pub(crate) fn frame_grant<E>(
        &self,
        scope: &ScopeInner,
        wait: Option<Duration>,
        mut grant: impl FnMut() -> Result<(), E>,
    ) -> Result<Result<(), E>, SpillError> {
        let mut f = self.frames.lock().unwrap_or_else(PoisonError::into_inner);
        let mut deadline = None;
        loop {
            scope.check_cancelled()?;
            let refused = match grant() {
                Ok(()) => {
                    f.active += 1;
                    return Ok(Ok(()));
                }
                Err(e) => e,
            };
            let Some(wait) = wait.filter(|_| f.active > 0) else {
                return Ok(Err(refused));
            };
            let deadline = *deadline.get_or_insert_with(|| Instant::now() + wait);
            // Until a frame write ends (`active > 0` holds until then).
            let seen = f.ended;
            while f.ended == seen {
                scope.check_cancelled()?;
                let now = Instant::now();
                if now >= deadline {
                    return Ok(Err(refused));
                }
                f = self
                    .frame_ended
                    .wait_timeout(f, FRAME_WAIT_TICK.min(deadline - now))
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
        }
    }

    /// A frame write holds memory now, as after a granted
    /// [`frame_grant`](Self::frame_grant).
    #[cfg(test)]
    pub(crate) fn frame_begin(&self) {
        self.frames
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .active += 1;
    }

    /// A frame write gave its memory back.
    pub(crate) fn frame_end(&self) {
        {
            let mut f = self.frames.lock().unwrap_or_else(PoisonError::into_inner);
            debug_assert!(f.active > 0, "a frame write ends that never began");
            f.active = f.active.saturating_sub(1);
            f.ended += 1;
        }
        self.frame_ended.notify_all();
    }

    /// Charges `bytes` against the cap, or refuses without charging.
    pub(crate) fn try_charge(&self, bytes: u64) -> Result<(), SpillError> {
        let mut used = self.used.load(Ordering::Acquire);
        loop {
            let next = used.checked_add(bytes).filter(|n| *n <= self.cap).ok_or(
                SpillError::CapExceeded {
                    requested: bytes,
                    used,
                    shuffle: self.shuffle_used.load(Ordering::Acquire),
                    python_workers: self.python_used.load(Ordering::Acquire),
                    cap: self.cap,
                },
            )?;
            match self
                .used
                .compare_exchange_weak(used, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Ok(()),
                Err(actual) => used = actual,
            }
        }
    }

    /// Returns `bytes` to the cap.
    pub(crate) fn uncharge(&self, bytes: u64) {
        give_back(&self.used, bytes);
    }

    /// The bytes of [`used`](Self::used) charged for `kind`.
    fn used_for(&self, kind: DiskUse) -> &AtomicU64 {
        match kind {
            DiskUse::Shuffle => &self.shuffle_used,
            DiskUse::PythonWorker => &self.python_used,
        }
    }

    pub(crate) fn write_options(&self) -> Result<IpcWriteOptions, ArrowError> {
        self.codec.write_options(self.zstd_level)
    }

    pub(crate) fn codec(&self) -> SpillCodec {
        self.codec
    }

    /// A write context for one write, with what earlier writes left in it
    /// (a fresh one: nothing).
    pub(crate) fn take_context(&self) -> (IpcWriteContext, ContextUse) {
        let kept = self
            .contexts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop();
        match kept {
            Some((ipc, used)) => {
                release_kept(self.context_bytes(used));
                (ipc, used)
            }
            None => (IpcWriteContext::default(), ContextUse::default()),
        }
    }

    /// Gives back a context after writes that left `used` in it; it is
    /// dropped if the manager keeps enough, its codec and metadata state is
    /// over [`KEEP_CONTEXT_MAX`] or the process-wide [`KEEP_CONTEXTS_TOTAL`]
    /// has no room for it.
    pub(crate) fn keep_context(&self, ipc: IpcWriteContext, used: ContextUse) {
        let bytes = self.context_bytes(used);
        if bytes > KEEP_CONTEXT_MAX {
            return;
        }
        let mut kept = self.contexts.lock().unwrap_or_else(PoisonError::into_inner);
        if kept.len() < self.keep && reserve_kept(bytes) {
            kept.push((ipc, used));
        }
    }

    /// The state a context holds after writes that left `used` in it: the
    /// codec's ([`SpillCodec::retained_scratch_bytes`]) and the metadata
    /// builder's.
    pub(crate) fn context_bytes(&self, used: ContextUse) -> usize {
        self.codec
            .retained_scratch_bytes(self.zstd_level, used.buffer)
            .saturating_add(metadata_bytes(used.metadata))
    }
}

impl Drop for ManagerInner {
    fn drop(&mut self) {
        let kept = std::mem::take(
            self.contexts
                .get_mut()
                .unwrap_or_else(PoisonError::into_inner),
        );
        let bytes = kept
            .iter()
            .map(|(_, used)| self.context_bytes(*used))
            .fold(0, usize::saturating_add);
        drop(kept);
        release_kept(bytes);
        // Best effort: a failure leaves a stale session that the next start
        // reclaims once this process is gone and the lock is released.
        let _ = fs::remove_dir_all(&self.session_dir);
        let _ = fs::remove_file(&self.lock_path);
    }
}

/// The process-wide spill directory: hands out per-query [`SpillScope`]s,
/// enforces the byte cap over all of them and removes everything it created
/// when the last handle is dropped.
#[derive(Debug, Clone)]
pub struct SpillManager {
    inner: Arc<ManagerInner>,
}

impl SpillManager {
    /// The manager's internals, for tests.
    #[cfg(test)]
    pub(crate) fn inner(&self) -> &ManagerInner {
        &self.inner
    }

    /// The manager keeping at most `keep` contexts (not the core count), so
    /// a test of the byte budget does not depend on the machine.
    #[cfg(test)]
    pub(crate) fn keeping(mut self, keep: usize) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.keep = keep;
        }
        self
    }

    /// Write contexts kept for the next compressed writes.
    #[cfg(test)]
    pub(crate) fn kept_contexts(&self) -> usize {
        self.inner
            .contexts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Opens the spill directory: creates it if needed (mode 0700), removes
    /// the sessions of dead processes, and creates and locks this process's
    /// session directory.
    ///
    /// # Errors
    /// [`SpillError::Io`] if the directory cannot be created, is writable by
    /// other users, or the session cannot be set up.
    pub fn open(config: &SpillConfig) -> Result<Self, SpillError> {
        // Refuse a bad level now, not at the first spill under memory pressure.
        config
            .codec
            .write_options(config.zstd_level)
            .map_err(|e| SpillError::InvalidConfig {
                key: SPILL_ZSTD_LEVEL.key,
                value: config.zstd_level.to_string(),
                reason: e.to_string(),
            })?;
        let root = config.dir.as_path();
        create_private_dir(root, true).map_err(|e| SpillError::io("create", root, e))?;
        check_root_is_private(root).map_err(|e| SpillError::io("use", root, e))?;
        if let Some(fs_type) = network_fs(root) {
            let reason = format!("locks do not work reliably on a {fs_type} file system");
            return Err(SpillError::io("use", root, io::Error::other(reason)));
        }
        let stale_removed = remove_stale_sessions(root);
        for attempt in 0..ID_ATTEMPTS {
            let id = new_id(attempt);
            let lock_path = root.join(format!("{PREFIX}{id}{LOCK_SUFFIX}"));
            // The lock file is created under a name the stale-session scan
            // ignores, locked, and only then published by a hard link (which
            // fails if the name exists). Created in place it was reclaimable
            // by a concurrent start between its creation and our lock, and
            // under load a start could lose that race on every attempt.
            let pending = root.join(format!("{PENDING_PREFIX}{id}"));
            let lock = match create_new_file(&pending) {
                Ok(f) => f,
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(SpillError::io("create", &pending, e)),
            };
            let locked = lock.try_lock().map_err(|e| match e {
                std::fs::TryLockError::Error(e) => e,
                std::fs::TryLockError::WouldBlock => {
                    io::Error::new(io::ErrorKind::WouldBlock, "a fresh lock file is held")
                }
            });
            let published = locked.and_then(|()| fs::hard_link(&pending, &lock_path));
            let _ = fs::remove_file(&pending);
            match published {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(SpillError::io("lock", &lock_path, e)),
            }
            let session_dir = root.join(format!("{PREFIX}{id}"));
            if let Err(e) = create_private_dir(&session_dir, false) {
                let _ = fs::remove_file(&lock_path);
                return Err(SpillError::io("create", &session_dir, e));
            }
            return Ok(Self {
                inner: Arc::new(ManagerInner {
                    session_dir,
                    lock_path,
                    cap: config.max_bytes,
                    used: AtomicU64::new(0),
                    shuffle_used: AtomicU64::new(0),
                    python_used: AtomicU64::new(0),
                    codec: config.codec,
                    zstd_level: config.zstd_level,
                    drop_behind: config.drop_behind,
                    next_scope: AtomicU64::new(0),
                    stale_removed,
                    contexts: Mutex::new(Vec::new()),
                    keep: std::thread::available_parallelism().map_or(8, usize::from),
                    frames: Mutex::new(Frames::default()),
                    frame_ended: Condvar::new(),
                    _lock: lock,
                }),
            });
        }
        Err(SpillError::io(
            "create a unique session in",
            root,
            io::Error::new(io::ErrorKind::AlreadyExists, "no free session id"),
        ))
    }

    /// A new scope for one query. Its directory is removed when the scope
    /// and every writer and file made from it are dropped, or at once by
    /// [`SpillScope::cancel`].
    ///
    /// # Errors
    /// [`SpillError::Io`] if the directory cannot be created.
    pub fn scope(&self) -> Result<SpillScope, SpillError> {
        let n = self.inner.next_scope.fetch_add(1, Ordering::Relaxed);
        let dir = self.inner.session_dir.join(format!("q{n}"));
        create_private_dir(&dir, false).map_err(|e| SpillError::io("create", &dir, e))?;
        Ok(SpillScope {
            inner: Arc::new(ScopeInner {
                dir,
                manager: Arc::clone(&self.inner),
                cancelled: AtomicBool::new(false),
                next_file: AtomicU64::new(0),
                writer_hook: std::sync::OnceLock::new(),
                finish_hook: std::sync::OnceLock::new(),
            }),
        })
    }

    /// Bytes counted against the cap now: spill files (written, not yet
    /// dropped) and every [`DiskCharge`] held.
    pub fn used_bytes(&self) -> u64 {
        self.inner.used.load(Ordering::Acquire)
    }

    /// The codec new files are written with.
    pub fn codec(&self) -> SpillCodec {
        self.inner.codec
    }

    /// This process's session directory.
    pub fn session_dir(&self) -> &Path {
        &self.inner.session_dir
    }

    /// How many sessions of dead processes [`open`](Self::open) removed.
    pub fn stale_sessions_removed(&self) -> usize {
        self.inner.stale_removed
    }
}

#[derive(Debug)]
pub(crate) struct ScopeInner {
    dir: PathBuf,
    manager: Arc<ManagerInner>,
    cancelled: AtomicBool,
    next_file: AtomicU64,
    /// Runs before each writer starts ([`SpillScope::set_test_writer_hook`]).
    writer_hook: std::sync::OnceLock<WriterHook>,
    /// Runs before each writer finishes ([`SpillScope::set_test_finish_hook`]).
    finish_hook: std::sync::OnceLock<WriterHook>,
}

/// A test's code run on the writing thread before a writer starts, or before it finishes.
struct WriterHook(Arc<dyn Fn() + Send + Sync>);

impl std::fmt::Debug for WriterHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WriterHook")
    }
}

impl ScopeInner {
    pub(crate) fn manager(&self) -> &ManagerInner {
        &self.manager
    }

    /// Runs the test finish hook, if one is set.
    pub(crate) fn run_finish_hook(&self) {
        if let Some(WriterHook(hook)) = self.finish_hook.get() {
            hook();
        }
    }

    pub(crate) fn check_cancelled(&self) -> Result<(), SpillError> {
        if self.cancelled.load(Ordering::Acquire) {
            Err(SpillError::Cancelled)
        } else {
            Ok(())
        }
    }
}

impl Drop for ScopeInner {
    fn drop(&mut self) {
        // Best effort; the session directory removal and the next start's
        // stale cleanup catch a leftover.
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// Gives `bytes` back to a counter of disk use.
fn give_back(counter: &AtomicU64, bytes: u64) {
    // The closure always returns `Some`, so the update cannot fail.
    let _ = counter.try_update(Ordering::AcqRel, Ordering::Acquire, |u| {
        debug_assert!(u >= bytes, "gave back {bytes} disk bytes, {u} charged");
        Some(u.saturating_sub(bytes))
    });
}

/// What disk space outside the spill files is used for. It counts against
/// the same cap (`krishiv.spill.maxBytes`), and the error of a refused write
/// names each use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskUse {
    /// The map outputs of a shuffle.
    Shuffle,
    /// The files a Python worker writes in its own directory.
    PythonWorker,
}

/// Disk space counted against the spill cap from
/// [`SpillScope::charge`] until this is dropped. Keep it with the file it
/// is for, and drop it after the file is deleted.
#[derive(Debug)]
pub struct DiskCharge {
    scope: Arc<ScopeInner>,
    kind: DiskUse,
    bytes: u64,
}

impl DiskCharge {
    /// Charges `more` bytes on top, before they are written.
    ///
    /// # Errors
    /// As [`SpillScope::charge`]; the bytes held stay as they were.
    pub fn grow(&mut self, more: u64) -> Result<(), SpillError> {
        self.scope.check_cancelled()?;
        let manager = self.scope.manager();
        manager.try_charge(more)?;
        manager
            .used_for(self.kind)
            .fetch_add(more, Ordering::AcqRel);
        self.bytes += more;
        Ok(())
    }

    /// The bytes held.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for DiskCharge {
    fn drop(&mut self) {
        let manager = self.scope.manager();
        // The part first, so that it is never reported larger than the whole.
        give_back(manager.used_for(self.kind), self.bytes);
        manager.uncharge(self.bytes);
    }
}

/// One query's spill directory. Cloning shares it (hand a clone to the
/// cancellation path). Files and writers keep it alive, so the directory
/// outlives the handle that made it for as long as they do.
#[derive(Debug, Clone)]
pub struct SpillScope {
    inner: Arc<ScopeInner>,
}

impl SpillScope {
    /// For tests only: runs `hook` on the writing thread at the start of
    /// every later [`writer`](Self::writer) call of this scope and its
    /// clones, to look at, or hold, an operator in the middle of a spill
    /// write. The first hook set stays for the scope's life.
    #[doc(hidden)]
    pub fn set_test_writer_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        let _ = self.inner.writer_hook.set(WriterHook(hook));
    }

    /// For tests only: runs `hook` on the finishing thread at the start of
    /// every later [`SpillWriter::finish`](super::SpillWriter::finish) of a
    /// writer of this scope and its clones (the footer, writeback wait and
    /// rename follow it), to make a finish slow. The first hook set stays
    /// for the scope's life.
    #[doc(hidden)]
    pub fn set_test_finish_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        let _ = self.inner.finish_hook.set(WriterHook(hook));
    }

    /// The drop-behind window of this scope's writers in bytes
    /// (`krishiv.spill.dropBehindBytes`; 0 when disabled). A writer forces
    /// writeback once per window and at finish, so files much smaller than
    /// the window each pay that cost alone.
    pub fn drop_behind_bytes(&self) -> u64 {
        self.inner.manager().drop_behind
    }

    /// Counts `bytes` of disk space used for `kind` against the spill cap
    /// (`krishiv.spill.maxBytes`), until the returned guard is dropped. For
    /// files that are not spill files: a [`writer`](Self::writer) charges
    /// its own. Charge before the bytes are written.
    ///
    /// # Errors
    /// [`SpillError::CapExceeded`] if they do not fit under the cap (nothing
    /// is charged then); [`SpillError::Cancelled`] after
    /// [`cancel`](Self::cancel).
    pub fn charge(&self, kind: DiskUse, bytes: u64) -> Result<DiskCharge, SpillError> {
        let mut charge = DiskCharge {
            scope: Arc::clone(&self.inner),
            kind,
            bytes: 0,
        };
        charge.grow(bytes)?;
        Ok(charge)
    }

    /// Starts a spill file for batches of `schema`. `reservation` accounts
    /// the writer's scratch memory (see [`SpillWriter`]); when it comes from
    /// a [`ConsumerHandle`](crate::ConsumerHandle), the finished file is
    /// counted in the handle's [`SpillStats`](crate::SpillStats).
    ///
    /// # Errors
    /// [`SpillError::Cancelled`] after [`cancel`](Self::cancel);
    /// [`SpillError::CapExceeded`] or [`SpillError::Io`] if the file cannot
    /// be started.
    pub fn writer(
        &self,
        schema: SchemaRef,
        reservation: Reservation,
    ) -> Result<SpillWriter, SpillError> {
        self.inner.check_cancelled()?;
        if let Some(WriterHook(hook)) = self.inner.writer_hook.get() {
            hook();
        }
        let n = self.inner.next_file.fetch_add(1, Ordering::Relaxed);
        SpillWriter::create(
            Arc::clone(&self.inner),
            self.inner.dir.join(format!("{n}.spill.tmp")),
            self.inner.dir.join(format!("{n}.spill")),
            schema,
            reservation,
        )
        // A cancel that removed the directory under us is a cancel.
        .map_err(|e| match e {
            SpillError::Io { .. } if self.is_cancelled() => SpillError::Cancelled,
            other => other,
        })
    }

    /// The query was cancelled: stop all spill I/O and delete the files now.
    /// Writers and readers of this scope fail with [`SpillError::Cancelled`]
    /// at their next call and clean up as they drop. Safe to call from any
    /// thread, any number of times, while a write is in progress. On a
    /// failure to delete (the flag is set regardless), dropping the last
    /// handle retries. Disk blocks of files that are still open are freed when
    /// their writers and readers drop.
    ///
    /// # Errors
    /// [`SpillError::Io`] if the directory could not be removed.
    pub fn cancel(&self) -> Result<(), SpillError> {
        self.inner.cancelled.store(true, Ordering::Release);
        // A writer that raced the flag may create a file while we delete.
        let mut result = Ok(());
        for _ in 0..3 {
            result = fs::remove_dir_all(&self.inner.dir);
            if !matches!(&result, Err(e) if e.kind() == io::ErrorKind::DirectoryNotEmpty) {
                break;
            }
        }
        match result {
            Err(e) if e.kind() != io::ErrorKind::NotFound => {
                Err(SpillError::io("remove", &self.inner.dir, e))
            }
            _ => Ok(()),
        }
    }

    /// Whether [`cancel`](Self::cancel) was called.
    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
    }

    /// This scope's directory.
    pub fn dir(&self) -> &Path {
        &self.inner.dir
    }
}

/// A process-unique id: pid, wall-clock nanoseconds, attempt, and a
/// process-wide counter (threads of one process starting at the same
/// nanosecond with the same attempt would otherwise get the same id, and
/// collide on the root's probe file). Uniqueness across processes is
/// enforced by `create_new` on the lock file, not assumed from this.
pub(super) fn new_id(attempt: u32) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{}-{nanos:x}-{attempt}-{n:x}", std::process::id())
}

/// Ids are `[0-9a-f-]`; anything else under our prefix is not ours.
pub(super) fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b) || b == b'-')
}

/// Removes the sessions of dead processes under `root`; returns how many.
/// Errors on single entries are skipped: they are retried at the next start
/// and must not stop this process from spilling.
fn remove_stale_sessions(root: &Path) -> usize {
    let Ok(entries) = fs::read_dir(root) else {
        return 0;
    };
    let mut removed = 0;
    for entry in entries.flatten() {
        let name = entry.file_name();
        if let Some(pending) = name.to_str().filter(|n| n.starts_with(PENDING_PREFIX)) {
            // A start that died between creating and publishing its lock.
            // A live start holds the file for microseconds but is not locked
            // until after it is created, so only a file left for a minute is
            // taken for dead (locking an old file cannot race its creator).
            let path = entry.path();
            let old = entry
                .metadata()
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .is_some_and(|age| age >= PENDING_STALE_AFTER);
            if old
                && entry.file_type().is_ok_and(|t| t.is_file())
                && valid_id(&pending[PENDING_PREFIX.len()..])
                && OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .is_ok_and(|f| f.try_lock().is_ok())
            {
                let _ = fs::remove_file(&path);
            }
            continue;
        }
        let Some(rest) = name.to_str().and_then(|n| n.strip_prefix(PREFIX)) else {
            continue;
        };
        // `file_type` does not follow symlinks, so a planted link is skipped.
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if let Some(id) = rest.strip_suffix(LOCK_SUFFIX) {
            if valid_id(id) && file_type.is_file() && reclaim(root, id, &entry.path()) {
                removed += 1;
            }
        } else if valid_id(rest)
            && file_type.is_dir()
            && !root.join(format!("{PREFIX}{rest}{LOCK_SUFFIX}")).exists()
            && fs::remove_dir_all(entry.path()).is_ok()
        {
            removed += 1;
        }
    }
    removed
}

/// Removes the session `id` if nobody holds its lock.
pub(crate) fn reclaim(root: &Path, id: &str, lock_path: &Path) -> bool {
    let Ok(lock) = OpenOptions::new().write(true).open(lock_path) else {
        return false;
    };
    if lock.try_lock().is_err() {
        return false; // a live process owns it
    }
    let dir = root.join(format!("{PREFIX}{id}"));
    let gone = match fs::symlink_metadata(&dir) {
        Ok(m) if m.is_dir() => fs::remove_dir_all(&dir).is_ok(),
        Ok(_) => fs::remove_file(&dir).is_ok(),
        Err(e) => e.kind() == io::ErrorKind::NotFound,
    };
    // Remove the lock file while still holding the lock, so a concurrent
    // start that raced us sees it vanish (see `SpillManager::open`).
    gone && fs::remove_file(lock_path).is_ok()
}

/// Creates a directory with mode 0700 (where modes exist).
fn create_private_dir(path: &Path, recursive: bool) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(recursive);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(path)
}

/// The default directory: per user (one user cannot occupy or read
/// another's) and disk-backed, because spilling to a RAM file system
/// (`tmpfs`, as `/run/user/<uid>` and often `/tmp` are) uses the very memory
/// spilling must free, out of the pool's sight; network and FUSE file
/// systems are refused by `open`. The first candidate on neither wins, in
/// this order: the user's cache directory
/// (`$XDG_CACHE_HOME`, else `~/.cache`) `/krishiv/spill`, then
/// `/var/tmp/krishiv-spill-<uid>` (disk-backed by convention), then
/// `krishiv-spill-<uid>` under the temporary directory. A candidate this
/// process cannot create or write (a read-only root file system, a missing or
/// read-only home: a container run with `--read-only --tmpfs /tmp`) is passed
/// over, so a temporary directory on a RAM file system is taken before an
/// unwritable disk (QA3-1; Spark's default `spark.local.dir` is the temporary
/// directory). An explicitly configured directory is used as given.
fn default_dir() -> PathBuf {
    choose_default(
        &default_candidates(),
        |p| unsuitable_fs(p).is_some(),
        writable,
    )
}

/// Whether this process could create `path` or write into it: the nearest
/// existing ancestor is a directory it may write and search (`access(2)`,
/// which also answers `EROFS` on a read-only file system). Linux only; elsewhere
/// every candidate counts as writable, as before.
pub(crate) fn writable(path: &Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::{Access, access};
        // `candidates_for` drops relative values; a relative path that reaches here anyway ends in
        // the empty path, which does not exist, so it is skipped unless an ancestor such as `.`
        // exists.
        let Some(existing) = path.ancestors().find(|p| p.exists()) else {
            return false;
        };
        existing.is_dir() && access(existing, Access::WRITE_OK | Access::EXEC_OK).is_ok()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        true
    }
}

/// The default-directory candidates, in order of preference.
fn default_candidates() -> Vec<PathBuf> {
    #[cfg(unix)]
    let user = fs::metadata("/proc/self")
        .ok()
        .map(|m| std::os::unix::fs::MetadataExt::uid(&m).to_string());
    #[cfg(not(unix))]
    let user: Option<String> = None;
    let user = user
        .or_else(|| std::env::var("USER").ok())
        .unwrap_or_else(|| "user".to_owned());
    candidates_for(
        &user,
        std::env::var_os("XDG_CACHE_HOME"),
        std::env::var_os("HOME"),
    )
}

/// The candidates for `user` given the `XDG_CACHE_HOME` and `HOME` values. An empty or relative
/// value counts as unset (the XDG spec says to ignore a relative `XDG_CACHE_HOME`), so a spill
/// directory is never resolved against the working directory.
pub(crate) fn candidates_for(
    user: &str,
    xdg_cache_home: Option<std::ffi::OsString>,
    home: Option<std::ffi::OsString>,
) -> Vec<PathBuf> {
    let absolute = |p: std::ffi::OsString| Some(PathBuf::from(p)).filter(|p| p.is_absolute());
    let cache = xdg_cache_home
        .and_then(absolute)
        .or_else(|| home.and_then(absolute).map(|h| h.join(".cache")));
    let mut out = Vec::new();
    if let Some(cache) = cache {
        out.push(cache.join("krishiv").join("spill"));
    }
    #[cfg(unix)]
    out.push(PathBuf::from("/var/tmp").join(format!("krishiv-spill-{user}")));
    out.push(std::env::temp_dir().join(format!("krishiv-spill-{user}")));
    out
}

/// The first writable candidate that is not on a RAM file system, else the
/// first writable one, else the first (whose creation then fails with the
/// error naming it).
pub(crate) fn choose_default(
    candidates: &[PathBuf],
    on_ram: impl Fn(&Path) -> bool,
    writable: impl Fn(&Path) -> bool,
) -> PathBuf {
    candidates
        .iter()
        .find(|c| writable(c) && !on_ram(c))
        .or_else(|| candidates.iter().find(|c| writable(c)))
        .or_else(|| candidates.first())
        .cloned()
        .unwrap_or_else(std::env::temp_dir)
}

/// The file system type holding `path` (or its nearest existing ancestor)
/// when it is unsuitable for spilling by default: a RAM file system (`tmpfs`,
/// `ramfs`), or a network or FUSE file system, which `SpillManager::open`
/// refuses. Linux only; elsewhere `None`.
pub(crate) fn unsuitable_fs(path: &Path) -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        let existing = path.ancestors().find(|p| p.exists())?;
        let mounts = fs::read_to_string("/proc/self/mounts").ok()?;
        let at = fs::canonicalize(existing).ok()?;
        if let Some(network) = network_fs_in(&mounts, &at) {
            return Some(network);
        }
        let ty = mount_type_in(&mounts, &at)?;
        matches!(ty.as_str(), "tmpfs" | "ramfs").then_some(ty)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        None
    }
}

/// Whether `root` is `/proc/self/fd/<n>`: this process's own descriptor for a directory it opened
/// itself (`krishiv_io::AnchoredDir`), a link nobody else can retarget. Linux only.
fn is_own_descriptor(root: &Path) -> bool {
    cfg!(target_os = "linux")
        && root.strip_prefix("/proc/self/fd").is_ok_and(|n| {
            n.to_str()
                .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        })
}

/// Refuses a spill root that is not a real directory owned by this user and
/// closed to group and others: they could plant look-alike entries, deny
/// service or read spilled query data. Symlinks are not followed, except
/// this process's own descriptor of the directory (see [`is_own_descriptor`]),
/// which stands for the directory it holds open.
fn check_root_is_private(root: &Path) -> io::Result<()> {
    let meta = if is_own_descriptor(root) {
        fs::metadata(root)?
    } else {
        fs::symlink_metadata(root)?
    };
    if meta.file_type().is_symlink() {
        return Err(io::Error::other("is a symbolic link"));
    }
    if !meta.is_dir() {
        return Err(io::ErrorKind::NotADirectory.into());
    }
    #[cfg(unix)]
    {
        // Our uid is the owner of a file we create.
        let probe = root.join(format!(".probe-{}", new_id(0)));
        let owner = create_new_file(&probe).and_then(|f| f.metadata());
        let _ = fs::remove_file(&probe);
        validate_owner_and_mode(&meta, std::os::unix::fs::MetadataExt::uid(&owner?))?;
    }
    Ok(())
}

/// Whether `root` is a spill directory [`SpillManager::open`] accepts, judged without creating,
/// locking or removing anything: an existing directory (not a symbolic link) owned by this user,
/// not writable by group or others, on a file system whose locks can be trusted. A missing `root`
/// passes (it is created private at start). Meant for `krishiv doctor`, so that a configuration it
/// passes is one the server accepts.
///
/// # Errors
/// A one-line reason naming what the server would refuse.
pub fn check_spill_root(root: &Path) -> Result<(), String> {
    let meta = match fs::symlink_metadata(root) {
        Ok(m) => m,
        // Missing, or under a file: `open` would fail on creation, and doctor's own probe says why.
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            return Ok(());
        }
        Err(e) => return Err(e.to_string()),
    };
    if meta.file_type().is_symlink() {
        return Err("is a symbolic link".to_owned());
    }
    if !meta.is_dir() {
        return Err("is not a directory".to_owned());
    }
    #[cfg(target_os = "linux")]
    {
        let uid = rustix::process::geteuid().as_raw();
        validate_owner_and_mode(&meta, uid).map_err(|e| e.to_string())?;
    }
    if let Some(fs_type) = network_fs(root) {
        return Err(format!(
            "locks do not work reliably on a {fs_type} file system"
        ));
    }
    Ok(())
}

#[cfg(unix)]
pub(crate) fn validate_owner_and_mode(meta: &fs::Metadata, uid: u32) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    if meta.uid() != uid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "directory is owned by another user",
        ));
    }
    let mode = meta.permissions().mode();
    if mode & 0o022 != 0 {
        // A sticky directory (`/tmp`, `/var/tmp`, mode 1777) is shared on purpose: removing its
        // write bits would break every other user of it, so the advice is a private
        // subdirectory, never `chmod` (review of #1136).
        let advice = if mode & 0o1000 != 0 {
            "directory is shared (sticky and writable by group or others, like `/tmp`); spilled \
             query data must be private: set `krishiv.spill.dir` to a private subdirectory of it \
             (`mkdir -m 700 /tmp/krishiv-spill`) and leave this directory's mode as it is"
        } else {
            "directory is writable by group or others (as `mkdir` makes it under umask 002); \
             spilled query data must be private: run `chmod go-w` on it"
        };
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, advice));
    }
    Ok(())
}

/// The file system type of `root` if it is one whose advisory locks cannot
/// be trusted (network and FUSE file systems). Linux only; elsewhere `None`.
fn network_fs(root: &Path) -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        let mounts = fs::read_to_string("/proc/self/mounts").ok()?;
        network_fs_in(&mounts, &fs::canonicalize(root).ok()?)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = root;
        None
    }
}

/// The type of the mount containing `path` in `/proc/self/mounts` text, if
/// it is a network or FUSE file system.
#[cfg_attr(
    all(not(target_os = "linux"), not(test)),
    expect(dead_code, reason = "/proc/self/mounts is read on Linux only")
)]
pub(crate) fn network_fs_in(mounts: &str, path: &Path) -> Option<String> {
    let fs_type = mount_type_in(mounts, path)?;
    let network = [
        "nfs", "cifs", "smb", "ceph", "gluster", "lustre", "9p", "afs", "fuse",
    ];
    network
        .iter()
        .any(|p| fs_type.starts_with(p))
        .then_some(fs_type)
}

/// The type of the mount containing `path` in `/proc/self/mounts` text (the
/// longest matching mount point).
#[cfg_attr(
    all(not(target_os = "linux"), not(test)),
    expect(dead_code, reason = "/proc/self/mounts is read on Linux only")
)]
pub(crate) fn mount_type_in(mounts: &str, path: &Path) -> Option<String> {
    mounts
        .lines()
        .filter_map(|l| {
            let mut f = l.split_whitespace();
            let (_, point, ty) = (f.next()?, f.next()?, f.next()?);
            path.starts_with(point.replace("\\040", " "))
                .then_some((point.len(), ty))
        })
        .max_by_key(|(len, _)| *len)
        .map(|(_, ty)| ty.to_owned())
}

/// Creates a new file (mode 0600 where modes exist), failing if it exists.
pub(crate) fn create_new_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

#[cfg(test)]
#[cfg(not(loom))]
impl SpillScope {
    /// The shared state, for tests that build a [`super::SpillFile`] by hand.
    pub(crate) fn inner_for_tests(&self) -> Arc<ScopeInner> {
        Arc::clone(&self.inner)
    }
}
