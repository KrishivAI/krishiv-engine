// SPDX-License-Identifier: Apache-2.0
//! Where the assistant's sessions are kept (ADR 0074): in memory, or in a directory only its owner
//! can use.
//!
//! The logs are the harness's own format and are never edited here. What Krishiv has to add to one
//! goes into a `note` entry, which the harness keeps and does not read.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use krishiv_common::error::{KrishivAssistantSessionStore, KrishivError};
use sarathi::protocol::{RawJson, Seq};
use sarathi::session_log::{
    Body, Durability, Entry, ForkPoint, JsonlStore, Loaded, LogError, LogHeader, LogStore,
    MemoryStore, SessionId,
};
use serde_json::{Map, Value};

/// The version of the notes Krishiv writes, under the key `krishiv` of each.
const NOTE_VERSION: u32 = 1;

/// The harness's session store. A copy is the same store.
#[derive(Debug, Clone)]
pub struct SessionStore {
    kind: Kind,
}

#[derive(Debug, Clone)]
enum Kind {
    Memory(Arc<MemoryStore>),
    Disk { root: PathBuf, logs: JsonlStore },
}

/// One session on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StoredSession {
    /// The session.
    pub id: SessionId,
    /// The size of its log.
    pub bytes: u64,
    /// When its log was last written.
    pub last_written: SystemTime,
}

impl Default for SessionStore {
    fn default() -> Self {
        Self::in_memory()
    }
}

impl SessionStore {
    /// Sessions that are gone when the last copy of the store is dropped.
    #[must_use]
    pub fn in_memory() -> Self {
        Self {
            kind: Kind::Memory(Arc::new(MemoryStore::new())),
        }
    }

    /// Sessions kept in `directory`, which is made if it is missing.
    ///
    /// A session holds the user's questions and the rows a query answered. The logs therefore lie
    /// in `<directory>/sessions`, which only its owner can open. Does blocking IO, as do
    /// [`list`](Self::list) and the two that remove.
    ///
    /// Every directory above it must belong to the caller or to root, and one that other users
    /// can write to must have the sticky bit: otherwise they could put another directory in its
    /// place. Symbolic links are followed once, here.
    ///
    /// # Errors
    /// The directory cannot be made, belongs to another user or can be written to or replaced by
    /// one, or the platform has no way to tell (every one but Unix).
    pub fn open(directory: impl Into<PathBuf>) -> Result<Self, KrishivError> {
        let directory = directory.into();
        let root = disk::prepare(&directory).map_err(|reason| failed(&directory, reason))?;
        let logs = JsonlStore::new(&root);
        Ok(Self {
            kind: Kind::Disk { root, logs },
        })
    }

    /// Gives up the lock on a session this store has written, so that it can be removed or continued
    /// elsewhere. Returns whether the store held it; a store in memory holds none.
    pub fn release(&self, session: SessionId) -> bool {
        match &self.kind {
            Kind::Memory(_) => false,
            Kind::Disk { logs, .. } => logs.release(session),
        }
    }

    /// Adds Krishiv's own facts to the end of a session, durably: the estimates shown, the limit
    /// that stopped a run, the engine's version. `facts` gets the key `krishiv` with the version of
    /// the note.
    ///
    /// Only while no agent is open on the session: an agent keeps its own copy of the log, also
    /// between two turns, so its next turn would fail. Add the note, then resume the session.
    ///
    /// # Errors
    /// The session is unknown, in use by another store or not readable.
    pub async fn add_note(
        &self,
        session: SessionId,
        mut facts: Map<String, Value>,
    ) -> Result<(), KrishivError> {
        facts.insert("krishiv".to_owned(), NOTE_VERSION.into());
        let at = match &self.kind {
            Kind::Memory(_) => std::path::Path::new("memory"),
            Kind::Disk { root, .. } => root,
        };
        let unnoted = |e: LogError| failed(at, e.to_string());
        let data =
            RawJson::render(&facts).map_err(|e| unnoted(LogError::Io(std::io::Error::other(e))))?;
        let log = self.load(session).await.map_err(unnoted)?.log;
        let note = Entry::new(log.next_seq(), log.segment(), now_ms(), Body::Note { data });
        self.append(session, note.seq, vec![note], Durability::Durable)
            .await
            .map_err(unnoted)?;
        Ok(())
    }

    /// The sessions on disk, oldest first. A store in memory lists none.
    ///
    /// # Errors
    /// The directory cannot be read.
    pub fn list(&self) -> Result<Vec<StoredSession>, KrishivError> {
        match &self.kind {
            Kind::Memory(_) => Ok(Vec::new()),
            Kind::Disk { root, .. } => disk::list(root).map_err(|e| failed(root, e.to_string())),
        }
    }

    /// Removes one session from the disk. Returns whether there was one.
    ///
    /// # Errors
    /// The session is in use (see [`release`](Self::release)), or cannot be removed.
    pub fn remove(&self, session: SessionId) -> Result<bool, KrishivError> {
        let Kind::Disk { root, .. } = &self.kind else {
            return Ok(false);
        };
        match disk::remove(root, session, None).map_err(|e| failed(root, e.to_string()))? {
            disk::Removal::Removed => Ok(true),
            disk::Removal::Kept => Ok(false),
            disk::Removal::InUse => Err(failed(root, format!("session {session} is in use"))),
        }
    }

    /// Removes every session last written more than `age` ago, except those in use. Returns the
    /// removed ones.
    ///
    /// # Errors
    /// The directory cannot be read or a session cannot be removed; those before it are gone.
    pub fn remove_older_than(&self, age: Duration) -> Result<Vec<SessionId>, KrishivError> {
        let Kind::Disk { root, .. } = &self.kind else {
            return Ok(Vec::new());
        };
        // An age that reaches before the clock's range is older than every session.
        let Some(before) = SystemTime::now().checked_sub(age) else {
            return Ok(Vec::new());
        };
        let mut removed = Vec::new();
        for session in self.list()? {
            let result = disk::remove(root, session.id, Some(before));
            if result.map_err(|e| failed(root, e.to_string()))? == disk::Removal::Removed {
                removed.push(session.id);
            }
        }
        Ok(removed)
    }
}

impl LogStore for SessionStore {
    async fn create(
        &self,
        created: u64,
        forked_from: Option<ForkPoint>,
    ) -> Result<LogHeader, LogError> {
        match &self.kind {
            Kind::Memory(logs) => logs.create(created, forked_from).await,
            Kind::Disk { logs, .. } => logs.create(created, forked_from).await,
        }
    }

    async fn append(
        &self,
        session: SessionId,
        expected: Seq,
        entries: Vec<Entry>,
        durability: Durability,
    ) -> Result<Seq, LogError> {
        match &self.kind {
            Kind::Memory(logs) => logs.append(session, expected, entries, durability).await,
            Kind::Disk { logs, .. } => logs.append(session, expected, entries, durability).await,
        }
    }

    async fn load(&self, session: SessionId) -> Result<Loaded, LogError> {
        match &self.kind {
            Kind::Memory(logs) => logs.load(session).await,
            Kind::Disk { logs, .. } => logs.load(session).await,
        }
    }
}

fn failed(path: &std::path::Path, reason: String) -> KrishivError {
    KrishivAssistantSessionStore {
        path: path.display().to_string(),
        reason,
    }
    .into()
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// The directory itself: who may use it, what is in it, and taking a session out of it.
mod disk {
    use std::fs::{self, OpenOptions, TryLockError};
    use std::io::{self, ErrorKind};
    use std::path::{Path, PathBuf};
    use std::time::SystemTime;

    use sarathi::session_log::SessionId;

    use super::StoredSession;

    // The harness's names for the two files of a session.
    const LOG_FILE: &str = "log.jsonl";
    const LOCK_FILE: &str = "log.lock";
    // What a session directory is renamed to before it is deleted. No session id starts so.
    const REMOVED_PREFIX: &str = ".removed-";

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum Removal {
        Removed,
        /// There is no such session, or it is not old enough.
        Kept,
        InUse,
    }

    /// Makes `<directory>/sessions` and returns it, or says why it is not safe to write there.
    #[cfg(unix)]
    pub(super) fn prepare(directory: &Path) -> Result<PathBuf, String> {
        // Checked before anything is made in it: while no other user can write to the directory,
        // none can put something else in the place of `sessions`.
        make_private(directory)?;
        // The canonical path is the one checked and used from here on, so that a link another
        // user can change cannot lead a later read elsewhere.
        let directory = fs::canonicalize(directory).map_err(|e| e.to_string())?;
        let found = fs::metadata(&directory).map_err(|e| e.to_string())?;
        check(&found, 0o022, "can be written to by other users")?;
        check_above(&directory)?;

        let root = directory.join("sessions");
        make_private(&root)?;
        let found = fs::symlink_metadata(&root).map_err(|e| e.to_string())?;
        check(&found, 0o077, "has a \"sessions\" open to other users")?;
        sweep(&root);
        Ok(root)
    }

    /// Makes the directory, and those above it that are missing, for its owner alone. One that is
    /// there stays as it is.
    #[cfg(unix)]
    fn make_private(directory: &Path) -> Result<(), String> {
        use std::os::unix::fs::DirBuilderExt as _;
        let mut builder = fs::DirBuilder::new();
        let made = builder.recursive(true).mode(0o700).create(directory);
        made.map_err(|e| e.to_string())
    }

    #[cfg(unix)]
    fn check(found: &fs::Metadata, refused: u32, problem: &str) -> Result<(), String> {
        use std::os::unix::fs::MetadataExt as _;
        if !found.is_dir() {
            return Err("it is not a directory".to_owned());
        }
        if found.uid() != rustix::process::geteuid().as_raw() {
            return Err("it belongs to another user".to_owned());
        }
        if found.mode() & refused != 0 {
            let mode = found.mode() & 0o777;
            return Err(format!("it {problem} (mode {mode:o})"));
        }
        Ok(())
    }

    /// Refuses a directory that another user could rename, and so replace, through one above it.
    #[cfg(unix)]
    fn check_above(directory: &Path) -> Result<(), String> {
        use std::os::unix::fs::MetadataExt as _;
        let user = rustix::process::geteuid().as_raw();
        for above in directory.ancestors().skip(1) {
            let found = fs::symlink_metadata(above).map_err(|e| e.to_string())?;
            let mode = found.mode();
            // With the sticky bit, only an entry's owner can rename it.
            let open = mode & 0o022 != 0 && mode & 0o1000 == 0;
            if open || (found.uid() != user && found.uid() != 0) {
                let above = above.display();
                return Err(format!("another user could replace it through {above}"));
            }
        }
        Ok(())
    }

    /// Deletes what a removal that did not finish left behind. Best effort: the next open tries
    /// again, and another process may be deleting the same directory.
    #[cfg(unix)]
    fn sweep(root: &Path) {
        let Ok(entries) = fs::read_dir(root) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            if name.to_str().is_some_and(|n| n.starts_with(REMOVED_PREFIX)) {
                drop(fs::remove_dir_all(entry.path()));
            }
        }
    }

    #[cfg(not(unix))]
    pub(super) fn prepare(_directory: &Path) -> Result<PathBuf, String> {
        Err("sessions cannot be kept on disk on this platform yet".to_owned())
    }

    pub(super) fn list(root: &Path) -> io::Result<Vec<StoredSession>> {
        let mut sessions = Vec::new();
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(id) = name.to_str().and_then(|n| n.parse::<SessionId>().ok()) else {
                continue;
            };
            let log = match fs::symlink_metadata(entry.path().join(LOG_FILE)) {
                Ok(log) => log,
                // Removed since the directory was read, or never finished.
                Err(e) if is_missing(&e) => continue,
                Err(e) => return Err(e),
            };
            sessions.push(StoredSession {
                id,
                bytes: log.len(),
                last_written: log.modified()?,
            });
        }
        sessions.sort_by_key(|s| (s.last_written, s.id.to_string()));
        Ok(sessions)
    }

    /// Removes a session that nobody writes and, with `before`, that was last written before then.
    pub(super) fn remove(
        root: &Path,
        session: SessionId,
        before: Option<SystemTime>,
    ) -> io::Result<Removal> {
        let dir = root.join(session.to_string());
        let mut options = OpenOptions::new();
        let lock = options.create(true).truncate(false).write(true);
        let lock = match lock.open(dir.join(LOCK_FILE)) {
            Ok(lock) => lock,
            Err(e) if is_missing(&e) => return Ok(Removal::Kept),
            Err(e) => return Err(e),
        };
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(Removal::InUse),
            Err(TryLockError::Error(e)) => return Err(e),
        }
        // Read under the lock: the session may have been continued since it was listed.
        if let Some(before) = before {
            match fs::symlink_metadata(dir.join(LOG_FILE)) {
                Ok(log) if log.modified()? < before => {}
                Ok(_) => return Ok(Removal::Kept),
                Err(e) if is_missing(&e) => return Ok(Removal::Kept),
                Err(e) => return Err(e),
            }
        }
        // Out of its path first, while the lock is held. `remove_dir_all` deletes in no set order: with
        // the lock file gone before the log, a continuation could lock anew and write to a log that is
        // about to go.
        let gone = root.join(format!("{REMOVED_PREFIX}{session}"));
        match fs::rename(&dir, &gone) {
            Ok(()) => {}
            // Another process removed it between our opening its lock and holding it.
            Err(e) if is_missing(&e) => return Ok(Removal::Kept),
            Err(e) => return Err(e),
        }
        match fs::remove_dir_all(&gone) {
            Ok(()) => Ok(Removal::Removed),
            // Swept by another process that opened the store.
            Err(e) if is_missing(&e) => Ok(Removal::Removed),
            Err(e) => Err(e),
        }
    }

    fn is_missing(e: &io::Error) -> bool {
        matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
    }
}
