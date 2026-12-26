// SPDX-License-Identifier: Apache-2.0
//! The statement API's result store (ADR 0067 §4): one directory a statement under the store's
//! root, each chunk a complete Arrow IPC stream file cut at the first batch boundary at or past
//! the chunk size, every byte counted against the store's limit before the statement may go on.
//!
//! The files are the process's own cache: the store forgets them at start-up and nothing reads
//! them across versions. Writes are blocking file I/O; callers run them on the blocking pool.

use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard};

use arrow_array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::SchemaRef;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivStatementResultTooLarge, KrishivStatementUnavailable,
};

use super::model::Chunk;

/// The config key named when the store is full.
const STORE_LIMIT_KEY: &str = "krishiv.statement.maxStoreBytes";

/// The key of the per-statement limit.
pub(super) const RESULT_LIMIT_KEY: &str = "krishiv.statement.maxResultBytes";

/// `KRISHIV_STATEMENT_RESULT_TOO_LARGE` when `total` bytes pass the per-statement `max`.
pub(super) fn check_result_size(total: u64, max: u64) -> Result<(), KrishivError> {
    if total > max {
        return Err(KrishivStatementResultTooLarge {
            limit_bytes: max.to_string(),
            limit_key: RESULT_LIMIT_KEY.to_owned(),
        }
        .into());
    }
    Ok(())
}

/// How the store is laid out and bounded.
#[derive(Debug, Clone)]
pub(crate) struct StoreConfig {
    /// The root directory.
    pub(crate) dir: PathBuf,
    /// A chunk ends at the first batch boundary at or past this many bytes.
    pub(crate) chunk_bytes: u64,
    /// The most bytes all results may take.
    pub(crate) max_bytes: u64,
    /// The most bytes one statement's result may take.
    pub(crate) max_statement_bytes: u64,
}

/// The store: its root and the bytes its results take.
#[derive(Debug)]
pub(crate) struct ResultStore {
    config: StoreConfig,
    used: AtomicU64,
    /// Set by [`Self::remove_all`] (shutdown). Creating a statement directory or a chunk, and
    /// committing a result, hold the read side and refuse once it is set, so nothing is created
    /// or committed after the store was emptied.
    closed: RwLock<bool>,
    /// Results whose removal failed `(id, bytes)`: their bytes stay counted until it succeeds.
    pending: Mutex<Vec<(String, u64)>>,
    /// The lock on `<root>/.lock`, held while the store lives: a second process on the same root
    /// would delete this one's kept results at its start-up. The OS frees it when the process
    /// ends, so a restart can always clean up.
    _root_lock: fs::File,
}

fn internal(what: &str, e: &dyn std::fmt::Display) -> KrishivError {
    InternalError {
        message: format!("the statement result store: {what}: {e}"),
    }
    .into()
}

/// Whether `name` is a statement directory of a store (32 lowercase hex digits): the only entries
/// the store removes from its root.
pub(super) fn is_statement_dir(name: &str) -> bool {
    name.len() == 32
        && name
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl ResultStore {
    /// Opens the store at `config.dir`: creates it private to this user (0700 on Unix), refuses an
    /// existing one others may use, and removes the statement directories an earlier process left
    /// (nothing else in it is touched).
    ///
    /// # Errors
    /// The I/O error that stopped it.
    pub(crate) fn open(config: StoreConfig) -> io::Result<Self> {
        create_private_dir(&config.dir)?;
        check_private_root(&config.dir)?;
        #[expect(
            clippy::disallowed_methods,
            reason = "at start-up, before any query runs"
        )]
        let root_lock = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(config.dir.join(".lock"))?;
        root_lock.try_lock().map_err(|e| match e {
            fs::TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::AddrInUse,
                format!(
                    "the statement result directory {} is in use by another process",
                    config.dir.display()
                ),
            ),
            fs::TryLockError::Error(e) => e,
        })?;
        for entry in fs::read_dir(&config.dir)? {
            let entry = entry?;
            if entry.file_name().to_str().is_some_and(is_statement_dir)
                && entry.file_type()?.is_dir()
            {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "at start-up, before any query runs"
                )]
                fs::remove_dir_all(entry.path())?;
            }
        }
        Ok(Self {
            config,
            used: AtomicU64::new(0),
            closed: RwLock::new(false),
            pending: Mutex::new(Vec::new()),
            _root_lock: root_lock,
        })
    }

    /// The bytes the results take now.
    #[must_use]
    pub(crate) fn used_bytes(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }

    /// The read side of [`Self::closed`], held while files are created or a result is committed.
    ///
    /// # Errors
    /// `KRISHIV_STATEMENT_UNAVAILABLE` once the store was emptied at shutdown.
    fn creating(&self) -> Result<RwLockReadGuard<'_, bool>, KrishivError> {
        let closed = self.closed.read().unwrap_or_else(PoisonError::into_inner);
        if *closed {
            return Err(KrishivStatementUnavailable {
                reason: "the server is stopping".to_owned(),
            }
            .into());
        }
        Ok(closed)
    }

    /// The directory of statement `id`'s chunks.
    pub(super) fn statement_dir(&self, id: &str) -> PathBuf {
        self.config.dir.join(id)
    }

    /// The file of chunk `index` of statement `id`.
    pub(super) fn chunk_path(&self, id: &str, index: usize) -> PathBuf {
        self.statement_dir(id).join(format!("chunk-{index}.arrows"))
    }

    /// Counts `bytes` more against the limit, or refuses them and counts nothing.
    fn reserve(&self, bytes: u64) -> Result<(), KrishivError> {
        let max = self.config.max_bytes;
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|total| *total <= max)
            })
            .map(drop)
            .map_err(|_| self.too_large())
    }

    /// `KRISHIV_STATEMENT_RESULT_TOO_LARGE`: the store's limit is reached.
    fn too_large(&self) -> KrishivError {
        KrishivStatementResultTooLarge {
            limit_bytes: self.config.max_bytes.to_string(),
            limit_key: STORE_LIMIT_KEY.to_owned(),
        }
        .into()
    }

    /// Gives `bytes` back.
    pub(super) fn release(&self, bytes: u64) {
        // Never below zero: a release matches an earlier reserve.
        let _ = self
            .used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                Some(used.saturating_sub(bytes))
            });
    }

    /// Counts a result of `bytes` whose files are fetched later from the object store, and makes
    /// its directory (blocking). Dropping the answer gives the bytes back, so a request that is
    /// cancelled while this runs counts nothing; [`Adopted::keep`] leaves them counted until
    /// [`Self::remove`].
    ///
    /// # Errors
    /// `KRISHIV_STATEMENT_RESULT_TOO_LARGE` past the store's limit; `INTERNAL_ERROR` when the
    /// directory cannot be made.
    pub(crate) fn adopt(self: &Arc<Self>, id: &str, bytes: u64) -> Result<Adopted, KrishivError> {
        let _open = self.creating()?;
        self.reserve(bytes)?;
        create_private_dir(&self.statement_dir(id)).map_err(|e| {
            self.release(bytes);
            internal("a statement directory", &e)
        })?;
        Ok(Adopted {
            store: Arc::clone(self),
            bytes,
        })
    }

    /// A writer for statement `id`'s result with `schema` (blocking).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the statement's directory cannot be made.
    pub(crate) fn writer(
        self: &Arc<Self>,
        id: &str,
        schema: SchemaRef,
    ) -> Result<ChunkWriter, KrishivError> {
        let _open = self.creating()?;
        let dir = self.statement_dir(id);
        create_private_dir(&dir).map_err(|e| internal("a statement directory", &e))?;
        Ok(ChunkWriter {
            store: Arc::clone(self),
            ledger: Arc::new(Ledger {
                store: Arc::clone(self),
                reserved: AtomicU64::new(0),
                refused: AtomicBool::new(false),
            }),
            id: id.to_owned(),
            schema,
            open: None,
            chunks: Vec::new(),
            rows_before: 0,
            committed: false,
        })
    }

    /// Chunk `index` of statement `id`'s result, whole (blocking).
    ///
    /// # Errors
    /// The I/O error, `NotFound` when the result or chunk is gone.
    pub(crate) fn read_chunk(&self, id: &str, index: usize) -> io::Result<Vec<u8>> {
        #[expect(
            clippy::disallowed_methods,
            reason = "callers run it on the blocking pool"
        )]
        fs::read(self.chunk_path(id, index))
    }

    /// Chunk `index` of statement `id`'s result, opened, with its length (blocking). The open
    /// file stays readable when the sweep removes the result, so a read in progress completes.
    ///
    /// # Errors
    /// The I/O error, `NotFound` when the result or chunk is gone.
    pub(crate) fn open_chunk(&self, id: &str, index: usize) -> io::Result<(File, u64)> {
        #[expect(
            clippy::disallowed_methods,
            reason = "callers run it on the blocking pool"
        )]
        let file = File::open(self.chunk_path(id, index))?;
        let len = file.metadata()?.len();
        Ok((file, len))
    }

    /// Removes statement `id`'s result, which took `bytes` (blocking). A result already gone is
    /// fine. One that could not be removed keeps its bytes counted (they are still on disk) and is
    /// tried again by [`Self::retry_removals`].
    pub(crate) fn remove(&self, id: &str, bytes: u64) {
        #[expect(
            clippy::disallowed_methods,
            reason = "callers run it on the blocking pool (a dropped writer hands it there)"
        )]
        let removed = fs::remove_dir_all(self.statement_dir(id));
        match removed {
            Ok(()) => self.release(bytes),
            Err(e) if e.kind() == io::ErrorKind::NotFound => self.release(bytes),
            Err(e) => {
                tracing::warn!(
                    target: "krishiv::statement",
                    statement = id,
                    error = %e,
                    "could not remove a kept result; it is tried again at the next sweep"
                );
                self.pending
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push((id.to_owned(), bytes));
            }
        }
    }

    /// Tries again the removals that failed (blocking; the age sweep calls it).
    pub(crate) fn retry_removals(&self) {
        let pending =
            std::mem::take(&mut *self.pending.lock().unwrap_or_else(PoisonError::into_inner));
        for (id, bytes) in pending {
            self.remove(&id, bytes);
        }
    }
}

impl ResultStore {
    /// Closes the store and removes every statement directory under the root, counting nothing as
    /// used (blocking; at shutdown). Closing waits for a file being created or a result being
    /// committed; after it no writer creates a file or commits (`KRISHIV_STATEMENT_UNAVAILABLE`),
    /// so a statement still running then ends `failed`. The one exception is a result committed just
    /// before: its statement may still read `succeeded`, and a read of it answers `410`. A
    /// writer still open removes nothing more of its own and releases what it holds without going
    /// below zero. Nothing else in the root is touched.
    pub(crate) fn remove_all(&self) {
        *self.closed.write().unwrap_or_else(PoisonError::into_inner) = true;
        let entries = match fs::read_dir(&self.config.dir) {
            Ok(e) => e,
            Err(e) => {
                tracing::warn!(target: "krishiv::statement", error = %e, "could not list kept results");
                return;
            }
        };
        for entry in entries.flatten() {
            if entry.file_name().to_str().is_some_and(is_statement_dir)
                && entry.file_type().is_ok_and(|t| t.is_dir())
            {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "callers run it on the blocking pool"
                )]
                let removed = fs::remove_dir_all(entry.path());
                if let Err(e) = removed
                    && e.kind() != io::ErrorKind::NotFound
                {
                    tracing::warn!(
                        target: "krishiv::statement",
                        error = %e,
                        "could not remove a kept result"
                    );
                }
            }
        }
        self.pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.used.store(0, Ordering::Release);
    }
}

fn create_private_dir(dir: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    builder.create(dir)
}

/// Checks that the store's root, made or found by [`create_private_dir`], is a directory no one
/// else may read, write or enter (no group or other bits on Unix): `DirBuilder` sets the mode only
/// on what it creates, so a root that already existed is checked here.
///
/// # Errors
/// `PermissionDenied` for a root others may use; `Other` when it is not a directory.
fn check_private_root(dir: &Path) -> io::Result<()> {
    #[expect(
        clippy::disallowed_methods,
        reason = "at start-up, before any query runs"
    )]
    let meta = fs::symlink_metadata(dir)?;
    if meta.file_type().is_symlink() {
        return Err(io::Error::other(format!(
            "the statement result directory {} is a symbolic link",
            dir.display()
        )));
    }
    if !meta.is_dir() {
        return Err(io::Error::other(format!(
            "the statement result directory {} is not a directory",
            dir.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
        // Its owner can open it to others at any time, whatever its mode says now.
        if meta.uid() != rustix::process::geteuid().as_raw() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "the statement result directory {} belongs to another user",
                    dir.display()
                ),
            ));
        }
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "the statement result directory {} has mode {mode:o}: kept results need a \
                     directory only this user may use (0700)",
                    dir.display()
                ),
            ));
        }
    }
    Ok(())
}

/// What one result's writer holds against the store, shared with its chunk files' writers.
#[derive(Debug)]
struct Ledger {
    store: Arc<ResultStore>,
    /// Bytes reserved, each before it was accepted for a file.
    reserved: AtomicU64,
    /// The store refused bytes: the write failed for the limit, not for I/O.
    refused: AtomicBool,
}

/// A chunk file writer that reserves bytes against the store before it accepts them, so
/// `maxStoreBytes` bounds what reaches the disk, not only what is accepted.
struct Counting {
    inner: BufWriter<File>,
    ledger: Arc<Ledger>,
    written: u64,
}

impl Write for Counting {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let want = buf.len() as u64;
        if self.ledger.store.reserve(want).is_err() {
            self.ledger.refused.store(true, Ordering::Release);
            return Err(io::Error::other("the statement result store is full"));
        }
        match self.inner.write(buf) {
            Ok(n) => {
                let bytes = n as u64;
                self.ledger.store.release(want - bytes);
                self.ledger.reserved.fetch_add(bytes, Ordering::AcqRel);
                self.written += bytes;
                Ok(n)
            }
            Err(e) => {
                self.ledger.store.release(want);
                Err(e)
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// The chunk being written.
struct OpenChunk {
    writer: StreamWriter<Counting>,
    rows: u64,
}

/// Writes one statement's result into chunk files. Dropped before [`ChunkWriter::finish`]
/// succeeded, it removes what it wrote and returns its bytes to the store.
pub(crate) struct ChunkWriter {
    store: Arc<ResultStore>,
    ledger: Arc<Ledger>,
    id: String,
    schema: SchemaRef,
    open: Option<OpenChunk>,
    chunks: Vec<Chunk>,
    rows_before: u64,
    committed: bool,
}

impl std::fmt::Debug for ChunkWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkWriter")
            .field("id", &self.id)
            .field("chunks", &self.chunks.len())
            .field("reserved", &self.ledger.reserved.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

impl ChunkWriter {
    fn open_chunk(&mut self) -> Result<(), KrishivError> {
        let store = Arc::clone(&self.store);
        let _open = store.creating()?;
        let path = self.store.chunk_path(&self.id, self.chunks.len());
        #[expect(clippy::disallowed_methods, reason = "writes run on the blocking pool")]
        let file = File::create(&path).map_err(|e| internal("a chunk file", &e))?;
        let counting = Counting {
            inner: BufWriter::new(file),
            ledger: Arc::clone(&self.ledger),
            written: 0,
        };
        let writer = StreamWriter::try_new(counting, &self.schema)
            .map_err(|e| self.failure("a chunk's schema", &e))?;
        self.open = Some(OpenChunk { writer, rows: 0 });
        Ok(())
    }

    /// A failed write's error: `KRISHIV_STATEMENT_RESULT_TOO_LARGE` when the store refused its
    /// bytes, else `INTERNAL_ERROR` for the I/O failure.
    fn failure(&self, what: &str, e: &dyn std::fmt::Display) -> KrishivError {
        if self.ledger.refused.load(Ordering::Acquire) {
            self.store.too_large()
        } else {
            internal(what, e)
        }
    }

    /// The result so far (bytes the files hold) against the per-statement limit (HQ-E6).
    fn check_statement_size(&self) -> Result<(), KrishivError> {
        check_result_size(
            self.ledger.reserved.load(Ordering::Acquire),
            self.store.config.max_statement_bytes,
        )
    }

    fn close_chunk(&mut self) -> Result<(), KrishivError> {
        let Some(mut open) = self.open.take() else {
            return Ok(());
        };
        open.writer
            .finish()
            .map_err(|e| self.failure("the end of a chunk", &e))?;
        let bytes = open.writer.get_ref().written;
        let mut counting = open
            .writer
            .into_inner()
            .map_err(|e| self.failure("a chunk file", &e))?;
        counting.flush().map_err(|e| internal("a chunk file", &e))?;
        self.check_statement_size()?;
        self.chunks.push(Chunk {
            index: self.chunks.len(),
            row_offset: self.rows_before,
            rows: open.rows,
            bytes,
        });
        self.rows_before += open.rows;
        Ok(())
    }

    /// Appends `batch` (blocking).
    ///
    /// # Errors
    /// `KRISHIV_STATEMENT_RESULT_TOO_LARGE` past the store's limit; `INTERNAL_ERROR` for an I/O
    /// failure.
    pub(crate) fn write(&mut self, batch: &RecordBatch) -> Result<(), KrishivError> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if self.open.is_none() {
            self.open_chunk()?;
        }
        if let Some(open) = &mut self.open {
            let written = open.writer.write(batch);
            if let Err(e) = written {
                return Err(self.failure("a result batch", &e));
            }
            open.rows += batch.num_rows() as u64;
        }
        self.check_statement_size()?;
        let full = self
            .open
            .as_ref()
            .is_some_and(|o| o.writer.get_ref().written >= self.store.config.chunk_bytes);
        if full {
            self.close_chunk()?;
        }
        Ok(())
    }

    /// Ends the result and returns its chunks (at least one: an empty result is one chunk with the
    /// schema and no rows) and the bytes they take (blocking).
    ///
    /// # Errors
    /// As [`Self::write`].
    pub(crate) fn finish(mut self) -> Result<(Vec<Chunk>, u64), KrishivError> {
        if self.chunks.is_empty() && self.open.is_none() {
            self.open_chunk()?;
        }
        let store = Arc::clone(&self.store);
        let _open = store.creating()?;
        self.close_chunk()?;
        self.committed = true;
        Ok((
            std::mem::take(&mut self.chunks),
            self.ledger.reserved.load(Ordering::Acquire),
        ))
    }
}

impl Drop for ChunkWriter {
    fn drop(&mut self) {
        if !self.committed {
            // Dropping the open chunk flushes its buffer: bytes reserved when they were accepted.
            self.open = None;
            let store = Arc::clone(&self.store);
            let id = std::mem::take(&mut self.id);
            let bytes = self.ledger.reserved.load(Ordering::Acquire);
            match tokio::runtime::Handle::try_current() {
                Ok(handle) => drop(handle.spawn_blocking(move || store.remove(&id, bytes))),
                Err(_) => store.remove(&id, bytes),
            }
        }
    }
}

/// The bytes [`ResultStore::adopt`] counted, given back when this is dropped.
#[derive(Debug)]
#[must_use]
pub(crate) struct Adopted {
    store: Arc<ResultStore>,
    bytes: u64,
}

impl Adopted {
    /// The result has a record now: its bytes stay counted until [`ResultStore::remove`].
    pub(crate) fn keep(mut self) {
        self.bytes = 0;
    }
}

impl Drop for Adopted {
    fn drop(&mut self) {
        self.store.release(self.bytes);
    }
}

#[cfg(test)]
#[expect(
    clippy::disallowed_methods,
    reason = "test setup and checks on the test thread, no runtime"
)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_ipc::reader::StreamReader;
    use arrow_schema::{DataType, Field, Schema};
    use krishiv_common::error::ErrorClass;

    use super::*;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    fn batch(from: i64, n: i64) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![Arc::new(Int64Array::from_iter_values(from..from + n))],
        )
        .unwrap()
    }

    fn store(dir: &Path, chunk_bytes: u64, max_bytes: u64) -> Arc<ResultStore> {
        Arc::new(
            ResultStore::open(StoreConfig {
                dir: dir.join("results"),
                chunk_bytes,
                max_bytes,
                max_statement_bytes: u64::MAX,
            })
            .unwrap(),
        )
    }

    fn ids(bytes: &[u8]) -> Vec<i64> {
        StreamReader::try_new(bytes, None)
            .unwrap()
            .flat_map(|b| {
                let b = b.unwrap();
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    const ID: &str = "0123456789abcdef0123456789abcdef";

    /// A restore whose request is cancelled drops the blocking task's handle: what the task
    /// reserved is given back with its answer (#1388).
    #[tokio::test]
    async fn an_adoption_nobody_waits_for_gives_its_bytes_back() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), 1, 10);
        let adopting = Arc::clone(&s);
        let (go, wait) = std::sync::mpsc::channel::<()>();
        let (done, finished) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::task::spawn_blocking(move || {
            wait.recv().unwrap();
            let adopted = adopting.adopt(ID, 10);
            let _ = done.send(());
            adopted
        });
        drop(task);
        go.send(()).unwrap();
        finished.await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while s.used.load(Ordering::Acquire) != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        s.adopt(ID, 10).unwrap().keep();
        assert_eq!(s.used.load(Ordering::Acquire), 10);
        assert!(s.adopt(ID, 1).is_err());
    }

    #[test]
    fn a_result_is_cut_into_complete_streams_read_in_any_order() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), 1, u64::MAX);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = fs::metadata(dir.path().join("results"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o077, 0, "a fresh root is private, mode {mode:o}");
        }
        let mut w = s.writer(ID, schema()).unwrap();
        for i in 0..3 {
            w.write(&batch(i * 10, 10)).unwrap();
        }
        let (chunks, bytes) = w.finish().unwrap();
        assert_eq!(chunks.len(), 3, "a chunk ends at each batch past 1 byte");
        assert_eq!(chunks[2].row_offset, 20);
        assert_eq!(bytes, chunks.iter().map(|c| c.bytes).sum::<u64>());
        assert_eq!(s.used_bytes(), bytes);
        assert_eq!(
            ids(&s.read_chunk(ID, 2).unwrap()),
            (20..30).collect::<Vec<_>>()
        );
        assert_eq!(
            ids(&s.read_chunk(ID, 0).unwrap()),
            (0..10).collect::<Vec<_>>()
        );
        assert_eq!(s.read_chunk(ID, 2).unwrap().len() as u64, chunks[2].bytes);
        s.remove(ID, bytes);
        assert_eq!(s.used_bytes(), 0);
        assert_eq!(
            s.read_chunk(ID, 0).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }

    #[test]
    fn small_batches_share_a_chunk_and_an_empty_result_is_one_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), 1 << 20, u64::MAX);
        let mut w = s.writer(ID, schema()).unwrap();
        w.write(&batch(0, 2)).unwrap();
        w.write(&batch(2, 2)).unwrap();
        let (chunks, _) = w.finish().unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].rows, 4);
        assert_eq!(ids(&s.read_chunk(ID, 0).unwrap()), [0, 1, 2, 3]);

        let other = "fedcba9876543210fedcba9876543210";
        let (chunks, _) = s.writer(other, schema()).unwrap().finish().unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].rows, 0);
        let bytes = s.read_chunk(other, 0).unwrap();
        let reader = StreamReader::try_new(&bytes[..], None).unwrap();
        assert_eq!(reader.schema(), schema());
    }

    #[test]
    fn a_result_past_the_store_limit_fails_and_leaves_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), 1 << 20, 2_000);
        let mut w = s.writer(ID, schema()).unwrap();
        let mut failed = None;
        for i in 0..100 {
            if let Err(e) = w.write(&batch(i * 100, 100)) {
                failed = Some(e);
                break;
            }
        }
        let e = failed.expect("the limit is reached");
        assert_eq!(e.error_class(), ErrorClass::KrishivStatementResultTooLarge);
        assert!(
            e.to_string().contains("krishiv.statement.maxStoreBytes"),
            "{e}"
        );
        drop(w);
        assert_eq!(s.used_bytes(), 0);
        assert!(!dir.path().join("results").join(ID).exists());
    }

    #[test]
    fn after_remove_all_no_writer_creates_or_commits() {
        const OTHER: &str = "fedcba9876543210fedcba9876543210";
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path(), 1 << 20, 1 << 30);
        let mut w = s.writer(ID, schema()).unwrap();
        w.write(&batch(0, 3)).unwrap();
        s.remove_all();
        let e = w.finish().unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivStatementUnavailable);
        let e = s.writer(OTHER, schema()).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivStatementUnavailable);
        assert!(!s.statement_dir(OTHER).exists());
        assert_eq!(s.used_bytes(), 0);
    }

    #[test]
    fn remove_all_empties_the_store_and_keeps_other_files() {
        let dir = tempfile::tempdir().unwrap();
        // Created by the store, so private to this user.
        let root = dir.path().join("results");
        let store = Arc::new(
            ResultStore::open(StoreConfig {
                dir: root.clone(),
                chunk_bytes: 1 << 20,
                max_bytes: 1 << 30,
                max_statement_bytes: u64::MAX,
            })
            .unwrap(),
        );
        let id = "a".repeat(32);
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "x",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let w = store.writer(&id, schema).unwrap();
        let (_, bytes) = w.finish().unwrap();
        assert!(bytes > 0 && store.used_bytes() == bytes);
        std::fs::write(root.join("keep.txt"), b"x").unwrap();
        store.remove_all();
        assert_eq!(store.used_bytes(), 0);
        assert!(!root.join(&id).exists());
        assert!(root.join("keep.txt").exists());
        store.remove(&id, bytes);
        assert_eq!(
            store.used_bytes(),
            0,
            "a late release never goes below zero"
        );
    }

    #[test]
    fn opening_removes_only_old_statement_directories() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("results");
        fs::create_dir_all(root.join(ID)).unwrap();
        fs::create_dir_all(root.join("keep-me")).unwrap();
        fs::write(root.join("note.txt"), "x").unwrap();
        private(&root);
        let _s = store(dir.path(), 1, u64::MAX);
        assert!(!root.join(ID).exists());
        assert!(root.join("keep-me").exists());
        assert!(root.join("note.txt").exists());
    }

    /// The root as `DirBuilder` would make it.
    fn private(root: &Path) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
        }
        #[cfg(not(unix))]
        let _ = root;
    }

    #[cfg(unix)]
    #[test]
    fn an_existing_root_others_may_use_is_refused() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("results");
        fs::create_dir_all(root.join(ID)).unwrap();
        for mode in [0o775, 0o750, 0o701] {
            fs::set_permissions(&root, fs::Permissions::from_mode(mode)).unwrap();
            let e = ResultStore::open(StoreConfig {
                dir: root.clone(),
                chunk_bytes: 1,
                max_bytes: u64::MAX,
                max_statement_bytes: u64::MAX,
            })
            .unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::PermissionDenied, "{mode:o}");
            assert!(
                root.join(ID).exists(),
                "nothing is removed from a refused root"
            );
        }
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(
            ResultStore::open(StoreConfig {
                dir: root,
                chunk_bytes: 1,
                max_bytes: u64::MAX,
                max_statement_bytes: u64::MAX,
            })
            .is_ok()
        );
        let file = dir.path().join("file");
        fs::write(&file, "x").unwrap();
        assert!(
            ResultStore::open(StoreConfig {
                dir: file,
                chunk_bytes: 1,
                max_bytes: u64::MAX,
                max_statement_bytes: u64::MAX,
            })
            .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_root_that_is_a_symbolic_link_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("elsewhere");
        create_private_dir(&target.join(ID)).unwrap();
        create_private_dir(&target).unwrap();
        let root = dir.path().join("results");
        std::os::unix::fs::symlink(&target, &root).unwrap();
        assert!(
            ResultStore::open(StoreConfig {
                dir: root,
                chunk_bytes: 1,
                max_bytes: u64::MAX,
                max_statement_bytes: u64::MAX,
            })
            .is_err()
        );
        assert!(
            target.join(ID).exists(),
            "nothing is removed through a link"
        );
    }

    #[test]
    fn a_second_store_on_a_live_root_is_refused_and_a_restart_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("results");
        let open = || {
            ResultStore::open(StoreConfig {
                dir: root.clone(),
                chunk_bytes: 1,
                max_bytes: u64::MAX,
                max_statement_bytes: u64::MAX,
            })
        };
        let first = open().unwrap();
        let id = "b".repeat(32);
        fs::create_dir_all(root.join(&id)).unwrap();
        let e = open().unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::AddrInUse);
        assert!(root.join(&id).exists(), "the live store's result is kept");
        drop(first);
        let _again = open().unwrap();
        assert!(!root.join(&id).exists(), "a restart cleans up");
    }
}
