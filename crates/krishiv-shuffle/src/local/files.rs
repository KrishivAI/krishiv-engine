// SPDX-License-Identifier: Apache-2.0
//! The files of map outputs: charged against the spill cap, read and
//! written by position through descriptors the whole process shares.
//!
//! A stage of 128 map tasks read by 8 workers would hold a descriptor per
//! output and reader. Instead at most [`OPEN_FILES`] stay open, the least
//! recently used one closed first, and no writer or reader keeps one
//! between frames. Files are scratch data: no fsync.

use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::MapOutputId;
use krishiv_memory::{SpillCharge, SpillScope};

use super::{Result, io_error, lock};

/// Descriptors the process keeps open for map outputs, over all queries.
/// One in use when it is closed here lives until its read or write ends, so
/// the number open can pass this by one per thread at work.
pub(super) const OPEN_FILES: usize = 128;

/// Names files and keys the open ones, for the whole process.
static NEXT_FILE: AtomicU64 = AtomicU64::new(0);

static OPEN: LazyLock<Mutex<OpenFiles>> = LazyLock::new(Mutex::default);

#[derive(Default)]
struct OpenFiles {
    clock: u64,
    /// By file key: the descriptor and when it was last used.
    files: HashMap<u64, (Arc<File>, u64)>,
}

impl OpenFiles {
    fn get(&mut self, key: u64) -> Option<Arc<File>> {
        self.clock += 1;
        let (file, used) = self.files.get_mut(&key)?;
        *used = self.clock;
        Some(Arc::clone(file))
    }

    /// Keeps `file`; the one it displaces, to close outside the lock.
    fn put(&mut self, key: u64, file: &Arc<File>) -> Option<Arc<File>> {
        self.clock += 1;
        let evicted = if self.files.len() >= OPEN_FILES && !self.files.contains_key(&key) {
            self.files
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(k, _)| *k)
        } else {
            None
        };
        let evicted = evicted.and_then(|k| self.files.remove(&k));
        self.files.insert(key, (Arc::clone(file), self.clock));
        evicted.map(|(f, _)| f)
    }
}

/// How many descriptors are kept open.
#[cfg(test)]
pub(crate) fn open_files() -> usize {
    lock(&OPEN).files.len()
}

/// One file of frames, removed on drop, then uncharged.
#[derive(Debug)]
pub(super) struct OutputFile {
    key: u64,
    path: PathBuf,
    charge: Mutex<SpillCharge>,
}

impl OutputFile {
    /// Creates a file for `output` in `scope`'s directory.
    pub(super) fn create(scope: &SpillScope, output: MapOutputId) -> Result<Self> {
        let key = NEXT_FILE.fetch_add(1, Ordering::Relaxed);
        let path = scope.dir().join(format!(
            "x{}-s{}-m{}-a{}-{key}.frames",
            output.exchange.0, output.stage_attempt, output.map, output.attempt
        ));
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|e| io_error("create", &path, &e))?;
        drop(lock(&OPEN).put(key, &Arc::new(file)));
        Ok(Self {
            key,
            path,
            charge: Mutex::new(scope.charge()),
        })
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    fn descriptor(&self) -> Result<Arc<File>> {
        if let Some(f) = lock(&OPEN).get(self.key) {
            return Ok(f);
        }
        // Opened outside the lock; two threads may both open it, and the
        // later one's stays.
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.path)
            .map_err(|e| self.error("open", &e))?;
        let file = Arc::new(file);
        drop(lock(&OPEN).put(self.key, &file));
        Ok(file)
    }

    fn error(&self, operation: &str, e: &io::Error) -> KrishivError {
        io_error(operation, &self.path, e)
    }

    /// Charges `bytes` and writes them at `offset`.
    pub(super) fn write_at(&self, bytes: &[u8], offset: u64) -> Result<()> {
        lock(&self.charge).grow(bytes.len() as u64)?;
        write_all_at(self.descriptor()?.as_ref(), bytes, offset)
            .map_err(|e| self.error("write", &e))
    }

    /// Fills `buf` from `offset`.
    pub(super) fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        read_exact_at(self.descriptor()?.as_ref(), buf, offset).map_err(|e| self.error("read", &e))
    }
}

impl Drop for OutputFile {
    fn drop(&mut self) {
        let open = lock(&OPEN).files.remove(&self.key);
        drop(open);
        // Best effort: the scope's directory goes with the scope anyway.
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Fills `buf` from `file` at `offset` without moving a shared cursor (positional read).
#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt as _;
    file.read_exact_at(buf, offset)
}

/// Writes all of `buf` to `file` at `offset` (positional write).
#[cfg(unix)]
fn write_all_at(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt as _;
    file.write_all_at(buf, offset)
}

/// Fills `buf` from `file` at `offset` (Windows port): `seek_read` takes the offset with each
/// call, so concurrent readers of one handle each read their own range. It does move the
/// handle's cursor, so every use of a shared handle is positional.
#[cfg(windows)]
fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt as _;
    while !buf.is_empty() {
        match file.seek_read(buf, offset) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Writes all of `buf` to `file` at `offset` (Windows port, as `read_exact_at`).
#[cfg(windows)]
fn write_all_at(file: &File, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt as _;
    while !buf.is_empty() {
        match file.seek_write(buf, offset) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => {
                buf = &buf[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
