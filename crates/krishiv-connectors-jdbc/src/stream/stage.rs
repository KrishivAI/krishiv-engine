// SPDX-License-Identifier: Apache-2.0
//! The rows of one epoch between the task that made them and the transaction that applies them.
//!
//! A task's rows travel in its prepared transaction while they are few, and otherwise in files under
//! the checkpoint root, `sinks/<sink>/rows/g<generation>/e<epoch>/<writer>-<name>`, where `<writer>` is the
//! 32 hex digits of the generation's writer id: two roots can stage into one directory, and a sweep
//! deletes only its own root's files. They are not under `txns/`:
//! the coordinator deletes each file there that no transaction names, and only the sink can read the
//! names in its payload. Under `rows/` only the sink deletes. A file written before its epoch is known
//! carries the lowest epoch it can belong to. Both forms hold Arrow IPC streams of the written columns
//! in the target's order, the delete column last when there is one.
//!
//! Format version 3 of a prepared transaction starts with where its rows are to go and what they mean
//! (`stream/destination.rs`), version 2 with where they go, and version 1 has only what follows; both are
//! still read. Then, integers in little-endian order: fragment `u32`, partition `u32`, number of chunks `u32`, then per chunk its form `u8` (0 inline, 1 file), its rows
//! `u64`, the length of its stream `u64`, and the stream itself or the file's path (length `u16`).

use std::collections::BTreeSet;
use std::io::Cursor;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::cast::AsArray as _;
use arrow_array::{Array as _, RecordBatch};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::ArrowError;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{FutureExt as _, TryStreamExt as _};
use krishiv_kernels::datetime::ZoneRef;
use krishiv_stream::checkpoint_file::WriterId;
use krishiv_stream::sink::LeftStaged;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt as _};

use super::group::{Rows, RowsError, Transactions};
use super::statement::{Counts, StatementError, Statements};
use crate::clock::{Clock, SparkLine};
use crate::write::transaction::MAX_INSERT_BYTES;

/// The format version this module writes.
pub const FORMAT: u8 = 3;
/// The oldest version it reads: rows alone, without their destination and meaning.
pub const OLDEST: u8 = 1;
/// Up to this many bytes a task's rows travel in its prepared transaction.
pub const INLINE_BYTES: usize = 64 << 10;

/// Why rows were not staged or not read back. No message holds a value.
#[derive(Debug, thiserror::Error)]
pub enum StageError {
    /// The store failed.
    #[error("the checkpoint store failed at `{path}`: {source}")]
    Store {
        /// The file or directory.
        path: String,
        /// The store's error.
        source: object_store::Error,
    },
    /// The rows have no Arrow IPC form, or a stream is damaged.
    #[error("staged rows cannot be written or read: {0}")]
    Arrow(#[from] ArrowError),
    /// A prepared transaction is not one of ours.
    #[error("a staged transaction is damaged: {0}")]
    Damaged(&'static str),
    /// A prepared transaction of a later engine.
    #[error("a staged transaction has format version {0}, this engine reads {OLDEST} to {FORMAT}")]
    Version(u8),
    /// The target or the query changed between staging and applying.
    #[error("rows were staged for the columns ({staged}), the sink now writes ({now})")]
    Columns {
        /// The staged columns.
        staged: String,
        /// The columns of the statement.
        now: String,
    },
}

/// Where the rows of one sink are staged.
#[derive(Debug, Clone)]
pub struct Stage {
    store: Arc<dyn ObjectStore>,
    root: Path,
    sink: String,
}

/// A part of a task's rows.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Chunk {
    Inline {
        rows: u64,
        stream: Bytes,
    },
    File {
        rows: u64,
        length: u64,
        path: String,
    },
}

/// The rows of one task and epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Staged {
    fragment: u32,
    partition: u32,
    chunks: Vec<Chunk>,
}

impl Stage {
    /// The staging area of `sink` under the checkpoint root.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, root: Path, sink: String) -> Self {
        Self { store, root, sink }
    }

    fn directory(&self) -> [&str; 3] {
        ["sinks", &self.sink, "rows"]
    }

    /// The place of a path relative to the root.
    fn place(&self, relative: &str) -> Path {
        relative.split('/').fold(self.root.clone(), Path::join)
    }

    /// The place of a staged file, if the path is one of this sink's.
    fn own(&self, relative: &str) -> Result<Path, StageError> {
        let mut parts = relative.split('/');
        let ours = self
            .directory()
            .iter()
            .all(|want| parts.next() == Some(want));
        if ours && parts.clone().count() == 3 && parts.all(|part| !matches!(part, "" | "." | ".."))
        {
            Ok(self.place(relative))
        } else {
            Err(StageError::Damaged("it names a file of another place"))
        }
    }

    async fn read(&self, chunk: &Chunk) -> Result<Bytes, StageError> {
        match chunk {
            Chunk::Inline { stream, .. } => Ok(stream.clone()),
            Chunk::File { length, path, .. } => {
                let place = self.own(path)?;
                let failed = |source| StageError::Store {
                    path: path.clone(),
                    source,
                };
                let bytes = self.store.get(&place).await.map_err(failed)?;
                let bytes = bytes.bytes().await.map_err(failed)?;
                // A stream cut at a message boundary reads as a whole one.
                if u64::try_from(bytes.len()).is_ok_and(|found| found == *length) {
                    Ok(bytes)
                } else {
                    Err(StageError::Damaged("a file has another length"))
                }
            }
        }
    }

    async fn delete(&self, place: &Path) -> Result<(), StageError> {
        match self.store.delete(place).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(source) => Err(StageError::Store {
                path: place.to_string(),
                source,
            }),
        }
    }

    /// Deletes the files of transactions that will never be applied.
    ///
    /// # Errors
    /// [`StageError`]; some files may be left.
    pub async fn discard(&self, txns: &[Staged]) -> Result<(), StageError> {
        let files: Vec<&str> = txns.iter().flat_map(Staged::files).collect();
        self.remove(&files).await
    }

    /// Deletes staged files by the paths their transactions name; one already gone is no error.
    ///
    /// # Errors
    /// [`StageError`]; some files may be left.
    pub async fn remove(&self, files: &[impl AsRef<str>]) -> Result<(), StageError> {
        for path in files {
            self.delete(&self.own(path.as_ref())?).await?;
        }
        Ok(())
    }

    /// Deletes what generations before `generation` staged and nothing will apply: files that `keep`
    /// does not name and that no checkpoint up to `floor` (generation, epoch) can hold. The committed
    /// epoch is no bound: at or below it a file is a copy of applied rows or belongs to no transaction.
    /// A file that no writer of `writers` staged stays and is counted in the result.
    ///
    /// # Errors
    /// [`StageError`]; some files may be left.
    pub async fn sweep(
        &self,
        generation: u32,
        floor: Option<(u32, u64)>,
        keep: &[Staged],
        writers: &BTreeSet<WriterId>,
    ) -> Result<LeftStaged, StageError> {
        let keep = keep
            .iter()
            .flat_map(Staged::files)
            .map(|path| self.own(path))
            .collect::<Result<Vec<_>, _>>()?;
        let directory = self.place(&self.directory().join("/"));
        let ours: BTreeSet<String> = writers.iter().map(|writer| writer.hex()).collect();
        let listed: Vec<ObjectMeta> = self
            .store
            .list(Some(&directory))
            .try_collect()
            .await
            .map_err(|source| StageError::Store {
                path: directory.to_string(),
                source,
            })?;
        let mut left = LeftStaged::default();
        for ObjectMeta {
            location: file,
            size,
            ..
        } in listed
        {
            // Anything of another form is not ours to delete.
            let Some((of, lowest)) = position(&directory, &file) else {
                continue;
            };
            let retained = floor.is_some_and(|(last, epoch)| of <= last && lowest <= epoch);
            if of < generation && !retained && !keep.contains(&file) {
                let writer = file.filename().and_then(|name| name.get(..32));
                if writer.is_some_and(|writer| ours.contains(writer)) {
                    self.delete(&file).await?;
                } else {
                    left.files += 1;
                    left.bytes = left.bytes.saturating_add(size);
                }
            }
        }
        Ok(left)
    }
}

/// The generation and the lowest epoch in a staged file's path.
fn position(directory: &Path, file: &Path) -> Option<(u32, u64)> {
    let rest = file.as_ref().strip_prefix(directory.as_ref())?;
    let mut parts = rest.strip_prefix('/')?.split('/');
    let generation = parts.next()?.strip_prefix('g')?.parse().ok()?;
    let epoch = parts.next()?.strip_prefix('e')?.parse().ok()?;
    Some((generation, epoch))
}

impl Staged {
    /// The files this group names, relative to the directory of its sink.
    pub fn files(&self) -> impl Iterator<Item = &str> {
        self.chunks.iter().filter_map(|chunk| match chunk {
            Chunk::File { path, .. } => Some(path.as_str()),
            Chunk::Inline { .. } => None,
        })
    }

    /// Whether there is any row.
    #[must_use]
    pub fn has_rows(&self) -> bool {
        !self.chunks.is_empty()
    }

    /// The bytes of the rows in a prepared transaction; the same in every format version so far.
    ///
    /// # Errors
    /// [`StageError::Damaged`] when a part is too long for the format.
    pub fn encode(&self) -> Result<Vec<u8>, StageError> {
        let long = |_| StageError::Damaged("it is too long");
        let mut out = Vec::new();
        out.extend(self.fragment.to_le_bytes());
        out.extend(self.partition.to_le_bytes());
        out.extend(
            u32::try_from(self.chunks.len())
                .map_err(long)?
                .to_le_bytes(),
        );
        for chunk in &self.chunks {
            match chunk {
                Chunk::Inline { rows, stream } => {
                    out.push(0);
                    out.extend(rows.to_le_bytes());
                    out.extend(u64::try_from(stream.len()).map_err(long)?.to_le_bytes());
                    out.extend_from_slice(stream);
                }
                Chunk::File { rows, length, path } => {
                    out.push(1);
                    out.extend(rows.to_le_bytes());
                    out.extend(length.to_le_bytes());
                    out.extend(u16::try_from(path.len()).map_err(long)?.to_le_bytes());
                    out.extend_from_slice(path.as_bytes());
                }
            }
        }
        Ok(out)
    }

    /// Reads the rows of a prepared transaction of format `version`.
    ///
    /// # Errors
    /// [`StageError::Version`], [`StageError::Damaged`].
    pub fn decode(version: u8, mut bytes: &[u8]) -> Result<Self, StageError> {
        if !(OLDEST..=FORMAT).contains(&version) {
            return Err(StageError::Version(version));
        }
        let from = &mut bytes;
        let fragment = u32::from_le_bytes(array(from)?);
        let partition = u32::from_le_bytes(array(from)?);
        let count = u32::from_le_bytes(array(from)?);
        let mut chunks = Vec::new();
        for _ in 0..count {
            let [form] = array(from)?;
            let rows = u64::from_le_bytes(array(from)?);
            let length = u64::from_le_bytes(array(from)?);
            chunks.push(match form {
                0 => {
                    let length = usize::try_from(length).map_err(|_| SHORT)?;
                    let stream = Bytes::copy_from_slice(take(from, length)?);
                    Chunk::Inline { rows, stream }
                }
                1 => {
                    let size = usize::from(u16::from_le_bytes(array(from)?));
                    let path = std::str::from_utf8(take(from, size)?)
                        .map_err(|_| StageError::Damaged("a path is not text"))?
                        .to_owned();
                    Chunk::File { rows, length, path }
                }
                _ => return Err(StageError::Damaged("a chunk has an unknown form")),
            });
        }
        if from.is_empty() {
            Ok(Self {
                fragment,
                partition,
                chunks,
            })
        } else {
            Err(StageError::Damaged("bytes are left over"))
        }
    }
}

const SHORT: StageError = StageError::Damaged("it ends too early");

pub(super) fn take<'a>(from: &mut &'a [u8], length: usize) -> Result<&'a [u8], StageError> {
    let (head, rest) = from.split_at_checked(length).ok_or(SHORT)?;
    *from = rest;
    Ok(head)
}

pub(super) fn array<const N: usize>(from: &mut &[u8]) -> Result<[u8; N], StageError> {
    take(from, N)?.try_into().map_err(|_| SHORT)
}

/// Gathers the rows of one task, epoch after epoch.
#[derive(Debug)]
pub struct StageWriter {
    stage: Arc<Stage>,
    fragment: u32,
    partition: u32,
    generation: u32,
    /// Makes the names of this writer's files its own: a second attempt of a task never writes over
    /// the files of the first. It starts with the hex digits of the generation's [`WriterId`].
    name: String,
    files: u64,
    /// The lowest epoch the rows held now can belong to.
    lowest: u64,
    batches: Vec<RecordBatch>,
    bytes: usize,
    chunks: Vec<Chunk>,
}

impl StageWriter {
    /// A writer of task (`fragment`, `partition`). No other writer may have the same `name`; see
    /// [`Stage::sweep`] for how it starts.
    #[must_use]
    pub fn new(
        stage: Arc<Stage>,
        fragment: u32,
        partition: u32,
        generation: u32,
        name: String,
    ) -> Self {
        Self {
            stage,
            fragment,
            partition,
            generation,
            name,
            files: 0,
            lowest: 0,
            batches: Vec::new(),
            bytes: 0,
            chunks: Vec::new(),
        }
    }

    /// The bytes of the rows held in memory.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Takes rows: the written columns in order, then the delete column.
    pub fn push(&mut self, batch: RecordBatch) {
        if batch.num_rows() > 0 {
            self.bytes = self.bytes.saturating_add(batch.get_array_memory_size());
            self.batches.push(batch);
        }
    }

    /// Writes the rows held in memory to files, durable when this returns.
    ///
    /// # Errors
    /// [`StageError`]; the writer is then of no use.
    pub async fn flush(&mut self) -> Result<(), StageError> {
        for (rows, stream) in self.streams()? {
            self.files += 1;
            let path = format!(
                "{}/g{}/e{}/{}-{}",
                self.stage.directory().join("/"),
                self.generation,
                self.lowest,
                self.name,
                self.files
            );
            let place = self.stage.own(&path)?;
            let length =
                u64::try_from(stream.len()).map_err(|_| StageError::Damaged("it is too long"))?;
            self.stage
                .store
                .put(&place, stream.into())
                .await
                .map_err(|source| StageError::Store {
                    path: path.clone(),
                    source,
                })?;
            self.chunks.push(Chunk::File { rows, length, path });
        }
        Ok(())
    }

    /// Ends the epoch: its rows are durable or in the result.
    ///
    /// # Errors
    /// As [`Self::flush`].
    pub async fn prepare(&mut self, epoch: u64) -> Result<Staged, StageError> {
        self.lowest = epoch;
        // The bytes in memory are at least those of the stream's data, so this only saves the work.
        if self.chunks.is_empty() && self.bytes <= INLINE_BYTES.saturating_mul(4) {
            let streams = self.streams_kept()?;
            if streams.iter().map(|(_, s)| s.len()).sum::<usize>() <= INLINE_BYTES {
                self.clear();
                self.chunks = streams
                    .into_iter()
                    .map(|(rows, stream)| Chunk::Inline {
                        rows,
                        stream: stream.into(),
                    })
                    .collect();
            }
        }
        self.flush().await?;
        self.lowest = epoch.saturating_add(1);
        Ok(Staged {
            fragment: self.fragment,
            partition: self.partition,
            chunks: std::mem::take(&mut self.chunks),
        })
    }

    fn clear(&mut self) {
        self.batches.clear();
        self.bytes = 0;
    }

    fn streams(&mut self) -> Result<Vec<(u64, Vec<u8>)>, StageError> {
        let streams = self.streams_kept()?;
        self.clear();
        Ok(streams)
    }

    /// One stream per run of batches of the same schema, with its number of rows.
    fn streams_kept(&self) -> Result<Vec<(u64, Vec<u8>)>, StageError> {
        self.batches
            .chunk_by(|a, b| a.schema_ref() == b.schema_ref())
            .filter_map(|run| run.first().map(|first| (first, run)))
            .map(|(first, run)| {
                let mut writer = StreamWriter::try_new(Vec::new(), first.schema_ref())?;
                let mut rows = 0;
                for batch in run {
                    writer.write(batch)?;
                    rows += batch.num_rows();
                }
                let rows =
                    u64::try_from(rows).map_err(|_| StageError::Damaged("it is too long"))?;
                Ok((rows, writer.into_inner()?))
            })
            .collect()
    }
}

/// The staged rows of a commit group, in the order they are applied: epoch, then task, then the
/// order the task made them in.
#[derive(Debug)]
pub struct StagedRows {
    /// Where the files are.
    pub stage: Arc<Stage>,
    /// The statements that write them.
    pub statements: Arc<Statements>,
    /// The written columns, the delete column last when there is one.
    pub columns: Vec<String>,
    /// Whether the last column marks rows to delete.
    pub deletes: bool,
    /// The zone timestamps are sent in, the same as the session's.
    pub zone: ZoneRef,
    /// The rows gathered from small batches before they are sent.
    pub gather: usize,
    txns: Vec<(u64, Staged)>,
    counts: Mutex<Counts>,
}

fn order(txns: &mut [(u64, Staged)]) {
    txns.sort_by_key(|(epoch, txn)| (*epoch, txn.fragment, txn.partition));
}

impl StagedRows {
    /// The rows of `txns`, each with its epoch.
    #[must_use]
    pub fn new(
        stage: Arc<Stage>,
        statements: Arc<Statements>,
        columns: Vec<String>,
        deletes: bool,
        zone: ZoneRef,
        gather: usize,
        mut txns: Vec<(u64, Staged)>,
    ) -> Self {
        order(&mut txns);
        Self {
            stage,
            statements,
            columns,
            deletes,
            zone,
            gather,
            txns,
            counts: Mutex::new(Counts::default()),
        }
    }

    /// What the last attempt wrote.
    #[must_use]
    pub fn counts(&self) -> Counts {
        *self.counts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn apply(
        &self,
        session: &mut dyn Transactions,
        held: &mut Vec<RecordBatch>,
        counts: &mut Counts,
    ) -> Result<(), RowsError> {
        let Some(first) = held.first() else {
            return Ok(());
        };
        let batch = if held.len() == 1 {
            first.clone()
        } else {
            arrow_select::concat::concat_batches(first.schema_ref(), held.iter())
                .map_err(|e| staged(&StageError::Arrow(e)))?
        };
        held.clear();
        let (arrays, deletes) = match batch.columns().split_last() {
            Some((last, written)) if self.deletes => {
                let deletes = last.as_boolean_opt().ok_or_else(|| {
                    staged(&StageError::Damaged("its delete column is no boolean"))
                })?;
                (written, Some(deletes))
            }
            _ => (batch.columns(), None),
        };
        let clock = Clock::new(&self.zone, SparkLine::V4);
        let done = self
            .statements
            .apply(session, arrays, deletes, batch.num_rows(), &clock)
            .await
            .map_err(|error| match error {
                StatementError::Server(error) => RowsError::Server(error),
                StatementError::Encode(error) => RowsError::Staged(error.to_string()),
            })?;
        counts.written += done.written;
        counts.deleted += done.deleted;
        counts.statements += done.statements;
        Ok(())
    }

    fn check(&self, batch: &RecordBatch) -> Result<(), StageError> {
        let schema = batch.schema_ref();
        let names = || schema.fields().iter().map(|field| field.name().as_str());
        if names().eq(self.columns.iter().map(String::as_str)) {
            Ok(())
        } else {
            Err(StageError::Columns {
                staged: names().collect::<Vec<_>>().join(", "),
                now: self.columns.join(", "),
            })
        }
    }

    async fn write_above(
        &self,
        session: &mut dyn Transactions,
        above: Option<i64>,
    ) -> Result<(), RowsError> {
        let above = above.and_then(|epoch| u64::try_from(epoch).ok());
        let mut counts = Counts::default();
        let mut held: Vec<RecordBatch> = Vec::new();
        let mut held_rows = 0;
        let mut held_bytes = 0;
        let wanted = |epoch: u64| above.is_none_or(|above| epoch > above);
        for (_, txn) in self.txns.iter().filter(|(epoch, _)| wanted(*epoch)) {
            for chunk in &txn.chunks {
                let (Chunk::Inline { rows, .. } | Chunk::File { rows, .. }) = chunk;
                let bytes = self.stage.read(chunk).await.map_err(|e| staged(&e))?;
                let reader = StreamReader::try_new(Cursor::new(bytes), None)
                    .map_err(|e| staged(&StageError::Arrow(e)))?;
                let mut left = *rows;
                for batch in reader {
                    let batch = batch.map_err(|e| staged(&StageError::Arrow(e)))?;
                    self.check(&batch).map_err(|e| staged(&e))?;
                    left = u64::try_from(batch.num_rows())
                        .ok()
                        .and_then(|read| left.checked_sub(read))
                        .ok_or_else(|| staged(&ROWS))?;
                    let other = |last: &RecordBatch| last.schema_ref() != batch.schema_ref();
                    let full = held_rows >= self.gather || held_bytes >= MAX_INSERT_BYTES;
                    if full || held.last().is_some_and(other) {
                        self.apply(session, &mut held, &mut counts).await?;
                        (held_rows, held_bytes) = (0, 0);
                    }
                    held_bytes += bytes_of(&batch);
                    held_rows += batch.num_rows();
                    held.push(batch);
                }
                if left != 0 {
                    return Err(staged(&ROWS));
                }
            }
        }
        self.apply(session, &mut held, &mut counts).await?;
        *self.counts.lock().unwrap_or_else(PoisonError::into_inner) = counts;
        Ok(())
    }
}

/// The bytes of the rows themselves, not of the buffers they are slices of.
fn bytes_of(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| column.to_data().get_slice_memory_size().unwrap_or(0))
        .sum()
}

const ROWS: StageError = StageError::Damaged("a chunk has another number of rows");

fn staged(error: &StageError) -> RowsError {
    RowsError::Staged(error.to_string())
}

impl Rows for StagedRows {
    fn write<'a>(
        &'a self,
        session: &'a mut dyn Transactions,
        above: Option<i64>,
    ) -> BoxFuture<'a, Result<(), RowsError>> {
        self.write_above(session, above).boxed()
    }
}

#[cfg(test)]
#[path = "stage_tests.rs"]
mod tests;
